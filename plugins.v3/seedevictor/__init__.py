"""MoviePilot v3 插件：智能保种淘汰（跨客户端物理文件组归组 + 硬门槛保护 + 单位空间价值评分 + 双水位线清理）。"""

from __future__ import annotations

from datetime import datetime, timezone
import os
import shutil
import threading
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from apscheduler.triggers.cron import CronTrigger
from fastapi import Body, Depends, HTTPException, Request, Response, status

from app.schemas.types import MessageType
from app.sdk.config import settings
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase
from app.sdk.services import DownloaderHelper

from .downloader_adapter import DownloaderAdapterError, UnifiedDownloaderAdapter
from .engine import (
    ContentGroup,
    EvictionConfig,
    EvictionPlan,
    SiteRule,
    VolumeScope,
    group_torrents,
    normalize_posix_path,
    parse_site_rules,
    plan_eviction,
    sanitize_text,
)

_MAX_HISTORY_RECORDS = 500
_MAX_PREVIEW_CANDIDATES = 40


def _split_csv(text: Any) -> Tuple[str, ...]:
    if not text:
        return ()
    if isinstance(text, (list, tuple, set)):
        return tuple(str(x).strip() for x in text if str(x).strip())
    raw = str(text).replace("，", ",").replace("\n", ",")
    return tuple(part.strip() for part in raw.split(",") if part.strip())


def _safe_float(value: Any, default: float, min_val: float, max_val: float) -> float:
    if isinstance(value, bool):
        return default
    try:
        num = float(value)
        if num != num:
            return default
    except (TypeError, ValueError, OverflowError):
        return default
    return max(min_val, min(max_val, num))


def _safe_int(value: Any, default: int, min_val: int, max_val: int) -> int:
    if isinstance(value, bool):
        return default
    try:
        num = int(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return max(min_val, min(max_val, num))


def _resolve_host_tz() -> Any:
    tz_name = str(getattr(settings, "TZ", "") or "").strip()
    if tz_name:
        try:
            return ZoneInfo(tz_name)
        except (ZoneInfoNotFoundError, ValueError):
            pass
    return timezone.utc


def _now_str() -> str:
    return datetime.now(_resolve_host_tz()).strftime("%Y-%m-%d %H:%M:%S")


def _fmt_size_gb(gb: Optional[float]) -> str:
    if gb is None:
        return "未知"
    if gb >= 1024.0:
        return f"{gb / 1024.0:.2f} TiB"
    return f"{gb:.1f} GiB"


def _fmt_delta_gb(delta: Optional[float]) -> str:
    if delta is None:
        return "暂无"
    sign = "+" if delta > 0 else ("-" if delta < 0 else "")
    abs_val = abs(delta)
    if abs_val >= 1024.0:
        return f"{sign}{abs_val / 1024.0:.2f} TiB"
    return f"{sign}{abs_val:.1f} GiB"


def _import_host_security():
    """优先从 MoviePilot v3 公共 SDK 门面导入安全校验依赖。"""
    try:
        from app.sdk.security import verify_token

        return verify_token
    except Exception:
        from app.adapters.web.security.access import verify_token

        return verify_token


def _require_admin_api_access(request: Request, response: Response) -> Any:
    """写操作与清理管理接口统一强校验管理员身份（super_user=True）。"""
    try:
        verify_token = _import_host_security()
    except Exception as exc:  # pragma: no cover
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="认证服务不可用") from exc

    auth_hdr = request.headers.get("authorization") or ""
    jwt_tok = auth_hdr[7:].strip() if auth_hdr.lower().startswith("bearer ") else None
    api_key = request.headers.get("x-api-key") or request.query_params.get("apikey")
    api_tok = request.query_params.get("token")
    payload = verify_token(
        request=request,
        response=response,
        jwt_token=jwt_tok,
        api_key=api_key,
        api_token=api_tok,
    )
    if not getattr(payload, "super_user", False):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="仅管理员可执行保种淘汰管理操作")
    return payload


def _load_host_sites() -> List[Dict[str, str]]:
    """通过 MoviePilot 宿主 SiteOper API 读取已配置站点列表（按优先级排序）。"""
    sites_out: List[Dict[str, str]] = []
    seen: Set[str] = set()
    try:
        from app.db.site_oper import SiteOper

        oper = SiteOper()
        rows = oper.list_order_by_pri() if callable(getattr(oper, "list_order_by_pri", None)) else oper.list()
        for s in rows or []:
            name = str(getattr(s, "name", "") or "").strip()
            domain = str(getattr(s, "domain", "") or "").strip().lower()
            if not name or name in seen:
                continue
            seen.add(name)
            sites_out.append({"name": name, "domain": domain})
    except Exception:
        pass
    return sites_out


class SeedEvictor(_PluginBase):
    plugin_name = "保种空间清理"
    plugin_desc = (
        "磁盘剩余空间不足时，自动清理 qBittorrent / Transmission 里已整理、长期无人下载的老种子；"
        "自动识别跨下载器辅种，防止误删。"
    )
    plugin_icon = "qbittorrent.png"
    plugin_version = "1.2.1"
    plugin_author = "EkkoG"
    author_url = "https://github.com/EkkoG/MoviePilot-Plugins"
    plugin_config_prefix = "seedevictor_"
    plugin_order = 26
    auth_level = 2

    def __init__(self) -> None:
        super().__init__()
        self._config_lock = threading.RLock()
        self._data_lock = threading.RLock()
        self._run_lock = threading.Lock()
        self._stop_event = threading.Event()

        self._enabled: bool = False
        self._dry_run_only: bool = True
        self._cron: str = "30 4 * * *"
        self._downloaders: List[str] = []
        self._monitor_path: str = ""
        self._trigger_free_gb: float = 1500.0
        self._target_free_gb: float = 3000.0
        self._max_evict_gb_per_run: float = 1500.0
        self._max_evict_groups_per_run: int = 80
        self._require_organized_tag: bool = True
        self._organized_tags: str = "已整理"
        self._protect_tags: str = "保种,KEEP,pin"
        self._min_seed_days: float = 30.0
        self._min_idle_days: float = 15.0
        self._size_exponent: float = 0.85
        self._evict_dead_trackers: bool = True
        self._ignore_missing_data_torrents: bool = True
        self._skip_hardlinked_groups: bool = True
        self._protected_sites: List[str] = []
        self._priority_sites: List[str] = []
        self._priority_site_min_days: float = 60.0
        self._priority_site_weight: float = 2.0
        self._site_rules_text: str = ""
        self._notify: bool = True

    def init_plugin(self, config: Optional[dict] = None) -> None:
        self._stop_event.clear()
        if not config:
            return
        with self._config_lock:
            self._enabled = bool(config.get("enabled", False))
            self._dry_run_only = bool(config.get("dry_run_only", True))
            self._cron = str(config.get("cron") or "30 4 * * *").strip() or "30 4 * * *"
            raw_dls = config.get("downloaders")
            if isinstance(raw_dls, (list, tuple, set)):
                self._downloaders = [str(x).strip() for x in raw_dls if str(x).strip()]
            elif isinstance(raw_dls, str):
                self._downloaders = list(_split_csv(raw_dls))
            else:
                self._downloaders = []
            self._monitor_path = str(config.get("monitor_path") or "").strip()
            self._trigger_free_gb = _safe_float(config.get("trigger_free_gb"), 1500.0, 10.0, 200000.0)
            target_raw = _safe_float(config.get("target_free_gb"), 3000.0, 20.0, 200000.0)
            self._target_free_gb = max(self._trigger_free_gb, target_raw)
            self._max_evict_gb_per_run = _safe_float(config.get("max_evict_gb_per_run"), 1500.0, 10.0, 100000.0)
            self._max_evict_groups_per_run = _safe_int(config.get("max_evict_groups_per_run"), 80, 1, 5000)
            self._require_organized_tag = bool(config.get("require_organized_tag", True))
            self._organized_tags = str(config.get("organized_tags") or "已整理").strip() or "已整理"
            self._protect_tags = str(config.get("protect_tags") if config.get("protect_tags") is not None else "保种,KEEP,pin").strip()
            self._min_seed_days = _safe_float(config.get("min_seed_days"), 30.0, 0.0, 3650.0)
            self._min_idle_days = _safe_float(config.get("min_idle_days"), 15.0, 0.0, 3650.0)
            self._size_exponent = _safe_float(config.get("size_exponent"), 0.85, 0.3, 1.5)
            self._evict_dead_trackers = bool(config.get("evict_dead_trackers", True))
            self._ignore_missing_data_torrents = bool(config.get("ignore_missing_data_torrents", True))
            self._skip_hardlinked_groups = bool(config.get("skip_hardlinked_groups", True))
            self._protected_sites = list(_split_csv(config.get("protected_sites")))
            self._priority_sites = list(_split_csv(config.get("priority_sites")))
            self._priority_site_min_days = _safe_float(config.get("priority_site_min_days"), 60.0, 0.0, 3650.0)
            self._priority_site_weight = _safe_float(config.get("priority_site_weight"), 2.0, 0.1, 20.0)
            self._site_rules_text = str(config.get("site_rules_text") or "").strip()
            self._notify = bool(config.get("notify", True))

    def _snapshot_config(self) -> Tuple[EvictionConfig, List[str]]:
        host_domain_by_name = {s["name"].lower(): s["domain"] for s in _load_host_sites() if s.get("domain")}
        with self._config_lock:
            text_rules, warnings = parse_site_rules(self._site_rules_text)
            merged_rules: Dict[str, SiteRule] = {r.site_key.lower(): r for r in text_rules}

            # 下拉选中的重点站点（最小做种天数与加权倍数）
            for sname in self._priority_sites:
                key = sname.strip()
                if not key:
                    continue
                eff_days = max(self._min_seed_days, self._priority_site_min_days)
                rule = SiteRule(site_key=key, min_seed_days=eff_days, weight=self._priority_site_weight, protected=False)
                merged_rules[key.lower()] = rule
                dom = host_domain_by_name.get(key.lower())
                if dom and dom not in merged_rules:
                    merged_rules[dom] = SiteRule(site_key=dom, min_seed_days=eff_days, weight=self._priority_site_weight, protected=False)

            # 下拉选中的永久保种站点（优先级最高，绝不淘汰）
            for sname in self._protected_sites:
                key = sname.strip()
                if not key:
                    continue
                merged_rules[key.lower()] = SiteRule(site_key=key, min_seed_days=None, weight=1.0, protected=True)
                dom = host_domain_by_name.get(key.lower())
                if dom:
                    merged_rules[dom] = SiteRule(site_key=dom, min_seed_days=None, weight=1.0, protected=True)

            cfg = EvictionConfig(
                enabled=self._enabled,
                dry_run_only=self._dry_run_only,
                downloaders=tuple(self._downloaders),
                monitor_path=self._monitor_path,
                trigger_free_gb=self._trigger_free_gb,
                target_free_gb=self._target_free_gb,
                max_evict_gb_per_run=self._max_evict_gb_per_run,
                max_evict_groups_per_run=self._max_evict_groups_per_run,
                require_organized_tag=self._require_organized_tag,
                organized_tags=_split_csv(self._organized_tags) or ("已整理",),
                protect_tags=_split_csv(self._protect_tags),
                min_seed_days=self._min_seed_days,
                min_idle_days=self._min_idle_days,
                size_exponent=self._size_exponent,
                evict_dead_trackers=self._evict_dead_trackers,
                ignore_missing_data_torrents=self._ignore_missing_data_torrents,
                skip_hardlinked_groups=self._skip_hardlinked_groups,
                site_rules=tuple(merged_rules.values()),
                notify=self._notify,
            )
            return cfg, warnings

    def get_state(self) -> bool:
        with self._config_lock:
            return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def stop_service(self) -> None:
        self._stop_event.set()

    def get_service(self) -> List[Dict[str, Any]]:
        with self._config_lock:
            enabled = self._enabled
            cron_expr = self._cron
        if not enabled:
            return []
        try:
            trigger = CronTrigger.from_crontab(cron_expr, timezone=settings.TZ)
        except Exception as exc:
            logger.warning(f"SeedEvictor Cron 表达式无效({cron_expr})，回退默认 30 4 * * *：{exc}")
            trigger = CronTrigger.from_crontab("30 4 * * *", timezone=settings.TZ)
        return [
            {
                "id": f"{self.__class__.__name__}_schedule",
                "name": "保种空间定时清理",
                "trigger": trigger,
                "func": self.run_scheduled,
                "kwargs": {},
            }
        ]

    # ------------------------------------------------------------------
    # 持久化读写（保护台账与白名单，绝不随预览清空）
    # ------------------------------------------------------------------

    def _load_protected_groups(self) -> Dict[str, Dict[str, Any]]:
        raw = self.get_data("protected_groups")
        if isinstance(raw, dict):
            return {str(k): dict(v) for k, v in raw.items() if str(k).strip() and isinstance(v, dict)}
        return {}

    def _load_eviction_history(self) -> List[Dict[str, Any]]:
        raw = self.get_data("eviction_history")
        if isinstance(raw, list):
            return [dict(x) for x in raw if isinstance(x, dict)]
        return []

    def _append_eviction_history(self, entries: Sequence[Dict[str, Any]]) -> None:
        if not entries:
            return
        with self._data_lock:
            history = self._load_eviction_history()
            history = list(entries) + history
            self.save_data("eviction_history", history[:_MAX_HISTORY_RECORDS])

    def _set_last_status(self, level: str, message: str) -> None:
        with self._data_lock:
            self.save_data(
                "last_status",
                {"time": _now_str(), "level": level, "message": sanitize_text(message).strip()},
            )

    def _save_preview_snapshot(
        self,
        plan: EvictionPlan,
        cfg: EvictionConfig,
        rule_warnings: List[str],
        volume_scope: Optional[VolumeScope] = None,
    ) -> Dict[str, Any]:
        selected_keys = {g.group_key for g in plan.selected_groups}
        eligible_gb = sum(g.reclaim_gb for g in plan.eligible_groups)
        eligible_removed_gb = sum(g.phys_gb for g in plan.eligible_groups)
        candidates = []
        for g in plan.eligible_groups[:_MAX_PREVIEW_CANDIDATES]:
            row = g.to_summary_dict()
            row["planned"] = g.group_key in selected_keys
            candidates.append(row)

        snap = {
            "time": _now_str(),
            "dry_run_only": cfg.dry_run_only,
            "current_free_gb": plan.current_free_gb,
            "disk_total_gb": plan.disk_total_gb,
            "disk_source": plan.disk_source,
            "volume_scope": {
                "root_path": volume_scope.root_path if volume_scope else "",
                "device_verified": bool(volume_scope and volume_scope.device_id is not None),
                "explicit": bool(volume_scope and volume_scope.explicit_monitor_path),
                "enforced": bool(volume_scope and volume_scope.enforced),
            },
            "trigger_free_gb": cfg.trigger_free_gb,
            "target_free_gb": cfg.target_free_gb,
            "triggered": plan.triggered,
            "need_free_gb": plan.need_free_gb,
            "total_torrents": plan.total_torrents,
            "ignored_missing_count": plan.ignored_missing_count,
            "total_groups": plan.total_groups,
            "eligible_count": len(plan.eligible_groups),
            "eligible_gb": round(eligible_gb, 2),
            "eligible_removed_gb": round(eligible_removed_gb, 2),
            "planned_count": len(plan.selected_groups),
            "planned_free_gb": plan.planned_free_gb,
            "planned_removed_gb": plan.planned_removed_gb,
            "blocked_counts": plan.blocked_counts,
            "site_reclaim_stats": plan.site_reclaim_stats[:20],
            "candidates": candidates,
            "reason": plan.reason,
            "rule_warnings": rule_warnings[:10],
        }
        with self._data_lock:
            self.save_data("last_preview", snap)
        return snap

    @staticmethod
    def _same_volume_scope(a: VolumeScope, b: VolumeScope, src_a: str, src_b: str) -> bool:
        """判断清理前后两次测得的剩余空间是否属于同一磁盘作用域，避免跨盘差值失真。"""
        if a.device_id is not None and b.device_id is not None:
            return a.device_id == b.device_id
        if (a.device_id is None) != (b.device_id is None):
            return False
        if a.root_path and b.root_path:
            return a.root_path == b.root_path
        return bool(src_a and src_a == src_b)

    @staticmethod
    def _api_response(success: bool, message: str, data: Any = None) -> Dict[str, Any]:
        """MoviePilot v3 PageRender.vue 严格三键信封：仅允许 success / message / data。"""
        return {
            "success": bool(success),
            "message": sanitize_text(message or ""),
            "data": data,
        }

    # ------------------------------------------------------------------
    # 核心扫描与执行流程
    # ------------------------------------------------------------------

    def _create_adapter(self) -> UnifiedDownloaderAdapter:
        services = DownloaderHelper().get_services() or {}
        return UnifiedDownloaderAdapter(services=services)

    def _scan_and_plan(
        self,
        cfg: EvictionConfig,
        rule_warnings: List[str],
    ) -> Tuple[UnifiedDownloaderAdapter, List[Tuple[str, str, Any]], EvictionPlan, Dict[str, Any], VolumeScope]:
        adapter = self._create_adapter()
        torrents, all_services = adapter.fetch_all_torrents(cfg.downloaders)
        if cfg.downloaders:
            wanted = set(cfg.downloaders)
            disk_services = [s for s in all_services if s[0] in wanted]
            disk_torrents = [t for t in torrents if t.downloader_name in wanted]
        else:
            disk_services = all_services
            disk_torrents = torrents
        free_gb, total_gb, disk_source, volume_scope = adapter.detect_disk_space_with_scope(
            selected_services=disk_services,
            torrents=disk_torrents,
            monitor_path=cfg.monitor_path,
        )
        with self._data_lock:
            protected_keys = set(self._load_protected_groups().keys())
        # 先按全量种子归组，再对每个完整组核查磁盘卷归属与本地硬链接占用（防止跨盘组被拆删或硬链接组虚计释放量）
        prelim_groups, _ = group_torrents(
            torrents,
            cfg,
            protected_group_keys=protected_keys,
        )
        storage_checks = adapter.inspect_groups_storage(prelim_groups, volume_scope)
        plan = plan_eviction(
            torrents,
            cfg,
            current_free_gb=free_gb,
            disk_total_gb=total_gb,
            disk_source=disk_source,
            protected_group_keys=protected_keys,
            volume_scope=volume_scope,
            storage_checks=storage_checks,
        )
        snap = self._save_preview_snapshot(plan, cfg, rule_warnings, volume_scope=volume_scope)
        return adapter, all_services, plan, snap, volume_scope

    def run_scheduled(self) -> None:
        """定时任务入口：根据 dry_run_only 开关决定仅预演或按水位线执行真实淘汰。"""
        cfg, _ = self._snapshot_config()
        if not cfg.enabled:
            return
        self._run_cycle(trigger="schedule", execute=not cfg.dry_run_only)

    def _run_cycle(self, *, trigger: str, execute: bool) -> Dict[str, Any]:
        if not self._run_lock.acquire(blocking=False):
            return self._api_response(False, "已有清理任务正在运行，请稍后再试", data=None)
        try:
            cfg, rule_warnings = self._snapshot_config()
            if execute and cfg.dry_run_only:
                # 安全锁：dry_run_only=True 时绝不真实删除，刷新清单并提示用户
                _, _, plan, snap, _ = self._scan_and_plan(cfg, rule_warnings)
                msg = (
                    f"目前开着「试运行」开关，已为你刷新清理清单（当前剩余 {_fmt_size_gb(plan.current_free_gb)}，"
                    f"预计可清理 {len(plan.selected_groups)} 项 / {_fmt_size_gb(plan.planned_free_gb)}）。"
                    "确认无误后，在设置里关掉「试运行」即可真实清理。"
                )
                self._set_last_status("warning", msg)
                return self._api_response(True, msg, data={"executed": False, "preview": snap})

            if execute and rule_warnings:
                _, _, _, snap, _ = self._scan_and_plan(cfg, rule_warnings)
                msg = f"单站点规则存在语法错误（{rule_warnings[0]}），已暂停清理，请先检查配置。"
                self._set_last_status("warning", msg)
                return self._api_response(False, msg, data={"executed": False, "rule_warnings": rule_warnings, "preview": snap})

            adapter, selected_services, plan, snap, volume_scope = self._scan_and_plan(cfg, rule_warnings)
            if not execute:
                msg = (
                    f"已刷新清单：剩余 {_fmt_size_gb(plan.current_free_gb)}，可清理 {len(plan.eligible_groups)} 项"
                    f"（预计腾出 {_fmt_size_gb(snap['eligible_gb'])}），{plan.reason}"
                )
                self._set_last_status("info", msg)
                return self._api_response(True, msg, data={"executed": False, "preview": snap})

            if not plan.triggered or not plan.selected_groups:
                msg = f"检查完成：{plan.reason}"
                self._set_last_status("info", msg)
                return self._api_response(
                    True,
                    msg,
                    data={
                        "executed": False,
                        "evicted_count": 0,
                        "freed_gb": 0.0,
                        "estimated_reclaim_gb": 0.0,
                        "removed_task_gb": 0.0,
                        "free_before_gb": plan.current_free_gb,
                        "free_after_gb": plan.current_free_gb,
                        "measured_free_delta_gb": 0.0 if plan.current_free_gb is not None else None,
                        "preview": snap,
                    },
                )

            free_before_gb = plan.current_free_gb
            evicted_entries: List[Dict[str, Any]] = []
            failed_entries: List[Dict[str, Any]] = []
            estimated_reclaim_gb = 0.0
            removed_task_gb = 0.0

            for g in plan.selected_groups:
                if self._stop_event.is_set():
                    break
                # 每组执行前二次复核 dry_run_only 开关与永久保护白名单（防运行期间并发变更竞态）
                live_cfg, _ = self._snapshot_config()
                if live_cfg.dry_run_only:
                    failed_entries.append({"name": g.display_name, "reason": "运行期间重新开启了试运行开关，已中止剩余清理"})
                    break
                with self._data_lock:
                    live_protected = self._load_protected_groups()
                if g.group_key in live_protected or g.display_name in live_protected:
                    failed_entries.append({"name": g.display_name, "reason": "运行期间已设为保留不删，已跳过"})
                    continue

                ok, detail = adapter.evict_group(g, selected_services, live_cfg, volume_scope=volume_scope)
                if ok:
                    estimated_reclaim_gb += g.reclaim_gb
                    removed_task_gb += g.phys_gb
                    evicted_entries.append(
                        {
                            "time": _now_str(),
                            "trigger": trigger,
                            "group_key": g.group_key,
                            "name": g.display_name,
                            "phys_gb": round(g.phys_gb, 2),
                            "estimated_reclaim_gb": round(g.reclaim_gb, 2),
                            "hardlinked_gb": round(g.hardlinked_gb, 2),
                            "hardlink_checked": g.hardlink_checked,
                            "sites": list(g.sites),
                            "clients": list(g.clients),
                            "torrent_count": len(g.torrents),
                            "min_seed_days": round(g.min_seed_days, 1),
                            "min_idle_days": round(g.min_idle_days, 1),
                            "all_dead_tracker": g.all_dead_tracker,
                            "detail": detail,
                        }
                    )
                else:
                    failed_entries.append({"name": g.display_name, "reason": detail})

            self._append_eviction_history(evicted_entries)

            # 清理后复查一次空间与清单，严格核对同一磁盘作用域后再计算实测剩余空间变化
            free_after_gb: Optional[float] = None
            try:
                _, services_after, plan_after, snap, scope_after = self._scan_and_plan(cfg, rule_warnings)
                if self._same_volume_scope(volume_scope, scope_after, plan.disk_source, plan_after.disk_source):
                    free_after_gb = plan_after.current_free_gb
                else:
                    disk_svcs = (
                        [s for s in services_after if s[0] in set(cfg.downloaders)]
                        if cfg.downloaders
                        else services_after
                    )
                    free_after_gb = adapter.measure_scope_free_gb(disk_svcs, volume_scope)
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"SeedEvictor 清理后刷新预览失败：{sanitize_text(exc)}")

            measured_delta_gb: Optional[float] = None
            if free_before_gb is not None and free_after_gb is not None:
                measured_delta_gb = round(free_after_gb - free_before_gb, 2)

            summary = (
                f"清理完成：已移除 {len(evicted_entries)} 项（任务体积 {_fmt_size_gb(removed_task_gb)}，"
                f"预计可腾出 {_fmt_size_gb(estimated_reclaim_gb)}，实测剩余空间变化 {_fmt_delta_gb(measured_delta_gb)}）"
                + (f"，跳过 {len(failed_entries)} 项" if failed_entries else "")
            )
            self._set_last_status("warning" if failed_entries else "info", summary)

            if cfg.notify and (evicted_entries or failed_entries):
                lines = [
                    f"触发方式：{'定时检查' if trigger == 'schedule' else '手动清理'}",
                    f"本次移除：{len(evicted_entries)} 项（任务体积 {_fmt_size_gb(removed_task_gb)}，预计可腾出 {_fmt_size_gb(estimated_reclaim_gb)}）",
                    f"实测空间变化：{_fmt_size_gb(free_before_gb)} -> {_fmt_size_gb(free_after_gb)}（{_fmt_delta_gb(measured_delta_gb)}）",
                ]
                if measured_delta_gb is not None and estimated_reclaim_gb > 0 and measured_delta_gb + 1.0 < estimated_reclaim_gb:
                    lines.append("提示：下载器删文件为异步执行，若存在硬链接或正在后台删盘，实测增量会滞后或偏小。")
                if failed_entries:
                    lines.append(f"跳过/失败：{len(failed_entries)} 项")
                if evicted_entries:
                    lines.append("清理明细（前 10 项）：")
                    for item in evicted_entries[:10]:
                        est_gb = item.get("estimated_reclaim_gb", item.get("phys_gb", 0))
                        lines.append(
                            f"- {item['name']}（预计 {est_gb} GiB / 任务 {item['phys_gb']} GiB，{'/'.join(item['sites'])}，做种 {item['min_seed_days']} 天）"
                        )
                self.post_message(
                    mtype=MessageType.Plugin,
                    title="保种空间清理完成",
                    text="\n".join(lines),
                )

            return self._api_response(
                True,
                summary,
                data={
                    "executed": True,
                    "evicted_count": len(evicted_entries),
                    "failed_count": len(failed_entries),
                    "freed_gb": round(estimated_reclaim_gb, 2),
                    "estimated_reclaim_gb": round(estimated_reclaim_gb, 2),
                    "removed_task_gb": round(removed_task_gb, 2),
                    "free_before_gb": round(free_before_gb, 2) if free_before_gb is not None else None,
                    "free_after_gb": round(free_after_gb, 2) if free_after_gb is not None else None,
                    "measured_free_delta_gb": measured_delta_gb,
                    "preview": snap,
                },
            )
        except DownloaderAdapterError as exc:
            msg = str(exc)
            logger.warning(f"SeedEvictor 执行中止：{msg}")
            self._set_last_status("error", msg)
            return self._api_response(False, msg, data=None)
        except Exception as exc:  # noqa: BLE001
            msg = f"保种淘汰运行异常：{sanitize_text(exc)}"
            logger.error(msg)
            self._set_last_status("error", msg)
            return self._api_response(False, msg, data=None)
        finally:
            self._run_lock.release()

    # ------------------------------------------------------------------
    # FastAPI 路由（管理员强鉴权 + Body 绑定 + 严格三键信封）
    # ------------------------------------------------------------------

    def get_api(self) -> List[Dict[str, Any]]:
        deps = [Depends(_require_admin_api_access)]
        return [
            {
                "path": "/preview",
                "endpoint": self._api_preview,
                "methods": ["POST"],
                "allow_anonymous": True,
                "dependencies": deps,
                "summary": "只读刷新可清理清单",
            },
            {
                "path": "/execute",
                "endpoint": self._api_execute,
                "methods": ["POST"],
                "allow_anonymous": True,
                "dependencies": deps,
                "summary": "按空间阈值执行保种清理",
            },
            {
                "path": "/evict_one",
                "endpoint": self._api_evict_one,
                "methods": ["POST"],
                "allow_anonymous": True,
                "dependencies": deps,
                "summary": "手动安全清理单个候选资源",
            },
            {
                "path": "/toggle_protect",
                "endpoint": self._api_toggle_protect,
                "methods": ["POST"],
                "allow_anonymous": True,
                "dependencies": deps,
                "summary": "加入或移出永久保留名单",
            },
            {
                "path": "/clear_preview",
                "endpoint": self._api_clear_preview,
                "methods": ["POST"],
                "allow_anonymous": True,
                "dependencies": deps,
                "summary": "清空临时预览缓存（保留清理记录与永久保留名单）",
            },
        ]

    def _api_preview(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        _ = payload
        return self._run_cycle(trigger="manual_preview", execute=False)

    def _api_execute(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        _ = payload
        return self._run_cycle(trigger="manual", execute=True)

    def _api_evict_one(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        group_key = normalize_posix_path(body.get("group_key")) or str(body.get("group_key") or "").strip()
        if not group_key:
            return self._api_response(False, "缺少待清理资源标识", data=None)

        if not self._run_lock.acquire(blocking=False):
            return self._api_response(False, "已有保种淘汰任务正在运行，请稍后再试", data=None)
        try:
            cfg, rule_warnings = self._snapshot_config()
            if cfg.dry_run_only:
                msg = "目前开着「试运行」开关，请先在设置里关掉它再执行删除"
                self._set_last_status("warning", msg)
                return self._api_response(False, msg, data={"dry_run_only": True})
            if rule_warnings:
                msg = f"单站点规则存在语法错误（{rule_warnings[0]}），已暂停删除"
                self._set_last_status("warning", msg)
                return self._api_response(False, msg, data={"rule_warnings": rule_warnings})

            adapter, selected_services, plan, _, volume_scope = self._scan_and_plan(cfg, rule_warnings)
            free_before_gb = plan.current_free_gb
            target: Optional[ContentGroup] = next((g for g in plan.eligible_groups if g.group_key == group_key), None)
            if target is None:
                msg = "该资源当前已不满足清理条件或已不存在，已取消"
                return self._api_response(False, msg, data=None)

            ok, detail = adapter.evict_group(target, selected_services, cfg, volume_scope=volume_scope)
            if not ok:
                self._set_last_status("warning", detail)
                return self._api_response(False, detail, data=None)

            self._append_eviction_history(
                [
                    {
                        "time": _now_str(),
                        "trigger": "manual_one",
                        "group_key": target.group_key,
                        "name": target.display_name,
                        "phys_gb": round(target.phys_gb, 2),
                        "estimated_reclaim_gb": round(target.reclaim_gb, 2),
                        "hardlinked_gb": round(target.hardlinked_gb, 2),
                        "hardlink_checked": target.hardlink_checked,
                        "sites": list(target.sites),
                        "clients": list(target.clients),
                        "torrent_count": len(target.torrents),
                        "min_seed_days": round(target.min_seed_days, 1),
                        "min_idle_days": round(target.min_idle_days, 1),
                        "all_dead_tracker": target.all_dead_tracker,
                        "detail": detail,
                    }
                ]
            )
            free_after_gb: Optional[float] = None
            try:
                _, services_after, plan_after, snap, scope_after = self._scan_and_plan(cfg, rule_warnings)
                if self._same_volume_scope(volume_scope, scope_after, plan.disk_source, plan_after.disk_source):
                    free_after_gb = plan_after.current_free_gb
                else:
                    disk_svcs = (
                        [s for s in services_after if s[0] in set(cfg.downloaders)]
                        if cfg.downloaders
                        else services_after
                    )
                    free_after_gb = adapter.measure_scope_free_gb(disk_svcs, volume_scope)
            except Exception:  # noqa: BLE001
                snap = None

            measured_delta_gb = (
                round(free_after_gb - free_before_gb, 2)
                if (free_before_gb is not None and free_after_gb is not None)
                else None
            )

            msg = (
                f"已移除 {target.display_name}（任务体积 {_fmt_size_gb(target.phys_gb)}，"
                f"预计可腾出 {_fmt_size_gb(target.reclaim_gb)}，实测剩余空间变化 {_fmt_delta_gb(measured_delta_gb)}）"
            )
            self._set_last_status("info", msg)
            return self._api_response(
                True,
                msg,
                data={
                    "freed_gb": round(target.reclaim_gb, 2),
                    "estimated_reclaim_gb": round(target.reclaim_gb, 2),
                    "removed_task_gb": round(target.phys_gb, 2),
                    "free_before_gb": round(free_before_gb, 2) if free_before_gb is not None else None,
                    "free_after_gb": round(free_after_gb, 2) if free_after_gb is not None else None,
                    "measured_free_delta_gb": measured_delta_gb,
                    "preview": snap,
                },
            )
        except DownloaderAdapterError as exc:
            msg = str(exc)
            self._set_last_status("error", msg)
            return self._api_response(False, msg, data=None)
        except Exception as exc:  # noqa: BLE001
            msg = f"单组淘汰运行异常：{sanitize_text(exc)}"
            logger.error(msg)
            self._set_last_status("error", msg)
            return self._api_response(False, msg, data=None)
        finally:
            self._run_lock.release()

    def _api_toggle_protect(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        group_key = normalize_posix_path(body.get("group_key")) or str(body.get("group_key") or "").strip()
        action = str(body.get("action") or "protect").strip().lower()
        name = str(body.get("name") or "").strip()
        if not group_key:
            return self._api_response(False, "缺少资源标识", data=None)
        if action not in ("protect", "unprotect"):
            return self._api_response(False, f"不支持的操作类型：{action}", data=None)

        with self._data_lock:
            protected = self._load_protected_groups()
            if action == "protect":
                protected[group_key] = {
                    "group_key": group_key,
                    "name": name or group_key.rsplit("/", 1)[-1],
                    "added_at": _now_str(),
                }
                msg = f"已设为保留，后续不会自动清理：{protected[group_key]['name']}"
            else:
                removed = protected.pop(group_key, None)
                label = (removed or {}).get("name") or name or group_key
                msg = f"已取消保留：{label}"
            self.save_data("protected_groups", protected)

            # 同步更新本地预览缓存列表（避免刷新前仍显示已保护项）
            preview = self.get_data("last_preview")
            if isinstance(preview, dict) and action == "protect":
                cands = [c for c in (preview.get("candidates") or []) if c.get("group_key") != group_key]
                preview["candidates"] = cands
                self.save_data("last_preview", preview)

        return self._api_response(True, msg, data={"protected_count": len(protected)})

    def _api_clear_preview(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        """仅清理临时预览缓存，绝不清空历史记录与永久保留名单。"""
        _ = payload
        with self._data_lock:
            self.save_data("last_preview", {})
        return self._api_response(True, "已清空临时预览缓存（历史记录与永久保留名单未受影响）", data={"cleared": True})

    # ------------------------------------------------------------------
    # Vuetify 配置表单与详情页（平实中文、视觉优先、无嵌套外框）
    # ------------------------------------------------------------------

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        dl_items: List[Dict[str, str]] = []
        try:
            services = DownloaderHelper().get_services() or {}
            for name, svc in services.items():
                stype = str(getattr(svc, "type", "") or "").lower()
                if stype in ("qbittorrent", "transmission") and name:
                    dl_items.append({"title": f"{name} ({stype})", "value": str(name)})
        except Exception:  # noqa: BLE001
            pass

        site_items: List[Dict[str, str]] = [
            {
                "title": f"{s['name']} ({s['domain']})" if s.get("domain") else s["name"],
                "value": s["name"],
            }
            for s in _load_host_sites()
        ]

        form = [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "enabled", "label": "启用定时清理"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "dry_run_only", "label": "试运行（只预览不删文件）"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "require_organized_tag", "label": "只清理已整理的种子"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "evict_dead_trackers", "label": "优先清理失效死种"}}],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "downloaders",
                                            "label": "监控下载器（留空为全部）",
                                            "items": dl_items,
                                            "multiple": True,
                                            "chips": True,
                                            "clearable": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "cron", "label": "定时检查时间（Cron）", "placeholder": "30 4 * * *"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "monitor_path",
                                            "label": "监控与清理目录（多盘必填，留空按下载器默认盘）",
                                            "placeholder": "例如 /vol1/downloads；只清理该盘上的种子",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VTextField", "props": {"model": "trigger_free_gb", "label": "剩余低于多少开始清理（GiB）", "type": "number"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VTextField", "props": {"model": "target_free_gb", "label": "清理到剩余多少停止（GiB）", "type": "number"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VTextField", "props": {"model": "max_evict_gb_per_run", "label": "单次最多释放空间（GiB）", "type": "number"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VTextField", "props": {"model": "max_evict_groups_per_run", "label": "单次最多清理数量", "type": "number"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VTextField", "props": {"model": "min_seed_days", "label": "至少做种满几天", "type": "number"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VTextField", "props": {"model": "min_idle_days", "label": "至少几天无上传", "type": "number"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VTextField", "props": {"model": "size_exponent", "label": "大文件优先度（默认 0.85）", "type": "number", "step": "0.05"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "notify", "label": "清理完成发通知"}}],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VTextField", "props": {"model": "organized_tags", "label": "已整理标签（逗号分隔）"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VTextField", "props": {"model": "protect_tags", "label": "免删保护标签（逗号分隔）"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "ignore_missing_data_torrents", "label": "忽略找不到文件的失效种子"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "skip_hardlinked_groups", "label": "跳过本地硬链接文件（删后不腾空间）"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "protected_sites",
                                            "label": "不清理的站点（选填）",
                                            "items": site_items,
                                            "multiple": True,
                                            "chips": True,
                                            "clearable": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "priority_sites",
                                            "label": "尽量保留的站点（选填）",
                                            "items": site_items,
                                            "multiple": True,
                                            "chips": True,
                                            "clearable": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "priority_site_min_days",
                                            "label": "尽量保留站点至少做种（天）",
                                            "type": "number",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "priority_site_weight",
                                            "label": "尽量保留站点优先系数（越大越留）",
                                            "type": "number",
                                            "step": "0.1",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                ],
            }
        ]

        defaults = {
            "enabled": False,
            "dry_run_only": True,
            "cron": "30 4 * * *",
            "downloaders": [],
            "monitor_path": "",
            "trigger_free_gb": 1500,
            "target_free_gb": 3000,
            "max_evict_gb_per_run": 1500,
            "max_evict_groups_per_run": 80,
            "require_organized_tag": True,
            "organized_tags": "已整理",
            "protect_tags": "保种,KEEP,pin",
            "min_seed_days": 30,
            "min_idle_days": 15,
            "size_exponent": 0.85,
            "evict_dead_trackers": True,
            "ignore_missing_data_torrents": True,
            "skip_hardlinked_groups": True,
            "protected_sites": [],
            "priority_sites": [],
            "priority_site_min_days": 60,
            "priority_site_weight": 2.0,
            "notify": True,
        }
        return form, defaults

    @staticmethod
    def _build_stat_card(title: str, value: str, subtitle: str, color: str) -> dict:
        return {
            "component": "VCol",
            "props": {"cols": 6, "md": 3},
            "content": [
                {
                    "component": "VCard",
                    "props": {"variant": "tonal", "color": color},
                    "content": [
                        {
                            "component": "VCardText",
                            "props": {"class": "py-3 px-4"},
                            "content": [
                                {"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": title},
                                {"component": "div", "props": {"class": "text-h6 font-weight-bold mt-1"}, "text": value},
                                {"component": "div", "props": {"class": "text-caption text-medium-emphasis mt-1"}, "text": subtitle},
                            ],
                        }
                    ],
                }
            ],
        }

    @staticmethod
    def _probe_live_free_gb(cfg: EvictionConfig, preview: Dict[str, Any]) -> Tuple[Optional[float], str]:
        """打开详情页时优先实时读取监控目录剩余空间（本地 statvfs <1ms，避免展示清理后异步删盘前的滞后快照）。"""
        candidates: List[str] = []
        mp = normalize_posix_path(cfg.monitor_path)
        if mp:
            candidates.append(mp)
        else:
            scope = preview.get("volume_scope")
            if isinstance(scope, dict) and scope.get("device_verified"):
                rp = normalize_posix_path(scope.get("root_path"))
                if rp:
                    candidates.append(rp)

        for path in candidates:
            if not path or not os.path.exists(path):
                continue
            try:
                du = shutil.disk_usage(path)
                return round(du.free / float(1024 ** 3), 2), f"实时 · {path}"
            except OSError:
                continue
        return None, ""

    def get_page(self) -> List[dict]:
        plugin_id = self.__class__.__name__
        cfg, live_rule_warnings = self._snapshot_config()
        with self._data_lock:
            preview = dict(self.get_data("last_preview") or {})
            history = self._load_eviction_history()
            protected = self._load_protected_groups()
            last_status = dict(self.get_data("last_status") or {})

        total_freed_gb = sum(
            float(x.get("estimated_reclaim_gb") if x.get("estimated_reclaim_gb") is not None else (x.get("phys_gb") or 0.0))
            for x in history
        )
        snap_free = preview.get("current_free_gb")
        live_free, live_disk_src = self._probe_live_free_gb(cfg, preview)
        has_live_free = live_free is not None
        cur_free = live_free if has_live_free else snap_free

        elig_gb = preview.get("eligible_gb")
        elig_cnt = int(preview.get("eligible_count") or 0)
        plan_gb = preview.get("planned_free_gb")
        plan_cnt = int(preview.get("planned_count") or 0)
        snap_triggered = bool(preview.get("triggered"))
        triggered = (live_free < cfg.trigger_free_gb) if has_live_free else snap_triggered
        stale_triggered_recovered = bool(has_live_free and snap_triggered and not triggered)

        free_sub = f"低于 {_fmt_size_gb(cfg.trigger_free_gb)} 清理 · 目标 {_fmt_size_gb(cfg.target_free_gb)}"
        pool_val = f"{_fmt_size_gb(elig_gb)}" if preview.get("time") else "未检查"
        pool_sub = f"{elig_cnt} 项符合清理条件" if preview.get("time") else "点右上角刷新清单"
        if has_live_free and not triggered:
            plan_val = "空间充足"
            plan_sub = "无需清理（当前空间已达标）"
        elif has_live_free and triggered and (not preview.get("time") or not snap_triggered):
            plan_val = "待刷新"
            plan_sub = "剩余空间已低于清理线，点刷新清单查看"
        elif preview.get("time") and triggered:
            plan_val = f"{_fmt_size_gb(plan_gb)}"
            plan_sub = f"预计清理 {plan_cnt} 项（{'试运行' if cfg.dry_run_only else '真实清理'}）"
        elif preview.get("time"):
            plan_val = "空间充足"
            plan_sub = f"无需清理（{'试运行' if cfg.dry_run_only else '真实清理'}）"
        else:
            plan_val = "-"
            plan_sub = "当前为试运行模式" if cfg.dry_run_only else "已开启真实清理"

        pages: List[dict] = [
            {
                "component": "VRow",
                "props": {"class": "mb-3"},
                "content": [
                    self._build_stat_card("当前剩余空间", _fmt_size_gb(cur_free), free_sub, "deep-orange" if triggered else "teal"),
                    self._build_stat_card("预计可清理", pool_val, pool_sub, "indigo"),
                    self._build_stat_card("本次预计腾出", plan_val, plan_sub, "amber" if triggered else "blue-grey"),
                    self._build_stat_card("累计预计腾出", _fmt_size_gb(total_freed_gb), f"已删 {len(history)} 项 · 保留 {len(protected)} 项", "green"),
                ],
            }
        ]

        if last_status.get("message") and str(last_status.get("level") or "") in ("warning", "error"):
            pages.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": str(last_status.get("level")),
                        "variant": "tonal",
                        "density": "compact",
                        "class": "mb-3",
                        "text": f"[{last_status.get('time', '')}] {last_status.get('message', '')}",
                    },
                }
            )

        rule_warnings = live_rule_warnings or (preview.get("rule_warnings") or [])
        if rule_warnings:
            pages.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": "warning",
                        "variant": "tonal",
                        "density": "compact",
                        "class": "mb-3",
                        "text": "单站点规则存在语法提示（真实清理已自动暂停）：" + "；".join(str(w) for w in rule_warnings[:3]),
                    },
                }
            )

        action_btns = [
            {
                "component": "VBtn",
                "props": {"variant": "outlined", "size": "small", "rounded": "lg"},
                "text": "刷新清单",
                "events": {"click": {"api": f"plugin/{plugin_id}/preview", "method": "post"}},
            },
            {
                "component": "VBtn",
                "props": {"variant": "flat", "color": "primary", "size": "small", "rounded": "lg"},
                "text": "立即清理",
                "events": {"click": {"api": f"plugin/{plugin_id}/execute", "method": "post"}},
            },
        ]

        candidates = preview.get("candidates") or []
        pages.append(
            {
                "component": "div",
                "props": {"class": "d-flex align-center justify-space-between mb-2"},
                "content": [
                    {
                        "component": "div",
                        "props": {"class": "text-subtitle-1 font-weight-bold"},
                        "text": f"建议清理清单（优先清理大体积、单站、长期无上传，展示前 {min(len(candidates), 25)} 项）",
                    },
                    {"component": "div", "props": {"class": "d-flex ga-2"}, "content": action_btns},
                ],
            }
        )

        if preview.get("time"):
            ign_cnt = int(preview.get("ignored_missing_count") or 0)
            ign_txt = f"（已忽略 {ign_cnt} 个文件缺失的失效种子）" if ign_cnt else ""
            blocked = preview.get("blocked_counts") or {}
            extra_notes: List[str] = []
            other_vol = int(blocked.get("不在监控磁盘内") or 0)
            unk_vol = int(blocked.get("无法确认所在磁盘") or 0)
            hl_skip = int(blocked.get("本地硬链接占用，删后不释放空间") or 0)
            if other_vol:
                extra_notes.append(f"排除其他磁盘 {other_vol} 项")
            if unk_vol:
                extra_notes.append(f"未确认磁盘 {unk_vol} 项已跳过")
            if hl_skip:
                extra_notes.append(f"硬链接占用 {hl_skip} 项已跳过")
            extra_txt = f" · {' / '.join(extra_notes)}" if extra_notes else ""
            if stale_triggered_recovered:
                meta_text = (
                    f"上次检查：{preview.get('time')}（当时剩余 {_fmt_size_gb(snap_free)}） · "
                    f"空间读取：{live_disk_src}（当前空间充足） · "
                    f"共 {preview.get('total_groups', 0)} 份资源{ign_txt}{extra_txt}"
                )
            else:
                meta_text = (
                    f"上次检查：{preview.get('time')} · 空间读取：{live_disk_src or preview.get('disk_source') or '未知'} · "
                    f"共 {preview.get('total_groups', 0)} 份资源{ign_txt}{extra_txt} · {preview.get('reason') or ''}"
                )
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-caption text-medium-emphasis mb-2"},
                    "text": meta_text,
                }
            )

        if candidates:
            c_rows = []
            for item in candidates[:25]:
                gkey = str(item.get("group_key") or "")
                gname = str(item.get("name") or gkey)
                sites_txt = " / ".join(item.get("sites") or [])
                clients_txt = "+".join(item.get("clients") or [])
                is_planned = bool(item.get("planned")) and not stale_triggered_recovered
                badge = "失效死种" if item.get("all_dead_tracker") else ("待清理" if is_planned else "备选")
                ops = [
                    {
                        "component": "VBtn",
                        "props": {"variant": "text", "size": "x-small", "color": "primary"},
                        "text": "保留不删",
                        "events": {
                            "click": {
                                "api": f"plugin/{plugin_id}/toggle_protect",
                                "method": "post",
                                "params": {"group_key": gkey, "name": gname, "action": "protect"},
                            }
                        },
                    }
                ]
                if not cfg.dry_run_only:
                    ops.append(
                        {
                            "component": "VBtn",
                            "props": {"variant": "text", "size": "x-small", "color": "deep-orange"},
                            "text": "立即删掉",
                            "events": {
                                "click": {
                                    "api": f"plugin/{plugin_id}/evict_one",
                                    "method": "post",
                                    "params": {"group_key": gkey},
                                }
                            },
                        }
                    )
                t_cnt = int(item.get("torrent_count") or 1)
                site_cell = f"{sites_txt}（{clients_txt} · {t_cnt}个种子）" if t_cnt > 1 else f"{sites_txt}（{clients_txt}）"
                phys_gb = item.get("phys_gb", 0)
                rec_gb = item.get("reclaim_gb", phys_gb)
                hl_gb = float(item.get("hardlinked_gb") or 0.0)
                size_cell = (
                    f"约 {rec_gb} / {phys_gb} GiB（含硬链接）"
                    if item.get("hardlink_checked") and hl_gb > 0
                    else f"{phys_gb} GiB"
                )
                c_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": badge},
                            {"component": "td", "text": gname[:48]},
                            {"component": "td", "text": site_cell},
                            {"component": "td", "text": size_cell},
                            {"component": "td", "text": f"做种 {item.get('min_seed_days', 0)} 天 / 闲置 {item.get('min_idle_days', 0)} 天"},
                            {"component": "td", "text": f"{item.get('uploaded_gb', 0)} GiB"},
                            {"component": "td", "content": ops},
                        ],
                    }
                )
            pages.append(
                {
                    "component": "VTable",
                    "props": {"density": "compact", "class": "mb-4"},
                    "content": [
                        {
                            "component": "thead",
                            "content": [
                                {
                                    "component": "tr",
                                    "content": [
                                        {"component": "th", "text": "状态"},
                                        {"component": "th", "text": "资源名称"},
                                        {"component": "th", "text": "来源站点"},
                                        {"component": "th", "text": "大小"},
                                        {"component": "th", "text": "做种 / 闲置"},
                                        {"component": "th", "text": "累计上传"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": c_rows},
                    ],
                }
            )
        else:
            empty_msg = (
                "当前没有符合清理条件的资源。"
                if preview.get("time")
                else "还没有检查记录，点右上角「刷新清单」就能查看哪些老种子可以清理。"
            )
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-body-2 text-medium-emphasis mb-4"},
                    "text": empty_msg,
                }
            )

        # 区块 2：各站点可清理空间
        site_stats = preview.get("site_reclaim_stats") or []
        if site_stats:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": "各站点可清理空间",
                }
            )
            s_rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "text": str(s.get("site") or "-")},
                        {"component": "td", "text": f"{s.get('groups', 0)} 项"},
                        {"component": "td", "text": _fmt_size_gb(float(s.get("size_gb") or 0.0))},
                        {"component": "td", "text": str(s.get("rule") or "默认")},
                    ],
                }
                for s in site_stats[:15]
            ]
            pages.append(
                {
                    "component": "VTable",
                    "props": {"density": "compact", "class": "mb-4"},
                    "content": [
                        {
                            "component": "thead",
                            "content": [
                                {
                                    "component": "tr",
                                    "content": [
                                        {"component": "th", "text": "站点"},
                                        {"component": "th", "text": "数量"},
                                        {"component": "th", "text": "占用空间"},
                                        {"component": "th", "text": "策略"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": s_rows},
                    ],
                }
            )

        # 区块 3：已设为保留的资源
        if protected:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": f"已设为保留的资源（共 {len(protected)} 项）",
                }
            )
            p_rows = []
            for gkey, item in list(protected.items())[:30]:
                p_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": str(item.get("name") or gkey)},
                            {"component": "td", "text": str(item.get("added_at") or "-")},
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "medium-emphasis"},
                                        "text": "取消保留",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/toggle_protect",
                                                "method": "post",
                                                "params": {"group_key": gkey, "action": "unprotect"},
                                            }
                                        },
                                    }
                                ],
                            },
                        ],
                    }
                )
            pages.append(
                {
                    "component": "VTable",
                    "props": {"density": "compact", "class": "mb-4"},
                    "content": [
                        {
                            "component": "thead",
                            "content": [
                                {
                                    "component": "tr",
                                    "content": [
                                        {"component": "th", "text": "资源名称"},
                                        {"component": "th", "text": "加入时间"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": p_rows},
                    ],
                }
            )

        # 区块 4：清理记录
        if history:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": f"最近清理记录（累计 {len(history)} 项，展示最近 20 条）",
                }
            )
            h_rows = []
            for h in history[:20]:
                h_phys_val = float(h.get("phys_gb") or 0.0)
                h_est = h.get("estimated_reclaim_gb")
                if h_est is not None and abs(float(h_est) - h_phys_val) >= 0.05:
                    h_size_txt = f"预计 {h_est} / 任务 {h_phys_val} GiB"
                else:
                    h_size_txt = f"{h_phys_val} GiB"
                h_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": str(h.get("time") or "-")},
                            {"component": "td", "text": str(h.get("name") or "-")[:48]},
                            {"component": "td", "text": " / ".join(h.get("sites") or [])},
                            {"component": "td", "text": h_size_txt},
                            {"component": "td", "text": f"做种 {h.get('min_seed_days', 0)} 天 / 闲置 {h.get('min_idle_days', 0)} 天"},
                        ],
                    }
                )
            pages.append(
                {
                    "component": "VTable",
                    "props": {"density": "compact"},
                    "content": [
                        {
                            "component": "thead",
                            "content": [
                                {
                                    "component": "tr",
                                    "content": [
                                        {"component": "th", "text": "时间"},
                                        {"component": "th", "text": "资源名称"},
                                        {"component": "th", "text": "来源站点"},
                                        {"component": "th", "text": "释放空间"},
                                        {"component": "th", "text": "做种 / 闲置"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": h_rows},
                    ],
                }
            )

        return pages
