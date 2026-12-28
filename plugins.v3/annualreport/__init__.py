"""MoviePilot v3 插件：年度观影报告（融合 MoviePilot 自动化战绩 + Emby 多人观影 + 宿主 AI 工具编排）。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import hashlib
import io
from pathlib import Path
import re
import shutil
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote
import zipfile
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from apscheduler.triggers.cron import CronTrigger
from fastapi import Depends, HTTPException, Request, Response
from fastapi.responses import HTMLResponse, StreamingResponse
from starlette import status

from app.schemas.types import MessageType
from app.sdk.config import settings
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase
from app.sdk.services import MediaServerHelper

from .analyzer_18 import Catalog18Index, analyze_emby18_snapshot, extract_sessions18
from .analyzer_main import CatalogIndex, analyze_snapshot, extract_sessions
from .collector import (
    EmbyReportClient,
    _SYSTEM_MP_SOURCES,
    collect_mp_ops_stats,
    discover_mp_identity_options,
    emby_identity_field_key,
    merge_identity_mappings,
    parse_playback_activity_entry,
    sanitize_secret_text,
)
from .composer import (
    LLM_THINKING_ITEMS,
    HostLLMRunner,
    compose_report_with_host_llm,
    normalize_llm_model,
    normalize_thinking_level,
)
from .renderer import (
    collect_needed_covers18,
    collect_needed_poster_ids,
    write_all_emby18_reports,
    write_all_main_reports,
)

_REPORT_CSP = (
    "default-src 'none'; "
    "style-src 'unsafe-inline'; "
    "script-src 'unsafe-inline'; "
    "img-src data:; "
    "font-src data:; "
    "frame-ancestors 'self';"
)


def _resolve_host_tz() -> Any:
    tz_name = str(getattr(settings, "TZ", "") or "").strip()
    if tz_name:
        try:
            return ZoneInfo(tz_name)
        except (ZoneInfoNotFoundError, ValueError):
            pass
    return timezone.utc


def _safe_int(value: Any, default: int, min_val: int, max_val: int) -> int:
    if isinstance(value, bool):
        return default
    try:
        num = int(value)
    except (TypeError, ValueError):
        return default
    return max(min_val, min(max_val, num))


def _safe_float(value: Any, default: float, min_val: float, max_val: float) -> float:
    if isinstance(value, bool):
        return default
    try:
        num = float(value)
    except (TypeError, ValueError):
        return default
    return max(min_val, min(max_val, num))


def _slugify_server(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", (name or "emby").strip()).strip("_").lower()
    digest = hashlib.sha1((name or "emby").encode("utf-8")).hexdigest()[:6]
    return f"{cleaned}_{digest}" if cleaned else f"srv_{digest}"


_EMBY18_NAME_RE = re.compile(r"(?:18\+|emby18|\badult\b|\bjav\b|\bav\b)", re.I)


def _import_host_security():
    """优先从 MoviePilot v3 公共 SDK 门面导入安全校验依赖。"""
    try:
        from app.sdk.security import verify_resource_token, verify_token

        return verify_resource_token, verify_token
    except Exception:
        from app.adapters.web.security.access import verify_resource_token, verify_token

        return verify_resource_token, verify_token


def _require_admin_api_access(request: Request, response: Response) -> Any:
    """写操作接口鉴权：仅接受 Bearer JWT / X-API-KEY（拒绝裸 Cookie 防止 POST CSRF），且强校验 super_user。"""
    try:
        _, verify_token = _import_host_security()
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
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="仅管理员可执行报告生成或缓存清理")
    return payload


def _require_authenticated_mp_user(request: Request, response: Response) -> Any:
    """已登录 MoviePilot 用户鉴权（兼容浏览器 HttpOnly Cookie 与 Bearer / X-API-KEY），不限制管理员身份。"""
    try:
        verify_resource_token, verify_token = _import_host_security()
    except Exception as exc:  # pragma: no cover
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="认证服务不可用") from exc

    project_name = str(getattr(settings, "PROJECT_NAME", "") or "MoviePilot")
    cookie_token = request.cookies.get(project_name) if project_name else None
    payload = None
    if cookie_token:
        try:
            payload = verify_resource_token(cookie_token)
        except HTTPException:
            payload = None

    if payload is None:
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
    return payload


def _require_admin_report_access(request: Request, response: Response) -> Any:
    """只读预览与下载鉴权：兼容浏览器 HttpOnly 资源 Cookie 与 Bearer / X-API-KEY，且强校验 super_user。"""
    payload = _require_authenticated_mp_user(request, response)
    if not getattr(payload, "super_user", False):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="仅管理员可查看或下载全局或其他成员报告")
    return payload


def _filter_snapshot_excluded_users(snapshot: Dict[str, Any], excluded_set: set[str]) -> Dict[str, Any]:
    """在分析之前统一剥离被排除用户的日志、已看与收藏记录，确保全局统计/奖项/工具与缓存指纹口径一致。"""
    if not excluded_set:
        return snapshot

    excluded_ids: set[str] = set()
    kept_users: List[Dict[str, Any]] = []
    for u in snapshot.get("users") or []:
        if not isinstance(u, dict):
            continue
        uid = str(u.get("id") or "")
        uname = str(u.get("name") or "")
        if uname.casefold() in excluded_set or (uid and uid.casefold() in excluded_set):
            if uid:
                excluded_ids.add(uid)
            continue
        kept_users.append(u)

    kept_logs: List[Dict[str, Any]] = []
    for row in snapshot.get("activity_logs") or []:
        if not isinstance(row, dict):
            continue
        uid = str(row.get("user_id") or "")
        if uid and uid in excluded_ids:
            continue
        parsed = parse_playback_activity_entry(row)
        if parsed and parsed[0].casefold() in excluded_set:
            continue
        kept_logs.append(row)

    out = dict(snapshot)
    out["users"] = kept_users
    out["activity_logs"] = kept_logs
    out["user_played"] = {
        k: v for k, v in (snapshot.get("user_played") or {}).items()
        if str(k).casefold() not in excluded_set
    }
    out["user_favorites"] = {
        k: v for k, v in (snapshot.get("user_favorites") or {}).items()
        if str(k).casefold() not in excluded_set
    }
    return out


_HOST_LLM_MODELS_CACHE_LOCK = threading.Lock()
_HOST_LLM_MODELS_CACHE: Dict[Tuple[str, str, str, bool], Tuple[float, List[str]]] = {}
_HOST_LLM_MODELS_TTL = 300.0
_HOST_LLM_MODELS_NEG_TTL = 45.0
_HOST_LLM_MODELS_MAX_ENTRIES = 32
_SETTING_MISSING = object()


def _get_host_llm_setting(key: str, default: Any = None) -> Any:
    try:
        from app.runtime.settings import get_runtime_setting

        val = get_runtime_setting(key, _SETTING_MISSING)
        if val is not _SETTING_MISSING and val is not None:
            return val
    except Exception:  # noqa: BLE001
        pass
    val = getattr(settings, key, _SETTING_MISSING)
    if val is not _SETTING_MISSING and val is not None:
        return val
    return default


def _discover_host_llm_models(extra_model: str = "") -> Tuple[List[str], str]:
    """尝试读取 MoviePilot 当前大模型服务商的可用模型列表（带缓存、失败负缓存与 3 秒超时兜底）。"""
    provider = str(_get_host_llm_setting("LLM_PROVIDER", "") or "").strip().lower()
    default_model = str(_get_host_llm_setting("LLM_MODEL", "") or "").strip()
    base_url = str(_get_host_llm_setting("LLM_BASE_URL", "") or "").strip()
    preset = str(_get_host_llm_setting("LLM_BASE_URL_PRESET", "") or "").strip()
    api_key = _get_host_llm_setting("LLM_API_KEY", None)
    user_agent = _get_host_llm_setting("LLM_USER_AGENT", None)
    use_proxy = _get_host_llm_setting("LLM_USE_PROXY", None)

    models: List[str] = []
    if provider:
        cache_key = (provider, base_url, preset, bool(api_key))
        now = time.monotonic()
        cached_models: Optional[List[str]] = None
        with _HOST_LLM_MODELS_CACHE_LOCK:
            hit = _HOST_LLM_MODELS_CACHE.get(cache_key)
            if hit is not None and now < hit[0]:
                cached_models = list(hit[1])

        if cached_models is not None:
            models = cached_models
        else:
            fetched: List[str] = []
            try:
                from app.agent.llm.helper import LLMHelper

                async def _fetch() -> Any:
                    return await asyncio.wait_for(
                        LLMHelper().get_models(
                            provider=provider,
                            api_key=api_key,
                            base_url=base_url or None,
                            base_url_preset=preset or None,
                            user_agent=user_agent,
                            use_proxy=use_proxy,
                        ),
                        timeout=2.8,
                    )

                raw_list = HostLLMRunner._run_coro_sync(_fetch(), timeout=3.0)
                if isinstance(raw_list, (list, tuple, set)):
                    for item in raw_list:
                        if isinstance(item, bool) or item is None:
                            continue
                        if isinstance(item, dict):
                            raw_id = item.get("id")
                            mid = "" if isinstance(raw_id, bool) or raw_id is None else str(raw_id).strip()
                        else:
                            mid = str(item).strip()
                        if mid and mid not in fetched:
                            fetched.append(mid)
            except Exception:  # noqa: BLE001
                fetched = []

            models = fetched
            ttl = _HOST_LLM_MODELS_TTL if fetched else _HOST_LLM_MODELS_NEG_TTL
            expires_at = time.monotonic() + ttl
            with _HOST_LLM_MODELS_CACHE_LOCK:
                cur_now = time.monotonic()
                expired_keys = [k for k, (exp, _v) in _HOST_LLM_MODELS_CACHE.items() if exp <= cur_now]
                for k in expired_keys:
                    _HOST_LLM_MODELS_CACHE.pop(k, None)
                if len(_HOST_LLM_MODELS_CACHE) >= _HOST_LLM_MODELS_MAX_ENTRIES and cache_key not in _HOST_LLM_MODELS_CACHE:
                    oldest_key = min(_HOST_LLM_MODELS_CACHE, key=lambda k: _HOST_LLM_MODELS_CACHE[k][0])
                    _HOST_LLM_MODELS_CACHE.pop(oldest_key, None)
                _HOST_LLM_MODELS_CACHE[cache_key] = (expires_at, list(fetched))

    merged: List[str] = []
    for cand in (default_model, normalize_llm_model(extra_model), *models):
        c = str(cand or "").strip()
        if c and c not in merged:
            merged.append(c)
    return merged, default_model


class AnnualReport(_PluginBase):
    plugin_name = "年度观影报告"
    plugin_desc = (
        "关联 MoviePilot 用户点片、订阅与 PT 站点运维数据和 Emby 多人观影记录，"
        "复用宿主 AI 编排生成管理员全局年度报告与成员独立 HTML 年鉴，支持成员自助查阅与定向推送。"
    )
    plugin_icon = "statistic.png"
    plugin_version = "1.5.1"
    plugin_author = "EkkoG"
    author_url = "https://github.com/EkkoG"
    plugin_config_prefix = "annualreport_"
    plugin_order = 26
    auth_level = 2

    def __init__(self) -> None:
        super().__init__()
        self._config_lock = threading.Lock()
        self._run_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._running = False
        self._worker_thread: Optional[threading.Thread] = None

        self._enabled = False
        self._server = ""
        self._report_mode = "auto"  # auto / main / emby18
        self._year = 0  # 0 = current year
        self._enable_llm = True
        self._llm_model = ""
        self._llm_thinking_level = "auto"
        self._include_mp_ops = True
        self._min_minutes = 5.0
        self._cron = "0 9 25 12 *"
        self._notify = True
        self._excluded_users = ""
        self._user_identity_map = ""
        self._idmap_fields: Dict[str, Any] = {}

    def init_plugin(self, config: Optional[dict] = None) -> None:
        self._stop_event.clear()
        cfg = config if isinstance(config, dict) else {}
        with self._config_lock:
            self._enabled = bool(cfg.get("enabled", False))
            self._server = str(cfg.get("server") or "").strip()
            mode = str(cfg.get("report_mode") or "auto").strip().lower()
            self._report_mode = mode if mode in ("auto", "main", "emby18") else "auto"
            self._year = _safe_int(cfg.get("year"), 0, 0, 2100)
            self._enable_llm = bool(cfg.get("enable_llm", True))
            self._llm_model = normalize_llm_model(cfg.get("llm_model"))
            self._llm_thinking_level = normalize_thinking_level(cfg.get("llm_thinking_level"))
            self._include_mp_ops = bool(cfg.get("include_mp_ops", True))
            self._min_minutes = _safe_float(cfg.get("min_minutes"), 5.0, 1.0, 120.0)
            self._cron = str(cfg.get("cron") or "0 9 25 12 *").strip()
            self._notify = bool(cfg.get("notify", True))
            self._excluded_users = str(cfg.get("excluded_users") or "").strip()
            self._user_identity_map = str(cfg.get("user_identity_map") or "").strip()
            self._idmap_fields = {
                str(k): v
                for k, v in cfg.items()
                if isinstance(k, str) and k.startswith("idmap_") and isinstance(v, list)
            }

    def get_state(self) -> bool:
        with self._config_lock:
            return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        with self._config_lock:
            enabled = self._enabled
            cron_expr = self._cron
        if not enabled or not cron_expr:
            return []
        try:
            trigger = CronTrigger.from_crontab(cron_expr, timezone=settings.TZ)
            return [
                {
                    "id": f"{self.__class__.__name__}_schedule",
                    "name": "年度观影报告定时生成",
                    "trigger": trigger,
                    "func": self.run_scheduled_generate,
                    "kwargs": {},
                }
            ]
        except Exception as exc:
            logger.error(f"[AnnualReport] 定时表达式无效 ({cron_expr}): {exc}")
            return []

    def stop_service(self) -> None:
        self._stop_event.set()

    # ------------------------------------------------------------------
    # HTTP API 路由
    # ------------------------------------------------------------------

    def get_api(self) -> List[Dict[str, Any]]:
        admin_read_dep = [Depends(_require_admin_report_access)]
        admin_write_dep = [Depends(_require_admin_api_access)]
        return [
            {
                "path": "/generate",
                "endpoint": self.api_generate,
                "allow_anonymous": True,
                "dependencies": admin_write_dep,
                "methods": ["POST"],
                "summary": "后台生成年度观影报告（仅管理员，刷新数据并运行 AI 编排）",
            },
            {
                "path": "/rerender",
                "endpoint": self.api_rerender,
                "allow_anonymous": True,
                "dependencies": admin_write_dep,
                "methods": ["POST"],
                "summary": "使用缓存快速重渲报告（仅管理员，0 次 AI 调用）",
            },
            {
                "path": "/clear_cache",
                "endpoint": self.api_clear_cache,
                "allow_anonymous": True,
                "dependencies": admin_write_dep,
                "methods": ["POST"],
                "summary": "清理临时数据与 AI 缓存（仅管理员，保留已生成的报告）",
            },
            {
                "path": "/push_user/{username}",
                "endpoint": self.api_push_single_user,
                "allow_anonymous": True,
                "dependencies": admin_write_dep,
                "methods": ["POST"],
                "summary": "向单个已绑定微信/TG 的成员发送离线 HTML 年度报告附件（仅管理员触发）",
            },
            {
                "path": "/push_users",
                "endpoint": self.api_push_users,
                "allow_anonymous": True,
                "dependencies": admin_write_dep,
                "methods": ["POST"],
                "summary": "批量向所有已绑定微信/TG 的成员发送各自离线 HTML 年度报告附件（仅管理员触发）",
            },
            {
                "path": "/my_report",
                "endpoint": self.api_my_report,
                "allow_anonymous": True,
                "methods": ["GET"],
                "summary": "已登录 MoviePilot 用户自助查阅仅属于自己的个人年度报告（严格身份隔离）",
            },
            {
                "path": "/view/{server_slug}/{year}/{filepath:path}",
                "endpoint": self.api_view_report,
                "allow_anonymous": True,
                "dependencies": admin_read_dep,
                "methods": ["GET"],
                "summary": "浏览器在线预览生成的年度报告 HTML（管理员鉴权）",
            },
            {
                "path": "/download/{server_slug}/{year}/{filepath:path}",
                "endpoint": self.api_download_report,
                "allow_anonymous": True,
                "dependencies": admin_read_dep,
                "methods": ["GET"],
                "summary": "下载单份离线 HTML 报告（管理员鉴权）",
            },
            {
                "path": "/download_zip/{server_slug}/{year}",
                "endpoint": self.api_download_zip,
                "allow_anonymous": True,
                "dependencies": admin_read_dep,
                "methods": ["GET"],
                "summary": "打包下载全部全局与个人报告 ZIP（管理员鉴权）",
            },
        ]

    # ------------------------------------------------------------------
    # 媒体服务器解析与安全路径校验
    # ------------------------------------------------------------------

    def _reports_root(self) -> Path:
        root = Path(self.get_data_path()) / "reports"
        root.mkdir(parents=True, exist_ok=True)
        return root

    def _cache_root(self) -> Path:
        root = Path(self.get_data_path()) / "cache"
        root.mkdir(parents=True, exist_ok=True)
        return root

    def _resolve_safe_report_file(self, server_slug: str, year: int, filepath: str) -> Path:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", server_slug or ""):
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="非法服务器标识")
        if year < 2000 or year > 2100:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="非法年份")
        rel = (filepath or "").lstrip("/")
        if not rel or ".." in rel.split("/") or not rel.lower().endswith(".html"):
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="非法报告路径")
        base_dir = (self._reports_root() / server_slug / str(year)).resolve()
        target = (base_dir / rel).resolve()
        if not target.is_relative_to(base_dir) or not target.is_file():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="报告文件不存在")
        return target

    def _list_emby_services(self) -> Dict[str, Any]:
        try:
            services = MediaServerHelper().get_services() or {}
        except Exception:
            return {}
        return {
            name: svc
            for name, svc in services.items()
            if name and svc and str(getattr(svc, "type", "") or "").lower() == "emby"
        }

    def _resolve_target_emby(self, target_server: str) -> Tuple[str, str, str]:
        """从 MoviePilot MediaServerHelper 解析目标 Emby 的 (server_name, host, apikey)。"""
        emby_services = self._list_emby_services()
        if not emby_services:
            raise RuntimeError("MoviePilot 中未检测到已启用的 Emby 媒体服务器，请先在系统设置中配置 Emby")

        chosen_name: Optional[str] = None
        chosen_svc: Any = None
        if target_server:
            if target_server in emby_services:
                chosen_name, chosen_svc = target_server, emby_services[target_server]
            else:
                for name, svc in emby_services.items():
                    if name.casefold() == target_server.casefold():
                        chosen_name, chosen_svc = name, svc
                        break
            if chosen_svc is None:
                avail = "、".join(emby_services.keys())
                raise RuntimeError(f"未找到指定媒体服务器「{target_server}」，当前可用：{avail}")
        else:
            for name, svc in emby_services.items():
                if not _EMBY18_NAME_RE.search(name):
                    chosen_name, chosen_svc = name, svc
                    break
            if chosen_svc is None:
                chosen_name, chosen_svc = next(iter(emby_services.items()))

        conf_obj = getattr(chosen_svc, "config", None)
        conf_dict = getattr(conf_obj, "config", None) or {}
        instance = getattr(chosen_svc, "instance", None)
        host = str(getattr(instance, "_host", "") or conf_dict.get("host") or "").strip()
        apikey = str(getattr(instance, "_apikey", "") or conf_dict.get("apikey") or "").strip()
        if not host or not apikey:
            raise RuntimeError(f"媒体服务器「{chosen_name}」缺少服务地址或 API Key")
        return str(chosen_name), host, apikey

    def _detect_report_mode(self, server_name: str, configured_mode: str, snapshot_server_name: str = "") -> str:
        if configured_mode in ("main", "emby18"):
            return configured_mode
        combined = f"{server_name} {snapshot_server_name}"
        if _EMBY18_NAME_RE.search(combined):
            return "emby18"
        return "main"

    # ------------------------------------------------------------------
    # 核心生成流水线
    # ------------------------------------------------------------------

    def _set_progress(self, stage: str, detail: str, *, running: bool = True, level: str = "info") -> None:
        self.save_data(
            "run_progress",
            {
                "running": running,
                "level": level,
                "stage": stage,
                "detail": detail,
                "updated_at": datetime.now(_resolve_host_tz()).strftime("%Y-%m-%d %H:%M:%S"),
            },
        )

    def _start_background_generation(self, *, refresh_data: bool, refresh_llm: bool) -> Dict[str, Any]:
        with self._run_lock:
            if self._running:
                return {"code": 0, "msg": "年度报告正在后台生成中，请稍候点击刷新查看进度"}
            self._running = True
            self._stop_event.clear()

        def _worker() -> None:
            try:
                self.generate_reports(refresh_data=refresh_data, refresh_llm=refresh_llm)
            finally:
                with self._run_lock:
                    self._running = False

        self._worker_thread = threading.Thread(target=_worker, name="mp_annual_report_worker", daemon=True)
        self._worker_thread.start()
        return {"code": 0, "msg": "已启动后台生成，完成后可直接在页面预览与下载（请稍候刷新页面查看进度）"}

    def run_scheduled_generate(self) -> Dict[str, Any]:
        with self._run_lock:
            if self._running:
                return {"code": 0, "msg": "已有生成任务在执行中，跳过本次定时触发"}
            self._running = True
            self._stop_event.clear()
        try:
            return self.generate_reports(refresh_data=True, refresh_llm=False)
        finally:
            with self._run_lock:
                self._running = False

    def generate_reports(
        self,
        *,
        refresh_data: bool = True,
        refresh_llm: bool = False,
        llm_runner: Optional[HostLLMRunner] = None,
        emby_client: Optional[EmbyReportClient] = None,
        mp_ops_override: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """端到端生成管理员全局与全员独立 HTML 年度报告。"""
        with self._config_lock:
            target_server = self._server
            configured_mode = self._report_mode
            year = self._year or datetime.now(_resolve_host_tz()).year
            enable_llm = self._enable_llm
            llm_model = self._llm_model
            llm_thinking_level = self._llm_thinking_level
            include_mp_ops = self._include_mp_ops
            min_minutes = self._min_minutes
            notify = self._notify
            excluded_raw = self._excluded_users
            user_identity_map_raw = self._user_identity_map
            idmap_fields_snap = dict(self._idmap_fields)

        excluded_set = {
            u.strip().casefold()
            for u in re.split(r"[,，\n]+", excluded_raw)
            if u.strip()
        }

        own_client = False
        apikey_for_redact = ""
        try:
            self._set_progress("准备中", f"连接媒体服务器并准备 {year} 年度统计...")
            if emby_client is None:
                server_name, host, apikey = self._resolve_target_emby(target_server)
                apikey_for_redact = apikey
                emby_client = EmbyReportClient(host=host, apikey=apikey)
                own_client = True
            else:
                server_name = target_server or "Emby"

            server_slug = _slugify_server(server_name)
            cache_dir = self._cache_root() / server_slug / str(year)
            out_dir = self._reports_root() / server_slug / str(year)
            cache_dir.mkdir(parents=True, exist_ok=True)
            out_dir.mkdir(parents=True, exist_ok=True)

            # auto 模式下先轻量探测真实 ServerName，避免错调采集器导致快照结构失配
            probed_sname = ""
            if configured_mode == "auto" and hasattr(emby_client, "get_system_info"):
                try:
                    info = emby_client.get_system_info()
                    probed_sname = str((info or {}).get("name") or "")
                except Exception:
                    probed_sname = ""
            mode = self._detect_report_mode(server_name, configured_mode, probed_sname)

            if mode == "emby18":
                snapshot = emby_client.collect_emby18_snapshot(
                    cache_dir=cache_dir,
                    force_refresh=refresh_data,
                    stop_event=self._stop_event,
                    progress_cb=lambda msg: self._set_progress("数据采集", msg),
                )
            else:
                snapshot = emby_client.collect_main_snapshot(
                    cache_dir=cache_dir,
                    force_refresh=refresh_data,
                    stop_event=self._stop_event,
                    progress_cb=lambda msg: self._set_progress("数据采集", msg),
                )

            if self._stop_event.is_set():
                self._set_progress("已中止", "任务已被停止", running=False, level="warning")
                return {"code": 1, "msg": "任务已中止"}

            # 前置过滤 excluded_users，确保全局统计、奖项、会话与缓存指纹口径完全一致
            effective_snapshot = _filter_snapshot_excluded_users(snapshot, excluded_set)

            self._set_progress("数据分析", f"正在分析 {year} 年播放会话与同期对比...")
            if mode == "emby18":
                report = analyze_emby18_snapshot(effective_snapshot, year=year, min_user_minutes=min(min_minutes, 2.0))
                all_sessions, _ = extract_sessions18(effective_snapshot, Catalog18Index(effective_snapshot))
            else:
                report = analyze_snapshot(effective_snapshot, year=year, min_user_minutes=min_minutes)
                all_sessions, _ = extract_sessions(effective_snapshot, CatalogIndex(effective_snapshot))

            s_cur = [s for s in all_sessions if s["year"] == year]
            s_prev = [s for s in all_sessions if s["year"] == year - 1]

            # 融合 MoviePilot 本年自动整理 / 下载 / 订阅 / PT 站点成长 & Emby-MP 用户身份关联
            mp_ops_raw: Optional[Dict[str, Any]] = None
            mp_ops_global: Optional[Dict[str, Any]] = None
            per_user_mp: Dict[str, Dict[str, Any]] = {}
            mp_user_to_emby: Dict[str, str] = {}
            emby_to_mp_contact: Dict[str, Dict[str, Any]] = {}
            detected_aliases: List[str] = []

            if mode == "main" and include_mp_ops:
                self._set_progress("数据融合", "正在汇总 MoviePilot 整理下载、PT 站点成长与成员点片数据...")
                emby_active_users = list((report.get("users") or {}).keys())
                user_identity_map = merge_identity_mappings(
                    emby_active_users,
                    idmap_fields=idmap_fields_snap,
                    raw_text_map=user_identity_map_raw,
                )
                mp_cache_file = cache_dir / "mp_ops_cache.json"
                import json as _json_hash
                map_sig = _json_hash.dumps(
                    {"map": user_identity_map, "users": sorted(emby_active_users)},
                    ensure_ascii=False,
                    sort_keys=True,
                )
                map_hash = hashlib.sha1(map_sig.encode("utf-8")).hexdigest()[:12]
                if mp_ops_override is not None:
                    mp_ops_raw = dict(mp_ops_override)
                else:
                    if not refresh_data and mp_cache_file.exists():
                        try:
                            import json as _json
                            cached_mp = _json.loads(mp_cache_file.read_text(encoding="utf-8"))
                            if (
                                isinstance(cached_mp, dict)
                                and cached_mp.get("has_data")
                                and cached_mp.get("schema_version") == 6
                                and cached_mp.get("user_identity_map_hash") == map_hash
                            ):
                                mp_ops_raw = cached_mp
                        except Exception:
                            mp_ops_raw = None
                    if mp_ops_raw is None:
                        watched_titles: set[str] = set()
                        watched_first_dates: Dict[str, str] = {}
                        per_user_watched: Dict[str, Dict[str, Any]] = {}
                        for s in sorted(s_cur, key=lambda x: x["start"]):
                            t = str((s.get("resolved") or {}).get("title") or "").strip()
                            uname = str(s.get("user") or "").strip()
                            dstr = str(s.get("date_str") or "")
                            hrs = float(s.get("duration_sec") or 0.0) / 3600.0
                            if t:
                                watched_titles.add(t)
                                tlow = t.lower()
                                if tlow not in watched_first_dates and dstr:
                                    watched_first_dates[tlow] = dstr
                                if uname:
                                    ub = per_user_watched.setdefault(
                                        uname,
                                        {"titles": set(), "first_dates": {}, "hours_by_title": {}},
                                    )
                                    ub["titles"].add(t)
                                    if tlow not in ub["first_dates"] and dstr:
                                        ub["first_dates"][tlow] = dstr
                                    ub["hours_by_title"][tlow] = ub["hours_by_title"].get(tlow, 0.0) + hrs
                        mp_ops_raw = collect_mp_ops_stats(
                            year=year,
                            watched_titles=watched_titles,
                            watched_first_dates=watched_first_dates,
                            emby_users=list((report.get("users") or {}).keys()),
                            per_user_watched=per_user_watched,
                            user_identity_map=user_identity_map,
                            stop_event=self._stop_event,
                        )
                        if mp_ops_raw and mp_ops_raw.get("has_data"):
                            mp_ops_raw["schema_version"] = 6
                            mp_ops_raw["user_identity_map_hash"] = map_hash
                            try:
                                from .collector import _atomic_write_json
                                _atomic_write_json(mp_cache_file, mp_ops_raw)
                            except Exception:
                                pass
                if mp_ops_raw and mp_ops_raw.get("has_data"):
                    per_user_mp = dict(mp_ops_raw.get("per_user_mp") or {})
                    mp_user_to_emby = dict(mp_ops_raw.get("mp_user_to_emby") or {})
                    emby_to_mp_contact = dict(mp_ops_raw.get("emby_to_mp_contact") or {})
                    detected_aliases = list(mp_ops_raw.get("detected_aliases") or [])
                    # 剥离仅服务端使用的联系信息与个人字典，避免任何隐私字段进入全局 HTML 或全局模型上下文
                    _internal_keys = {
                        "per_user_mp",
                        "mp_user_to_emby",
                        "emby_to_mp_contact",
                        "detected_aliases",
                        "schema_version",
                        "user_identity_map_hash",
                    }
                    mp_ops_global = {k: v for k, v in mp_ops_raw.items() if k not in _internal_keys}
                    report["global"]["mp_ops"] = mp_ops_global
                    for uname, udata in (report.get("users") or {}).items():
                        u_mp = per_user_mp.get(uname)
                        if isinstance(u_mp, dict) and u_mp.get("has_data"):
                            udata["mp_profile"] = u_mp

            # 运行时工具调用的两阶段 AI 编排（复用 MoviePilot 宿主 LLMHelper）
            llm_stats: Dict[str, Any] = {
                "enabled": enable_llm,
                "generated": 0,
                "cache_hits": 0,
                "fallback": 0,
                "tool_calls": 0,
            }
            if enable_llm:
                def _llm_prog(done: int, total: int, label: str) -> None:
                    self._set_progress("AI 编排", f"({done}/{total}) {label}")

                c_stats = compose_report_with_host_llm(
                    report=report,
                    sessions_cur=s_cur,
                    sessions_prev=s_prev,
                    snapshot=effective_snapshot,
                    kind=mode,
                    cache_dir=cache_dir,
                    force_refresh=refresh_llm,
                    stop_event=self._stop_event,
                    progress_cb=_llm_prog,
                    llm_runner=llm_runner,
                    llm_model=llm_model or None,
                    llm_thinking_level=llm_thinking_level,
                )
                llm_stats.update(c_stats)

            # 拉取并缓存海报 / 封面
            if mode == "emby18":
                cover_specs = collect_needed_covers18(report)
                self._set_progress("封面缓存", f"正在拉取并缓存 {len(cover_specs)} 张精选封面...")
                covers_map = emby_client.fetch_covers18_base64(
                    cover_specs,
                    cache_dir=cache_dir,
                    force_refresh=refresh_data,
                    stop_event=self._stop_event,
                )
                self._set_progress("页面渲染", "正在渲染 18+ 离线静态 HTML 年鉴...")
                written = write_all_emby18_reports(report, covers_map, out_dir)
                total_hours = report["global"].get("deep_hours", 0)
            else:
                poster_ids = collect_needed_poster_ids(report)
                self._set_progress("海报缓存", f"正在拉取并缓存 {len(poster_ids)} 张精选海报...")
                posters_map = emby_client.fetch_posters_base64(
                    poster_ids,
                    cache_dir=cache_dir,
                    force_refresh=refresh_data,
                    stop_event=self._stop_event,
                )
                self._set_progress("页面渲染", "正在渲染离线静态 HTML 年度报告...")
                written = write_all_main_reports(report, posters_map, out_dir)
                total_hours = report["global"].get("total_hours", 0)

            now_str = datetime.now(_resolve_host_tz()).strftime("%Y-%m-%d %H:%M:%S")
            enriched_users: List[Dict[str, Any]] = []
            for u_rec in written["users"]:
                rec = dict(u_rec)
                u_mp = per_user_mp.get(str(rec.get("username") or ""))
                if isinstance(u_mp, dict) and u_mp.get("has_data"):
                    rec["mp_linked"] = bool(u_mp.get("linked"))
                    rec["mp_user"] = u_mp.get("mp_user")
                    rec["mp_fulfillment_pct"] = u_mp.get("fulfillment_pct")
                    rec["mp_requested_count"] = u_mp.get("requested_titles_count", 0)
                enriched_users.append(rec)

            manifest = {
                "server_name": report.get("server_name") or server_name,
                "server_slug": server_slug,
                "mode": mode,
                "year": year,
                "generated_at": now_str,
                "end_date": report["global"].get("end_date", ""),
                "total_hours": total_hours,
                "active_days": report["global"].get("active_days", 0),
                "users_count": len(enriched_users),
                "admin_rel": written["admin_rel"],
                "admin_size_kb": written["admin_size_kb"],
                "index_rel": written["index_rel"],
                "users": enriched_users,
                "llm_stats": llm_stats,
                "mp_user_to_emby": mp_user_to_emby,
                "detected_aliases": detected_aliases[:16],
                "mp_ops_summary": (
                    {
                        "transfer_total": mp_ops_global.get("transfer_total", 0),
                        "volume_label": mp_ops_global.get("volume_label", ""),
                        "conversion_pct": mp_ops_global.get("conversion_pct", 0),
                        "linked_users_count": mp_ops_global.get("linked_users_count", 0),
                        "pt_upload_label": (mp_ops_global.get("pt_growth") or {}).get("upload_label", ""),
                    }
                    if mp_ops_global and mp_ops_global.get("has_data")
                    else None
                ),
            }
            self.save_data("latest_manifest", manifest)
            self.save_data("mp_user_contacts", emby_to_mp_contact)
            self._set_progress(
                "已完成",
                f"已生成 {year} 年全局报告与 {len(enriched_users)} 份个人独立报告（AI 工具调用 {llm_stats['tool_calls']} 次）",
                running=False,
                level="success",
            )

            if notify:
                try:
                    mp_line = ""
                    if manifest["mp_ops_summary"]:
                        mo = manifest["mp_ops_summary"]
                        mp_line = f"\nMP 整理：{mo['transfer_total']} 次（{mo['volume_label']} · 入库观看率 {mo['conversion_pct']}%）"
                    self.post_message(
                        mtype=MessageType.Plugin,
                        title=f"【年度观影报告】{manifest['server_name']} {year} 年鉴已就绪",
                        text=(
                            f"统计区间：{year}-01-01 至 {manifest['end_date']}\n"
                            f"全服观影：{total_hours} 小时 · 活跃成员 {len(written['users'])} 位{mp_line}\n"
                            f"AI 编排：新生成 {llm_stats['generated']} 份 / 缓存 {llm_stats['cache_hits']} 份 / 工具调用 {llm_stats['tool_calls']} 次\n"
                            "请前往 MoviePilot 插件详情页在线预览或一键打包下载。"
                        ),
                    )
                except Exception as exc:
                    logger.warning(f"[AnnualReport] 发送完成通知失败: {exc}")

            return {"code": 0, "msg": "生成完成", "manifest": manifest}
        except Exception as exc:
            safe_msg = sanitize_secret_text(str(exc), [apikey_for_redact])
            logger.error(f"[AnnualReport] 生成年度报告失败: {safe_msg}")
            self._set_progress("生成失败", safe_msg, running=False, level="error")
            return {"code": 1, "msg": safe_msg}
        finally:
            if own_client and emby_client is not None:
                emby_client.close()

    # ------------------------------------------------------------------
    # API 回调方法
    # ------------------------------------------------------------------

    @staticmethod
    def _api_response(success: bool, message: str = "", data: Any = None) -> Dict[str, Any]:
        """返回符合 MoviePilot v3 前端拦截器校验（严格 3 键 success/message/data）的标准响应信封。"""
        return {
            "success": bool(success),
            "message": str(message or ""),
            "data": data,
        }

    def api_generate(self, refresh_llm: bool = False) -> Dict[str, Any]:
        res = self._start_background_generation(refresh_data=True, refresh_llm=bool(refresh_llm))
        return self._api_response(res.get("code") == 0, str(res.get("msg") or ""), data=res)

    def api_rerender(self) -> Dict[str, Any]:
        res = self._start_background_generation(refresh_data=False, refresh_llm=False)
        return self._api_response(res.get("code") == 0, str(res.get("msg") or ""), data=res)

    def api_clear_cache(self) -> Dict[str, Any]:
        with self._run_lock:
            if self._running:
                return self._api_response(False, "当前正在生成中，请完成后再清理缓存")
        croot = self._cache_root()
        removed = 0
        if croot.exists():
            for child in list(croot.iterdir()):
                try:
                    if child.is_dir():
                        shutil.rmtree(child)
                    else:
                        child.unlink(missing_ok=True)
                    removed += 1
                except Exception:
                    pass
        return self._api_response(
            True,
            f"已清理 {removed} 项临时缓存（已生成的报告文件与记录均已保留）",
            data={"removed": removed},
        )

    def api_my_report(self, payload: Any = Depends(_require_authenticated_mp_user)) -> HTMLResponse:
        """已登录 MoviePilot 用户自助查阅自己的个人年度报告（严格隔离其他成员与全局报告）。"""
        manifest: Dict[str, Any] = dict(self.get_data("latest_manifest") or {})
        slug = str(manifest.get("server_slug") or "")
        year = manifest.get("year")
        users_list: List[Dict[str, Any]] = list(manifest.get("users") or [])
        if not slug or not isinstance(year, int):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="尚未生成年度观影报告")

        mp_uname = str(getattr(payload, "username", "") or "").strip()
        mp_map = {
            str(k).strip().casefold(): str(v).strip()
            for k, v in (manifest.get("mp_user_to_emby") or {}).items()
            if k and v
        }
        claimed_emby = {v.casefold() for v in mp_map.values()}
        target_emby = mp_map.get(mp_uname.casefold()) if mp_uname else None
        if not target_emby and mp_uname and manifest.get("mode") != "emby18":
            for u in users_list:
                eu = str(u.get("username") or "").strip()
                if eu and eu.casefold() == mp_uname.casefold() and eu.casefold() not in claimed_emby:
                    target_emby = eu
                    break

        rel_path = ""
        if target_emby:
            for u in users_list:
                if str(u.get("username") or "").strip().casefold() == target_emby.casefold():
                    rel_path = str(u.get("rel_path") or "")
                    break

        if not rel_path:
            if getattr(payload, "super_user", False) and manifest.get("admin_rel"):
                rel_path = str(manifest["admin_rel"])
            else:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="未找到与当前 MoviePilot 账号匹配的个人年度报告，请联系管理员在插件设置中补充用户身份映射",
                )

        target = self._resolve_safe_report_file(slug, year, rel_path)
        content = target.read_text(encoding="utf-8")
        return HTMLResponse(
            content=content,
            headers={
                "X-Content-Type-Options": "nosniff",
                "Content-Security-Policy": _REPORT_CSP,
                "Cache-Control": "private, no-cache",
            },
        )

    @staticmethod
    def _resolve_notification_source(
        ch_kind: str,
        contact: Optional[Dict[str, Any]] = None,
    ) -> Optional[str]:
        """解析指定通知平台（telegram / wechat）对应的已启用渠道实例名（Message.source）。"""
        target_type = (ch_kind or "").strip().lower()
        if target_type not in ("telegram", "wechat"):
            return None

        configs: List[Any] = []
        try:
            from app.sdk.services import ServiceConfigHelper

            configs = list(ServiceConfigHelper.get_notification_configs() or [])
        except Exception:
            try:
                from app.helper.service import ServiceConfigHelper as _FallbackSCH

                configs = list(_FallbackSCH.get_notification_configs() or [])
            except Exception:
                return None

        enabled_confs = [
            conf
            for conf in configs
            if bool(getattr(conf, "enabled", False))
            and str(getattr(conf, "type", "") or "").strip().lower() == target_type
            and str(getattr(conf, "name", "") or "").strip()
        ]
        if not enabled_confs:
            return None

        c = contact if isinstance(contact, dict) else {}
        pref_id = str(c.get(f"{target_type}_notification_id") or "").strip()
        pref_src = str(c.get(f"{target_type}_source") or "").strip()

        if pref_id:
            for conf in enabled_confs:
                if str(getattr(conf, "id", "") or "").strip() == pref_id:
                    return str(conf.name).strip()
        if pref_src:
            for conf in enabled_confs:
                if str(conf.name).strip() == pref_src:
                    return str(conf.name).strip()
        return str(enabled_confs[0].name).strip()

    def _push_single_user_report(
        self,
        manifest: Dict[str, Any],
        contacts: Dict[str, Dict[str, Any]],
        u_entry: Dict[str, Any],
        *,
        preferred_channel: str = "",
    ) -> Tuple[bool, str]:
        """向单个成员发送其独立离线 HTML 年度报告附件与摘要（严格校验文件路径与绑定渠道）。"""
        uname = str(u_entry.get("username") or "").strip()
        slug = str(manifest.get("server_slug") or "")
        year = manifest.get("year")
        rel_path = str(u_entry.get("rel_path") or "")
        if not uname or not slug or not isinstance(year, int) or not rel_path:
            return False, "缺少报告文件信息"

        c = contacts.get(uname) or {}
        tg_uid = str(c.get("telegram_userid") or "").strip()
        wx_uid = str(c.get("wechat_userid") or "").strip()
        pref = (preferred_channel or "").strip().lower()

        if pref and pref not in ("wechat", "telegram"):
            return False, f"不支持的推送渠道：{preferred_channel}"

        if pref == "wechat":
            if not wx_uid:
                return False, f"{uname} 未绑定微信接收标识"
            target_uid, ch_kind, ch_label = wx_uid, "wechat", "微信"
        elif pref == "telegram":
            if not tg_uid:
                return False, f"{uname} 未绑定 Telegram 接收标识"
            target_uid, ch_kind, ch_label = tg_uid, "telegram", "Telegram"
        elif tg_uid:
            target_uid, ch_kind, ch_label = tg_uid, "telegram", "Telegram"
        elif wx_uid:
            target_uid, ch_kind, ch_label = wx_uid, "wechat", "微信"
        else:
            return False, f"{uname} 未绑定微信或 Telegram 接收标识"

        try:
            target_file = self._resolve_safe_report_file(slug, year, rel_path)
        except HTTPException:
            return False, f"{uname} 的离线报告文件不存在，请重新生成后再推送"

        try:
            fsize = target_file.stat().st_size
        except OSError:
            return False, f"无法读取 {uname} 的离线报告文件"
        max_bytes = 20 * 1024 * 1024 if ch_kind == "wechat" else 50 * 1024 * 1024
        if fsize <= 5 or fsize > max_bytes:
            limit_mb = max_bytes // (1024 * 1024)
            return False, f"{uname} 的离线报告体积（{round(fsize / (1024 * 1024), 1)} MB）超出 {ch_label} 附件上限（{limit_mb} MB），请改用直接下载"

        try:
            from app.schemas.types import NotificationChannel
        except Exception:
            NotificationChannel = None

        ch_enum = (
            getattr(NotificationChannel, "Telegram", None)
            if ch_kind == "telegram"
            else getattr(NotificationChannel, "Wechat", None)
        ) if NotificationChannel is not None else None
        if ch_enum is None:
            return False, f"目标通知渠道（{ch_label}）当前不可用"

        target_source = self._resolve_notification_source(ch_kind, c)
        if not target_source:
            return False, f"未检测到已启用的 {ch_label} 通知渠道实例，请先在 MoviePilot 通知设置中启用"

        safe_uname = re.sub(r'[\\/:*?"<>|\r\n]+', "_", uname).strip("._") or "member"
        attach_name = f"{safe_uname}_{year}年度观影报告.html"
        sname = manifest.get("server_name") or "Emby"
        mp_line = ""
        if u_entry.get("mp_requested_count"):
            ful = u_entry.get("mp_fulfillment_pct")
            mp_line = f"\nMP 点片：{u_entry['mp_requested_count']} 部" + (
                f" · 已看率 {ful}%" if ful is not None else ""
            )

        try:
            self.post_message(
                channel=ch_enum,
                source=target_source,
                mtype=MessageType.Plugin,
                userid=target_uid,
                username=str(c.get("mp_user") or uname),
                file_path=str(target_file),
                file_name=attach_name,
                private_delivery=True,
                title=f"【{year} 个人年度观影报告】你的年度称号：{u_entry.get('persona', '年度观众')}",
                text=(
                    f"{uname}，你的 {sname} {year} 年度观影报告已生成。\n"
                    f"全年观影：{u_entry.get('hours', 0)} 小时 · 活跃 {u_entry.get('active_days', 0)} 天\n"
                    f"年度代表作：{u_entry.get('top_work') or '年度精选'}{mp_line}\n"
                    "直接点开附带的离线 HTML 文件即可在手机或电脑浏览器中查看完整报告（无需登录）。"
                ),
            )
            return True, f"{ch_label}（{attach_name}）"
        except Exception as exc:
            logger.warning(f"[AnnualReport] 定向推送成员 {uname} 失败: {exc}")
            return False, f"发送异常：{type(exc).__name__}"

    def api_push_single_user(self, username: str, channel: str = "") -> Dict[str, Any]:
        """管理员手动触发：向单个已绑定成员发送离线 HTML 年度报告附件。"""
        manifest: Dict[str, Any] = dict(self.get_data("latest_manifest") or {})
        contacts: Dict[str, Dict[str, Any]] = dict(self.get_data("mp_user_contacts") or {})
        users_list: List[Dict[str, Any]] = list(manifest.get("users") or [])
        if not manifest.get("year") or not users_list:
            msg = "尚未生成年度报告，无法推送"
            self._set_progress("推送失败", msg, running=False, level="warning")
            return self._api_response(False, msg)

        target_cf = (username or "").strip().casefold()
        matched = next(
            (u for u in users_list if str(u.get("username") or "").strip().casefold() == target_cf),
            None,
        )
        if matched is None:
            msg = f"未找到成员「{username}」的年度报告"
            self._set_progress("推送失败", msg, running=False, level="warning")
            return self._api_response(False, msg)

        ok, info = self._push_single_user_report(
            manifest, contacts, matched, preferred_channel=channel
        )
        if not ok:
            msg = f"推送失败：{info}"
            self._set_progress("推送失败", msg, running=False, level="warning")
            return self._api_response(False, msg)
        msg = f"已向 {matched['username']} 发送离线年度报告：{info}"
        self._set_progress("推送完成", msg, running=False, level="success")
        return self._api_response(True, msg, data={"username": matched["username"], "detail": info})

    def api_push_users(self) -> Dict[str, Any]:
        """管理员手动触发：批量向所有已绑定微信/TG 的成员发送各自的离线 HTML 年度报告附件。"""
        manifest: Dict[str, Any] = dict(self.get_data("latest_manifest") or {})
        contacts: Dict[str, Dict[str, Any]] = dict(self.get_data("mp_user_contacts") or {})
        users_list: List[Dict[str, Any]] = list(manifest.get("users") or [])
        if not manifest.get("year") or not users_list:
            msg = "尚未生成年度报告，无法推送"
            self._set_progress("推送失败", msg, running=False, level="warning")
            return self._api_response(False, msg)

        sent: List[str] = []
        failed: List[str] = []
        skipped = 0
        for u in users_list:
            uname = str(u.get("username") or "")
            c = contacts.get(uname) or {}
            if not (str(c.get("telegram_userid") or "").strip() or str(c.get("wechat_userid") or "").strip()):
                skipped += 1
                continue
            ok, info = self._push_single_user_report(manifest, contacts, u)
            if ok:
                sent.append(f"{uname}[{info.split('（', 1)[0]}]")
            else:
                failed.append(uname)

        if not sent and not failed:
            msg = "未检测到绑定了微信或 Telegram 的对应成员，请在插件设置「Emby 与 MP 身份映射」中完成绑定后重试"
            self._set_progress("推送失败", msg, running=False, level="warning")
            return self._api_response(False, msg, data={"sent": [], "failed": [], "skipped": skipped})
        if not sent:
            msg = f"批量推送失败（{'、'.join(failed)}），请检查消息通道配置"
            self._set_progress("推送失败", msg, running=False, level="error")
            return self._api_response(False, msg, data={"sent": [], "failed": failed, "skipped": skipped})
        tail = f"，失败 {len(failed)} 人" if failed else ""
        msg = f"已向 {len(sent)} 位成员发送离线 HTML 报告（{'、'.join(sent)}），跳过未绑定 {skipped} 人{tail}"
        self._set_progress("推送完成", msg, running=False, level="warning" if failed else "success")
        return self._api_response(True, msg, data={"sent": sent, "failed": failed, "skipped": skipped})

    def api_view_report(self, server_slug: str, year: int, filepath: str) -> HTMLResponse:
        target = self._resolve_safe_report_file(server_slug, year, filepath)
        content = target.read_text(encoding="utf-8")
        return HTMLResponse(
            content=content,
            headers={
                "X-Content-Type-Options": "nosniff",
                "Content-Security-Policy": _REPORT_CSP,
                "Cache-Control": "private, no-cache",
            },
        )

    def api_download_report(self, server_slug: str, year: int, filepath: str) -> Response:
        target = self._resolve_safe_report_file(server_slug, year, filepath)
        raw = target.read_bytes()
        quoted_name = quote(target.name)
        ascii_name = re.sub(r"[^A-Za-z0-9._-]+", "_", target.name) or "report.html"
        return Response(
            content=raw,
            media_type="text/html; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="{ascii_name}"; filename*=UTF-8\'\'{quoted_name}',
                "X-Content-Type-Options": "nosniff",
            },
        )

    def api_download_zip(self, server_slug: str, year: int) -> StreamingResponse:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", server_slug or "") or year < 2000 or year > 2100:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="非法请求参数")
        base_dir = (self._reports_root() / server_slug / str(year)).resolve()
        root_res = self._reports_root().resolve()
        if not base_dir.is_relative_to(root_res) or not base_dir.is_dir():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="尚未生成该年份报告")

        html_files = [f for f in sorted(base_dir.rglob("*.html")) if f.is_file()]
        if not html_files:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="目录内暂无可打包的报告文件")

        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            for f in html_files:
                zf.write(f, arcname=str(f.relative_to(base_dir)))
        buf.seek(0)
        raw_zip = f"annual_report_{server_slug}_{year}.zip"
        zip_name = quote(raw_zip)
        return StreamingResponse(
            buf,
            media_type="application/zip",
            headers={
                "Content-Disposition": f'attachment; filename="{raw_zip}"; filename*=UTF-8\'\'{zip_name}',
                "X-Content-Type-Options": "nosniff",
            },
        )

    # ------------------------------------------------------------------
    # 插件配置表单与详情页（遵循 maoyanrank / SmartDiscover 紧凑扁平风格）
    # ------------------------------------------------------------------

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        server_items = [{"title": "自动选择主 Emby 服务器", "value": ""}]
        for name in self._list_emby_services().keys():
            server_items.append({"title": name, "value": name})

        with self._config_lock:
            cur_llm_model = self._llm_model
        model_items, host_default_model = _discover_host_llm_models(extra_model=cur_llm_model)
        model_placeholder = (
            f"留空使用主程序默认（当前：{host_default_model}）"
            if host_default_model
            else "留空跟随 MoviePilot 主程序模型，可下拉选择或手动输入"
        )

        form_defaults_out: Dict[str, Any] = {
            "enabled": False,
            "server": "",
            "report_mode": "auto",
            "year": 0,
            "enable_llm": True,
            "llm_model": "",
            "llm_thinking_level": "auto",
            "include_mp_ops": True,
            "min_minutes": 5,
            "cron": "0 9 25 12 *",
            "notify": True,
            "excluded_users": "",
            "user_identity_map": "",
        }

        return (
            [
                {
                    "component": "VForm",
                    "content": [
                        {
                            "component": "VRow",
                            "content": [
                                {
                                    "component": "VCol",
                                    "props": {"cols": 12, "md": 4},
                                    "content": [
                                        {
                                            "component": "VSwitch",
                                            "props": {"model": "enabled", "label": "启用年末定时生成"},
                                        }
                                    ],
                                },
                                {
                                    "component": "VCol",
                                    "props": {"cols": 12, "md": 4},
                                    "content": [
                                        {
                                            "component": "VSwitch",
                                            "props": {"model": "enable_llm", "label": "启用宿主 AI 深度编排"},
                                        }
                                    ],
                                },
                                {
                                    "component": "VCol",
                                    "props": {"cols": 12, "md": 4},
                                    "content": [
                                        {
                                            "component": "VSwitch",
                                            "props": {"model": "include_mp_ops", "label": "融合 MP 整理与运维统计"},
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
                                    "props": {"cols": 12, "md": 4},
                                    "content": [
                                        {
                                            "component": "VSelect",
                                            "props": {
                                                "model": "server",
                                                "label": "目标媒体服务器（Emby）",
                                                "items": server_items,
                                                "hint": "直接复用 MoviePilot 已配置的 Emby，无需重复填密钥",
                                                "persistent-hint": True,
                                            },
                                        }
                                    ],
                                },
                                {
                                    "component": "VCol",
                                    "props": {"cols": 12, "md": 4},
                                    "content": [
                                        {
                                            "component": "VSelect",
                                            "props": {
                                                "model": "report_mode",
                                                "label": "报告风格模式",
                                                "items": [
                                                    {"title": "自动识别（推荐）", "value": "auto"},
                                                    {"title": "常规影剧年鉴", "value": "main"},
                                                    {"title": "18+ 私密暗夜档案", "value": "emby18"},
                                                ],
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
                                            "props": {
                                                "model": "year",
                                                "label": "统计年份（0 为当年）",
                                                "type": "number",
                                                "placeholder": "0",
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
                                    "props": {"cols": 12, "md": 4},
                                    "content": [
                                        {
                                            "component": "VTextField",
                                            "props": {
                                                "model": "min_minutes",
                                                "label": "生成个人报告最低分钟数",
                                                "type": "number",
                                                "placeholder": "5",
                                            },
                                        }
                                    ],
                                },
                                {
                                    "component": "VCol",
                                    "props": {"cols": 12, "md": 4},
                                    "content": [
                                        {
                                            "component": "VCronField",
                                            "props": {
                                                "model": "cron",
                                                "label": "定时生成周期（Cron）",
                                                "placeholder": "0 9 25 12 *",
                                            },
                                        }
                                    ],
                                },
                                {
                                    "component": "VCol",
                                    "props": {"cols": 12, "md": 4},
                                    "content": [
                                        {
                                            "component": "VSwitch",
                                            "props": {"model": "notify", "label": "生成完成后推送汇总通知"},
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
                                    "props": {"cols": 12, "md": 8},
                                    "content": [
                                        {
                                            "component": "VCombobox",
                                            "props": {
                                                "model": "llm_model",
                                                "label": "指定大模型（留空跟随主程序）",
                                                "items": model_items,
                                                "clearable": True,
                                                "placeholder": model_placeholder,
                                            },
                                        }
                                    ],
                                },
                                {
                                    "component": "VCol",
                                    "props": {"cols": 12, "md": 4},
                                    "content": [
                                        {
                                            "component": "VSelect",
                                            "props": {
                                                "model": "llm_thinking_level",
                                                "label": "大模型思考档位",
                                                "items": LLM_THINKING_ITEMS,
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
                                    "props": {"cols": 12},
                                    "content": [
                                        {
                                            "component": "VTextField",
                                            "props": {
                                                "model": "excluded_users",
                                                "label": "排除不生成报告的用户名（逗号分隔，可选）",
                                                "placeholder": "例如：guest, test",
                                            },
                                        }
                                    ],
                                }
                            ],
                        },
                        {
                            "component": "VRow",
                            "content": [
                                {
                                    "component": "VCol",
                                    "props": {"cols": 12},
                                    "content": [
                                        self._build_identity_expansion_panel(form_defaults_out)
                                    ],
                                }
                            ],
                        },
                    ],
                }
            ],
            form_defaults_out,
        )

    def _discover_known_emby_users(self) -> List[str]:
        """Collect active Emby usernames for dynamic per-member identity mapping dropdowns."""
        names: List[str] = []
        manifest = dict(self.get_data("latest_manifest") or {})
        for u in manifest.get("users") or []:
            un = str((u or {}).get("username") or "").strip()
            if un and un not in names:
                names.append(un)
        if names:
            return names
        # Fallback: scan cached Emby snapshot if plugin hasn't finished a manifest yet
        try:
            import json as _json
            for snap_f in sorted(self._cache_root().rglob("emby_*_snapshot.json")):
                data = _json.loads(snap_f.read_text(encoding="utf-8"))
                for u in data.get("users") or []:
                    un = str((u or {}).get("name") or "").strip()
                    if un and un not in names:
                        names.append(un)
                if names:
                    return names
        except Exception:
            pass
        # Live lightweight fallback: query Emby /emby/Users
        try:
            with self._config_lock:
                target_srv = self._server
            _, host, apikey = self._resolve_target_emby(target_srv)
            cli = EmbyReportClient(host=host, apikey=apikey, timeout=8)
            try:
                for u in cli.get_users():
                    un = str((u or {}).get("name") or "").strip()
                    if un and un not in names:
                        names.append(un)
            finally:
                cli.close()
        except Exception:
            pass
        return names

    def _build_identity_expansion_panel(self, defaults_out: Dict[str, Any]) -> dict:
        """Build compact collapsible VExpansionPanels with per-Emby-user multi-select VCombobox."""
        with self._config_lock:
            year = self._year or datetime.now(_resolve_host_tz()).year
        emby_names = self._discover_known_emby_users()
        try:
            mp_options = discover_mp_identity_options(year)
        except Exception:
            mp_options = []

        # Also include any previously detected non-system aliases from manifest not yet in mp_options
        seen_vals = {o["value"].casefold() for o in mp_options}
        manifest = dict(self.get_data("latest_manifest") or {})
        for al in manifest.get("detected_aliases") or []:
            als = str(al or "").strip()
            if als and als.casefold() not in seen_vals and als.casefold() not in _SYSTEM_MP_SOURCES:
                seen_vals.add(als.casefold())
                mp_options.append({"title": f"{als}（历史点片）", "value": als})

        val_by_low = {o["value"].lower(): o["value"] for o in mp_options}
        panel_rows: List[dict] = [
            {
                "component": "div",
                "props": {"class": "text-caption text-medium-emphasis mb-3"},
                "text": (
                    "为每位 Emby 成员多选关联其在 MoviePilot 中的账号、微信/TG ID 或豆瓣想看名称（支持合并多个身份，也可直接输入自定义别名）；"
                    "同名账号已自动预选，保存后点「立即生成报告」即可统计个人点片观看率并开通自助查阅。"
                ),
            }
        ]

        if emby_names:
            cols: List[dict] = []
            for uname in emby_names:
                fkey = emby_identity_field_key(uname)
                auto_default = [val_by_low[uname.lower()]] if uname.lower() in val_by_low else []
                defaults_out[fkey] = auto_default
                cols.append(
                    {
                        "component": "VCol",
                        "props": {"cols": 12, "md": 6},
                        "content": [
                            {
                                "component": "VCombobox",
                                "props": {
                                    "model": fkey,
                                    "label": f"Emby：{uname}",
                                    "items": mp_options,
                                    "item-title": "title",
                                    "item-value": "value",
                                    "return-object": False,
                                    "multiple": True,
                                    "chips": True,
                                    "closable-chips": True,
                                    "clearable": True,
                                    "density": "compact",
                                    "variant": "outlined",
                                    "hide-details": "auto",
                                    "placeholder": "选择或输入 MP 账号 / 微信 / 豆瓣想看",
                                },
                            }
                        ],
                    }
                )
            panel_rows.append({"component": "VRow", "props": {"dense": True}, "content": cols})
        else:
            panel_rows.append(
                {
                    "component": "div",
                    "props": {"class": "text-caption text-medium-emphasis mb-2"},
                    "text": "尚未探测到 Emby 成员列表，首次生成报告或连接 Emby 后将自动在此展开每位成员的下拉选择框；也可先在下方文本框预填。",
                }
            )

        panel_rows.append(
            {
                "component": "VTextarea",
                "props": {
                    "model": "user_identity_map",
                    "label": "补充文本映射（高级可选，与上方多选框自动合并）",
                    "rows": 2,
                    "density": "compact",
                    "variant": "outlined",
                    "class": "mt-3",
                    "placeholder": "每行一条，例如：ciel = admin, GuoXiYong, 豆瓣[JackeyXia]想看",
                },
            }
        )

        summary_txt = (
            f"Emby 与 MP 身份映射（已探测 {len(emby_names)} 位成员 · {len(mp_options)} 个 MP 候选身份）"
            if emby_names
            else f"Emby 与 MP 身份映射（已探测 {len(mp_options)} 个 MP 候选身份）"
        )
        return {
            "component": "VExpansionPanels",
            "props": {"variant": "accordion"},
            "content": [
                {
                    "component": "VExpansionPanel",
                    "props": {"rounded": "lg"},
                    "content": [
                        {"component": "VExpansionPanelTitle", "text": summary_txt},
                        {"component": "VExpansionPanelText", "content": panel_rows},
                    ],
                }
            ],
        }

    @staticmethod
    def _build_stat_card(label: str, value: str, color: str) -> dict:
        return {
            "component": "VCol",
            "props": {"cols": 12, "sm": 6, "md": 3},
            "content": [
                {
                    "component": "VCard",
                    "props": {"variant": "tonal", "color": color, "rounded": "lg", "class": "pa-3"},
                    "content": [
                        {
                            "component": "div",
                            "props": {"class": "text-caption text-medium-emphasis mb-1"},
                            "text": label,
                        },
                        {
                            "component": "div",
                            "props": {"class": "text-h6 font-weight-bold text-truncate"},
                            "text": value,
                        },
                    ],
                }
            ],
        }

    def get_page(self) -> List[dict]:
        plugin_id = self.__class__.__name__
        manifest: Dict[str, Any] = dict(self.get_data("latest_manifest") or {})
        progress: Dict[str, Any] = dict(self.get_data("run_progress") or {})
        with self._run_lock:
            is_running = self._running

        pages: List[dict] = []

        # 1. 顶部 4 格统计卡片
        year_label = f"{manifest['year']} · {manifest['server_name']}" if manifest.get("year") else "尚未生成"
        hours_label = f"{manifest.get('total_hours', 0)} 小时" if manifest else "—"
        users_label = f"{manifest.get('users_count', 0)} 份档案" if manifest else "0 份"
        mp_sum = manifest.get("mp_ops_summary")
        if is_running:
            fourth_label, fourth_val = "后台生成中", str(progress.get("stage") or "运行中")
        elif mp_sum:
            fourth_label, fourth_val = "MP 入库观看率", f"{mp_sum.get('conversion_pct', 0)}%"
        else:
            llm_s = manifest.get("llm_stats") or {}
            fourth_label = "AI 编排状态"
            fourth_val = f"调用 {llm_s.get('tool_calls', 0)} 次" if manifest else "待启动"

        pages.append(
            {
                "component": "VRow",
                "props": {"class": "mb-3"},
                "content": [
                    self._build_stat_card("报告年度与片库", year_label, "primary"),
                    self._build_stat_card("全服有效观影", hours_label, "warning"),
                    self._build_stat_card("成员独立年鉴", users_label, "info"),
                    self._build_stat_card(fourth_label, fourth_val, "success"),
                ],
            }
        )

        # 2. 运行中或失败时显示紧凑 VAlert（正常闲置状态不显示横幅）
        if is_running and progress.get("detail"):
            pages.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": "info",
                        "variant": "tonal",
                        "density": "compact",
                        "class": "mb-3",
                        "text": f"[{progress.get('stage', '运行中')}] {progress.get('detail', '')}（点击右上角刷新查看最新进度）",
                    },
                }
            )
        elif progress.get("level") in ("warning", "error") and progress.get("detail"):
            pages.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": str(progress["level"]),
                        "variant": "tonal",
                        "density": "compact",
                        "class": "mb-3",
                        "text": f"[{progress.get('updated_at', '')}] {progress.get('detail', '')}",
                    },
                }
            )

        # 3. 主操作标题栏（按钮融入首个区块标题右侧，单色圆角）
        slug = str(manifest.get("server_slug") or "")
        year = manifest.get("year")
        admin_rel = str(manifest.get("admin_rel") or "")

        action_btns: List[dict] = [
            {
                "component": "VBtn",
                "props": {
                    "variant": "text",
                    "size": "x-small",
                    "rounded": "lg",
                    "color": "medium-emphasis",
                    "prepend-icon": "mdi-broom",
                },
                "text": "清缓存",
                "events": {"click": {"api": f"plugin/{plugin_id}/clear_cache", "method": "post"}},
            }
        ]
        contacts_map = dict(self.get_data("mp_user_contacts") or {})
        if slug and year and admin_rel:
            pushable_users = [
                str(u.get("username") or "")
                for u in (manifest.get("users") or [])
                if isinstance(contacts_map.get(str(u.get("username") or "")), dict)
                and (
                    str((contacts_map.get(str(u.get("username") or "")) or {}).get("telegram_userid") or "").strip()
                    or str((contacts_map.get(str(u.get("username") or "")) or {}).get("wechat_userid") or "").strip()
                )
            ]
            if pushable_users:
                action_btns.append({
                    "component": "VBtn",
                    "props": {
                        "variant": "outlined",
                        "size": "small",
                        "rounded": "lg",
                        "prepend-icon": "mdi-send-outline",
                    },
                    "text": f"批量推送 ({len(pushable_users)}人)",
                    "events": {"click": {"api": f"plugin/{plugin_id}/push_users", "method": "post"}},
                })
            action_btns.extend([
                {
                    "component": "VBtn",
                    "props": {
                        "variant": "outlined",
                        "size": "small",
                        "rounded": "lg",
                        "prepend-icon": "mdi-folder-zip-outline",
                        "href": f"/api/v1/plugin/{plugin_id}/download_zip/{slug}/{year}",
                        "target": "_blank",
                    },
                    "text": "打包 ZIP",
                },
                {
                    "component": "VBtn",
                    "props": {
                        "variant": "outlined",
                        "size": "small",
                        "rounded": "lg",
                        "prepend-icon": "mdi-open-in-new",
                        "href": f"/api/v1/plugin/{plugin_id}/view/{slug}/{year}/{quote(admin_rel, safe='/')}",
                        "target": "_blank",
                    },
                    "text": "打开全局报告",
                },
            ])
        action_btns.append(
            {
                "component": "VBtn",
                "props": {
                    "color": "primary",
                    "variant": "flat",
                    "size": "small",
                    "rounded": "lg",
                    "prepend-icon": "mdi-play",
                },
                "text": "立即生成报告",
                "events": {"click": {"api": f"plugin/{plugin_id}/generate", "method": "post"}},
            }
        )

        head_left = (
            f"管理员全局与成员档案 · 生成于 {str(manifest.get('generated_at', ''))[5:16]}"
            + (
                f" · {progress['detail']}"
                if (not is_running and progress.get("stage") == "推送完成" and progress.get("detail"))
                else ""
            )
            if manifest.get("generated_at")
            else "点击右侧「立即生成报告」，读取 Emby 观影与 MoviePilot 运维统计生成离线 HTML 年鉴"
        )
        pages.append(
            {
                "component": "div",
                "props": {"class": "d-flex flex-wrap justify-space-between align-center ga-2 mb-3"},
                "content": [
                    {
                        "component": "div",
                        "props": {"class": "text-body-2 font-weight-medium text-medium-emphasis"},
                        "text": head_left,
                    },
                    {
                        "component": "div",
                        "props": {"class": "d-flex flex-wrap align-center ga-2"},
                        "content": action_btns,
                    },
                ],
            }
        )

        # 4. 成员独立报告卡片网格（每张卡片支持浏览器直接在线预览 + 独立单文件 HTML 下载分发）
        users_list: List[Dict[str, Any]] = list(manifest.get("users") or [])
        if users_list and slug and year:
            cards: List[dict] = []
            for u in users_list:
                uname = str(u.get("username") or "")
                rel = str(u.get("rel_path") or "")
                persona = str(u.get("persona") or "年度观众")
                top_w = str(u.get("top_work") or "")
                hours = u.get("hours", 0)
                days = u.get("active_days", 0)
                size_kb = u.get("size_kb", 0)

                chips = [
                    {
                        "component": "VChip",
                        "props": {"size": "x-small", "color": "primary", "variant": "tonal"},
                        "text": persona[:12],
                    },
                    {
                        "component": "VChip",
                        "props": {"size": "x-small", "variant": "outlined"},
                        "text": f"{hours}h · {days}天",
                    },
                ]
                if u.get("mp_linked"):
                    ful = u.get("mp_fulfillment_pct")
                    mp_chip_txt = f"MP 已看 {ful}%" if ful is not None else "已关联 MP"
                    chips.append(
                        {
                            "component": "VChip",
                            "props": {"size": "x-small", "color": "success", "variant": "tonal"},
                            "text": mp_chip_txt,
                        }
                    )
                sub_line = f"代表作：{top_w} · {size_kb} KB" if top_w else f"单文件大小：{size_kb} KB"
                card_actions: List[dict] = [
                    {
                        "component": "VBtn",
                        "props": {
                            "size": "x-small",
                            "variant": "tonal",
                            "color": "primary",
                            "rounded": "lg",
                            "prepend-icon": "mdi-eye-outline",
                            "href": f"/api/v1/plugin/{plugin_id}/view/{slug}/{year}/{quote(rel, safe='/')}",
                            "target": "_blank",
                        },
                        "text": "预览",
                    },
                    {
                        "component": "VBtn",
                        "props": {
                            "size": "x-small",
                            "variant": "outlined",
                            "rounded": "lg",
                            "prepend-icon": "mdi-download-outline",
                            "href": f"/api/v1/plugin/{plugin_id}/download/{slug}/{year}/{quote(rel, safe='/')}",
                            "target": "_blank",
                        },
                        "text": "下载 HTML",
                    },
                ]
                u_contact = contacts_map.get(uname) if isinstance(contacts_map.get(uname), dict) else {}
                if str((u_contact or {}).get("telegram_userid") or "").strip():
                    card_actions.append(
                        {
                            "component": "VBtn",
                            "props": {
                                "size": "x-small",
                                "variant": "tonal",
                                "color": "info",
                                "rounded": "lg",
                                "prepend-icon": "mdi-send-outline",
                            },
                            "text": "推送 TG",
                            "events": {
                                "click": {
                                    "api": f"plugin/{plugin_id}/push_user/{quote(uname, safe='')}?channel=telegram",
                                    "method": "post",
                                }
                            },
                        }
                    )
                if str((u_contact or {}).get("wechat_userid") or "").strip():
                    card_actions.append(
                        {
                            "component": "VBtn",
                            "props": {
                                "size": "x-small",
                                "variant": "tonal",
                                "color": "success",
                                "rounded": "lg",
                                "prepend-icon": "mdi-send-outline",
                            },
                            "text": "推送微信",
                            "events": {
                                "click": {
                                    "api": f"plugin/{plugin_id}/push_user/{quote(uname, safe='')}?channel=wechat",
                                    "method": "post",
                                }
                            },
                        }
                    )
                cards.append(
                    {
                        "component": "VCard",
                        "props": {"variant": "outlined", "rounded": "lg", "class": "pa-3"},
                        "content": [
                            {
                                "component": "div",
                                "props": {"class": "text-subtitle-2 font-weight-bold text-truncate mb-1"},
                                "text": uname,
                            },
                            {
                                "component": "div",
                                "props": {"class": "d-flex flex-wrap ga-1 mb-2"},
                                "content": chips,
                            },
                            {
                                "component": "div",
                                "props": {"class": "text-caption text-medium-emphasis text-truncate mb-2"},
                                "text": sub_line,
                            },
                            {
                                "component": "div",
                                "props": {"class": "d-flex flex-wrap ga-2"},
                                "content": card_actions,
                            },
                        ],
                    }
                )
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "grid gap-3 grid-info-card"},
                    "content": cards,
                }
            )
        return pages
