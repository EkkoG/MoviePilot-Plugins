"""MoviePilot v3 插件：媒体库守护 v2.0（搜索订阅预配识别词 + 同步整理/覆写拦截自愈 + 下载前预检 + .strm 刷新 + 卡种与健康巡检）。"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import hashlib
import os
from pathlib import Path
import threading
import time
from typing import Any, Coroutine, Dict, List, Optional, Sequence, Set, Tuple, TypeVar
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from fastapi import Body, Depends, HTTPException, Request, Response, status

from app.schemas.types import ChainEventType, EventType, MessageType, SystemConfigKey
from app.sdk.config import settings
from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase
from app.sdk.services import MediaServerHelper

from .guard_rules import (
    MANAGED_SUB_COMMENT_PREFIX,
    CourOffsetEstimate,
    GuardConfig,
    PrecheckSignal,
    SandboxResult,
    SimulationResult,
    TmdbEpisodeInfo,
    TmdbSeasonInfo,
    TorrentCandidate,
    append_managed_rule_to_list,
    audit_subscriptions,
    audit_transfer_history_rows,
    build_positive_samples_for_torrent,
    build_subscription_pre_rules,
    detect_stalled_torrents,
    estimate_cour_episode_offset,
    evaluate_overwrite_check,
    evaluate_transfer_intercept,
    extract_sequel_hint_from_text,
    extract_tmdb_id_from_record,
    fallback_simulate_mp_rule,
    normalize_media_type,
    parse_season_number,
    parse_speed_to_bps,
    parse_tmdb_id,
    parse_year,
    parse_year_from_media_path,
    precheck_torrent_candidate,
    remove_managed_rule_from_list,
    sanitize_secret_text,
    synthesize_candidate_rule,
    verify_custom_identifier_rule,
)
from .guard_tools import GuardToolRuntime, run_tool_assisted_review
from .llm_reviewer import (
    DownloadVerdict,
    build_download_verdict_prompt,
    build_transfer_anomaly_prompt,
    build_transfer_intercept_prompt,
    parse_download_verdict_response,
    parse_transfer_anomaly_response,
)
from .strm_sync import (
    EmbyGuardClient,
    EmbyGuardError,
    load_strm_state,
    save_strm_state,
    scan_strm_candidates,
)

_T = TypeVar("_T")

_LLM_THINKING_LEVELS: Tuple[str, ...] = ("auto", "off", "minimal", "low", "medium", "high", "max", "xhigh")
_LLM_THINKING_ITEMS: List[Dict[str, str]] = [
    {"title": "自动（推荐）", "value": "auto"},
    {"title": "关闭思考（off）", "value": "off"},
    {"title": "极低（minimal）", "value": "minimal"},
    {"title": "低（low）", "value": "low"},
    {"title": "中（medium）", "value": "medium"},
    {"title": "高（high）", "value": "high"},
    {"title": "最高（max）", "value": "max"},
    {"title": "超高（xhigh）", "value": "xhigh"},
]
_HOST_LLM_MODELS_CACHE_LOCK = threading.Lock()
_HOST_LLM_MODELS_CACHE: Dict[Tuple[str, str, str, bool], Tuple[float, List[str]]] = {}
_HOST_LLM_MODELS_TTL = 300.0
_HOST_LLM_MODELS_NEG_TTL = 45.0
_HOST_LLM_MODELS_MAX_ENTRIES = 32
_SETTING_MISSING = object()

_MAX_INTERCEPTED_RECORDS = 100
_MAX_PENDING_RULES = 50
_MAX_RULE_HISTORY = 200
_MAX_RECENT_STRM = 60
_TRANSFER_STRM_DEBOUNCE_SEC = 90.0
_TMDB_SEASONS_CACHE_TTL = 21600.0
_TMDB_SEASONS_NEG_TTL = 300.0
_TMDB_SEASONS_CACHE_MAX = 500
_SELF_HEAL_ALLOWLIST_TTL = 1800.0
_INTERCEPT_DEDUP_TTL = 600.0
_MAX_PENDING_HEAL_ITEMS_PER_BATCH = 60


def _normalize_llm_model(value: Any) -> str:
    if isinstance(value, dict):
        raw = value.get("value") or value.get("title") or ""
    elif value is None or isinstance(value, bool):
        raw = ""
    else:
        raw = str(value)
    return str(raw).strip()


def _normalize_thinking_level(value: Any) -> str:
    norm = str(value or "").strip().lower()
    return norm if norm in _LLM_THINKING_LEVELS else "auto"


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


def _today_str() -> str:
    return datetime.now(_resolve_host_tz()).strftime("%Y-%m-%d")


def _now_ts() -> float:
    return datetime.now(timezone.utc).timestamp()


def _short_id(raw: str) -> str:
    return hashlib.sha256(str(raw).encode("utf-8", errors="ignore")).hexdigest()[:12]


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


def _run_coro_sync(coro: Coroutine[Any, Any, _T], *, timeout: float = 90.0) -> _T:
    """优先投递到 MoviePilot 主事件循环执行协程，超时主动取消 Future。"""
    main_loop = None
    try:
        from app.runtime.loop import main_loop_registry

        candidate = main_loop_registry.current
        if candidate is not None and candidate.is_running() and not candidate.is_closed():
            main_loop = candidate
    except Exception:  # noqa: BLE001
        main_loop = None

    running_loop = None
    try:
        running_loop = asyncio.get_running_loop()
    except RuntimeError:
        running_loop = None

    if main_loop is not None and running_loop is not main_loop:
        fut = asyncio.run_coroutine_threadsafe(coro, main_loop)
        try:
            return fut.result(timeout=timeout)
        except Exception:
            fut.cancel()
            raise
    if running_loop is None:
        return asyncio.run(asyncio.wait_for(coro, timeout=timeout))
    pool = ThreadPoolExecutor(max_workers=1)
    fut = pool.submit(asyncio.run, asyncio.wait_for(coro, timeout=timeout))
    try:
        return fut.result(timeout=timeout + 0.5)
    except Exception:
        fut.cancel()
        raise
    finally:
        pool.shutdown(wait=False, cancel_futures=True)


def _discover_host_llm_models(extra_model: str = "") -> Tuple[List[str], str]:
    """读取 MoviePilot 当前大模型服务商的可用模型列表（带正/负缓存与 3 秒超时兜底）。"""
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

                raw_list = _run_coro_sync(_fetch(), timeout=3.0)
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
    for cand in (default_model, _normalize_llm_model(extra_model), *models):
        c = str(cand or "").strip()
        if c and c not in merged:
            merged.append(c)
    return merged, default_model


def _import_host_security():
    try:
        from app.sdk.security import verify_token

        return verify_token
    except Exception:
        from app.adapters.web.security.access import verify_token

        return verify_token


def _require_admin_api_access(request: Request, response: Response) -> Any:
    """写操作与巡检管理接口统一强校验管理员身份（super_user=True）。"""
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
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="仅管理员可执行媒体库守护操作")
    return payload


def _field_of(obj: Any, key: str) -> Any:
    if obj is None:
        return None
    if isinstance(obj, dict):
        return obj.get(key)
    return getattr(obj, key, None)


def _get_system_config_oper() -> Any:
    try:
        from app.db.oper.systemconfig import SystemConfigOper

        return SystemConfigOper()
    except ImportError:
        from app.db.systemconfig_oper import SystemConfigOper  # type: ignore[import-not-found]

        return SystemConfigOper()


def _get_transfer_history_oper() -> Any:
    try:
        from app.db.oper.transferhistory import TransferHistoryOper

        return TransferHistoryOper()
    except ImportError:
        from app.db.transferhistory_oper import TransferHistoryOper  # type: ignore[import-not-found]

        return TransferHistoryOper()


def _get_subscribe_oper() -> Any:
    try:
        from app.db.oper.subscribe import SubscribeOper

        return SubscribeOper()
    except ImportError:
        from app.db.subscribe_oper import SubscribeOper  # type: ignore[import-not-found]

        return SubscribeOper()


class LibraryGuard(_PluginBase):
    plugin_name = "媒体库守护"
    plugin_desc = (
        "搜索订阅自动预配识别词，整理入库与覆写前同步拦截错季、超集与画质降级并异步自愈重整，"
        "下载前预检并四层实测维护识别词，自动刷新被覆盖的 .strm 媒体信息，定时巡检卡种、跨季与杜比视界 P5。"
    )
    plugin_icon = "Emby_A.png"
    plugin_version = "2.0.0"
    plugin_author = "EkkoG"
    author_url = "https://github.com/EkkoG/MoviePilot-Plugins"
    plugin_config_prefix = "libraryguard_"
    plugin_order = 27
    auth_level = 2

    def __init__(self) -> None:
        super().__init__()
        self._config_lock = threading.RLock()
        self._data_lock = threading.RLock()
        self._rules_lock = threading.Lock()
        self._audit_lock = threading.Lock()
        self._strm_lock = threading.Lock()
        self._dl_pool_lock = threading.Lock()
        self._dl_pool: Optional[ThreadPoolExecutor] = None
        self._in_flight_keys: Set[str] = set()
        self._strm_timer_lock = threading.Lock()
        self._strm_debounce_timer: Optional[threading.Timer] = None
        self._tmdb_cache_lock = threading.Lock()
        self._tmdb_seasons_cache: Dict[int, Tuple[float, List[TmdbSeasonInfo]]] = {}
        self._heal_lock = threading.Lock()
        self._self_heal_allowlist: Dict[Tuple[str, int], Tuple[float, str]] = {}
        self._retransferred_paths: Dict[str, float] = {}
        self._intercept_dedup: Dict[str, float] = {}
        self._pending_heal_items: Dict[str, List[Tuple[Any, str]]] = {}
        self._stop_event = threading.Event()
        self._warned_sim_fallback = False

        self._enabled: bool = False
        self._enable_download_guard: bool = True
        self._enable_transfer_guard: bool = True
        self._enable_overwrite_guard: bool = True
        self._enable_subscribe_prerule: bool = True
        self._auto_pause_mismatch: bool = True
        self._auto_apply_rules: bool = True
        self._auto_retransfer_healed: bool = True
        self._enable_strm_sync: bool = False
        self._enable_llm: bool = True
        self._notify: bool = True
        self._media_server: str = ""
        self._cron: str = "0 5 * * *"
        self._strm_sync_interval_minutes: int = 30
        self._strm_root: str = ""
        self._emby_strm_prefix: str = ""
        self._mediainfo_json_dir: str = ""
        self._audit_lookback_days: int = 30
        self._strm_max_per_run: int = 40
        self._stalled_hours: int = 72
        self._llm_model: str = ""
        self._llm_thinking_level: str = "auto"

    def init_plugin(self, config: Optional[dict] = None) -> None:
        self._stop_event.clear()
        if not config:
            return
        with self._config_lock:
            self._enabled = bool(config.get("enabled", False))
            self._enable_download_guard = bool(config.get("enable_download_guard", True))
            self._enable_transfer_guard = bool(config.get("enable_transfer_guard", True))
            self._enable_overwrite_guard = bool(config.get("enable_overwrite_guard", True))
            self._enable_subscribe_prerule = bool(config.get("enable_subscribe_prerule", True))
            self._auto_pause_mismatch = bool(config.get("auto_pause_mismatch", True))
            self._auto_apply_rules = bool(config.get("auto_apply_rules", True))
            self._auto_retransfer_healed = bool(config.get("auto_retransfer_healed", True))
            self._enable_strm_sync = bool(config.get("enable_strm_sync", False))
            self._enable_llm = bool(config.get("enable_llm", True))
            self._notify = bool(config.get("notify", True))
            self._media_server = str(config.get("media_server") or "").strip()
            self._cron = str(config.get("cron") or "0 5 * * *").strip() or "0 5 * * *"
            self._strm_sync_interval_minutes = _safe_int(config.get("strm_sync_interval_minutes"), 30, 5, 1440)
            self._strm_root = str(config.get("strm_root") or "").strip()
            self._emby_strm_prefix = str(config.get("emby_strm_prefix") or "").strip()
            self._mediainfo_json_dir = str(config.get("mediainfo_json_dir") or "").strip()
            self._audit_lookback_days = _safe_int(config.get("audit_lookback_days"), 30, 3, 365)
            self._strm_max_per_run = _safe_int(config.get("strm_max_per_run"), 40, 1, 500)
            self._stalled_hours = _safe_int(config.get("stalled_hours"), 72, 6, 720)
            self._llm_model = _normalize_llm_model(config.get("llm_model"))
            self._llm_thinking_level = _normalize_thinking_level(config.get("llm_thinking_level"))

    def _snapshot_config(self) -> GuardConfig:
        with self._config_lock:
            return GuardConfig(
                enabled=self._enabled,
                enable_download_guard=self._enable_download_guard,
                enable_transfer_guard=self._enable_transfer_guard,
                enable_overwrite_guard=self._enable_overwrite_guard,
                enable_subscribe_prerule=self._enable_subscribe_prerule,
                auto_pause_mismatch=self._auto_pause_mismatch,
                auto_apply_rules=self._auto_apply_rules,
                auto_retransfer_healed=self._auto_retransfer_healed,
                enable_strm_sync=self._enable_strm_sync,
                enable_llm=self._enable_llm,
                notify=self._notify,
                media_server=self._media_server,
                cron=self._cron,
                strm_sync_interval_minutes=self._strm_sync_interval_minutes,
                strm_root=self._strm_root,
                emby_strm_prefix=self._emby_strm_prefix,
                mediainfo_json_dir=self._mediainfo_json_dir,
                audit_lookback_days=self._audit_lookback_days,
                strm_max_per_run=self._strm_max_per_run,
                stalled_hours=self._stalled_hours,
                llm_model=self._llm_model,
                llm_thinking_level=self._llm_thinking_level,
            )

    def get_state(self) -> bool:
        with self._config_lock:
            return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def stop_service(self) -> None:
        self._stop_event.set()
        with self._strm_timer_lock:
            timer = self._strm_debounce_timer
            self._strm_debounce_timer = None
        if timer is not None:
            timer.cancel()
        with self._dl_pool_lock:
            pool = self._dl_pool
            self._dl_pool = None
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)

    # ------------------------------------------------------------------
    # 持久化读写 & 后台任务提交辅助
    # ------------------------------------------------------------------

    def _load_list_data(self, key: str) -> List[Dict[str, Any]]:
        raw = self.get_data(key)
        if not isinstance(raw, list):
            return []
        return [dict(x) for x in raw if isinstance(x, dict)]

    def _load_dict_data(self, key: str) -> Dict[str, Any]:
        raw = self.get_data(key)
        return dict(raw) if isinstance(raw, dict) else {}

    def _set_last_status(self, level: str, message: str) -> None:
        with self._data_lock:
            self.save_data(
                "last_status",
                {"time": _now_str(), "level": level, "message": str(message or "").strip()},
            )

    def _submit_bg_task(self, dedup_key: str, fn: Any) -> bool:
        """在有界后台线程池提交异步任务，关闭后绝不新建/泄漏线程池。"""
        def _wrapped() -> None:
            try:
                if not self._stop_event.is_set():
                    fn()
            except Exception as exc:  # noqa: BLE001
                logger.error(f"[LibraryGuard] 后台任务异常 ({dedup_key}): {sanitize_secret_text(str(exc))}")
            finally:
                with self._dl_pool_lock:
                    self._in_flight_keys.discard(dedup_key)

        with self._dl_pool_lock:
            if self._stop_event.is_set() or dedup_key in self._in_flight_keys:
                return False
            if self._dl_pool is None:
                self._dl_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="libguard-bg")
            self._in_flight_keys.add(dedup_key)
            try:
                self._dl_pool.submit(_wrapped)
                return True
            except RuntimeError:
                self._in_flight_keys.discard(dedup_key)
                return False

    def _get_strm_state_file(self) -> Path:
        base: Optional[Path] = None
        getter = getattr(self, "get_data_path", None)
        if callable(getter):
            try:
                p = getter()
                if p:
                    base = Path(p)
            except Exception:  # noqa: BLE001
                base = None
        if base is None:
            base = Path("/tmp") / f"{self.__class__.__name__.lower()}_data"
            logger.warning(f"[LibraryGuard] 未获取到插件数据目录，.strm 指纹暂存至临时目录：{base}")
            try:
                base.mkdir(parents=True, exist_ok=True)
                os.chmod(base, 0o700)
            except OSError:
                pass
        return base / "strm_fingerprints.json"

    # ------------------------------------------------------------------
    # 宿主服务复用（Emby / TMDB 缓存 / LLM + 只读工具 / 订阅事务 / WordsMatcher）
    # ------------------------------------------------------------------

    def _create_emby_client(self, server_name: str = "") -> Tuple[EmbyGuardClient, str]:
        services = MediaServerHelper().get_services() or {}
        selected = None
        selected_name = ""
        wanted = (server_name or "").strip()
        for name, svc in services.items():
            stype = str(getattr(svc, "type", "") or "").lower()
            if stype != "emby":
                continue
            if wanted:
                if str(name).strip() == wanted:
                    selected = svc
                    selected_name = str(name)
                    break
            elif selected is None:
                selected = svc
                selected_name = str(name)
        if selected is None:
            if wanted:
                raise EmbyGuardError(f"未找到指定的 Emby 媒体服务器：{wanted}")
            raise EmbyGuardError("MoviePilot 中未配置可用的 Emby 媒体服务器")

        cfg = getattr(selected, "config", None)
        if cfg is None:
            raise EmbyGuardError(f"媒体服务器 {selected_name} 缺少配置对象")
        inner = getattr(cfg, "config", None) or {}
        if not isinstance(inner, dict):
            inner = {}
        host = str(inner.get("host") or getattr(cfg, "host", "") or "").strip()
        apikey = str(inner.get("apikey") or getattr(cfg, "apikey", "") or "").strip()
        return EmbyGuardClient(host=host, apikey=apikey, timeout=45), selected_name

    @staticmethod
    async def _invoke_host_llm(
        sys_prompt: str,
        user_prompt: str,
        timeout: float = 90.0,
        *,
        model: Optional[str] = None,
        thinking_level: str = "auto",
        tool_runtime: Optional[GuardToolRuntime] = None,
        stop_event: Optional[threading.Event] = None,
    ) -> str:
        from app.agent.llm.helper import LLMHelper

        llm_kwargs: Dict[str, Any] = {
            "streaming": False,
            "thinking_level": _normalize_thinking_level(thinking_level),
        }
        clean_model = _normalize_llm_model(model)
        if clean_model:
            llm_kwargs["model"] = clean_model
        llm = await LLMHelper.get_llm(**llm_kwargs)
        try:
            if tool_runtime is not None:
                loop_res = await run_tool_assisted_review(
                    llm,
                    sys_prompt,
                    user_prompt,
                    tool_runtime,
                    extract_text_fn=LLMHelper.extract_text_content,
                    stop_event=stop_event,
                    total_timeout=max(60.0, timeout),
                )
                if loop_res.content:
                    return loop_res.content.strip()
                if stop_event is not None and stop_event.is_set():
                    return ""
                if loop_res.tool_supported and loop_res.rounds_used > 0:
                    logger.warning(f"[LibraryGuard] 工具辅助决策未产出文本，降级直出：{loop_res.error}")

            if stop_event is not None and stop_event.is_set():
                return ""

            try:
                from langchain_core.messages import HumanMessage, SystemMessage

                messages: Any = [SystemMessage(content=sys_prompt), HumanMessage(content=user_prompt)]
            except ImportError:
                messages = [
                    {"role": "system", "content": sys_prompt},
                    {"role": "user", "content": user_prompt},
                ]
            response = await asyncio.wait_for(llm.ainvoke(messages), timeout=timeout)
            return LLMHelper.extract_text_content(getattr(response, "content", response)).strip()
        finally:
            await LLMHelper.close_llm(llm)

    def _build_tool_runtime(self, *, download_hash: str = "", downloader: str = "") -> GuardToolRuntime:
        return GuardToolRuntime(
            fetch_tmdb_episodes=self._fetch_tmdb_episodes,
            search_tmdb_tv=self._search_tmdb_tv,
            list_torrent_files=self._list_torrent_files,
            list_show_transfers=self._list_show_transfers,
            read_custom_rules=lambda: self._read_custom_identifiers()[0],
            simulate_rule=self._simulate_mp_rule,
            default_download_hash=download_hash,
            default_downloader=downloader,
        )

    @staticmethod
    def _search_tmdb_tv(query: str) -> List[Dict[str, Any]]:
        try:
            from app.chain.media import MediaChain
            from app.schemas.types import MediaSource, MediaType
            try:
                from app.sdk.media import MetaInfo
            except ImportError:
                from app.core.metainfo import MetaInfo

            meta = MetaInfo(query, force_video=True, mtype=MediaType.TV)
            if not getattr(meta, "name", None):
                meta.cn_name = query
            meta.type = MediaType.TV
            medias = MediaChain().search_medias(meta=meta, media_source=MediaSource.TMDB) or []
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 搜索 TMDB({query}) 失败: {exc}")
            return []
        out: List[Dict[str, Any]] = []
        for m in medias:
            mtype = normalize_media_type(_field_of(m, "type"))
            if mtype and mtype != "tv":
                continue
            tid = parse_tmdb_id(_field_of(m, "tmdb_id") or _field_of(m, "media_id"))
            if not tid:
                continue
            out.append(
                {
                    "tmdb_id": tid,
                    "title": str(_field_of(m, "title") or "").strip(),
                    "year": str(_field_of(m, "year") or "").strip(),
                    "overview": str(_field_of(m, "overview") or "").strip()[:100],
                }
            )
            if len(out) >= 6:
                break
        return out

    @staticmethod
    def _list_torrent_files(dl_hash: str, downloader: str) -> List[str]:
        try:
            from app.chain.download import DownloadChain

            raw_files = DownloadChain().torrent_files(dl_hash, downloader=downloader or None) or []
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 获取种子文件列表失败 ({dl_hash}): {exc}")
            return []
        video_exts = (".mkv", ".mp4", ".avi", ".ts", ".m2ts", ".mov", ".wmv", ".flv", ".webm", ".iso")
        names: List[str] = []
        for f in raw_files:
            name = str(_field_of(f, "name") or (f if isinstance(f, str) else "") or "").strip()
            if name and name.lower().endswith(video_exts):
                names.append(name)
        if not names:
            names = [str(_field_of(f, "name") or (f if isinstance(f, str) else "") or "").strip() for f in raw_files]
            names = [n for n in names if n]
        names.sort()
        return names

    def _list_show_transfers(self, tmdb_id: int) -> List[Dict[str, Any]]:
        rows = self._load_recent_transfer_rows(lookback_days=365, max_rows=1500)
        return [r for r in rows if r.get("status") and extract_tmdb_id_from_record(r) == tmdb_id]

    def _call_llm_sync(
        self,
        sys_prompt: str,
        user_prompt: str,
        cfg: GuardConfig,
        *,
        tool_runtime: Optional[GuardToolRuntime] = None,
    ) -> str:
        timeout = 115.0 if tool_runtime is not None else 90.0
        return _run_coro_sync(
            self._invoke_host_llm(
                sys_prompt,
                user_prompt,
                timeout=timeout,
                model=cfg.llm_model or None,
                thinking_level=cfg.llm_thinking_level,
                tool_runtime=tool_runtime,
                stop_event=self._stop_event,
            ),
            timeout=timeout + 10.0,
        )

    def _get_tmdb_seasons_cached(self, tmdb_id: int) -> List[TmdbSeasonInfo]:
        now = time.monotonic()
        with self._tmdb_cache_lock:
            hit = self._tmdb_seasons_cache.get(tmdb_id)
            if hit is not None and now < hit[0]:
                return list(hit[1])
        seasons = self._fetch_tmdb_seasons(tmdb_id)
        ttl = _TMDB_SEASONS_CACHE_TTL if seasons else _TMDB_SEASONS_NEG_TTL
        with self._tmdb_cache_lock:
            cur_now = time.monotonic()
            for k in [k for k, (exp, _v) in self._tmdb_seasons_cache.items() if exp <= cur_now]:
                self._tmdb_seasons_cache.pop(k, None)
            if len(self._tmdb_seasons_cache) >= _TMDB_SEASONS_CACHE_MAX and tmdb_id not in self._tmdb_seasons_cache:
                oldest = min(self._tmdb_seasons_cache, key=lambda k: self._tmdb_seasons_cache[k][0])
                self._tmdb_seasons_cache.pop(oldest, None)
            self._tmdb_seasons_cache[tmdb_id] = (cur_now + ttl, list(seasons))
        return seasons

    @staticmethod
    def _fetch_tmdb_tv_info(tmdb_id: int) -> Dict[str, Any]:
        try:
            from app.chain.tmdb import TmdbChain
            from app.schemas.types import MediaType

            info = TmdbChain().tmdb_info(tmdb_id, MediaType.TV) or {}
            return info if isinstance(info, dict) else {}
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 获取 TMDB({tmdb_id}) 剧集详情失败: {exc}")
            return {}

    @staticmethod
    def _fetch_tmdb_seasons(tmdb_id: int) -> List[TmdbSeasonInfo]:
        try:
            from app.chain.tmdb import TmdbChain

            raw_seasons = TmdbChain().tmdb_seasons(tmdb_id) or []
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 获取 TMDB({tmdb_id}) 分季信息失败: {exc}")
            return []
        out: List[TmdbSeasonInfo] = []
        for s in raw_seasons:
            s_no = _field_of(s, "season_number")
            if s_no is None or isinstance(s_no, bool):
                continue
            try:
                num = int(s_no)
            except (TypeError, ValueError):
                continue
            ep_cnt = _safe_int(_field_of(s, "episode_count"), 0, 0, 5000)
            air_year = parse_year(_field_of(s, "air_date"))
            name = str(_field_of(s, "name") or "").strip()
            out.append(TmdbSeasonInfo(season_number=num, episode_count=ep_cnt, air_year=air_year, name=name))
        out.sort(key=lambda x: x.season_number)
        return out

    @staticmethod
    def _fetch_tmdb_episodes(tmdb_id: int, season: int) -> List[TmdbEpisodeInfo]:
        try:
            from app.chain.tmdb import TmdbChain

            raw_eps = TmdbChain().tmdb_episodes(tmdb_id, season) or []
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 获取 TMDB({tmdb_id}) S{season:02d} 分集失败: {exc}")
            return []
        out: List[TmdbEpisodeInfo] = []
        for ep in raw_eps:
            ep_no = _field_of(ep, "episode_number")
            if ep_no is None or isinstance(ep_no, bool):
                continue
            try:
                num = int(ep_no)
            except (TypeError, ValueError):
                continue
            out.append(
                TmdbEpisodeInfo(
                    episode_number=num,
                    air_date=str(_field_of(ep, "air_date") or "").strip(),
                    name=str(_field_of(ep, "name") or "").strip(),
                )
            )
        out.sort(key=lambda x: x.episode_number)
        return out

    def _simulate_mp_rule(self, rule: str, filename: str) -> SimulationResult:
        """优先调用 MoviePilot v3 宿主真实的 WordsMatcher + MetaInfo；仅 ImportError 时回退轻量模拟。"""
        WordsMatcher = None
        MetaInfo = None
        try:
            from app.sdk.media import MetaInfo as _MetaInfo, WordsMatcher as _WordsMatcher

            MetaInfo, WordsMatcher = _MetaInfo, _WordsMatcher
        except ImportError:
            try:
                from app.domain.meta.words import WordsMatcher as _WordsMatcher
                from app.domain.metainfo import MetaInfo as _MetaInfo

                MetaInfo, WordsMatcher = _MetaInfo, _WordsMatcher
            except ImportError:
                try:
                    from app.core.meta.words import WordsMatcher as _WordsMatcher
                    from app.core.metainfo import MetaInfo as _MetaInfo

                    MetaInfo, WordsMatcher = _MetaInfo, _WordsMatcher
                except ImportError:
                    if not self._warned_sim_fallback:
                        self._warned_sim_fallback = True
                        logger.warning("[LibraryGuard] 未加载宿主 WordsMatcher/MetaInfo，使用轻量内置模拟器")
                    return fallback_simulate_mp_rule(rule, filename)

        try:
            prepared, applied = WordsMatcher().prepare(filename, custom_words=[rule])
            meta = MetaInfo(filename, custom_words=[rule])
            applied_words = tuple(getattr(meta, "apply_words", None) or applied or ())
            return SimulationResult(
                prepared_title=str(prepared or filename),
                season=getattr(meta, "begin_season", None),
                begin_episode=getattr(meta, "begin_episode", None),
                end_episode=getattr(meta, "end_episode", None),
                applied_words=applied_words,
            )
        except Exception as exc:  # noqa: BLE001
            return SimulationResult(
                prepared_title=filename,
                season=None,
                begin_episode=None,
                end_episode=None,
                applied_words=(),
                error=f"宿主 WordsMatcher/MetaInfo 执行失败：{exc}",
            )

    @staticmethod
    def _read_custom_identifiers() -> Tuple[List[str], bool]:
        oper = _get_system_config_oper()
        raw = oper.get(SystemConfigKey.CustomIdentifiers)
        if isinstance(raw, str):
            return raw.splitlines(), True
        if isinstance(raw, list):
            return [str(x) for x in raw if x is not None and str(x).strip()], False
        return [], False

    @staticmethod
    def _write_custom_identifiers(rules: Sequence[str], *, as_str: bool = False) -> None:
        oper = _get_system_config_oper()
        payload: Any = "\n".join(rules) if as_str else list(rules)
        oper.set(SystemConfigKey.CustomIdentifiers, payload)

    def _collect_regression_filenames(
        self,
        *,
        exclude_tmdb_id: Optional[int] = None,
        exclude_title: str = "",
        limit: int = 200,
    ) -> List[str]:
        rows = self._load_recent_transfer_rows(lookback_days=90, max_rows=800)
        ex_title_low = str(exclude_title or "").strip().lower()
        out: List[str] = []
        seen: Set[str] = set()
        for row in rows:
            tid = extract_tmdb_id_from_record(row)
            if exclude_tmdb_id is not None and tid == exclude_tmdb_id:
                continue
            r_title = str(row.get("title") or "").strip().lower()
            if ex_title_low and r_title and ex_title_low == r_title:
                continue
            src = str(row.get("src") or "").strip()
            if not src:
                continue
            base = os.path.basename(src.replace("\\", "/"))
            if not base or base in seen:
                continue
            seen.add(base)
            out.append(base)
            if len(out) >= limit:
                break
        return out

    def _validate_and_commit_rule(
        self,
        *,
        rule: str,
        title: str,
        tmdb_id: Optional[int],
        positive_samples: Sequence[Tuple[str, Optional[int], Optional[int]]],
        expected_offset: Optional[int],
        reason: str,
        auto_apply: bool,
        source: str,
    ) -> Tuple[SandboxResult, bool]:
        """运行四层实测校验；在统一锁序（_rules_lock -> _data_lock）下原子更新 CustomIdentifiers 与记录。"""
        reg_files = self._collect_regression_filenames(exclude_tmdb_id=tmdb_id, exclude_title=title, limit=200)
        with self._rules_lock:
            existing, is_str_fmt = self._read_custom_identifiers()
            sb = verify_custom_identifier_rule(
                rule,
                positive_samples=positive_samples,
                expected_offset=expected_offset,
                existing_rules=existing,
                regression_filenames=reg_files,
                simulator=self._simulate_mp_rule,
            )
            if not sb.passed:
                return sb, False

            if auto_apply:
                updated, comment = append_managed_rule_to_list(
                    existing,
                    sb.normalized_rule,
                    title=title,
                    date_str=_today_str(),
                )
                if not comment:
                    return SandboxResult(passed=False, stage_failed="duplicate", reason="规则已存在"), False
                self._write_custom_identifiers(updated, as_str=is_str_fmt)

            rule_id = _short_id(sb.normalized_rule)
            now_s = _now_str()
            record = {
                "id": rule_id,
                "rule": sb.normalized_rule,
                "title": title,
                "tmdb_id": tmdb_id,
                "reason": reason,
                "source": source,
                "expected_offset": expected_offset,
                "samples": list(sb.sample_outputs[:2]),
                "positive_samples": [list(s) for s in positive_samples[:3]],
                "created_at": now_s,
                "status": "applied" if auto_apply else "pending",
            }
            with self._data_lock:
                if auto_apply:
                    ledger = self._load_list_data("rule_ledger")
                    ledger = [r for r in ledger if r.get("id") != rule_id]
                    ledger.insert(0, record)
                    self.save_data("rule_ledger", ledger[:_MAX_RULE_HISTORY])
                    pending = [r for r in self._load_list_data("pending_rules") if r.get("id") != rule_id]
                    self.save_data("pending_rules", pending)
                else:
                    pending = [r for r in self._load_list_data("pending_rules") if r.get("id") != rule_id]
                    pending.insert(0, record)
                    self.save_data("pending_rules", pending[:_MAX_PENDING_RULES])
        return sb, auto_apply

    # ------------------------------------------------------------------
    # 模块 A：搜索/订阅阶段预配识别词（EventType.SubscribeAdded + 批量巡检补齐）
    # ------------------------------------------------------------------

    @eventmanager.register(EventType.SubscribeAdded)
    def handle_subscribe_added(self, event: Event) -> None:
        """监听新增订阅事件：异步为多季剧（S02+）或合并季连载自动预配年份锁定的全局识别词，避免搜索阶段漏抓高画质源。"""
        cfg = self._snapshot_config()
        if not cfg.enabled or not cfg.enable_subscribe_prerule or self._stop_event.is_set():
            return
        if not event or not event.event_data:
            return
        sub_id = _safe_int(_field_of(event.event_data, "subscribe_id") or _field_of(event.event_data, "id"), 0, 0, 10**9)
        if sub_id <= 0:
            return
        self._submit_bg_task(f"sub_prerule:{sub_id}", lambda: self.preprovision_subscription_by_id(sub_id, cfg=cfg))

    def _get_subscription_by_id(self, sub_id: int) -> Optional[Dict[str, Any]]:
        try:
            from app.sdk.queries import get_subscription

            sub = get_subscription(sub_id)
            return self._normalize_sub_row(sub) if sub is not None else None
        except ImportError:
            pass
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 通过 SDK 读取订阅#{sub_id} 失败: {exc}")
        try:
            sub = _get_subscribe_oper().get(sub_id)
            return self._normalize_sub_row(sub) if sub is not None else None
        except Exception:  # noqa: BLE001
            return None

    def preprovision_subscription_by_id(self, sub_id: int, *, cfg: Optional[GuardConfig] = None) -> Dict[str, Any]:
        sub = self._get_subscription_by_id(sub_id)
        if not sub:
            return {"updated": False, "reason": "订阅不存在"}
        return self.preprovision_subscription(sub, cfg=cfg)

    def _extract_en_title_from_tmdb(self, tv_info: Dict[str, Any], cn_title: str) -> str:
        """从 TMDB 剧集详情提取可靠的英文标题（兼容中文/日文剧 original_name 非英文的情况）。"""
        candidates: List[str] = []
        for k in ("original_name", "name"):
            val = str(tv_info.get(k) or "").strip()
            if val:
                candidates.append(val)
        alt = tv_info.get("alternative_titles")
        if isinstance(alt, dict):
            for row in alt.get("results") or []:
                if isinstance(row, dict) and str(row.get("iso_3166_1") or "").upper() in ("US", "GB", ""):
                    t = str(row.get("title") or "").strip()
                    if t:
                        candidates.append(t)
        for cand in candidates:
            if cand == cn_title:
                continue
            ascii_letters = sum(1 for c in cand if c.isascii() and c.isalpha())
            if ascii_letters >= 4 and all(ord(c) < 128 for c in cand):
                return cand
        return ""

    def preprovision_subscription(self, sub: Dict[str, Any], *, cfg: Optional[GuardConfig] = None) -> Dict[str, Any]:
        """
        为单条剧集订阅生成带年份锁定的精准识别词，并通过四层校验写入全局 CustomIdentifiers
        （带 # [LibraryGuard-Sub #<id>] 注释，不写入 subscribe.custom_words，
        兼容全版本 MoviePilot v3 且保留 CandidateIndex 极速索引与已有全局规则）。
        """
        active_cfg = cfg or self._snapshot_config()
        sub_id = int(sub.get("id") or 0)
        if sub_id <= 0:
            return {"updated": False, "reason": "订阅编号无效"}
        if str(sub.get("state") or "").strip().upper() in ("S", "STOPPED"):
            return {"updated": False, "reason": "订阅已停止"}
        mtype = normalize_media_type(sub.get("type"))
        if mtype and mtype != "tv":
            return {"updated": False, "reason": "非剧集订阅"}
        tid = extract_tmdb_id_from_record(sub)
        season = parse_season_number(sub.get("season"))
        if tid is None or season is None or season <= 0:
            return {"updated": False, "reason": "缺少 TMDB 编号或季号"}

        seasons = self._get_tmdb_seasons_cached(tid)
        if not seasons:
            return {"updated": False, "reason": "未获取到 TMDB 分季信息"}
        season_info = next((s for s in seasons if s.season_number == season), None)
        if season_info is None:
            return {"updated": False, "reason": "目标季不在 TMDB 分季中"}

        tv_info = self._fetch_tmdb_tv_info(tid)
        cn_title = str(sub.get("name") or tv_info.get("name") or "").strip()
        en_title = self._extract_en_title_from_tmdb(tv_info, cn_title)

        cour_est: Optional[CourOffsetEstimate] = None
        effective_total_ep = max(int(sub.get("total_episode") or 0), int(season_info.episode_count or 0))
        if season == 1 and effective_total_ep >= 20:
            s1_eps = self._fetch_tmdb_episodes(tid, 1)
            if s1_eps:
                cour_est = estimate_cour_episode_offset(
                    s1_eps,
                    target_season=1,
                    declared_season=None,
                    torrent_year=datetime.now(_resolve_host_tz()).year,
                )

        reg_files = self._collect_regression_filenames(exclude_tmdb_id=tid, exclude_title=cn_title, limit=200)
        added: List[str] = []
        with self._rules_lock:
            existing, is_str_fmt = self._read_custom_identifiers()
            candidate_rules = build_subscription_pre_rules(
                cn_title=cn_title,
                en_title=en_title,
                target_season=season,
                season_air_year=season_info.air_year,
                season_name=season_info.name,
                cour_estimate=cour_est,
                existing_rules=existing,
                regression_filenames=reg_files,
                simulator=self._simulate_mp_rule,
            )
            if not candidate_rules:
                return {"updated": False, "reason": "无需新增预配识别词"}

            updated = list(existing)
            prefix = f"{MANAGED_SUB_COMMENT_PREFIX} #{sub_id}]"
            for r in candidate_rules:
                updated, comment = append_managed_rule_to_list(
                    updated,
                    r,
                    title=f"{cn_title} S{season:02d}",
                    date_str=_today_str(),
                    comment_prefix=prefix,
                )
                if comment:
                    added.append(r)

            if not added:
                return {"updated": False, "reason": "已包含相应识别词"}
            self._write_custom_identifiers(updated, as_str=is_str_fmt)

            with self._data_lock:
                ledger = self._load_list_data("sub_rule_ledger")
                prev_rec = next((x for x in ledger if int(x.get("sub_id") or 0) == sub_id), None)
                merged_rules: List[str] = []
                if prev_rec and prev_rec.get("status") == "applied":
                    for old_r in prev_rec.get("rules") or []:
                        if old_r not in merged_rules:
                            merged_rules.append(old_r)
                for new_r in added:
                    if new_r not in merged_rules:
                        merged_rules.append(new_r)
                rec = {
                    "sub_id": sub_id,
                    "title": cn_title,
                    "season": season,
                    "tmdb_id": tid,
                    "rules": merged_rules,
                    "updated_at": _now_str(),
                    "status": "applied",
                }
                ledger = [x for x in ledger if int(x.get("sub_id") or 0) != sub_id]
                ledger.insert(0, rec)
                self.save_data("sub_rule_ledger", ledger[:_MAX_RULE_HISTORY])

        if active_cfg.notify:
            rules_preview = "\n".join(f"- {r}" for r in added[:4])
            self._send_notify(
                "媒体库守护：已预配搜索识别词",
                f"订阅：{cn_title} S{season:02d}（#{sub_id}）\n"
                f"已自动补充 {len(added)} 条年份锁定规则（通过四层校验），帮助搜索阶段匹配高画质非规范命名源：\n"
                f"{rules_preview}\n"
                f"如需撤回可在插件详情页按订阅一键还原。",
            )
        return {"updated": True, "sub_id": sub_id, "added": added}

    def preprovision_all_subscriptions(self, *, notify_summary: bool = True) -> Dict[str, Any]:
        """批量巡检所有活跃剧集订阅，为 S02+ 或跨年合并季补齐搜索阶段识别词。"""
        cfg = self._snapshot_config()
        subs = self._load_active_subscriptions()
        updated_items: List[Dict[str, Any]] = []
        # 批量执行时关闭逐条通知，汇总发一条
        quiet_cfg = GuardConfig(**{**cfg.__dict__, "notify": False})
        for s in subs:
            if self._stop_event.is_set():
                break
            res = self.preprovision_subscription(s, cfg=quiet_cfg)
            if res.get("updated"):
                updated_items.append({"sub_id": s.get("id"), "title": s.get("name"), "season": s.get("season"), "added": res.get("added")})

        msg = f"订阅预配检查完成：共检查 {len(subs)} 条订阅，本次新增预配 {len(updated_items)} 条。"
        if notify_summary and cfg.notify and updated_items:
            lines = [msg]
            for it in updated_items[:8]:
                lines.append(f"- {it['title']} S{int(it.get('season') or 0):02d}（新增 {len(it.get('added') or [])} 条）")
            self._send_notify("媒体库守护：订阅识别词预配完成", "\n".join(lines))
        return {"success": True, "message": msg, "updated": updated_items, "total_checked": len(subs)}

    # ------------------------------------------------------------------
    # 模块 B：同步整理前拦截（TransferIntercept）+ 异步大模型自愈重整
    # ------------------------------------------------------------------

    def _register_self_heal_allow(self, src_path: str, allow_season: Optional[int], reason_code: str = "") -> None:
        norm = str(src_path or "").replace("\\", "/").rstrip("/")
        if not norm or allow_season is None:
            return
        expires = time.monotonic() + _SELF_HEAL_ALLOWLIST_TTL
        with self._heal_lock:
            now = time.monotonic()
            for k in [k for k, (exp, _rc) in self._self_heal_allowlist.items() if exp <= now]:
                self._self_heal_allowlist.pop(k, None)
            self._self_heal_allowlist[(norm, int(allow_season))] = (expires, reason_code)

    def _is_self_heal_allowed(self, src_path: str, season: Optional[int], reason_code: str = "") -> bool:
        if season is None:
            return False
        norm = str(src_path or "").replace("\\", "/").rstrip("/")
        parent = os.path.dirname(norm).rstrip("/")
        now = time.monotonic()
        with self._heal_lock:
            for path_cand in (norm, parent):
                hit = self._self_heal_allowlist.get((path_cand, int(season)))
                if hit is None or now >= hit[0]:
                    continue
                allowed_rc = hit[1]
                # 绝不盲目绕过 episode_out_of_range（避免未偏移的集数漏网入库）
                if reason_code == "episode_out_of_range" and allowed_rc != "episode_out_of_range":
                    continue
                return True
        return False

    def _mark_path_retransferred(self, src_path: str) -> None:
        norm = str(src_path or "").replace("\\", "/").rstrip("/")
        if not norm:
            return
        now = time.monotonic()
        with self._heal_lock:
            for k in [k for k, exp in self._retransferred_paths.items() if exp <= now]:
                self._retransferred_paths.pop(k, None)
            self._retransferred_paths[norm] = now + _INTERCEPT_DEDUP_TTL

    def _unmark_path_retransferred(self, src_path: str) -> None:
        norm = str(src_path or "").replace("\\", "/").rstrip("/")
        if not norm:
            return
        with self._heal_lock:
            self._retransferred_paths.pop(norm, None)

    def _is_path_retransferred(self, src_path: str) -> bool:
        norm = str(src_path or "").replace("\\", "/").rstrip("/")
        if not norm:
            return False
        now = time.monotonic()
        with self._heal_lock:
            exp = self._retransferred_paths.get(norm)
            if exp is None:
                return False
            if now >= exp:
                self._retransferred_paths.pop(norm, None)
                return False
            return True

    def _enqueue_heal_item(self, dedup_key: str, fileitem: Any, src_path: str) -> bool:
        """
        将同一拦截批次的多个文件排队，返回 True 表示首次触发该批次（需启动异步自愈任务），
        返回 False 表示同批次后续文件（已加入队列，待自愈完成后一并重整）。
        """
        now = time.monotonic()
        with self._heal_lock:
            for k in [k for k, exp in self._intercept_dedup.items() if exp <= now]:
                self._intercept_dedup.pop(k, None)
                self._pending_heal_items.pop(k, None)
            is_first = dedup_key not in self._intercept_dedup
            if is_first:
                self._intercept_dedup[dedup_key] = now + _INTERCEPT_DEDUP_TTL
                self._pending_heal_items[dedup_key] = []
            q = self._pending_heal_items.setdefault(dedup_key, [])
            if fileitem is not None and len(q) < _MAX_PENDING_HEAL_ITEMS_PER_BATCH:
                if not any(existing_p == src_path for _fi, existing_p in q):
                    q.append((fileitem, src_path))
            return is_first

    def _drain_heal_items(self, dedup_key: str) -> List[Tuple[Any, str]]:
        with self._heal_lock:
            return list(self._pending_heal_items.pop(dedup_key, []))

    def _try_finish_heal_batch(self, dedup_key: str, *, release_dedup: bool) -> List[Tuple[Any, str]]:
        """
        原子收尾当前自愈批次：
        - 若重整期间有新拦截到的同批次文件入队，取出并返回继续处理（期间保持 dedup_key 持有）；
        - 若队列已空且 release_dedup=True，原子释放 dedup_key，避免后续新文件滞留等待 10 分钟。
        """
        with self._heal_lock:
            q = self._pending_heal_items.get(dedup_key) or []
            if q:
                self._pending_heal_items[dedup_key] = []
                return list(q)
            self._pending_heal_items.pop(dedup_key, None)
            if release_dedup:
                self._intercept_dedup.pop(dedup_key, None)
            return []

    def _claim_intercept_dedup(self, dedup_key: str) -> bool:
        now = time.monotonic()
        with self._heal_lock:
            for k in [k for k, exp in self._intercept_dedup.items() if exp <= now]:
                self._intercept_dedup.pop(k, None)
                self._pending_heal_items.pop(k, None)
            if dedup_key in self._intercept_dedup:
                return False
            self._intercept_dedup[dedup_key] = now + _INTERCEPT_DEDUP_TTL
            return True

    @eventmanager.register(ChainEventType.TransferIntercept)
    def handle_transfer_intercept(self, event: Event) -> None:
        """
        整理上传前的毫秒级同步闸门：
        发现错季、超集或跨年错归时当场 cancel=True（绝不污染网盘 / 媒体库），并异步启动大模型自愈重整。
        """
        cfg = self._snapshot_config()
        if not cfg.enabled or not cfg.enable_transfer_guard or self._stop_event.is_set():
            return
        if not event or not event.event_data:
            return
        data = event.event_data
        if getattr(data, "cancel", False):
            return

        mediainfo = _field_of(data, "mediainfo")
        meta = _field_of(data, "meta")
        fileitem = _field_of(data, "fileitem")
        if normalize_media_type(_field_of(mediainfo, "type") or _field_of(meta, "type")) != "tv":
            return
        # 若该剧使用自定义 TMDB 剧集组（episode_group），其分季结构与默认 TMDB 分季不同，跳过默认分季拦截
        if _field_of(mediainfo, "episode_group"):
            return

        tmdb_id = extract_tmdb_id_from_record(
            {
                "tmdb_id": _field_of(mediainfo, "tmdb_id"),
                "media_source": _field_of(mediainfo, "media_source"),
                "media_id": _field_of(mediainfo, "media_id"),
            }
        )
        if tmdb_id is None:
            return

        src_path = str(_field_of(fileitem, "path") or "").strip()
        meta_season = parse_season_number(_field_of(meta, "begin_season"))
        meta_ep1 = _safe_int(_field_of(meta, "begin_episode"), 0, 0, 9999) or None
        meta_ep2 = _safe_int(_field_of(meta, "end_episode"), 0, 0, 9999) or None
        raw_applied = _field_of(meta, "apply_words") or ()
        applied_words = tuple(str(w) for w in raw_applied if str(w or "").strip()) if isinstance(raw_applied, (list, tuple)) else ()

        tmdb_seasons = self._get_tmdb_seasons_cached(tmdb_id)
        if not tmdb_seasons:
            return

        decision = evaluate_transfer_intercept(
            src_path=src_path,
            meta_season=meta_season,
            meta_begin_episode=meta_ep1,
            meta_end_episode=meta_ep2,
            tmdb_seasons=tmdb_seasons,
            applied_words=applied_words,
        )
        if not decision.should_cancel:
            return

        if self._is_self_heal_allowed(src_path, meta_season, decision.reason_code):
            return

        data.cancel = True
        data.source = self.__class__.__name__
        data.reason = decision.summary

        # 若该文件刚执行过自愈重整仍触发拦截（例如新写入识别词未生效），保持阻断且不再循环调用大模型
        if self._is_path_retransferred(src_path):
            return

        title = str(_field_of(mediainfo, "title") or f"TMDB:{tmdb_id}").strip()
        src_dir = os.path.dirname(src_path.replace("\\", "/")) or src_path
        dedup_key = f"ti:{tmdb_id}:{src_dir}:{decision.reason_code}"
        if not self._enqueue_heal_item(dedup_key, fileitem, src_path):
            return

        rec_id = _short_id(f"{dedup_key}:{_now_ts()}")
        rec = {
            "id": rec_id,
            "time": _now_str(),
            "kind": "transfer_intercept",
            "title": title,
            "tmdb_id": tmdb_id,
            "src_path": src_path,
            "meta_season": meta_season,
            "reason_code": decision.reason_code,
            "reason": decision.summary,
            "heal_status": "pending",
            "status": "blocked",
        }
        with self._data_lock:
            items = [x for x in self._load_list_data("intercepted_transfers") if x.get("id") != rec_id]
            items.insert(0, rec)
            self.save_data("intercepted_transfers", items[:_MAX_INTERCEPTED_RECORDS])

        target_storage = str(_field_of(data, "target_storage") or "").strip() or None
        orig_transfer_type = str(_field_of(data, "transfer_type") or "").strip().lower()

        self._submit_bg_task(
            f"heal:{rec_id}",
            lambda: self._heal_intercepted_transfer(
                rec_id=rec_id,
                dedup_key=dedup_key,
                fileitem=fileitem,
                src_path=src_path,
                title=title,
                tmdb_id=tmdb_id,
                meta_season=meta_season,
                meta_begin_episode=meta_ep1,
                intercept_reason=decision.summary,
                reason_code=decision.reason_code,
                tmdb_seasons=tmdb_seasons,
                target_storage=target_storage,
                orig_transfer_type=orig_transfer_type,
                cfg=cfg,
            ),
        )

    def _heal_intercepted_transfer(
        self,
        *,
        rec_id: str,
        dedup_key: str,
        fileitem: Any,
        src_path: str,
        title: str,
        tmdb_id: int,
        meta_season: Optional[int],
        meta_begin_episode: Optional[int],
        intercept_reason: str,
        reason_code: str,
        tmdb_seasons: Sequence[TmdbSeasonInfo],
        target_storage: Optional[str],
        orig_transfer_type: str,
        cfg: GuardConfig,
    ) -> Dict[str, Any]:
        """异步大模型研判被拦截的整理文件：自动补识别词或指定季以 copy 非破坏模式批量重整入库（绝不删本地文件）。"""
        valid_seasons = {s.season_number for s in tmdb_seasons if s.season_number >= 0}
        src_year = parse_year_from_media_path(src_path, skip_multi_season_parent=True)
        cour_est: Optional[CourOffsetEstimate] = None
        if reason_code == "season_not_in_tmdb":
            s1_eps = self._fetch_tmdb_episodes(tmdb_id, 1)
            if s1_eps:
                cour_est = estimate_cour_episode_offset(
                    s1_eps,
                    target_season=1,
                    declared_season=meta_season,
                    torrent_year=src_year,
                )

        verdict = DownloadVerdict(verdict="uncertain", confidence="low", reason=intercept_reason)
        if cfg.enable_llm:
            try:
                sys_p, user_p = build_transfer_intercept_prompt(
                    src_path=src_path,
                    title=title,
                    tmdb_id=tmdb_id,
                    meta_season=meta_season,
                    meta_begin_episode=meta_begin_episode,
                    intercept_reason=intercept_reason,
                    tmdb_seasons=tmdb_seasons,
                    cour_estimate=cour_est,
                )
                raw = self._call_llm_sync(sys_p, user_p, cfg, tool_runtime=self._build_tool_runtime())
                verdict = parse_download_verdict_response(raw)
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[LibraryGuard] 整理拦截自愈调用大模型失败: {sanitize_secret_text(str(exc))}")
        elif cour_est is not None and cour_est.confidence == "exact":
            verdict = DownloadVerdict(
                verdict="offset_rule",
                confidence="high",
                target_season=cour_est.target_season,
                episode_offset=cour_est.offset,
                reason=cour_est.reason,
            )

        healed_msg = ""
        heal_status = "blocked"
        safe_mode = orig_transfer_type if orig_transfer_type in ("copy", "link", "softlink") else "copy"
        batch_total = 1

        def _retransfer_batch_until_empty(
            *,
            manual_season: Optional[int],
            allow_season: int,
        ) -> Tuple[int, int, str]:
            """在规则提交或判定完成后循环排空批次队列（含途中新到文件），全部完成后原子释放去重锁。"""
            seen_paths: Set[str] = set()
            ok_total = 0
            attempted_total = 0
            last_error = ""
            batch = self._drain_heal_items(dedup_key)
            if not batch and fileitem is not None:
                batch = [(fileitem, src_path)]

            while not self._stop_event.is_set():
                for q_fi, q_path in batch:
                    if self._stop_event.is_set() or len(seen_paths) >= _MAX_PENDING_HEAL_ITEMS_PER_BATCH:
                        break
                    norm_q = str(q_path or "").replace("\\", "/").rstrip("/")
                    if not norm_q or norm_q in seen_paths:
                        continue
                    seen_paths.add(norm_q)
                    attempted_total += 1
                    ok, detail = self._trigger_safe_retransfer(
                        fileitem=q_fi,
                        src_path=q_path,
                        tmdb_id=tmdb_id,
                        target_season=manual_season,
                        allow_season=allow_season,
                        target_storage=target_storage,
                        transfer_type=safe_mode,
                        reason_code=reason_code,
                    )
                    if ok:
                        ok_total += 1
                    else:
                        last_error = detail
                if len(seen_paths) >= _MAX_PENDING_HEAL_ITEMS_PER_BATCH:
                    self._try_finish_heal_batch(dedup_key, release_dedup=(ok_total > 0))
                    break
                next_batch = self._try_finish_heal_batch(dedup_key, release_dedup=(ok_total > 0))
                if not next_batch:
                    break
                batch = next_batch

            return ok_total, max(1, attempted_total), last_error

        # 路径 1：单集/少数文件拼写错标（如 S05E11 / S05E13）-> 批量按正确季号重整，不污染全局识别词
        if (
            verdict.verdict == "single_file_retransfer"
            and verdict.confidence == "high"
            and verdict.target_season is not None
            and verdict.target_season in valid_seasons
            and cfg.auto_retransfer_healed
        ):
            ok_cnt, batch_total, last_err = _retransfer_batch_until_empty(
                manual_season=verdict.target_season,
                allow_season=verdict.target_season,
            )
            if ok_cnt > 0:
                heal_status = "healed"
                healed_msg = f"已自动按第 {verdict.target_season} 季重新整理 {ok_cnt}/{batch_total} 个文件（{safe_mode}，未删源文件）"
            else:
                healed_msg = f"尝试自动重整失败：{last_err}"

        # 路径 2：整季规律性错季或合并季偏移 -> 四层校验写入全局识别词 + 规则落盘后再排空批量重整
        elif (
            verdict.verdict in ("offset_rule", "season_rewrite_rule")
            and verdict.confidence in ("high", "medium")
            and cfg.auto_apply_rules
        ):
            target_season = verdict.target_season
            episode_offset = 0
            can_apply = True
            if verdict.verdict == "offset_rule":
                if cour_est is None or cour_est.confidence != "exact" or cour_est.offset <= 0:
                    can_apply = False
                else:
                    target_season = cour_est.target_season
                    episode_offset = cour_est.offset

            if can_apply and target_season is not None and target_season in valid_seasons:
                base_name = os.path.basename(src_path.replace("\\", "/"))
                src_season = meta_season if meta_season is not None else 1
                samples = build_positive_samples_for_torrent(
                    base_name,
                    source_season=src_season,
                    target_season=target_season,
                    episode_offset=episode_offset,
                )
                cands: List[str] = []
                if verdict.proposed_rule:
                    cands.append(verdict.proposed_rule)
                synth = synthesize_candidate_rule(
                    base_name,
                    source_season=src_season,
                    target_season=target_season,
                    episode_offset=episode_offset,
                    torrent_year=src_year,
                )
                if synth and synth not in cands:
                    cands.append(synth)

                applied_rule = ""
                for cr in cands:
                    sb, applied_now = self._validate_and_commit_rule(
                        rule=cr,
                        title=title,
                        tmdb_id=tmdb_id,
                        positive_samples=samples,
                        expected_offset=episode_offset,
                        reason=verdict.reason or intercept_reason,
                        auto_apply=True,
                        source="transfer_intercept",
                    )
                    if sb.passed and applied_now:
                        applied_rule = sb.normalized_rule
                        break

                if applied_rule:
                    heal_status = "rule_applied"
                    healed_msg = f"已自动写入识别词：{applied_rule}"
                    if cfg.auto_retransfer_healed:
                        # 合并季偏移规则由新写入的全局识别词负责算集数，传 manual_season=None 让 MetaInfo 按新词重算；
                        # 但放行清单始终绑定明确整数 target_season（绝不使用 None 通配），若规则未生效则仍保持阻断
                        retransfer_season = None if verdict.verdict == "offset_rule" else target_season
                        ok_cnt, batch_total, last_err = _retransfer_batch_until_empty(
                            manual_season=retransfer_season,
                            allow_season=target_season,
                        )
                        if ok_cnt > 0:
                            heal_status = "healed"
                            healed_msg += f"；已触发重新整理 {ok_cnt}/{batch_total} 个文件（{safe_mode}）"
                        else:
                            healed_msg += f"；自动重整未触发：{last_err}"
                    else:
                        batch_total = max(1, len(self._drain_heal_items(dedup_key)))
                else:
                    batch_total = max(1, len(self._drain_heal_items(dedup_key)))
            else:
                batch_total = max(1, len(self._drain_heal_items(dedup_key)))
        else:
            # 维持拦截（wrong_match / uncertain 等）：清理队列缓存但保留 dedup_key 600 秒避免整包反复调大模型
            batch_total = max(1, len(self._drain_heal_items(dedup_key)))

        with self._data_lock:
            cur = self._load_list_data("intercepted_transfers")
            for item in cur:
                if item.get("id") == rec_id:
                    item["heal_status"] = heal_status
                    item["status"] = "healed" if heal_status == "healed" else "blocked"
                    if healed_msg:
                        item["heal_note"] = healed_msg
            self.save_data("intercepted_transfers", cur)

        if cfg.notify:
            self._send_notify(
                "媒体库守护：入库前拦截处理报告",
                f"剧集：{title}\n"
                f"拦截原因：{intercept_reason}\n"
                f"文件：{os.path.basename(src_path.replace(chr(92), '/'))}（同批次 {batch_total} 个）\n"
                f"处理结果：{healed_msg or ('已保持拦截未入库（' + (verdict.reason or '待人工核查') + '）')}",
            )
        return {"rec_id": rec_id, "heal_status": heal_status, "note": healed_msg}

    def _trigger_safe_retransfer(
        self,
        *,
        fileitem: Any,
        src_path: str,
        tmdb_id: int,
        target_season: Optional[int],
        allow_season: Optional[int] = None,
        target_storage: Optional[str],
        transfer_type: str = "copy",
        reason_code: str = "",
    ) -> Tuple[bool, str]:
        """
        以非破坏性模式（默认 copy）调用宿主 TransferChain.manual_transfer 重新入库。
        注意：必须传 target_path=None，交由宿主 DirectoryHelper 自动解析媒体库根目录，
        绝不把 TransferInterceptEventData 里的单文件目标路径当作库根目录传入！
        """
        effective_allow = allow_season if allow_season is not None else target_season
        self._register_self_heal_allow(src_path, effective_allow, reason_code=reason_code)
        self._mark_path_retransferred(src_path)
        try:
            from app.chain.transfer import TransferChain
            from app.schemas.types import MediaSource, MediaType

            ok, res = TransferChain().manual_transfer(
                fileitem=fileitem,
                target_storage=target_storage,
                target_path=None,
                media_source=MediaSource.TMDB,
                media_id=str(tmdb_id),
                mtype=MediaType.TV,
                season=target_season,
                transfer_type=transfer_type,
                background=True,
            )
            if not ok:
                self._unmark_path_retransferred(src_path)
            return bool(ok), str(res or "")
        except Exception as exc:  # noqa: BLE001
            self._unmark_path_retransferred(src_path)
            return False, sanitize_secret_text(str(exc))

    # ------------------------------------------------------------------
    # 模块 C：同路径覆写前同步裁判（TransferOverwriteCheck）
    # ------------------------------------------------------------------

    def _lookup_existing_transfer_by_dest(self, dest_path: str, *, storage: Optional[str] = None) -> Optional[Dict[str, Any]]:
        try:
            oper = _get_transfer_history_oper()
            try:
                row = oper.get_by_dest(dest_path, storage=storage) if storage else oper.get_by_dest(dest_path)
            except TypeError:
                row = oper.get_by_dest(dest_path)
            if row is not None:
                norm = self._normalize_transfer_row(row)
                if norm.get("status") is True:
                    return norm
        except Exception:  # noqa: BLE001
            pass
        return None

    @eventmanager.register(ChainEventType.TransferOverwriteCheck)
    def handle_transfer_overwrite_check(self, event: Event) -> None:
        """同路径覆盖前的毫秒级同步裁判：拦截画质降级覆写（如 SDR/P5 覆写 HDR 兼容版）与跨年错季覆写。"""
        cfg = self._snapshot_config()
        if not cfg.enabled or not cfg.enable_overwrite_guard or self._stop_event.is_set():
            return
        if not event or not event.event_data:
            return
        data = event.event_data
        if getattr(data, "overwrite", None) is not None:
            return
        if str(_field_of(data, "overwrite_mode") or "").strip().lower() == "never":
            return

        fileitem = _field_of(data, "fileitem")
        target_path_raw = _field_of(data, "target_path")
        target_storage = str(_field_of(data, "target_storage") or "").strip() or None
        src_path = str(_field_of(fileitem, "path") or "").strip()
        dest_path = str(target_path_raw or "").strip()
        if not src_path or not dest_path:
            return

        existing = self._lookup_existing_transfer_by_dest(dest_path, storage=target_storage)
        if not existing or not existing.get("src"):
            return

        existing_src = str(existing.get("src") or "").strip()
        if existing_src == src_path:
            return

        meta_season = parse_season_number(existing.get("seasons"))
        if self._is_self_heal_allowed(src_path, meta_season):
            return

        tid = extract_tmdb_id_from_record(existing)
        tmdb_seasons = self._get_tmdb_seasons_cached(tid) if tid else []

        decision = evaluate_overwrite_check(
            src_path=src_path,
            existing_src_hint=existing_src,
            meta_season=meta_season,
            tmdb_seasons=tmdb_seasons,
        )
        if not decision.reject_overwrite:
            return

        data.overwrite = False
        data.source = self.__class__.__name__
        data.reason = decision.summary

        title = str(existing.get("title") or os.path.basename(dest_path)).strip()
        src_dir = os.path.dirname(src_path.replace("\\", "/")) or src_path
        dedup_key = f"ow:{src_dir}:{decision.reason_code}"
        if not self._claim_intercept_dedup(dedup_key):
            return

        rec_id = _short_id(f"{dedup_key}:{_now_ts()}")
        rec = {
            "id": rec_id,
            "time": _now_str(),
            "kind": "overwrite_guard",
            "title": title,
            "tmdb_id": tid,
            "src_path": src_path,
            "meta_season": meta_season,
            "reason_code": decision.reason_code,
            "reason": decision.summary,
            "heal_status": "protected",
            "status": "protected",
        }
        with self._data_lock:
            items = [x for x in self._load_list_data("intercepted_transfers") if x.get("id") != rec_id]
            items.insert(0, rec)
            self.save_data("intercepted_transfers", items[:_MAX_INTERCEPTED_RECORDS])

        if cfg.notify:
            self._send_notify(
                "媒体库守护：已拦截同路径覆盖",
                f"剧集：{title}\n"
                f"拦截原因：{decision.summary}\n"
                f"原库源片：{os.path.basename(existing_src.replace(chr(92), '/'))}\n"
                f"被拦新片：{os.path.basename(src_path.replace(chr(92), '/'))}\n"
                f"库内原文件未受影响，本地种子文件未删除。",
            )

    # ------------------------------------------------------------------
    # 模块 D：下载前预检（EventType.DownloadAdded 异步执行，不阻塞下载流程）
    # ------------------------------------------------------------------

    @staticmethod
    def _extract_download_candidate(event_data: Any) -> Optional[TorrentCandidate]:
        if not event_data:
            return None
        context = _field_of(event_data, "context")
        torrent_info = _field_of(context, "torrent_info") or _field_of(event_data, "torrent_info")
        meta_info = _field_of(context, "meta_info") or _field_of(event_data, "meta_info")
        media_info = _field_of(context, "media_info") or _field_of(event_data, "media_info")

        t_title = str(_field_of(torrent_info, "title") or _field_of(meta_info, "org_string") or "").strip()
        if not t_title:
            return None
        t_sub = str(_field_of(torrent_info, "description") or _field_of(meta_info, "subtitle") or "").strip()
        dl_hash = str(_field_of(event_data, "hash") or _field_of(event_data, "download_hash") or "").strip()
        downloader = str(_field_of(event_data, "downloader") or "").strip()

        mtype = normalize_media_type(_field_of(media_info, "type") or _field_of(meta_info, "type"))
        tmdb_id = extract_tmdb_id_from_record(
            {
                "tmdb_id": _field_of(media_info, "tmdb_id"),
                "media_source": _field_of(media_info, "media_source"),
                "media_id": _field_of(media_info, "media_id"),
            }
        )

        raw_eps = _field_of(event_data, "episodes")
        ep_list: List[int] = []
        if isinstance(raw_eps, (list, tuple, set)):
            for x in raw_eps:
                if not isinstance(x, bool):
                    try:
                        ep_list.append(int(x))
                    except (TypeError, ValueError):
                        continue

        raw_applied = _field_of(meta_info, "apply_words") or ()
        applied_words = (
            tuple(str(w) for w in raw_applied if str(w or "").strip())
            if isinstance(raw_applied, (list, tuple))
            else ()
        )

        return TorrentCandidate(
            download_hash=dl_hash,
            downloader=downloader,
            torrent_title=t_title,
            torrent_subtitle=t_sub,
            media_type=mtype,
            tmdb_id=tmdb_id,
            media_title=str(_field_of(media_info, "title") or _field_of(meta_info, "name") or "").strip(),
            media_year=parse_year(_field_of(media_info, "year")),
            meta_season=parse_season_number(_field_of(meta_info, "begin_season")),
            meta_begin_episode=_safe_int(_field_of(meta_info, "begin_episode"), 0, 0, 9999) or None,
            meta_end_episode=_safe_int(_field_of(meta_info, "end_episode"), 0, 0, 9999) or None,
            meta_year=parse_year(_field_of(meta_info, "year")),
            episodes=tuple(sorted(set(ep_list))),
            applied_words=applied_words,
        )

    @eventmanager.register(EventType.DownloadAdded)
    def handle_download_added(self, event: Event) -> None:
        cfg = self._snapshot_config()
        if not cfg.enabled or not cfg.enable_download_guard or self._stop_event.is_set():
            return
        if not event or not event.event_data:
            return
        candidate = self._extract_download_candidate(event.event_data)
        if candidate is None or candidate.media_type != "tv" or not candidate.tmdb_id:
            return
        dedup_key = f"dl:{candidate.download_hash or _short_id(candidate.torrent_title)}"
        self._submit_bg_task(dedup_key, lambda: self.inspect_download_candidate(candidate, cfg=cfg))

    def inspect_download_candidate(
        self,
        candidate: TorrentCandidate,
        *,
        cfg: Optional[GuardConfig] = None,
    ) -> Dict[str, Any]:
        """执行单个下载种子的完整预检流程：确定性初筛 -> TMDB 分段偏移 -> 大模型工具辅助复核 -> 自动写识别词 / 暂停拦截。"""
        active_cfg = cfg or self._snapshot_config()
        if not candidate.tmdb_id or candidate.media_type != "tv":
            return {"action": "skip", "reason": "非剧集或缺少 TMDB 编号"}

        tmdb_seasons = self._get_tmdb_seasons_cached(candidate.tmdb_id)
        if not tmdb_seasons:
            return {"action": "skip", "reason": "未获取到 TMDB 分季信息"}

        valid_tmdb_seasons = {s.season_number for s in tmdb_seasons if s.season_number >= 0}
        signals = precheck_torrent_candidate(candidate, tmdb_seasons)
        if not signals:
            return {"action": "clean", "reason": "预检正常"}

        cour_est: Optional[CourOffsetEstimate] = None
        signal_codes = {s.code for s in signals}
        hint_title = extract_sequel_hint_from_text(candidate.torrent_title, include_trailing_digit=True)
        hint_sub = extract_sequel_hint_from_text(candidate.torrent_subtitle, include_trailing_digit=True)
        raw_season_hint = hint_title if hint_title is not None else hint_sub
        torrent_year = parse_year(candidate.torrent_title) or parse_year(candidate.torrent_subtitle) or candidate.meta_year

        if "season_not_in_tmdb" in signal_codes or "year_gap_merged_season" in signal_codes:
            s1_eps = self._fetch_tmdb_episodes(candidate.tmdb_id, 1)
            if s1_eps:
                cour_est = estimate_cour_episode_offset(
                    s1_eps,
                    target_season=1,
                    declared_season=raw_season_hint,
                    torrent_year=torrent_year,
                )

        verdict = self._resolve_download_verdict(candidate, signals, tmdb_seasons, cour_est, active_cfg)

        if verdict.verdict == "ok":
            return {"action": "ok", "verdict": verdict.verdict, "reason": verdict.reason}

        if verdict.verdict in ("offset_rule", "season_rewrite_rule") and verdict.confidence in ("high", "medium"):
            target_season = verdict.target_season
            episode_offset = 0
            can_auto_apply = False

            if verdict.verdict == "offset_rule":
                if cour_est is None or cour_est.offset <= 0:
                    verdict = DownloadVerdict(
                        verdict="uncertain",
                        confidence="low",
                        reason="未在 TMDB 分集日期中找到确切偏移依据，转为提醒",
                    )
                else:
                    target_season = cour_est.target_season
                    episode_offset = cour_est.offset
                    can_auto_apply = active_cfg.auto_apply_rules and cour_est.confidence == "exact"
            else:
                episode_offset = 0
                can_auto_apply = active_cfg.auto_apply_rules and verdict.confidence in ("high", "medium")

            if (
                verdict.verdict in ("offset_rule", "season_rewrite_rule")
                and target_season is not None
                and target_season in valid_tmdb_seasons
            ):
                source_season = raw_season_hint if raw_season_hint is not None else (candidate.meta_season or 1)
                positive_samples = build_positive_samples_for_torrent(
                    candidate.torrent_title,
                    source_season=source_season,
                    target_season=target_season,
                    episode_offset=episode_offset,
                )
                candidate_rules: List[str] = []
                if verdict.proposed_rule:
                    candidate_rules.append(verdict.proposed_rule)
                synth = synthesize_candidate_rule(
                    candidate.torrent_title,
                    source_season=source_season,
                    target_season=target_season,
                    episode_offset=episode_offset,
                    torrent_year=torrent_year,
                )
                if synth and synth not in candidate_rules:
                    candidate_rules.append(synth)

                last_sb = SandboxResult(passed=False, stage_failed="syntax", reason="未能生成可用识别词")
                for cand_rule in candidate_rules:
                    sb, applied_now = self._validate_and_commit_rule(
                        rule=cand_rule,
                        title=candidate.media_title or candidate.torrent_title,
                        tmdb_id=candidate.tmdb_id,
                        positive_samples=positive_samples,
                        expected_offset=episode_offset,
                        reason=verdict.reason or "; ".join(s.summary for s in signals),
                        auto_apply=can_auto_apply,
                        source="download_guard",
                    )
                    last_sb = sb
                    if sb.passed:
                        action_label = "rule_applied" if applied_now else "rule_suggested"
                        msg = (
                            f"【{'已自动写入识别词' if applied_now else '待确认识别词建议'}】"
                            f"{candidate.media_title or candidate.torrent_title}\n"
                            f"种子：{candidate.torrent_title}\n"
                            f"规则：{sb.normalized_rule}\n"
                            f"说明：{verdict.reason or signals[0].summary}"
                            + (
                                "\n种子无需暂停，下载完成后将自动按新规则入库；如发现偏差可在详情页一键撤回。"
                                if applied_now
                                else "\n请到插件详情页核对后一键写入。"
                            )
                        )
                        if active_cfg.notify:
                            self._send_notify("媒体库守护：识别词更新", msg)
                        return {"action": action_label, "rule": sb.normalized_rule, "reason": verdict.reason}
                    if sb.stage_failed == "duplicate":
                        return {"action": "rule_exists", "rule": sb.normalized_rule, "reason": sb.reason}

                verdict = DownloadVerdict(
                    verdict="rule_failed",
                    confidence=verdict.confidence,
                    reason=f"{verdict.reason or signals[0].summary}（识别词校验未通过：{last_sb.reason}）",
                )
            elif verdict.verdict in ("offset_rule", "season_rewrite_rule"):
                verdict = DownloadVerdict(
                    verdict="uncertain",
                    confidence="low",
                    reason=f"目标季号（{target_season}）不在 TMDB 分季清单中，已转为人工核查",
                )

        paused = False
        should_pause = (
            active_cfg.auto_pause_mismatch
            and bool(candidate.download_hash)
            and (
                (verdict.verdict == "wrong_match" and verdict.confidence in ("high", "medium"))
                or (verdict.verdict == "rule_failed" and verdict.confidence == "high")
            )
        )
        if should_pause:
            paused = self._pause_torrent(candidate.download_hash, candidate.downloader)

        rec_id = _short_id(candidate.download_hash or f"{candidate.torrent_title}:{_now_ts()}")
        rec = {
            "id": rec_id,
            "time": _now_str(),
            "title": candidate.media_title or candidate.torrent_title,
            "tmdb_id": candidate.tmdb_id,
            "torrent_title": candidate.torrent_title,
            "downloader": candidate.downloader,
            "download_hash": candidate.download_hash,
            "verdict": verdict.verdict,
            "confidence": verdict.confidence,
            "reason": verdict.reason or "; ".join(s.summary for s in signals),
            "signals": [s.summary for s in signals],
            "paused": paused,
            "status": "paused" if paused else "open",
        }
        with self._data_lock:
            items = [x for x in self._load_list_data("intercepted_downloads") if x.get("id") != rec_id]
            items.insert(0, rec)
            self.save_data("intercepted_downloads", items[:_MAX_INTERCEPTED_RECORDS])

        if active_cfg.notify:
            state_txt = "已自动暂停下载（未删文件）" if paused else "仅提醒（未暂停）"
            self._send_notify(
                "媒体库守护：下载预检处理报告",
                f"处理结果：{state_txt}\n"
                f"剧集：{rec['title']}\n"
                f"种子：{rec['torrent_title']}\n"
                f"原因：{rec['reason']}\n"
                f"可在插件详情页一键继续下载、删除种子和文件或忽略。",
            )
        return {"action": "paused" if paused else "warned", "record_id": rec_id, "reason": rec["reason"]}

    def _resolve_download_verdict(
        self,
        candidate: TorrentCandidate,
        signals: Sequence[PrecheckSignal],
        tmdb_seasons: Sequence[TmdbSeasonInfo],
        cour_est: Optional[CourOffsetEstimate],
        cfg: GuardConfig,
    ) -> DownloadVerdict:
        if cfg.enable_llm:
            try:
                sys_p, user_p = build_download_verdict_prompt(candidate, signals, tmdb_seasons, cour_est)
                runtime = self._build_tool_runtime(
                    download_hash=candidate.download_hash,
                    downloader=candidate.downloader,
                )
                raw = self._call_llm_sync(sys_p, user_p, cfg, tool_runtime=runtime)
                return parse_download_verdict_response(raw)
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[LibraryGuard] 下载预检调用大模型失败，回退规则判断: {sanitize_secret_text(str(exc))}")

        if cour_est is not None and cour_est.confidence == "exact":
            return DownloadVerdict(
                verdict="offset_rule",
                confidence="high",
                target_season=cour_est.target_season,
                episode_offset=cour_est.offset,
                reason=cour_est.reason,
            )
        for s in signals:
            if s.code == "year_gap_better_season":
                better = s.details.get("better_seasons") or []
                if len(better) == 1:
                    return DownloadVerdict(
                        verdict="season_rewrite_rule",
                        confidence="medium",
                        target_season=int(better[0]),
                        reason=s.summary,
                    )
        return DownloadVerdict(
            verdict="uncertain",
            confidence="medium",
            reason="; ".join(s.summary for s in signals),
        )

    @staticmethod
    def _pause_torrent(dl_hash: str, downloader: str) -> bool:
        try:
            from app.chain.download import DownloadChain

            return bool(DownloadChain().stop_torrents(hashs=dl_hash, downloader=downloader or None))
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 暂停种子失败 ({dl_hash}): {exc}")
            return False

    @staticmethod
    def _resume_torrent(dl_hash: str, downloader: str) -> bool:
        try:
            from app.chain.download import DownloadChain

            return bool(DownloadChain().start_torrents(hashs=dl_hash, downloader=downloader or None))
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 恢复种子失败 ({dl_hash}): {exc}")
            return False

    @staticmethod
    def _remove_torrent(dl_hash: str, downloader: str, delete_file: bool = True) -> bool:
        try:
            from app.chain.download import DownloadChain

            return bool(DownloadChain().remove_torrents(hashs=dl_hash, delete_file=delete_file, downloader=downloader or None))
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 删除种子失败 ({dl_hash}): {exc}")
            return False

    # ------------------------------------------------------------------
    # 模块 E：同路径 .strm 覆盖自动刷新 MediaInfoKeeper
    # ------------------------------------------------------------------

    @eventmanager.register(EventType.TransferComplete)
    def handle_transfer_complete(self, event: Event) -> None:
        cfg = self._snapshot_config()
        if not cfg.enabled or not cfg.enable_strm_sync or not cfg.strm_root or self._stop_event.is_set():
            return
        if not event or not event.event_data:
            return
        self._schedule_debounced_strm_sync()

    def _schedule_debounced_strm_sync(self, delay_sec: float = _TRANSFER_STRM_DEBOUNCE_SEC) -> None:
        timer_holder: List[Optional[threading.Timer]] = [None]

        def _fire() -> None:
            with self._strm_timer_lock:
                if self._strm_debounce_timer is not timer_holder[0]:
                    return
                self._strm_debounce_timer = None
            cfg = self._snapshot_config()
            if not self._stop_event.is_set() and cfg.enabled and cfg.enable_strm_sync and cfg.strm_root:
                self.run_strm_sync(dry_run=False, trigger="transfer")

        with self._strm_timer_lock:
            if self._stop_event.is_set():
                return
            if self._strm_debounce_timer is not None:
                self._strm_debounce_timer.cancel()
            timer = threading.Timer(delay_sec, _fire)
            timer.daemon = True
            timer_holder[0] = timer
            self._strm_debounce_timer = timer
            timer.start()

    def run_strm_sync(self, *, dry_run: bool = False, trigger: str = "schedule") -> Dict[str, Any]:
        cfg = self._snapshot_config()
        if not cfg.strm_root:
            return {"success": False, "message": "未配置 .strm 监控目录"}
        strm_root = Path(cfg.strm_root)
        if not strm_root.is_dir():
            msg = f".strm 监控目录不可读或不存在：{cfg.strm_root}"
            self._set_last_status("warning", msg)
            return {"success": False, "message": msg}

        if not self._strm_lock.acquire(blocking=False):
            return {"success": False, "message": "已有 .strm 刷新任务正在执行，请稍后再试"}

        client: Optional[EmbyGuardClient] = None
        try:
            state_file = self._get_strm_state_file()
            state = load_strm_state(state_file)
            json_dir = Path(cfg.mediainfo_json_dir) if cfg.mediainfo_json_dir else None
            now_ts = time.time()

            candidates, next_state, is_initial, aborted = scan_strm_candidates(
                strm_root,
                state,
                now=now_ts,
                json_dir=json_dir,
                stop_event=self._stop_event,
            )

            if aborted:
                return {"success": False, "message": "收到停止信号，已安全中止 .strm 扫描（未改动基线文件）"}

            if not candidates:
                if not dry_run:
                    save_strm_state(state_file, next_state)
                with self._data_lock:
                    prev_sum = self._load_dict_data("strm_summary")
                    summary = {
                        "time": _now_str(),
                        "tracked_count": len(next_state),
                        "changed_count": 0,
                        "refreshed_count": 0,
                        "total_refreshed": int(prev_sum.get("total_refreshed") or 0),
                        "unresolved_count": 0,
                        "is_initial_baseline": is_initial,
                    }
                    self.save_data("strm_summary", summary)
                msg = (
                    f"已建立 .strm 初始指纹基线（共 {len(next_state)} 个文件）"
                    if is_initial
                    else f"检查完成：未发现内容变化的 .strm 文件（已跟踪 {len(next_state)} 个）"
                )
                return {"success": True, "message": msg, "summary": summary}

            to_process = candidates[: cfg.strm_max_per_run]
            if dry_run:
                return {
                    "success": True,
                    "message": f"预检发现 {len(candidates)} 个已变化的 .strm 文件（本次预览前 {len(to_process)} 个）",
                    "candidates": [c["rel"] for c in to_process[:30]],
                    "tracked_count": len(next_state),
                }

            client, server_name = self._create_emby_client(cfg.media_server)
            path_to_id = client.build_path_to_id_map(stop_event=self._stop_event)
            if self._stop_event.is_set():
                return {"success": False, "message": "收到停止信号，中止 .strm 刷新"}
            emby_prefix = (cfg.emby_strm_prefix or cfg.strm_root).rstrip("/")

            resolved: List[Tuple[Dict[str, Any], str, str]] = []
            unresolved_list: List[Dict[str, Any]] = []
            for c in to_process:
                cpath = f"{emby_prefix}/{c['rel']}"
                iid = path_to_id.get(cpath)
                if not iid:
                    unresolved_list.append(c)
                    continue
                resolved.append((c, cpath, iid))

            ts_try = time.time()
            for c in unresolved_list:
                prev = state.get(c["rel"]) or {}
                prev_tried_sha = str(prev.get("tried_sha") or prev.get("sha") or "")
                prev_att = int(prev.get("attempts") or 0) if prev_tried_sha == c["sha"] else 0
                next_state[c["rel"]] = {
                    "sha": prev.get("sha") or "",
                    "tried_sha": c["sha"],
                    "last_tried_at": ts_try,
                    "attempts": prev_att + 1,
                }

            submitted = 0
            failed_batches = 0
            recent_entries: List[Dict[str, Any]] = []
            now_s = _now_str()
            batch_size = 20

            for idx in range(0, len(resolved), batch_size):
                if self._stop_event.is_set():
                    break
                chunk = resolved[idx : idx + batch_size]
                try:
                    ok, detail = client.refresh_mediainfo_batch(chunk, settle_delay=2.0, stop_event=self._stop_event)
                except EmbyGuardError as exc:
                    ok, detail = False, str(exc)

                ts_done = time.time()
                if ok:
                    submitted += len(chunk)
                    for c, _cpath, iid in chunk:
                        prev = state.get(c["rel"]) or {}
                        prev_tried_sha = str(prev.get("tried_sha") or prev.get("sha") or "")
                        prev_attempts = int(prev.get("attempts") or 0) if prev_tried_sha == c["sha"] else 0
                        next_state[c["rel"]] = {
                            "sha": c["sha"],
                            "tried_sha": c["sha"],
                            "last_refreshed_at": ts_done,
                            "last_tried_at": ts_done,
                            "attempts": prev_attempts + 1,
                        }
                        recent_entries.append(
                            {
                                "time": now_s,
                                "rel": c["rel"],
                                "emby_id": iid,
                                "reason": "内容覆盖" if c["reason"] == "content_changed" else "缓存过期",
                            }
                        )
                else:
                    failed_batches += 1
                    logger.error(f"[LibraryGuard] .strm 媒体信息刷新批次失败: {detail}")
                    for c, _cpath, _iid in chunk:
                        prev = state.get(c["rel"]) or {}
                        prev_tried_sha = str(prev.get("tried_sha") or prev.get("sha") or "")
                        prev_attempts = int(prev.get("attempts") or 0) if prev_tried_sha == c["sha"] else 0
                        next_state[c["rel"]] = {
                            "sha": prev.get("sha") or "",
                            "tried_sha": c["sha"],
                            "last_tried_at": ts_done,
                            "attempts": prev_attempts + 1,
                        }

            save_strm_state(state_file, next_state)
            unresolved_cnt = len(unresolved_list)
            with self._data_lock:
                prev_sum = self._load_dict_data("strm_summary")
                total_refreshed = int(prev_sum.get("total_refreshed") or 0) + submitted
                summary = {
                    "time": now_s,
                    "server": server_name,
                    "tracked_count": len(next_state),
                    "changed_count": len(candidates),
                    "refreshed_count": submitted,
                    "total_refreshed": total_refreshed,
                    "unresolved_count": unresolved_cnt,
                    "failed_batches": failed_batches,
                }
                self.save_data("strm_summary", summary)
                if recent_entries:
                    hist = self._load_list_data("recent_strm_refreshes")
                    self.save_data("recent_strm_refreshes", (recent_entries + hist)[:_MAX_RECENT_STRM])

            msg = (
                f".strm 刷新完成：检测到 {len(candidates)} 个变化，成功刷新 {submitted} 个"
                + (f"，未在 Emby 索引到 {unresolved_cnt} 个" if unresolved_cnt else "")
                + (f"，失败批次 {failed_batches}" if failed_batches else "")
            )
            if failed_batches:
                self._set_last_status("warning", msg)
            elif submitted > 0 and cfg.notify and trigger in ("schedule", "transfer"):
                self._send_notify("媒体库守护：.strm 媒体信息已刷新", msg)
            return {"success": failed_batches == 0, "message": msg, "summary": summary}
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc))
            logger.error(f"[LibraryGuard] .strm 刷新异常: {safe_err}")
            self._set_last_status("error", f".strm 刷新失败：{safe_err}")
            return {"success": False, "message": safe_err}
        finally:
            if client is not None:
                client.close()
            self._strm_lock.release()

    # ------------------------------------------------------------------
    # 模块 F：定时/手动健康巡检（跨季错归、订阅检查、卡种监控、Emby 杜比视界 P5）
    # ------------------------------------------------------------------

    @staticmethod
    def _load_active_downloading_torrents() -> Optional[List[Dict[str, Any]]]:
        """
        只读读取下载器中未完成的下载任务，用于卡死任务监测。
        注意：MoviePilot DownloaderTorrent.dlspeed 为格式化字符串（如 '15.0B'），统一转为字节/秒；
        查询异常时返回 None，避免清空已累计的卡种计时。
        """
        try:
            from app.chain.download import DownloadChain
            from app.schemas.types import TorrentStatus

            raw = DownloadChain().list_torrents(status=TorrentStatus.DOWNLOADING)
            if raw is None:
                return None
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 读取下载中任务列表失败: {exc}")
            return None

        skip_states = {"paused", "stopped", "pauseddl", "stoppeddl", "completed", "seeding", "uploading", "stalledup"}
        out: List[Dict[str, Any]] = []
        for t in raw:
            try:
                st = str(_field_of(t, "state") or "").strip().lower()
                if st in skip_states:
                    continue
                prog_raw = _field_of(t, "progress")
                prog = float(prog_raw) if prog_raw is not None else 0.0
                out.append(
                    {
                        "hash": str(_field_of(t, "hash") or "").strip(),
                        "downloader": str(_field_of(t, "downloader") or "").strip(),
                        "title": str(_field_of(t, "title") or _field_of(t, "name") or "").strip(),
                        "progress": prog,
                        "dlspeed": parse_speed_to_bps(_field_of(t, "dlspeed")),
                    }
                )
            except Exception:  # noqa: BLE001
                continue
        return out

    def run_health_audit(self, *, trigger: str = "manual") -> Dict[str, Any]:
        if not self._audit_lock.acquire(blocking=False):
            return {"success": False, "message": "已有巡检任务正在执行，请稍后再试"}

        cfg = self._snapshot_config()
        client: Optional[EmbyGuardClient] = None
        try:
            # 1) 整理历史跨季巡检
            transfer_rows = self._load_recent_transfer_rows(cfg.audit_lookback_days)
            tv_tids = {
                tid
                for r in transfer_rows
                if normalize_media_type(r.get("type")) == "tv"
                for tid in (extract_tmdb_id_from_record(r),)
                if tid is not None
            }
            tmdb_seasons_map: Dict[int, List[TmdbSeasonInfo]] = {}
            for tid in sorted(tv_tids)[:80]:
                if self._stop_event.is_set():
                    break
                seasons = self._get_tmdb_seasons_cached(tid)
                if seasons:
                    tmdb_seasons_map[tid] = seasons

            raw_cross_findings = audit_transfer_history_rows(transfer_rows, tmdb_seasons_by_id=tmdb_seasons_map)
            cross_records: List[Dict[str, Any]] = []
            for f in raw_cross_findings:
                if self._stop_event.is_set():
                    break
                ai_note = ""
                is_confirmed = True
                if cfg.enable_llm and f.kind == "multi_year_same_season" and f.tmdb_id in tmdb_seasons_map:
                    try:
                        sys_p, user_p = build_transfer_anomaly_prompt(
                            title=f.title,
                            tmdb_id=f.tmdb_id,
                            season=f.season,
                            years=f.years,
                            sample_paths=f.sample_paths,
                            tmdb_seasons=tmdb_seasons_map[f.tmdb_id],
                        )
                        v = parse_transfer_anomaly_response(
                            self._call_llm_sync(sys_p, user_p, cfg, tool_runtime=self._build_tool_runtime())
                        )
                        ai_note = v.reason
                        if not v.is_real_misroute and v.confidence == "high":
                            is_confirmed = False
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(f"[LibraryGuard] 跨季异常大模型复核失败 ({f.title}): {sanitize_secret_text(str(exc))}")
                if not is_confirmed:
                    continue
                cross_records.append(
                    {
                        "id": f.finding_id,
                        "kind": f.kind,
                        "tmdb_id": f.tmdb_id,
                        "title": f.title,
                        "season": f.season,
                        "summary": ai_note or f.summary,
                        "years": list(f.years),
                        "sample_paths": list(f.sample_paths),
                        "transfer_count": f.transfer_count,
                        "detected_at": _now_str(),
                    }
                )

            # 2) 活跃订阅检查
            sub_rows = self._load_active_subscriptions()
            sub_ep_map: Dict[int, List[TmdbEpisodeInfo]] = {}
            for s in sub_rows:
                if self._stop_event.is_set():
                    break
                tid = extract_tmdb_id_from_record(s)
                if (
                    tid is not None
                    and not s.get("best_version")
                    and str(s.get("state") or "").strip().upper() not in ("S", "STOPPED")
                    and parse_season_number(s.get("season")) == 1
                    and int(s.get("lack_episode") or 0) > 0
                    and int(s.get("total_episode") or 0) >= 20
                    and tid not in sub_ep_map
                ):
                    eps = self._fetch_tmdb_episodes(tid, 1)
                    if eps:
                        sub_ep_map[tid] = eps
            sub_findings = audit_subscriptions(
                sub_rows,
                season1_episodes_by_tmdb=sub_ep_map,
                current_year=datetime.now(_resolve_host_tz()).year,
            )
            sub_records = [
                {
                    "id": sf.finding_id,
                    "kind": sf.kind,
                    "sub_id": sf.sub_id,
                    "title": sf.title,
                    "season": sf.season,
                    "summary": sf.summary,
                    "suggested_offset": sf.suggested_offset,
                    "detected_at": _now_str(),
                }
                for sf in sub_findings
            ]

            # 3) 卡死下载任务巡检（绝不删种子；查询失败时保留既有进度计时不覆盖）
            active_dls = self._load_active_downloading_torrents()
            with self._data_lock:
                prev_tracker = self._load_dict_data("download_progress_tracker")
            if active_dls is not None:
                stalled_list, next_tracker = detect_stalled_torrents(
                    active_dls,
                    prev_tracker,
                    now_ts=_now_ts(),
                    stalled_hours=cfg.stalled_hours,
                )
            else:
                stalled_list, next_tracker = [], prev_tracker
            stalled_records = [
                {
                    "id": f"stalled:{st.download_hash}",
                    "hash": st.download_hash,
                    "downloader": st.downloader,
                    "title": st.title,
                    "progress_pct": st.progress_pct,
                    "dlspeed_bps": st.dlspeed_bps,
                    "stalled_hours": st.stalled_hours,
                }
                for st in stalled_list
            ]

            # 4) Emby 杜比视界 Profile 5 只读统计
            dv_stats: Dict[str, Any] = {"total_scanned": 0, "p5_count": 0, "samples": [], "error": ""}
            try:
                client, server_name = self._create_emby_client(cfg.media_server)
                dv_stats = client.audit_dv_profile5(stop_event=self._stop_event)
                dv_stats["server"] = server_name
                dv_stats["error"] = ""
            except Exception as exc:  # noqa: BLE001
                dv_stats["error"] = sanitize_secret_text(str(exc))

            with self._data_lock:
                self.save_data("download_progress_tracker", next_tracker)
                dismissed = set(str(x) for x in (self.get_data("dismissed_findings") or []))
                active_cross = [r for r in cross_records if r["id"] not in dismissed]
                active_sub = [r for r in sub_records if r["id"] not in dismissed]
                active_stalled = [r for r in stalled_records if r["id"] not in dismissed]
                audit_snapshot = {
                    "time": _now_str(),
                    "trigger": trigger,
                    "transfer_rows_scanned": len(transfer_rows),
                    "cross_season_findings": active_cross,
                    "subscription_findings": active_sub,
                    "stalled_torrents": active_stalled,
                    "dv_p5": dv_stats,
                }
                self.save_data("last_audit", audit_snapshot)

            msg = (
                f"巡检完成：扫描近期整理 {len(transfer_rows)} 条，"
                f"跨季异常 {len(active_cross)} 项，订阅提醒 {len(active_sub)} 项，"
                f"卡种 {len(active_stalled)} 个，Emby 杜比视界 P5 共 {dv_stats.get('p5_count', 0)} 项。"
            )
            if dv_stats.get("error"):
                self._set_last_status("warning", f"{msg}（Emby 连接异常：{dv_stats['error']}）")
            else:
                self._set_last_status("info", msg)

            if cfg.notify and trigger == "schedule" and (active_cross or active_sub or active_stalled):
                lines = [msg]
                for c in active_cross[:6]:
                    lines.append(f"- [跨季] {c['title']} S{int(c.get('season') or 0):02d}：{c['summary']}")
                for s in active_sub[:6]:
                    lines.append(f"- [订阅] {s['title']}：{s['summary']}")
                for st in active_stalled[:6]:
                    lines.append(f"- [卡种] {st['title']}（{st['progress_pct']}%，停滞 {st['stalled_hours']} 小时）")
                self._send_notify("媒体库守护：定时巡检提醒", "\n".join(lines))

            return {"success": True, "message": msg, "audit": audit_snapshot}
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc))
            logger.error(f"[LibraryGuard] 巡检失败: {safe_err}")
            self._set_last_status("error", f"巡检失败：{safe_err}")
            return {"success": False, "message": safe_err}
        finally:
            if client is not None:
                client.close()
            self._audit_lock.release()

    @staticmethod
    def _normalize_transfer_row(r: Any) -> Dict[str, Any]:
        return {
            "id": _field_of(r, "id"),
            "status": bool(_field_of(r, "status")),
            "type": _field_of(r, "type"),
            "title": _field_of(r, "title"),
            "year": _field_of(r, "year"),
            "media_source": _field_of(r, "media_source"),
            "media_id": _field_of(r, "media_id"),
            "tmdb_id": _field_of(r, "tmdbid"),
            "seasons": _field_of(r, "seasons"),
            "episodes": _field_of(r, "episodes"),
            "src": _field_of(r, "src"),
            "dest": _field_of(r, "dest"),
            "date": _field_of(r, "date"),
        }

    @classmethod
    def _load_recent_transfer_rows(cls, lookback_days: int, *, max_rows: int = 2000) -> List[Dict[str, Any]]:
        since_str = (datetime.now(_resolve_host_tz()) - timedelta(days=lookback_days)).strftime("%Y-%m-%d 00:00:00")
        try:
            from app.sdk.queries import (
                MAX_QUERY_PAGE_SIZE,
                QueryPageRequest,
                TransferHistoryFilter,
                list_transfer_history,
            )

            out: List[Dict[str, Any]] = []
            page_no = 1
            page_size = MAX_QUERY_PAGE_SIZE
            while len(out) < max_rows:
                page = list_transfer_history(
                    TransferHistoryFilter(status=True),
                    QueryPageRequest(page=page_no, count=page_size),
                )
                items = list(getattr(page, "items", None) or [])
                if not items:
                    break
                reached_older = False
                for r in items:
                    d_str = str(_field_of(r, "date") or "").strip()
                    if d_str and d_str < since_str:
                        reached_older = True
                        continue
                    out.append(cls._normalize_transfer_row(r))
                    if len(out) >= max_rows:
                        break
                has_next = getattr(page, "has_next", None)
                if reached_older or (has_next is False) or (has_next is None and len(items) < page_size):
                    break
                page_no += 1
            return out
        except ImportError:
            pass
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 通过 SDK queries 读取整理记录失败，尝试回退: {exc}")

        try:
            oper = _get_transfer_history_oper()
            rows = oper.list_by_date(since_str) or []
            return [cls._normalize_transfer_row(r) for r in reversed(rows)][:max_rows]
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 读取整理记录失败: {exc}")
            return []

    @staticmethod
    def _normalize_sub_row(s: Any) -> Dict[str, Any]:
        return {
            "id": _field_of(s, "id"),
            "name": _field_of(s, "name"),
            "type": _field_of(s, "type"),
            "season": _field_of(s, "season"),
            "effect": _field_of(s, "effect"),
            "state": _field_of(s, "state"),
            "best_version": bool(_field_of(s, "best_version")),
            "lack_episode": _field_of(s, "lack_episode"),
            "total_episode": _field_of(s, "total_episode"),
            "custom_words": _field_of(s, "custom_words"),
            "media_source": _field_of(s, "media_source"),
            "media_id": _field_of(s, "media_id"),
            "tmdb_id": _field_of(s, "tmdbid"),
        }

    @classmethod
    def _load_active_subscriptions(cls) -> List[Dict[str, Any]]:
        try:
            from app.sdk.queries import (
                MAX_QUERY_PAGE_SIZE,
                QueryPageRequest,
                SubscriptionFilter,
                list_subscriptions,
            )

            out: List[Dict[str, Any]] = []
            page_no = 1
            page_size = MAX_QUERY_PAGE_SIZE
            while page_no <= 20:
                page = list_subscriptions(
                    SubscriptionFilter(),
                    QueryPageRequest(page=page_no, count=page_size),
                )
                items = list(getattr(page, "items", None) or [])
                if not items:
                    break
                out.extend(cls._normalize_sub_row(s) for s in items)
                has_next = getattr(page, "has_next", None)
                if (has_next is False) or (has_next is None and len(items) < page_size):
                    break
                page_no += 1
            return out
        except ImportError:
            pass
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 通过 SDK queries 读取订阅列表失败，尝试回退: {exc}")

        try:
            oper = _get_subscribe_oper()
            rows = oper.list() or []
            return [cls._normalize_sub_row(s) for s in rows]
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 读取订阅列表失败: {exc}")
            return []

    def _send_notify(self, title: str, text: str) -> None:
        try:
            self.post_message(mtype=MessageType.Plugin, title=title, text=text)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 发送通知失败: {exc}")

    # ------------------------------------------------------------------
    # 定时任务注册
    # ------------------------------------------------------------------

    def get_service(self) -> List[Dict[str, Any]]:
        cfg = self._snapshot_config()
        if not cfg.enabled:
            return []
        services: List[Dict[str, Any]] = []
        if cfg.cron:
            try:
                trigger = CronTrigger.from_crontab(cfg.cron, timezone=settings.TZ)
                services.append(
                    {
                        "id": f"{self.__class__.__name__}_daily_audit",
                        "name": "媒体库守护定时巡检",
                        "trigger": trigger,
                        "func": self._scheduled_audit_job,
                        "kwargs": {},
                    }
                )
            except Exception as exc:  # noqa: BLE001
                logger.error(f"[LibraryGuard] 定时表达式无效 ({cfg.cron}): {exc}")

        if cfg.enable_strm_sync and cfg.strm_root:
            services.append(
                {
                    "id": f"{self.__class__.__name__}_strm_sync",
                    "name": "媒体库守护 .strm 刷新",
                    "trigger": IntervalTrigger(minutes=cfg.strm_sync_interval_minutes, timezone=settings.TZ),
                    "func": self._scheduled_strm_job,
                    "kwargs": {},
                }
            )
        return services

    def _scheduled_audit_job(self) -> Dict[str, Any]:
        if not self.get_state():
            return {"success": False, "message": "插件未启用"}
        if self._snapshot_config().enable_subscribe_prerule:
            self.preprovision_all_subscriptions(notify_summary=True)
        return self.run_health_audit(trigger="schedule")

    def _scheduled_strm_job(self) -> Dict[str, Any]:
        if not self.get_state():
            return {"success": False, "message": "插件未启用"}
        return self.run_strm_sync(dry_run=False, trigger="schedule")

    # ------------------------------------------------------------------
    # FastAPI 管理员接口（allow_anonymous=True + super_user 强校验 + 严格三键信封）
    # ------------------------------------------------------------------

    @staticmethod
    def _api_response(success: bool, message: str = "", data: Any = None) -> Dict[str, Any]:
        return {
            "success": bool(success),
            "message": str(message or ""),
            "data": data,
        }

    def get_api(self) -> List[Dict[str, Any]]:
        admin_dep = [Depends(_require_admin_api_access)]
        return [
            {
                "path": "/audit_now",
                "endpoint": self.api_audit_now,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "立即执行媒体库健康巡检（仅管理员）",
                "description": "检查跨季错归、订阅特效与集数偏移、卡死任务以及 Emby 杜比视界 P5",
            },
            {
                "path": "/sync_strm_now",
                "endpoint": self.api_sync_strm_now,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "立即检查并刷新已覆盖的 .strm 媒体信息（仅管理员）",
                "description": "检测内容变化的 .strm 文件并触发 MediaInfoKeeper 三步刷新",
            },
            {
                "path": "/precheck_subs_now",
                "endpoint": self.api_precheck_subs_now,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "立即为活跃订阅预配搜索识别词（仅管理员）",
                "description": "为多季剧与跨年合并季订阅自动补齐带年份锁定的全局自定义识别词",
            },
            {
                "path": "/rollback_sub_rule",
                "endpoint": self.api_rollback_sub_rule,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "撤回指定订阅的预配识别词（仅管理员）",
                "description": "清除指定订阅中由媒体库守护写入的识别词，保留用户手写行",
            },
            {
                "path": "/apply_rule",
                "endpoint": self.api_apply_rule,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "复核并写入待确认全局识别词（仅管理员）",
                "description": "再次运行四层实测校验后写入 MoviePilot 全局自定义识别词",
            },
            {
                "path": "/rollback_rule",
                "endpoint": self.api_rollback_rule,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "撤回插件写入的全局自定义识别词（仅管理员）",
                "description": "从 MoviePilot 全局自定义识别词中移除指定托管规则及其注释行",
            },
            {
                "path": "/dismiss_rule",
                "endpoint": self.api_dismiss_rule,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "忽略待确认识别词建议（仅管理员）",
                "description": "仅移出待确认列表，不删除历史已写入记录",
            },
            {
                "path": "/torrent_action",
                "endpoint": self.api_torrent_action,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "处理下载预检拦截的种子（仅管理员）",
                "description": "支持继续下载（resume）、删除种子及文件（delete）或忽略预警（ignore）",
            },
            {
                "path": "/dismiss_finding",
                "endpoint": self.api_dismiss_finding,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "忽略指定巡检异常或整理拦截记录（仅管理员）",
                "description": "将指定异常标记为已知悉，避免重复提醒",
            },
        ]

    def api_audit_now(self) -> Dict[str, Any]:
        res = self.run_health_audit(trigger="manual")
        return self._api_response(bool(res.get("success")), str(res.get("message") or ""), data=res.get("audit"))

    def api_sync_strm_now(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        dry_run = bool(body.get("dry_run", False))
        res = self.run_strm_sync(dry_run=dry_run, trigger="manual")
        return self._api_response(bool(res.get("success")), str(res.get("message") or ""), data=res)

    def api_precheck_subs_now(self) -> Dict[str, Any]:
        res = self.preprovision_all_subscriptions(notify_summary=False)
        return self._api_response(bool(res.get("success")), str(res.get("message") or ""), data=res)

    def api_rollback_sub_rule(
        self,
        payload: Optional[Dict[str, Any]] = Body(default=None),
        sub_id: int = 0,
    ) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        sid = _safe_int(body.get("sub_id") or body.get("id") or sub_id, 0, 0, 10**9)
        if sid <= 0:
            return self._api_response(False, "缺少有效的订阅编号")

        try:
            with self._rules_lock:
                with self._data_lock:
                    ledger = self._load_list_data("sub_rule_ledger")
                    target = next((r for r in ledger if int(r.get("sub_id") or 0) == sid), None)
                if target is None:
                    return self._api_response(False, f"未找到订阅 #{sid} 的预配识别词记录")

                recorded_rules = [str(x).strip() for x in (target.get("rules") or []) if str(x or "").strip()]
                existing, is_str_fmt = self._read_custom_identifiers()
                updated = list(existing)
                removed_cnt = 0
                for rule_text in recorded_rules:
                    updated, did_remove = remove_managed_rule_from_list(updated, rule_text)
                    if did_remove:
                        removed_cnt += 1
                if removed_cnt > 0:
                    self._write_custom_identifiers(updated, as_str=is_str_fmt)

                with self._data_lock:
                    cur_ledger = self._load_list_data("sub_rule_ledger")
                    for r in cur_ledger:
                        if int(r.get("sub_id") or 0) == sid:
                            r["status"] = "rolled_back"
                            r["rolled_back_at"] = _now_str()
                    self.save_data("sub_rule_ledger", cur_ledger)
        except Exception as exc:  # noqa: BLE001
            return self._api_response(False, f"撤回订阅 #{sid} 预配识别词失败：{sanitize_secret_text(str(exc))}")

        msg = f"已从自定义识别词中撤回订阅 #{sid} 的 {removed_cnt} 条预配规则" if removed_cnt else f"自定义识别词中已无订阅 #{sid} 的预配规则"
        return self._api_response(True, msg, data={"sub_id": sid, "removed": removed_cnt})

    def api_apply_rule(
        self,
        payload: Optional[Dict[str, Any]] = Body(default=None),
        rule_id: str = "",
    ) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        rid = str(body.get("id") or body.get("rule_id") or rule_id or "").strip()
        if not rid:
            return self._api_response(False, "缺少规则编号")
        with self._data_lock:
            pending = self._load_list_data("pending_rules")
            target = next((r for r in pending if str(r.get("id") or "") == rid), None)
        if target is None:
            return self._api_response(False, "未找到对应的待确认识别词建议")

        raw_samples = target.get("positive_samples") or []
        samples: List[Tuple[str, Optional[int], Optional[int]]] = []
        for s in raw_samples:
            if isinstance(s, (list, tuple)) and len(s) >= 3:
                samples.append((str(s[0]), s[1], s[2]))
        if not samples:
            for s in target.get("samples") or []:
                if isinstance(s, dict) and s.get("input"):
                    samples.append((str(s["input"]), s.get("expected_season"), s.get("expected_episode")))

        exp_off = target.get("expected_offset")
        if isinstance(exp_off, bool):
            exp_off = None

        try:
            sb, applied = self._validate_and_commit_rule(
                rule=str(target.get("rule") or ""),
                title=str(target.get("title") or ""),
                tmdb_id=parse_tmdb_id(target.get("tmdb_id")),
                positive_samples=samples,
                expected_offset=exp_off if isinstance(exp_off, int) else None,
                reason=str(target.get("reason") or ""),
                auto_apply=True,
                source="manual_confirm",
            )
        except Exception as exc:  # noqa: BLE001
            return self._api_response(False, f"写入识别词失败：{sanitize_secret_text(str(exc))}")

        if not sb.passed or not applied:
            return self._api_response(False, f"四层校验未通过：{sb.reason}", data={"stage": sb.stage_failed})
        return self._api_response(
            True,
            f"已通过校验并写入自定义识别词：{target.get('title') or rid}",
            data={"id": rid, "rule": sb.normalized_rule},
        )

    def api_rollback_rule(
        self,
        payload: Optional[Dict[str, Any]] = Body(default=None),
        rule_id: str = "",
    ) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        rid = str(body.get("id") or body.get("rule_id") or rule_id or "").strip()
        if not rid:
            return self._api_response(False, "缺少规则编号")

        try:
            with self._rules_lock:
                with self._data_lock:
                    ledger = self._load_list_data("rule_ledger")
                    target = next((r for r in ledger if str(r.get("id") or "") == rid), None)
                if target is None:
                    return self._api_response(False, "未找到对应的已写入规则记录")

                rule_text = str(target.get("rule") or "").strip()
                existing, is_str_fmt = self._read_custom_identifiers()
                updated, removed = remove_managed_rule_from_list(existing, rule_text)
                if removed:
                    self._write_custom_identifiers(updated, as_str=is_str_fmt)

                with self._data_lock:
                    cur_ledger = self._load_list_data("rule_ledger")
                    for r in cur_ledger:
                        if str(r.get("id") or "") == rid:
                            r["status"] = "rolled_back"
                            r["rolled_back_at"] = _now_str()
                    self.save_data("rule_ledger", cur_ledger)
        except Exception as exc:  # noqa: BLE001
            return self._api_response(False, f"撤回识别词失败：{sanitize_secret_text(str(exc))}")

        msg = "已从自定义识别词中撤回该规则" if removed else "自定义识别词中已不存在该规则，已同步更新记录状态"
        return self._api_response(True, msg, data={"id": rid, "removed": removed})

    def api_dismiss_rule(
        self,
        payload: Optional[Dict[str, Any]] = Body(default=None),
        rule_id: str = "",
    ) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        rid = str(body.get("id") or body.get("rule_id") or rule_id or "").strip()
        if not rid:
            return self._api_response(False, "缺少规则编号")
        with self._data_lock:
            pending = self._load_list_data("pending_rules")
            next_pending = [r for r in pending if str(r.get("id") or "") != rid]
            self.save_data("pending_rules", next_pending)
        return self._api_response(True, "已忽略该条识别词建议", data={"id": rid})

    def api_torrent_action(
        self,
        payload: Optional[Dict[str, Any]] = Body(default=None),
        record_id: str = "",
        action: str = "",
    ) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        rid = str(body.get("id") or body.get("record_id") or record_id or "").strip()
        act = str(body.get("action") or action or "").strip().lower()
        if not rid or act not in ("resume", "delete", "ignore"):
            return self._api_response(False, "参数无效（action 仅支持 resume / delete / ignore）")

        with self._data_lock:
            items = self._load_list_data("intercepted_downloads")
            target = next((x for x in items if str(x.get("id") or "") == rid), None)
        if target is None:
            return self._api_response(False, "未找到对应的下载预检记录")

        dl_hash = str(target.get("download_hash") or "").strip()
        downloader = str(target.get("downloader") or "").strip()

        if act == "resume":
            if not dl_hash:
                return self._api_response(False, "该记录缺少种子哈希，无法恢复下载")
            if not self._resume_torrent(dl_hash, downloader):
                return self._api_response(False, "通知下载器恢复种子失败，请检查下载器连接")
            new_status = "resumed"
            msg = f"已恢复下载：{target.get('title') or rid}"
        elif act == "delete":
            if not dl_hash:
                return self._api_response(False, "该记录缺少种子哈希，无法删除种子")
            if not self._remove_torrent(dl_hash, downloader, delete_file=True):
                return self._api_response(False, "通知下载器删除种子失败，请检查下载器连接")
            new_status = "deleted"
            msg = f"已删除种子及本地文件：{target.get('title') or rid}"
        else:
            new_status = "ignored"
            msg = f"已忽略该条预警：{target.get('title') or rid}"

        with self._data_lock:
            cur_items = self._load_list_data("intercepted_downloads")
            for x in cur_items:
                if str(x.get("id") or "") == rid:
                    x["status"] = new_status
                    x["paused"] = False
                    x["handled_at"] = _now_str()
            self.save_data("intercepted_downloads", cur_items)
        return self._api_response(True, msg, data={"id": rid, "action": act, "status": new_status})

    def api_dismiss_finding(
        self,
        payload: Optional[Dict[str, Any]] = Body(default=None),
        finding_id: str = "",
    ) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        fid = str(body.get("id") or body.get("finding_id") or finding_id or "").strip()
        if not fid:
            return self._api_response(False, "缺少异常编号")
        with self._data_lock:
            dismissed = [str(x) for x in (self.get_data("dismissed_findings") or []) if str(x or "").strip()]
            if fid not in dismissed:
                dismissed.append(fid)
            self.save_data("dismissed_findings", dismissed[-500:])
            audit = self._load_dict_data("last_audit")
            if audit:
                audit["cross_season_findings"] = [
                    r for r in (audit.get("cross_season_findings") or []) if str(r.get("id") or "") != fid
                ]
                audit["subscription_findings"] = [
                    r for r in (audit.get("subscription_findings") or []) if str(r.get("id") or "") != fid
                ]
                audit["stalled_torrents"] = [
                    r for r in (audit.get("stalled_torrents") or []) if str(r.get("id") or "") != fid
                ]
                self.save_data("last_audit", audit)
            transfers = self._load_list_data("intercepted_transfers")
            if any(str(t.get("id") or "") == fid for t in transfers):
                for t in transfers:
                    if str(t.get("id") or "") == fid:
                        t["status"] = "dismissed"
                self.save_data("intercepted_transfers", transfers)
        return self._api_response(True, "已标记为已知悉", data={"id": fid})

    # ------------------------------------------------------------------
    # Vuetify 配置表单与详情页（maoyanrank 扁平风格 + 仅原生语义色 + 平实中文）
    # ------------------------------------------------------------------

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        server_items: List[Dict[str, str]] = [{"title": "自动选择（第一个 Emby 服务器）", "value": ""}]
        try:
            services = MediaServerHelper().get_services() or {}
            for name, svc in services.items():
                if str(getattr(svc, "type", "") or "").lower() == "emby" and name:
                    server_items.append({"title": str(name), "value": str(name)})
        except Exception:  # noqa: BLE001
            pass

        with self._config_lock:
            cur_llm_model = self._llm_model
        model_items, host_default_model = _discover_host_llm_models(extra_model=cur_llm_model)
        model_placeholder = (
            f"留空使用主程序默认（当前：{host_default_model}）"
            if host_default_model
            else "留空跟随主程序模型，可下拉选择或手动输入"
        )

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
                                "content": [{"component": "VSwitch", "props": {"model": "enabled", "label": "启用媒体库守护"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "enable_subscribe_prerule", "label": "订阅自动预配识别词"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "enable_transfer_guard", "label": "整理前同步拦截错季"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "enable_overwrite_guard", "label": "拒绝画质降级与跨年覆写"}}],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "enable_download_guard", "label": "启用下载前预检"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "auto_apply_rules", "label": "校验通过自动写识别词"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "auto_retransfer_healed", "label": "修正后自动重整入库"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "auto_pause_mismatch", "label": "错配自动暂停种子"}}],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [{"component": "VSwitch", "props": {"model": "enable_strm_sync", "label": "启用 .strm 覆盖自动刷新"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [{"component": "VSwitch", "props": {"model": "enable_llm", "label": "启用大模型工具辅助决策"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [{"component": "VSwitch", "props": {"model": "notify", "label": "异常或自动处理后发通知"}}],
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
                                    {
                                        "component": "VSelect",
                                        "props": {"model": "media_server", "label": "目标 Emby 服务器", "items": server_items},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "cron", "label": "每日巡检时间（Cron）", "placeholder": "0 5 * * *"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "audit_lookback_days", "label": "整理记录回溯天数", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "stalled_hours", "label": "卡种提醒时长（小时）", "type": "number"},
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
                                        "props": {"model": "strm_root", "label": ".strm 监控目录（留空关闭）", "placeholder": "如：/media/strm"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "emby_strm_prefix", "label": "Emby 内 .strm 路径前缀（留空同左）", "placeholder": "留空则与监控目录路径一致"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "mediainfo_json_dir", "label": "MediaInfoKeeper 缓存目录（选填）", "placeholder": "留空仅按 .strm 内容指纹检测"},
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
                                        "props": {"model": "strm_sync_interval_minutes", "label": ".strm 检查间隔（分钟）", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "strm_max_per_run", "label": "单次最多刷新 .strm 数", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {"model": "llm_thinking_level", "label": "大模型思考档位", "items": _LLM_THINKING_ITEMS},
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
                            }
                        ],
                    },
                ],
            }
        ]
        defaults = {
            "enabled": False,
            "enable_download_guard": True,
            "enable_transfer_guard": True,
            "enable_overwrite_guard": True,
            "enable_subscribe_prerule": True,
            "auto_pause_mismatch": True,
            "auto_apply_rules": True,
            "auto_retransfer_healed": True,
            "enable_strm_sync": False,
            "enable_llm": True,
            "notify": True,
            "media_server": "",
            "cron": "0 5 * * *",
            "strm_sync_interval_minutes": 30,
            "strm_root": "",
            "emby_strm_prefix": "",
            "mediainfo_json_dir": "",
            "audit_lookback_days": 30,
            "strm_max_per_run": 40,
            "stalled_hours": 72,
            "llm_model": "",
            "llm_thinking_level": "auto",
        }
        return form, defaults

    @staticmethod
    def _build_stat_card(title: str, value: str, color: str) -> dict:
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
                            ],
                        }
                    ],
                }
            ],
        }

    def get_page(self) -> List[dict]:
        plugin_id = self.__class__.__name__
        with self._data_lock:
            intercepted_dl = self._load_list_data("intercepted_downloads")
            intercepted_tr = self._load_list_data("intercepted_transfers")
            pending_rules = self._load_list_data("pending_rules")
            rule_ledger = self._load_list_data("rule_ledger")
            sub_rule_ledger = self._load_list_data("sub_rule_ledger")
            last_audit = self._load_dict_data("last_audit")
            strm_summary = self._load_dict_data("strm_summary")
            recent_strm = self._load_list_data("recent_strm_refreshes")
            last_status = self._load_dict_data("last_status")

        open_downloads = [x for x in intercepted_dl if x.get("status") in ("paused", "open")]
        open_transfers = [x for x in intercepted_tr if x.get("status") == "blocked"]
        cross_findings = list(last_audit.get("cross_season_findings") or [])
        sub_findings = list(last_audit.get("subscription_findings") or [])
        stalled_torrents = list(last_audit.get("stalled_torrents") or [])
        active_global_rules = [r for r in rule_ledger if r.get("status") == "applied"]
        active_sub_rules = [r for r in sub_rule_ledger if r.get("status") == "applied"]
        alert_total = len(open_downloads) + len(open_transfers) + len(cross_findings) + len(sub_findings) + len(stalled_torrents)
        dv_p5 = last_audit.get("dv_p5") or {}
        p5_count = int(dv_p5.get("p5_count") or 0)
        p5_samples = list(dv_p5.get("samples") or [])
        strm_tracked = int(strm_summary.get("tracked_count") or 0)
        strm_total_ref = int(strm_summary.get("total_refreshed") or strm_summary.get("refreshed_count") or 0)

        pages: List[dict] = [
            {
                "component": "VRow",
                "props": {"class": "mb-3"},
                "content": [
                    self._build_stat_card("待处理异常", f"{alert_total} 项", "warning" if alert_total > 0 else "success"),
                    self._build_stat_card(
                        "托管识别词",
                        f"全局 {len(active_global_rules)} / 订阅 {len(active_sub_rules)}",
                        "primary",
                    ),
                    self._build_stat_card(
                        ".strm 刷新累计",
                        f"{strm_total_ref} 次" + (f"（跟踪 {strm_tracked}）" if strm_tracked else ""),
                        "info",
                    ),
                    self._build_stat_card(
                        "杜比视界 P5",
                        f"{p5_count} 项" + (f" / 卡种 {len(stalled_torrents)}" if stalled_torrents else ""),
                        "warning" if (p5_count > 0 or stalled_torrents) else "secondary",
                    ),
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

        action_btns = [
            {
                "component": "VBtn",
                "props": {"variant": "outlined", "size": "small", "rounded": "lg"},
                "text": "预配订阅词",
                "events": {"click": {"api": f"plugin/{plugin_id}/precheck_subs_now", "method": "post"}},
            },
            {
                "component": "VBtn",
                "props": {"variant": "outlined", "size": "small", "rounded": "lg"},
                "text": "刷新 .strm",
                "events": {"click": {"api": f"plugin/{plugin_id}/sync_strm_now", "method": "post"}},
            },
            {
                "component": "VBtn",
                "props": {"variant": "flat", "color": "primary", "size": "small", "rounded": "lg"},
                "text": "立即巡检",
                "events": {"click": {"api": f"plugin/{plugin_id}/audit_now", "method": "post"}},
            },
        ]

        # 区块 1：入库/覆写拦截与下载预检
        pages.append(
            {
                "component": "div",
                "props": {"class": "d-flex align-center justify-space-between mb-2"},
                "content": [
                    {
                        "component": "div",
                        "props": {"class": "text-subtitle-1 font-weight-bold"},
                        "text": f"实时拦截与自愈记录（整理/覆写 {len(intercepted_tr)} 条 · 下载预检 {len(intercepted_dl)} 条）",
                    },
                    {"component": "div", "props": {"class": "d-flex ga-2"}, "content": action_btns},
                ],
            }
        )

        if intercepted_tr:
            tr_rows = []
            for t in intercepted_tr[:15]:
                tid_str = str(t.get("id") or "")
                kind_lbl = "覆写保护" if t.get("kind") == "overwrite_guard" else "入库拦截"
                st_lbl = {
                    "healed": "已自愈重整",
                    "protected": "已拒绝覆写",
                    "blocked": "已拦截待核",
                    "dismissed": "已知悉",
                }.get(str(t.get("status") or ""), str(t.get("status") or "-"))
                note = str(t.get("heal_note") or t.get("reason") or "-")
                tr_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": str(t.get("time") or "")[5:16]},
                            {"component": "td", "text": kind_lbl},
                            {"component": "td", "text": str(t.get("title") or "-")},
                            {"component": "td", "text": st_lbl},
                            {"component": "td", "text": note},
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "secondary"},
                                        "text": "已知悉",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/dismiss_finding",
                                                "method": "post",
                                                "params": {"id": tid_str},
                                            }
                                        },
                                    }
                                ]
                                if t.get("status") == "blocked"
                                else [{"component": "span", "text": "-"}],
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
                                        {"component": "th", "text": "时间"},
                                        {"component": "th", "text": "关卡"},
                                        {"component": "th", "text": "剧集"},
                                        {"component": "th", "text": "状态"},
                                        {"component": "th", "text": "说明"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": tr_rows},
                    ],
                }
            )

        if intercepted_dl:
            dl_rows = []
            for item in intercepted_dl[:15]:
                rid = str(item.get("id") or "")
                st = str(item.get("status") or "open")
                st_label = {
                    "paused": "已暂停",
                    "open": "待核查",
                    "resumed": "已恢复",
                    "deleted": "已删除",
                    "ignored": "已忽略",
                }.get(st, st)
                btns = []
                if st in ("paused", "open"):
                    if st == "paused" and item.get("download_hash"):
                        btns.append(
                            {
                                "component": "VBtn",
                                "props": {"variant": "text", "size": "x-small", "color": "primary"},
                                "text": "继续下载",
                                "events": {
                                    "click": {
                                        "api": f"plugin/{plugin_id}/torrent_action",
                                        "method": "post",
                                        "params": {"id": rid, "action": "resume"},
                                    }
                                },
                            }
                        )
                    if item.get("download_hash"):
                        btns.append(
                            {
                                "component": "VBtn",
                                "props": {"variant": "text", "size": "x-small", "color": "error"},
                                "text": "删除种子和文件",
                                "events": {
                                    "click": {
                                        "api": f"plugin/{plugin_id}/torrent_action",
                                        "method": "post",
                                        "params": {"id": rid, "action": "delete"},
                                    }
                                },
                            }
                        )
                    btns.append(
                        {
                            "component": "VBtn",
                            "props": {"variant": "text", "size": "x-small", "color": "secondary"},
                            "text": "忽略",
                            "events": {
                                "click": {
                                    "api": f"plugin/{plugin_id}/torrent_action",
                                    "method": "post",
                                    "params": {"id": rid, "action": "ignore"},
                                }
                            },
                        }
                    )
                dl_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": str(item.get("time") or "")[5:16]},
                            {"component": "td", "text": str(item.get("title") or "-")},
                            {"component": "td", "text": st_label},
                            {"component": "td", "text": str(item.get("reason") or "-")},
                            {"component": "td", "content": btns if btns else [{"component": "span", "text": "-"}]},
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
                                        {"component": "th", "text": "时间"},
                                        {"component": "th", "text": "剧集"},
                                        {"component": "th", "text": "状态"},
                                        {"component": "th", "text": "预检说明"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": dl_rows},
                    ],
                }
            )
        elif not intercepted_tr:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-body-2 text-medium-emphasis mb-4"},
                    "text": "暂无实时拦截或下载预检异常记录。",
                }
            )

        # 区块 2：订阅预配识别词 & 全局识别词
        if sub_rule_ledger:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": f"订阅预配识别词（生效 {len(active_sub_rules)} 条订阅）",
                }
            )
            sr_rows = []
            for r in sub_rule_ledger[:15]:
                sid = int(r.get("sub_id") or 0)
                is_active = r.get("status") == "applied"
                rules_txt = " ; ".join(r.get("rules") or [])
                sr_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": f"{r.get('title') or '-'} S{int(r.get('season') or 0):02d} (#{sid})"},
                            {"component": "td", "text": rules_txt[:140]},
                            {"component": "td", "text": "生效中" if is_active else "已撤回"},
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "warning"},
                                        "text": "撤回订阅词",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/rollback_sub_rule",
                                                "method": "post",
                                                "params": {"sub_id": sid},
                                            }
                                        },
                                    }
                                ]
                                if is_active
                                else [{"component": "span", "text": "-"}],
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
                                        {"component": "th", "text": "订阅"},
                                        {"component": "th", "text": "预配规则"},
                                        {"component": "th", "text": "状态"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": sr_rows},
                    ],
                }
            )

        if pending_rules:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": f"待确认全局识别词建议（{len(pending_rules)} 条）",
                }
            )
            pr_rows = []
            for r in pending_rules[:15]:
                rid = str(r.get("id") or "")
                pr_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": str(r.get("title") or "-")},
                            {"component": "td", "text": str(r.get("rule") or "")},
                            {"component": "td", "text": str(r.get("reason") or "-")},
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "primary"},
                                        "text": "写入识别词",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/apply_rule",
                                                "method": "post",
                                                "params": {"id": rid},
                                            }
                                        },
                                    },
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "secondary"},
                                        "text": "忽略",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/dismiss_rule",
                                                "method": "post",
                                                "params": {"id": rid},
                                            }
                                        },
                                    },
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
                                        {"component": "th", "text": "剧集"},
                                        {"component": "th", "text": "建议规则"},
                                        {"component": "th", "text": "说明"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": pr_rows},
                    ],
                }
            )

        if rule_ledger:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": f"已写入全局识别词（生效 {len(active_global_rules)} 条）",
                }
            )
            rl_rows = []
            for r in rule_ledger[:15]:
                rid = str(r.get("id") or "")
                is_active = r.get("status") == "applied"
                rl_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": str(r.get("title") or "-")},
                            {"component": "td", "text": str(r.get("rule") or "")},
                            {"component": "td", "text": "生效中" if is_active else "已撤回"},
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "warning"},
                                        "text": "撤回规则",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/rollback_rule",
                                                "method": "post",
                                                "params": {"id": rid},
                                            }
                                        },
                                    }
                                ]
                                if is_active
                                else [{"component": "span", "text": "-"}],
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
                                        {"component": "th", "text": "剧集"},
                                        {"component": "th", "text": "规则内容"},
                                        {"component": "th", "text": "状态"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": rl_rows},
                    ],
                }
            )

        # 区块 3：健康巡检发现（跨季 + 订阅 + 卡种）
        combined_findings = (
            [("跨季", f.get("id"), f"{f.get('title')} S{int(f.get('season') or 0):02d}", f.get("summary")) for f in cross_findings[:15]]
            + [("订阅", f.get("id"), str(f.get("title") or "-"), f.get("summary")) for f in sub_findings[:15]]
            + [
                (
                    "卡种",
                    st.get("id"),
                    str(st.get("title") or "-"),
                    f"进度 {st.get('progress_pct', 0)}%，已停滞 {st.get('stalled_hours', 0)} 小时（速度 {int(st.get('dlspeed_bps') or 0)} B/s）",
                )
                for st in stalled_torrents[:15]
            ]
        )
        audit_time = str(last_audit.get("time") or "")
        pages.append(
            {
                "component": "div",
                "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                "text": f"健康巡检发现（{len(combined_findings)} 项）" + (f" · 最近巡检 {audit_time}" if audit_time else ""),
            }
        )
        if combined_findings:
            f_rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "text": cat},
                        {"component": "td", "text": str(label)},
                        {"component": "td", "text": str(desc or "-")},
                        {
                            "component": "td",
                            "content": [
                                {
                                    "component": "VBtn",
                                    "props": {"variant": "text", "size": "x-small", "color": "secondary"},
                                    "text": "已知悉",
                                    "events": {
                                        "click": {
                                            "api": f"plugin/{plugin_id}/dismiss_finding",
                                            "method": "post",
                                            "params": {"id": str(fid or "")},
                                        }
                                    },
                                }
                            ],
                        },
                    ],
                }
                for cat, fid, label, desc in combined_findings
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
                                        {"component": "th", "text": "类型"},
                                        {"component": "th", "text": "对象"},
                                        {"component": "th", "text": "说明"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": f_rows},
                    ],
                }
            )
        else:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-body-2 text-medium-emphasis mb-4"},
                    "text": "近期未发现跨季覆盖、订阅异常或卡死下载任务。" if audit_time else "尚未执行过巡检，可点击右上角「立即巡检」。",
                }
            )

        # 区块 4：杜比视界 Profile 5 抽样
        if p5_samples:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": f"杜比视界 Profile 5 资源（共 {p5_count} 项，展示前 {min(12, len(p5_samples))} 项）",
                }
            )
            p5_rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "text": "电影" if x.get("type") == "Movie" else "剧集"},
                        {"component": "td", "text": str(x.get("title") or "-")},
                        {"component": "td", "text": str(x.get("year") or "-")},
                    ],
                }
                for x in p5_samples[:12]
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
                                        {"component": "th", "text": "类型"},
                                        {"component": "th", "text": "名称"},
                                        {"component": "th", "text": "年份"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": p5_rows},
                    ],
                }
            )

        # 区块 5：最近 .strm 媒体信息刷新
        if recent_strm:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": f"最近 .strm 媒体信息刷新（展示最近 {min(12, len(recent_strm))} 条）",
                }
            )
            s_rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "text": str(x.get("time") or "")[5:16]},
                        {"component": "td", "text": str(x.get("reason") or "-")},
                        {"component": "td", "text": str(x.get("rel") or "-")},
                    ],
                }
                for x in recent_strm[:12]
            ]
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
                                        {"component": "th", "text": "触发原因"},
                                        {"component": "th", "text": "文件相对路径"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": s_rows},
                    ],
                }
            )

        return pages
