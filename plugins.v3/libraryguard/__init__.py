"""MoviePilot v3 插件：媒体库守护（搜索订阅预配识别词 + 综艺闭环自强化与护栏 + 同步整理/覆写拦截自愈 + 下载前预检 + .strm 刷新 + 健康巡检）。"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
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
    _RE_RECUT_MULTI_SEASON,
    _extract_season_counts_from_mediainfo,
    _infer_single_season_from_text,
    _is_ongoing_latest_season,
    _parse_sub_timestamp,
    _wrap_regex_branch,
    align_rendered_transfer_path,
    append_managed_rule_to_list,
    audit_duplicate_tmdb_folders_in_history,
    audit_subscriptions,
    audit_transfer_history_rows,
    build_positive_samples_for_torrent,
    build_subscription_pre_rules,
    build_variety_exclude_for_show,
    choose_canonical_folder_from_history,
    classify_variety_extra_tag,
    compute_effective_missing_episodes,
    compute_episode_priority_floor,
    detect_variety_pilot_offset,
    estimate_cour_episode_offset,
    evaluate_full_pack_downgrade,
    evaluate_overwrite_check,
    evaluate_recut_pack_selection,
    evaluate_recut_pack_submit,
    evaluate_remake_year_mismatch,
    evaluate_sp_as_main_selection,
    evaluate_sp_as_main_submit,
    evaluate_sub_filter_blocks,
    evaluate_transfer_intercept,
    extract_air_date_from_filename,
    extract_media_root_folder,
    extract_release_group,
    extract_render_target_folder_context,
    extract_season_episode_count_from_mediainfo,
    extract_season_years_from_mediainfo,
    extract_sequel_hint_from_text,
    extract_tmdb_id_from_record,
    extract_variety_part_from_filename,
    fallback_simulate_mp_rule,
    has_scrapable_variety_plus_specials,
    is_full_or_non_tv_wash_subscription,
    is_tmdb_episode_pilot,
    is_tv_or_unspecified_media_type,
    is_variety_media,
    match_variety_episode_by_date,
    match_variety_plus_special_episode,
    normalize_media_type,
    parse_season_number,
    parse_tmdb_id,
    parse_year,
    parse_year_from_media_path,
    precheck_torrent_candidate,
    remove_managed_rule_from_list,
    resolve_equivalent_storage_keys,
    resolve_variety_split_target,
    sanitize_pt_text,
    sanitize_secret_text,
    select_blocked_subscription_candidates,
    summarize_pt_torrents,
    synthesize_candidate_rule,
    validate_safe_exclude_regex,
    validate_sub_field_updates,
    verify_custom_identifier_rule,
)
from .guard_tools import GuardToolRuntime, run_tool_assisted_review
from .variety_learning import (
    build_variety_learning_prompt,
    build_variety_missing_diag_prompt,
    build_variety_token_review_prompt,
    diagnose_overdue_variety_deterministic,
    extract_candidate_extra_tokens_from_observations,
    extract_relevant_log_lines,
    find_overdue_variety_subscriptions,
    is_video_filename,
    parse_variety_learning_response,
    parse_variety_missing_diag_response,
    parse_variety_missing_diag_response_ex,
    parse_variety_token_review_response,
    update_variety_show_profile,
    validate_learned_extra_token,
    verify_token_grounded_in_observations,
)

# 动态兼容不同 MoviePilot v3 小版本（如 v3.1.7–v3.2.x 尚无 ResourceSubmit 事件）
_EVENT_RESOURCE_SELECTION = getattr(ChainEventType, "ResourceSelection", None)
_EVENT_RESOURCE_SUBMIT = getattr(ChainEventType, "ResourceSubmit", None)
_EVENT_TRANSFER_RENAME = getattr(ChainEventType, "TransferRename", None)
_EVENT_TRANSFER_FAILED = getattr(EventType, "TransferFailed", None)
_EVENT_SUBSCRIBE_MODIFIED = getattr(EventType, "SubscribeModified", None)
_EVENT_SUBSCRIBE_DELETED = getattr(EventType, "SubscribeDeleted", None)
_EVENT_SUBSCRIBE_COMPLETE = getattr(EventType, "SubscribeComplete", None)


def _register_optional_event(event_type: Any) -> Callable[[Any], Any]:
    if event_type is None:
        return lambda fn: fn
    return eventmanager.register(event_type)
from .llm_reviewer import (
    AuditFindingVerdict,
    DownloadVerdict,
    RuleRollbackVerdict,
    SubPreRulePlan,
    SubUnblockVerdict,
    VarietyInterceptVerdict,
    build_audit_finding_verify_prompt,
    build_download_verdict_prompt,
    build_rule_rollback_review_prompt,
    build_subscription_prerule_prompt,
    build_subscription_unblock_prompt,
    build_transfer_anomaly_prompt,
    build_transfer_intercept_prompt,
    build_variety_intercept_prompt,
    parse_audit_finding_verify_response,
    parse_download_verdict_response,
    parse_rule_rollback_response,
    parse_subscription_prerule_response,
    parse_subscription_unblock_response,
    parse_transfer_anomaly_response,
    parse_variety_intercept_response,
)
from .strm_sync import (
    EmbyGuardClient,
    EmbyGuardError,
    load_strm_state,
    save_strm_state,
    scan_strm_candidates,
)
from .transfer_retry import (
    ACTIVE_PENDING_STATES,
    DEFAULT_MAX_CONSECUTIVE_SUBMIT_FAILURES,
    DEFAULT_RETRY_COOLDOWN_MINUTES,
    DEFAULT_RETRY_LOOKBACK_HOURS,
    DEFAULT_RETRY_MAX_ATTEMPTS,
    DEFAULT_RETRY_MAX_PER_RUN,
    DEFAULT_RETRY_SETTLE_SECONDS,
    DEFAULT_STORAGE_BACKOFF_TTL_HOURS,
    LEGACY_ACTIVE_PENDING_STATES,
    active_backoff_summary,
    canonicalize_storage_backoff,
    clear_storage_rate_limit,
    extract_row_rate_limit_signal,
    is_rate_limit_error,
    make_src_fingerprint,
    normalize_storage_name,
    parse_history_episode_detail,
    parse_history_season_number,
    parse_history_timestamp,
    prune_retry_ledger,
    prune_storage_backoff,
    reconcile_host_cooldowns,
    record_storage_rate_limit,
    resolve_storage_backoff_key,
    select_retry_candidates,
    storage_backoff_key,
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
_MAX_REJECTED_MANAGED_RULES = 300
_MAX_RECENT_STRM = 60
_MAX_RECENT_RETRIES = 60
_TRANSFER_STRM_DEBOUNCE_SEC = 90.0
_TMDB_SEASONS_CACHE_TTL = 21600.0
_TMDB_SEASON0_CACHE_TTL = 1800.0
_TMDB_SEASONS_NEG_TTL = 300.0
_TMDB_SEASONS_CACHE_MAX = 500
_PT_PROBE_CACHE_TTL = 1800.0
_PT_PROBE_NEG_TTL = 300.0
_PT_PROBE_CACHE_MAX = 120
_CANONICAL_FOLDER_CACHE_TTL = 300.0
_CANONICAL_FOLDER_CACHE_MAX = 500
_EMBY_FOLDER_INDEX_TTL = 21600.0
_EMBY_FOLDER_INDEX_RETRY_COOLDOWN = 1200.0
_EMBY_FOLDER_ABSENT_MARGIN_SEC = 600.0
_DEDUP_CACHE_MAX = 500
_MAX_RECENT_RENAME_ALIGNS = 40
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
        "结合站内真实资源由大模型智能预配识别词、清晰度与综艺过滤，自动排查并松绑受阻订阅；"
        "整理重命名时自动对齐已有目录防止译名变动造成重复目录，实时监控并定时巡检同 ID 重复目录，"
        "整理与覆写前同步拦截错季、超集、综艺非正片混入及画质降级并自动修复重整，"
        "自动重试文件转移临时失败、刷新已覆盖的 .strm 媒体信息。"
    )
    plugin_icon = "Emby_A.png"
    plugin_version = "2.6.7"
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
        self._learn_lock = threading.Lock()
        self._strm_lock = threading.Lock()
        self._retry_lock = threading.Lock()
        self._unblock_lock = threading.Lock()
        self._pt_probe_lock = threading.Lock()
        self._pt_search_io_lock = threading.Lock()
        self._pt_probe_cache: Dict[Tuple[int, str, Optional[int], Tuple[int, ...]], Tuple[float, List[Dict[str, Any]]]] = {}
        self._rename_cache_lock = threading.Lock()
        self._canonical_folder_cache: Dict[Tuple[str, int, str], Tuple[float, Optional[str]]] = {}
        self._emby_folder_index: Dict[Tuple[str, int], List[str]] = {}
        self._emby_folder_index_ts: float = 0.0
        self._emby_folder_index_wall_ts: float = 0.0
        self._emby_folder_index_next_retry_ts: float = 0.0
        self._rename_align_dedup: Dict[Tuple[int, str, str], float] = {}
        self._split_notify_dedup: Dict[str, float] = {}
        self._dl_pool_lock = threading.Lock()
        self._dl_pool: Optional[ThreadPoolExecutor] = None
        self._in_flight_keys: Set[str] = set()
        self._research_pool_lock = threading.Lock()
        self._research_pool: Optional[ThreadPoolExecutor] = None
        self._research_in_flight: Set[str] = set()
        self._strm_timer_lock = threading.Lock()
        self._strm_debounce_timer: Optional[threading.Timer] = None
        self._tmdb_cache_lock = threading.Lock()
        self._tmdb_seasons_cache: Dict[int, Tuple[float, List[TmdbSeasonInfo]]] = {}
        self._tmdb_episodes_cache: Dict[Tuple[int, int], Tuple[float, List[TmdbEpisodeInfo]]] = {}
        self._tmdb_variety_cache: Dict[int, Tuple[float, bool]] = {}
        self._tmdb_variety_confirmed: Set[int] = set()
        self._tmdb_en_title_cache: Dict[int, Tuple[float, str]] = {}
        self._guard_cache_lock = threading.Lock()
        self._storage_alias_cache: Optional[Tuple[float, List[Any], Dict[str, str]]] = None
        self._full_wash_floor_gen: int = 0
        self._full_wash_floor_cache: Optional[
            Tuple[float, Dict[Tuple[int, int], Tuple[int, Optional[int], int]], Dict[int, Set[int]]]
        ] = None
        self._learned_tokens_cache: Optional[Tuple[str, ...]] = None
        self._heal_lock = threading.Lock()
        self._self_heal_allowlist: Dict[Tuple[str, int], Tuple[float, str]] = {}
        self._retransferred_paths: Dict[str, float] = {}
        self._recent_intercepted_paths: Dict[str, float] = {}
        self._intercept_dedup: Dict[str, float] = {}
        self._pending_heal_items: Dict[str, List[Tuple[Any, str]]] = {}
        self._stop_event = threading.Event()
        self._warned_sim_fallback = False

        self._enabled: bool = False
        self._enable_download_guard: bool = True
        self._enable_transfer_guard: bool = True
        self._enable_overwrite_guard: bool = True
        self._enable_rename_align: bool = True
        self._enable_duplicate_folder_guard: bool = True
        self._enable_subscribe_prerule: bool = True
        self._enable_smart_sub_rules: bool = False
        self._auto_unblock_subs: bool = True
        self._enable_pt_probe_for_llm: bool = True
        self._enable_variety_guard: bool = True
        self._enable_variety_learning: bool = True
        self._auto_pause_mismatch: bool = True
        self._auto_apply_rules: bool = True
        self._auto_retransfer_healed: bool = True
        self._enable_strm_sync: bool = False
        self._enable_transfer_retry: bool = True
        self._transfer_retry_interval_minutes: int = 30
        self._transfer_retry_max_attempts: int = DEFAULT_RETRY_MAX_ATTEMPTS
        self._transfer_retry_max_per_run: int = DEFAULT_RETRY_MAX_PER_RUN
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
        self._llm_model: str = ""
        self._llm_thinking_level: str = "auto"

    def init_plugin(self, config: Optional[dict] = None) -> None:
        self._stop_event.clear()
        self._invalidate_learned_tokens_cache()
        with self._guard_cache_lock:
            self._storage_alias_cache = None
            self._full_wash_floor_gen += 1
            self._full_wash_floor_cache = None
        with self._rename_cache_lock:
            self._canonical_folder_cache.clear()
            self._emby_folder_index = {}
            self._emby_folder_index_ts = 0.0
            self._emby_folder_index_wall_ts = 0.0
            self._emby_folder_index_next_retry_ts = 0.0
            self._rename_align_dedup.clear()
            self._split_notify_dedup.clear()
        # 清理 v2.0.0 遗留的废弃键（已交由订阅助手负责）
        try:
            if self.get_data("download_progress_tracker") is not None:
                del_fn = getattr(self, "del_data", None)
                if callable(del_fn):
                    del_fn("download_progress_tracker")
        except Exception:  # noqa: BLE001
            pass
        if not config:
            return
        with self._config_lock:
            self._enabled = bool(config.get("enabled", False))
            self._enable_download_guard = bool(config.get("enable_download_guard", True))
            self._enable_transfer_guard = bool(config.get("enable_transfer_guard", True))
            self._enable_overwrite_guard = bool(config.get("enable_overwrite_guard", True))
            self._enable_rename_align = bool(config.get("enable_rename_align", True))
            self._enable_duplicate_folder_guard = bool(config.get("enable_duplicate_folder_guard", True))
            self._enable_subscribe_prerule = bool(config.get("enable_subscribe_prerule", True))
            self._enable_smart_sub_rules = bool(config.get("enable_smart_sub_rules", False))
            self._auto_unblock_subs = bool(config.get("auto_unblock_subs", True))
            self._enable_pt_probe_for_llm = bool(config.get("enable_pt_probe_for_llm", True))
            self._enable_variety_guard = bool(config.get("enable_variety_guard", True))
            self._enable_variety_learning = bool(config.get("enable_variety_learning", True))
            self._auto_pause_mismatch = bool(config.get("auto_pause_mismatch", True))
            self._auto_apply_rules = bool(config.get("auto_apply_rules", True))
            self._auto_retransfer_healed = bool(config.get("auto_retransfer_healed", True))
            self._enable_strm_sync = bool(config.get("enable_strm_sync", False))
            self._enable_transfer_retry = bool(config.get("enable_transfer_retry", True))
            self._transfer_retry_interval_minutes = _safe_int(
                config.get("transfer_retry_interval_minutes"), 30, 5, 1440
            )
            self._transfer_retry_max_attempts = _safe_int(
                config.get("transfer_retry_max_attempts"), DEFAULT_RETRY_MAX_ATTEMPTS, 1, 10
            )
            self._transfer_retry_max_per_run = _safe_int(
                config.get("transfer_retry_max_per_run"), DEFAULT_RETRY_MAX_PER_RUN, 1, 30
            )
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
            self._llm_model = _normalize_llm_model(config.get("llm_model"))
            self._llm_thinking_level = _normalize_thinking_level(config.get("llm_thinking_level"))

    def _snapshot_config(self) -> GuardConfig:
        with self._config_lock:
            return GuardConfig(
                enabled=self._enabled,
                enable_download_guard=self._enable_download_guard,
                enable_transfer_guard=self._enable_transfer_guard,
                enable_overwrite_guard=self._enable_overwrite_guard,
                enable_rename_align=self._enable_rename_align,
                enable_duplicate_folder_guard=self._enable_duplicate_folder_guard,
                enable_subscribe_prerule=self._enable_subscribe_prerule,
                enable_smart_sub_rules=self._enable_smart_sub_rules,
                auto_unblock_subs=self._auto_unblock_subs,
                enable_pt_probe_for_llm=self._enable_pt_probe_for_llm,
                enable_variety_guard=self._enable_variety_guard,
                enable_variety_learning=self._enable_variety_learning,
                auto_pause_mismatch=self._auto_pause_mismatch,
                auto_apply_rules=self._auto_apply_rules,
                auto_retransfer_healed=self._auto_retransfer_healed,
                enable_strm_sync=self._enable_strm_sync,
                enable_transfer_retry=self._enable_transfer_retry,
                transfer_retry_interval_minutes=self._transfer_retry_interval_minutes,
                transfer_retry_max_attempts=self._transfer_retry_max_attempts,
                transfer_retry_max_per_run=self._transfer_retry_max_per_run,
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
        with self._research_pool_lock:
            r_pool = self._research_pool
            self._research_pool = None
        if r_pool is not None:
            r_pool.shutdown(wait=False, cancel_futures=True)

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

    def _get_tmdb_episodes_cached(self, tmdb_id: int, season: int) -> List[TmdbEpisodeInfo]:
        key = (int(tmdb_id), int(season))
        now = time.monotonic()
        with self._tmdb_cache_lock:
            hit = self._tmdb_episodes_cache.get(key)
            if hit is not None and now < hit[0]:
                return list(hit[1])
        eps = self._fetch_tmdb_episodes(tmdb_id, season)
        if int(season) == 0:
            ttl = _TMDB_SEASON0_CACHE_TTL if eps else _TMDB_SEASONS_NEG_TTL
        else:
            ttl = _TMDB_SEASONS_CACHE_TTL if eps else _TMDB_SEASONS_NEG_TTL
        with self._tmdb_cache_lock:
            cur_now = time.monotonic()
            for k in [k for k, (exp, _v) in self._tmdb_episodes_cache.items() if exp <= cur_now]:
                self._tmdb_episodes_cache.pop(k, None)
            if len(self._tmdb_episodes_cache) >= _TMDB_SEASONS_CACHE_MAX and key not in self._tmdb_episodes_cache:
                oldest = min(self._tmdb_episodes_cache, key=lambda k: self._tmdb_episodes_cache[k][0])
                self._tmdb_episodes_cache.pop(oldest, None)
            self._tmdb_episodes_cache[key] = (cur_now + ttl, list(eps))
        return eps

    def _set_tmdb_variety_cache(self, tmdb_id: int, val: bool, *, ttl: float, confirmed: bool = True) -> None:
        tid = int(tmdb_id)
        with self._tmdb_cache_lock:
            cur_now = time.monotonic()
            for k in [k for k, (exp, _v) in self._tmdb_variety_cache.items() if exp <= cur_now]:
                self._tmdb_variety_cache.pop(k, None)
                self._tmdb_variety_confirmed.discard(k)
            if len(self._tmdb_variety_cache) >= _TMDB_SEASONS_CACHE_MAX and tid not in self._tmdb_variety_cache:
                oldest = min(self._tmdb_variety_cache, key=lambda k: self._tmdb_variety_cache[k][0])
                self._tmdb_variety_cache.pop(oldest, None)
                self._tmdb_variety_confirmed.discard(oldest)
            self._tmdb_variety_cache[tid] = (cur_now + ttl, bool(val))
            if confirmed:
                self._tmdb_variety_confirmed.add(tid)
            else:
                self._tmdb_variety_confirmed.discard(tid)

    def _is_variety_tmdb_cached(
        self,
        tmdb_id: Optional[int],
        *,
        mediainfo: Any = None,
        category: str = "",
        dest_hint: str = "",
    ) -> bool:
        """零阻塞优先判定是否为综艺：先看 mediainfo.genre_ids / category / 中文综艺目录，再回退带缓存的 TMDB 详情。"""
        if mediainfo is not None:
            g_ids = _field_of(mediainfo, "genre_ids") or ()
            cat = str(_field_of(mediainfo, "category") or category or "").strip()
            if is_variety_media(genre_ids=g_ids, category=cat):
                if tmdb_id is not None:
                    self._set_tmdb_variety_cache(int(tmdb_id), True, ttl=_TMDB_SEASONS_CACHE_TTL)
                return True
            if g_ids:
                # mediainfo 已显式携带非综艺 genre_ids，无需额外查询 TMDB
                if tmdb_id is not None:
                    self._set_tmdb_variety_cache(int(tmdb_id), False, ttl=_TMDB_SEASONS_CACHE_TTL)
                return False

        dest_norm = str(dest_hint or "").replace("\\", "/")
        if "综艺" in dest_norm or "綜藝" in dest_norm:
            return True
        if category and is_variety_media(category=category):
            return True
        if tmdb_id is None:
            return False

        tid = int(tmdb_id)
        now = time.monotonic()
        with self._tmdb_cache_lock:
            hit = self._tmdb_variety_cache.get(tid)
            if hit is not None and now < hit[0]:
                return bool(hit[1])

        info = self._fetch_tmdb_tv_info(tid)
        val = is_variety_media(tmdb_info=info) if info else False
        ttl = _TMDB_SEASONS_CACHE_TTL if info else _TMDB_SEASONS_NEG_TTL
        self._set_tmdb_variety_cache(tid, val, ttl=ttl, confirmed=bool(info))
        if info:
            en_t = self._extract_en_title_from_tmdb(info, str(info.get("name") or ""))
            self._set_tmdb_en_title_cache(tid, en_t, ttl=_TMDB_SEASONS_CACHE_TTL)
        return val

    def _set_tmdb_en_title_cache(self, tmdb_id: int, en_title: str, *, ttl: float) -> None:
        tid = int(tmdb_id)
        with self._tmdb_cache_lock:
            cur_now = time.monotonic()
            for k in [k for k, (exp, _v) in self._tmdb_en_title_cache.items() if exp <= cur_now]:
                self._tmdb_en_title_cache.pop(k, None)
            if len(self._tmdb_en_title_cache) >= _TMDB_SEASONS_CACHE_MAX and tid not in self._tmdb_en_title_cache:
                oldest = min(self._tmdb_en_title_cache, key=lambda k: self._tmdb_en_title_cache[k][0])
                self._tmdb_en_title_cache.pop(oldest, None)
            self._tmdb_en_title_cache[tid] = (cur_now + ttl, str(en_title or "").strip())

    def _get_tmdb_en_title_cached(self, tmdb_id: int, cn_title: str = "") -> str:
        tid = int(tmdb_id)
        now = time.monotonic()
        with self._tmdb_cache_lock:
            hit = self._tmdb_en_title_cache.get(tid)
            if hit is not None and now < hit[0]:
                return hit[1]
        info = self._fetch_tmdb_tv_info(tid)
        en_t = self._extract_en_title_from_tmdb(info, cn_title) if info else ""
        ttl = _TMDB_SEASONS_CACHE_TTL if info else _TMDB_SEASONS_NEG_TTL
        self._set_tmdb_en_title_cache(tid, en_t, ttl=ttl)
        return en_t

    def _is_variety_fast_no_io(
        self,
        tmdb_id: Optional[int],
        *,
        mediainfo: Any = None,
        category: str = "",
        dest_hint: str = "",
    ) -> bool:
        """零网络 IO 的快速综艺判定（仅供 ResourceSelection / ResourceSubmit 等高频同步钩子使用）。"""
        if mediainfo is not None:
            g_ids = _field_of(mediainfo, "genre_ids") or ()
            cat = str(_field_of(mediainfo, "category") or category or "").strip()
            if is_variety_media(genre_ids=g_ids, category=cat):
                if tmdb_id is not None:
                    self._set_tmdb_variety_cache(int(tmdb_id), True, ttl=_TMDB_SEASONS_CACHE_TTL)
                return True
            if g_ids:
                if tmdb_id is not None:
                    self._set_tmdb_variety_cache(int(tmdb_id), False, ttl=_TMDB_SEASONS_CACHE_TTL)
                return False
        dest_norm = str(dest_hint or "").replace("\\", "/")
        if "综艺" in dest_norm or "綜藝" in dest_norm:
            return True
        if category and is_variety_media(category=category):
            return True
        if tmdb_id is None:
            return False
        now = time.monotonic()
        with self._tmdb_cache_lock:
            hit = self._tmdb_variety_cache.get(int(tmdb_id))
            return bool(hit[1]) if (hit is not None and now < hit[0]) else False

    @staticmethod
    def _is_plus_item_scrapable(
        name_or_title: str,
        s0_eps: Sequence[TmdbEpisodeInfo],
        season: Optional[int],
        episode_number: Optional[int] = None,
    ) -> bool:
        """
        动态判定某个综艺「加更 / Plus」资源当前是否可在 TMDB Season 0 正常刮削：
          - 优先按具体文件名/标题精确匹配 TMDB Season 0 对应集号（新剧 S01 哪怕刚补上第 1 条加更也能立即放行）；
          - 其次检查 TMDB Season 0 是否持续维护了当季/全剧加更特别篇目录。
        """
        if not s0_eps:
            return False
        if name_or_title and season is not None and int(season) > 0:
            f_date = extract_air_date_from_filename(name_or_title)
            if (
                match_variety_plus_special_episode(
                    name_or_title,
                    season_number=int(season),
                    episode_number=episode_number,
                    s0_episodes=s0_eps,
                    file_date=f_date,
                )
                is not None
            ):
                return True
        return has_scrapable_variety_plus_specials(s0_eps, season_number=season)

    def _is_scrapable_plus_fast_no_io(
        self,
        tmdb_id: Optional[int],
        season: Optional[int],
        *,
        name_or_title: str = "",
        episode_number: Optional[int] = None,
    ) -> Optional[bool]:
        """零网络 IO 读取已缓存（30 分钟 TTL）的 TMDB Season 0 加更可刮削判定；未缓存时返回 None（交由 ResourceSubmit 实时核验）。"""
        if tmdb_id is None:
            return None
        now = time.monotonic()
        with self._tmdb_cache_lock:
            hit = self._tmdb_episodes_cache.get((int(tmdb_id), 0))
            if hit is not None and now < hit[0]:
                return self._is_plus_item_scrapable(name_or_title, hit[1], season, episode_number=episode_number)
        return None

    def _get_active_learned_tokens(self) -> Tuple[str, ...]:
        """线程安全获取当前生效的自学习综艺非正片词条（带内存缓存，避免同步钩子反复查库）。"""
        with self._data_lock:
            if self._learned_tokens_cache is not None:
                return self._learned_tokens_cache
            rows = self._load_list_data("learned_variety_extra_tokens")
            active = tuple(
                str(r.get("token") or "").strip()
                for r in rows
                if isinstance(r, dict) and r.get("status") == "applied" and str(r.get("token") or "").strip()
            )
            self._learned_tokens_cache = active
            return active

    def _invalidate_learned_tokens_cache(self) -> None:
        with self._data_lock:
            self._learned_tokens_cache = None

    def _record_variety_observations_batch(self, obs_list: Sequence[Dict[str, Any]]) -> None:
        """异步去重落盘综艺搜索/提交/失败观测样本（上限 200 条）并顺带更新单节目发布组策略档案。"""
        if not obs_list:
            return
        now_s = _now_str()
        with self._data_lock:
            existing = self._load_list_data("variety_observations")
            seen_keys = {
                (
                    str(o.get("source") or ""),
                    int(o.get("tmdb_id") or 0),
                    str(o.get("torrent_title") or ""),
                    str((o.get("inner_files") or [""])[0] if o.get("inner_files") else ""),
                )
                for o in existing
                if isinstance(o, dict)
            }
            profiles = self._load_dict_data("variety_show_profiles")
            changed_obs = False
            changed_prof = False

            for item in obs_list:
                tid = int(item.get("tmdb_id") or 0)
                t_title = str(item.get("torrent_title") or "").strip()
                inner = [str(f)[:160] for f in (item.get("inner_files") or ())[:8] if str(f or "").strip()]
                key = (str(item.get("source") or ""), tid, t_title, inner[0] if inner else "")
                if key not in seen_keys:
                    seen_keys.add(key)
                    rec = {
                        "ts": now_s,
                        "source": str(item.get("source") or ""),
                        "tmdb_id": tid,
                        "title": str(item.get("title") or "").strip()[:60],
                        "season": item.get("season"),
                        "episodes": list(item.get("episodes") or ())[:10],
                        "torrent_title": t_title[:200],
                        "subtitle": str(item.get("subtitle") or "").strip()[:160],
                        "inner_files": inner,
                        "release_group": str(item.get("release_group") or "").strip()[:40],
                        "matched_known_extra": str(item.get("matched_known_extra") or "").strip()[:30],
                    }
                    existing.insert(0, rec)
                    changed_obs = True

                if tid > 0:
                    grp = str(item.get("release_group") or "").strip()
                    if grp or item.get("matched_known_extra"):
                        p_key = str(tid)
                        profiles[p_key] = update_variety_show_profile(
                            profiles.get(p_key) if isinstance(profiles.get(p_key), dict) else None,
                            tmdb_id=tid,
                            title=str(item.get("title") or "").strip(),
                            release_group=grp,
                            extra_tag=str(item.get("matched_known_extra") or "").strip(),
                            updated_at=now_s,
                        )
                        changed_prof = True

            if changed_obs:
                self.save_data("variety_observations", existing[:200])
            if changed_prof:
                if len(profiles) > 100:
                    sorted_p = sorted(
                        profiles.items(),
                        key=lambda kv: str((kv[1] or {}).get("updated_at") or ""),
                        reverse=True,
                    )[:100]
                    profiles = dict(sorted_p)
                self.save_data("variety_show_profiles", profiles)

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

    def _simulate_without_rule(self, filename: str, *, remaining_rules: Sequence[str]) -> SimulationResult:
        """在不包含指定托管规则的环境下模拟 MetaInfo 解析（过滤 @global 并传非空占位，防止 WordsMatcher 回落读取全局规则）。"""
        words = [
            str(r).strip()
            for r in remaining_rules
            if str(r or "").strip()
            and not str(r).strip().startswith("#")
            and str(r).strip().lower() != "@global"
        ]
        effective_words = words if words else ["# noop"]
        try:
            from app.sdk.meta import MetaInfo as _MetaInfo, WordsMatcher as _WordsMatcher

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
                    return SimulationResult(
                        prepared_title=filename,
                        season=None,
                        begin_episode=None,
                        end_episode=None,
                        applied_words=(),
                    )
        try:
            prepared, applied = WordsMatcher().prepare(filename, custom_words=effective_words)
            meta = MetaInfo(filename, custom_words=effective_words)
            return SimulationResult(
                prepared_title=str(prepared or filename),
                season=getattr(meta, "begin_season", None),
                begin_episode=getattr(meta, "begin_episode", None),
                end_episode=getattr(meta, "end_episode", None),
                applied_words=tuple(getattr(meta, "apply_words", None) or applied or ()),
            )
        except Exception as exc:  # noqa: BLE001
            return SimulationResult(
                prepared_title=filename,
                season=None,
                begin_episode=None,
                end_episode=None,
                applied_words=(),
                error=str(exc),
            )

    def _load_rejected_managed_rules_unlocked(self) -> Dict[str, Dict[str, Any]]:
        raw = self._load_dict_data("rejected_managed_rules")
        return {str(k).strip(): v for k, v in raw.items() if str(k or "").strip() and isinstance(v, dict)}

    def _record_rejected_managed_rules_unlocked(
        self,
        rules: Sequence[str],
        *,
        by: str,
        reason: str = "",
    ) -> None:
        cleaned = [str(r).strip() for r in rules if str(r or "").strip()]
        if not cleaned:
            return
        cur = self._load_rejected_managed_rules_unlocked()
        now_s = _now_str()
        for r in cleaned:
            cur[r] = {
                "rejected_at": now_s,
                "by": str(by or "manual"),
                "reason": str(reason or "")[:120],
            }
        if len(cur) > _MAX_REJECTED_MANAGED_RULES:
            items = sorted(cur.items(), key=lambda kv: str((kv[1] or {}).get("rejected_at") or ""), reverse=True)
            cur = dict(items[:_MAX_REJECTED_MANAGED_RULES])
        self.save_data("rejected_managed_rules", cur)

    def _unreject_managed_rule_unlocked(self, rule: str) -> None:
        norm = str(rule or "").strip()
        if not norm:
            return
        cur = self._load_rejected_managed_rules_unlocked()
        if norm in cur:
            cur.pop(norm, None)
            self.save_data("rejected_managed_rules", cur)

    def _inspect_managed_rule_impacts(self, text_or_path: str) -> List[Dict[str, Any]]:
        """
        检测当前生效的插件托管识别词中，有哪些实际改写了目标文件名/种子名，
        并生成「带规则 vs 去规则」的客观对照供大模型裁决是否撤回。
        """
        raw = str(text_or_path or "").strip()
        if not raw:
            return []
        norm_path = raw.replace("\\", "/").rstrip("/")
        base_probe = os.path.basename(norm_path).strip() or raw
        parent_name = os.path.basename(os.path.dirname(norm_path)).strip() if "/" in norm_path else ""
        # MoviePilot 整理时会同时对父目录与文件名应用 CustomIdentifiers；忽略 downloads/media 等泛化顶级目录名
        _GENERIC_DIRS = frozenset({"downloads", "download", "dl", "media", "tv", "serials", "movies", "video", "videos", "vol1", "vol2"})
        probe_candidates: List[str] = [base_probe]
        if parent_name and parent_name != base_probe and parent_name.lower() not in _GENERIC_DIRS and len(parent_name) >= 3:
            probe_candidates.append(parent_name)

        active_meta: Dict[str, Dict[str, Any]] = {}
        with self._rules_lock:
            existing, _ = self._read_custom_identifiers()
            with self._data_lock:
                sub_ledger = self._load_list_data("sub_rule_ledger")
                rule_ledger = self._load_list_data("rule_ledger")

        existing_non_comment = [
            str(x).strip()
            for x in existing
            if str(x or "").strip()
            and not str(x).strip().startswith("#")
            and str(x).strip().lower() != "@global"
        ]
        existing_set = set(existing_non_comment)
        if not existing_set:
            return []

        for rec in sub_ledger:
            if not isinstance(rec, dict) or rec.get("status") != "applied":
                continue
            for r in rec.get("rules") or ():
                rt = str(r or "").strip()
                if rt and rt in existing_set and rt not in active_meta:
                    active_meta[rt] = {
                        "source_ledger": "sub_rule",
                        "sub_id": rec.get("sub_id"),
                        "title": str(rec.get("title") or ""),
                    }
        for rec in rule_ledger:
            if not isinstance(rec, dict) or rec.get("status") != "applied":
                continue
            rt = str(rec.get("rule") or "").strip()
            if rt and rt in existing_set and rt not in active_meta:
                active_meta[rt] = {
                    "source_ledger": "global_rule",
                    "rule_id": rec.get("id"),
                    "title": str(rec.get("title") or ""),
                }

        if not active_meta:
            return []

        impacts: List[Dict[str, Any]] = []
        for rule_text, meta in active_meta.items():
            matched_probe = ""
            matched_sim: Optional[SimulationResult] = None
            for cand_probe in probe_candidates:
                sim = self._simulate_mp_rule(rule_text, cand_probe)
                if sim.error:
                    continue
                if (sim.prepared_title != cand_probe) or bool(sim.applied_words):
                    matched_probe = cand_probe
                    matched_sim = sim
                    break
            if matched_sim is None:
                continue
            remaining = [x for x in existing_non_comment if x != rule_text]
            without_sim = self._simulate_without_rule(matched_probe, remaining_rules=remaining)
            impacts.append(
                {
                    "rule": rule_text,
                    "source_ledger": meta["source_ledger"],
                    "sub_id": meta.get("sub_id"),
                    "title": meta.get("title", ""),
                    "before_text": matched_probe,
                    "after_text": matched_sim.prepared_title,
                    "with_rule_season": matched_sim.season,
                    "with_rule_episode": matched_sim.begin_episode,
                    "without_rule_season": without_sim.season,
                    "without_rule_episode": without_sim.begin_episode,
                }
            )
            if len(impacts) >= 6:
                break
        return impacts

    def _rollback_managed_rules(
        self,
        rules_to_remove: Sequence[str],
        *,
        by: str = "llm",
        reason: str = "",
    ) -> List[str]:
        """
        精准撤回指定的插件托管识别词（严格校验归属，绝不删除用户手写识别词），
        同步更新 sub_rule_ledger / rule_ledger 并写入 rejected_managed_rules 防重写名单。
        """
        requested = [str(r).strip() for r in rules_to_remove if str(r or "").strip()]
        if not requested:
            return []

        removed: List[str] = []
        now_s = _now_str()
        clean_reason = str(reason or "").strip()[:120]
        with self._rules_lock:
            existing, is_str_fmt = self._read_custom_identifiers()
            with self._data_lock:
                sub_ledger = self._load_list_data("sub_rule_ledger")
                rule_ledger = self._load_list_data("rule_ledger")

                active_managed: Set[str] = set()
                for rec in sub_ledger:
                    if isinstance(rec, dict) and rec.get("status") == "applied":
                        for r in rec.get("rules") or ():
                            rt = str(r or "").strip()
                            if rt:
                                active_managed.add(rt)
                for rec in rule_ledger:
                    if isinstance(rec, dict) and rec.get("status") == "applied":
                        rt = str(rec.get("rule") or "").strip()
                        if rt:
                            active_managed.add(rt)

                validated = [r for r in dict.fromkeys(requested) if r in active_managed]
                if not validated:
                    return []

                updated_rules = list(existing)
                any_removed_from_cfg = False
                for r in validated:
                    updated_rules, did_rm = remove_managed_rule_from_list(updated_rules, r)
                    if did_rm:
                        any_removed_from_cfg = True
                    removed.append(r)

                if any_removed_from_cfg:
                    self._write_custom_identifiers(updated_rules, as_str=is_str_fmt)

                rm_set = set(removed)
                sub_changed = False
                for rec in sub_ledger:
                    if not isinstance(rec, dict) or rec.get("status") != "applied":
                        continue
                    cur_rules = [str(x).strip() for x in (rec.get("rules") or ()) if str(x or "").strip()]
                    hit_here = [x for x in cur_rules if x in rm_set]
                    if not hit_here:
                        continue
                    sub_changed = True
                    kept_rules = [x for x in cur_rules if x not in rm_set]
                    prev_rb = [str(x).strip() for x in (rec.get("rolled_back_rules") or ()) if str(x or "").strip()]
                    for h in hit_here:
                        if h not in prev_rb:
                            prev_rb.append(h)
                    rec["rolled_back_rules"] = prev_rb
                    rec["rolled_back_by"] = by
                    rec["rollback_reason"] = clean_reason
                    rec["rolled_back_at"] = now_s
                    if kept_rules:
                        rec["rules"] = kept_rules
                    else:
                        rec["status"] = "rolled_back"
                if sub_changed:
                    self.save_data("sub_rule_ledger", sub_ledger)

                rl_changed = False
                for rec in rule_ledger:
                    if not isinstance(rec, dict) or rec.get("status") != "applied":
                        continue
                    if str(rec.get("rule") or "").strip() in rm_set:
                        rl_changed = True
                        rec["status"] = "rolled_back"
                        rec["rolled_back_by"] = by
                        rec["rollback_reason"] = clean_reason
                        rec["rolled_back_at"] = now_s
                if rl_changed:
                    self.save_data("rule_ledger", rule_ledger)

                self._record_rejected_managed_rules_unlocked(removed, by=by, reason=clean_reason)

        logger.info(f"[LibraryGuard] 已按 {by} 裁决撤回 {len(removed)} 条托管识别词：{removed}")
        return removed

    def _review_managed_rule_on_anomaly(
        self,
        *,
        event_scene: str,
        src_path: str,
        title: str,
        tmdb_id: Optional[int],
        error_reason: str,
        existing_src_hint: str = "",
        cfg: GuardConfig,
    ) -> Dict[str, Any]:
        """在整理失败或跨季覆写冲突时，若文件命中了插件托管识别词，全权交由大模型判断是否撤回该规则。"""
        if not cfg.enable_llm or self._stop_event.is_set():
            return {"action": "skip", "reason": "未启用大模型"}
        impacts = self._inspect_managed_rule_impacts(src_path)
        if not impacts:
            return {"action": "no_managed_rule_hit"}

        tmdb_seasons = self._get_tmdb_seasons_cached(tmdb_id) if tmdb_id else []
        try:
            sys_p, user_p = build_rule_rollback_review_prompt(
                event_scene=event_scene,
                src_path=src_path,
                title=title,
                tmdb_id=tmdb_id,
                error_reason=error_reason,
                managed_rule_impacts=impacts,
                tmdb_seasons=tmdb_seasons,
                existing_src_hint=existing_src_hint,
            )
            raw = self._call_llm_sync(sys_p, user_p, cfg, tool_runtime=self._build_tool_runtime())
            verdict = parse_rule_rollback_response(raw)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 托管识别词反向复核调用大模型失败: {sanitize_secret_text(str(exc))}")
            return {"action": "error"}

        matched_rule_set = {str(x.get("rule") or "").strip() for x in impacts if x.get("rule")}
        valid_rb = [r for r in verdict.rollback_rules if r in matched_rule_set]
        if verdict.should_rollback and verdict.confidence == "high" and valid_rb:
            removed = self._rollback_managed_rules(valid_rb, by="llm", reason=verdict.reason or error_reason)
            if removed and cfg.notify:
                lines = [
                    f"触发场景：{event_scene}",
                    f"剧集：{title or '-'}",
                    f"样本：{os.path.basename(src_path.replace(chr(92), '/'))}",
                    f"大模型判断：{verdict.reason or '预配识别词误改导致识别/整理异常'}",
                    f"已自动撤回并加入防重写名单（{len(removed)} 条）：",
                ]
                lines.extend(f"- {r}" for r in removed[:4])
                self._send_notify("媒体库守护：大模型已自动撤回误伤识别词", "\n".join(lines))
            return {"action": "rolled_back", "removed": removed, "reason": verdict.reason}
        return {"action": "kept", "reason": verdict.reason}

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
            if source != "manual_confirm":
                with self._data_lock:
                    rejected_map = self._load_rejected_managed_rules_unlocked()
                if str(rule or "").strip() in rejected_map:
                    return SandboxResult(passed=False, stage_failed="rejected", reason="该规则曾被撤回，已阻止重复写入"), False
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
                if source != "manual_confirm":
                    with self._data_lock:
                        rejected_map = self._load_rejected_managed_rules_unlocked()
                    if sb.normalized_rule in rejected_map:
                        return SandboxResult(passed=False, stage_failed="rejected", reason="该规则曾被撤回，已阻止重复写入"), False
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
                if source == "manual_confirm":
                    self._unreject_managed_rule_unlocked(sb.normalized_rule)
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
        """监听新增订阅事件：刷新只读内存缓存，并异步结合站内真实资源预配识别词、综艺排除词与可选清晰度条件。"""
        self._invalidate_full_wash_floor_cache()
        cfg = self._snapshot_config()
        if (
            not cfg.enabled
            or (not cfg.enable_subscribe_prerule and not cfg.enable_variety_guard and not cfg.enable_smart_sub_rules)
            or self._stop_event.is_set()
        ):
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

    @staticmethod
    def _get_default_subscribe_params() -> Dict[str, Any]:
        try:
            default_rule = _get_system_config_oper().get(SystemConfigKey.SubscribeDefaultParams) or {}
            if isinstance(default_rule, dict):
                return dict(default_rule)
        except Exception:  # noqa: BLE001
            pass
        return {}

    @classmethod
    def _get_default_subscribe_exclude(cls) -> str:
        return str(cls._get_default_subscribe_params().get("exclude") or "").strip()

    @staticmethod
    def _resolve_sub_probe_sites(sub_sites: Optional[Sequence[Any]] = None) -> List[int]:
        """对齐 MoviePilot SubscribeChain.get_sub_sites 逻辑解析有效订阅站点范围（RssSites 交集优先）。"""
        user_sites: List[int] = []
        for s in sub_sites or ():
            if isinstance(s, bool):
                continue
            try:
                si = int(s)
                if si > 0 and si not in user_sites:
                    user_sites.append(si)
            except (TypeError, ValueError):
                continue

        rss_sites: List[int] = []
        try:
            rss_key = getattr(SystemConfigKey, "RssSites", None)
            if rss_key is not None:
                raw_rss = _get_system_config_oper().get(rss_key) or []
                for s in raw_rss:
                    if isinstance(s, bool):
                        continue
                    try:
                        si = int(s)
                        if si > 0 and si not in rss_sites:
                            rss_sites.append(si)
                    except (TypeError, ValueError):
                        continue
        except Exception:  # noqa: BLE001
            rss_sites = []

        if not user_sites:
            return rss_sites
        if not rss_sites:
            return user_sites
        inter = [s for s in user_sites if s in rss_sites]
        return inter if inter else rss_sites

    @staticmethod
    def _update_subscription_fields(
        sub_id: int,
        updates: Dict[str, Any],
        *,
        expected_current: Optional[Dict[str, str]] = None,
        check_expected: bool = False,
    ) -> bool:
        """
        通过宿主官方事务作用域（SubscribeChain.sync_subscription_mutation_scope）原子更新订阅白名单字段
        （resolution / effect / include / exclude），优先使用行锁 rebase 回调执行多字段 CAS 校验防止覆盖用户手写规则。
        """
        allowed = ("resolution", "effect", "include", "exclude")
        clean_updates: Dict[str, Optional[str]] = {}
        for k, v in (updates or {}).items():
            key = str(k or "").strip().lower()
            if key not in allowed:
                continue
            val_str = str(v).strip() if (v is not None and not isinstance(v, bool)) else ""
            clean_updates[key] = val_str or None
        if not clean_updates:
            return False

        exp_map: Dict[str, str] = {}
        if check_expected and expected_current:
            for k, v in expected_current.items():
                key = str(k or "").strip().lower()
                if key in allowed:
                    exp_map[key] = str(v or "").strip()

        try:
            from app.application.subscription.mutation import SubscriptionActor
            from app.chain.subscribe import SubscribeChain

            actor = SubscriptionActor(name="LibraryGuard", is_superuser=True)
            with SubscribeChain().sync_subscription_mutation_scope() as mutation:
                if check_expected and exp_map:
                    def _cas_rebase(current: Any) -> Dict[str, Any]:
                        for k, exp_norm in exp_map.items():
                            cur_val = str(_field_of(current, k) or "").strip()
                            if cur_val != exp_norm:
                                return {}
                        return dict(clean_updates)

                    try:
                        res = mutation.update(int(sub_id), clean_updates, actor, rebase=_cas_rebase)
                        return res is not None
                    except TypeError:
                        # 兼容旧版未支持 rebase 参数的宿主
                        cur_sub = mutation.get_accessible(int(sub_id), actor)
                        if cur_sub is None:
                            return False
                        for k, exp_norm in exp_map.items():
                            cur_val = str(_field_of(cur_sub, k) or "").strip()
                            if cur_val != exp_norm:
                                return False
                res = mutation.update(int(sub_id), clean_updates, actor)
                return res is not None
        except ImportError:
            pass
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 通过 SubscribeChain 事务更新订阅#{sub_id} 条件失败，尝试回退: {exc}")

        try:
            oper = _get_subscribe_oper()
            if check_expected and exp_map:
                cur_sub = oper.get(int(sub_id))
                if cur_sub is None:
                    return False
                for k, exp_norm in exp_map.items():
                    cur_val = str(_field_of(cur_sub, k) or "").strip()
                    if cur_val != exp_norm:
                        return False
            res = oper.update(int(sub_id), clean_updates)
            db = getattr(oper, "_db", None)
            if db is not None and hasattr(db, "commit"):
                db.commit()
            return res is not None
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 更新订阅#{sub_id} 条件失败: {exc}")
            return False

    @classmethod
    def _update_subscribe_exclude(
        cls,
        sub_id: int,
        new_exclude: Optional[str],
        *,
        expected_current: Optional[str] = None,
        check_expected: bool = False,
    ) -> bool:
        """兼容入口：更新单个订阅排除词字段。"""
        return cls._update_subscription_fields(
            sub_id,
            {"exclude": new_exclude},
            expected_current={"exclude": str(expected_current or "").strip()} if check_expected else None,
            check_expected=check_expected,
        )

    def _probe_pt_torrents_cached(
        self,
        *,
        tmdb_id: int,
        media_type: str = "tv",
        season: Optional[int] = None,
        sites: Optional[Sequence[Any]] = None,
        bypass_cache: bool = False,
    ) -> Tuple[List[Dict[str, Any]], bool]:
        """
        只读查站核实当前订阅在有效订阅站点范围（RssSites 交集）的真实资源分布（30 分钟正缓存 / 5 分钟空缓存，串行限速）。
        剧集检索固定传 season=None 以保留错标季号/数字续集/跨季样本（并在每条结果保留解析季号供后续按季统计）。
        返回 (sanitized_items, probed_ok)。
        """
        norm_type = "movie" if normalize_media_type(media_type) == "movie" else "tv"
        effective_sites = self._resolve_sub_probe_sites(sites)
        sites_key = tuple(sorted(effective_sites))
        # 剧集查全季保留错标样本，缓存键不按 season 拆分避免同剧多季重复扫站
        cache_key = (int(tmdb_id), norm_type, None, sites_key)

        if not bypass_cache:
            now = time.monotonic()
            with self._pt_probe_lock:
                hit = self._pt_probe_cache.get(cache_key)
                if hit is not None and now < hit[0]:
                    return [dict(x) for x in hit[1]], True

        if self._stop_event.is_set():
            return [], False

        with self._pt_search_io_lock:
            if not bypass_cache:
                now = time.monotonic()
                with self._pt_probe_lock:
                    hit = self._pt_probe_cache.get(cache_key)
                    if hit is not None and now < hit[0]:
                        return [dict(x) for x in hit[1]], True

            try:
                from app.chain.search import SearchChain
                from app.schemas.types import MediaSource, MediaType

                mtype_enum = MediaType.MOVIE if norm_type == "movie" else MediaType.TV
                raw_contexts = (
                    SearchChain().search_by_id(
                        media_source=MediaSource.TMDB,
                        media_id=str(int(tmdb_id)),
                        mtype=mtype_enum,
                        area="title",
                        season=None,
                        sites=list(sites_key) if sites_key else None,
                        cache_local=False,
                    )
                    or []
                )
            except ImportError:
                return [], False
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[LibraryGuard] 只读查站核实资源失败 (tmdb={tmdb_id}): {sanitize_secret_text(str(exc))}")
                return [], False

            items: List[Dict[str, Any]] = []
            for ctx in raw_contexts:
                ti = _field_of(ctx, "torrent_info")
                mi = _field_of(ctx, "meta_info")
                title = sanitize_pt_text(_field_of(ti, "title"), max_len=180)
                if not title:
                    continue
                subtitle = sanitize_pt_text(_field_of(ti, "description"), max_len=120)
                site = sanitize_pt_text(_field_of(ti, "site_name"), max_len=40)
                raw_labels = _field_of(ti, "labels")
                labels = [
                    sanitize_pt_text(lb, max_len=32)
                    for lb in (raw_labels if isinstance(raw_labels, (list, tuple)) else ())
                    if sanitize_pt_text(lb, max_len=32)
                ][:8]
                volume_factor = sanitize_pt_text(_field_of(ti, "volume_factor"), max_len=32)
                seeders = _safe_int(_field_of(ti, "seeders"), 0, 0, 10**7)
                raw_size = _field_of(ti, "size")
                size_gb: Optional[float] = None
                try:
                    if raw_size and float(raw_size) > 0:
                        size_gb = round(float(raw_size) / (1024.0 ** 3), 2)
                except (TypeError, ValueError):
                    size_gb = None
                pix = sanitize_pt_text(_field_of(mi, "resource_pix"), max_len=24)
                eff = sanitize_pt_text(_field_of(mi, "resource_effect"), max_len=40)
                b_season = parse_season_number(_field_of(mi, "begin_season"))
                ep_text = sanitize_pt_text(_field_of(mi, "episode"), max_len=32)
                if not ep_text:
                    b_ep = _field_of(mi, "begin_episode")
                    e_ep = _field_of(mi, "end_episode")
                    if b_ep is not None and not isinstance(b_ep, bool):
                        ep_text = f"E{int(b_ep):02d}-E{int(e_ep):02d}" if (e_ep and e_ep != b_ep) else f"E{int(b_ep):02d}"
                items.append(
                    {
                        "title": title,
                        "subtitle": subtitle,
                        "site": site,
                        "seeders": seeders,
                        "size_gb": size_gb,
                        "pix": pix,
                        "effect": eff,
                        "season": b_season,
                        "episodes": ep_text,
                        "labels": labels,
                        "volume_factor": volume_factor,
                    }
                )

            ttl = _PT_PROBE_CACHE_TTL if items else _PT_PROBE_NEG_TTL
            with self._pt_probe_lock:
                cur_now = time.monotonic()
                for k in [k for k, (exp, _v) in self._pt_probe_cache.items() if exp <= cur_now]:
                    self._pt_probe_cache.pop(k, None)
                if len(self._pt_probe_cache) >= _PT_PROBE_CACHE_MAX and cache_key not in self._pt_probe_cache:
                    oldest = min(self._pt_probe_cache, key=lambda k: self._pt_probe_cache[k][0])
                    self._pt_probe_cache.pop(oldest, None)
                self._pt_probe_cache[cache_key] = (cur_now + ttl, list(items))
            return [dict(x) for x in items], True

    def _trigger_sub_research_bg(self, sub_id: int, sub_state: str = "R") -> bool:
        """在独立单线程重搜池非阻塞触发单条订阅重新搜索下载（manual=False 避免冗余系统通知，绝不抢占 _dl_pool）。"""
        sid = int(sub_id or 0)
        if sid <= 0:
            return False
        eff_state = str(sub_state or "R").strip().upper() or "R"
        dedup_key = f"sub_research:{sid}"

        def _do_search() -> None:
            try:
                if self._stop_event.is_set():
                    return
                from app.chain.subscribe import SubscribeChain

                SubscribeChain().search(sid=sid, state=eff_state, manual=False)
                logger.info(f"[LibraryGuard] 已触发订阅#{sid} 重新搜索下载")
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[LibraryGuard] 触发订阅#{sid} 重新搜索失败: {sanitize_secret_text(str(exc))}")
            finally:
                with self._research_pool_lock:
                    self._research_in_flight.discard(dedup_key)

        with self._research_pool_lock:
            if self._stop_event.is_set() or dedup_key in self._research_in_flight:
                return False
            if self._research_pool is None:
                self._research_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="libguard-research")
            self._research_in_flight.add(dedup_key)
            try:
                self._research_pool.submit(_do_search)
                return True
            except RuntimeError:
                self._research_in_flight.discard(dedup_key)
                return False

    @staticmethod
    def _format_sub_field_changes(applied_fields: Dict[str, Any], previous_fields: Dict[str, Any]) -> str:
        """将订阅字段改动格式化为简洁日常中文说明。"""
        labels = {"resolution": "分辨率", "effect": "特效", "include": "包含词", "exclude": "排除词"}
        parts: List[str] = []
        for k, new_v in (applied_fields or {}).items():
            lbl = labels.get(k, k)
            old_s = str((previous_fields or {}).get(k) or "").strip()
            new_s = str(new_v or "").strip()
            if old_s and not new_s:
                parts.append(f"清空{lbl}（原：{old_s[:28]}）")
            elif not old_s and new_s:
                parts.append(f"设置{lbl}为「{new_s[:28]}」")
            elif old_s != new_s:
                parts.append(f"调整{lbl}为「{new_s[:28]}」")
        return "；".join(parts) if parts else "无改动"

    def _record_sub_field_ledger(
        self,
        *,
        sub_id: int,
        title: str,
        media_type: str,
        season: Optional[int],
        tmdb_id: Optional[int],
        source: str,
        previous_fields: Dict[str, str],
        applied_fields: Dict[str, Optional[str]],
        reason: str = "",
    ) -> str:
        entry_id = f"sfield:{sub_id}:{_short_id(f'{sub_id}:{_now_ts()}:{sorted(applied_fields.keys())}')}"
        new_keys = set(applied_fields.keys())
        rec = {
            "id": entry_id,
            "sub_id": int(sub_id),
            "title": str(title or "").strip(),
            "media_type": str(media_type or "tv"),
            "season": season,
            "tmdb_id": tmdb_id,
            "source": str(source or "preprovision"),
            "previous_fields": {k: str(v or "") for k, v in previous_fields.items()},
            "applied_fields": {k: str(v or "") for k, v in applied_fields.items()},
            "reason": str(reason or "").strip()[:120],
            "updated_at": _now_str(),
            "status": "applied",
        }
        with self._data_lock:
            ledger = self._load_list_data("sub_field_ledger")
            # 将同订阅同字段的旧生效记录标记为已覆盖，避免详情页出现多条冲突的「一键还原」
            for old in ledger:
                if (
                    isinstance(old, dict)
                    and int(old.get("sub_id") or 0) == int(sub_id)
                    and old.get("status") == "applied"
                    and (set((old.get("applied_fields") or {}).keys()) & new_keys)
                ):
                    old["status"] = "superseded"
                    old["superseded_at"] = rec["updated_at"]
            ledger.insert(0, rec)
            self.save_data("sub_field_ledger", ledger[:_MAX_RULE_HISTORY])
        return entry_id

    def preprovision_subscription(self, sub: Dict[str, Any], *, cfg: Optional[GuardConfig] = None) -> Dict[str, Any]:
        """
        为单条订阅执行站内资源感知的大模型智能预配：
          1. 查站核实真实在站种子（30 分钟缓存）后，由大模型统一决策是否需要写入年份锁定识别词（仅剧集，过四层校验）；
          2. 综艺订阅由大模型结合真实在站标题审阅/微调非正片排除词（未启用大模型或调用失败时回退防误伤模板，支持一键还原）；
          3. 可选为当前为空的清晰度字段智能预填标准规则（仅在站内确有健康有种 4K 时才考虑填 4K，绝不覆盖用户已填配置，支持一键还原）。
        """
        active_cfg = cfg or self._snapshot_config()
        sub_id = int(sub.get("id") or 0)
        if sub_id <= 0:
            return {"updated": False, "reason": "订阅编号无效"}
        if str(sub.get("state") or "").strip().upper() in ("S", "STOPPED"):
            return {"updated": False, "reason": "订阅已停止"}

        norm_mtype = normalize_media_type(sub.get("type"))
        tid = extract_tmdb_id_from_record(sub)

        # 电影订阅：仅支持智能清晰度预填（必须开启 smart_sub_rules + llm + 查站拿到真实有种证据）
        if norm_mtype == "movie":
            if (
                not active_cfg.enable_smart_sub_rules
                or not active_cfg.enable_llm
                or not active_cfg.enable_pt_probe_for_llm
                or tid is None
                or self._stop_event.is_set()
            ):
                return {"updated": False, "reason": "非剧集订阅"}
            if str(sub.get("resolution") or "").strip() and str(sub.get("effect") or "").strip():
                return {"updated": False, "reason": "电影订阅已配置清晰度与特效"}
            movie_rev_key = f"movie_fields:{sub_id}"
            with self._data_lock:
                reviewed_map = self._load_dict_data("sub_prerule_reviewed")
                sf_ledger = self._load_list_data("sub_field_ledger")
            if movie_rev_key in reviewed_map or any(int(x.get("sub_id") or 0) == sub_id for x in sf_ledger):
                return {"updated": False, "reason": "该电影订阅已评审过"}

            pt_items, pt_ok = self._probe_pt_torrents_cached(
                tmdb_id=int(tid),
                media_type="movie",
                sites=sub.get("sites"),
            )
            if not pt_ok or not pt_items:
                return {"updated": False, "reason": "暂未查到站内电影种子，不盲目预填"}
            pt_summary = summarize_pt_torrents(pt_items)
            if int(pt_summary.get("seeded_total") or 0) <= 0:
                return {"updated": False, "reason": "站内电影种子当前均无做种，暂不预填清晰度条件"}
            default_sub_params = self._get_default_subscribe_params()
            cn_title = str(sub.get("name") or "").strip()
            try:
                sys_p, user_p = build_subscription_prerule_prompt(
                    cn_title=cn_title,
                    en_title="",
                    tmdb_id=int(tid),
                    target_season=0,
                    tmdb_seasons=(),
                    media_type="movie",
                    pt_summary=pt_summary,
                    current_sub_fields=sub,
                    allow_smart_sub_fields=True,
                )
                raw_plan = self._call_llm_sync(sys_p, user_p, active_cfg)
                plan = parse_subscription_prerule_response(raw_plan)
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[LibraryGuard] 电影订阅预配调用大模型失败: {sanitize_secret_text(str(exc))}")
                return {"updated": False, "reason": "大模型调用失败"}

            if plan.parsed_ok:
                with self._data_lock:
                    cur_rev = self._load_dict_data("sub_prerule_reviewed")
                    cur_rev[movie_rev_key] = _now_str()
                    if len(cur_rev) > _MAX_RULE_HISTORY:
                        cur_rev = dict(sorted(cur_rev.items(), key=lambda kv: str(kv[1]), reverse=True)[:_MAX_RULE_HISTORY])
                    self.save_data("sub_prerule_reviewed", cur_rev)

            proposed_sf: Dict[str, Any] = {}
            if plan.parsed_ok:
                if plan.set_resolution:
                    proposed_sf["resolution"] = plan.set_resolution
                if plan.set_effect:
                    proposed_sf["effect"] = plan.set_effect
            validated_sf, _rej = validate_sub_field_updates(
                sub,
                set_fields=proposed_sf,
                pt_summary=pt_summary,
                pt_items=pt_items,
                show_titles=[cn_title],
                is_variety=False,
                mode="preprovision",
                default_params=default_sub_params,
            )
            if not validated_sf:
                return {"updated": False, "reason": "无需预填电影清晰度条件"}
            prev_fields = {k: "" for k in validated_sf}
            if not self._update_subscription_fields(sub_id, validated_sf, expected_current=prev_fields, check_expected=True):
                return {"updated": False, "reason": "电影订阅条件写入失败或已被手动修改"}
            self._record_sub_field_ledger(
                sub_id=sub_id,
                title=cn_title,
                media_type="movie",
                season=None,
                tmdb_id=int(tid),
                source="preprovision",
                previous_fields=prev_fields,
                applied_fields=validated_sf,
                reason=plan.field_reason or "结合站内真实做种情况智能预填",
            )
            if active_cfg.notify:
                change_desc = self._format_sub_field_changes(validated_sf, prev_fields)
                self._send_notify(
                    "媒体库守护：订阅预配已完成",
                    f"电影订阅：{cn_title}（#{sub_id}）\n已结合站内资源{change_desc}。\n如需撤回可在插件详情页一键还原。",
                )
            return {"updated": True, "sub_id": sub_id, "added": [], "variety_exclude_applied": False, "field_updates": validated_sf}

        if not is_tv_or_unspecified_media_type(sub.get("type")):
            return {"updated": False, "reason": "非剧集订阅"}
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
        is_variety = is_variety_media(tmdb_info=tv_info, category=str(sub.get("media_category") or ""))
        if tv_info:
            self._set_tmdb_variety_cache(int(tid), is_variety, ttl=_TMDB_SEASONS_CACHE_TTL)

        # 准备识别词模板、综艺排除词记录与评审状态快照
        cour_est: Optional[CourOffsetEstimate] = None
        reg_files: List[str] = []
        existing_snap: List[str] = []
        rejected_snap: Set[str] = set()
        sub_ledger_snap: List[Dict[str, Any]] = []
        sf_ledger_snap: List[Dict[str, Any]] = []
        var_ledger_snap: List[Dict[str, Any]] = []
        reviewed_map: Dict[str, Any] = {}
        template_rules: List[str] = []

        review_key = f"{sub_id}:{season}"
        field_review_key = f"fields:{sub_id}:{season}"
        variety_declined_key = f"variety_declined:{sub_id}:{season}"
        if active_cfg.enable_subscribe_prerule:
            with self._rules_lock:
                existing_snap, _ = self._read_custom_identifiers()
                with self._data_lock:
                    rejected_snap = set(self._load_rejected_managed_rules_unlocked().keys())
                    sub_ledger_snap = self._load_list_data("sub_rule_ledger")
                    sf_ledger_snap = self._load_list_data("sub_field_ledger")
                    var_ledger_snap = self._load_list_data("sub_variety_ledger")
                    reviewed_map = self._load_dict_data("sub_prerule_reviewed")
        else:
            with self._data_lock:
                sf_ledger_snap = self._load_list_data("sub_field_ledger")
                var_ledger_snap = self._load_list_data("sub_variety_ledger")
                reviewed_map = self._load_dict_data("sub_prerule_reviewed")

        already_in_ledger = any(
            isinstance(x, dict)
            and int(x.get("sub_id") or 0) == sub_id
            and int(x.get("season") or 0) == season
            for x in sub_ledger_snap
        )
        already_reviewed = review_key in reviewed_map
        already_field_reviewed = (
            field_review_key in reviewed_map
            or any(isinstance(x, dict) and int(x.get("sub_id") or 0) == sub_id for x in sf_ledger_snap)
        )
        already_variety_rolled_back = any(
            isinstance(x, dict)
            and int(x.get("sub_id") or 0) == sub_id
            and x.get("status") == "rolled_back"
            for x in var_ledger_snap
        )
        already_variety_declined = variety_declined_key in reviewed_map

        # 准备综艺排除词候选（尊重用户手动撤回及大模型明确跳过决定，绝不反复重写）
        variety_exclude_applied = False
        variety_allows_plus = False
        variety_plus_dynamic = _EVENT_RESOURCE_SUBMIT is not None
        candidate_variety_ex = ""
        default_sub_params = self._get_default_subscribe_params()
        default_ex = str(default_sub_params.get("exclude") or "").strip()
        can_variety_ex = bool(
            active_cfg.enable_variety_guard
            and is_variety
            and not is_full_or_non_tv_wash_subscription(sub)
            and not str(sub.get("exclude") or "").strip()
            and not already_variety_rolled_back
            and not already_variety_declined
        )
        if can_variety_ex:
            if variety_plus_dynamic:
                variety_allows_plus = True
            else:
                s0_eps = self._get_tmdb_episodes_cached(tid, 0)
                variety_allows_plus = has_scrapable_variety_plus_specials(s0_eps, season_number=season)
            default_ex = self._get_default_subscribe_exclude() or default_ex
            candidate_variety_ex = build_variety_exclude_for_show(
                cn_title=cn_title,
                en_title=en_title,
                existing_default_exclude=default_ex,
                allow_plus=variety_allows_plus,
                extra_learned_tokens=self._get_active_learned_tokens(),
            )

        if active_cfg.enable_subscribe_prerule:
            effective_total_ep = max(int(sub.get("total_episode") or 0), int(season_info.episode_count or 0))
            if season == 1 and effective_total_ep >= 20:
                s1_eps = self._get_tmdb_episodes_cached(tid, 1)
                if s1_eps:
                    cour_est = estimate_cour_episode_offset(
                        s1_eps,
                        target_season=1,
                        declared_season=None,
                        torrent_year=datetime.now(_resolve_host_tz()).year,
                    )
            reg_files = self._collect_regression_filenames(exclude_tmdb_id=tid, exclude_title=cn_title, limit=200)
            template_rules = [
                r
                for r in build_subscription_pre_rules(
                    cn_title=cn_title,
                    en_title=en_title,
                    target_season=season,
                    season_air_year=season_info.air_year,
                    season_name=season_info.name,
                    cour_estimate=cour_est,
                    existing_rules=existing_snap,
                    regression_filenames=reg_files,
                    simulator=self._simulate_mp_rule,
                )
                if r not in rejected_snap
            ]

        can_smart_fields = bool(
            active_cfg.enable_smart_sub_rules
            and active_cfg.enable_pt_probe_for_llm
            and not is_full_or_non_tv_wash_subscription(sub)
            and (not str(sub.get("resolution") or "").strip() or not str(sub.get("effect") or "").strip())
            and not already_field_reviewed
        )
        needs_rule_plan = bool(
            active_cfg.enable_subscribe_prerule
            and not already_in_ledger
            and not already_reviewed
            and (bool(template_rules) or season >= 2 or cour_est is not None)
        )
        needs_llm_call = bool(
            active_cfg.enable_llm
            and not self._stop_event.is_set()
            and (needs_rule_plan or can_smart_fields or can_variety_ex)
        )

        pt_items: List[Dict[str, Any]] = []
        pt_probed_ok = False
        pt_summary: Optional[Dict[str, Any]] = None
        if needs_llm_call and active_cfg.enable_pt_probe_for_llm:
            pt_items, pt_probed_ok = self._probe_pt_torrents_cached(
                tmdb_id=int(tid),
                media_type="tv",
                season=season,
                sites=sub.get("sites"),
            )
            if pt_probed_ok:
                pt_summary = summarize_pt_torrents(pt_items, target_season=season)

        # 若仅为了智能清晰度预填触发查站，且查站失败或目标季尚无有种资源，则不必浪费大模型调用
        if needs_llm_call and not needs_rule_plan and not can_variety_ex:
            if not pt_probed_ok or pt_summary is None or int(pt_summary.get("seeded_total") or 0) <= 0:
                needs_llm_call = False

        plan: Optional[SubPreRulePlan] = None
        llm_planned_items: Optional[List[Tuple[str, Sequence[str]]]] = None
        llm_declined_cleanly = False
        if needs_llm_call:
            try:
                sys_p, user_p = build_subscription_prerule_prompt(
                    cn_title=cn_title,
                    en_title=en_title,
                    tmdb_id=int(tid),
                    target_season=season,
                    tmdb_seasons=seasons,
                    cour_estimate=cour_est,
                    template_candidates=template_rules,
                    existing_rules=existing_snap,
                    rejected_rules=sorted(rejected_snap),
                    media_type="tv",
                    pt_summary=pt_summary,
                    is_variety=is_variety,
                    candidate_variety_exclude=candidate_variety_ex,
                    variety_plus_dynamic=variety_plus_dynamic,
                    current_sub_fields=sub,
                    allow_smart_sub_fields=bool(
                        can_smart_fields and pt_probed_ok and pt_summary is not None and int(pt_summary.get("seeded_total") or 0) > 0
                    ),
                )
                raw_plan = self._call_llm_sync(sys_p, user_p, active_cfg, tool_runtime=self._build_tool_runtime())
                parsed_plan = parse_subscription_prerule_response(raw_plan)
                if parsed_plan.parsed_ok:
                    plan = parsed_plan
                    if needs_rule_plan:
                        llm_planned_items = [(item.rule, item.positive_samples) for item in parsed_plan.rules]
                        if not llm_planned_items:
                            llm_declined_cleanly = True
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[LibraryGuard] 订阅预配调用大模型失败，回退规则模板: {sanitize_secret_text(str(exc))}")

        should_mark_field_reviewed = bool(
            plan is not None
            and can_smart_fields
            and pt_probed_ok
            and pt_summary is not None
            and int(pt_summary.get("seeded_total") or 0) > 0
        )
        should_mark_variety_declined = bool(
            plan is not None and can_variety_ex and plan.apply_variety_exclude is False
        )
        if llm_declined_cleanly or should_mark_field_reviewed or should_mark_variety_declined:
            with self._data_lock:
                cur_rev = self._load_dict_data("sub_prerule_reviewed")
                now_s = _now_str()
                if llm_declined_cleanly:
                    cur_rev[review_key] = now_s
                if should_mark_field_reviewed:
                    cur_rev[field_review_key] = now_s
                if should_mark_variety_declined:
                    cur_rev[variety_declined_key] = now_s
                if len(cur_rev) > _MAX_RULE_HISTORY:
                    cur_rev = dict(sorted(cur_rev.items(), key=lambda kv: str(kv[1]), reverse=True)[:_MAX_RULE_HISTORY])
                self.save_data("sub_prerule_reviewed", cur_rev)

        # A) 综艺订阅非正片排除词（大模型可审阅微调或决定跳过；大模型未开启或失败时回退确定性模板）
        if can_variety_ex and candidate_variety_ex:
            chosen_variety_ex: Optional[str] = candidate_variety_ex
            if plan is not None:
                if plan.apply_variety_exclude is False:
                    chosen_variety_ex = None
                elif plan.set_exclude:
                    seeded_mains = [
                        f"{x.get('title') or ''} {x.get('subtitle') or ''}".strip()
                        for x in pt_items
                        if int(x.get("seeders") or 0) > 0
                        and not classify_variety_extra_tag(
                            f"{x.get('title') or ''} {x.get('subtitle') or ''}",
                            show_titles=[cn_title, en_title],
                        )
                    ]
                    ok_ex, _err_ex = validate_safe_exclude_regex(
                        plan.set_exclude,
                        show_titles=[cn_title, en_title],
                        seeded_main_titles=seeded_mains,
                    )
                    if ok_ex and not (
                        variety_plus_dynamic
                        and ("加更" in plan.set_exclude or re.search(r"(?<![A-Za-z0-9])Plus(?![A-Za-z0-9])", plan.set_exclude, re.IGNORECASE))
                    ):
                        merged_ex = plan.set_exclude
                        if default_ex and default_ex not in merged_ex:
                            cand_merged = f"{_wrap_regex_branch(default_ex)}|{_wrap_regex_branch(merged_ex)}"
                            ok_m, _err_m = validate_safe_exclude_regex(
                                cand_merged,
                                show_titles=[cn_title, en_title],
                                seeded_main_titles=seeded_mains,
                            )
                            if ok_m:
                                merged_ex = cand_merged
                        chosen_variety_ex = merged_ex

            if chosen_variety_ex and self._update_subscribe_exclude(
                sub_id,
                chosen_variety_ex,
                expected_current="",
                check_expected=True,
            ):
                variety_exclude_applied = True
                with self._data_lock:
                    v_ledger = self._load_list_data("sub_variety_ledger")
                    v_rec = {
                        "sub_id": sub_id,
                        "title": cn_title,
                        "season": season,
                        "tmdb_id": tid,
                        "allow_plus": variety_allows_plus,
                        "plus_mode": "dynamic" if variety_plus_dynamic else ("allow" if variety_allows_plus else "exclude"),
                        "previous_exclude": "",
                        "applied_exclude": chosen_variety_ex,
                        "planned_by": "llm" if plan is not None else "template",
                        "updated_at": _now_str(),
                        "status": "applied",
                    }
                    v_ledger = [x for x in v_ledger if int(x.get("sub_id") or 0) != sub_id]
                    v_ledger.insert(0, v_rec)
                    self.save_data("sub_variety_ledger", v_ledger[:_MAX_RULE_HISTORY])

        # A2) 智能清晰度/特效预填（仅针对当前为空的字段，且必须有目标季站内真实做种佐证）
        field_updates_applied: Dict[str, Optional[str]] = {}
        if (
            can_smart_fields
            and plan is not None
            and pt_probed_ok
            and pt_summary is not None
            and int(pt_summary.get("seeded_total") or 0) > 0
        ):
            proposed_sf: Dict[str, Any] = {}
            if plan.set_resolution:
                proposed_sf["resolution"] = plan.set_resolution
            if plan.set_effect:
                proposed_sf["effect"] = plan.set_effect
            if proposed_sf:
                validated_sf, _rej = validate_sub_field_updates(
                    sub,
                    set_fields=proposed_sf,
                    pt_summary=pt_summary,
                    pt_items=pt_items,
                    show_titles=[cn_title, en_title],
                    is_variety=is_variety,
                    mode="preprovision",
                    default_params=default_sub_params,
                    target_season=season,
                )
                if validated_sf:
                    prev_fields = {k: "" for k in validated_sf}
                    if self._update_subscription_fields(
                        sub_id,
                        validated_sf,
                        expected_current=prev_fields,
                        check_expected=True,
                    ):
                        field_updates_applied = validated_sf
                        self._record_sub_field_ledger(
                            sub_id=sub_id,
                            title=cn_title,
                            media_type="tv",
                            season=season,
                            tmdb_id=int(tid),
                            source="preprovision",
                            previous_fields=prev_fields,
                            applied_fields=validated_sf,
                            reason=plan.field_reason or "结合站内真实做种情况智能预填",
                        )

        # B) 搜索识别词预配（开启大模型时由大模型规划要写哪些规则，再逐条过 4 层沙箱；未开启或调用异常时回退模板）
        added: List[str] = []
        if active_cfg.enable_subscribe_prerule:
            # 同剧其他季合成负样本：防止大模型自拟规则跨季误伤同一部剧的其他季
            same_show_other_season_files: List[str] = []
            for other_s in seasons:
                if other_s.season_number <= 0 or other_s.season_number == season:
                    continue
                oy = other_s.air_year or 2000
                if cn_title:
                    same_show_other_season_files.append(f"{cn_title}.S{other_s.season_number:02d}E01.{oy}.2160p.mkv")
                if en_title and en_title != cn_title:
                    same_show_other_season_files.append(f"{en_title}.S{other_s.season_number:02d}E01.{oy}.2160p.mkv")
            # 同剧其他季合成负样本必须前置，避免被 verify_custom_identifier_rule 的 [:200] 切片截断
            reg_files_for_llm = same_show_other_season_files + list(reg_files)

            with self._rules_lock:
                existing, is_str_fmt = self._read_custom_identifiers()
                with self._data_lock:
                    rejected_live = set(self._load_rejected_managed_rules_unlocked().keys())

                final_rules: List[str] = []
                if already_in_ledger and active_cfg.enable_llm:
                    # 已有该 (sub_id, season) 记录且启用大模型时不重复机械重写（含已撤回订阅）
                    final_rules = []
                elif llm_planned_items is not None:
                    template_set = set(template_rules)
                    for r_txt, p_samples in llm_planned_items:
                        if not r_txt or r_txt in rejected_live or r_txt in final_rules:
                            continue
                        if r_txt in template_set:
                            # 模板规则已通过 build_subscription_pre_rules 四层校验，再核验当前不重复即可
                            if r_txt not in existing:
                                final_rules.append(r_txt)
                            continue
                        # 大模型自拟规则：强制年份锁定 + 严禁无 TMDB 精确依据的集数偏移 + 完整四层校验（含同剧他季负样本）
                        has_offset_op = ">>" in r_txt
                        if has_offset_op:
                            if cour_est is None or cour_est.confidence != "exact" or cour_est.offset <= 0:
                                continue
                            exp_off = cour_est.offset
                        else:
                            exp_off = 0
                        allowed_years: Set[int] = set()
                        if season_info.air_year is not None:
                            allowed_years.add(int(season_info.air_year))
                        if has_offset_op and cour_est is not None and cour_est.cour_year is not None:
                            allowed_years.add(int(cour_est.cour_year))
                        lhs = r_txt.split("=>", 1)[0]
                        if allowed_years and not any(str(y) in lhs for y in allowed_years):
                            continue
                        pos_tuples: List[Tuple[str, Optional[int], Optional[int]]] = []
                        for ps in p_samples[:2]:
                            pos_tuples.append((ps, season, None))
                        if not pos_tuples:
                            continue
                        sb = verify_custom_identifier_rule(
                            r_txt,
                            positive_samples=pos_tuples,
                            expected_offset=exp_off,
                            existing_rules=list(existing) + final_rules,
                            regression_filenames=reg_files_for_llm,
                            simulator=self._simulate_mp_rule,
                        )
                        if sb.passed and sb.normalized_rule not in rejected_live:
                            final_rules.append(sb.normalized_rule)
                elif not already_reviewed:
                    final_rules = [r for r in template_rules if r not in rejected_live]

                if final_rules:
                    updated = list(existing)
                    prefix = f"{MANAGED_SUB_COMMENT_PREFIX} #{sub_id}]"
                    for r in final_rules:
                        updated, comment = append_managed_rule_to_list(
                            updated,
                            r,
                            title=f"{cn_title} S{season:02d}",
                            date_str=_today_str(),
                            comment_prefix=prefix,
                        )
                        if comment:
                            added.append(r)

                    if added:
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
                                "planned_by": "llm" if llm_planned_items is not None else "template",
                            }
                            ledger = [x for x in ledger if int(x.get("sub_id") or 0) != sub_id]
                            ledger.insert(0, rec)
                            self.save_data("sub_rule_ledger", ledger[:_MAX_RULE_HISTORY])

        if not added and not variety_exclude_applied and not field_updates_applied:
            return {"updated": False, "reason": "无需新增预配识别词或订阅条件"}

        if active_cfg.notify:
            note_lines = [f"订阅：{cn_title} S{season:02d}（#{sub_id}）"]
            if added:
                note_lines.append(f"已补充 {len(added)} 条年份锁定搜索识别词：")
                note_lines.extend(f"- {r}" for r in added[:4])
            if variety_exclude_applied:
                if variety_plus_dynamic:
                    note_lines.append("已为该综艺自动补齐非正片排除词（过滤纯享/花絮/先导等；加更/Plus 将在下载提交前按最新 TMDB 特别篇动态判断是否放行）。")
                else:
                    note_lines.append(
                        "已为该综艺自动补齐非正片排除词（过滤纯享/花絮/先导等，已放行 TMDB 可刮削加更）。"
                        if variety_allows_plus
                        else "已为该综艺自动补齐非正片排除词（过滤纯享/加更/花絮/先导等，保留正片）。"
                    )
            if field_updates_applied:
                change_desc = self._format_sub_field_changes(field_updates_applied, {k: "" for k in field_updates_applied})
                note_lines.append(f"已结合站内真实做种情况智能预填：{change_desc}。")
            note_lines.append("如需撤回可在插件详情页按订阅一键还原。")
            self._send_notify("媒体库守护：订阅预配已完成", "\n".join(note_lines))
        return {
            "updated": True,
            "sub_id": sub_id,
            "added": added,
            "variety_exclude_applied": variety_exclude_applied,
            "field_updates": field_updates_applied,
        }

    def preprovision_all_subscriptions(self, *, notify_summary: bool = True) -> Dict[str, Any]:
        """批量巡检所有活跃订阅，补齐搜索阶段识别词、综艺非正片排除词与可选智能清晰度条件。"""
        cfg = self._snapshot_config()
        subs = self._load_active_subscriptions()
        updated_items: List[Dict[str, Any]] = []
        variety_cnt = 0
        field_cnt = 0
        # 批量执行时关闭逐条通知，汇总发一条
        quiet_cfg = GuardConfig(**{**cfg.__dict__, "notify": False})
        for s in subs:
            if self._stop_event.is_set():
                break
            res = self.preprovision_subscription(s, cfg=quiet_cfg)
            if res.get("updated"):
                if res.get("variety_exclude_applied"):
                    variety_cnt += 1
                if res.get("field_updates"):
                    field_cnt += 1
                updated_items.append(
                    {
                        "sub_id": s.get("id"),
                        "title": s.get("name"),
                        "season": s.get("season"),
                        "added": res.get("added") or [],
                        "variety_exclude_applied": bool(res.get("variety_exclude_applied")),
                        "field_updates": res.get("field_updates") or {},
                    }
                )

        extras: List[str] = []
        if variety_cnt:
            extras.append(f"{variety_cnt} 条综艺防非正片过滤")
        if field_cnt:
            extras.append(f"{field_cnt} 条智能清晰度预填")
        msg = (
            f"订阅预配检查完成：共检查 {len(subs)} 条订阅，本次更新 {len(updated_items)} 条"
            + (f"（含 {'、'.join(extras)}）" if extras else "")
            + "。"
        )
        if notify_summary and cfg.notify and updated_items:
            lines = [msg]
            for it in updated_items[:8]:
                tags: List[str] = []
                if it.get("added"):
                    tags.append(f"新增识别词 {len(it['added'])} 条")
                if it.get("variety_exclude_applied"):
                    tags.append("已加综艺非正片过滤")
                if it.get("field_updates"):
                    tags.append("已智能预填清晰度")
                s_num = parse_season_number(it.get("season"))
                s_tag = f" S{s_num:02d}" if s_num else ""
                lines.append(f"- {it['title']}{s_tag}（{'，'.join(tags)}）")
            self._send_notify("媒体库守护：订阅预配完成", "\n".join(lines))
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
                # 综艺大模型精确放行绝不豁免跨季同路径覆写检查
                if reason_code == "cross_year_same_season" and allowed_rc.startswith("llm_variety_"):
                    continue
                # 绝不盲目绕过集数越界与常规综艺拦截；仅当大模型明确放行且精确匹配单文件路径时放行
                if reason_code == "episode_out_of_range" and allowed_rc != "episode_out_of_range":
                    continue
                if reason_code == "variety_extra_in_main_season":
                    if path_cand == norm and allowed_rc in ("llm_variety_allow", "llm_variety_ep"):
                        return True
                    continue
                if reason_code in ("variety_date_episode_mismatch", "variety_part_split_mismatch"):
                    if path_cand == norm and allowed_rc == "llm_variety_allow":
                        return True
                    continue
                return True
        return False

    def _mark_recently_intercepted(self, src_path: str) -> None:
        norm = str(src_path or "").replace("\\", "/").rstrip("/")
        if not norm:
            return
        now = time.monotonic()
        with self._heal_lock:
            for k in [k for k, exp in self._recent_intercepted_paths.items() if exp <= now]:
                self._recent_intercepted_paths.pop(k, None)
            self._recent_intercepted_paths[norm] = now + _INTERCEPT_DEDUP_TTL

    def _is_recently_intercepted(self, src_path: str) -> bool:
        norm = str(src_path or "").replace("\\", "/").rstrip("/")
        if not norm:
            return False
        now = time.monotonic()
        with self._heal_lock:
            exp = self._recent_intercepted_paths.get(norm)
            return exp is not None and now < exp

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
        meta_part = str(_field_of(meta, "part") or "").strip()
        raw_applied = _field_of(meta, "apply_words") or ()
        applied_words = tuple(str(w) for w in raw_applied if str(w or "").strip()) if isinstance(raw_applied, (list, tuple)) else ()

        tmdb_seasons = self._get_tmdb_seasons_cached(tmdb_id)
        if not tmdb_seasons:
            return

        target_path_hint = str(_field_of(data, "target_path") or "").strip()
        is_variety = bool(
            cfg.enable_variety_guard
            and self._is_variety_tmdb_cached(tmdb_id, mediainfo=mediainfo, dest_hint=target_path_hint)
        )
        show_titles = [
            str(t).strip()
            for t in (
                _field_of(mediainfo, "title"),
                _field_of(mediainfo, "original_title"),
                _field_of(mediainfo, "en_title"),
            )
            if str(t or "").strip()
        ]
        season_eps: List[TmdbEpisodeInfo] = (
            self._get_tmdb_episodes_cached(tmdb_id, meta_season)
            if (is_variety and meta_season is not None and meta_season > 0)
            else []
        )

        learned_tokens = self._get_active_learned_tokens() if is_variety else ()
        decision = evaluate_transfer_intercept(
            src_path=src_path,
            meta_season=meta_season,
            meta_begin_episode=meta_ep1,
            meta_end_episode=meta_ep2,
            tmdb_seasons=tmdb_seasons,
            applied_words=applied_words,
            is_variety=is_variety,
            show_titles=show_titles,
            tmdb_season_episodes=season_eps,
            meta_part=meta_part,
            extra_learned_tokens=learned_tokens,
        )
        if not decision.should_cancel:
            return

        if self._is_self_heal_allowed(src_path, meta_season, decision.reason_code):
            return

        data.cancel = True
        data.source = self.__class__.__name__
        data.reason = decision.summary
        self._mark_recently_intercepted(src_path)

        # 若该文件刚执行过自愈重整仍触发拦截（例如新写入识别词或 epformat 未生效），保持阻断且不再循环调用自愈
        if self._is_path_retransferred(src_path):
            return

        title = str(_field_of(mediainfo, "title") or f"TMDB:{tmdb_id}").strip()
        src_dir = os.path.dirname(src_path.replace("\\", "/")) or src_path
        dedup_suffix = ""
        if decision.reason_code == "variety_extra_in_main_season":
            ex_tag = str(decision.details.get("extra_tag") or "")
            dedup_suffix = ":plus" if ex_tag in ("加更", "Plus") else ":other"
        dedup_key = f"ti:{tmdb_id}:{src_dir}:{decision.reason_code}{dedup_suffix}"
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
                show_titles=show_titles,
                tmdb_id=tmdb_id,
                meta_season=meta_season,
                meta_begin_episode=meta_ep1,
                intercept_reason=decision.summary,
                reason_code=decision.reason_code,
                decision_details=dict(decision.details),
                tmdb_seasons=tmdb_seasons,
                season_episodes=season_eps,
                is_variety=is_variety,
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
        show_titles: Sequence[str] = (),
        tmdb_id: int,
        meta_season: Optional[int],
        meta_begin_episode: Optional[int],
        intercept_reason: str,
        reason_code: str,
        decision_details: Optional[Dict[str, Any]] = None,
        tmdb_seasons: Sequence[TmdbSeasonInfo],
        season_episodes: Sequence[TmdbEpisodeInfo] = (),
        is_variety: bool = False,
        target_storage: Optional[str],
        orig_transfer_type: str,
        cfg: GuardConfig,
    ) -> Dict[str, Any]:
        """异步研判被拦截的整理文件：综艺非正片直接保持阻断，综艺日期/上下集确定性映射重整，其余交由大模型补词或单集重整（绝不删本地文件）。"""
        valid_seasons = {s.season_number for s in tmdb_seasons if s.season_number >= 0}
        safe_mode = orig_transfer_type if orig_transfer_type in ("copy", "link", "softlink") else "copy"
        healed_msg = ""
        heal_status = "blocked"
        batch_total = 1
        eff_show_titles = list(show_titles) if show_titles else ([title] if title else [])

        # 确定性快速路径 V1：综艺非正片混入正片季 ->
        # 若为「加更/Plus」且 TMDB Season 0 有唯一可刮削的对应特别篇，则逐文件二次校验确为加更后改道至 Season 0；其余保持拦截不污染正片目录
        if reason_code == "variety_extra_in_main_season":
            extra_tag_main = str((decision_details or {}).get("extra_tag") or "")
            s0_eps: List[TmdbEpisodeInfo] = (
                self._get_tmdb_episodes_cached(tmdb_id, 0)
                if (extra_tag_main in ("加更", "Plus") and cfg.auto_retransfer_healed)
                else []
            )
            routed_cnt = 0
            if s0_eps and has_scrapable_variety_plus_specials(s0_eps, season_number=meta_season) and meta_season and meta_season > 0:
                seen_paths_v1: Set[str] = set()
                blocked_cnt = 0
                batch_v1 = self._drain_heal_items(dedup_key)
                if not batch_v1 and fileitem is not None:
                    batch_v1 = [(fileitem, src_path)]
                while not self._stop_event.is_set():
                    for q_fi, q_path in batch_v1:
                        if self._stop_event.is_set() or len(seen_paths_v1) >= _MAX_PENDING_HEAL_ITEMS_PER_BATCH:
                            break
                        norm_q = str(q_path or "").replace("\\", "/").rstrip("/")
                        if not norm_q or norm_q in seen_paths_v1:
                            continue
                        seen_paths_v1.add(norm_q)
                        q_base = os.path.basename(norm_q)
                        # 纵深防线：逐文件校验确属「加更/Plus」，绝不把同批次的纯享/花絮改道覆盖 Season 0 真加更
                        q_tag = classify_variety_extra_tag(
                            q_base,
                            show_titles=eff_show_titles,
                            extra_learned_tokens=self._get_active_learned_tokens(),
                        )
                        if q_tag not in ("加更", "Plus"):
                            blocked_cnt += 1
                            continue
                        q_ep_num: Optional[int] = None
                        m_ep_q = re.search(r"(?<![A-Za-z0-9])(?:S\d{1,2})?E(?:P)?(\d{1,3})(?![0-9])", q_base, re.IGNORECASE)
                        if m_ep_q:
                            q_ep_num = int(m_ep_q.group(1))
                        else:
                            m_cn_ep = re.search(r"第\s*(\d{1,3})\s*[期集]", q_base)
                            if m_cn_ep:
                                q_ep_num = int(m_cn_ep.group(1))
                            elif q_path == src_path:
                                q_ep_num = meta_begin_episode
                        s0_match = match_variety_plus_special_episode(
                            q_base,
                            season_number=meta_season,
                            episode_number=q_ep_num,
                            s0_episodes=s0_eps,
                        )
                        if s0_match is not None:
                            ok_s0, _ = self._trigger_safe_retransfer(
                                fileitem=q_fi,
                                src_path=q_path,
                                tmdb_id=tmdb_id,
                                target_season=0,
                                allow_season=0,
                                target_episode=s0_match.episode_number,
                                target_part="",
                                target_storage=target_storage,
                                transfer_type=safe_mode,
                                reason_code=reason_code,
                            )
                            if ok_s0:
                                routed_cnt += 1
                                continue
                        blocked_cnt += 1
                    if len(seen_paths_v1) >= _MAX_PENDING_HEAL_ITEMS_PER_BATCH:
                        self._try_finish_heal_batch(dedup_key, release_dedup=(routed_cnt > 0 and blocked_cnt == 0))
                        break
                    nxt_v1 = self._try_finish_heal_batch(dedup_key, release_dedup=(routed_cnt > 0 and blocked_cnt == 0))
                    if not nxt_v1:
                        break
                    batch_v1 = nxt_v1

                batch_total = max(1, routed_cnt + blocked_cnt)
                if routed_cnt > 0:
                    heal_status = "healed" if blocked_cnt == 0 else "blocked"
                    healed_msg = (
                        f"已将 {routed_cnt}/{batch_total} 个加更文件按 TMDB 特别篇改道入库至 Season 0（{safe_mode}，未删源文件）"
                        + (f"；其余 {blocked_cnt} 个未匹配到唯一特别篇保持拦截" if blocked_cnt else "")
                    )
                else:
                    healed_msg = f"已拦截综艺非正片混入正片季（同批次 {batch_total} 个未匹配到唯一 Season 0 词条，本地文件未删除）"
            else:
                batch_v1_rem = self._drain_heal_items(dedup_key)
                if not batch_v1_rem and fileitem is not None:
                    batch_v1_rem = [(fileitem, src_path)]
                batch_total = max(1, len(batch_v1_rem))
                healed_msg = f"已拦截综艺非正片混入正片季（同批次 {batch_total} 个文件未写入正片目录，本地文件未删除）"

            # 仅当规则完全未能改道任何文件（routed_cnt == 0）时，交由大模型结合 TMDB 正片与 Season 0 列表最终裁决
            if routed_cnt == 0 and heal_status != "healed" and cfg.enable_llm and not self._stop_event.is_set():
                try:
                    s0_all = s0_eps or self._get_tmdb_episodes_cached(tmdb_id, 0)
                    sys_v, user_v = build_variety_intercept_prompt(
                        src_path=src_path,
                        title=title,
                        tmdb_id=tmdb_id,
                        meta_season=meta_season,
                        meta_begin_episode=meta_begin_episode,
                        intercept_reason=intercept_reason,
                        reason_code=reason_code,
                        season_episodes=season_episodes,
                        s0_episodes=s0_all,
                    )
                    v_res = parse_variety_intercept_response(
                        self._call_llm_sync(sys_v, user_v, cfg, tool_runtime=self._build_tool_runtime())
                    )
                    if v_res.confidence == "high" and cfg.auto_retransfer_healed and fileitem is not None:
                        s0_ep_nums = {e.episode_number for e in s0_all}
                        if (
                            v_res.verdict == "route_season0"
                            and v_res.target_episode is not None
                            and bool(s0_ep_nums)
                            and v_res.target_episode in s0_ep_nums
                        ):
                            ok_llm, det_llm = self._trigger_safe_retransfer(
                                fileitem=fileitem,
                                src_path=src_path,
                                tmdb_id=tmdb_id,
                                target_season=0,
                                allow_season=0,
                                target_episode=v_res.target_episode,
                                target_part="",
                                target_storage=target_storage,
                                transfer_type=safe_mode,
                                reason_code="llm_variety_s0",
                            )
                            if ok_llm:
                                heal_status = "healed"
                                healed_msg = f"大模型核验为可刮削特别篇/加更，已改道入库至 S00E{v_res.target_episode:02d}（{v_res.reason or safe_mode}）"
                            else:
                                healed_msg = f"大模型建议改道 S00E{v_res.target_episode:02d} 但重整失败：{det_llm}"
                        elif (
                            v_res.verdict == "allow_main_season"
                            and v_res.target_season is not None
                            and v_res.target_season in valid_seasons
                        ):
                            ok_llm, det_llm = self._trigger_safe_retransfer(
                                fileitem=fileitem,
                                src_path=src_path,
                                tmdb_id=tmdb_id,
                                target_season=v_res.target_season,
                                allow_season=v_res.target_season,
                                target_episode=v_res.target_episode,
                                target_part=v_res.target_part,
                                target_storage=target_storage,
                                transfer_type=safe_mode,
                                reason_code="llm_variety_allow",
                            )
                            if ok_llm:
                                heal_status = "healed"
                                healed_msg = f"大模型核验为正片（非误入衍生），已放行并重整入库至第 {v_res.target_season} 季（{v_res.reason or safe_mode}）"
                            else:
                                healed_msg = f"大模型判定为正片但重整失败：{det_llm}"
                        elif (
                            v_res.verdict == "retransfer_episode"
                            and v_res.target_season is not None
                            and v_res.target_season in valid_seasons
                            and v_res.target_episode is not None
                        ):
                            ok_llm, det_llm = self._trigger_safe_retransfer(
                                fileitem=fileitem,
                                src_path=src_path,
                                tmdb_id=tmdb_id,
                                target_season=v_res.target_season,
                                allow_season=v_res.target_season,
                                target_episode=v_res.target_episode,
                                target_part=v_res.target_part,
                                target_storage=target_storage,
                                transfer_type=safe_mode,
                                reason_code="llm_variety_ep",
                            )
                            if ok_llm:
                                heal_status = "healed"
                                healed_msg = (
                                    f"大模型已对齐为 S{v_res.target_season:02d}E{v_res.target_episode:02d}"
                                    f"{(' ' + v_res.target_part) if v_res.target_part else ''} 并重整入库（{v_res.reason or safe_mode}）"
                                )
                            else:
                                healed_msg = f"大模型建议按集重整但提交失败：{det_llm}"
                    elif v_res.verdict == "keep_blocked" and v_res.reason:
                        healed_msg = f"大模型确认属非正片，保持拦截未写入正片目录（{v_res.reason}）"
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[LibraryGuard] 综艺非正片拦截大模型复核失败: {sanitize_secret_text(str(exc))}")
                finally:
                    self._try_finish_heal_batch(dedup_key, release_dedup=(heal_status == "healed"))

            with self._data_lock:
                cur = self._load_list_data("intercepted_transfers")
                for item in cur:
                    if item.get("id") == rec_id:
                        item["heal_status"] = heal_status
                        item["status"] = "healed" if heal_status == "healed" else "blocked"
                        item["heal_note"] = healed_msg
                self.save_data("intercepted_transfers", cur)
            if cfg.notify:
                self._send_notify(
                    "媒体库守护：综艺非正片处理报告",
                    f"综艺：{title}\n原因：{intercept_reason}\n"
                    f"样本：{os.path.basename(src_path.replace(chr(92), '/'))}（同批次 {batch_total} 个）\n"
                    f"处理：{healed_msg}",
                )
            return {"rec_id": rec_id, "heal_status": heal_status, "note": healed_msg}

        # 确定性快速路径 V2：综艺按日期命名或上/下分段策略不符 -> 逐文件精确计算目标集号与 Part，零大模型消耗处理
        if reason_code in ("variety_date_episode_mismatch", "variety_part_split_mismatch"):
            if not cfg.auto_retransfer_healed or meta_season is None or meta_season not in valid_seasons or not season_episodes:
                batch_total = max(1, len(self._drain_heal_items(dedup_key)))
                healed_msg = (
                    f"已拦截综艺集号/分段偏差（未开启自动重整，同批次 {batch_total} 个文件待人工核查）"
                    if not cfg.auto_retransfer_healed
                    else f"已拦截综艺集号/分段偏差（缺少有效 TMDB 分集依据，同批次 {batch_total} 个文件）"
                )
                with self._data_lock:
                    cur = self._load_list_data("intercepted_transfers")
                    for item in cur:
                        if item.get("id") == rec_id:
                            item["heal_status"] = "blocked"
                            item["status"] = "blocked"
                            item["heal_note"] = healed_msg
                    self.save_data("intercepted_transfers", cur)
                if cfg.notify:
                    self._send_notify(
                        "媒体库守护：综艺集号/分段拦截提醒",
                        f"综艺：{title}\n原因：{intercept_reason}\n处理：{healed_msg}",
                    )
                return {"rec_id": rec_id, "heal_status": "blocked", "note": healed_msg}

            seen_paths: Set[str] = set()
            ok_cnt = 0
            attempted = 0
            last_err = ""
            batch = self._drain_heal_items(dedup_key)
            if not batch and fileitem is not None:
                batch = [(fileitem, src_path)]

            def _resolve_variety_item_target(q_path: str) -> Optional[Tuple[int, str]]:
                q_base = os.path.basename(str(q_path or "").replace("\\", "/"))
                q_date = extract_air_date_from_filename(q_base)
                q_part = extract_variety_part_from_filename(q_base)
                if q_part is not None:
                    sp = resolve_variety_split_target(
                        part_hint=q_part,
                        file_date=q_date,
                        tmdb_episodes=season_episodes,
                        meta_begin_episode=None,
                        meta_part="",
                    )
                    if sp is not None:
                        return sp[0], sp[1]
                if q_date is not None:
                    matched = match_variety_episode_by_date(q_date, season_episodes, max_day_diff=1)
                    if matched is not None:
                        return matched.episode_number, ""
                # 回退首条已解析详情（仅当路径与主文件一致）
                if decision_details and q_path == src_path and decision_details.get("target_episode"):
                    return int(decision_details["target_episode"]), str(decision_details.get("target_part") or "")
                return None

            while not self._stop_event.is_set():
                for q_fi, q_path in batch:
                    if self._stop_event.is_set() or len(seen_paths) >= _MAX_PENDING_HEAL_ITEMS_PER_BATCH:
                        break
                    norm_q = str(q_path or "").replace("\\", "/").rstrip("/")
                    if not norm_q or norm_q in seen_paths:
                        continue
                    seen_paths.add(norm_q)
                    resolved = _resolve_variety_item_target(q_path)
                    if resolved is None:
                        continue
                    attempted += 1
                    t_ep, t_part = resolved
                    ok, detail = self._trigger_safe_retransfer(
                        fileitem=q_fi,
                        src_path=q_path,
                        tmdb_id=tmdb_id,
                        target_season=meta_season,
                        allow_season=meta_season,
                        target_episode=t_ep,
                        target_part=t_part,
                        target_storage=target_storage,
                        transfer_type=safe_mode,
                        reason_code=reason_code,
                    )
                    if ok:
                        ok_cnt += 1
                    else:
                        last_err = detail
                if len(seen_paths) >= _MAX_PENDING_HEAL_ITEMS_PER_BATCH:
                    self._try_finish_heal_batch(dedup_key, release_dedup=(ok_cnt > 0))
                    break
                next_batch = self._try_finish_heal_batch(dedup_key, release_dedup=(ok_cnt > 0))
                if not next_batch:
                    break
                batch = next_batch

            batch_total = max(1, attempted)
            if ok_cnt > 0:
                heal_status = "healed"
                healed_msg = f"已按 TMDB 综艺策略自动修正集号/分段并重整 {ok_cnt}/{batch_total} 个文件（{safe_mode}，未删源文件）"
            else:
                healed_msg = f"尝试按 TMDB 综艺策略重整失败：{last_err or '未匹配到明确目标集号'}"
                if cfg.enable_llm and fileitem is not None and not self._stop_event.is_set():
                    try:
                        sys_v2, user_v2 = build_variety_intercept_prompt(
                            src_path=src_path,
                            title=title,
                            tmdb_id=tmdb_id,
                            meta_season=meta_season,
                            meta_begin_episode=meta_begin_episode,
                            intercept_reason=intercept_reason,
                            reason_code=reason_code,
                            season_episodes=season_episodes,
                            s0_episodes=self._get_tmdb_episodes_cached(tmdb_id, 0),
                        )
                        v2_res = parse_variety_intercept_response(
                            self._call_llm_sync(sys_v2, user_v2, cfg, tool_runtime=self._build_tool_runtime())
                        )
                        v2_can_run = (
                            v2_res.confidence == "high"
                            and v2_res.target_season is not None
                            and v2_res.target_season in valid_seasons
                            and (
                                (v2_res.verdict == "retransfer_episode" and v2_res.target_episode is not None)
                                or v2_res.verdict == "allow_main_season"
                            )
                        )
                        if v2_can_run:
                            v2_rc = "llm_variety_allow" if v2_res.verdict == "allow_main_season" else "llm_variety_ep"
                            ok_v2, det_v2 = self._trigger_safe_retransfer(
                                fileitem=fileitem,
                                src_path=src_path,
                                tmdb_id=tmdb_id,
                                target_season=v2_res.target_season,
                                allow_season=v2_res.target_season,
                                target_episode=v2_res.target_episode,
                                target_part=v2_res.target_part,
                                target_storage=target_storage,
                                transfer_type=safe_mode,
                                reason_code=v2_rc,
                            )
                            if ok_v2:
                                heal_status = "healed"
                                healed_msg = f"大模型已解析综艺集号/分段并重整入库（{v2_res.reason or safe_mode}）"
                                self._try_finish_heal_batch(dedup_key, release_dedup=True)
                            else:
                                healed_msg = f"大模型解析完成但重整失败：{det_v2}"
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(f"[LibraryGuard] 综艺日期/分段拦截大模型复核失败: {sanitize_secret_text(str(exc))}")

            with self._data_lock:
                cur = self._load_list_data("intercepted_transfers")
                for item in cur:
                    if item.get("id") == rec_id:
                        item["heal_status"] = heal_status
                        item["status"] = "healed" if heal_status == "healed" else "blocked"
                        item["heal_note"] = healed_msg
                self.save_data("intercepted_transfers", cur)
            if cfg.notify:
                self._send_notify(
                    "媒体库守护：综艺集号/分段自动对齐报告",
                    f"综艺：{title} S{meta_season:02d}\n原因：{intercept_reason}\n"
                    f"样本：{os.path.basename(src_path.replace(chr(92), '/'))}（同批次 {batch_total} 个）\n"
                    f"结果：{healed_msg}",
                )
            return {"rec_id": rec_id, "heal_status": heal_status, "note": healed_msg}

        src_year = parse_year_from_media_path(src_path, skip_multi_season_parent=True)
        cour_est: Optional[CourOffsetEstimate] = None
        if reason_code == "season_not_in_tmdb":
            s1_eps = self._get_tmdb_episodes_cached(tmdb_id, 1)
            if s1_eps:
                cour_est = estimate_cour_episode_offset(
                    s1_eps,
                    target_season=1,
                    declared_season=meta_season,
                    torrent_year=src_year,
                )

        variety_hint: Optional[Dict[str, Any]] = None
        if is_variety and season_episodes:
            pilot = detect_variety_pilot_offset(season_episodes)
            if pilot is not None:
                variety_hint = {"pilot_offset": pilot[0], "note": pilot[1]}

        managed_rule_impacts: List[Dict[str, Any]] = []
        verdict = DownloadVerdict(verdict="uncertain", confidence="low", reason=intercept_reason)
        if cfg.enable_llm:
            managed_rule_impacts = self._inspect_managed_rule_impacts(src_path)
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
                    is_variety=is_variety,
                    variety_hint=variety_hint,
                    managed_rule_impacts=managed_rule_impacts,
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

        # 路径 0：大模型判定插件托管识别词误伤 -> 精准撤回肇事规则并加入防重写名单，按撤回后的正确季号安全重整
        matched_rule_set = {str(x.get("rule") or "").strip() for x in managed_rule_impacts if x.get("rule")}
        valid_rb_rules = [r for r in verdict.rollback_rules if r in matched_rule_set]
        if (
            verdict.verdict == "rollback_managed_rule"
            and verdict.confidence == "high"
            and valid_rb_rules
        ):
            removed_rules = self._rollback_managed_rules(
                valid_rb_rules,
                by="llm",
                reason=verdict.reason or intercept_reason,
            )
            if removed_rules:
                heal_status = "rule_rolled_back"
                healed_msg = (
                    f"大模型判定预配识别词误伤，已自动撤回 {len(removed_rules)} 条并加入防重写名单"
                    + (f"（{verdict.reason}）" if verdict.reason else "")
                )
                re_season = verdict.target_season
                if re_season is None:
                    for imp in managed_rule_impacts:
                        if imp.get("rule") in removed_rules and isinstance(imp.get("without_rule_season"), int):
                            re_season = int(imp["without_rule_season"])
                            break
                if cfg.auto_retransfer_healed and re_season is not None and re_season in valid_seasons:
                    ok_cnt, batch_total, last_err = _retransfer_batch_until_empty(
                        manual_season=None,
                        allow_season=re_season,
                    )
                    if ok_cnt > 0:
                        heal_status = "healed"
                        healed_msg += f"；已重新整理 {ok_cnt}/{batch_total} 个文件（{safe_mode}）"
                    else:
                        healed_msg += f"；自动重整未触发：{last_err}"
                else:
                    batch_total = max(1, len(self._drain_heal_items(dedup_key)))
            else:
                batch_total = max(1, len(self._drain_heal_items(dedup_key)))

        # 路径 1：单集/少数文件拼写错标（如 S05E11 / S05E13）-> 批量按正确季号重整，不污染全局识别词
        elif (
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
        target_episode: Optional[int] = None,
        target_part: str = "",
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
        # 综艺日期/分段重整由 EpisodeFormat 精确改写集号与 Part，绝不注册进 _self_heal_allowlist，
        # 避免绕过 TransferOverwriteCheck 的画质降级与分段防覆盖护栏
        if not str(reason_code or "").startswith("variety_"):
            self._register_self_heal_allow(src_path, effective_allow, reason_code=reason_code)
        self._mark_path_retransferred(src_path)
        try:
            from app.chain.transfer import TransferChain
            from app.schemas.types import MediaSource, MediaType

            epformat = None
            needs_epformat = target_episode is not None or bool(str(target_part or "").strip())
            if needs_epformat:
                try:
                    from app.schemas.transfer import EpisodeFormat

                    epformat = EpisodeFormat(
                        detail=str(int(target_episode)) if target_episode is not None else None,
                        part=str(target_part or "").strip() or None,
                    )
                except ImportError:
                    self._unmark_path_retransferred(src_path)
                    return False, "当前宿主版本不支持 EpisodeFormat 精确集号/分段重整"

            kwargs: Dict[str, Any] = {
                "fileitem": fileitem,
                "target_storage": target_storage,
                "target_path": None,
                "media_source": MediaSource.TMDB,
                "media_id": str(tmdb_id),
                "mtype": MediaType.TV,
                "season": target_season,
                "transfer_type": transfer_type,
                "background": True,
            }
            if epformat is not None:
                kwargs["epformat"] = epformat

            ok, res = TransferChain().manual_transfer(**kwargs)
            if not ok:
                self._unmark_path_retransferred(src_path)
            return bool(ok), str(res or "")
        except Exception as exc:  # noqa: BLE001
            self._unmark_path_retransferred(src_path)
            return False, sanitize_secret_text(str(exc))

    # ------------------------------------------------------------------
    # 模块 C：同路径覆写前同步裁判（TransferOverwriteCheck）
    # ------------------------------------------------------------------

    def _invalidate_full_wash_floor_cache(self) -> None:
        with self._guard_cache_lock:
            self._full_wash_floor_gen += 1
            self._full_wash_floor_cache = None

    @_register_optional_event(_EVENT_SUBSCRIBE_MODIFIED)
    def handle_subscribe_modified_cache_invalidate(self, event: Event) -> None:
        """订阅变更时仅刷新只读内存缓存，不回写任何订阅字段。"""
        self._invalidate_full_wash_floor_cache()

    @_register_optional_event(_EVENT_SUBSCRIBE_DELETED)
    def handle_subscribe_deleted_cache_invalidate(self, event: Event) -> None:
        self._invalidate_full_wash_floor_cache()

    @_register_optional_event(_EVENT_SUBSCRIBE_COMPLETE)
    def handle_subscribe_complete_cache_invalidate(self, event: Event) -> None:
        self._invalidate_full_wash_floor_cache()

    def _get_full_wash_floor_snapshot(
        self,
    ) -> Tuple[Dict[Tuple[int, int], Tuple[int, Optional[int], int]], Dict[int, Set[int]]]:
        """
        只读读取活跃全集洗版剧集订阅的单集最低优先级门槛与活跃剧集季集合（30 秒缓存 + 代次防 TOCTOU + 10 秒异常冷却）：
          返回 (floors_by_tid_season, active_tv_seasons_by_tid)
          其中 floors_by_tid_season[(tid, season)] = (episode_floor, current_priority, target_episodes_count)。
        """
        now = time.monotonic()
        with self._guard_cache_lock:
            if self._full_wash_floor_cache is not None and now < self._full_wash_floor_cache[0]:
                return self._full_wash_floor_cache[1], self._full_wash_floor_cache[2]
            load_gen = self._full_wash_floor_gen

        floors: Dict[Tuple[int, int], Tuple[int, Optional[int], int]] = {}
        active_seasons: Dict[int, Set[int]] = {}
        try:
            oper = _get_subscribe_oper()
            subs = oper.list() or []
            for sub in subs:
                mtype = normalize_media_type(_field_of(sub, "type"))
                if mtype != "tv":
                    continue
                state = str(_field_of(sub, "state") or "").strip().upper()
                # 排除已暂停/停止/待定（S/P 等非活跃状态），兼容单测精简对象未填 state 的情况
                if state and state not in ("R", "N"):
                    continue
                tid = extract_tmdb_id_from_record(
                    {
                        "tmdb_id": _field_of(sub, "tmdbid"),
                        "media_source": _field_of(sub, "media_source"),
                        "media_id": _field_of(sub, "media_id"),
                    }
                )
                season = parse_season_number(_field_of(sub, "season"))
                if tid is None or season is None or season <= 0:
                    continue
                active_seasons.setdefault(int(tid), set()).add(int(season))
                if not _field_of(sub, "best_version") or not _field_of(sub, "best_version_full"):
                    continue
                raw_tot = _field_of(sub, "total_episode")
                raw_start = _field_of(sub, "start_episode")
                floor = compute_episode_priority_floor(
                    _field_of(sub, "episode_priority"),
                    total_episode=raw_tot,
                    start_episode=raw_start,
                )
                if floor is None or floor <= 0:
                    continue
                try:
                    tot_i = int(raw_tot or 0)
                    start_i = int(raw_start or 1)
                    if start_i <= 0:
                        start_i = 1
                    target_cnt = max(1, tot_i - start_i + 1)
                except (TypeError, ValueError, OverflowError):
                    target_cnt = 1
                cur_pri_raw = _field_of(sub, "current_priority")
                try:
                    cur_pri = int(cur_pri_raw) if (cur_pri_raw is not None and not isinstance(cur_pri_raw, bool)) else None
                except (TypeError, ValueError, OverflowError):
                    cur_pri = None
                prev = floors.get((int(tid), int(season)))
                if prev is None or floor > prev[0]:
                    floors[(int(tid), int(season))] = (floor, cur_pri, target_cnt)
        except Exception:  # noqa: BLE001
            # 短暂 10 秒异常冷却，避免单轮 ResourceSelection 对 100+ 候选重复同步打爆故障数据库
            with self._guard_cache_lock:
                if self._full_wash_floor_gen == load_gen:
                    self._full_wash_floor_cache = (time.monotonic() + 10.0, {}, {})
            return {}, {}

        with self._guard_cache_lock:
            if self._full_wash_floor_gen == load_gen:
                self._full_wash_floor_cache = (time.monotonic() + 30.0, floors, active_seasons)
        return floors, active_seasons

    def _lookup_full_wash_floor_from_snapshot(
        self,
        floors: Dict[Tuple[int, int], Tuple[int, Optional[int], int]],
        active_seasons: Dict[int, Set[int]],
        tmdb_id: Optional[int],
        season: Optional[int],
        *,
        hint_text: str = "",
    ) -> Optional[Tuple[int, Optional[int], int, Optional[int]]]:
        """从内存快照中查出 (episode_floor, current_priority, target_episodes_count, resolved_season)。"""
        if tmdb_id is None or not floors:
            return None
        if season is not None and season <= 0:
            return None
        if hint_text and _RE_RECUT_MULTI_SEASON.search(hint_text):
            return None
        eff_s = season if season is not None else _infer_single_season_from_text(hint_text)
        if eff_s is not None:
            if eff_s <= 0:
                return None
            hit = floors.get((int(tmdb_id), int(eff_s)))
            return (hit[0], hit[1], hit[2], int(eff_s)) if hit is not None else None
        # 无季号时仅当该剧唯一活跃剧集订阅恰好是该全集洗版季才回退，避免 S02 错套 S01 门槛
        tid_seasons = active_seasons.get(int(tmdb_id)) or set()
        if len(tid_seasons) == 1:
            only_s = next(iter(tid_seasons))
            hit = floors.get((int(tmdb_id), int(only_s)))
            return (hit[0], hit[1], hit[2], int(only_s)) if hit is not None else None
        return None

    def _get_equivalent_storage_keys(self, storage: Optional[str]) -> List[str]:
        raw = str(storage or "").strip()
        if not raw:
            return []
        now = time.monotonic()
        with self._guard_cache_lock:
            cached = self._storage_alias_cache
        if cached is not None and now < cached[0]:
            storages_cfg, host_aliases = cached[1], cached[2]
        else:
            storages_cfg: List[Any] = []
            cfg_ok = False
            try:
                sys_cfg = _get_system_config_oper().get(getattr(SystemConfigKey, "Storages", "Storages"))
                if isinstance(sys_cfg, list):
                    storages_cfg = sys_cfg
                    cfg_ok = True
            except Exception:  # noqa: BLE001
                pass
            host_aliases: Dict[str, str] = {}
            alias_ok = False
            try:
                from app.application.storage import StorageHelper

                refs = StorageHelper.get_storage_references() or {}
                if isinstance(refs, dict):
                    alias_ok = True
                    for rk, ik in refs.items():
                        rks = str(rk or "").strip()
                        iks = str(ik or "").strip()
                        if rks and iks and rks.lower() != iks.lower():
                            host_aliases[rks] = iks
            except Exception:  # noqa: BLE001
                pass
            ttl = 300.0 if (cfg_ok or alias_ok) else 15.0
            with self._guard_cache_lock:
                self._storage_alias_cache = (time.monotonic() + ttl, storages_cfg, host_aliases)
        return resolve_equivalent_storage_keys(raw, storage_configs=storages_cfg, host_aliases=host_aliases)

    def _lookup_existing_transfer_by_dest(
        self,
        dest_path: str,
        *,
        storage: Optional[str] = None,
        title_hint: str = "",
    ) -> Optional[Dict[str, Any]]:
        """
        按目标路径查询最近一条成功整理记录：
          1. 自动展开同一存储的等价键（如 `storage-8e30...` ↔ `u115`），避免实例 ID 与类型名混用漏查；
          2. 若任一等价键最新记录为失败拦截（status=False，可能遮挡同路径更早的成功高画质记录），
             逐级回溯公开 get_by / get_by_title 接口恢复真正的最新成功记录，防止二次覆盖穿透。
        """
        try:
            oper = _get_transfer_history_oper()
            storage_keys = self._get_equivalent_storage_keys(storage)
            allowed_storages_l = {k.lower() for k in storage_keys}

            success_rows: List[Dict[str, Any]] = []
            failed_rows: List[Dict[str, Any]] = []
            dropped_seed_titles: List[str] = []
            seen_row_keys: Set[Tuple[int, str, str]] = set()

            def _accept_row(raw_row: Any, *, enforce_storage: bool = False) -> bool:
                if raw_row is None:
                    return False
                norm = self._normalize_transfer_row(raw_row)
                if str(norm.get("dest") or "").strip() != dest_path:
                    return False
                if enforce_storage and allowed_storages_l:
                    row_st = str(norm.get("dest_storage") or "").strip().lower()
                    if row_st and row_st not in allowed_storages_l:
                        t_drop = str(norm.get("title") or "").strip()
                        if t_drop:
                            dropped_seed_titles.append(t_drop)
                        return False
                r_key = (int(norm.get("id") or 0), str(norm.get("date") or ""), str(norm.get("src") or ""))
                if r_key in seen_row_keys:
                    return False
                seen_row_keys.add(r_key)
                if norm.get("status") is True:
                    success_rows.append(norm)
                    return True
                failed_rows.append(norm)
                return False

            if storage_keys:
                used_one_arg = False
                for s_key in storage_keys:
                    try:
                        row = oper.get_by_dest(dest_path, storage=s_key)
                    except TypeError:
                        if not used_one_arg:
                            used_one_arg = True
                            row = oper.get_by_dest(dest_path)
                            _accept_row(row, enforce_storage=True)
                        break
                    _accept_row(row, enforce_storage=False)
            else:
                _accept_row(oper.get_by_dest(dest_path), enforce_storage=False)

            # 若任一存储键出现失败记录（可能遮挡了同存储键更早的成功记录）或尚无成功记录且有标题线索，逐级回溯
            if failed_rows or (not success_rows and (title_hint or dropped_seed_titles)):
                # 按失败记录的 (media_source, media_id, mtype) -> (title, year) -> title 逐级查询，
                # 每级先入库筛选，仅当本级未新增成功记录时继续放宽到下一级，避免 [row_fail] 遮蔽后续回退
                recovered_ok = False
                seed_identities: List[Tuple[Any, str, str]] = []
                seed_title_years: List[Tuple[str, str, Optional[str]]] = []
                seed_titles: List[str] = []

                for frow in failed_rows:
                    msrc = frow.get("media_source")
                    mid = str(frow.get("media_id") or "").strip()
                    mt = str(frow.get("type") or "").strip()
                    if msrc and mid and mt:
                        seed_identities.append((msrc, mid, mt))
                    ft = str(frow.get("title") or "").strip()
                    fy = str(frow.get("year") or "").strip()
                    if ft and fy:
                        seed_title_years.append((ft, fy, mt or None))
                    if ft and ft not in seed_titles:
                        seed_titles.append(ft)
                for extra_t in [title_hint, *dropped_seed_titles]:
                    et = str(extra_t or "").strip()
                    if et and et not in seed_titles:
                        seed_titles.append(et)

                if hasattr(oper, "get_by"):
                    for msrc, mid, mt in seed_identities:
                        try:
                            cands = oper.get_by(
                                media_source=msrc,
                                media_id=mid,
                                mtype=mt,
                                dest=dest_path,
                            ) or []
                            for c in cands:
                                if _accept_row(c, enforce_storage=True):
                                    recovered_ok = True
                        except Exception:  # noqa: BLE001
                            pass
                    if not recovered_ok:
                        for ft, fy, mt in seed_title_years:
                            try:
                                cands = oper.get_by(
                                    title=ft,
                                    year=fy,
                                    mtype=mt,
                                    dest=dest_path,
                                ) or []
                                for c in cands:
                                    if _accept_row(c, enforce_storage=True):
                                        recovered_ok = True
                            except Exception:  # noqa: BLE001
                                pass

                if not recovered_ok and hasattr(oper, "get_by_title"):
                    for qt in seed_titles:
                        try:
                            cands = oper.get_by_title(qt) or []
                            for c in cands:
                                _accept_row(c, enforce_storage=True)
                        except Exception:  # noqa: BLE001
                            pass

            if success_rows:
                success_rows.sort(
                    key=lambda r: (
                        int(r.get("id") or 0),
                        str(r.get("date") or ""),
                    ),
                    reverse=True,
                )
                return success_rows[0]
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

        ow_title_hint = str(
            _field_of(_field_of(data, "mediainfo"), "title")
            or _field_of(_field_of(data, "meta"), "name")
            or ""
        ).strip()
        existing = self._lookup_existing_transfer_by_dest(dest_path, storage=target_storage, title_hint=ow_title_hint)
        if not existing or not existing.get("src"):
            return

        existing_src = str(existing.get("src") or "").strip()
        if existing_src == src_path:
            return

        meta_season = parse_season_number(existing.get("seasons"))
        tid = extract_tmdb_id_from_record(existing)
        tmdb_seasons = self._get_tmdb_seasons_cached(tid) if tid else []
        is_variety = bool(
            cfg.enable_variety_guard
            and self._is_variety_tmdb_cached(tid, dest_hint=dest_path)
        )
        ex_title = str(existing.get("title") or "").strip()
        show_titles: List[str] = [ex_title] if ex_title else []
        if is_variety and tid is not None:
            en_t = self._get_tmdb_en_title_cached(tid, ex_title)
            if en_t and en_t not in show_titles:
                show_titles.append(en_t)

        decision = evaluate_overwrite_check(
            src_path=src_path,
            existing_src_hint=existing_src,
            meta_season=meta_season,
            tmdb_seasons=tmdb_seasons,
            is_variety=is_variety,
            show_titles=show_titles,
            extra_learned_tokens=self._get_active_learned_tokens() if is_variety else (),
        )
        if not decision.reject_overwrite:
            return
        # 自愈放行清单只可豁免跨年错季覆写，绝不允许绕过画质降级或综艺非正片/分段覆盖保护
        if decision.reason_code == "cross_year_same_season" and self._is_self_heal_allowed(
            src_path, meta_season, reason_code="cross_year_same_season"
        ):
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

        # 跨季同季覆写冲突时，异步核查是否为插件托管识别词误改导致，全权交由大模型裁决是否撤回
        if decision.reason_code == "cross_year_same_season" and cfg.enable_llm:
            self._submit_bg_task(
                f"rb_ow:{_short_id(src_dir)}:{tid or 0}",
                lambda: self._review_managed_rule_on_anomaly(
                    event_scene="跨季同路径覆写冲突",
                    src_path=src_path,
                    title=title,
                    tmdb_id=tid,
                    error_reason=decision.summary,
                    existing_src_hint=existing_src,
                    cfg=cfg,
                ),
            )

    # ------------------------------------------------------------------
    # 模块 C2：搜索选择与提交下载器前闭环观测/拦截（ResourceSelection / ResourceSubmit / TransferFailed）
    # ------------------------------------------------------------------

    def _is_confirmed_non_variety_no_io(
        self,
        tmdb_id: Optional[int],
        *,
        mediainfo: Any = None,
        category: str = "",
    ) -> bool:
        """零 IO 确认「明确不是综艺」（未知/冷缓存时返回 False 放行，避免误杀未缓存 genre_ids 的综艺）。"""
        if self._is_variety_fast_no_io(tmdb_id, mediainfo=mediainfo, category=category):
            return False
        if mediainfo is not None:
            g_ids = _field_of(mediainfo, "genre_ids") or ()
            if g_ids:
                return True
        if tmdb_id is not None:
            with self._tmdb_cache_lock:
                hit = self._tmdb_variety_cache.get(int(tmdb_id))
                if hit is not None and time.monotonic() < hit[0] and int(tmdb_id) in self._tmdb_variety_confirmed:
                    return hit[1] is False
        return False

    def _get_expected_season_episodes_no_io(
        self,
        tmdb_id: Optional[int],
        season: Optional[int],
        *,
        mediainfo: Any = None,
        hint_text: str = "",
    ) -> Optional[int]:
        """零同步网络 IO 获取目标季 TMDB 总集数（跳过自定义剧集组、连载中最新季及多季未知季号）。"""
        if mediainfo is not None and _field_of(mediainfo, "episode_group"):
            return None
        eff_season = season if (season is not None and int(season) > 0) else _infer_single_season_from_text(hint_text)
        mi_counts = _extract_season_counts_from_mediainfo(mediainfo)
        if mi_counts:
            if eff_season is not None:
                if _is_ongoing_latest_season(mediainfo, eff_season, mi_counts):
                    return None
                return mi_counts.get(int(eff_season))
            if len(mi_counts) == 1:
                only_s, only_cnt = next(iter(mi_counts.items()))
                if _is_ongoing_latest_season(mediainfo, only_s, mi_counts):
                    return None
                return only_cnt
            return None
        if tmdb_id is None:
            return None
        with self._tmdb_cache_lock:
            hit = self._tmdb_seasons_cache.get(int(tmdb_id))
            if hit is not None and time.monotonic() < hit[0]:
                reg = {s_info.season_number: int(s_info.episode_count) for s_info in hit[1] if s_info.season_number > 0 and s_info.episode_count > 0}
                if not reg:
                    return None
                if eff_season is not None:
                    if _is_ongoing_latest_season(mediainfo, eff_season, reg):
                        return None
                    return reg.get(int(eff_season))
                if len(reg) == 1:
                    only_s, only_cnt = next(iter(reg.items()))
                    if _is_ongoing_latest_season(mediainfo, only_s, reg):
                        return None
                    return only_cnt
        return None

    def _get_expected_season_episodes_cached(
        self,
        tmdb_id: Optional[int],
        season: Optional[int],
        *,
        mediainfo: Any = None,
        hint_text: str = "",
    ) -> Optional[int]:
        """获取目标季 TMDB 总集数（跳过自定义剧集组与连载中最新季；优先 MediaInfo / 缓存，再走 TMDB 季查询）。"""
        if mediainfo is not None and _field_of(mediainfo, "episode_group"):
            return None
        fast = self._get_expected_season_episodes_no_io(tmdb_id, season, mediainfo=mediainfo, hint_text=hint_text)
        if fast is not None:
            return fast
        if tmdb_id is None:
            return None
        eff_season = season if (season is not None and int(season) > 0) else _infer_single_season_from_text(hint_text)
        seasons = self._get_tmdb_seasons_cached(int(tmdb_id))
        reg = {s_info.season_number: int(s_info.episode_count) for s_info in seasons if s_info.season_number > 0 and s_info.episode_count > 0}
        if not reg:
            return None
        if eff_season is not None:
            if _is_ongoing_latest_season(mediainfo, eff_season, reg):
                return None
            return reg.get(int(eff_season))
        if len(reg) == 1:
            only_s, only_cnt = next(iter(reg.items()))
            if _is_ongoing_latest_season(mediainfo, only_s, reg):
                return None
            return only_cnt
        return None

    @staticmethod
    def _extract_media_year(mediainfo: Any) -> Optional[int]:
        """从 MediaInfo 安全提取年份（优先 year，回退 first_air_date / release_date / tmdb_info）。"""
        if mediainfo is None:
            return None
        for attr in ("year", "first_air_date", "release_date"):
            val = _field_of(mediainfo, attr)
            if val:
                yr = parse_year(str(val)[:4])
                if yr is not None:
                    return yr
        tmdb_info = _field_of(mediainfo, "tmdb_info")
        if isinstance(tmdb_info, dict):
            for key in ("first_air_date", "release_date", "year"):
                val = tmdb_info.get(key)
                if val:
                    yr = parse_year(str(val)[:4])
                    if yr is not None:
                        return yr
        return None

    def _get_season_years_no_io(
        self,
        tmdb_id: Optional[int],
        *,
        mediainfo: Any = None,
    ) -> Dict[int, int]:
        """零网络 IO 获取各正片季首播年份映射（自定义剧集组返回空，避免按季号误判）。"""
        if mediainfo is not None and _field_of(mediainfo, "episode_group"):
            return {}
        mi_years = extract_season_years_from_mediainfo(mediainfo)
        if len(mi_years) >= 2:
            return mi_years
        if tmdb_id is not None:
            with self._tmdb_cache_lock:
                hit = self._tmdb_seasons_cache.get(int(tmdb_id))
                if hit is not None and time.monotonic() < hit[0]:
                    cached: Dict[int, int] = {}
                    for s_info in hit[1]:
                        if s_info.season_number > 0 and s_info.air_year is not None:
                            yr = parse_year(s_info.air_year)
                            if yr is not None:
                                cached[int(s_info.season_number)] = yr
                    if cached:
                        return cached
        return mi_years

    def _get_season_years_cached(
        self,
        tmdb_id: Optional[int],
        *,
        mediainfo: Any = None,
    ) -> Dict[int, int]:
        """获取各正片季首播年份映射（优先 MediaInfo/缓存，未命中再查 TMDB 30 分钟缓存）。"""
        if mediainfo is not None and _field_of(mediainfo, "episode_group"):
            return {}
        fast = self._get_season_years_no_io(tmdb_id, mediainfo=mediainfo)
        if len(fast) >= 2 or tmdb_id is None:
            return fast
        seasons = self._get_tmdb_seasons_cached(int(tmdb_id))
        cached: Dict[int, int] = {}
        for s_info in seasons:
            if s_info.season_number > 0 and s_info.air_year is not None:
                yr = parse_year(s_info.air_year)
                if yr is not None:
                    cached[int(s_info.season_number)] = yr
        return cached or fast

    def _record_submit_guard_block(
        self,
        cfg: GuardConfig,
        *,
        dedup_key: str,
        title: str,
        tmdb_id: Optional[int],
        src_path: str,
        meta_season: Optional[int],
        reason_code: str,
        reason: str,
        notify_title: str,
        notify_text: str,
    ) -> None:
        if not self._claim_intercept_dedup(dedup_key):
            return
        rec_id = _short_id(f"{dedup_key}:{_now_ts()}")
        rec = {
            "id": rec_id,
            "time": _now_str(),
            "kind": "resource_submit_guard",
            "title": title,
            "tmdb_id": tmdb_id,
            "src_path": src_path,
            "meta_season": meta_season,
            "reason_code": reason_code,
            "reason": reason,
            "heal_status": "blocked",
            "status": "blocked",
        }
        with self._data_lock:
            items = [x for x in self._load_list_data("intercepted_transfers") if x.get("id") != rec_id]
            items.insert(0, rec)
            self.save_data("intercepted_transfers", items[:_MAX_INTERCEPTED_RECORDS])
        if cfg.notify:
            self._send_notify(notify_title, notify_text)

    @_register_optional_event(_EVENT_RESOURCE_SELECTION)
    def handle_resource_selection(self, event: Event) -> None:
        """
        订阅/搜索候选选择阶段同步钩子（零同步网络 IO）：
          1. 电影/电视剧自动订阅：提前滤除跨年份翻拍/明显错季年份误配；
          2. 普通剧集自动订阅：提前滤除独立 SP/番外误入正片季与疑似半集重剪版整季合集，让宿主自动回退选原版；
          3. 综艺：采样候选标题/副标题供闭环自强化学习，并在自动订阅单集场景下提前滤除不可刮削非正片；
             多集/整季合集包延后交给 ResourceSubmit（按内部 file_list）与 TransferIntercept 精准处理；
             保留上游插件已经写入的 updated_contexts，绝不覆盖清空。
        """
        cfg = self._snapshot_config()
        if (
            not cfg.enabled
            or (not cfg.enable_variety_guard and not cfg.enable_variety_learning and not cfg.enable_download_guard)
            or self._stop_event.is_set()
        ):
            return
        if not event or not event.event_data:
            return
        data = event.event_data
        contexts = (
            data.updated_contexts
            if (getattr(data, "updated", False) and getattr(data, "updated_contexts", None) is not None)
            else _field_of(data, "contexts")
        )
        if not isinstance(contexts, list) or not contexts:
            return

        origin_l = str(_field_of(data, "origin") or "").strip().lower()
        is_auto_subscribe = origin_l.startswith("subscribe")
        learned_tokens = self._get_active_learned_tokens()
        full_wash_floors: Dict[Tuple[int, int], Tuple[int, Optional[int], int]] = {}
        full_wash_active_seasons: Dict[int, Set[int]] = {}
        if cfg.enable_download_guard and is_auto_subscribe:
            full_wash_floors, full_wash_active_seasons = self._get_full_wash_floor_snapshot()
        kept: List[Any] = []
        filtered_any = False
        obs_batch: List[Dict[str, Any]] = []

        for ctx in contexts:
            media_info = _field_of(ctx, "media_info")
            meta_info = _field_of(ctx, "meta_info")
            torrent_info = _field_of(ctx, "torrent_info")
            mtype = normalize_media_type(_field_of(media_info, "type") or _field_of(meta_info, "type"))
            t_title = str(_field_of(torrent_info, "title") or _field_of(meta_info, "org_string") or "").strip()
            t_sub = str(_field_of(torrent_info, "description") or _field_of(meta_info, "subtitle") or "").strip()
            m_title = str(_field_of(media_info, "title") or _field_of(meta_info, "name") or "").strip()
            show_titles = [
                str(t).strip()
                for t in (m_title, _field_of(media_info, "original_title"), _field_of(media_info, "en_title"))
                if str(t or "").strip()
            ]
            media_year = self._extract_media_year(media_info)

            if mtype == "movie":
                if cfg.enable_download_guard and is_auto_subscribe and media_year is not None:
                    yr_hit = evaluate_remake_year_mismatch(
                        media_type="movie",
                        torrent_title=t_title,
                        media_year=media_year,
                        show_titles=show_titles,
                    )
                    if yr_hit is not None:
                        filtered_any = True
                        logger.info(f"[LibraryGuard] 选种过滤（{m_title or t_title}）：{yr_hit[3]} | 种子={t_title}")
                        continue
                kept.append(ctx)
                continue

            if mtype != "tv":
                kept.append(ctx)
                continue
            tid = extract_tmdb_id_from_record(
                {
                    "tmdb_id": _field_of(media_info, "tmdb_id"),
                    "media_source": _field_of(media_info, "media_source"),
                    "media_id": _field_of(media_info, "media_id"),
                }
            )
            meta_season = parse_season_number(_field_of(meta_info, "begin_season"))
            meta_end_season = parse_season_number(_field_of(meta_info, "end_season"))
            meta_ep = _safe_int(_field_of(meta_info, "begin_episode"), 0, 0, 9999) or None
            meta_ep2 = _safe_int(_field_of(meta_info, "end_episode"), 0, 0, 9999) or None

            if cfg.enable_download_guard and is_auto_subscribe and media_year is not None and (meta_season is None or meta_season > 0):
                season_years = self._get_season_years_no_io(tid, mediainfo=media_info)
                eff_s = meta_season if meta_season is not None else _infer_single_season_from_text(f"{t_title} {t_sub}")
                is_ongoing_s = _is_ongoing_latest_season(media_info, eff_s, season_years) if eff_s is not None else False
                yr_hit = evaluate_remake_year_mismatch(
                    media_type="tv",
                    torrent_title=t_title,
                    media_year=media_year,
                    show_titles=show_titles,
                    meta_season=eff_s,
                    meta_end_season=meta_end_season,
                    season_years=season_years,
                    is_ongoing_target_season=is_ongoing_s,
                )
                if yr_hit is not None:
                    filtered_any = True
                    logger.info(f"[LibraryGuard] 选种过滤（{m_title or t_title}）：{yr_hit[3]} | 种子={t_title}")
                    continue

            if cfg.enable_download_guard and is_auto_subscribe and (meta_season is None or meta_season > 0) and full_wash_floors:
                cand_pri = _field_of(torrent_info, "pri_order")
                floor_info = self._lookup_full_wash_floor_from_snapshot(
                    full_wash_floors,
                    full_wash_active_seasons,
                    tid,
                    meta_season,
                    hint_text=f"{t_title} {t_sub}",
                )
                if floor_info is not None:
                    ep_floor, cur_pri, target_cnt, resolved_s = floor_info
                    fw_hit = evaluate_full_pack_downgrade(
                        candidate_priority=cand_pri,
                        episode_floor=ep_floor,
                        current_priority=cur_pri,
                        meta_season=resolved_s,
                        meta_end_season=meta_end_season,
                        meta_ep=meta_ep,
                        meta_ep2=meta_ep2,
                        target_episodes_count=target_cnt,
                        torrent_title=t_title,
                        torrent_subtitle=t_sub,
                    )
                    if fw_hit is not None:
                        filtered_any = True
                        logger.info(f"[LibraryGuard] 选种过滤（{m_title or t_title}）：{fw_hit[2]} | 种子={t_title}")
                        continue

            if not self._is_variety_fast_no_io(tid, mediainfo=media_info):
                if cfg.enable_download_guard and is_auto_subscribe and self._is_confirmed_non_variety_no_io(tid, mediainfo=media_info):
                    sp_hit = evaluate_sp_as_main_selection(
                        torrent_title=t_title,
                        torrent_subtitle=t_sub,
                        meta_season=meta_season,
                        meta_ep=meta_ep,
                        meta_ep2=meta_ep2,
                        show_titles=show_titles,
                        is_variety=False,
                    )
                    if sp_hit is not None:
                        filtered_any = True
                        logger.info(f"[LibraryGuard] 选种过滤（{m_title or t_title}）：{sp_hit[1]} | 种子={t_title}")
                        continue
                    expected_eps = self._get_expected_season_episodes_no_io(
                        tid,
                        meta_season,
                        mediainfo=media_info,
                        hint_text=f"{t_title} {t_sub}",
                    )
                    recut_hit = evaluate_recut_pack_selection(
                        torrent_title=t_title,
                        torrent_subtitle=t_sub,
                        meta_season=meta_season,
                        meta_end_season=meta_end_season,
                        meta_ep=meta_ep,
                        meta_ep2=meta_ep2,
                        expected_episodes=expected_eps,
                        is_variety=False,
                    )
                    if recut_hit is not None:
                        filtered_any = True
                        logger.info(f"[LibraryGuard] 选种过滤（{m_title or t_title}）：{recut_hit[2]} | 种子={t_title}")
                        continue
                kept.append(ctx)
                continue

            if not cfg.enable_variety_guard and not cfg.enable_variety_learning:
                kept.append(ctx)
                continue

            extra_tag = classify_variety_extra_tag(
                t_title,
                show_titles=show_titles,
                extra_learned_tokens=learned_tokens,
            )

            if cfg.enable_variety_learning and t_title:
                obs_batch.append(
                    {
                        "source": "resource_selection",
                        "tmdb_id": tid or 0,
                        "title": m_title,
                        "season": meta_season,
                        "episodes": [meta_ep] if meta_ep else [],
                        "torrent_title": t_title,
                        "subtitle": t_sub,
                        "release_group": extract_release_group(t_title),
                        "matched_known_extra": extra_tag,
                    }
                )

            # 整季/多集合集包（例如「S04.全集含花絮」）延后交给 ResourceSubmit 按真实 file_list 判定，不在选种阶段误杀
            t_low = t_title.lower()
            is_pack = bool(
                (meta_ep2 is not None and meta_ep is not None and meta_ep2 > meta_ep)
                or (meta_ep is None and any(k in t_low for k in ("全集", "合集", "complete", "collection")))
            )

            should_drop = False
            if cfg.enable_variety_guard and is_auto_subscribe and extra_tag and not is_pack and (meta_season is None or meta_season > 0):
                if extra_tag in ("加更", "Plus"):
                    # 仅当 30 分钟缓存明确判定当前 TMDB Season 0 不可刮削该加更时才在选种阶段剔除；
                    # 缓存过期或未命中时放行交给 ResourceSubmit 实时查最新 TMDB Season 0 决定，不提前锁死
                    scrapable = self._is_scrapable_plus_fast_no_io(tid, meta_season, name_or_title=t_title, episode_number=meta_ep)
                    if scrapable is False:
                        should_drop = True
                elif extra_tag in ("先导", "先導", "Pilot"):
                    # 无论 meta_ep 为 1 还是 None，仅当已缓存非空当季分集且确认 E01 非先导片时才剔除（冷缓存放行）
                    with self._tmdb_cache_lock:
                        ep_hit = self._tmdb_episodes_cache.get((int(tid), int(meta_season or 1))) if tid else None
                    if ep_hit is not None and time.monotonic() < ep_hit[0] and ep_hit[1] and not is_tmdb_episode_pilot(ep_hit[1], 1):
                        should_drop = True
                else:
                    should_drop = True

            if should_drop:
                filtered_any = True
            else:
                kept.append(ctx)

        if filtered_any:
            data.updated = True
            data.updated_contexts = kept
            data.source = self.__class__.__name__

        if obs_batch:
            key = f"vobs_sel:{_short_id(str(len(obs_batch)) + ':' + obs_batch[0]['torrent_title'])}"
            self._submit_bg_task(key, lambda: self._record_variety_observations_batch(obs_batch))

    @_register_optional_event(_EVENT_RESOURCE_SUBMIT)
    def handle_resource_submit(self, event: Event) -> None:
        """
        种子解析完成后、提交下载器前的同步钩子（含真实内部 file_list）：
          1. 普通剧集非手选任务：按种子真实内部视频文件数核对 TMDB 季总集数，拦截半集重剪版/集数超标合集；
          2. 综艺：采集内部视频文件名供闭环自学习，并对 100% 为不可刮削非正片的单种直接取消提交。
        """
        cfg = self._snapshot_config()
        if (
            not cfg.enabled
            or (not cfg.enable_variety_guard and not cfg.enable_variety_learning and not cfg.enable_download_guard)
            or self._stop_event.is_set()
        ):
            return
        if not event or not event.event_data:
            return
        data = event.event_data
        if getattr(data, "cancel", False):
            return

        context = _field_of(data, "context")
        media_info = _field_of(context, "media_info")
        meta_info = _field_of(context, "meta_info")
        torrent_info = _field_of(context, "torrent_info")
        mtype = normalize_media_type(_field_of(media_info, "type") or _field_of(meta_info, "type"))
        tid = extract_tmdb_id_from_record(
            {
                "tmdb_id": _field_of(media_info, "tmdb_id"),
                "media_source": _field_of(media_info, "media_source"),
                "media_id": _field_of(media_info, "media_id"),
            }
        )
        cat = str((_field_of(data, "options") or {}).get("media_category") or "").strip() if isinstance(_field_of(data, "options"), dict) else ""
        t_title = str(_field_of(torrent_info, "title") or _field_of(data, "folder_name") or _field_of(meta_info, "org_string") or "").strip()
        t_sub = str(_field_of(torrent_info, "description") or _field_of(meta_info, "subtitle") or "").strip()
        m_title = str(_field_of(media_info, "title") or _field_of(meta_info, "name") or "").strip()
        show_titles = [
            str(t).strip()
            for t in (m_title, _field_of(media_info, "original_title"), _field_of(media_info, "en_title"))
            if str(t or "").strip()
        ]
        media_year = self._extract_media_year(media_info)
        meta_season = parse_season_number(_field_of(meta_info, "begin_season"))
        meta_end_season = parse_season_number(_field_of(meta_info, "end_season"))
        raw_files = list(_field_of(data, "file_list") or ())
        video_files = [str(f) for f in raw_files if is_video_filename(str(f))]
        user_specified = bool(_field_of(data, "user_specified"))

        if mtype == "movie":
            if cfg.enable_download_guard and not user_specified and media_year is not None:
                yr_hit = evaluate_remake_year_mismatch(
                    media_type="movie",
                    torrent_title=t_title,
                    media_year=media_year,
                    show_titles=show_titles,
                )
                if yr_hit is not None:
                    obs_yr, exp_yr, r_code, reason = yr_hit
                    data.cancel = True
                    data.source = self.__class__.__name__
                    data.reason = reason
                    logger.warning(f"[LibraryGuard] 阻止提交跨年份影片（{m_title or t_title}）：{reason}")
                    self._record_submit_guard_block(
                        cfg,
                        dedup_key=f"rs_yr:{tid}:m:{_short_id(t_title)}",
                        title=m_title or t_title,
                        tmdb_id=tid,
                        src_path=t_title or (str(raw_files[0]) if raw_files else ""),
                        meta_season=None,
                        reason_code=r_code,
                        reason=reason,
                        notify_title=f"媒体库守护：已拦截跨年份影片《{m_title or t_title}》",
                        notify_text=f"种子：{t_title or '-'}\n原因：{reason}\n（标题年份 {obs_yr} vs 订阅年份 {exp_yr}，已自动跳过）",
                    )
            return

        if mtype != "tv":
            return

        if cfg.enable_download_guard and not user_specified and media_year is not None and (meta_season is None or meta_season > 0):
            season_years = self._get_season_years_cached(tid, mediainfo=media_info)
            eff_s = meta_season if meta_season is not None else _infer_single_season_from_text(f"{t_title} {t_sub}")
            is_ongoing_s = _is_ongoing_latest_season(media_info, eff_s, season_years) if eff_s is not None else False
            yr_hit = evaluate_remake_year_mismatch(
                media_type="tv",
                torrent_title=t_title,
                media_year=media_year,
                show_titles=show_titles,
                meta_season=eff_s,
                meta_end_season=meta_end_season,
                season_years=season_years,
                is_ongoing_target_season=is_ongoing_s,
            )
            if yr_hit is not None:
                obs_yr, exp_yr, r_code, reason = yr_hit
                data.cancel = True
                data.source = self.__class__.__name__
                data.reason = reason
                logger.warning(f"[LibraryGuard] 阻止提交跨年份/错季资源（{m_title or t_title}）：{reason}")
                self._record_submit_guard_block(
                    cfg,
                    dedup_key=f"rs_yr:{tid}:{eff_s}:{_short_id(t_title)}",
                    title=m_title or t_title,
                    tmdb_id=tid,
                    src_path=t_title or (str(raw_files[0]) if raw_files else ""),
                    meta_season=eff_s,
                    reason_code=r_code,
                    reason=reason,
                    notify_title=f"媒体库守护：已拦截跨年份/错季资源《{m_title or t_title}》",
                    notify_text=f"种子：{t_title or '-'}\n原因：{reason}\n（标题年份 {obs_yr} vs 预期年份 {exp_yr}，已自动跳过）",
                )
                return

        if cfg.enable_download_guard and not user_specified and (meta_season is None or meta_season > 0):
            cand_pri = _field_of(torrent_info, "pri_order")
            fw_floors, fw_seasons = self._get_full_wash_floor_snapshot()
            floor_info = self._lookup_full_wash_floor_from_snapshot(
                fw_floors,
                fw_seasons,
                tid,
                meta_season,
                hint_text=f"{t_title} {t_sub}",
            )
            if floor_info is not None:
                ep_floor, cur_pri, target_cnt, resolved_s = floor_info
                sub_ep1 = _safe_int(_field_of(meta_info, "begin_episode"), 0, 0, 9999) or None
                sub_ep2 = _safe_int(_field_of(meta_info, "end_episode"), 0, 0, 9999) or None
                fw_hit = evaluate_full_pack_downgrade(
                    candidate_priority=cand_pri,
                    episode_floor=ep_floor,
                    current_priority=cur_pri,
                    meta_season=resolved_s,
                    meta_end_season=meta_end_season,
                    meta_ep=sub_ep1,
                    meta_ep2=sub_ep2,
                    target_episodes_count=target_cnt,
                    video_file_count=len(video_files) if raw_files else None,
                    torrent_title=t_title,
                    torrent_subtitle=t_sub,
                )
                if fw_hit is not None:
                    c_pri, f_pri, reason = fw_hit
                    data.cancel = True
                    data.source = self.__class__.__name__
                    data.reason = reason
                    logger.warning(f"[LibraryGuard] 阻止提交降级整季包（{m_title or t_title}）：{reason}")
                    self._record_submit_guard_block(
                        cfg,
                        dedup_key=f"rs_fw:{tid}:{resolved_s}:{_short_id(t_title)}",
                        title=m_title or t_title,
                        tmdb_id=tid,
                        src_path=t_title or (str(raw_files[0]) if raw_files else ""),
                        meta_season=resolved_s,
                        reason_code="full_pack_quality_downgrade",
                        reason=reason,
                        notify_title=f"媒体库守护：已拦截降级整季包《{m_title or t_title}》",
                        notify_text=f"种子：{t_title or '-'}\n原因：{reason}\n（候选优先级 {c_pri} < 单集最低门槛 {f_pri}，已自动跳过）",
                    )
                    return

        is_var = self._is_variety_fast_no_io(tid, mediainfo=media_info, category=cat)
        if not is_var and tid is not None:
            is_var = self._is_variety_tmdb_cached(tid, mediainfo=media_info, category=cat)

        if not is_var:
            # 若无法确认非综艺（例如既无 genre_ids 又无 tmdb_id），保守放行
            can_confirm_drama = self._is_confirmed_non_variety_no_io(tid, mediainfo=media_info, category=cat)
            if (
                cfg.enable_download_guard
                and not user_specified
                and can_confirm_drama
                and raw_files
                and (meta_season is None or meta_season > 0)
            ):
                sp_hit = evaluate_sp_as_main_submit(
                    file_list=raw_files,
                    torrent_title=t_title,
                    meta_season=meta_season,
                    show_titles=show_titles,
                    is_variety=False,
                )
                if sp_hit is not None:
                    sp_tag, reason = sp_hit
                    data.cancel = True
                    data.source = self.__class__.__name__
                    data.reason = reason
                    logger.warning(f"[LibraryGuard] 阻止提交特别篇/番外误入正片（{m_title or t_title}）：{reason}")
                    self._record_submit_guard_block(
                        cfg,
                        dedup_key=f"rs_sp:{tid}:{meta_season}:{_short_id(t_title or str(raw_files[0]))}",
                        title=m_title or t_title,
                        tmdb_id=tid,
                        src_path=t_title or str(raw_files[0]),
                        meta_season=meta_season,
                        reason_code="sp_as_main_episode",
                        reason=reason,
                        notify_title=f"媒体库守护：已拦截特别篇/番外误入正片《{m_title or t_title}》",
                        notify_text=f"种子：{t_title or '-'}\n原因：{reason}\n（命中标记：{sp_tag}，已自动跳过）",
                    )
                    return

                recut_hit = evaluate_recut_pack_submit(
                    file_list=raw_files,
                    meta_season=meta_season,
                    meta_end_season=meta_end_season,
                    expected_episodes_resolver=lambda s_num: self._get_expected_season_episodes_cached(
                        tid, s_num, mediainfo=media_info, hint_text=f"{t_title} {t_sub}"
                    ),
                    torrent_title=t_title,
                    torrent_subtitle=t_sub,
                    is_variety=False,
                )
                if recut_hit is not None:
                    observed_cnt, exp_cnt, reason = recut_hit
                    data.cancel = True
                    data.source = self.__class__.__name__
                    data.reason = reason
                    logger.warning(f"[LibraryGuard] 阻止提交疑似重剪版（{m_title or t_title}）：{reason}")
                    self._record_submit_guard_block(
                        cfg,
                        dedup_key=f"rs_recut:{tid}:{meta_season}:{_short_id(t_title or str(raw_files[0]))}",
                        title=m_title or t_title,
                        tmdb_id=tid,
                        src_path=t_title or str(raw_files[0]),
                        meta_season=meta_season,
                        reason_code="recut_episode_overflow",
                        reason=reason,
                        notify_title=f"媒体库守护：已拦截疑似重剪版《{m_title or t_title}》",
                        notify_text=f"种子：{t_title or '-'}\n原因：{reason}\n（实测 {observed_cnt} 集 vs TMDB {exp_cnt} 集，已自动跳过，等待其他合规版本）",
                    )
            return

        if not cfg.enable_variety_guard and not cfg.enable_variety_learning:
            return

        learned_tokens = self._get_active_learned_tokens()

        if cfg.enable_variety_learning and (t_title or video_files):
            sample_tag = classify_variety_extra_tag(t_title, show_titles=show_titles, extra_learned_tokens=learned_tokens)
            obs = [
                {
                    "source": "resource_submit",
                    "tmdb_id": tid or 0,
                    "title": m_title,
                    "season": meta_season,
                    "episodes": sorted(int(e) for e in (_field_of(data, "episodes") or ()) if isinstance(e, int))[:10],
                    "torrent_title": t_title,
                    "subtitle": t_sub,
                    "inner_files": [os.path.basename(f.replace("\\", "/")) for f in video_files[:8]],
                    "release_group": extract_release_group(t_title),
                    "matched_known_extra": sample_tag,
                }
            ]
            self._submit_bg_task(f"vobs_sub:{_short_id(t_title)}", lambda: self._record_variety_observations_batch(obs))

        if not cfg.enable_variety_guard or user_specified or not video_files or (meta_season is not None and meta_season <= 0):
            return

        blocked_tags: List[str] = []
        s0_eps_loaded = False
        s0_eps_live: List[TmdbEpisodeInfo] = []
        submit_ep = _safe_int(_field_of(meta_info, "begin_episode"), 0, 0, 9999) or None
        for vf in video_files:
            base = os.path.basename(vf.replace("\\", "/"))
            tag = classify_variety_extra_tag(base, show_titles=show_titles, extra_learned_tokens=learned_tokens)
            if not tag:
                # 包含至少 1 个正片视频文件 -> 混合整季包放行下载，交由整理拦截逐文件过滤
                return
            if tag in ("加更", "Plus"):
                # 提交下载器前实时读取最新（30 分钟缓存）TMDB Season 0，动态决定是否放行加更：
                # TMDB 已维护对应加更特别篇则放行（入库时改道 Season 0）；尚未建档则零流量拦截不进下载器
                if not s0_eps_loaded and tid is not None:
                    s0_eps_live = self._get_tmdb_episodes_cached(tid, 0)
                    s0_eps_loaded = True
                if self._is_plus_item_scrapable(base, s0_eps_live, meta_season, episode_number=submit_ep):
                    return
            if tag in ("先导", "先導", "Pilot"):
                with self._tmdb_cache_lock:
                    ep_hit = self._tmdb_episodes_cache.get((int(tid), int(meta_season or 1))) if tid else None
                if ep_hit is None or time.monotonic() >= ep_hit[0] or not ep_hit[1] or is_tmdb_episode_pilot(ep_hit[1], 1):
                    return
            blocked_tags.append(tag)

        # 全部视频文件均为不可刮削综艺非正片 -> 提交下载器前直接取消
        uniq_tags = " / ".join(sorted(set(blocked_tags))[:3])
        reason = f"种子内全部 {len(video_files)} 个视频文件均为综艺非正片（{uniq_tags}），已阻止提交下载器"
        data.cancel = True
        data.source = self.__class__.__name__
        data.reason = reason

        dedup_key = f"rs:{tid}:{_short_id(t_title or video_files[0])}"
        if not self._claim_intercept_dedup(dedup_key):
            return
        rec_id = _short_id(f"{dedup_key}:{_now_ts()}")
        rec = {
            "id": rec_id,
            "time": _now_str(),
            "kind": "resource_submit_guard",
            "title": m_title or t_title,
            "tmdb_id": tid,
            "src_path": t_title or video_files[0],
            "meta_season": meta_season,
            "reason_code": "variety_extra_torrent_submit",
            "reason": reason,
            "heal_status": "blocked",
            "status": "blocked",
        }
        with self._data_lock:
            items = [x for x in self._load_list_data("intercepted_transfers") if x.get("id") != rec_id]
            items.insert(0, rec)
            self.save_data("intercepted_transfers", items[:_MAX_INTERCEPTED_RECORDS])

    @_register_optional_event(_EVENT_TRANSFER_FAILED)
    def handle_transfer_failed(self, event: Event) -> None:
        """监听整理失败：采集综艺样本，并在开启大模型时异步复核是否由插件托管识别词误改导致失败。"""
        cfg = self._snapshot_config()
        if not cfg.enabled or self._stop_event.is_set():
            return
        if not event or not event.event_data:
            return
        data = event.event_data
        fileitem = _field_of(data, "fileitem")
        meta = _field_of(data, "meta")
        mediainfo = _field_of(data, "mediainfo")
        transferinfo = _field_of(data, "transferinfo")
        src_path = str(_field_of(fileitem, "path") or "").strip()
        if not src_path:
            return
        base = os.path.basename(src_path.replace("\\", "/"))
        if not is_video_filename(base):
            return
        tid = extract_tmdb_id_from_record(
            {
                "tmdb_id": _field_of(mediainfo, "tmdb_id"),
                "media_source": _field_of(mediainfo, "media_source"),
                "media_id": _field_of(mediainfo, "media_id"),
            }
        )
        title = str(_field_of(mediainfo, "title") or _field_of(meta, "name") or "").strip()
        fail_msg = str(
            _field_of(transferinfo, "message")
            or _field_of(data, "message")
            or _field_of(data, "errmsg")
            or ""
        ).strip()[:160]

        # 1) 托管识别词反向矫正：排除明显的网络/存储上传重试报错与本插件刚发出的整理拦截（防双触发与逐集刷屏）
        is_self_intercepted = self._is_recently_intercepted(src_path) or any(
            kw in fail_msg for kw in ("媒体库守护", "拒绝画质降级", "禁止覆写", "非正片", "准备归入第", "超出 TMDB")
        )
        is_pure_io_err = (
            is_rate_limit_error(fail_msg)
            or "整理操作多次失败" in fail_msg
            or ("上传" in fail_msg and "失败" in fail_msg)
        )
        if cfg.enable_transfer_guard and cfg.enable_llm and not is_self_intercepted and not is_pure_io_err:
            src_dir = os.path.dirname(src_path.replace("\\", "/")) or src_path
            rb_dedup_key = f"rb_tf:{_short_id(src_dir)}:{tid or 0}"
            if self._claim_intercept_dedup(rb_dedup_key):
                self._submit_bg_task(
                    rb_dedup_key,
                    lambda: self._review_managed_rule_on_anomaly(
                        event_scene="整理失败",
                        src_path=src_path,
                        title=title,
                        tmdb_id=tid,
                        error_reason=fail_msg or "整理失败",
                        cfg=cfg,
                    ),
                )

        # 2) 综艺缺集自诊与自学习样本采集
        if not cfg.enable_variety_learning:
            return
        if not self._is_variety_fast_no_io(tid, mediainfo=mediainfo):
            return
        obs = [
            {
                "source": "transfer_failed",
                "tmdb_id": tid or 0,
                "title": title,
                "season": parse_season_number(_field_of(meta, "begin_season")),
                "episodes": [],
                "torrent_title": base,
                "subtitle": fail_msg[:120],
                "inner_files": [base],
                "release_group": extract_release_group(base),
                "matched_known_extra": "",
            }
        ]
        self._submit_bg_task(f"vobs_tf:{_short_id(src_path)}", lambda: self._record_variety_observations_batch(obs))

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

        is_var = is_variety_media(
            genre_ids=_field_of(media_info, "genre_ids") or (),
            category=str(_field_of(media_info, "category") or "").strip(),
        )
        alt_titles = tuple(
            str(t).strip()
            for t in (
                _field_of(media_info, "original_title"),
                _field_of(media_info, "en_title"),
            )
            if str(t or "").strip()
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
            is_variety=is_var,
            media_alt_titles=alt_titles,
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

        effective_is_variety = bool(
            active_cfg.enable_variety_guard
            and (candidate.is_variety or self._is_variety_tmdb_cached(candidate.tmdb_id))
        )
        if effective_is_variety != candidate.is_variety:
            candidate = TorrentCandidate(**{**candidate.__dict__, "is_variety": effective_is_variety})

        valid_tmdb_seasons = {s.season_number for s in tmdb_seasons if s.season_number >= 0}
        signals = precheck_torrent_candidate(
            candidate,
            tmdb_seasons,
            extra_learned_tokens=self._get_active_learned_tokens() if candidate.is_variety else (),
        )
        # 若唯一命中为「先导片」且 TMDB 当季该集本身就是先导片，或命中为「加更/Plus」且 TMDB Season 0 可刮削，放行下载
        if signals and all(s.code == "variety_non_main_content" for s in signals):
            tag = str(signals[0].details.get("extra_tag") or "")
            if tag in ("先导", "先導", "Pilot") and candidate.meta_season and candidate.meta_season > 0 and candidate.meta_begin_episode:
                eps = self._get_tmdb_episodes_cached(candidate.tmdb_id, candidate.meta_season)
                if eps and is_tmdb_episode_pilot(eps, candidate.meta_begin_episode):
                    signals = []
            elif tag in ("加更", "Plus"):
                s0_eps = self._get_tmdb_episodes_cached(candidate.tmdb_id, 0)
                if self._is_plus_item_scrapable(
                    candidate.torrent_title,
                    s0_eps,
                    candidate.meta_season,
                    episode_number=candidate.meta_begin_episode,
                ):
                    signals = []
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

        managed_rule_impacts: List[Dict[str, Any]] = (
            self._inspect_managed_rule_impacts(candidate.torrent_title) if active_cfg.enable_llm else []
        )
        verdict = self._resolve_download_verdict(
            candidate,
            signals,
            tmdb_seasons,
            cour_est,
            active_cfg,
            managed_rule_impacts=managed_rule_impacts,
        )

        if verdict.verdict == "ok":
            return {"action": "ok", "verdict": verdict.verdict, "reason": verdict.reason}

        matched_dl_rules = {str(x.get("rule") or "").strip() for x in managed_rule_impacts if x.get("rule")}
        valid_dl_rb = [r for r in verdict.rollback_rules if r in matched_dl_rules]
        if (
            verdict.verdict == "rollback_managed_rule"
            and verdict.confidence == "high"
            and valid_dl_rb
        ):
            removed_dl = self._rollback_managed_rules(
                valid_dl_rb,
                by="llm",
                reason=verdict.reason or "; ".join(s.summary for s in signals),
            )
            if removed_dl:
                if active_cfg.notify:
                    lines = [
                        f"剧集：{candidate.media_title or candidate.torrent_title}",
                        f"种子：{candidate.torrent_title}",
                        f"大模型判断：{verdict.reason or '预配识别词误改导致下载识别异常'}",
                        f"已自动撤回并加入防重写名单（{len(removed_dl)} 条）：",
                    ]
                    lines.extend(f"- {r}" for r in removed_dl[:4])
                    self._send_notify("媒体库守护：大模型已自动撤回误伤识别词", "\n".join(lines))
                return {"action": "rule_rolled_back", "removed": removed_dl, "reason": verdict.reason}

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
        *,
        managed_rule_impacts: Optional[Sequence[Dict[str, Any]]] = None,
    ) -> DownloadVerdict:
        # 开启大模型时不再因“省调用”跳过综艺非正片核验，全部交由大模型结合只读工具裁决防误杀
        if cfg.enable_llm:
            try:
                sys_p, user_p = build_download_verdict_prompt(
                    candidate,
                    signals,
                    tmdb_seasons,
                    cour_est,
                    managed_rule_impacts=managed_rule_impacts,
                )
                runtime = self._build_tool_runtime(
                    download_hash=candidate.download_hash,
                    downloader=candidate.downloader,
                )
                raw = self._call_llm_sync(sys_p, user_p, cfg, tool_runtime=runtime)
                return parse_download_verdict_response(raw)
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[LibraryGuard] 下载预检调用大模型失败，回退规则判断: {sanitize_secret_text(str(exc))}")

        # 仅在未开启大模型或大模型调用异常时使用规则兜底
        for s in signals:
            if s.code == "variety_non_main_content" and not s.details.get("subtitle_only"):
                return DownloadVerdict(
                    verdict="wrong_match",
                    confidence="high",
                    reason=s.summary,
                )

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
    # 模块 D2：同 TMDB 改名目录防分裂（TransferRename 零 IO 对齐 + TransferComplete 实时分裂监控）
    # ------------------------------------------------------------------

    def _load_show_transfer_rows_fast(
        self,
        tmdb_id: int,
        media_type: str,
        *,
        limit: int = 120,
    ) -> List[Dict[str, Any]]:
        """按 TMDB ID + 媒体类型走索引快速查询单作品近期成功整理记录（供 TransferRename 毫秒级热路径使用）。"""
        tid_int = int(tmdb_id)
        norm_type = normalize_media_type(media_type)
        # 1) 优先走 MoviePilot v3 官方 SDK 查询契约（命中 media_identity 索引并在 SQL 层按 type 过滤）
        try:
            from app.schemas.types import MediaSource, MediaType
            from app.sdk.queries import (
                MAX_QUERY_PAGE_SIZE,
                QueryPageRequest,
                TransferHistoryFilter,
                list_transfer_history,
            )

            mtypes = ()
            if norm_type == "tv":
                mtypes = (MediaType.TV,)
            elif norm_type == "movie":
                mtypes = (MediaType.MOVIE,)
            filt = TransferHistoryFilter(
                status=True,
                media_source=MediaSource.TMDB,
                media_id=str(tid_int),
                media_types=mtypes,
            )
            page = list_transfer_history(
                filt,
                QueryPageRequest(page=1, count=min(max(1, int(limit)), int(MAX_QUERY_PAGE_SIZE))),
            )
            items = list(getattr(page, "items", None) or [])
            return [self._normalize_transfer_row(r) for r in items]
        except ImportError:
            pass
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"[LibraryGuard] SDK 快速查询作品整理历史失败，回退 SQLAlchemy: {exc}")

        # 2) 回退 SQLAlchemy 查询（在 SQL 层同步过滤 type，并兼容 MP v3.1.7–v3.2.x 的 tmdbid 列）
        try:
            from sqlalchemy import or_
            from app.db import SessionFactory
            from app.db.models.transferhistory import TransferHistory

            type_values = ("电视剧", "tv", "TV") if norm_type == "tv" else ("电影", "movie", "MOVIE") if norm_type == "movie" else ()
            with SessionFactory() as db:
                q = db.query(TransferHistory).filter(TransferHistory.status.is_(True))
                if hasattr(TransferHistory, "media_id"):
                    q = q.filter(
                        TransferHistory.media_id == str(tid_int),
                        or_(
                            TransferHistory.media_source == "themoviedb",
                            TransferHistory.media_source == "tmdb",
                            TransferHistory.media_source.is_(None),
                        ),
                    )
                elif hasattr(TransferHistory, "tmdbid"):
                    q = q.filter(TransferHistory.tmdbid == tid_int)
                if type_values and hasattr(TransferHistory, "type"):
                    q = q.filter(TransferHistory.type.in_(type_values))
                rows = q.order_by(TransferHistory.id.desc()).limit(limit).all() or []
                return [self._normalize_transfer_row(r) for r in rows]
        except ImportError:
            pass
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"[LibraryGuard] SQLAlchemy 快速查询作品整理历史失败，回退常规查询: {exc}")

        rows_fb = self._load_recent_transfer_rows(lookback_days=365, max_rows=1500)
        return [
            r
            for r in rows_fb
            if r.get("status")
            and extract_tmdb_id_from_record(r) == tid_int
            and (not norm_type or normalize_media_type(r.get("type")) == norm_type)
        ][:limit]

    def _refresh_emby_folder_index_bg(self, cfg: GuardConfig) -> None:
        """后台异步预热 Emby 现存目录索引，带失败冷却退避，绝不阻塞 TransferRename 热路径。"""
        now_mono = time.monotonic()
        with self._rename_cache_lock:
            if now_mono < self._emby_folder_index_next_retry_ts:
                return
            # 防止并发重复提交预热任务
            self._emby_folder_index_next_retry_ts = now_mono + 60.0

        def _do_refresh() -> None:
            client: Optional[EmbyGuardClient] = None
            try:
                client, _ = self._create_emby_client(cfg.media_server)
                _dups, idx, interrupted = client.audit_duplicate_tmdb_items(stop_event=self._stop_event)
                if not interrupted:
                    with self._rename_cache_lock:
                        self._emby_folder_index = idx
                        self._emby_folder_index_ts = time.monotonic()
                        self._emby_folder_index_wall_ts = time.time()
                        self._emby_folder_index_next_retry_ts = 0.0
                        self._canonical_folder_cache.clear()
                else:
                    with self._rename_cache_lock:
                        self._emby_folder_index_next_retry_ts = 0.0
            except Exception as exc:  # noqa: BLE001
                with self._rename_cache_lock:
                    self._emby_folder_index_next_retry_ts = time.monotonic() + _EMBY_FOLDER_INDEX_RETRY_COOLDOWN
                logger.debug(f"[LibraryGuard] 后台预热 Emby 目录索引失败（已冷却退避）: {sanitize_secret_text(str(exc))}")
            finally:
                if client is not None:
                    client.close()

        self._submit_bg_task("emby_folder_index_refresh", _do_refresh)

    def _make_folder_existence_checker(
        self,
        media_type: str,
        tmdb_id: int,
    ) -> Any:
        """
        构造零网络 IO 的目录存活性校验器：
          - local 存储优先直查本地磁盘（真值，不被 6 小时 Emby 缓存覆盖）；
          - 非 local 存储（115/云盘等）绝不查本地磁盘，改用新鲜 Emby 目录索引 + 扫描时间戳判定：
            若目录在 Emby 存活则 True；若未出现在 Emby（含整部作品已被删除）且最后入库早于上次扫描前 10 分钟则 False。
        """
        norm_type = normalize_media_type(media_type)
        key = (norm_type, int(tmdb_id))
        emby_live_names: Optional[Set[str]] = None
        emby_wall_ts = 0.0
        with self._rename_cache_lock:
            if (
                self._emby_folder_index_ts > 0.0
                and (time.monotonic() - self._emby_folder_index_ts) < _EMBY_FOLDER_INDEX_TTL
            ):
                # 新鲜扫描下即使 key 不在索引中也设为空集合，避免已删整部剧被当作未知而复活
                emby_live_names = set(self._emby_folder_index.get(key) or ())
                emby_wall_ts = float(self._emby_folder_index_wall_ts or 0.0)
        host_tz = _resolve_host_tz()

        def _checker(storage: str, full_dir: str, folder_name: str, latest_date: str = "") -> Optional[bool]:
            st = str(storage or "local").strip().lower()
            if st == "local":
                if os.path.isdir(full_dir):
                    return True
                parent = os.path.dirname(full_dir.rstrip("/"))
                if parent and os.path.isdir(parent):
                    return False
                # 本地路径不可见时，再参考 Emby 新鲜索引
            if emby_live_names is not None:
                if folder_name in emby_live_names:
                    return True
                latest_ts = _parse_sub_timestamp(latest_date, tz=host_tz)
                if latest_ts is not None and emby_wall_ts > 0.0 and latest_ts < (emby_wall_ts - _EMBY_FOLDER_ABSENT_MARGIN_SEC):
                    return False
                return None
            return None

        return _checker

    def _resolve_canonical_folder_for_rename(
        self,
        *,
        media_type: str,
        tmdb_id: int,
        target_parent_dir: str,
        cfg: GuardConfig,
    ) -> Optional[str]:
        norm_type = normalize_media_type(media_type)
        norm_parent = str(target_parent_dir or "").replace("\\", "/").strip().rstrip("/")
        if norm_type not in ("tv", "movie") or not tmdb_id or not norm_parent:
            return None

        cache_key = (norm_type, int(tmdb_id), norm_parent)
        now = time.monotonic()
        need_emby_warmup = False
        cache_hit = False
        cached_val: Optional[str] = None
        with self._rename_cache_lock:
            if (
                (self._emby_folder_index_ts <= 0.0 or (now - self._emby_folder_index_ts) >= _EMBY_FOLDER_INDEX_TTL)
                and now >= self._emby_folder_index_next_retry_ts
            ):
                need_emby_warmup = True
            hit = self._canonical_folder_cache.get(cache_key)
            if hit is not None and now < hit[0]:
                cache_hit = True
                cached_val = hit[1]

        # 释放 _rename_cache_lock 后再提交后台预热，避免嵌套持锁 _rename_cache_lock -> _dl_pool_lock
        if need_emby_warmup:
            self._refresh_emby_folder_index_bg(cfg)
        if cache_hit:
            return cached_val

        rows = self._load_show_transfer_rows_fast(int(tmdb_id), norm_type)
        checker = self._make_folder_existence_checker(norm_type, int(tmdb_id))
        chosen = choose_canonical_folder_from_history(
            rows,
            media_type=norm_type,
            tmdb_id=int(tmdb_id),
            target_parent_dir=norm_parent,
            existing_folder_checker=checker,
        )

        with self._rename_cache_lock:
            cur_now = time.monotonic()
            for k in [k for k, (exp, _v) in self._canonical_folder_cache.items() if exp <= cur_now]:
                self._canonical_folder_cache.pop(k, None)
            if len(self._canonical_folder_cache) >= _CANONICAL_FOLDER_CACHE_MAX and cache_key not in self._canonical_folder_cache:
                oldest = min(self._canonical_folder_cache, key=lambda k: self._canonical_folder_cache[k][0])
                self._canonical_folder_cache.pop(oldest, None)
            self._canonical_folder_cache[cache_key] = (cur_now + _CANONICAL_FOLDER_CACHE_TTL, chosen)
        return chosen

    def _record_rename_align_bg(
        self,
        *,
        tmdb_id: int,
        media_type: str,
        old_folder: str,
        canonical_folder: str,
        cfg: GuardConfig,
    ) -> None:
        dedup_key = (int(tmdb_id), old_folder, canonical_folder)
        now = time.monotonic()
        with self._rename_cache_lock:
            for k in [k for k, exp in self._rename_align_dedup.items() if exp <= now]:
                self._rename_align_dedup.pop(k, None)
            if dedup_key in self._rename_align_dedup:
                return
            if len(self._rename_align_dedup) >= _DEDUP_CACHE_MAX:
                oldest = min(self._rename_align_dedup, key=lambda k: self._rename_align_dedup[k])
                self._rename_align_dedup.pop(oldest, None)
            self._rename_align_dedup[dedup_key] = now + 600.0

        def _persist() -> None:
            rec = {
                "time": _now_str(),
                "tmdb_id": int(tmdb_id),
                "media_type": media_type,
                "rendered_folder": old_folder,
                "aligned_folder": canonical_folder,
            }
            with self._data_lock:
                hist = self._load_list_data("recent_rename_aligns")
                hist.insert(0, rec)
                self.save_data("recent_rename_aligns", hist[:_MAX_RECENT_RENAME_ALIGNS])
            if cfg.notify:
                type_lbl = "剧集" if media_type == "tv" else "电影"
                self._send_notify(
                    "媒体库守护：已自动防目录分裂",
                    f"{type_lbl}（TMDB {tmdb_id}）译名变为「{old_folder}」，"
                    f"已自动对齐至库内已有目录「{canonical_folder}」，避免产生重复目录并确保洗版原地覆盖。",
                )

        self._submit_bg_task(f"rename_align_log:{tmdb_id}:{_short_id(canonical_folder)}", _persist)

    @_register_optional_event(_EVENT_TRANSFER_RENAME)
    def handle_transfer_rename(self, event: Event) -> None:
        """
        整理重命名钩子（零阻塞）：当 TMDB 改名导致新渲染目录名与库内同 TMDB 存活主目录不一致时，
        自动对齐回已有目录与文件名前缀，从源头防止一剧分成两个目录。
        """
        cfg = self._snapshot_config()
        if not cfg.enabled or not cfg.enable_rename_align or self._stop_event.is_set():
            return
        if not event or not event.event_data:
            return
        data = event.event_data
        if getattr(data, "updated", False):
            return
        if not _field_of(data, "source_path") and not _field_of(data, "source_item"):
            return
        base_path = _field_of(data, "path")
        render_str = str(_field_of(data, "render_str") or "").strip()
        rename_dict = _field_of(data, "rename_dict")
        if base_path is None or not render_str or not isinstance(rename_dict, dict):
            return

        tid = parse_tmdb_id(rename_dict.get("tmdbid") if rename_dict.get("tmdbid") is not None else rename_dict.get("tmdb_id"))
        mtype = normalize_media_type(rename_dict.get("type"))
        if tid is None or mtype not in ("tv", "movie"):
            return

        cur_title = str(rename_dict.get("title") or "").strip()
        cur_title_year = str(rename_dict.get("title_year") or "").strip()
        ctx = extract_render_target_folder_context(
            str(base_path),
            render_str,
            media_type=mtype,
            current_title=cur_title,
            current_title_year=cur_title_year,
        )
        if ctx is None:
            return
        target_parent_dir, folder_idx, rendered_folder = ctx

        canonical_folder = self._resolve_canonical_folder_for_rename(
            media_type=mtype,
            tmdb_id=int(tid),
            target_parent_dir=target_parent_dir,
            cfg=cfg,
        )
        if not canonical_folder or canonical_folder == rendered_folder:
            return

        aligned = align_rendered_transfer_path(
            render_str,
            folder_idx=folder_idx,
            current_title=cur_title,
            canonical_folder=canonical_folder,
        )
        if not aligned:
            return

        data.updated = True
        data.updated_str = aligned
        data.source = self.__class__.__name__
        logger.info(
            f"[LibraryGuard] 同 TMDB({tid}) 目录防分裂对齐：{rendered_folder} -> {canonical_folder}"
        )
        self._record_rename_align_bg(
            tmdb_id=int(tid),
            media_type=mtype,
            old_folder=rendered_folder,
            canonical_folder=canonical_folder,
            cfg=cfg,
        )

    def _check_transfer_folder_split_bg(
        self,
        *,
        tmdb_id: int,
        media_type: str,
        dest_path: str,
        dest_storage: str,
        title: str,
        cfg: GuardConfig,
    ) -> None:
        """整理完成后异步核查同一存储、同一父目录下同一 TMDB ID 是否分裂出了多个存活目录，检出则立即告警。"""
        def _do_check() -> None:
            extracted = extract_media_root_folder(dest_path, media_type=media_type)
            if extracted is None:
                return
            p_dir, cur_folder = extracted
            norm_storage = str(dest_storage or "local").strip().lower()
            cur_full_dir = f"{p_dir}/{cur_folder}"
            rows = self._load_show_transfer_rows_fast(int(tmdb_id), media_type)
            # 严格限定为同一存储 + 同一父目录，避免将其他媒体库/存储的记录错归到当前父目录
            scoped_rows: List[Dict[str, Any]] = []
            for r in rows:
                if str(r.get("dest") or "") == dest_path:
                    continue
                r_st = str(r.get("dest_storage") or "local").strip().lower()
                if r_st != norm_storage:
                    continue
                r_ext = extract_media_root_folder(
                    str(r.get("dest") or ""),
                    media_type=media_type,
                    is_dir=r.get("dest_is_dir") if "dest_is_dir" in r else None,
                )
                if r_ext is not None and r_ext[0] == p_dir:
                    scoped_rows.append(r)

            synthetic_cur = {
                "status": True,
                "type": "电视剧" if media_type == "tv" else "电影",
                "tmdb_id": int(tmdb_id),
                "dest": dest_path,
                "dest_storage": norm_storage,
                "date": _now_str(),
            }
            all_rows = [synthetic_cur] + scoped_rows

            checker_raw = self._make_folder_existence_checker(media_type, int(tmdb_id))

            def _hist_checker(st: str, full_dir: str, fname: str, latest_date: str = "") -> Optional[bool]:
                # 刚写入的当前存储+目录一定存活，不能被稍早的 Emby 缓存误判为不存在
                if str(st or "local").strip().lower() == norm_storage and full_dir == cur_full_dir:
                    return True
                return checker_raw(st, full_dir, fname, latest_date)

            dups = audit_duplicate_tmdb_folders_in_history(
                all_rows,
                existing_folder_checker=_hist_checker,
            )
            if not dups:
                return
            finding = dups[0]
            fid = str(finding["id"])
            with self._data_lock:
                dismissed = set(str(x) for x in (self.get_data("dismissed_findings") or []))
                if fid in dismissed:
                    return
                audit = self._load_dict_data("last_audit")
                dup_list = [x for x in (audit.get("duplicate_tmdb_findings") or []) if str(x.get("id") or "") != fid]
                finding_rec = dict(finding, detected_at=_now_str())
                dup_list.insert(0, finding_rec)
                audit["duplicate_tmdb_findings"] = dup_list[:30]
                self.save_data("last_audit", audit)

            now = time.monotonic()
            with self._rename_cache_lock:
                for k in [k for k, exp in self._split_notify_dedup.items() if exp <= now]:
                    self._split_notify_dedup.pop(k, None)
                if fid in self._split_notify_dedup:
                    return
                if len(self._split_notify_dedup) >= _DEDUP_CACHE_MAX:
                    oldest = min(self._split_notify_dedup, key=lambda k: self._split_notify_dedup[k])
                    self._split_notify_dedup.pop(oldest, None)
                self._split_notify_dedup[fid] = now + 86400.0

            if cfg.notify:
                self._send_notify(
                    "媒体库守护：检测到同作品目录分裂",
                    f"作品：{title or finding.get('title') or f'TMDB:{tmdb_id}'}\n"
                    f"详情：{finding['summary']}\n"
                    f"父目录：{p_dir}\n"
                    f"建议核查后清理多余旧目录，可在插件详情页标记已知悉。",
                )

        self._submit_bg_task(f"folder_split:{media_type}:{tmdb_id}", _do_check)

    # ------------------------------------------------------------------
    # 模块 E：同路径 .strm 覆盖自动刷新 MediaInfoKeeper
    # ------------------------------------------------------------------

    @eventmanager.register(EventType.TransferComplete)
    def handle_transfer_complete(self, event: Event) -> None:
        cfg = self._snapshot_config()
        if not cfg.enabled or self._stop_event.is_set():
            return
        if not event or not event.event_data:
            return

        if cfg.enable_strm_sync and cfg.strm_root:
            self._schedule_debounced_strm_sync()

        # 清理该作品的主目录缓存，并按需执行实时目录分裂检测
        data = event.event_data
        mediainfo = _field_of(data, "mediainfo")
        transferinfo = _field_of(data, "transferinfo")
        if mediainfo is not None or transferinfo is not None:
            mtype = normalize_media_type(_field_of(mediainfo, "type"))
            tid = extract_tmdb_id_from_record(
                {
                    "tmdb_id": _field_of(mediainfo, "tmdb_id") if mediainfo is not None else None,
                    "media_source": _field_of(mediainfo, "media_source") if mediainfo is not None else None,
                    "media_id": _field_of(mediainfo, "media_id") if mediainfo is not None else None,
                }
            )
            if tid is not None and mtype in ("tv", "movie"):
                with self._rename_cache_lock:
                    for k in [k for k in self._canonical_folder_cache if k[0] == mtype and k[1] == int(tid)]:
                        self._canonical_folder_cache.pop(k, None)
                if cfg.enable_duplicate_folder_guard and transferinfo is not None:
                    target_item = _field_of(transferinfo, "target_item")
                    dest_path = str(_field_of(target_item, "path") or "").strip()
                    dest_storage = str(_field_of(target_item, "storage") or "local").strip()
                    title = str(_field_of(mediainfo, "title") or "").strip()
                    if dest_path:
                        self._check_transfer_folder_split_bg(
                            tmdb_id=int(tid),
                            media_type=mtype,
                            dest_path=dest_path,
                            dest_storage=dest_storage,
                            title=title,
                            cfg=cfg,
                        )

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
                if cfg.notify and trigger in ("schedule", "transfer"):
                    self._send_notify("媒体库守护：.strm 媒体信息刷新部分失败", msg)
            elif submitted > 0:
                logger.info(f"[LibraryGuard] {msg}")
            return {"success": failed_batches == 0, "message": msg, "summary": summary}
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc))
            logger.error(f"[LibraryGuard] .strm 刷新异常: {safe_err}")
            self._set_last_status("error", f".strm 刷新失败：{safe_err}")
            if self._snapshot_config().notify and trigger in ("schedule", "transfer"):
                self._send_notify("媒体库守护：.strm 媒体信息刷新失败", f".strm 刷新异常：{safe_err}")
            return {"success": False, "message": safe_err}
        finally:
            if client is not None:
                client.close()
            self._strm_lock.release()

    # ------------------------------------------------------------------
    # 模块 F：定时/手动健康巡检（跨季错归、订阅检查、Emby 杜比视界 P5）
    # ------------------------------------------------------------------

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
            variety_tids: Set[int] = set()
            for tid in sorted(tv_tids)[:80]:
                if self._stop_event.is_set():
                    break
                seasons = self._get_tmdb_seasons_cached(tid)
                if seasons:
                    tmdb_seasons_map[tid] = seasons
                if cfg.enable_variety_guard and self._is_variety_tmdb_cached(tid):
                    variety_tids.add(tid)

            raw_cross_findings = audit_transfer_history_rows(
                transfer_rows,
                tmdb_seasons_by_id=tmdb_seasons_map,
                variety_tmdb_ids=variety_tids if cfg.enable_variety_guard else set(),
                enable_variety_audit=cfg.enable_variety_guard,
                extra_learned_tokens=self._get_active_learned_tokens() if cfg.enable_variety_guard else (),
            )
            with self._data_lock:
                dismissed_early = set(str(x) for x in (self.get_data("dismissed_findings") or []))

            cross_records: List[Dict[str, Any]] = []
            audit_llm_failed = False
            for f in raw_cross_findings:
                if self._stop_event.is_set():
                    break
                if f.finding_id in dismissed_early:
                    continue
                ai_note = ""
                is_confirmed = True
                if cfg.enable_llm and not audit_llm_failed and f.kind == "multi_year_same_season" and f.tmdb_id in tmdb_seasons_map:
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
                        if v.parsed_ok:
                            if not v.is_real_misroute and v.confidence == "high":
                                is_confirmed = False
                            elif v.is_real_misroute and v.reason:
                                ai_note = v.reason
                    except Exception as exc:  # noqa: BLE001
                        audit_llm_failed = True
                        logger.warning(f"[LibraryGuard] 跨季异常大模型复核失败 ({f.title}): {sanitize_secret_text(str(exc))}")
                elif cfg.enable_llm and not audit_llm_failed and f.kind == "variety_extra_in_main_season":
                    try:
                        v_eps = self._get_tmdb_episodes_cached(f.tmdb_id, f.season) if (f.tmdb_id and f.season is not None) else []
                        sys_p, user_p = build_audit_finding_verify_prompt(
                            kind=f.kind,
                            title=f.title,
                            tmdb_id=f.tmdb_id,
                            season=f.season,
                            summary=f.summary,
                            sample_paths=f.sample_paths,
                            tmdb_seasons=tmdb_seasons_map.get(f.tmdb_id, ()),
                            season_episodes=v_eps,
                        )
                        av = parse_audit_finding_verify_response(
                            self._call_llm_sync(sys_p, user_p, cfg, tool_runtime=self._build_tool_runtime())
                        )
                        if av.parsed_ok:
                            if not av.is_real_issue and av.confidence == "high":
                                is_confirmed = False
                            elif av.is_real_issue and av.reason:
                                ai_note = av.reason
                    except Exception as exc:  # noqa: BLE001
                        audit_llm_failed = True
                        logger.warning(f"[LibraryGuard] 存量综艺非正片巡检大模型复核失败 ({f.title}): {sanitize_secret_text(str(exc))}")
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
            variety_sub_ep_map: Dict[Tuple[int, int], List[TmdbEpisodeInfo]] = {}
            for s in sub_rows:
                if self._stop_event.is_set():
                    break
                tid = extract_tmdb_id_from_record(s)
                s_season = parse_season_number(s.get("season"))
                if (
                    cfg.enable_variety_guard
                    and tid is not None
                    and not is_full_or_non_tv_wash_subscription(s)
                    and str(s.get("state") or "").strip().upper() not in ("S", "STOPPED")
                    and is_tv_or_unspecified_media_type(s.get("type"))
                ):
                    if tid in variety_tids or self._is_variety_tmdb_cached(tid, category=str(s.get("media_category") or "")):
                        variety_tids.add(tid)
                        if s_season is not None and s_season >= 1 and (tid, s_season) not in variety_sub_ep_map:
                            v_eps = self._get_tmdb_episodes_cached(tid, s_season)
                            if v_eps:
                                variety_sub_ep_map[(tid, s_season)] = v_eps
                if (
                    tid is not None
                    and not is_full_or_non_tv_wash_subscription(s)
                    and str(s.get("state") or "").strip().upper() not in ("S", "STOPPED")
                    and s_season == 1
                    and compute_effective_missing_episodes(s) > 0
                    and int(s.get("total_episode") or 0) >= 20
                    and tid not in sub_ep_map
                ):
                    eps = self._get_tmdb_episodes_cached(tid, 1)
                    if eps:
                        sub_ep_map[tid] = eps
            sub_findings = audit_subscriptions(
                sub_rows,
                season1_episodes_by_tmdb=sub_ep_map,
                variety_tmdb_ids=variety_tids if cfg.enable_variety_guard else set(),
                variety_season_episodes_by_key=variety_sub_ep_map if cfg.enable_variety_guard else {},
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

            # 3) Emby 杜比视界 Profile 5 只读统计 + 同 TMDB 重复目录全库巡检
            dv_stats: Dict[str, Any] = {"total_scanned": 0, "p5_count": 0, "samples": [], "error": ""}
            dup_records: List[Dict[str, Any]] = []
            emby_dup_checked = False
            emby_interrupted = False
            try:
                client, server_name = self._create_emby_client(cfg.media_server)
                dv_stats = client.audit_dv_profile5(stop_event=self._stop_event)
                dv_stats["server"] = server_name
                dv_stats["error"] = ""
                if cfg.enable_duplicate_folder_guard or cfg.enable_rename_align:
                    emby_dups, emby_folder_idx, emby_interrupted = client.audit_duplicate_tmdb_items(
                        stop_event=self._stop_event
                    )
                    if not emby_interrupted:
                        with self._rename_cache_lock:
                            self._emby_folder_index = emby_folder_idx
                            self._emby_folder_index_ts = time.monotonic()
                            self._emby_folder_index_wall_ts = time.time()
                            self._emby_folder_index_next_retry_ts = 0.0
                            self._canonical_folder_cache.clear()
                        if cfg.enable_duplicate_folder_guard:
                            emby_dup_checked = True
                            now_dup_s = _now_str()
                            dup_records = [dict(d, detected_at=now_dup_s) for d in emby_dups]
            except Exception as exc:  # noqa: BLE001
                dv_stats["error"] = sanitize_secret_text(str(exc))

            # 若未配置或无法连接 Emby，回退基于近期整理历史检测同 TMDB 重复目录
            if cfg.enable_duplicate_folder_guard and not emby_dup_checked and not emby_interrupted and not self._stop_event.is_set():
                hist_dups = audit_duplicate_tmdb_folders_in_history(transfer_rows)
                now_dup_s = _now_str()
                dup_records = [dict(d, detected_at=now_dup_s) for d in hist_dups]

            with self._data_lock:
                dismissed = set(str(x) for x in (self.get_data("dismissed_findings") or []))
                active_cross = [r for r in cross_records if r["id"] not in dismissed]
                active_sub = [r for r in sub_records if r["id"] not in dismissed]
                if emby_interrupted:
                    prev_audit = self._load_dict_data("last_audit")
                    active_dup = [
                        r for r in (prev_audit.get("duplicate_tmdb_findings") or [])
                        if str(r.get("id") or "") not in dismissed
                    ]
                else:
                    active_dup = [r for r in dup_records if r["id"] not in dismissed]
                audit_snapshot = {
                    "time": _now_str(),
                    "trigger": trigger,
                    "transfer_rows_scanned": len(transfer_rows),
                    "cross_season_findings": active_cross,
                    "subscription_findings": active_sub,
                    "duplicate_tmdb_findings": active_dup,
                    "dv_p5": dv_stats,
                }
                self.save_data("last_audit", audit_snapshot)

            msg = (
                f"巡检完成：扫描近期整理 {len(transfer_rows)} 条，"
                f"跨季异常 {len(active_cross)} 项，重复目录 {len(active_dup)} 项，订阅提醒 {len(active_sub)} 项，"
                f"Emby 杜比视界 P5 共 {dv_stats.get('p5_count', 0)} 项。"
            )
            if dv_stats.get("error"):
                self._set_last_status("warning", f"{msg}（Emby 连接异常：{dv_stats['error']}）")
            else:
                self._set_last_status("info", msg)

            if cfg.notify and trigger == "schedule" and (active_cross or active_sub or active_dup):
                lines = [msg]
                for c in active_cross[:6]:
                    lines.append(f"- [跨季] {c['title']} S{int(c.get('season') or 0):02d}：{c['summary']}")
                for d in active_dup[:6]:
                    lines.append(f"- [重复目录] {d['title']}：{d['summary']}")
                for s in active_sub[:6]:
                    lines.append(f"- [订阅] {s['title']}：{s['summary']}")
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
        dest_fi = _field_of(r, "dest_fileitem")
        dest_fi_type = str(_field_of(dest_fi, "type") or "").strip().lower() if dest_fi is not None else ""
        row = {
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
            "src_storage": _field_of(r, "src_storage"),
            "dest": _field_of(r, "dest"),
            "dest_storage": _field_of(r, "dest_storage"),
            "date": _field_of(r, "date"),
        }
        if dest_fi_type in ("dir", "file"):
            row["dest_is_dir"] = dest_fi_type == "dir"
        return row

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
            return [cls._normalize_transfer_row(r) for r in rows][:max_rows]
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 读取整理记录失败: {exc}")
            return []

    @staticmethod
    def _normalize_sub_row(s: Any) -> Dict[str, Any]:
        return {
            "id": _field_of(s, "id"),
            "name": _field_of(s, "name"),
            "year": _field_of(s, "year"),
            "type": _field_of(s, "type"),
            "season": _field_of(s, "season"),
            "resolution": _field_of(s, "resolution"),
            "quality": _field_of(s, "quality"),
            "effect": _field_of(s, "effect"),
            "include": _field_of(s, "include"),
            "exclude": _field_of(s, "exclude"),
            "media_category": _field_of(s, "media_category"),
            "state": _field_of(s, "state"),
            "date": _field_of(s, "date"),
            "last_update": _field_of(s, "last_update"),
            "last_search": _field_of(s, "last_search"),
            "sites": _field_of(s, "sites"),
            "best_version": bool(_field_of(s, "best_version")),
            "best_version_full": bool(_field_of(s, "best_version_full")),
            "start_episode": _field_of(s, "start_episode"),
            "lack_episode": _field_of(s, "lack_episode"),
            "total_episode": _field_of(s, "total_episode"),
            "note": _field_of(s, "note"),
            "episode_priority": _field_of(s, "episode_priority"),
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
        if cfg.enable_transfer_retry:
            services.append(
                {
                    "id": f"{self.__class__.__name__}_transfer_retry",
                    "name": "媒体库守护失败整理自动重试",
                    "trigger": IntervalTrigger(minutes=cfg.transfer_retry_interval_minutes, timezone=settings.TZ),
                    "func": self._scheduled_transfer_retry_job,
                    "kwargs": {},
                }
            )
        return services

    # ------------------------------------------------------------------
    # 模块 G：综艺闭环自强化（样本提炼 + 200 条正片零误伤回归 + 日志缺集自诊）
    # ------------------------------------------------------------------

    @staticmethod
    def _resolve_log_dir() -> str:
        log_path = getattr(settings, "LOG_PATH", None)
        if log_path:
            return str(log_path)
        cfg_path = getattr(settings, "CONFIG_PATH", None)
        if cfg_path:
            return str(Path(cfg_path) / "logs")
        return ""

    def run_variety_self_learning(self, *, trigger: str = "manual") -> Dict[str, Any]:
        """
        执行一次综艺闭环自强化：
          1. 从搜索候选/提交文件清单/整理失败观测样本中提炼新的非正片修饰词（规则聚类 + 可选大模型归纳），
             强制通过「近期 200 条真实正片零误伤回归 + 禁学词表 + 用户白名单」闸门后持久化；
          2. 针对已过 TMDB 播出日仍缺集的活跃综艺订阅，结合观测样本与 MoviePilot 尾部日志做缺集自诊。
        """
        if not self._learn_lock.acquire(blocking=False):
            return {"success": False, "message": "已有综艺自学习任务正在运行，请稍后再试"}

        cfg = self._snapshot_config()
        try:
            with self._data_lock:
                observations = self._load_list_data("variety_observations")
                learned_rows = self._load_list_data("learned_variety_extra_tokens")
                whitelist = [str(w).strip() for w in (self.get_data("variety_token_whitelist") or []) if str(w or "").strip()]
                dismissed = set(str(x) for x in (self.get_data("dismissed_findings") or []))

            active_learned = [
                str(r.get("token") or "").strip()
                for r in learned_rows
                if isinstance(r, dict) and r.get("status") == "applied" and str(r.get("token") or "").strip()
            ]
            sub_rows = self._load_active_subscriptions()
            all_show_titles: List[str] = []
            seen_st: Set[str] = set()

            def _add_show_title(t: Any) -> None:
                s_val = str(t or "").strip()
                if s_val and s_val.lower() not in seen_st:
                    seen_st.add(s_val.lower())
                    all_show_titles.append(s_val)

            for s in sub_rows:
                _add_show_title(s.get("name"))
                tid_s = extract_tmdb_id_from_record(s)
                if tid_s is not None:
                    with self._tmdb_cache_lock:
                        en_hit = self._tmdb_en_title_cache.get(int(tid_s))
                    if en_hit is not None and en_hit[1]:
                        _add_show_title(en_hit[1])
            for o in observations:
                _add_show_title(o.get("title"))

            main_files = self._collect_regression_filenames(limit=200)

            # 1) 提炼候选新非正片修饰词（强制对比证据 + 可选大模型归纳且须锚定观测样本）
            llm_failed = False
            candidates = extract_candidate_extra_tokens_from_observations(
                observations,
                existing_learned=active_learned,
                min_occurrences=2,
            )
            if cfg.enable_llm and len(observations) >= 3 and not self._stop_event.is_set():
                try:
                    sys_p, user_p = build_variety_learning_prompt(
                        observations,
                        existing_learned=active_learned,
                        whitelist=whitelist,
                    )
                    raw_llm = self._call_llm_sync(sys_p, user_p, cfg)
                    llm_cands = parse_variety_learning_response(raw_llm)
                    seen_c = {c.token.lower() for c in candidates}
                    for lc in llm_cands:
                        if lc.token.lower() in seen_c:
                            continue
                        # 大模型提炼词同样必须真实出现在 >= 2 条观测样本中且存在同集正片对比证据
                        if not verify_token_grounded_in_observations(
                            lc.token,
                            observations,
                            min_occurrences=2,
                            require_contrastive=True,
                        ):
                            continue
                        candidates.append(lc)
                        seen_c.add(lc.token.lower())
                except Exception as exc:  # noqa: BLE001
                    llm_failed = True
                    logger.warning(f"[LibraryGuard] 综艺自学习调用大模型失败: {sanitize_secret_text(str(exc))}")

            # 1b) 开启大模型时，所有候选词（含规则聚类词与大模型初提词）均必须过「大模型语义终审」，失败/异常时宁漏勿错不入库
            if cfg.enable_llm and candidates and not self._stop_event.is_set():
                if llm_failed:
                    candidates = []
                else:
                    try:
                        sys_rev, user_rev = build_variety_token_review_prompt(
                            candidates,
                            show_titles=all_show_titles,
                            existing_learned=active_learned,
                            whitelist=whitelist,
                        )
                        raw_rev = self._call_llm_sync(sys_rev, user_rev, cfg)
                        approved_cands = parse_variety_token_review_response(raw_rev, candidates)
                        candidates = approved_cands if approved_cands is not None else []
                    except Exception as exc:  # noqa: BLE001
                        llm_failed = True
                        candidates = []
                        logger.warning(f"[LibraryGuard] 综艺候选词大模型语义终审失败（本轮不写入未审词条）: {sanitize_secret_text(str(exc))}")

            newly_learned: List[Dict[str, Any]] = []
            rejected_notes: List[str] = []
            working_existing = list(active_learned)
            for cand in candidates:
                val = validate_learned_extra_token(
                    cand.token,
                    main_filenames=main_files,
                    show_titles=all_show_titles,
                    existing_learned=working_existing,
                    whitelist=whitelist,
                )
                if not val.passed:
                    rejected_notes.append(f"{cand.token}: {val.reason}")
                    continue
                rec = {
                    "id": f"ltok:{_short_id(val.normalized_token.lower())}",
                    "token": val.normalized_token,
                    "lang": val.lang,
                    "reason": cand.reason,
                    "samples": list(cand.samples[:3]),
                    "learned_at": _now_str(),
                    "status": "applied",
                }
                newly_learned.append(rec)
                working_existing.append(val.normalized_token)

            if newly_learned:
                with self._data_lock:
                    # 落盘前重读最新白名单与已加白词条，彻底消除与 api_rollback_learned_token 的 TOCTOU 竞态
                    cur_rows = self._load_list_data("learned_variety_extra_tokens")
                    live_wl = {
                        str(w).strip().lower()
                        for w in (self.get_data("variety_token_whitelist") or [])
                        if str(w or "").strip()
                    }
                    live_wl.update(
                        str(r.get("token") or "").strip().lower()
                        for r in cur_rows
                        if isinstance(r, dict) and r.get("status") == "whitelisted" and str(r.get("token") or "").strip()
                    )
                    newly_learned = [r for r in newly_learned if r["token"].lower() not in live_wl]
                    if newly_learned:
                        new_tokens_l = {r["token"].lower() for r in newly_learned}
                        cur_rows = [r for r in cur_rows if str(r.get("token") or "").strip().lower() not in new_tokens_l]
                        cur_rows = newly_learned + cur_rows
                        self.save_data("learned_variety_extra_tokens", cur_rows[:80])
                        self._learned_tokens_cache = None

            # 2) 活跃综艺「已过播出日仍缺集」自诊（观测样本 + MoviePilot 尾部日志）
            variety_tids: Set[int] = set()
            v_eps_by_key: Dict[Tuple[int, int], List[TmdbEpisodeInfo]] = {}
            sub_by_id: Dict[int, Dict[str, Any]] = {}
            for s in sub_rows:
                if self._stop_event.is_set():
                    break
                sid = int(s.get("id") or 0)
                if sid > 0:
                    sub_by_id[sid] = s
                tid = extract_tmdb_id_from_record(s)
                season = parse_season_number(s.get("season"))
                if (
                    tid is not None
                    and season is not None
                    and season >= 1
                    and not is_full_or_non_tv_wash_subscription(s)
                    and str(s.get("state") or "").strip().upper() not in ("S", "STOPPED")
                    and is_tv_or_unspecified_media_type(s.get("type"))
                ):
                    if self._is_variety_tmdb_cached(tid, category=str(s.get("media_category") or "")):
                        variety_tids.add(tid)
                        if (tid, season) not in v_eps_by_key:
                            eps = self._get_tmdb_episodes_cached(tid, season)
                            if eps:
                                v_eps_by_key[(tid, season)] = eps

            today_local = datetime.now(_resolve_host_tz()).date()
            overdue_list = find_overdue_variety_subscriptions(
                sub_rows,
                variety_tmdb_ids=variety_tids,
                episodes_by_key=v_eps_by_key,
                today=today_local,
            )
            log_dir = self._resolve_log_dir()
            diag_records: List[Dict[str, Any]] = []
            for ov in overdue_list[:5]:
                if self._stop_event.is_set():
                    break
                fid = f"vdiag:{ov.sub_id}:s{ov.season:02d}:{ov.latest_aired_date}"
                if fid in dismissed:
                    continue
                sub_obj = sub_by_id.get(ov.sub_id) or {}
                sub_ex = str(sub_obj.get("exclude") or "").strip()
                en_t = self._get_tmdb_en_title_cached(ov.tmdb_id, ov.title)
                kws = [k for k in (ov.title, en_t) if len(k) >= 2]
                log_lines = extract_relevant_log_lines(log_dir, keywords=kws, max_lines=20) if log_dir else []
                show_obs = [o for o in observations if int(o.get("tmdb_id") or 0) == ov.tmdb_id][:12]
                season_eps = v_eps_by_key.get((ov.tmdb_id, ov.season)) or []

                diag: Optional[Any] = None
                llm_diag_decided = False
                if cfg.enable_llm and not llm_failed and (log_lines or show_obs):
                    try:
                        sys_p, user_p = build_variety_missing_diag_prompt(
                            ov,
                            sub_exclude=sub_ex,
                            observations=show_obs,
                            log_lines=log_lines,
                            season_episodes=season_eps,
                        )
                        raw_d = self._call_llm_sync(sys_p, user_p, cfg)
                        diag, parsed_ok = parse_variety_missing_diag_response_ex(
                            raw_d,
                            ov,
                            log_sample_count=len(log_lines),
                            obs_sample_count=len(show_obs),
                        )
                        llm_diag_decided = parsed_ok
                    except Exception as exc:  # noqa: BLE001
                        llm_failed = True
                        logger.warning(f"[LibraryGuard] 综艺缺集自诊大模型失败 ({ov.title}): {sanitize_secret_text(str(exc))}")
                if not llm_diag_decided:
                    diag = diagnose_overdue_variety_deterministic(
                        ov,
                        sub_exclude=sub_ex,
                        observations=show_obs,
                        log_lines=log_lines,
                        season_episodes=season_eps,
                    )
                if diag is not None:
                    diag_records.append(
                        {
                            "id": fid,
                            "sub_id": diag.sub_id,
                            "tmdb_id": diag.tmdb_id,
                            "title": diag.title,
                            "season": diag.season,
                            "root_cause": diag.root_cause,
                            "summary": diag.summary,
                            "suggested_whitelist_token": diag.suggested_whitelist_token,
                            "log_sample_count": diag.log_sample_count,
                            "obs_sample_count": diag.obs_sample_count,
                            "detected_at": _now_str(),
                        }
                    )

            with self._data_lock:
                self.save_data("variety_diagnosis_findings", diag_records[:30])

            msg = (
                f"综艺自学习完成：分析观测样本 {len(observations)} 条，"
                f"新增通过零误伤回归词条 {len(newly_learned)} 个，"
                f"检出缺集自诊 {len(diag_records)} 项。"
            )
            if cfg.notify and (newly_learned or (trigger == "schedule" and diag_records)):
                lines = [msg]
                for nl in newly_learned[:6]:
                    lines.append(f"- [新词条] {nl['token']}（{nl['reason']}；可在详情页一键撤回并加白）")
                for dg in diag_records[:6]:
                    lines.append(f"- [缺集自诊] {dg['title']} S{int(dg.get('season') or 0):02d}：{dg['summary']}")
                self._send_notify("媒体库守护：综艺自强化报告", "\n".join(lines))

            return {
                "success": True,
                "message": msg,
                "observations_analyzed": len(observations),
                "newly_learned": newly_learned,
                "rejected_count": len(rejected_notes),
                "diagnoses": diag_records,
            }
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc))
            logger.error(f"[LibraryGuard] 综艺自学习执行失败: {safe_err}")
            return {"success": False, "message": safe_err}
        finally:
            self._learn_lock.release()

    # ------------------------------------------------------------------
    # 模块 I：受阻订阅大模型排查与自动松绑（查站核实 + 事务修改 + 立即重搜 + 一键还原）
    # ------------------------------------------------------------------

    def diagnose_and_unblock_subscriptions(
        self,
        *,
        trigger: str = "manual",
        max_subs: int = 8,
        force: bool = False,
    ) -> Dict[str, Any]:
        """
        排查长期无下载进展的活跃订阅：
          1. 筛选疑似受阻订阅（带限制条件且 >24h 无更新，或 >72h 无更新的缺集/电影订阅，避开新建保护期、冷却期与用户已手动撤回订阅）；
          2. 只读查站核实真实有种/0 做种分布，并模拟当前订阅字段拦掉了多少在站有种资源；
          3. 由大模型综合站内事实与 TMDB 播出进度裁决：松绑过严字段 / 补齐年份锁定识别词 / 撤回误伤托管词 / 无需改动；
          4. 高置信且开启自动松绑时经确定性校验与官方事务写入（记录还原快照），并后台触发立即重搜下载。
        """
        if not self._unblock_lock.acquire(blocking=False):
            return {"success": False, "message": "已有受阻订阅排查任务正在运行，请稍后再试"}

        cfg = self._snapshot_config()
        try:
            if not cfg.enable_llm:
                return {"success": False, "message": "未启用大模型，无法执行受阻订阅智能排查"}
            if not cfg.enable_pt_probe_for_llm:
                return {"success": False, "message": "未启用查站核实资源开关，无法安全排查受阻订阅"}

            subs = self._load_active_subscriptions()
            now_ts = time.time()
            host_tz = _resolve_host_tz()
            with self._data_lock:
                cooldowns_raw = self._load_dict_data("sub_unblock_cooldowns")
                cooldowns: Dict[str, float] = {}
                for k, v in cooldowns_raw.items():
                    try:
                        fv = float(v)
                        if now_ts - fv < 7 * 86400.0:
                            cooldowns[str(k)] = fv
                    except (TypeError, ValueError):
                        continue
                sf_ledger = self._load_list_data("sub_field_ledger")
                sub_rule_ledger = self._load_list_data("sub_rule_ledger")
                rule_ledger = self._load_list_data("rule_ledger")
                dismissed = set(str(x) for x in (self.get_data("dismissed_findings") or []))
                existing_suggestions = self._load_list_data("unblock_suggestions")

            user_rb_ids: Set[int] = {
                int(r.get("sub_id") or 0)
                for r in sf_ledger
                if isinstance(r, dict)
                and r.get("status") == "rolled_back"
                and r.get("rolled_back_by") == "manual"
                and int(r.get("sub_id") or 0) > 0
            }

            candidates = select_blocked_subscription_candidates(
                subs,
                now_ts=now_ts,
                tz=host_tz,
                cooldowns=cooldowns,
                user_rolled_back_sub_ids=user_rb_ids,
                max_subs=max_subs,
                force=force,
            )
            if not candidates:
                return {
                    "success": True,
                    "message": "检查完成：当前未发现需要排查的受阻订阅",
                    "checked": 0,
                    "unblocked": [],
                    "suggestions": [],
                }

            # 收集当前生效的插件托管识别词索引（仅允许撤回真实托管规则）
            active_rules_by_sub: Dict[int, List[str]] = {}
            active_rules_by_tmdb: Dict[int, List[str]] = {}
            for rec in sub_rule_ledger:
                if not isinstance(rec, dict) or rec.get("status") != "applied":
                    continue
                sid_r = int(rec.get("sub_id") or 0)
                tid_r = parse_tmdb_id(rec.get("tmdb_id"))
                for r_txt in rec.get("rules") or ():
                    rt = str(r_txt or "").strip()
                    if not rt:
                        continue
                    if sid_r > 0:
                        active_rules_by_sub.setdefault(sid_r, []).append(rt)
                    if tid_r is not None:
                        active_rules_by_tmdb.setdefault(tid_r, []).append(rt)
            for rec in rule_ledger:
                if not isinstance(rec, dict) or rec.get("status") != "applied":
                    continue
                tid_r = parse_tmdb_id(rec.get("tmdb_id"))
                rt = str(rec.get("rule") or "").strip()
                if rt and tid_r is not None:
                    active_rules_by_tmdb.setdefault(tid_r, []).append(rt)

            default_sub_params = self._get_default_subscribe_params()
            unblocked_items: List[Dict[str, Any]] = []
            new_suggestions: List[Dict[str, Any]] = []
            actually_checked_sub_ids: Set[int] = set()
            checked_cnt = 0
            probe_failed_cnt = 0
            consecutive_llm_errors = 0
            halted_by_llm = False
            today_s = _today_str()

            for sub in candidates:
                if self._stop_event.is_set():
                    break
                sub_id = int(sub.get("id") or 0)
                tid = extract_tmdb_id_from_record(sub)
                if sub_id <= 0 or tid is None:
                    continue
                mtype = normalize_media_type(sub.get("type"))
                is_tv = mtype != "movie"
                season = parse_season_number(sub.get("season")) if is_tv else None
                title = str(sub.get("name") or f"订阅#{sub_id}").strip()

                pt_items, pt_ok = self._probe_pt_torrents_cached(
                    tmdb_id=int(tid),
                    media_type="tv" if is_tv else "movie",
                    season=season,
                    sites=sub.get("sites"),
                    bypass_cache=force,
                )
                if not pt_ok:
                    probe_failed_cnt += 1
                    continue

                checked_cnt += 1
                target_season_arg = season if (is_tv and season is not None and season > 0) else None
                pt_summary = summarize_pt_torrents(pt_items, target_season=target_season_arg)
                filter_blocks = evaluate_sub_filter_blocks(
                    sub,
                    pt_items,
                    default_params=default_sub_params,
                    target_season=target_season_arg,
                )
                tmdb_seasons: List[TmdbSeasonInfo] = self._get_tmdb_seasons_cached(int(tid)) if is_tv else []
                season_eps: List[TmdbEpisodeInfo] = (
                    self._get_tmdb_episodes_cached(int(tid), int(season))
                    if (is_tv and season is not None and season > 0)
                    else []
                )
                is_variety = (
                    self._is_variety_tmdb_cached(int(tid), category=str(sub.get("media_category") or ""))
                    if is_tv
                    else False
                )

                relevant_managed: List[str] = []
                for r_txt in active_rules_by_sub.get(sub_id, []) + active_rules_by_tmdb.get(int(tid), []):
                    if r_txt not in relevant_managed:
                        relevant_managed.append(r_txt)

                try:
                    sys_p, user_p = build_subscription_unblock_prompt(
                        sub=sub,
                        pt_summary=pt_summary,
                        filter_blocks=filter_blocks,
                        tmdb_seasons=tmdb_seasons,
                        season_episodes=season_eps,
                        managed_rules=relevant_managed,
                        today_str=today_s,
                    )
                    raw_resp = self._call_llm_sync(sys_p, user_p, cfg, tool_runtime=self._build_tool_runtime())
                    verdict = parse_subscription_unblock_response(raw_resp)
                    consecutive_llm_errors = 0
                except Exception as exc:  # noqa: BLE001
                    consecutive_llm_errors += 1
                    logger.warning(
                        f"[LibraryGuard] 排查受阻订阅#{sub_id} ({title}) 调用大模型失败: {sanitize_secret_text(str(exc))}"
                    )
                    if consecutive_llm_errors >= 2:
                        halted_by_llm = True
                        break
                    continue

                actually_checked_sub_ids.add(sub_id)
                cooldowns[str(sub_id)] = time.time()
                if not verdict.parsed_ok or verdict.action == "no_action":
                    continue

                can_auto = bool(cfg.auto_unblock_subs and verdict.confidence == "high")
                s_tag = f" S{int(season):02d}" if (is_tv and season is not None and season > 0) else ""

                if verdict.action == "adjust_sub_fields":
                    en_t = self._get_tmdb_en_title_cached(int(tid), title) if is_tv else ""
                    validated_updates, rej_reasons = validate_sub_field_updates(
                        sub,
                        clear_fields=verdict.clear_fields,
                        set_fields=dict(verdict.set_fields),
                        pt_summary=pt_summary,
                        pt_items=pt_items,
                        show_titles=[t for t in (title, en_t) if t],
                        is_variety=is_variety,
                        mode="unblock",
                        default_params=default_sub_params,
                        target_season=target_season_arg,
                    )
                    if not validated_updates:
                        logger.info(
                            f"[LibraryGuard] 受阻订阅#{sub_id} ({title}) 字段松绑建议未通过安全校验：{'; '.join(rej_reasons)}"
                        )
                        continue

                    prev_fields = {k: str(sub.get(k) or "").strip() for k in validated_updates}
                    change_desc = self._format_sub_field_changes(validated_updates, prev_fields)
                    if can_auto:
                        if self._update_subscription_fields(
                            sub_id,
                            validated_updates,
                            expected_current=prev_fields,
                            check_expected=True,
                        ):
                            self._record_sub_field_ledger(
                                sub_id=sub_id,
                                title=title,
                                media_type="tv" if is_tv else "movie",
                                season=season,
                                tmdb_id=int(tid),
                                source="auto_unblock",
                                previous_fields=prev_fields,
                                applied_fields=validated_updates,
                                reason=verdict.reason or "站内有种资源被过严条件拦住，已自动松绑",
                            )
                            researched = False
                            if verdict.trigger_research:
                                researched = self._trigger_sub_research_bg(sub_id, str(sub.get("state") or "R"))
                            unblocked_items.append(
                                {
                                    "sub_id": sub_id,
                                    "title": f"{title}{s_tag}",
                                    "action": "adjust_sub_fields",
                                    "detail": change_desc,
                                    "reason": verdict.reason,
                                    "researched": researched,
                                }
                            )
                    else:
                        fid = f"unblock:{sub_id}:{_short_id(change_desc)}"
                        if fid not in dismissed:
                            new_suggestions.append(
                                {
                                    "id": fid,
                                    "sub_id": sub_id,
                                    "title": f"{title}{s_tag}",
                                    "summary": f"建议{change_desc}（{verdict.reason or '当前过滤条件可能挡住了在站有种资源'}）",
                                    "detected_at": _now_str(),
                                }
                            )

                elif verdict.action == "add_identifier_rule" and is_tv and season is not None and season > 0:
                    prop_rule = verdict.proposed_rule.strip()
                    if not prop_rule or not verdict.positive_samples:
                        continue
                    season_info = next((s for s in tmdb_seasons if s.season_number == season), None)
                    # TMDB 分季缺失时无法做年份锁定与同剧他季负样本校验，安全跳过
                    if season_info is None:
                        continue
                    has_offset_op = ">>" in prop_rule
                    cour_est: Optional[CourOffsetEstimate] = None
                    if has_offset_op:
                        if season != 1:
                            continue
                        s1_eps = season_eps or self._get_tmdb_episodes_cached(int(tid), 1)
                        if s1_eps:
                            sample_year = next(
                                (y for ps in verdict.positive_samples if (y := parse_year(ps)) is not None),
                                None,
                            )
                            cour_est = estimate_cour_episode_offset(
                                s1_eps,
                                target_season=1,
                                declared_season=None,
                                torrent_year=sample_year if sample_year is not None else datetime.now(host_tz).year,
                            )
                        if cour_est is None or cour_est.confidence != "exact" or cour_est.offset <= 0:
                            continue
                        exp_off = cour_est.offset
                    else:
                        exp_off = 0

                    allowed_years: Set[int] = set()
                    if season_info.air_year is not None:
                        allowed_years.add(int(season_info.air_year))
                    if has_offset_op and cour_est is not None and cour_est.cour_year is not None:
                        allowed_years.add(int(cour_est.cour_year))
                    lhs = prop_rule.split("=>", 1)[0]
                    if allowed_years and not any(str(y) in lhs for y in allowed_years):
                        continue

                    en_t = self._get_tmdb_en_title_cached(int(tid), title)
                    same_show_neg: List[str] = []
                    for other_s in tmdb_seasons:
                        if other_s.season_number <= 0 or other_s.season_number == season:
                            continue
                        oy = other_s.air_year or 2000
                        if title:
                            same_show_neg.append(f"{title}.S{other_s.season_number:02d}E01.{oy}.2160p.mkv")
                        if en_t and en_t != title:
                            same_show_neg.append(f"{en_t}.S{other_s.season_number:02d}E01.{oy}.2160p.mkv")
                    reg_files = same_show_neg + self._collect_regression_filenames(
                        exclude_tmdb_id=int(tid), exclude_title=title, limit=200
                    )
                    pos_tuples = [(ps, int(season), None) for ps in verdict.positive_samples[:2]]

                    with self._rules_lock:
                        existing, is_str_fmt = self._read_custom_identifiers()
                        with self._data_lock:
                            rejected_live = set(self._load_rejected_managed_rules_unlocked().keys())
                        if prop_rule in rejected_live:
                            continue
                        sb = verify_custom_identifier_rule(
                            prop_rule,
                            positive_samples=pos_tuples,
                            expected_offset=exp_off,
                            existing_rules=existing,
                            regression_filenames=reg_files,
                            simulator=self._simulate_mp_rule,
                        )
                        if not sb.passed or sb.normalized_rule in rejected_live:
                            continue
                        did_commit_rule = False
                        if can_auto and cfg.auto_apply_rules:
                            prefix = f"{MANAGED_SUB_COMMENT_PREFIX} #{sub_id}]"
                            updated, comment = append_managed_rule_to_list(
                                existing,
                                sb.normalized_rule,
                                title=f"{title} S{int(season):02d}",
                                date_str=today_s,
                                comment_prefix=prefix,
                            )
                            if not comment:
                                continue
                            self._write_custom_identifiers(updated, as_str=is_str_fmt)
                            with self._data_lock:
                                ledger = self._load_list_data("sub_rule_ledger")
                                prev_rec = next((x for x in ledger if int(x.get("sub_id") or 0) == sub_id), None)
                                merged_rules: List[str] = []
                                if prev_rec and prev_rec.get("status") == "applied":
                                    merged_rules.extend(str(x) for x in (prev_rec.get("rules") or []) if x)
                                if sb.normalized_rule not in merged_rules:
                                    merged_rules.append(sb.normalized_rule)
                                rec = {
                                    "sub_id": sub_id,
                                    "title": title,
                                    "season": int(season),
                                    "tmdb_id": int(tid),
                                    "rules": merged_rules,
                                    "updated_at": _now_str(),
                                    "status": "applied",
                                    "planned_by": "llm_unblock",
                                }
                                ledger = [x for x in ledger if int(x.get("sub_id") or 0) != sub_id]
                                ledger.insert(0, rec)
                                self.save_data("sub_rule_ledger", ledger[:_MAX_RULE_HISTORY])
                            did_commit_rule = True

                    if did_commit_rule:
                        researched = False
                        if verdict.trigger_research:
                            researched = self._trigger_sub_research_bg(sub_id, str(sub.get("state") or "R"))
                        unblocked_items.append(
                            {
                                "sub_id": sub_id,
                                "title": f"{title}{s_tag}",
                                "action": "add_identifier_rule",
                                "detail": f"新增识别词：{sb.normalized_rule}",
                                "reason": verdict.reason,
                                "researched": researched,
                            }
                        )
                    else:
                        fid = f"unblock_rule:{sub_id}:{_short_id(sb.normalized_rule)}"
                        if fid not in dismissed:
                            new_suggestions.append(
                                {
                                    "id": fid,
                                    "sub_id": sub_id,
                                    "title": f"{title}{s_tag}",
                                    "summary": f"建议补充识别词「{sb.normalized_rule}」（{verdict.reason or '站内命名与默认识别不一致'}）",
                                    "detected_at": _now_str(),
                                }
                            )

                elif verdict.action == "rollback_managed_rule":
                    valid_rb = [r for r in verdict.rollback_rules if r in relevant_managed]
                    if not valid_rb:
                        continue
                    if can_auto:
                        removed = self._rollback_managed_rules(
                            valid_rb,
                            by="llm_unblock",
                            reason=verdict.reason or f"排查受阻订阅#{sub_id} 时确认该托管识别词误伤",
                        )
                        if removed:
                            researched = False
                            if verdict.trigger_research:
                                researched = self._trigger_sub_research_bg(sub_id, str(sub.get("state") or "R"))
                            unblocked_items.append(
                                {
                                    "sub_id": sub_id,
                                    "title": f"{title}{s_tag}",
                                    "action": "rollback_managed_rule",
                                    "detail": f"撤回误伤识别词 {len(removed)} 条",
                                    "reason": verdict.reason,
                                    "researched": researched,
                                }
                            )
                    else:
                        fid = f"unblock_rb:{sub_id}:{_short_id(valid_rb[0])}"
                        if fid not in dismissed:
                            new_suggestions.append(
                                {
                                    "id": fid,
                                    "sub_id": sub_id,
                                    "title": f"{title}{s_tag}",
                                    "summary": f"建议撤回疑似误伤的托管识别词（{verdict.reason or valid_rb[0]}）",
                                    "detected_at": _now_str(),
                                }
                            )

            # 持久化冷却表与建议列表（锁内重读最新 dismissed 与 suggestions，防止覆盖并发点击「已知悉」且不误清未排查订阅）
            with self._data_lock:
                pruned_cd = dict(sorted(cooldowns.items(), key=lambda kv: kv[1], reverse=True)[:200])
                self.save_data("sub_unblock_cooldowns", pruned_cd)
                live_dismissed = set(str(x) for x in (self.get_data("dismissed_findings") or []))
                live_suggestions = self._load_list_data("unblock_suggestions")
                filtered_new = [x for x in new_suggestions if str(x.get("id") or "") not in live_dismissed]
                if filtered_new or live_suggestions:
                    kept_old = [
                        x
                        for x in live_suggestions
                        if int(x.get("sub_id") or 0) not in actually_checked_sub_ids
                        and str(x.get("id") or "") not in live_dismissed
                    ]
                    self.save_data("unblock_suggestions", (filtered_new + kept_old)[:30])
                new_suggestions = filtered_new

            msg = (
                f"受阻订阅排查完成：查站核实 {checked_cnt} 条"
                + (f"，自动纠偏 {len(unblocked_items)} 条" if unblocked_items else "，暂无需调整")
                + (f"，生成待核建议 {len(new_suggestions)} 条" if new_suggestions else "")
                + (f"（{probe_failed_cnt} 条查站不可用已跳过）" if probe_failed_cnt else "")
                + ("（大模型连续异常已提前结束本轮）" if halted_by_llm else "")
                + "。"
            )
            if cfg.notify and unblocked_items:
                lines = [msg]
                for it in unblocked_items[:8]:
                    rs_note = "，已触发重搜" if it.get("researched") else ""
                    lines.append(f"- {it['title']}（#{it['sub_id']}）：{it['detail']}{rs_note}（{it.get('reason') or '大模型核实'}）")
                lines.append("如不符合预期，可在插件详情页一键还原。")
                self._send_notify("媒体库守护：受阻订阅已自动纠偏", "\n".join(lines))

            return {
                "success": not halted_by_llm,
                "message": msg,
                "checked": checked_cnt,
                "unblocked": unblocked_items,
                "suggestions": new_suggestions,
            }
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc))
            logger.error(f"[LibraryGuard] 排查受阻订阅异常: {safe_err}")
            return {"success": False, "message": safe_err}
        finally:
            self._unblock_lock.release()

    def _scheduled_audit_job(self) -> Dict[str, Any]:
        if not self.get_state():
            return {"success": False, "message": "插件未启用"}
        cfg = self._snapshot_config()
        if cfg.enable_subscribe_prerule or cfg.enable_variety_guard or cfg.enable_smart_sub_rules:
            self.preprovision_all_subscriptions(notify_summary=True)
        if cfg.enable_variety_learning:
            self.run_variety_self_learning(trigger="schedule")
        if cfg.auto_unblock_subs and cfg.enable_llm and cfg.enable_pt_probe_for_llm:
            self.diagnose_and_unblock_subscriptions(trigger="schedule", max_subs=8, force=False)
        return self.run_health_audit(trigger="schedule")

    def _scheduled_strm_job(self) -> Dict[str, Any]:
        if not self.get_state():
            return {"success": False, "message": "插件未启用"}
        return self.run_strm_sync(dry_run=False, trigger="schedule")

    # ------------------------------------------------------------------
    # 模块 H：通用整理失败自动重试（存储无关，兼容本地/SMB/各类网盘）
    # ------------------------------------------------------------------

    @staticmethod
    def _normalize_failed_transfer_row(r: Any) -> Dict[str, Any]:
        return {
            "id": _field_of(r, "id"),
            "status": bool(_field_of(r, "status")),
            "type": _field_of(r, "type"),
            "title": _field_of(r, "title"),
            "year": _field_of(r, "year"),
            "media_source": _field_of(r, "media_source"),
            "media_id": _field_of(r, "media_id"),
            "tmdb_id": _field_of(r, "tmdbid"),
            "music_type": _field_of(r, "music_type"),
            "seasons": _field_of(r, "seasons"),
            "episodes": _field_of(r, "episodes"),
            "episode_group": _field_of(r, "episode_group"),
            "episode_format": _field_of(r, "episode_format"),
            "episode_detail": _field_of(r, "episode_detail"),
            "episode_offset": _field_of(r, "episode_offset"),
            "episode_part": _field_of(r, "episode_part"),
            "src": _field_of(r, "src"),
            "src_storage": _field_of(r, "src_storage"),
            "src_fileitem": _field_of(r, "src_fileitem"),
            "dest": _field_of(r, "dest"),
            "dest_storage": _field_of(r, "dest_storage"),
            "mode": _field_of(r, "mode"),
            "downloader": _field_of(r, "downloader"),
            "download_hash": _field_of(r, "download_hash"),
            "errmsg": _field_of(r, "errmsg"),
            "failure_stage": _field_of(r, "failure_stage"),
            "auto_paused": bool(_field_of(r, "auto_paused")),
            "transfer_task_id": _field_of(r, "transfer_task_id"),
            "date": _field_of(r, "date"),
        }

    @staticmethod
    def _load_active_pending_transfers() -> Optional[Tuple[Set[str], Set[str]]]:
        """读取当前排队/运行/待人工复核的持久整理任务集合；旧版无此表返回空集，查询异常返回 None（安全中止）。"""
        try:
            from app.db import SessionFactory
            from app.db.models.transferpending import TransferPending
        except ImportError:
            return set(), set()

        try:
            task_ids: Set[str] = set()
            src_fps: Set[str] = set()
            with SessionFactory() as db:
                rows = db.query(TransferPending).all() or []
                for row in rows:
                    exec_state = str(getattr(row, "execution_state", None) or "").strip().lower()
                    if exec_state:
                        is_active = exec_state in ACTIVE_PENDING_STATES
                    else:
                        legacy_state = str(getattr(row, "state", None) or "").strip().lower()
                        is_active = legacy_state in LEGACY_ACTIVE_PENDING_STATES
                    if not is_active:
                        continue
                    tid = str(getattr(row, "task_id", "") or "").strip()
                    if tid:
                        task_ids.add(tid)
                    src_p = str(getattr(row, "src_path", "") or "").strip()
                    if src_p:
                        src_fps.add(make_src_fingerprint(getattr(row, "storage", None), src_p))
            return task_ids, src_fps
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 读取待整理任务状态失败，本轮跳过自动重试: {exc}")
            return None

    @classmethod
    def _load_recent_failed_transfer_rows(cls, lookback_hours: int, *, max_rows: int = 200) -> List[Dict[str, Any]]:
        since_dt = datetime.now(_resolve_host_tz()) - timedelta(hours=max(1, int(lookback_hours)))
        since_str = since_dt.strftime("%Y-%m-%d %H:%M:%S")
        oper = None
        try:
            oper = _get_transfer_history_oper()
        except Exception:  # noqa: BLE001
            oper = None

        raw_rows: List[Any] = []
        used_sdk = False
        try:
            from app.sdk.queries import (
                MAX_QUERY_PAGE_SIZE,
                QueryPageRequest,
                TransferHistoryFilter,
                list_transfer_history,
            )

            page_no = 1
            page_size = MAX_QUERY_PAGE_SIZE
            while len(raw_rows) < max_rows:
                page = list_transfer_history(
                    TransferHistoryFilter(status=False),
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
                    raw_rows.append(r)
                    if len(raw_rows) >= max_rows:
                        break
                has_next = getattr(page, "has_next", None)
                if reached_older or (has_next is False) or (has_next is None and len(items) < page_size):
                    break
                page_no += 1
            used_sdk = True
        except ImportError:
            pass
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[LibraryGuard] 通过 SDK queries 读取失败整理记录失败，尝试回退: {exc}")

        if not used_sdk and oper is not None:
            try:
                rows = oper.list_by_date(since_str[:10] + " 00:00:00") or []
                for r in rows:
                    if bool(_field_of(r, "status")):
                        continue
                    d_str = str(_field_of(r, "date") or "").strip()
                    if d_str and d_str < since_str:
                        continue
                    raw_rows.append(r)
                    if len(raw_rows) >= max_rows:
                        break
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[LibraryGuard] 读取失败整理记录失败: {exc}")
                return []

        # SDK 查询快照 (app.schemas.query.TransferHistorySnapshot) 虽含 src_fileitem，但刻意隐藏
        # failure_stage / transfer_task_id / auto_paused 等内部字段；按需批量补全，避免误跳或 N+1 查询
        def _has_detail_fields(obj: Any) -> bool:
            required = ("failure_stage", "transfer_task_id", "auto_paused")
            if isinstance(obj, dict):
                return all(k in obj for k in required)
            return all(hasattr(obj, k) for k in required)

        hydrated_by_id: Dict[int, Any] = {}
        missing_hids: List[int] = []
        if used_sdk:
            for r in raw_rows:
                if _has_detail_fields(r):
                    continue
                hid = _field_of(r, "id")
                try:
                    hid_int = int(hid)
                except (TypeError, ValueError):
                    hid_int = 0
                if hid_int > 0:
                    missing_hids.append(hid_int)

        if missing_hids:
            batch_loaded = False
            try:
                from app.db import SessionFactory
                from app.db.models.transferhistory import TransferHistory

                with SessionFactory() as db:
                    db_rows = (
                        db.query(TransferHistory)
                        .filter(TransferHistory.id.in_(missing_hids))
                        .all()
                        or []
                    )
                    for dr in db_rows:
                        dr_id = _field_of(dr, "id")
                        if dr_id:
                            hydrated_by_id[int(dr_id)] = cls._normalize_failed_transfer_row(dr)
                batch_loaded = True
            except Exception:  # noqa: BLE001
                batch_loaded = False

            if not batch_loaded and oper is not None:
                for hid_int in missing_hids:
                    try:
                        hydrated = oper.get(hid_int)
                        if hydrated is not None:
                            hydrated_by_id[hid_int] = cls._normalize_failed_transfer_row(hydrated)
                    except Exception:  # noqa: BLE001
                        pass

        out: List[Dict[str, Any]] = []
        for r in raw_rows:
            hid = _field_of(r, "id")
            try:
                hid_int = int(hid)
            except (TypeError, ValueError):
                hid_int = 0
            norm = hydrated_by_id.get(hid_int) or cls._normalize_failed_transfer_row(r)
            if not norm.get("status"):
                out.append(norm)
        cls._hydrate_task_error_details(out)
        return out

    @staticmethod
    def _parse_json_dict(raw: Any) -> Dict[str, Any]:
        if isinstance(raw, dict):
            return raw
        if isinstance(raw, str) and raw.strip():
            try:
                parsed = json.loads(raw)
                return parsed if isinstance(parsed, dict) else {}
            except ValueError:
                return {}
        return {}

    @classmethod
    def _hydrate_task_error_details(cls, rows: List[Dict[str, Any]]) -> None:
        """批量补全持久任务的真实步骤错误信息与目标存储 ID（兼容缺少新表的旧版宿主）。"""
        task_ids = sorted(
            {
                str(r.get("transfer_task_id") or "").strip()
                for r in rows
                if str(r.get("transfer_task_id") or "").strip()
            }
        )
        if not task_ids:
            return
        try:
            from app.db import SessionFactory
            from app.db.models.transferpending import TransferPending
        except ImportError:
            return
        step_model = None
        try:
            from app.db.models.transferexecutionstep import TransferExecutionStep

            step_model = TransferExecutionStep
        except ImportError:
            step_model = None

        pending_by_tid: Dict[str, Tuple[str, str]] = {}
        step_by_tid: Dict[str, Tuple[str, bool, str]] = {}
        try:
            with SessionFactory() as db:
                pending_rows = (
                    db.query(TransferPending)
                    .filter(TransferPending.task_id.in_(task_ids))
                    .all()
                    or []
                )
                for p in pending_rows:
                    tid = str(getattr(p, "task_id", "") or "").strip()
                    if not tid:
                        continue
                    err = str(getattr(p, "last_error", "") or "").strip()
                    target_storage = ""
                    for attr in ("checkpoint_payload", "planning_input"):
                        payload = cls._parse_json_dict(getattr(p, attr, None))
                        target_dir = payload.get("target_directory") if isinstance(payload.get("target_directory"), dict) else {}
                        dest_fi = payload.get("dest_fileitem") if isinstance(payload.get("dest_fileitem"), dict) else {}
                        cand = str(
                            payload.get("target_storage")
                            or payload.get("library_storage")
                            or payload.get("dest_storage")
                            or target_dir.get("library_storage")
                            or dest_fi.get("storage")
                            or ""
                        ).strip()
                        if cand:
                            target_storage = cand
                            break
                    pending_by_tid[tid] = (err, target_storage)

                if step_model is not None:
                    steps = (
                        db.query(step_model)
                        .filter(step_model.task_id.in_(task_ids))
                        .order_by(step_model.ordinal.desc(), step_model.id.desc())
                        .all()
                        or []
                    )
                    for st in steps:
                        tid = str(getattr(st, "task_id", "") or "").strip()
                        if not tid:
                            continue
                        st_err = str(getattr(st, "last_error", "") or "").strip()
                        st_is_failed = str(getattr(st, "state", "") or "").strip().lower() == "failed"
                        st_kind = str(getattr(st, "kind", "") or "").strip().lower()
                        intent = cls._parse_json_dict(getattr(st, "intent_payload", None))
                        st_target = str(
                            intent.get("target_storage")
                            or intent.get("dest_storage")
                            or (intent.get("storage") if "target" in st_kind else "")
                            or ""
                        ).strip()
                        prev_err, prev_is_failed, prev_target = step_by_tid.get(tid, ("", False, ""))
                        chosen_err, chosen_is_failed = prev_err, prev_is_failed
                        if st_err and (not prev_err or (st_is_failed and not prev_is_failed)):
                            chosen_err, chosen_is_failed = st_err, st_is_failed
                        chosen_target = prev_target or st_target
                        step_by_tid[tid] = (chosen_err, chosen_is_failed, chosen_target)
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"[LibraryGuard] 补全失败任务步骤详情失败（已降级忽略）: {exc}")
            return

        for row in rows:
            tid = str(row.get("transfer_task_id") or "").strip()
            if not tid:
                continue
            p_err, p_target = pending_by_tid.get(tid, ("", ""))
            s_err, _s_failed, s_target = step_by_tid.get(tid, ("", False, ""))
            errmsg = str(row.get("errmsg") or "").strip()
            details: List[str] = []
            for candidate in (s_err, p_err):
                if candidate and candidate != errmsg and candidate not in details:
                    details.append(candidate)
            if details:
                row["detail_error"] = " | ".join(details)
            if not str(row.get("dest_storage") or "").strip():
                resolved_target = s_target or p_target
                if resolved_target:
                    row["dest_storage"] = resolved_target

    @staticmethod
    def _load_host_storage_aliases() -> Dict[str, str]:
        """优先读取宿主 StorageHelper.get_storage_references() 获取官方类型别名 -> 首实例 ID 映射。"""
        aliases: Dict[str, str] = {}
        try:
            from app.application.storage import StorageHelper

            refs = StorageHelper.get_storage_references() or {}
            if isinstance(refs, dict):
                for raw_ref, raw_id in refs.items():
                    rk = storage_backoff_key(raw_ref)
                    ik = storage_backoff_key(raw_id)
                    if rk and ik and rk != ik:
                        aliases[rk] = ik
        except Exception:  # noqa: BLE001
            pass
        return aliases

    @classmethod
    def _probe_host_storage_cooldowns(cls) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, str], bool]:
        """
        动态探测宿主已加载存储实例的实时限流/风控冷却状态（完全存储无关，不硬编码网盘名）。
        返回 (cooling_by_key, storage_aliases, probed_ok)。
        """
        now_ts = time.time()
        cooling: Dict[str, Dict[str, Any]] = {}
        aliases = cls._load_host_storage_aliases()
        schema_instances: Dict[str, Set[str]] = {}
        try:
            from app.application.module import ModuleManager
        except ImportError:
            try:
                from app.core.module import ModuleManager
            except ImportError:
                return cooling, aliases, False

        try:
            fm = ModuleManager().get_running_module("FileManagerModule")
            if fm is None:
                return cooling, aliases, False
            iter_fn = getattr(fm, "_existing_storage_instances", None)
            if not callable(iter_fn):
                return cooling, aliases, False
            raw_instances = list(iter_fn())
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"[LibraryGuard] 探测宿主存储冷却状态失败（已忽略）: {exc}")
            return {}, aliases, False

        for pair in raw_instances:
            try:
                storage_schema, inst = pair
                if inst is None:
                    continue
                schema_obj = getattr(storage_schema, "schema", None) or getattr(inst, "schema", None)
                schema_val = str(getattr(schema_obj, "value", "") or "").strip()
                bound_id = str(getattr(inst, "bound_storage_id", "") or getattr(inst, "storage", "") or "").strip()
                canonical = bound_id or schema_val
                if not canonical:
                    continue
                ckey = storage_backoff_key(canonical)
                if schema_val:
                    schema_instances.setdefault(storage_backoff_key(schema_val), set()).add(ckey)

                limit_until = 0.0
                lock = getattr(inst, "_limit_lock", None)
                try:
                    if lock is not None and hasattr(lock, "__enter__") and hasattr(lock, "__exit__"):
                        with lock:
                            limit_until = float(getattr(inst, "_limit_until", 0.0) or 0.0)
                    else:
                        limit_until = float(getattr(inst, "_limit_until", 0.0) or 0.0)
                except Exception:  # noqa: BLE001
                    limit_until = 0.0

                active_fallback = False
                if limit_until <= now_ts:
                    active_fn = getattr(inst, "_risk_cooldown_active", None)
                    if callable(active_fn):
                        try:
                            active_fallback = bool(active_fn())
                        except Exception:  # noqa: BLE001
                            active_fallback = False

                if limit_until > now_ts or active_fallback:
                    display_name = schema_val or canonical
                    prev = cooling.get(ckey)
                    if prev is None or limit_until > float(prev.get("limit_until") or 0.0):
                        cooling[ckey] = {
                            "limit_until": limit_until if limit_until > now_ts else 0.0,
                            "active_fallback": active_fallback and not (limit_until > now_ts),
                            "storage_id": canonical,
                            "schema": schema_val,
                            "display_name": display_name,
                        }
            except Exception:  # noqa: BLE001
                continue

        # 仅在宿主 StorageHelper 不可用时，按已物化单实例兜底补充类型别名
        if not aliases:
            for skey, inst_keys in schema_instances.items():
                if len(inst_keys) == 1:
                    only_key = next(iter(inst_keys))
                    if only_key != skey:
                        aliases[skey] = only_key
        return cooling, aliases, True

    @staticmethod
    def _restore_retry_fileitem(row: Dict[str, Any]) -> Any:
        from app.schemas.file import FileItem

        payload = row.get("src_fileitem")
        if isinstance(payload, str) and payload.strip():
            try:
                payload = json.loads(payload)
            except ValueError:
                payload = None
        if isinstance(payload, dict) and payload.get("path"):
            if hasattr(FileItem, "model_validate"):
                return FileItem.model_validate(payload)
            return FileItem(**payload)

        src = str(row.get("src") or "").strip()
        storage = normalize_storage_name(row.get("src_storage"))
        name = os.path.basename(src.replace("\\", "/"))
        stem, ext = os.path.splitext(name)
        return FileItem(
            storage=storage,
            type="file",
            path=src,
            name=name,
            basename=stem,
            extension=ext.lstrip("."),
        )

    def _submit_failed_transfer_retry(self, row: Dict[str, Any]) -> Tuple[str, str]:
        """以非破坏方式提交失败整理重试，返回 ('submitted'|'skipped'|'failed', 原因说明)。

        - 持久任务（存在 transfer_task_id）：直接调用宿主 TransferChain().redo_transfer_history(history_id)，
          通过原持久调度器 CAS 将 failed 转回 retry_wait，不删媒体库文件、不删历史记录、不删断点且完全存储无关。
        - 旧版非持久记录：调用 manual_transfer(..., force=True, media_source=None, media_id=None, skip_success=True)，
          跳过破坏性的历史/目标文件删除分支，同时仍由 skip_success 拦截已成功入库的源文件。
        """
        try:
            from app.chain.transfer import TransferChain

            chain = TransferChain()
            task_id = str(row.get("transfer_task_id") or "").strip()
            try:
                hid = int(row.get("id") or 0)
            except (TypeError, ValueError):
                hid = 0

            if task_id and hid > 0 and hasattr(chain, "redo_transfer_history"):
                accepted, msg = chain.redo_transfer_history(hid)
                text = str(msg or ("已提交持久整理重试" if accepted else "持久整理重试被拒绝")).strip()
                return ("submitted" if accepted else "failed"), text

            from app.schemas.types import MediaType

            fileitem = self._restore_retry_fileitem(row)
            mtype = None
            raw_type = str(row.get("type") or "").strip()
            if raw_type:
                try:
                    mtype = MediaType(raw_type)
                except ValueError:
                    mtype = None

            season = parse_history_season_number(row.get("seasons"))
            epformat = None
            ep_fmt = str(row.get("episode_format") or "").strip() or None
            ep_detail = str(row.get("episode_detail") or "").strip() or None
            ep_offset = str(row.get("episode_offset") or "").strip() or None
            ep_part = str(row.get("episode_part") or "").strip() or None
            if not any((ep_fmt, ep_detail, ep_offset, ep_part)):
                ep_detail = parse_history_episode_detail(row.get("episodes"))
            if any((ep_fmt, ep_detail, ep_offset, ep_part)):
                try:
                    from app.schemas.transfer import EpisodeFormat

                    epformat = EpisodeFormat(
                        format=ep_fmt,
                        detail=ep_detail,
                        offset=ep_offset,
                        part=ep_part,
                    )
                except ImportError:
                    epformat = None

            kwargs: Dict[str, Any] = {
                "fileitem": fileitem,
                "target_storage": str(row.get("dest_storage") or "").strip() or None,
                "target_path": None,
                "media_source": None,
                "media_id": None,
                "mtype": mtype,
                "season": season,
                "episode_group": str(row.get("episode_group") or "").strip() or None,
                "transfer_type": str(row.get("mode") or "").strip() or None,
                "force": True,
                "background": True,
                "downloader": str(row.get("downloader") or "").strip() or None,
                "download_hash": str(row.get("download_hash") or "").strip() or None,
                "skip_success": True,
                "sync_extra_files": False,
            }
            if epformat is not None:
                kwargs["epformat"] = epformat
            if mtype == MediaType.MUSIC and row.get("music_type"):
                kwargs["music_type"] = str(row.get("music_type")).strip()

            try:
                ok, res = chain.manual_transfer(**kwargs, report_results=True)
            except TypeError:
                ok, res = chain.manual_transfer(**kwargs)

            if isinstance(res, dict):
                items = res.get("items") or []
                if isinstance(items, list) and items:
                    first = items[0] if isinstance(items[0], dict) else {}
                    st = str(first.get("state") or "").lower()
                    detail = str(first.get("message") or res.get("message") or "").strip()
                    if st == "skipped":
                        return "skipped", detail or "宿主确认该文件已整理过，已跳过"
                    if st in ("accepted", "retry_wait", "running", "completed", "succeeded"):
                        return "submitted", detail or "已提交重新整理"
                    if not ok or st in ("failed", "manual_review"):
                        return "failed", detail or f"提交返回状态：{st or 'failed'}"
                return (
                    ("submitted" if ok else "failed"),
                    str(res.get("message") or ("已提交重新整理" if ok else "提交失败")),
                )
            return ("submitted" if ok else "failed"), str(res or ("已提交重新整理" if ok else "提交失败"))
        except Exception as exc:  # noqa: BLE001
            return "failed", sanitize_secret_text(str(exc))

    def run_failed_transfer_retry(
        self,
        *,
        dry_run: bool = False,
        trigger: str = "schedule",
    ) -> Dict[str, Any]:
        """扫描近期文件转移阶段临时失败记录，在安全护栏内自动重新排队整理（存储无关）。"""
        if not self._retry_lock.acquire(blocking=False):
            return {"success": False, "message": "已有整理失败重试任务正在运行，请稍后再试"}

        cfg = self._snapshot_config()
        try:
            pending_info = self._load_active_pending_transfers()
            if pending_info is None:
                msg = "待整理队列状态读取失败，为避免重复提交已跳过本轮自动重试"
                if not dry_run:
                    self._set_last_status("warning", msg)
                return {"success": False, "message": msg}
            active_task_ids, active_src_fps = pending_info

            lookback_hours = DEFAULT_RETRY_LOOKBACK_HOURS
            now_ts = time.time()
            host_tz = _resolve_host_tz()
            failed_rows = self._load_recent_failed_transfer_rows(lookback_hours=lookback_hours)
            with self._data_lock:
                raw_ledger = self._load_dict_data("transfer_retry_ledger")
                ledger = prune_retry_ledger(raw_ledger, now_ts=now_ts)
                raw_backoff = self._load_dict_data("transfer_retry_storage_backoff")
                storage_backoff = prune_storage_backoff(raw_backoff, now_ts=now_ts)
                intercepted_items = self._load_list_data("intercepted_transfers")

            # 1) 探测宿主各存储实时风控/限流冷却，合并别名并清理重启后的陈旧 host_limit_until
            host_cooldowns, storage_aliases, host_probed_ok = self._probe_host_storage_cooldowns()
            storage_backoff = canonicalize_storage_backoff(storage_backoff, storage_aliases)
            reconcile_host_cooldowns(storage_backoff, set(host_cooldowns.keys()), probed_ok=host_probed_ok)
            for ckey, cinfo in host_cooldowns.items():
                limit_until = float(cinfo.get("limit_until") or 0.0)
                disp = str(cinfo.get("display_name") or ckey)
                sig_key = f"host:{int(limit_until // 60)}" if limit_until > now_ts else "host:active"
                record_storage_rate_limit(
                    storage_backoff,
                    ckey,
                    now_ts=now_ts,
                    signal_key=sig_key,
                    host_limit_until=limit_until,
                    host_live=True,
                    reason=f"存储 {disp} 正处于宿主风控/限流冷却期",
                    source="host_cooldown",
                    display_name=disp,
                )

            if not failed_rows:
                if not dry_run and storage_backoff:
                    # 无待重试失败记录时也结合近期成功入库清理已恢复的退避状态，避免详情页残留过期提醒
                    rec_succ = self._load_recent_transfer_rows(lookback_days=2, max_rows=500)
                    for srow in rec_succ:
                        if not srow.get("status"):
                            continue
                        s_dest = str(srow.get("dest_storage") or "").strip()
                        s_ts = parse_history_timestamp(srow.get("date"), tz=host_tz) or 0.0
                        if not s_dest or s_ts <= 0:
                            continue
                        skey = resolve_storage_backoff_key(s_dest, storage_aliases)
                        if skey in storage_backoff and skey not in host_cooldowns:
                            last_hit = float((storage_backoff.get(skey) or {}).get("last_hit_ts") or 0.0)
                            if last_hit > 0 and s_ts > last_hit:
                                clear_storage_rate_limit(storage_backoff, skey)
                if not dry_run:
                    with self._data_lock:
                        if ledger != raw_ledger:
                            self.save_data("transfer_retry_ledger", ledger)
                        if storage_backoff != raw_backoff:
                            self.save_data("transfer_retry_storage_backoff", storage_backoff)
                return {
                    "success": True,
                    "message": "检查完成：近期无待重试的整理失败记录",
                    "checked": 0,
                    "submitted": 0,
                    "failed": 0,
                    "skipped": 0,
                    "backoff": active_backoff_summary(storage_backoff, now_ts=now_ts),
                }

            success_rows = self._load_recent_transfer_rows(
                lookback_days=max(7, (lookback_hours // 24) + 2),
                max_rows=2000,
            )

            intercepted_src_fps: Set[str] = set()
            for item in intercepted_items:
                if not isinstance(item, dict):
                    continue
                ip = str(item.get("src_path") or "").strip()
                if ip:
                    intercepted_src_fps.add(f"*::{ip}")

            # 2) 按时间升序扫描近期有效限流/风控失败记录（跳过缺时间、空目标存储、不可重试阶段及陈旧记录）
            hist_signals: List[Tuple[float, int, str, str, str]] = []
            for row in failed_rows:
                sig = extract_row_rate_limit_signal(row, now_ts=now_ts, host_tz=host_tz)
                if sig is None:
                    continue
                eff_ts, raw_dest, sig_key, reason = sig
                try:
                    rid = int(row.get("id") or 0)
                except (TypeError, ValueError):
                    rid = 0
                rkey = resolve_storage_backoff_key(raw_dest, storage_aliases)
                hist_signals.append((eff_ts, rid, rkey, sig_key, reason))
            hist_signals.sort(key=lambda x: (x[0], x[1]))
            for eff_ts, _rid, rkey, sig_key, reason in hist_signals:
                prev_bk = storage_backoff.get(rkey)
                if isinstance(prev_bk, dict) and eff_ts <= float(prev_bk.get("last_hit_ts") or 0.0):
                    continue
                record_storage_rate_limit(
                    storage_backoff,
                    rkey,
                    now_ts=now_ts,
                    event_ts=eff_ts,
                    signal_key=sig_key,
                    reason=reason,
                    source="error_text",
                )

            # 3) 若某存储在最近一次限流之后已有真实成功入库且宿主未在冷却中，自动解除其退避
            latest_success_by_storage: Dict[str, float] = {}
            for srow in success_rows:
                if not srow.get("status"):
                    continue
                s_dest = str(srow.get("dest_storage") or "").strip()
                if not s_dest:
                    continue
                s_ts = parse_history_timestamp(srow.get("date"), tz=host_tz) or 0.0
                if s_ts <= 0:
                    continue
                skey = resolve_storage_backoff_key(s_dest, storage_aliases)
                if s_ts > latest_success_by_storage.get(skey, 0.0):
                    latest_success_by_storage[skey] = s_ts
            for bkey in list(storage_backoff.keys()):
                if bkey in host_cooldowns:
                    continue
                last_hit = float((storage_backoff.get(bkey) or {}).get("last_hit_ts") or 0.0)
                if last_hit > 0 and latest_success_by_storage.get(bkey, 0.0) > last_hit:
                    clear_storage_rate_limit(storage_backoff, bkey)

            # 手动触发允许跳过普通冷却，对非宿主实时冷却的退避存储最多单条试探
            cooldown_min = 0 if trigger == "manual" else DEFAULT_RETRY_COOLDOWN_MINUTES
            settle_sec = 0 if trigger == "manual" else DEFAULT_RETRY_SETTLE_SECONDS
            candidates, skipped = select_retry_candidates(
                failed_rows,
                now_ts=now_ts,
                success_rows=success_rows,
                active_pending_task_ids=active_task_ids,
                active_pending_src_fps=active_src_fps,
                intercepted_src_fps=intercepted_src_fps,
                storage_backoff=storage_backoff,
                storage_aliases=storage_aliases,
                latest_success_by_storage=latest_success_by_storage,
                allow_rate_limit_probe=(trigger == "manual"),
                retry_ledger=ledger,
                host_tz=host_tz,
                lookback_hours=lookback_hours,
                settle_seconds=settle_sec,
                cooldown_minutes=cooldown_min,
                max_attempts=cfg.transfer_retry_max_attempts,
                max_per_run=cfg.transfer_retry_max_per_run,
            )
            active_backoffs = active_backoff_summary(storage_backoff, now_ts=now_ts)

            if dry_run:
                bk_suffix = ""
                if active_backoffs:
                    bk_desc = "、".join(
                        f"{b['display_name']}（剩余约 {b['remaining_minutes']} 分钟）" for b in active_backoffs[:3]
                    )
                    bk_suffix = f"；限流冷却中：{bk_desc}"
                return {
                    "success": True,
                    "message": f"检查完成：可重试 {len(candidates)} 条，跳过 {len(skipped)} 条{bk_suffix}",
                    "checked": len(failed_rows),
                    "eligible": [
                        {
                            "id": d.history_id,
                            "title": d.title,
                            "seasons": d.seasons,
                            "episodes": d.episodes,
                            "src_storage": d.src_storage,
                            "dest_storage": d.dest_storage,
                            "rate_limited": d.rate_limited,
                        }
                        for _, d in candidates
                    ],
                    "skipped": len(skipped),
                    "backoff": active_backoffs,
                }

            if not candidates:
                with self._data_lock:
                    if ledger != raw_ledger:
                        self.save_data("transfer_retry_ledger", ledger)
                    if storage_backoff != raw_backoff:
                        self.save_data("transfer_retry_storage_backoff", storage_backoff)
                if active_backoffs:
                    bk_desc = "、".join(
                        f"{b['display_name']}（剩余约 {b['remaining_minutes']} 分钟）" for b in active_backoffs[:3]
                    )
                    msg = f"检查完成：存储 {bk_desc} 正处于限流/风控冷却中，暂缓自动重试（跳过 {len(skipped)} 条）"
                else:
                    msg = f"检查完成：近期 {len(failed_rows)} 条失败记录均无需自动重试（跳过 {len(skipped)} 条）"
                return {
                    "success": True,
                    "message": msg,
                    "checked": len(failed_rows),
                    "submitted": 0,
                    "failed": 0,
                    "skipped": len(skipped),
                    "backoff": active_backoffs,
                }

            submitted = 0
            submit_failed = 0
            host_skipped = 0
            consecutive_failures = 0
            halted_by_outage = False
            halted_storages: Set[str] = set()
            now_s = _now_str()
            recent_entries: List[Dict[str, Any]] = []

            for row, dec in candidates:
                if self._stop_event.is_set():
                    break
                dest_key = resolve_storage_backoff_key(dec.dest_storage, storage_aliases)
                if dest_key in halted_storages:
                    host_skipped += 1
                    continue

                outcome, detail = self._submit_failed_transfer_retry(row)
                ep_label = f"{dec.seasons}{dec.episodes}" if (dec.seasons or dec.episodes) else ""
                item_label = f"{dec.title or os.path.basename(dec.src)} {ep_label}".strip()

                # 提交后立即复查宿主是否刚触发风控冷却或返回限流报错（合并新物化存储的别名映射）
                post_cooldowns, post_aliases, _ = self._probe_host_storage_cooldowns()
                if post_aliases:
                    storage_aliases.update(post_aliases)
                    storage_backoff = canonicalize_storage_backoff(storage_backoff, storage_aliases)
                    halted_storages = {
                        resolve_storage_backoff_key(h, storage_aliases) for h in halted_storages
                    }
                    dest_key = resolve_storage_backoff_key(dec.dest_storage, storage_aliases)
                post_host_hit = post_cooldowns.get(dest_key)
                hit_rate_limit = bool(post_host_hit) or is_rate_limit_error(detail)
                if hit_rate_limit:
                    ts_hit = time.time()
                    host_until = float((post_host_hit or {}).get("limit_until") or 0.0)
                    disp = str((post_host_hit or {}).get("display_name") or dec.dest_storage or dest_key)
                    if post_host_hit:
                        sig_hit = f"host:{int(host_until // 60)}" if host_until > ts_hit else "host:active"
                    else:
                        sig_hit = f"submit:{dec.history_id}:{int(ts_hit)}"
                    record_storage_rate_limit(
                        storage_backoff,
                        dest_key,
                        now_ts=ts_hit,
                        signal_key=sig_hit,
                        host_limit_until=host_until,
                        host_live=bool(post_host_hit),
                        reason=detail[:140] or f"存储 {disp} 触发限流/风控",
                        source=("host_cooldown" if post_host_hit else "submit_error"),
                        display_name=disp,
                    )
                    halted_storages.add(dest_key)
                    logger.warning(
                        f"[LibraryGuard] 存储 {disp} 触发限流/风控冷却，停止本轮该存储后续重试"
                    )

                if outcome == "skipped":
                    host_skipped += 1
                    consecutive_failures = 0
                    logger.info(
                        f"[LibraryGuard] 整理失败记录 TH#{dec.history_id} ({item_label}) 已被宿主跳过: {detail}"
                    )
                    continue

                is_ok = outcome == "submitted"
                ts_now = time.time()
                src_fp = make_src_fingerprint(dec.src_storage, dec.src)
                prev_att = max(
                    int((ledger.get(dec.ledger_key) or {}).get("attempts") or 0),
                    int((ledger.get(f"src:{src_fp}") or {}).get("attempts") or 0),
                )
                next_entry = {
                    "attempts": prev_att + 1,
                    "last_attempt_ts": ts_now,
                    "last_ok": is_ok,
                    "last_detail": detail[:200],
                    "title": dec.title,
                }
                ledger[dec.ledger_key] = dict(next_entry)
                ledger[f"src:{src_fp}"] = dict(next_entry)

                recent_entries.append(
                    {
                        "time": now_s,
                        "history_id": dec.history_id,
                        "title": item_label,
                        "storage": f"{dec.src_storage}->{dec.dest_storage or '自动'}",
                        "status": "已重排" if is_ok else ("限流暂停" if hit_rate_limit else "提交失败"),
                        "attempt": f"{prev_att + 1}/{cfg.transfer_retry_max_attempts}",
                        "note": detail[:160],
                    }
                )
                if is_ok:
                    submitted += 1
                    consecutive_failures = 0
                    logger.info(
                        f"[LibraryGuard] 已自动重排整理失败记录 TH#{dec.history_id} ({item_label}) "
                        f"第 {prev_att + 1}/{cfg.transfer_retry_max_attempts} 次"
                    )
                else:
                    submit_failed += 1
                    consecutive_failures += 1
                    logger.warning(
                        f"[LibraryGuard] 重排整理失败记录 TH#{dec.history_id} ({item_label}) 失败: {detail}"
                    )
                    if consecutive_failures >= DEFAULT_MAX_CONSECUTIVE_SUBMIT_FAILURES:
                        halted_by_outage = True
                        logger.warning("[LibraryGuard] 连续提交重排失败，提前结束本轮整理失败自动重试")
                        break

            pruned_backoff = prune_storage_backoff(storage_backoff, now_ts=time.time())
            with self._data_lock:
                self.save_data("transfer_retry_ledger", prune_retry_ledger(ledger, now_ts=time.time()))
                self.save_data("transfer_retry_storage_backoff", pruned_backoff)
                if recent_entries:
                    hist = self._load_list_data("recent_transfer_retries")
                    self.save_data("recent_transfer_retries", (recent_entries + hist)[:_MAX_RECENT_RETRIES])

            final_backoffs = active_backoff_summary(pruned_backoff, now_ts=time.time())
            total_skipped = len(skipped) + host_skipped
            msg = (
                f"失败整理重排完成：检查 {len(failed_rows)} 条，已重新排队 {submitted} 条"
                + (f"，提交失败 {submit_failed} 条" if submit_failed else "")
                + (f"，跳过 {total_skipped} 条" if total_skipped else "")
                + ("（检测到限流/风控，已暂停该存储本轮后续重试并拉大间隔）" if halted_storages else "")
                + ("（连续失败已提前暂停本轮）" if halted_by_outage and not halted_storages else "")
            )
            if submit_failed > 0 or halted_storages:
                self._set_last_status("warning", msg)
            if cfg.notify and trigger == "schedule" and (submitted > 0 or halted_by_outage or halted_storages):
                lines = [msg]
                for item in recent_entries[:6]:
                    lines.append(f"- #{item['history_id']} {item['title']}（第 {item['attempt']} 次）：{item['status']}")
                self._send_notify("媒体库守护：整理失败自动重试", "\n".join(lines))
            return {
                "success": submit_failed == 0,
                "message": msg,
                "checked": len(failed_rows),
                "submitted": submitted,
                "failed": submit_failed,
                "skipped": total_skipped,
                "halted": halted_by_outage or bool(halted_storages),
                "backoff": final_backoffs,
            }
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc))
            logger.error(f"[LibraryGuard] 整理失败自动重试异常: {safe_err}")
            self._set_last_status("error", f"整理失败自动重试异常：{safe_err}")
            return {"success": False, "message": safe_err}
        finally:
            self._retry_lock.release()

    def _scheduled_transfer_retry_job(self) -> Dict[str, Any]:
        if not self.get_state():
            return {"success": False, "message": "插件未启用"}
        return self.run_failed_transfer_retry(dry_run=False, trigger="schedule")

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
                "description": "检查跨季错归、订阅特效与集数偏移以及 Emby 杜比视界 P5",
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
                "path": "/retry_failed_transfers_now",
                "endpoint": self.api_retry_failed_transfers_now,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "立即重试文件转移阶段的失败记录（仅管理员）",
                "description": "安全筛选近期临时传输失败记录并重新排队整理，跳过拦截与永久错误",
            },
            {
                "path": "/precheck_subs_now",
                "endpoint": self.api_precheck_subs_now,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "立即为活跃订阅预配搜索识别词与智能条件（仅管理员）",
                "description": "结合站内真实资源为活跃订阅补齐年份锁定识别词、综艺排除词与可选清晰度条件",
            },
            {
                "path": "/unblock_subs_now",
                "endpoint": self.api_unblock_subs_now,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "立即排查受阻订阅并自动松绑纠偏（仅管理员）",
                "description": "查站核实长期无进展的活跃订阅，由大模型裁决松绑过严过滤条件或补齐/撤回识别词并立即重搜",
            },
            {
                "path": "/rollback_sub_fields",
                "endpoint": self.api_rollback_sub_fields,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "一键还原订阅条件智能调整（仅管理员）",
                "description": "将插件自动预填或松绑的订阅分辨率/特效/过滤条件还原为调整前状态",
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
                "path": "/rollback_variety_exclude",
                "endpoint": self.api_rollback_variety_exclude,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "撤回指定综艺订阅的非正片排除词（仅管理员）",
                "description": "将指定综艺订阅的排除词还原为预配前状态",
            },
            {
                "path": "/learn_variety_now",
                "endpoint": self.api_learn_variety_now,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "立即执行综艺样本自学习与缺集自诊（仅管理员）",
                "description": "从近期搜索/提交观测样本与日志提炼新非正片词条（经 200 条正片零误伤回归）并诊断缺集综艺",
            },
            {
                "path": "/rollback_learned_token",
                "endpoint": self.api_rollback_learned_token,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "撤回自学习综艺词条并加入白名单（仅管理员）",
                "description": "停用指定自学习非正片词条并永久加白，后续不再重复学习",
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

    def api_retry_failed_transfers_now(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        dry_run = bool(body.get("dry_run", False))
        res = self.run_failed_transfer_retry(dry_run=dry_run, trigger="manual")
        return self._api_response(bool(res.get("success")), str(res.get("message") or ""), data=res)

    def api_precheck_subs_now(self) -> Dict[str, Any]:
        res = self.preprovision_all_subscriptions(notify_summary=False)
        return self._api_response(bool(res.get("success")), str(res.get("message") or ""), data=res)

    def api_unblock_subs_now(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        force = bool(body.get("force", False))
        max_subs = _safe_int(body.get("max_subs"), 8, 1, 20)
        res = self.diagnose_and_unblock_subscriptions(trigger="manual", max_subs=max_subs, force=force)
        return self._api_response(bool(res.get("success")), str(res.get("message") or ""), data=res)

    def api_rollback_sub_fields(
        self,
        payload: Optional[Dict[str, Any]] = Body(default=None),
        entry_id: str = "",
        sub_id: int = 0,
    ) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        eid = str(body.get("id") or body.get("entry_id") or entry_id or "").strip()
        sid = _safe_int(body.get("sub_id") or sub_id, 0, 0, 10**9)
        if not eid and sid <= 0:
            return self._api_response(False, "缺少有效的调整记录编号或订阅编号")

        with self._data_lock:
            ledger = self._load_list_data("sub_field_ledger")
            target = None
            if eid:
                target = next((r for r in ledger if str(r.get("id") or "") == eid), None)
            if target is None and sid > 0:
                target = next(
                    (r for r in ledger if int(r.get("sub_id") or 0) == sid and r.get("status") == "applied"),
                    None,
                )
                if target is None:
                    target = next((r for r in ledger if int(r.get("sub_id") or 0) == sid), None)

        if target is None:
            return self._api_response(False, "未找到对应的订阅条件调整记录")
        target_eid = str(target.get("id") or "")
        target_sid = int(target.get("sub_id") or 0)
        if target.get("status") != "applied":
            return self._api_response(
                True,
                f"订阅 #{target_sid} 的该次条件调整已还原，无需重复操作",
                data={"id": target_eid, "sub_id": target_sid, "already_rolled_back": True},
            )

        prev_fields = dict(target.get("previous_fields") or {})
        applied_fields = dict(target.get("applied_fields") or {})
        if not prev_fields:
            return self._api_response(False, "调整记录缺少还原前字段快照，无法自动还原")

        already_restored = False
        live_sub = self._get_subscription_by_id(target_sid)
        if live_sub is not None:
            all_match_prev = True
            for k, prev_v in prev_fields.items():
                live_v = str(live_sub.get(k) or "").strip()
                app_v = str(applied_fields.get(k) or "").strip()
                prev_s = str(prev_v or "").strip()
                if live_v != prev_s:
                    all_match_prev = False
                    if live_v != app_v:
                        return self._api_response(
                            False,
                            f"订阅 #{target_sid} 的「{k}」字段已被手动修改，为避免覆盖手写规则未执行自动还原",
                        )
            already_restored = all_match_prev

        if not already_restored:
            restore_updates = {k: (str(v).strip() or None) for k, v in prev_fields.items()}
            expected_cur = {k: str(applied_fields.get(k) or "").strip() for k in prev_fields}
            if not self._update_subscription_fields(
                target_sid,
                restore_updates,
                expected_current=expected_cur,
                check_expected=True,
            ):
                return self._api_response(False, f"还原订阅 #{target_sid} 条件失败（订阅不存在或字段已被修改）")

        with self._data_lock:
            cur = self._load_list_data("sub_field_ledger")
            for r in cur:
                if (target_eid and str(r.get("id") or "") == target_eid) or (
                    not target_eid and int(r.get("sub_id") or 0) == target_sid and r.get("status") == "applied"
                ):
                    r["status"] = "rolled_back"
                    r["rolled_back_by"] = "manual"
                    r["rolled_back_at"] = _now_str()
            self.save_data("sub_field_ledger", cur)
        return self._api_response(
            True,
            f"已还原订阅 #{target_sid} 的条件设置，并停止对该订阅自动松绑",
            data={"id": target_eid, "sub_id": target_sid},
        )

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
                if target.get("status") != "applied":
                    return self._api_response(True, f"订阅 #{sid} 的预配识别词已撤回，无需重复操作", data={"sub_id": sid, "removed": 0})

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
                            r["rolled_back_by"] = "manual"
                            r["rolled_back_at"] = _now_str()
                    self.save_data("sub_rule_ledger", cur_ledger)
                    self._record_rejected_managed_rules_unlocked(
                        recorded_rules,
                        by="manual",
                        reason=f"用户手动撤回订阅 #{sid} 预配识别词",
                    )
        except Exception as exc:  # noqa: BLE001
            return self._api_response(False, f"撤回订阅 #{sid} 预配识别词失败：{sanitize_secret_text(str(exc))}")

        msg = f"已从自定义识别词中撤回订阅 #{sid} 的 {removed_cnt} 条预配规则" if removed_cnt else f"自定义识别词中已无订阅 #{sid} 的预配规则"
        return self._api_response(True, msg, data={"sub_id": sid, "removed": removed_cnt})

    def api_rollback_variety_exclude(
        self,
        payload: Optional[Dict[str, Any]] = Body(default=None),
        sub_id: int = 0,
    ) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        sid = _safe_int(body.get("sub_id") or body.get("id") or sub_id, 0, 0, 10**9)
        if sid <= 0:
            return self._api_response(False, "缺少有效的订阅编号")

        with self._data_lock:
            ledger = self._load_list_data("sub_variety_ledger")
            target = next((r for r in ledger if int(r.get("sub_id") or 0) == sid), None)
        if target is None:
            return self._api_response(False, f"未找到订阅 #{sid} 的综艺排除词记录")
        if target.get("status") != "applied":
            return self._api_response(False, f"订阅 #{sid} 的综艺排除词已撤回，无需重复操作")

        applied_ex = str(target.get("applied_exclude") or "").strip()
        prev_ex = str(target.get("previous_exclude") or "").strip()
        already_restored = False
        live_sub = self._get_subscription_by_id(sid)
        if live_sub is not None:
            live_ex = str(live_sub.get("exclude") or "").strip()
            if live_ex == prev_ex:
                already_restored = True
            elif applied_ex and live_ex != applied_ex:
                return self._api_response(
                    False,
                    f"订阅 #{sid} 的排除词已被手动修改，为避免覆盖手写规则未执行自动撤回",
                )

        if not already_restored and not self._update_subscribe_exclude(
            sid,
            prev_ex or None,
            expected_current=applied_ex,
            check_expected=bool(applied_ex),
        ):
            return self._api_response(False, f"还原订阅 #{sid} 排除词失败（订阅不存在或排除词已被修改）")

        with self._data_lock:
            cur = self._load_list_data("sub_variety_ledger")
            for r in cur:
                if int(r.get("sub_id") or 0) == sid:
                    r["status"] = "rolled_back"
                    r["rolled_back_at"] = _now_str()
            self.save_data("sub_variety_ledger", cur)
        return self._api_response(True, f"已还原订阅 #{sid} 的综艺排除词", data={"sub_id": sid})

    def api_learn_variety_now(self) -> Dict[str, Any]:
        res = self.run_variety_self_learning(trigger="manual")
        return self._api_response(bool(res.get("success")), str(res.get("message") or ""), data=res)

    def api_rollback_learned_token(
        self,
        payload: Optional[Dict[str, Any]] = Body(default=None),
        token: str = "",
    ) -> Dict[str, Any]:
        body = payload if isinstance(payload, dict) else {}
        tok = str(body.get("token") or token or "").strip()
        if not tok:
            return self._api_response(False, "缺少需要撤回的词条名称")

        tok_l = tok.lower()
        found = False
        with self._data_lock:
            rows = self._load_list_data("learned_variety_extra_tokens")
            for r in rows:
                if str(r.get("token") or "").strip().lower() == tok_l:
                    r["status"] = "whitelisted"
                    r["rolled_back_at"] = _now_str()
                    found = True
            if found:
                self.save_data("learned_variety_extra_tokens", rows)
            wl = [str(w).strip() for w in (self.get_data("variety_token_whitelist") or []) if str(w or "").strip()]
            if not any(w.lower() == tok_l for w in wl):
                wl.append(tok)
            self.save_data("variety_token_whitelist", wl[-200:])
            self._learned_tokens_cache = None
            v_ledger_snap = [
                dict(x)
                for x in self._load_list_data("sub_variety_ledger")
                if isinstance(x, dict) and x.get("status") == "applied"
            ]

        # 同步重建并 CAS 刷新已托管综艺订阅的 exclude，避免被撤回的词仍残留在存量订阅中
        refreshed_subs = 0
        remaining_tokens = self._get_active_learned_tokens()
        default_ex = self._get_default_subscribe_exclude()
        updated_sub_map: Dict[int, str] = {}
        for rec in v_ledger_snap:
            sid = int(rec.get("sub_id") or 0)
            old_ex = str(rec.get("applied_exclude") or "").strip()
            if sid <= 0 or not old_ex:
                continue
            cn_t = str(rec.get("title") or "").strip()
            tid_r = parse_tmdb_id(rec.get("tmdb_id"))
            en_t = self._get_tmdb_en_title_cached(tid_r, cn_t) if tid_r is not None else ""
            new_ex = build_variety_exclude_for_show(
                cn_title=cn_t,
                en_title=en_t,
                existing_default_exclude=default_ex,
                allow_plus=bool(rec.get("allow_plus")) or (_EVENT_RESOURCE_SUBMIT is not None),
                extra_learned_tokens=remaining_tokens,
            )
            if new_ex != old_ex and self._update_subscribe_exclude(
                sid,
                new_ex,
                expected_current=old_ex,
                check_expected=True,
            ):
                refreshed_subs += 1
                updated_sub_map[sid] = new_ex

        if updated_sub_map:
            with self._data_lock:
                cur_vl = self._load_list_data("sub_variety_ledger")
                for r in cur_vl:
                    sid_r = int(r.get("sub_id") or 0)
                    if sid_r in updated_sub_map:
                        r["applied_exclude"] = updated_sub_map[sid_r]
                        r["updated_at"] = _now_str()
                self.save_data("sub_variety_ledger", cur_vl)

        extra_note = f"，并同步刷新了 {refreshed_subs} 条托管综艺订阅的排除词" if refreshed_subs else ""
        return self._api_response(
            True,
            f"已撤回自学习词条「{tok}」并加入白名单{extra_note}，后续不再自动学习该词",
            data={"token": tok, "found": found, "refreshed_subs": refreshed_subs},
        )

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
                if target.get("status") != "applied":
                    return self._api_response(True, "该识别词记录已撤回，无需重复操作", data={"id": rid, "removed": False})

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
                            r["rolled_back_by"] = "manual"
                            r["rolled_back_at"] = _now_str()
                    self.save_data("rule_ledger", cur_ledger)
                    if rule_text:
                        self._record_rejected_managed_rules_unlocked(
                            [rule_text],
                            by="manual",
                            reason="用户手动撤回托管识别词",
                        )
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
                audit["duplicate_tmdb_findings"] = [
                    r for r in (audit.get("duplicate_tmdb_findings") or []) if str(r.get("id") or "") != fid
                ]
                self.save_data("last_audit", audit)
            transfers = self._load_list_data("intercepted_transfers")
            if any(str(t.get("id") or "") == fid for t in transfers):
                for t in transfers:
                    if str(t.get("id") or "") == fid:
                        t["status"] = "dismissed"
                self.save_data("intercepted_transfers", transfers)
            v_diags = self._load_list_data("variety_diagnosis_findings")
            if any(str(d.get("id") or "") == fid for d in v_diags):
                self.save_data("variety_diagnosis_findings", [d for d in v_diags if str(d.get("id") or "") != fid])
            u_sugs = self._load_list_data("unblock_suggestions")
            if any(str(s.get("id") or "") == fid for s in u_sugs):
                self.save_data("unblock_suggestions", [s for s in u_sugs if str(s.get("id") or "") != fid])
        return self._api_response(True, "已标记为已知悉", data={"id": fid})

    # ------------------------------------------------------------------
    # Vuetify 配置表单与详情页（maoyanrank 扁平风格 + 仅原生语义色 + 平实中文）
    # ------------------------------------------------------------------

    @staticmethod
    def _build_form_switch(model: str, label: str, *, md: int = 4) -> dict:
        return {
            "component": "VCol",
            "props": {"cols": 12, "md": md},
            "content": [
                {
                    "component": "VSwitch",
                    "props": {
                        "model": model,
                        "label": label,
                        "color": "primary",
                        "density": "compact",
                        "hide-details": True,
                    },
                }
            ],
        }

    @staticmethod
    def _build_form_section_header(title: str, subtitle: str = "", *, top_divider: bool = True) -> List[dict]:
        nodes: List[dict] = []
        if top_divider:
            nodes.append({"component": "VDivider", "props": {"class": "my-3"}})
        nodes.append(
            {
                "component": "div",
                "props": {"class": "d-flex flex-wrap align-baseline ga-2 mb-2"},
                "content": [
                    {"component": "div", "props": {"class": "text-subtitle-2 font-weight-bold"}, "text": title},
                    *(
                        [{"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": subtitle}]
                        if subtitle
                        else []
                    ),
                ],
            }
        )
        return nodes

    @staticmethod
    def _build_compact_table(headers: Sequence[str], rows: List[dict], *, table_class: str = "mb-4") -> dict:
        props: Dict[str, Any] = {"density": "compact"}
        if table_class:
            props["class"] = table_class
        return {
            "component": "VTable",
            "props": props,
            "content": [
                {
                    "component": "thead",
                    "content": [
                        {
                            "component": "tr",
                            "content": [{"component": "th", "text": h} for h in headers],
                        }
                    ],
                },
                {"component": "tbody", "content": rows},
            ],
        }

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

        form_content: List[dict] = [
            # 1. 基础总控与连接
            *self._build_form_section_header("基础设置", "开启守护、通知与每日巡检目标", top_divider=False),
            {
                "component": "VRow",
                "props": {"dense": True, "class": "mb-2"},
                "content": [
                    self._build_form_switch("enabled", "启用媒体库守护", md=6),
                    self._build_form_switch("notify", "异常或自动处理后发通知", md=6),
                ],
            },
            {
                "component": "VRow",
                "props": {"dense": True},
                "content": [
                    {
                        "component": "VCol",
                        "props": {"cols": 12, "md": 4},
                        "content": [
                            {
                                "component": "VSelect",
                                "props": {"model": "media_server", "label": "目标 Emby 服务器", "items": server_items, "density": "compact"},
                            }
                        ],
                    },
                    {
                        "component": "VCol",
                        "props": {"cols": 12, "md": 4},
                        "content": [
                            {
                                "component": "VTextField",
                                "props": {"model": "cron", "label": "每日巡检时间（Cron）", "placeholder": "0 5 * * *", "density": "compact"},
                            }
                        ],
                    },
                    {
                        "component": "VCol",
                        "props": {"cols": 12, "md": 4},
                        "content": [
                            {
                                "component": "VTextField",
                                "props": {"model": "audit_lookback_days", "label": "整理记录回溯天数", "type": "number", "density": "compact"},
                            }
                        ],
                    },
                ],
            },
            # 2. 订阅与选片护航
            *self._build_form_section_header("订阅护航", "新订阅自动配规，并定期松绑长期无进展的订阅"),
            {
                "component": "VRow",
                "props": {"dense": True},
                "content": [
                    self._build_form_switch("enable_subscribe_prerule", "订阅自动预配识别词"),
                    self._build_form_switch("enable_smart_sub_rules", "订阅自动预填清晰度与特效"),
                    self._build_form_switch("auto_unblock_subs", "受阻订阅自动松绑"),
                ],
            },
            # 3. 下载、整理与目录守护
            *self._build_form_section_header("下载、整理与目录守护", "拦截错季、画质降级与译名变动分裂，失败临时自动重试"),
            {
                "component": "VRow",
                "props": {"dense": True},
                "content": [
                    self._build_form_switch("enable_download_guard", "启用下载前预检"),
                    self._build_form_switch("enable_transfer_guard", "整理前同步拦截错季"),
                    self._build_form_switch("enable_overwrite_guard", "拒绝画质降级与跨年覆写"),
                    self._build_form_switch("enable_rename_align", "译名变动时自动对齐已有目录"),
                    self._build_form_switch("enable_duplicate_folder_guard", "监控并巡检同 ID 重复目录"),
                    self._build_form_switch("enable_transfer_retry", "整理失败自动重试"),
                ],
            },
            # 4. 综艺专项守护
            *self._build_form_section_header("综艺守护", "过滤纯享、花絮等非正片，并定期学习新词与缺集自诊"),
            {
                "component": "VRow",
                "props": {"dense": True, "class": "mb-3"},
                "content": [
                    self._build_form_switch("enable_variety_guard", "启用综艺正片与策略保护", md=6),
                    self._build_form_switch("enable_variety_learning", "启用综艺样本学习与缺集自诊", md=6),
                ],
            },
            # 5. 高级与选配参数（默认折叠，按需展开）
            {
                "component": "VExpansionPanels",
                "props": {"variant": "accordion", "multiple": True, "class": "mt-2"},
                "content": [
                    {
                        "component": "VExpansionPanel",
                        "props": {"value": "sec_llm"},
                        "content": [
                            {"component": "VExpansionPanelTitle", "text": "大模型设置（辅助决策、查站核实与模型覆盖）"},
                            {
                                "component": "VExpansionPanelText",
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"dense": True, "class": "mb-2"},
                                        "content": [
                                            self._build_form_switch("enable_llm", "启用大模型工具辅助决策", md=6),
                                            self._build_form_switch("enable_pt_probe_for_llm", "预配与排查时查站核实资源", md=6),
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"dense": True},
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
                                                            "density": "compact",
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
                                                            "items": _LLM_THINKING_ITEMS,
                                                            "density": "compact",
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VExpansionPanel",
                        "props": {"value": "sec_retry"},
                        "content": [
                            {"component": "VExpansionPanelTitle", "text": "自动处置与失败重试参数"},
                            {
                                "component": "VExpansionPanelText",
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"dense": True, "class": "mb-2"},
                                        "content": [
                                            self._build_form_switch("auto_apply_rules", "校验通过自动写识别词"),
                                            self._build_form_switch("auto_retransfer_healed", "修正后自动重整入库"),
                                            self._build_form_switch("auto_pause_mismatch", "错配自动暂停种子"),
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"dense": True},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "transfer_retry_interval_minutes",
                                                            "label": "失败整理检查间隔（分钟）",
                                                            "type": "number",
                                                            "density": "compact",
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
                                                            "model": "transfer_retry_max_attempts",
                                                            "label": "单条最多自动重试次数",
                                                            "type": "number",
                                                            "density": "compact",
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
                                                            "model": "transfer_retry_max_per_run",
                                                            "label": "单轮最多重排条数",
                                                            "type": "number",
                                                            "density": "compact",
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VExpansionPanel",
                        "props": {"value": "sec_strm"},
                        "content": [
                            {"component": "VExpansionPanelTitle", "text": ".strm 覆盖刷新设置（选配）"},
                            {
                                "component": "VExpansionPanelText",
                                "content": [
                                    {
                                        "component": "VRow",
                                        "props": {"dense": True, "class": "mb-2"},
                                        "content": [
                                            self._build_form_switch("enable_strm_sync", "启用 .strm 覆盖自动刷新", md=6),
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"dense": True},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 4},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "strm_root",
                                                            "label": ".strm 监控目录（留空关闭）",
                                                            "placeholder": "如：/media/strm",
                                                            "density": "compact",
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
                                                            "model": "emby_strm_prefix",
                                                            "label": "Emby 内 .strm 路径前缀（留空同左）",
                                                            "placeholder": "留空则与监控目录路径一致",
                                                            "density": "compact",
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
                                                            "model": "mediainfo_json_dir",
                                                            "label": "MediaInfoKeeper 缓存目录（选填）",
                                                            "placeholder": "留空仅按 .strm 内容指纹检测",
                                                            "density": "compact",
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "component": "VRow",
                                        "props": {"dense": True},
                                        "content": [
                                            {
                                                "component": "VCol",
                                                "props": {"cols": 12, "md": 6},
                                                "content": [
                                                    {
                                                        "component": "VTextField",
                                                        "props": {
                                                            "model": "strm_sync_interval_minutes",
                                                            "label": ".strm 检查间隔（分钟）",
                                                            "type": "number",
                                                            "density": "compact",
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
                                                            "model": "strm_max_per_run",
                                                            "label": "单次最多刷新 .strm 数",
                                                            "type": "number",
                                                            "density": "compact",
                                                        },
                                                    }
                                                ],
                                            },
                                        ],
                                    },
                                ],
                            },
                        ],
                    },
                ],
            },
        ]

        form = [{"component": "VForm", "content": form_content}]
        defaults = {
            "enabled": False,
            "enable_download_guard": True,
            "enable_transfer_guard": True,
            "enable_overwrite_guard": True,
            "enable_rename_align": True,
            "enable_duplicate_folder_guard": True,
            "enable_subscribe_prerule": True,
            "enable_smart_sub_rules": False,
            "auto_unblock_subs": True,
            "enable_pt_probe_for_llm": True,
            "enable_variety_guard": True,
            "enable_variety_learning": True,
            "auto_pause_mismatch": True,
            "auto_apply_rules": True,
            "auto_retransfer_healed": True,
            "enable_strm_sync": False,
            "enable_transfer_retry": True,
            "transfer_retry_interval_minutes": 30,
            "transfer_retry_max_attempts": DEFAULT_RETRY_MAX_ATTEMPTS,
            "transfer_retry_max_per_run": DEFAULT_RETRY_MAX_PER_RUN,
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
            sub_field_ledger = self._load_list_data("sub_field_ledger")
            sub_variety_ledger = self._load_list_data("sub_variety_ledger")
            unblock_suggestions = self._load_list_data("unblock_suggestions")
            learned_tokens_rows = self._load_list_data("learned_variety_extra_tokens")
            variety_diags = self._load_list_data("variety_diagnosis_findings")
            last_audit = self._load_dict_data("last_audit")
            strm_summary = self._load_dict_data("strm_summary")
            recent_strm = self._load_list_data("recent_strm_refreshes")
            recent_retries = self._load_list_data("recent_transfer_retries")
            recent_rename_aligns = self._load_list_data("recent_rename_aligns")
            saved_backoff = self._load_dict_data("transfer_retry_storage_backoff")
            last_status = self._load_dict_data("last_status")

        now_page_ts = time.time()
        page_backoff = prune_storage_backoff(saved_backoff, now_ts=now_page_ts)
        live_cooldowns, live_aliases, live_probed_ok = self._probe_host_storage_cooldowns()
        page_backoff = canonicalize_storage_backoff(page_backoff, live_aliases)
        reconcile_host_cooldowns(page_backoff, set(live_cooldowns.keys()), probed_ok=live_probed_ok)
        for ckey, cinfo in live_cooldowns.items():
            limit_until = float(cinfo.get("limit_until") or 0.0)
            disp = str(cinfo.get("display_name") or ckey)
            sig_key = f"host:{int(limit_until // 60)}" if limit_until > now_page_ts else "host:active"
            record_storage_rate_limit(
                page_backoff,
                ckey,
                now_ts=now_page_ts,
                signal_key=sig_key,
                host_limit_until=limit_until,
                host_live=True,
                reason=f"存储 {disp} 正处于宿主风控/限流冷却期",
                source="host_cooldown",
                display_name=disp,
            )
        active_backoffs = active_backoff_summary(page_backoff, now_ts=now_page_ts)

        open_downloads = [x for x in intercepted_dl if str(x.get("status") or "open") in ("paused", "open")]
        open_transfers = [x for x in intercepted_tr if x.get("status") == "blocked"]
        cross_findings = list(last_audit.get("cross_season_findings") or [])
        dup_findings = list(last_audit.get("duplicate_tmdb_findings") or [])
        sub_findings = list(last_audit.get("subscription_findings") or [])
        active_global_rules = [r for r in rule_ledger if r.get("status") == "applied"]
        active_sub_rules = [r for r in sub_rule_ledger if r.get("status") == "applied"]
        active_learned_rows = [r for r in learned_tokens_rows if r.get("status") == "applied"]
        alert_total = (
            len(open_downloads)
            + len(open_transfers)
            + len(cross_findings)
            + len(dup_findings)
            + len(sub_findings)
            + len(variety_diags)
            + len(unblock_suggestions)
        )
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
                        f"{p5_count} 项",
                        "warning" if p5_count > 0 else "secondary",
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

        if active_backoffs:
            bk_text = "、".join(
                f"{b['display_name']}（剩余约 {b['remaining_minutes']} 分钟）" for b in active_backoffs[:3]
            )
            pages.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": "warning",
                        "variant": "tonal",
                        "density": "compact",
                        "class": "mb-3",
                        "text": f"存储限流/风控冷却中：{bk_text}，冷却期暂缓自动重试，解封后先单条试探。",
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
                "text": "排查受阻订阅",
                "events": {"click": {"api": f"plugin/{plugin_id}/unblock_subs_now", "method": "post"}},
            },
            {
                "component": "VBtn",
                "props": {"variant": "outlined", "size": "small", "rounded": "lg"},
                "text": "综艺自学习",
                "events": {"click": {"api": f"plugin/{plugin_id}/learn_variety_now", "method": "post"}},
            },
            {
                "component": "VBtn",
                "props": {"variant": "outlined", "size": "small", "rounded": "lg"},
                "text": "重试失败整理",
                "events": {"click": {"api": f"plugin/{plugin_id}/retry_failed_transfers_now", "method": "post"}},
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

        # 首屏主区：健康巡检发现 + 待处理拦截与规则建议（需要人工关注的事项直接置顶展示）
        combined_findings = (
            [
                (
                    "重复目录",
                    d.get("id"),
                    str(d.get("title") or "-"),
                    d.get("summary"),
                )
                for d in dup_findings[:15]
            ]
            + [
                (
                    "综艺非正片" if f.get("kind") == "variety_extra_in_main_season" else "跨季",
                    f.get("id"),
                    f"{f.get('title')} S{int(f.get('season') or 0):02d}",
                    f.get("summary"),
                )
                for f in cross_findings[:15]
            ]
            + [
                (
                    "综艺自诊",
                    d.get("id"),
                    f"{d.get('title')} S{int(d.get('season') or 0):02d}",
                    d.get("summary"),
                )
                for d in variety_diags[:10]
            ]
            + [
                (
                    "受阻建议",
                    u.get("id"),
                    f"{u.get('title') or '-'} (#{int(u.get('sub_id') or 0)})",
                    u.get("summary"),
                )
                for u in unblock_suggestions[:10]
            ]
            + [
                (
                    "综艺订阅" if f.get("kind") in ("variety_missing_exclude", "variety_pilot_offset_hint") else "订阅",
                    f.get("id"),
                    str(f.get("title") or "-"),
                    f.get("summary"),
                )
                for f in sub_findings[:15]
            ]
        )
        audit_time = str(last_audit.get("time") or "")
        pages.append(
            {
                "component": "div",
                "props": {"class": "d-flex flex-wrap align-center justify-space-between ga-2 mb-2"},
                "content": [
                    {
                        "component": "div",
                        "props": {"class": "text-subtitle-1 font-weight-bold"},
                        "text": f"健康巡检发现（{len(combined_findings)} 项）"
                        + (f" · 最近巡检 {audit_time}" if audit_time else ""),
                    },
                    {"component": "div", "props": {"class": "d-flex flex-wrap ga-2"}, "content": action_btns},
                ],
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
            pages.append(self._build_compact_table(["类型", "对象", "说明", "操作"], f_rows))
        else:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-body-2 text-medium-emphasis mb-4"},
                    "text": "近期未发现跨季覆盖、重复目录或订阅异常。"
                    if audit_time
                    else "尚未执行过巡检，可点击右上角「立即巡检」。",
                }
            )

        def _build_transfer_rows(items: List[Dict[str, Any]], *, include_actions: bool = True) -> List[dict]:
            rows: List[dict] = []
            for t in items:
                tid_str = str(t.get("id") or "")
                kind_lbl = {
                    "overwrite_guard": "覆写保护",
                    "resource_submit_guard": "提交拦截",
                }.get(str(t.get("kind") or ""), "入库拦截")
                st_lbl = {
                    "healed": "已自愈重整",
                    "protected": "已拒绝覆写",
                    "blocked": "已拦截待核",
                    "dismissed": "已知悉",
                }.get(str(t.get("status") or ""), str(t.get("status") or "-"))
                note = str(t.get("heal_note") or t.get("reason") or "-")
                cells: List[dict] = [
                    {"component": "td", "text": str(t.get("time") or "")[5:16]},
                    {"component": "td", "text": kind_lbl},
                    {"component": "td", "text": str(t.get("title") or "-")},
                    {"component": "td", "text": st_lbl},
                    {"component": "td", "text": note},
                ]
                if include_actions:
                    cells.append(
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
                        }
                    )
                rows.append({"component": "tr", "content": cells})
            return rows

        def _build_download_rows(items: List[Dict[str, Any]], *, include_actions: bool = True) -> List[dict]:
            rows: List[dict] = []
            for item in items:
                rid = str(item.get("id") or "")
                st = str(item.get("status") or "open")
                st_label = {
                    "paused": "已暂停",
                    "open": "待核查",
                    "resumed": "已恢复",
                    "deleted": "已删除",
                    "ignored": "已忽略",
                }.get(st, st)
                cells: List[dict] = [
                    {"component": "td", "text": str(item.get("time") or "")[5:16]},
                    {"component": "td", "text": str(item.get("title") or "-")},
                    {"component": "td", "text": st_label},
                    {"component": "td", "text": str(item.get("reason") or "-")},
                ]
                if include_actions:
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
                    cells.append({"component": "td", "content": btns if btns else [{"component": "span", "text": "-"}]})
                rows.append({"component": "tr", "content": cells})
            return rows

        # 首屏：仅在存在待确认规则或待处理实时拦截时直接展开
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
            pages.append(self._build_compact_table(["剧集", "建议规则", "说明", "操作"], pr_rows))

        if open_transfers or open_downloads:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": f"待处理实时拦截（整理/覆写 {len(open_transfers)} 条 · 下载预检 {len(open_downloads)} 条）",
                }
            )
            if open_transfers:
                pages.append(
                    self._build_compact_table(
                        ["时间", "关卡", "剧集", "状态", "说明", "操作"],
                        _build_transfer_rows(open_transfers[:15]),
                    )
                )
            if open_downloads:
                pages.append(
                    self._build_compact_table(
                        ["时间", "剧集", "状态", "预检说明", "操作"],
                        _build_download_rows(open_downloads[:15]),
                    )
                )

        # 底部归档区：将已生效规则、已处理拦截、运行流水与 P5 抽样收纳为默认折叠的分组面板，避免长页刷屏
        archive_panels: List[dict] = []

        # 折叠面板 1：已生效规则与订阅调整
        rules_panel_body: List[dict] = []
        rules_title_parts: List[str] = []

        if sub_rule_ledger:
            rules_title_parts.append(f"订阅词 {len(active_sub_rules)}")
            rules_panel_body.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-2 font-weight-bold mb-1"},
                    "text": f"订阅预配识别词（生效 {len(active_sub_rules)} 条订阅）",
                }
            )
            sr_rows = []
            for r in sub_rule_ledger[:15]:
                sid = int(r.get("sub_id") or 0)
                is_active = r.get("status") == "applied"
                rules_txt = " ; ".join(r.get("rules") or [])
                rb_count = len(r.get("rolled_back_rules") or [])
                if is_active:
                    st_text = f"生效中（大模型已撤回 {rb_count} 条）" if (rb_count and r.get("rolled_back_by") == "llm") else "生效中"
                else:
                    st_text = "大模型已撤回" if r.get("rolled_back_by") == "llm" else "已撤回"
                sr_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": f"{r.get('title') or '-'} S{int(r.get('season') or 0):02d} (#{sid})"},
                            {"component": "td", "text": rules_txt[:140]},
                            {"component": "td", "text": st_text},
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
            rules_panel_body.append(self._build_compact_table(["订阅", "预配规则", "状态", "操作"], sr_rows, table_class="mb-3"))

        if rule_ledger:
            rules_title_parts.append(f"全局词 {len(active_global_rules)}")
            rules_panel_body.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-2 font-weight-bold mb-1"},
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
                            {
                                "component": "td",
                                "text": (
                                    "生效中"
                                    if is_active
                                    else ("大模型已撤回" if r.get("rolled_back_by") == "llm" else "已撤回")
                                ),
                            },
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
            rules_panel_body.append(self._build_compact_table(["剧集", "规则内容", "状态", "操作"], rl_rows, table_class="mb-3"))

        if sub_field_ledger:
            active_sf = [r for r in sub_field_ledger if r.get("status") == "applied"]
            rules_title_parts.append(f"条件调整 {len(active_sf)}")
            rules_panel_body.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-2 font-weight-bold mb-1"},
                    "text": f"订阅条件智能调整（生效 {len(active_sf)} 条）",
                }
            )
            sf_rows = []
            for r in sub_field_ledger[:15]:
                sid = int(r.get("sub_id") or 0)
                eid = str(r.get("id") or "")
                is_active = r.get("status") == "applied"
                s_num = parse_season_number(r.get("season"))
                s_lbl = f" S{s_num:02d}" if s_num else ""
                src_lbl = "受阻松绑" if r.get("source") == "auto_unblock" else "智能预填"
                chg_txt = self._format_sub_field_changes(
                    r.get("applied_fields") or {},
                    r.get("previous_fields") or {},
                )
                sf_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": f"{r.get('title') or '-'}{s_lbl} (#{sid})"},
                            {"component": "td", "text": f"[{src_lbl}] {chg_txt}"},
                            {"component": "td", "text": str(r.get("reason") or "-")},
                            {
                                "component": "td",
                                "text": (
                                    "生效中"
                                    if is_active
                                    else ("已覆盖" if r.get("status") == "superseded" else "已还原")
                                ),
                            },
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "warning"},
                                        "text": "一键还原",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/rollback_sub_fields",
                                                "method": "post",
                                                "params": {"id": eid, "sub_id": sid},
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
            rules_panel_body.append(self._build_compact_table(["订阅", "调整内容", "原因", "状态", "操作"], sf_rows, table_class="mb-3"))

        if sub_variety_ledger:
            active_var_subs = [r for r in sub_variety_ledger if r.get("status") == "applied"]
            rules_title_parts.append(f"综艺过滤 {len(active_var_subs)}")
            rules_panel_body.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-2 font-weight-bold mb-1"},
                    "text": f"综艺正片防非正片过滤（生效 {len(active_var_subs)} 条）",
                }
            )
            vl_rows = []
            for r in sub_variety_ledger[:15]:
                sid = int(r.get("sub_id") or 0)
                is_active = r.get("status") == "applied"
                vl_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": f"{r.get('title') or '-'} S{int(r.get('season') or 0):02d} (#{sid})"},
                            {
                                "component": "td",
                                "text": (
                                    "过滤纯享 / 花絮 / 先导 / 衍生等非正片（已放行可刮削加更）"
                                    if r.get("allow_plus")
                                    else "过滤纯享 / 加更 / 花絮 / 先导 / 衍生等非正片"
                                ),
                            },
                            {"component": "td", "text": "生效中" if is_active else "已撤回"},
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "warning"},
                                        "text": "撤回排除词",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/rollback_variety_exclude",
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
            rules_panel_body.append(self._build_compact_table(["综艺订阅", "保护内容", "状态", "操作"], vl_rows, table_class="mb-3"))

        if learned_tokens_rows:
            rules_title_parts.append(f"自学习词 {len(active_learned_rows)}")
            rules_panel_body.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-2 font-weight-bold mb-1"},
                    "text": f"自学习综艺非正片词典（生效 {len(active_learned_rows)} 个）",
                }
            )
            lt_rows = []
            for r in learned_tokens_rows[:15]:
                tok = str(r.get("token") or "")
                is_active = r.get("status") == "applied"
                sample_preview = str((r.get("samples") or [""])[0] if r.get("samples") else "")[:70]
                lt_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": tok},
                            {"component": "td", "text": str(r.get("reason") or "-") + (f"（例：{sample_preview}）" if sample_preview else "")},
                            {"component": "td", "text": "生效中" if is_active else "已加白停用"},
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "warning"},
                                        "text": "撤回并加白",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/rollback_learned_token",
                                                "method": "post",
                                                "params": {"token": tok},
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
            rules_panel_body.append(self._build_compact_table(["词条", "来源说明", "状态", "操作"], lt_rows, table_class=""))

        if rules_panel_body:
            archive_panels.append(
                {
                    "component": "VExpansionPanel",
                    "props": {"value": "pg_rules"},
                    "content": [
                        {
                            "component": "VExpansionPanelTitle",
                            "text": f"规则与订阅调整记录（生效：{' · '.join(rules_title_parts)}）",
                        },
                        {"component": "VExpansionPanelText", "content": rules_panel_body},
                    ],
                }
            )

        # 折叠面板 2：已处理的实时拦截与下载预检历史
        history_transfers = [x for x in intercepted_tr if x.get("status") != "blocked"]
        history_downloads = [x for x in intercepted_dl if str(x.get("status") or "open") not in ("paused", "open")]
        if history_transfers or history_downloads:
            hist_body: List[dict] = []
            if history_transfers:
                hist_body.append(
                    {
                        "component": "div",
                        "props": {"class": "text-subtitle-2 font-weight-bold mb-1"},
                        "text": f"整理与覆写保护记录（展示最近 {min(15, len(history_transfers))} 条）",
                    }
                )
                hist_body.append(
                    self._build_compact_table(
                        ["时间", "关卡", "剧集", "状态", "说明"],
                        _build_transfer_rows(history_transfers[:15], include_actions=False),
                        table_class="mb-3" if history_downloads else "",
                    )
                )
            if history_downloads:
                hist_body.append(
                    {
                        "component": "div",
                        "props": {"class": "text-subtitle-2 font-weight-bold mb-1"},
                        "text": f"下载预检已处理记录（展示最近 {min(15, len(history_downloads))} 条）",
                    }
                )
                hist_body.append(
                    self._build_compact_table(
                        ["时间", "剧集", "状态", "预检说明"],
                        _build_download_rows(history_downloads[:15], include_actions=False),
                        table_class="",
                    )
                )
            archive_panels.append(
                {
                    "component": "VExpansionPanel",
                    "props": {"value": "pg_intercept_hist"},
                    "content": [
                        {
                            "component": "VExpansionPanelTitle",
                            "text": f"实时拦截与下载预检历史（整理/覆写 {len(history_transfers)} 条 · 下载预检 {len(history_downloads)} 条）",
                        },
                        {"component": "VExpansionPanelText", "content": hist_body},
                    ],
                }
            )

        # 折叠面板 3：运行记录（目录防分裂对齐 + 整理失败自动重试 + .strm 媒体信息刷新）
        runtime_body: List[dict] = []
        runtime_parts: List[str] = []
        if recent_rename_aligns:
            runtime_parts.append(f"目录对齐 {len(recent_rename_aligns)}")
            runtime_body.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-2 font-weight-bold mb-1"},
                    "text": f"目录防分裂对齐记录（展示最近 {min(12, len(recent_rename_aligns))} 条）",
                }
            )
            ra_rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "text": str(x.get("time") or "")[5:16]},
                        {"component": "td", "text": "剧集" if x.get("media_type") == "tv" else "电影"},
                        {"component": "td", "text": str(x.get("rendered_folder") or "-")},
                        {"component": "td", "text": str(x.get("aligned_folder") or "-")},
                    ],
                }
                for x in recent_rename_aligns[:12]
            ]
            runtime_body.append(
                self._build_compact_table(
                    ["时间", "类型", "新译名目录", "对齐至已有目录"],
                    ra_rows,
                    table_class="mb-3" if (recent_retries or recent_strm) else "",
                )
            )
        if recent_retries:
            runtime_parts.append(f"失败重试 {len(recent_retries)}")
            runtime_body.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-2 font-weight-bold mb-1"},
                    "text": f"最近整理失败自动重试（展示最近 {min(12, len(recent_retries))} 条）",
                }
            )
            rt_rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "text": str(x.get("time") or "")[5:16]},
                        {"component": "td", "text": f"#{x.get('history_id', '')} {x.get('title') or '-'}"},
                        {"component": "td", "text": str(x.get("storage") or "-")},
                        {"component": "td", "text": f"{x.get('status') or '-'} ({x.get('attempt') or '-'})"},
                        {"component": "td", "text": str(x.get("note") or "-")[:90]},
                    ],
                }
                for x in recent_retries[:12]
            ]
            runtime_body.append(
                self._build_compact_table(
                    ["时间", "剧集 / 记录", "存储流向", "结果 / 次数", "说明"],
                    rt_rows,
                    table_class="mb-3" if recent_strm else "",
                )
            )
        if recent_strm:
            runtime_parts.append(f".strm 刷新 {len(recent_strm)}")
            runtime_body.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-2 font-weight-bold mb-1"},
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
            runtime_body.append(
                self._build_compact_table(["时间", "触发原因", "文件相对路径"], s_rows, table_class="")
            )
        if runtime_body:
            archive_panels.append(
                {
                    "component": "VExpansionPanel",
                    "props": {"value": "pg_runtime_logs"},
                    "content": [
                        {"component": "VExpansionPanelTitle", "text": f"自动处理运行记录（{' · '.join(runtime_parts)}）"},
                        {"component": "VExpansionPanelText", "content": runtime_body},
                    ],
                }
            )

        # 折叠面板 4：杜比视界 Profile 5 抽样
        if p5_samples:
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
            archive_panels.append(
                {
                    "component": "VExpansionPanel",
                    "props": {"value": "pg_dv_p5"},
                    "content": [
                        {
                            "component": "VExpansionPanelTitle",
                            "text": f"杜比视界 Profile 5 资源（共 {p5_count} 项，展示前 {min(12, len(p5_samples))} 项）",
                        },
                        {
                            "component": "VExpansionPanelText",
                            "content": [self._build_compact_table(["类型", "名称", "年份"], p5_rows, table_class="")],
                        },
                    ],
                }
            )

        if archive_panels:
            pages.append(
                {
                    "component": "VExpansionPanels",
                    "props": {"variant": "accordion", "multiple": True, "class": "mt-2"},
                    "content": archive_panels,
                }
            )

        return pages
