"""MoviePilot v3 插件：智能淘片（可插拔媒体服务器适配 + 全库查重 + 自动订阅）。"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
import json
import re
import threading
import time
from typing import Any, Coroutine, Dict, List, Optional, Sequence, Set, Tuple, TypeVar
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from app.application.subscription.delete import SubscribeDeletionActor
from app.chain.douban import DoubanChain
from app.chain.media import MediaChain
from app.chain.search import SearchChain
from app.chain.subscribe import SubscribeChain
from app.chain.tmdb import TmdbChain
from app.schemas.types import EventType, MediaSource, MediaType, MessageType, NotificationChannel
from app.sdk.config import settings
from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger
from app.sdk.media import MetaInfo
from app.sdk.plugin import _PluginBase
from app.sdk.queries import (
    DownloadHistoryFilter,
    MAX_QUERY_PAGE_SIZE,
    QueryPageRequest,
    SubscriptionFilter,
    SubscriptionHistoryFilter,
    list_download_history,
    list_subscription_history,
    list_subscriptions,
)
from app.sdk.services import MediaServerHelper

from .discovery import (
    CHANNEL_LABELS,
    CalendarRhythm,
    DiscoveryCandidate,
    DiscoveryConfig,
    HouseholdTasteProfile,
    MediaLibrarySnapshot,
    MpDedupIndex,
    build_calendar_rhythm,
    build_default_reason,
    build_library_taste_fingerprint,
    build_llm_brainstorm_prompt,
    build_llm_prompt,
    build_llm_taste_profile_prompt,
    build_mp_dedup_index,
    count_today_subscribed,
    detect_manually_deleted_keys,
    extract_detail_imdb_id,
    extract_recent_and_rejected_titles,
    find_stale_plugin_subscriptions,
    format_candidate_key,
    format_discovery_tag,
    is_already_known,
    merge_mp_wanted_seeds,
    normalize_mp_media_type,
    parse_iso_date,
    parse_iso_datetime,
    parse_llm_brainstorm,
    parse_llm_curation,
    parse_llm_selection,
    parse_llm_taste_profile,
    parse_tmdb_id,
    plan_tag_sync_actions,
    resolve_tmdb_genres,
    sanitize_secret_text,
    score_candidate,
    select_diverse_picks,
    select_diverse_shortlist,
    validate_ended_short_series,
    validate_release_and_quality,
)
from .douban_source import (
    merge_douban_into_snapshot,
    normalize_douban_id,
    parse_douban_user_lines,
    sync_douban_cache,
)
from .providers import (
    MediaLibraryProvider,
    ProviderScanError,
    ProviderScanOptions,
    get_provider,
    list_supported_server_types,
)
from .tools import (
    CuratorToolRuntime,
    ToolLoopResult,
    run_tool_assisted_llm,
)

_T = TypeVar("_T")
_PT_RES_RE = re.compile(r"(2160p|4k|1080p|720p)", re.IGNORECASE)
_PT_SUB_MARKERS = ("中字", "中文字幕", "简繁", "简体", "繁体", "国语", "国粤", "特效字幕", "chinese", "chs", "cht")


class MpDedupQueryError(RuntimeError):
    """MoviePilot 订阅或历史查重失败时抛出（Fail-Closed）。"""


def _split_csv(text: Any) -> Tuple[str, ...]:
    if not text:
        return ()
    if isinstance(text, (list, tuple, set)):
        items = [str(x).strip() for x in text if str(x).strip()]
    else:
        raw = str(text).replace("，", ",").replace("\n", ",")
        items = [part.strip() for part in raw.split(",") if part.strip()]
    return tuple(items)


def _safe_int(value: Any, default: int, min_val: int, max_val: int) -> int:
    if isinstance(value, bool):
        return default
    try:
        num = int(value)
    except (TypeError, ValueError, OverflowError):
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


def _resolve_host_tz() -> Any:
    """解析 MoviePilot 配置的本地时区（settings.TZ），不可用时回退 UTC。"""
    tz_name = str(getattr(settings, "TZ", "") or "").strip()
    if tz_name:
        try:
            return ZoneInfo(tz_name)
        except (ZoneInfoNotFoundError, ValueError):
            pass
    return timezone.utc


def _run_coro_sync(coro: Coroutine[Any, Any, _T], *, timeout: float = 60.0) -> _T:
    """
    在同步插件方法中安全执行异步协程：
    优先投递到 MoviePilot 主事件循环（避免与宿主异步连接池/OAuth 锁跨 loop 冲突）；
    若未登记主循环（例如离线单测）则回退到独立事件循环执行。
    """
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


def _normalize_llm_model(value: Any) -> str:
    """兼容 VCombobox 字符串与 {title, value} 对象，提取干净的模型 ID。"""
    if isinstance(value, dict):
        raw = value.get("value") or value.get("title") or ""
    elif value is None or isinstance(value, bool):
        raw = ""
    else:
        raw = str(value)
    return str(raw).strip()


def _normalize_thinking_level(value: Any) -> str:
    """规范化大模型思考档位，无效或留空时回退 auto（避免静默落为 off）。"""
    norm = str(value or "").strip().lower()
    return norm if norm in _LLM_THINKING_LEVELS else "auto"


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


def _build_tmdb_poster_url(poster_path: str) -> str:
    """结合 MoviePilot 主程序 TMDB_IMAGE_DOMAIN 拼装或重写海报链接（兼容自定义反代域名）。"""
    raw = str(poster_path or "").strip()
    if not raw:
        return ""
    domain = (
        str(getattr(settings, "TMDB_IMAGE_DOMAIN", None) or "image.tmdb.org")
        .strip()
        .removeprefix("https://")
        .removeprefix("http://")
        .strip("/")
        or "image.tmdb.org"
    )
    if raw.startswith("/"):
        return f"https://{domain}/t/p/w500{raw}"
    if raw.startswith(("http://", "https://")):
        if domain != "image.tmdb.org":
            for prefix in ("https://image.tmdb.org/t/p/", "http://image.tmdb.org/t/p/"):
                if raw.startswith(prefix):
                    return f"https://{domain}/t/p/{raw[len(prefix):]}"
        return raw
    return ""


def _extract_media_info_fields(media: Any) -> Dict[str, Any]:
    """兼容 MoviePilot MediaInfo 对象与原始 TMDB dict，提取标准字段。"""
    if isinstance(media, dict):
        raw = media
        tmdb_id = parse_tmdb_id(raw.get("id") or raw.get("tmdb_id"))
        mtype = normalize_mp_media_type(raw.get("media_type"))
        if mtype is None:
            mtype = "movie" if raw.get("title") else "tv"
        title = str(raw.get("title") or raw.get("name") or "").strip()
        original_title = str(raw.get("original_title") or raw.get("original_name") or "").strip()
        rel_date = str(raw.get("release_date") or raw.get("first_air_date") or "").strip()
        year = rel_date[:4] if len(rel_date) >= 4 else str(raw.get("year") or "").strip()
        vote_avg = float(raw.get("vote_average") or 0.0)
        vote_cnt = int(raw.get("vote_count") or 0)
        overview = str(raw.get("overview") or "").strip()
        adult = bool(raw.get("adult") is True)
        genres = resolve_tmdb_genres(raw.get("genre_ids"), raw.get("genres"))
        imdb_id = extract_detail_imdb_id(raw)
        poster_url = _build_tmdb_poster_url(str(raw.get("poster_path") or ""))
    else:
        raw = getattr(media, "tmdb_info", None) or {}
        if not isinstance(raw, dict):
            raw = {}
        tmdb_id = parse_tmdb_id(getattr(media, "tmdb_id", None) or raw.get("id"))
        mtype = normalize_mp_media_type(getattr(media, "type", None) or raw.get("media_type"))
        if mtype is None:
            mtype = "movie" if (raw.get("title") or getattr(media, "title", None)) else "tv"
        title = str(getattr(media, "title", None) or raw.get("title") or raw.get("name") or "").strip()
        original_title = str(
            getattr(media, "original_title", None) or raw.get("original_title") or raw.get("original_name") or ""
        ).strip()
        rel_date = str(
            getattr(media, "release_date", None) or raw.get("release_date") or raw.get("first_air_date") or ""
        ).strip()
        year = str(getattr(media, "year", None) or (rel_date[:4] if len(rel_date) >= 4 else "")).strip()
        vote_avg = float(getattr(media, "vote_average", None) or raw.get("vote_average") or 0.0)
        vote_cnt = int(getattr(media, "vote_count", None) or raw.get("vote_count") or 0)
        overview = str(getattr(media, "overview", None) or raw.get("overview") or "").strip()
        adult = bool(getattr(media, "adult", None) is True or raw.get("adult") is True)
        genres = resolve_tmdb_genres(
            getattr(media, "genre_ids", None) or raw.get("genre_ids"),
            raw.get("genres"),
        )
        imdb_id = str(getattr(media, "imdb_id", None) or extract_detail_imdb_id(raw) or "").strip().lower()
        poster_url = _build_tmdb_poster_url(str(getattr(media, "poster_path", None) or raw.get("poster_path") or ""))

    raw_rt = raw.get("runtime") if isinstance(media, dict) else (getattr(media, "runtime", None) or raw.get("runtime"))
    rt_minutes = 0
    if isinstance(raw_rt, (int, float)) and not isinstance(raw_rt, bool) and int(raw_rt) > 0:
        rt_minutes = int(raw_rt)

    return {
        "tmdb_id": tmdb_id,
        "media_type": mtype,
        "title": title,
        "original_title": original_title,
        "release_date": rel_date,
        "year": year,
        "vote_average": vote_avg,
        "vote_count": vote_cnt,
        "overview": overview,
        "adult": adult,
        "genres": genres,
        "imdb_id": imdb_id,
        "poster_url": poster_url,
        "runtime_minutes": rt_minutes,
        "raw": raw,
    }


def _extract_douban_id(media: Any) -> Optional[str]:
    """从豆瓣 MediaInfo 对象提取豆瓣条目 ID。"""
    for attr in ("douban_id", "media_id"):
        val = getattr(media, attr, None)
        if val is not None and str(val).strip():
            return str(val).strip()
    raw = getattr(media, "douban_info", None)
    if isinstance(raw, dict) and raw.get("id"):
        return str(raw["id"]).strip()
    return None


class SmartDiscover(_PluginBase):
    """通用媒体库智能淘片订阅插件（当前内置 Emby 适配器，预留多媒体服务器扩展接口）。"""

    plugin_name = "智能淘片"
    plugin_desc = (
        "读取媒体库多人观影记录与 MoviePilot 豆瓣想看信号，结合全量订阅和下载历史严格去重，"
        "自动发现并订阅库外高分电影、已完结单季短剧、已看剧集下一季和系列续集（支持复用主程序 AI 终选）。"
    )
    plugin_icon = "Youtube_A.png"
    plugin_version = "1.11.1"
    plugin_author = "EkkoG"
    author_url = "https://github.com/EkkoG/MoviePilot-Plugins"
    plugin_config_prefix = "smartdiscover_"
    plugin_order = 28
    auth_level = 2

    def __init__(self) -> None:
        super().__init__()
        self._config_lock = threading.Lock()
        self._run_lock = threading.Lock()
        self._tag_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._reset_defaults()

    def _reset_defaults(self) -> None:
        self._enabled: bool = False
        self._notify: bool = True
        self._cron: str = "0 2 * * *"
        self._media_server: str = ""
        self._excluded_libraries: str = ""
        self._excluded_users: str = ""
        self._skip_adult_providers: bool = True
        self._daily_limit: int = 2
        self._min_rating: float = 7.5
        self._min_votes: int = 150
        self._include_movies: bool = True
        self._include_short_series: bool = True
        self._max_short_episodes: int = 16
        self._include_next_seasons: bool = True
        self._include_sequels: bool = True
        self._include_creators: bool = True
        self._include_theatrical: bool = True
        self._include_douban: bool = True
        self._include_trending: bool = True
        self._stale_days: int = 7
        self._excluded_genres: str = "纪录,真人秀,脱口秀,新闻"
        self._subscribe_username: str = "智能淘片"
        self._discovery_tag: str = "智能淘片"
        self._tag_ttl_days: int = 14
        self._llm_enabled: bool = True
        self._llm_model: str = ""
        self._llm_thinking_level: str = "auto"
        self._llm_tools_enabled: bool = True
        self._llm_pt_check_enabled: bool = True
        self._llm_web_search_enabled: bool = True
        self._douban_enabled: bool = False
        self._douban_users: str = ""

    def init_plugin(self, config: Optional[Dict[str, Any]] = None) -> None:
        """读取并校验配置，不清除运行中停止信号，不产生隐式订阅副作用。"""
        with self._config_lock:
            self._reset_defaults()
            if not config:
                return
            self._enabled = bool(config.get("enabled", False))
            self._notify = bool(config.get("notify", True))
            self._cron = str(config.get("cron") or "0 2 * * *").strip() or "0 2 * * *"
            self._media_server = str(config.get("media_server") or "").strip()
            self._excluded_libraries = str(config.get("excluded_libraries") or "").strip()
            self._excluded_users = str(config.get("excluded_users") or "").strip()
            self._skip_adult_providers = bool(config.get("skip_adult_providers", True))
            self._daily_limit = _safe_int(config.get("daily_limit"), 2, 1, 20)
            self._min_rating = _safe_float(config.get("min_rating"), 7.5, 5.0, 9.5)
            self._min_votes = _safe_int(config.get("min_votes"), 150, 10, 50000)
            self._include_movies = bool(config.get("include_movies", True))
            self._include_short_series = bool(config.get("include_short_series", True))
            self._max_short_episodes = _safe_int(config.get("max_short_episodes"), 16, 3, 50)
            self._include_next_seasons = bool(config.get("include_next_seasons", True))
            self._include_sequels = bool(config.get("include_sequels", True))
            self._include_creators = bool(config.get("include_creators", True))
            self._include_theatrical = bool(config.get("include_theatrical", True))
            self._include_douban = bool(config.get("include_douban", True))
            self._include_trending = bool(config.get("include_trending", True))
            self._stale_days = _safe_int(config.get("stale_days"), 7, 0, 90)
            self._excluded_genres = str(
                config.get("excluded_genres")
                if config.get("excluded_genres") is not None
                else "纪录,真人秀,脱口秀,新闻"
            ).strip()
            self._subscribe_username = str(config.get("subscribe_username") or "智能淘片").strip() or "智能淘片"
            self._discovery_tag = str(
                config.get("discovery_tag") if config.get("discovery_tag") is not None else "智能淘片"
            ).strip()
            self._tag_ttl_days = _safe_int(config.get("tag_ttl_days"), 14, 0, 90)
            self._llm_enabled = bool(config.get("llm_enabled", True))
            self._llm_model = _normalize_llm_model(config.get("llm_model"))
            self._llm_thinking_level = _normalize_thinking_level(config.get("llm_thinking_level"))
            self._llm_tools_enabled = bool(config.get("llm_tools_enabled", True))
            self._llm_pt_check_enabled = bool(config.get("llm_pt_check_enabled", True))
            self._llm_web_search_enabled = bool(config.get("llm_web_search_enabled", True))
            self._douban_enabled = bool(config.get("douban_enabled", False))
            self._douban_users = str(config.get("douban_users") or "").strip()

        if bool(config.get("import_douban_once", False)):
            try:
                imported_ids = self._discover_mp_douban_sync_users()
                with self._config_lock:
                    existing_text = self._douban_users
                    existing_pairs = parse_douban_user_lines(existing_text)
                    existing_dids = {did.casefold() for _eu, did in existing_pairs}
                    new_lines = [did for did in imported_ids if did.casefold() not in existing_dids]
                    if new_lines:
                        self._douban_users = "\n".join([*([existing_text] if existing_text else []), *new_lines])
                        self._douban_enabled = True
                    updated_cfg = dict(config)
                    updated_cfg["douban_users"] = self._douban_users
                    updated_cfg["douban_enabled"] = self._douban_enabled
                    updated_cfg["import_douban_once"] = False
                self.update_config(updated_cfg)
                if new_lines:
                    logger.info(f"[SmartDiscover] 已从豆瓣同步插件导入 {len(new_lines)} 位豆瓣成员")
                else:
                    logger.info("[SmartDiscover] 未发现可新增的豆瓣同步插件成员")
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[SmartDiscover] 保存时导入豆瓣成员失败: {sanitize_secret_text(str(exc), [])}")

    def _snapshot_config(self) -> DiscoveryConfig:
        with self._config_lock:
            return DiscoveryConfig(
                media_server=self._media_server,
                notify=self._notify,
                llm_enabled=self._llm_enabled,
                llm_model=self._llm_model,
                llm_thinking_level=self._llm_thinking_level,
                llm_tools_enabled=self._llm_tools_enabled,
                llm_pt_check_enabled=self._llm_pt_check_enabled,
                llm_web_search_enabled=self._llm_web_search_enabled,
                daily_limit=self._daily_limit,
                min_rating=self._min_rating,
                min_votes=self._min_votes,
                include_movies=self._include_movies,
                include_short_series=self._include_short_series,
                max_short_episodes=self._max_short_episodes,
                include_next_seasons=self._include_next_seasons,
                include_sequels=self._include_sequels,
                include_creators=self._include_creators,
                include_theatrical=self._include_theatrical,
                include_douban=self._include_douban,
                include_trending=self._include_trending,
                stale_days=self._stale_days,
                excluded_genres=_split_csv(self._excluded_genres),
                excluded_libraries=_split_csv(self._excluded_libraries),
                excluded_users=_split_csv(self._excluded_users),
                skip_adult_providers=self._skip_adult_providers,
                subscribe_username=self._subscribe_username,
                discovery_tag=self._discovery_tag,
                tag_ttl_days=self._tag_ttl_days,
                douban_enabled=self._douban_enabled,
                douban_users=self._douban_users,
            )

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """注册远程命令，支持在聊天工具中直接试跑预览或触发一次淘片。"""
        return [
            {
                "cmd": "/taopian",
                "event": EventType.PluginAction,
                "desc": "智能淘片试跑预览",
                "category": "订阅",
                "data": {"action": "smartdiscover_preview"},
            },
            {
                "cmd": "/taopian_run",
                "event": EventType.PluginAction,
                "desc": "立即执行一次智能淘片",
                "category": "订阅",
                "data": {"action": "smartdiscover_run"},
            },
        ]

    @eventmanager.register(EventType.PluginAction)
    def handle_command(self, event: Event) -> None:
        """响应远程命令，在对应消息渠道和来源机器人回复试跑或订阅结果。"""
        if not self._enabled:
            return
        if not event or not event.event_data:
            return
        data = event.event_data
        action = getattr(data, "action", None) or (data.get("action") if isinstance(data, dict) else None)
        if action not in ("smartdiscover_preview", "smartdiscover_run"):
            return

        channel_raw = getattr(data, "channel", None) or (data.get("channel") if isinstance(data, dict) else None)
        source = getattr(data, "source", None) or (data.get("source") if isinstance(data, dict) else None)
        userid = getattr(data, "user", None) or (data.get("user") if isinstance(data, dict) else None)
        channel: Optional[NotificationChannel] = None
        if isinstance(channel_raw, NotificationChannel):
            channel = channel_raw
        elif channel_raw:
            try:
                channel = NotificationChannel(str(channel_raw))
            except ValueError:
                channel = None

        dry_run = action == "smartdiscover_preview"
        result = self.execute_discovery(dry_run=dry_run, send_global_notify=False)
        items = result.get("items") or []
        lines = [str(result.get("msg") or "执行完成")]
        first_poster = ""
        for it in items[:8]:
            if not first_poster and it.get("poster_url"):
                first_poster = str(it["poster_url"])
            lines.append(self._format_notify_item_line(it))
        post_kwargs: Dict[str, Any] = {
            "channel": channel,
            "mtype": MessageType.Subscribe,
            "title": "智能淘片试跑预览" if dry_run else "智能淘片执行结果",
            "text": "\n".join(lines),
            "image": first_poster or None,
            "userid": str(userid) if userid else None,
        }
        if source:
            post_kwargs["source"] = str(source)
        self.post_message(**post_kwargs)

    @staticmethod
    def _field_of(obj: Any, key: str) -> Any:
        if obj is None:
            return None
        if isinstance(obj, dict):
            return obj.get(key)
        return getattr(obj, key, None)

    @eventmanager.register(EventType.TransferComplete)
    def handle_transfer_complete(self, event: Event) -> None:
        """
        监听 MoviePilot 整理入库完成事件：
        若入库影片是本插件近期淘片订阅的，立即登记待打标队列并尝试为媒体服务器条目打上推广标签，
        使下游推荐插件（如 Emby.DailyPicks）第一时间豁免新片降权并优先曝光。
        """
        if not self._enabled or not event or not event.event_data:
            return
        cfg = self._snapshot_config()
        if not cfg.discovery_tag:
            return

        data = event.event_data
        mediainfo = self._field_of(data, "mediainfo")
        if mediainfo is None:
            return
        meta = self._field_of(data, "meta")

        mtype = normalize_mp_media_type(self._field_of(mediainfo, "type"))
        tmdb_id = parse_tmdb_id(self._field_of(mediainfo, "tmdb_id"))
        if not tmdb_id:
            # 仅在 media_source 明确为 TMDB 时才回退读取 media_id，防止豆瓣/Bangumi 数字 ID 撞车
            raw_src = self._field_of(mediainfo, "media_source")
            src_str = str(getattr(raw_src, "value", raw_src) or "").strip().lower()
            if src_str in ("themoviedb", "tmdb"):
                tmdb_id = parse_tmdb_id(self._field_of(mediainfo, "media_id"))
        if not mtype or not tmdb_id:
            return

        transferred_season = parse_tmdb_id(
            self._field_of(meta, "begin_season") or self._field_of(mediainfo, "season")
        )
        title = str(self._field_of(mediainfo, "title") or "").strip()
        local_tz = _resolve_host_tz()
        now_dt = datetime.now(local_tz)
        now_utc = now_dt.astimezone(timezone.utc)
        now_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")
        active_ttl = max(1, cfg.tag_ttl_days) if cfg.tag_ttl_days > 0 else 30
        cutoff_ts = now_utc.timestamp() - active_ttl * 86400

        history: List[Dict[str, Any]] = list(self.get_data("history") or [])

        # 只匹配近期有效期内的本插件淘片记录（防止过期摘标后，日后洗版/重刮削再次误打标）
        matched = False
        matched_reason = ""
        for rec in history:
            if str(rec.get("status") or "").strip().lower() != "subscribed":
                continue
            if normalize_mp_media_type(rec.get("media_type")) != mtype or parse_tmdb_id(rec.get("tmdb_id")) != tmdb_id:
                continue
            rec_dt = parse_iso_datetime(rec.get("time"), default_tz=local_tz)
            if rec_dt is not None and rec_dt.timestamp() < cutoff_ts:
                continue
            if mtype == "tv":
                rec_season = parse_tmdb_id(rec.get("season"))
                if rec_season and transferred_season and rec_season != transferred_season:
                    continue
            matched = True
            matched_reason = str(rec.get("reason") or "").strip()
            if not title:
                title = str(rec.get("title") or "").strip()
            break
        if not matched:
            return

        newly_enqueued = False
        with self._tag_lock:
            tag_ledger: List[Dict[str, Any]] = list(self.get_data("tag_ledger") or [])
            already_tagged = any(
                normalize_mp_media_type(e.get("media_type")) == mtype and parse_tmdb_id(e.get("tmdb_id")) == tmdb_id
                for e in tag_ledger
            )
            if already_tagged:
                return
            pending: List[Dict[str, Any]] = list(self.get_data("pending_tags") or [])
            exists = any(
                normalize_mp_media_type(p.get("media_type")) == mtype and parse_tmdb_id(p.get("tmdb_id")) == tmdb_id
                for p in pending
            )
            if not exists:
                pending.append(
                    {
                        "media_type": mtype,
                        "tmdb_id": tmdb_id,
                        "title": title,
                        "reason": matched_reason,
                        "queued_at": now_str,
                    }
                )
                self.save_data("pending_tags", pending[-100:])
                newly_enqueued = True

        # 仅当新入队时立即同步一次（避免整季 12 集连续触发 12 次同步风暴）；若 Emby 尚未扫入由 15 分钟轮询补打
        if newly_enqueued:
            self.sync_pending_tags()

    def get_service(self) -> List[Dict[str, Any]]:
        """注册定时淘片任务与轻量标签同步任务（使用 MoviePilot 时区配置）。"""
        with self._config_lock:
            enabled = self._enabled
            cron_expr = self._cron
            discovery_tag = self._discovery_tag
            tag_ttl_days = self._tag_ttl_days
        if not enabled:
            return []
        services: List[Dict[str, Any]] = []
        if cron_expr:
            try:
                trigger = CronTrigger.from_crontab(cron_expr, timezone=settings.TZ)
                services.append(
                    {
                        "id": f"{self.__class__.__name__}_schedule",
                        "name": "智能淘片",
                        "trigger": trigger,
                        "func": self.run_scheduled_discovery,
                        "kwargs": {},
                    }
                )
            except Exception as exc:  # noqa: BLE001
                logger.error(f"[SmartDiscover] 定时表达式无效 ({cron_expr}): {exc}")
        if discovery_tag or tag_ttl_days > 0:
            services.append(
                {
                    "id": f"{self.__class__.__name__}_tag_sync",
                    "name": "智能淘片入库标签同步",
                    "trigger": IntervalTrigger(minutes=15, timezone=settings.TZ),
                    "func": self.sync_pending_tags,
                    "kwargs": {},
                }
            )
        return services

    def get_api(self) -> List[Dict[str, Any]]:
        """注册前端按钮与外部自动化共用的接口（auth=bear 同时支持 Web 登录态与 X-API-KEY）。"""
        return [
            {
                "path": "/dry_run",
                "endpoint": self.api_dry_run,
                "auth": "bear",
                "methods": ["POST"],
                "summary": "试跑预览（不下单）",
                "description": "执行完整媒体库扫描、全库去重与候选评分，仅保存预览结果，不添加任何订阅",
            },
            {
                "path": "/run_now",
                "endpoint": self.api_run_now,
                "auth": "bear",
                "methods": ["POST"],
                "summary": "立即执行一次淘片",
                "description": "按当前每日额度执行一次淘片并添加订阅",
            },
            {
                "path": "/clear_history",
                "endpoint": self.api_clear_history,
                "auth": "bear",
                "methods": ["POST"],
                "summary": "清空展示记录",
                "description": "清空预览缓存与展示历史（保留被手动删除的长期忽略名单）",
            },
            {
                "path": "/reset_ignored",
                "endpoint": self.api_reset_ignored,
                "auth": "bear",
                "methods": ["POST"],
                "summary": "重置忽略名单",
                "description": "清空长期忽略名单，允许之前超时或被删除的影片重新参与候选",
            },
            {
                "path": "/sync_tags",
                "endpoint": self.api_sync_tags,
                "auth": "bear",
                "methods": ["POST"],
                "summary": "立即同步推广标签",
                "description": "为已入库的近期淘片补打推广标签，并摘除已过期的旧标签",
            },
            {
                "path": "/import_douban_users",
                "endpoint": self.api_import_douban_users,
                "auth": "bear",
                "methods": ["POST"],
                "summary": "从豆瓣同步插件预填豆瓣用户",
                "description": "一次性读取同 MoviePilot 实例内已配置的豆瓣用户清单，补入本插件配置（不产生强依赖）",
            },
        ]

    def stop_service(self) -> None:
        self._stop_event.set()

    # ------------------------------------------------------------------
    # API 回调入口
    # ------------------------------------------------------------------

    def _save_status(self, *, level: str, message: str, mode: str) -> None:
        self.save_data(
            "last_status",
            {
                "time": datetime.now(_resolve_host_tz()).strftime("%Y-%m-%d %H:%M:%S"),
                "level": level,
                "mode": mode,
                "message": message,
            },
        )

    @staticmethod
    def _api_response(success: bool, message: str = "", data: Any = None) -> Dict[str, Any]:
        """返回符合 MoviePilot v3 前端拦截器校验（严格 3 键 success/message/data）的标准响应信封。"""
        return {
            "success": bool(success),
            "message": str(message or ""),
            "data": data,
        }

    def api_dry_run(self) -> Dict[str, Any]:
        """试跑预览：不修改插件配置、不添加订阅、不扣减今日额度。"""
        res = self.execute_discovery(dry_run=True)
        return self._api_response(res.get("code") == 0, str(res.get("msg") or ""), data=res)

    def api_run_now(self) -> Dict[str, Any]:
        """手动立即执行一次正式淘片。"""
        res = self.execute_discovery(dry_run=False)
        return self._api_response(res.get("code") == 0, str(res.get("msg") or ""), data=res)

    def api_clear_history(self) -> Dict[str, Any]:
        """仅清空试跑预览缓存，绝不清空淘片订阅记录（订阅记录用于每日额度统计、僵尸清理与追踪台账）。"""
        if not self._run_lock.acquire(blocking=False):
            return self._api_response(False, "正在执行淘片任务，请稍后再操作")
        try:
            self.save_data("last_preview", {})
            self._save_status(level="info", mode="clear", message="已清空试跑预览（淘片订阅记录永久保留）")
            return self._api_response(True, "已清空试跑预览")
        finally:
            self._run_lock.release()

    def api_reset_ignored(self) -> Dict[str, Any]:
        """清空长期忽略名单并记录重置时间，避免历史记录在下次运行时重新写回已忽略条目。"""
        if not self._run_lock.acquire(blocking=False):
            return self._api_response(False, "正在执行淘片任务，请稍后再操作")
        try:
            reset_ts = datetime.now(_resolve_host_tz()).strftime("%Y-%m-%d %H:%M:%S")
            self.save_data("ignored_keys", [])
            self.save_data("ignored_reset_at", reset_ts)
            self._save_status(level="info", mode="reset_ignored", message="已重置长期忽略名单，历史超时或删除的条目可重新参与候选")
            return self._api_response(True, "已重置长期忽略名单", data={"reset_at": reset_ts})
        finally:
            self._run_lock.release()

    def api_sync_tags(self) -> Dict[str, Any]:
        """手动触发一次推广标签补打与过期清理。"""
        res = self.sync_pending_tags(force_scan_history=True)
        msg = str(res.get("msg") or "标签同步完成")
        self._save_status(
            level="success" if res.get("code") == 0 else "error",
            mode="sync_tags",
            message=msg,
        )
        return self._api_response(res.get("code") == 0, msg, data=res)

    @staticmethod
    def _discover_mp_douban_sync_users() -> List[str]:
        """可选便捷辅助：读取同实例 MoviePilot 中「豆瓣同步」插件的成员 ID（失败静默返回空列表）。"""
        imported_ids: List[str] = []
        seen_l: set[str] = set()

        def _collect_from_cfg(cfg_obj: Any) -> None:
            if not isinstance(cfg_obj, dict):
                return
            raw_users = cfg_obj.get("users") or cfg_obj.get("user_ids") or ""
            if isinstance(raw_users, list):
                tokens = [str(x).strip() for x in raw_users if str(x).strip()]
            else:
                tokens = [p.strip() for p in re.split(r"[,，;\n\r]+", str(raw_users)) if p.strip()]
            for tok in tokens:
                did = normalize_douban_id(tok)
                if did and did.casefold() not in seen_l:
                    seen_l.add(did.casefold())
                    imported_ids.append(did)

        # 1. MoviePilot v3 主路径：查询 PluginInstance 表（source_plugin_id / instance_id 为 DoubanSync）
        try:
            from sqlalchemy import select
            from app.db.models.plugininstance import PluginInstance
            from app.db.uow import run_sync_transaction

            def _q_douban_cfg(db: Any) -> List[Any]:
                rows = db.execute(
                    select(PluginInstance.config_data).where(
                        (PluginInstance.source_plugin_id == "DoubanSync")
                        | (PluginInstance.instance_id == "DoubanSync")
                    )
                ).all()
                return [r[0] for r in rows if r and r[0]]

            for raw_cfg in run_sync_transaction(_q_douban_cfg) or ():
                if isinstance(raw_cfg, str):
                    try:
                        raw_cfg = json.loads(raw_cfg)
                    except ValueError:
                        continue
                _collect_from_cfg(raw_cfg)
        except ImportError:
            pass
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"[SmartDiscover] 查询 v3 PluginInstance 豆瓣配置跳过: {sanitize_secret_text(str(exc), [])}")

        # 2. 兼容兜底：查询 SystemConfigOper（兼容 v3 app.db.oper.systemconfig 与旧版 app.db.systemconfig_oper）
        if not imported_ids:
            oper_cls = None
            for mod_path in ("app.db.oper.systemconfig", "app.db.systemconfig_oper"):
                try:
                    mod = __import__(mod_path, fromlist=["SystemConfigOper"])
                    oper_cls = getattr(mod, "SystemConfigOper", None)
                    if oper_cls is not None:
                        break
                except ImportError:
                    continue
            if oper_cls is not None:
                try:
                    oper = oper_cls()
                    for key in ("DoubanSync", "plugin.DoubanSync", "PluginConfigs"):
                        val = oper.get(key)
                        if not isinstance(val, dict):
                            continue
                        if key == "PluginConfigs":
                            sub = val.get("DoubanSync")
                            if not isinstance(sub, dict):
                                continue
                            _collect_from_cfg(sub)
                        else:
                            _collect_from_cfg(val)
                        if imported_ids:
                            break
                except Exception as exc:  # noqa: BLE001
                    logger.debug(f"[SmartDiscover] 查询 SystemConfig 豆瓣配置跳过: {sanitize_secret_text(str(exc), [])}")

        return imported_ids

    def api_import_douban_users(self) -> Dict[str, Any]:
        """一次性从同实例 MoviePilot 豆瓣插件预填用户清单（兼容 v3 PluginInstance 与旧版 SystemConfig，无强依赖）。"""
        imported_ids = self._discover_mp_douban_sync_users()

        if not imported_ids:
            return self._api_response(
                True,
                "未在当前 MoviePilot 中找到已配置的豆瓣用户，可直接在配置页粘贴「Emby用户名=豆瓣ID」",
                data={"imported": 0},
            )

        with self._config_lock:
            existing_text = self._douban_users
        existing_pairs = parse_douban_user_lines(existing_text)
        existing_dids = {did.casefold() for _eu, did in existing_pairs}
        new_lines = [did for did in imported_ids if did.casefold() not in existing_dids]
        if not new_lines:
            return self._api_response(
                True,
                f"已检测到的 {len(imported_ids)} 位豆瓣用户均在列表中，无需重复导入",
                data={"imported": 0, "existing": len(imported_ids)},
            )

        merged_text = "\n".join([*([existing_text] if existing_text else []), *new_lines])
        try:
            current_cfg = dict(self.get_config() or {})
            current_cfg["douban_users"] = merged_text
            current_cfg["douban_enabled"] = True
            self.update_config(current_cfg)
            self.init_plugin(current_cfg)
        except Exception as exc:  # noqa: BLE001
            return self._api_response(False, f"保存导入结果失败：{sanitize_secret_text(str(exc), [])}")
        return self._api_response(
            True,
            f"已导入 {len(new_lines)} 位豆瓣用户并开启豆瓣数据源（可在配置页补充 Emby 用户名映射）",
            data={"imported": len(new_lines), "users": new_lines},
        )

    def sync_pending_tags(
        self,
        *,
        library_snap: Optional[MediaLibrarySnapshot] = None,
        force_scan_history: bool = False,
    ) -> Dict[str, Any]:
        """
        同步媒体服务器推广标签：
        - 为已入库的近期淘片打上 discovery_tag 并写入 tag_ledger（可回滚台账）；
        - 对超过 tag_ttl_days 的已打标条目自动摘除标签；
        - 无待打标且无过期条目时零网络开销直接返回。
        """
        if not self._tag_lock.acquire(blocking=False):
            return {"code": 0, "msg": "标签同步正在进行中", "tagged": 0, "untagged": 0}
        try:
            cfg = self._snapshot_config()
            local_tz = _resolve_host_tz()
            now_dt = datetime.now(local_tz)
            now_utc = now_dt.astimezone(timezone.utc)
            now_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")

            history: List[Dict[str, Any]] = list(self.get_data("history") or [])
            pending: List[Dict[str, Any]] = list(self.get_data("pending_tags") or [])
            tag_ledger: List[Dict[str, Any]] = list(self.get_data("tag_ledger") or [])

            # 若手动触发且没有传入 library_snap，把近期 subscribed 条目直接纳入尝试打标队列
            if force_scan_history and library_snap is None and cfg.discovery_tag:
                active_ttl = max(1, cfg.tag_ttl_days) if cfg.tag_ttl_days > 0 else 30
                cutoff_ts = (now_dt.timestamp() - active_ttl * 86400)
                existing_pairs = {
                    (normalize_mp_media_type(p.get("media_type")), parse_tmdb_id(p.get("tmdb_id"))) for p in pending
                }
                for rec in history:
                    if str(rec.get("status") or "").strip().lower() != "subscribed":
                        continue
                    rec_dt = parse_iso_datetime(rec.get("time"), default_tz=local_tz)
                    if rec_dt is not None and rec_dt.timestamp() < cutoff_ts:
                        continue
                    mtype = normalize_mp_media_type(rec.get("media_type"))
                    tid = parse_tmdb_id(rec.get("tmdb_id"))
                    if mtype and tid and (mtype, tid) not in existing_pairs:
                        existing_pairs.add((mtype, tid))
                        pending.append(
                            {
                                "media_type": mtype,
                                "tmdb_id": tid,
                                "title": str(rec.get("title") or "").strip(),
                                "reason": str(rec.get("reason") or "").strip(),
                                "queued_at": now_str,
                            }
                        )

            to_tag, to_untag, kept_pending = plan_tag_sync_actions(
                history,
                pending,
                tag_ledger,
                library_snap=library_snap,
                discovery_tag=cfg.discovery_tag,
                tag_ttl_days=cfg.tag_ttl_days,
                now_utc=now_utc,
                local_tz=local_tz,
            )
            if not to_tag and not to_untag:
                if len(kept_pending) != len(pending):
                    self.save_data("pending_tags", kept_pending)
                return {"code": 0, "msg": "暂无需要同步或清理的推广标签", "tagged": 0, "untagged": 0}

            server_name, service_info, provider, _sync_libs = self._resolve_media_server(cfg.media_server)
            if not getattr(provider, "supports_tagging", False):
                return {
                    "code": 0,
                    "msg": f"媒体服务器「{server_name}」适配器暂不支持自动打标签",
                    "tagged": 0,
                    "untagged": 0,
                }

            tagged_count = 0
            still_pending: List[Dict[str, Any]] = []
            for item in to_tag:
                mtype = item["media_type"]
                tid = item["tmdb_id"]
                title = item.get("title") or str(tid)
                full_tag = format_discovery_tag(cfg.discovery_tag, item.get("reason", ""))
                if not full_tag:
                    continue
                try:
                    item_id = provider.tag_item(
                        server_name=server_name,
                        service_info=service_info,
                        media_type=mtype,
                        tmdb_id=tid,
                        tag=full_tag,
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[SmartDiscover] 为《{title}》打标签失败，下轮重试: {exc}")
                    still_pending.append(item)
                    continue
                if item_id:
                    tagged_count += 1
                    tag_ledger.insert(
                        0,
                        {
                            "server": server_name,
                            "item_id": item_id,
                            "media_type": mtype,
                            "tmdb_id": tid,
                            "title": title,
                            "tag": full_tag,
                            "tagged_at": now_str,
                        },
                    )
                    logger.info(f"[SmartDiscover] 已为「{server_name}」入库影片《{title}》(ID:{item_id}) 打上标签「{full_tag}」")
                else:
                    # 媒体服务器尚未扫入该片，保留在 pending_tags 等待下次 15 分钟同步
                    still_pending.append(item)

            untagged_count = 0
            removed_item_ids: Set[Tuple[str, str]] = set()
            for entry in to_untag:
                item_id = str(entry.get("item_id") or "").strip()
                tag_name = str(entry.get("tag") or cfg.discovery_tag).strip()
                title = str(entry.get("title") or item_id)
                if not item_id or not tag_name:
                    removed_item_ids.add((item_id, tag_name))
                    continue
                try:
                    ok = provider.untag_item(
                        server_name=server_name,
                        service_info=service_info,
                        item_id=item_id,
                        tag=tag_name,
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[SmartDiscover] 摘除过期标签《{title}》(ID:{item_id}) 失败: {exc}")
                    continue
                if ok:
                    untagged_count += 1
                    removed_item_ids.add((item_id, tag_name))
                    logger.info(f"[SmartDiscover] 已自动摘除到期标签：《{title}》(ID:{item_id}) -> 「{tag_name}」")

            if removed_item_ids:
                tag_ledger = [
                    e
                    for e in tag_ledger
                    if (str(e.get("item_id") or "").strip(), str(e.get("tag") or cfg.discovery_tag).strip())
                    not in removed_item_ids
                ]

            self.save_data("pending_tags", still_pending[-100:])
            self.save_data("tag_ledger", tag_ledger[:300])
            msg = f"标签同步完成：新打标 {tagged_count} 部，摘除过期 {untagged_count} 部，待入库 {len(still_pending)} 部"
            return {"code": 0, "msg": msg, "tagged": tagged_count, "untagged": untagged_count, "pending": len(still_pending)}
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[SmartDiscover] 同步推广标签异常: {exc}")
            return {"code": 1, "msg": f"标签同步失败: {exc}", "tagged": 0, "untagged": 0}
        finally:
            self._tag_lock.release()

    def run_scheduled_discovery(self) -> None:
        """定时任务入口。"""
        if not self._enabled:
            return
        self.execute_discovery(dry_run=False)

    # ------------------------------------------------------------------
    # 媒体服务器解析与扫描（通过 providers 抽象层）
    # ------------------------------------------------------------------

    def _resolve_media_server(self, target_server: str) -> Tuple[str, Any, MediaLibraryProvider, Tuple[str, ...]]:
        """
        从 MoviePilot 已启用的媒体服务器中解析目标服务与对应适配器。
        """
        helper = MediaServerHelper()
        all_services = helper.get_services() or {}
        supported = set(list_supported_server_types())

        compatible = {
            name: svc
            for name, svc in all_services.items()
            if name and svc and str(getattr(svc, "type", "") or "").lower() in supported
        }
        if not compatible:
            supported_text = "、".join(sorted(supported))
            raise ProviderScanError(
                f"MoviePilot 中未找到已启用的已适配媒体服务器（当前已适配：{supported_text}）"
            )

        chosen_name: Optional[str] = None
        chosen_svc: Any = None
        if target_server:
            if target_server in compatible:
                chosen_name = target_server
                chosen_svc = compatible[target_server]
            else:
                for name, svc in compatible.items():
                    if name.casefold() == target_server.casefold():
                        chosen_name = name
                        chosen_svc = svc
                        break
            if chosen_svc is None:
                available = "、".join(str(k) for k in compatible.keys())
                raise ProviderScanError(f"未找到指定的媒体服务器「{target_server}」，当前可用：{available}")
        else:
            for name, svc in compatible.items():
                name_l = name.lower()
                if "18" not in name_l and "adult" not in name_l and "av" not in name_l:
                    chosen_name = name
                    chosen_svc = svc
                    break
            if chosen_svc is None:
                chosen_name, chosen_svc = next(iter(compatible.items()))

        server_type = str(getattr(chosen_svc, "type", "") or "").lower()
        provider = get_provider(server_type)
        if provider is None:
            raise ProviderScanError(f"媒体服务器类型「{server_type}」暂未适配")

        conf_obj = getattr(chosen_svc, "config", None)
        sync_libs = tuple(str(x).strip() for x in (getattr(conf_obj, "sync_libraries", None) or []) if str(x).strip())
        return str(chosen_name), chosen_svc, provider, sync_libs

    # ------------------------------------------------------------------
    # MoviePilot 全量去重与僵尸订阅维护
    # ------------------------------------------------------------------

    @staticmethod
    def _paginate_mp_query(query_fn: Any, filter_obj: Any, label: str, max_pages: int = 100) -> List[Any]:
        """Fail-Closed 分页读取 MoviePilot 公共查询接口，防止只查第一页导致漏判去重。"""
        items: List[Any] = []
        page_num = 1
        while page_num <= max_pages:
            try:
                page = query_fn(
                    filter_obj,
                    QueryPageRequest(page=page_num, count=MAX_QUERY_PAGE_SIZE),
                )
            except Exception as exc:  # noqa: BLE001
                raise MpDedupQueryError(f"查询 MoviePilot {label} 第 {page_num} 页失败: {exc}") from exc
            batch = list(getattr(page, "items", None) or [])
            items.extend(batch)
            if not getattr(page, "has_next", False) or not batch:
                break
            page_num += 1
        else:
            raise MpDedupQueryError(f"查询 MoviePilot {label} 超过 {max_pages} 页上限，为防止去重不全已中止")
        return items

    def _load_mp_records(self) -> Tuple[List[Any], List[Any], List[Any]]:
        media_types = (MediaType.MOVIE, MediaType.TV)
        subs = self._paginate_mp_query(
            list_subscriptions,
            SubscriptionFilter(media_types=media_types),
            "当前订阅",
        )
        sub_hist = self._paginate_mp_query(
            list_subscription_history,
            SubscriptionHistoryFilter(media_types=media_types),
            "订阅历史",
        )
        dl_hist = self._paginate_mp_query(
            list_download_history,
            DownloadHistoryFilter(media_types=media_types),
            "下载历史",
        )
        return subs, sub_hist, dl_hist

    def _cleanup_stale_subscriptions(
        self,
        stale_subs: Sequence[Any],
        history: List[Dict[str, Any]],
        ignored_keys: List[str],
        now_str: str,
    ) -> Set[int]:
        """通过 MoviePilot v3 事务删除作用域安全清理超时未下载的僵尸淘片订阅，返回实际删除成功的订阅 ID 集合。"""
        deleted_ids: Set[int] = set()
        if not stale_subs:
            return deleted_ids
        ignored_set = set(ignored_keys)
        actor = SubscribeDeletionActor(username=self.__class__.__name__, is_superuser=True)
        for sub in stale_subs:
            sid = getattr(sub, "id", None)
            if not isinstance(sid, int) or isinstance(sid, bool) or sid <= 0:
                continue
            try:
                with self.chain.sync_subscription_delete_scope() as command:
                    ok = bool(command.execute(sid, actor))
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[SmartDiscover] 清理超时订阅 {getattr(sub, 'name', sid)} (ID:{sid}) 失败: {exc}")
                continue
            if not ok:
                continue
            deleted_ids.add(sid)
            mtype = normalize_mp_media_type(getattr(sub, "type", None)) or "movie"
            tmdb_id = parse_tmdb_id(getattr(sub, "media_id", None))
            season = getattr(sub, "season", None)
            if tmdb_id:
                key_str = format_candidate_key(mtype, tmdb_id, season if mtype == "tv" else None)
                if key_str not in ignored_set:
                    ignored_set.add(key_str)
                    ignored_keys.append(key_str)
            history.insert(
                0,
                {
                    "time": now_str,
                    "key": format_candidate_key(mtype, tmdb_id, season) if tmdb_id else "",
                    "media_type": mtype,
                    "tmdb_id": tmdb_id,
                    "title": str(getattr(sub, "name", "") or ""),
                    "display_title": f"{getattr(sub, 'name', '')} 第{season}季" if mtype == "tv" and season else str(getattr(sub, "name", "") or ""),
                    "year": str(getattr(sub, "year", "") or ""),
                    "season": season if mtype == "tv" else None,
                    "channel": "cleanup",
                    "channel_label": "超时自动撤订",
                    "rating": getattr(sub, "vote", None) or "-",
                    "votes": 0,
                    "score": 0,
                    "reason": "超过设定天数仍无下载进展，已自动撤订并加入忽略名单",
                    "status": "expired",
                    "message": f"已自动清理订阅 (ID: {sid})",
                    "subscribe_id": sid,
                },
            )
            logger.info(f"[SmartDiscover] 已清理超时僵尸订阅：{getattr(sub, 'name', sid)} (ID: {sid})")

        if deleted_ids:
            self.save_data("history", history[:200])
            self.save_data("ignored_keys", ignored_keys[-1000:])
        return deleted_ids

    # ------------------------------------------------------------------
    # 多频道候选召回（TMDB + 豆瓣口碑榜）
    # ------------------------------------------------------------------

    def _collect_douban_candidates(
        self,
        library_snap: MediaLibrarySnapshot,
        mp_index: MpDedupIndex,
        cfg: DiscoveryConfig,
        today: date,
        raw_movie_recs: Dict[int, DiscoveryCandidate],
        raw_tv_recs: Dict[int, DiscoveryCandidate],
    ) -> None:
        """从 MoviePilot 内置 DoubanChain 拉取中文口碑电影与剧集，并转换为 TMDB 身份进入统一去重与质检。"""
        douban_chain = DoubanChain()
        media_chain = MediaChain()
        douban_pool: List[Tuple[str, Any, float]] = []

        if cfg.include_movies:
            for fetcher in (douban_chain.movie_hot, douban_chain.movie_top250):
                if self._stop_event.is_set():
                    break
                try:
                    for m in (fetcher(page=1, count=20) or []):
                        rating = float(getattr(m, "vote_average", None) or 0.0)
                        if rating >= cfg.min_rating:
                            douban_pool.append(("movie", m, rating))
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[SmartDiscover] 读取豆瓣电影榜失败: {exc}")

        if cfg.include_short_series:
            for fetcher in (douban_chain.tv_weekly_chinese, douban_chain.tv_weekly_global):
                if self._stop_event.is_set():
                    break
                try:
                    for m in (fetcher(page=1, count=20) or []):
                        rating = float(getattr(m, "vote_average", None) or 0.0)
                        if rating >= cfg.min_rating:
                            douban_pool.append(("tv", m, rating))
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[SmartDiscover] 读取豆瓣剧集榜失败: {exc}")

        # 按豆瓣评分降序，限制最多 20 次豆瓣->TMDB 转换，控制执行耗时
        douban_pool.sort(key=lambda item: -item[2])
        seen_douban_ids: set[str] = set()
        converted_count = 0

        for mtype, media, douban_rating in douban_pool:
            if self._stop_event.is_set() or converted_count >= 20:
                break
            douban_id = _extract_douban_id(media)
            if not douban_id or douban_id in seen_douban_ids:
                continue
            seen_douban_ids.add(douban_id)

            # 转换前先用标题做一次快速预过滤，跳过明显已在库中的片
            pre_title = str(getattr(media, "title", None) or "").strip()
            pre_year = str(getattr(media, "year", None) or "").strip()
            if pre_title:
                pre_cand = DiscoveryCandidate(
                    media_type=mtype,
                    tmdb_id=0,
                    title=pre_title,
                    year=pre_year,
                    season=1 if mtype == "tv" else None,
                    channel="douban",
                )
                if is_already_known(pre_cand, library_snap, mp_index):
                    continue

            converted_count += 1
            try:
                mp_mtype = MediaType.MOVIE if mtype == "movie" else MediaType.TV
                tmdb_dict = media_chain.convert_media_identity(
                    target_source=MediaSource.TMDB,
                    media_source=MediaSource.Douban,
                    media_id=douban_id,
                    mtype=mp_mtype,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[SmartDiscover] 豆瓣条目《{pre_title or douban_id}》转 TMDB 失败: {exc}")
                continue
            if not isinstance(tmdb_dict, dict):
                continue

            item = _extract_media_info_fields(tmdb_dict)
            tid = item["tmdb_id"]
            if not tid or not item["title"]:
                continue

            cand = DiscoveryCandidate(
                media_type=mtype,
                tmdb_id=tid,
                imdb_id=item["imdb_id"],
                title=item["title"],
                original_title=item["original_title"],
                year=item["year"],
                season=1 if mtype == "tv" else None,
                channel="douban",
                vote_average=item["vote_average"],
                vote_count=item["vote_count"],
                douban_rating=douban_rating,
                release_date=item["release_date"],
                genres=item["genres"],
                overview=item["overview"],
                poster_url=item["poster_url"],
                runtime_minutes=item["runtime_minutes"],
                adult=item["adult"],
            )
            if is_already_known(cand, library_snap, mp_index):
                continue
            if not validate_release_and_quality(cand, cfg, today=today):
                continue

            if mtype == "movie":
                prev = raw_movie_recs.get(tid)
                if prev is None:
                    raw_movie_recs[tid] = cand
                else:
                    prev.douban_rating = max(prev.douban_rating, douban_rating)
            else:
                prev = raw_tv_recs.get(tid)
                if prev is None:
                    raw_tv_recs[tid] = cand
                else:
                    prev.douban_rating = max(prev.douban_rating, douban_rating)

    def _collect_creator_candidates(
        self,
        favorite_actors: Dict[int, Tuple[str, int, Set[str]]],
        library_snap: MediaLibrarySnapshot,
        mp_index: MpDedupIndex,
        cfg: DiscoveryConfig,
        today: date,
        raw_movie_recs: Dict[int, DiscoveryCandidate],
        raw_tv_recs: Dict[int, DiscoveryCandidate],
    ) -> None:
        """从常看高分影人（主演）的 TMDB 作品表中挖掘库外高分代表作。"""
        if not favorite_actors:
            return
        tmdb_chain = TmdbChain()
        ranked_actors = sorted(
            favorite_actors.items(),
            key=lambda kv: (-kv[1][1], -len(kv[1][2]), kv[0]),
        )
        # 优先选择出现在 >= 2 部种子片中的影人；若库较小则回退取前 2 位
        repeat_actors = [item for item in ranked_actors if item[1][1] >= 2][:4]
        chosen_actors = repeat_actors if repeat_actors else ranked_actors[:2]

        for person_id, (actor_name, _count, users) in chosen_actors:
            if self._stop_event.is_set():
                break
            try:
                credits_list = tmdb_chain.person_credits(person_id, page=1) or []
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[SmartDiscover] 查询影人《{actor_name}》作品失败: {exc}")
                continue
            for media in credits_list:
                item = _extract_media_info_fields(media)
                raw_credit = item.get("raw") or {}
                # 过滤龙套客串（番位 > 8）以及访谈/纪录特辑中的本人出镜
                cast_order = raw_credit.get("order")
                if isinstance(cast_order, int) and not isinstance(cast_order, bool) and cast_order > 8:
                    continue
                character_l = str(raw_credit.get("character") or "").strip().lower()
                if character_l in ("self", "himself", "herself") or character_l.startswith(("self -", "self (", "himself -", "herself -")):
                    continue
                tid = item["tmdb_id"]
                mtype = item["media_type"]
                if not tid or not item["title"] or mtype not in ("movie", "tv"):
                    continue
                if mtype == "movie" and not cfg.include_movies:
                    continue
                if mtype == "tv" and not cfg.include_short_series:
                    continue
                cand = DiscoveryCandidate(
                    media_type=mtype,
                    tmdb_id=tid,
                    imdb_id=item["imdb_id"],
                    title=item["title"],
                    original_title=item["original_title"],
                    year=item["year"],
                    season=1 if mtype == "tv" else None,
                    channel="creator_gap",
                    vote_average=item["vote_average"],
                    vote_count=item["vote_count"],
                    release_date=item["release_date"],
                    genres=item["genres"],
                    overview=item["overview"],
                    poster_url=item["poster_url"],
                    source_seed_title=actor_name,
                    matched_users=set(users),
                    adult=item["adult"],
                )
                if is_already_known(cand, library_snap, mp_index):
                    continue
                if not validate_release_and_quality(cand, cfg, today=today):
                    continue
                if mtype == "movie":
                    prev = raw_movie_recs.get(tid)
                    if prev is None:
                        raw_movie_recs[tid] = cand
                    else:
                        prev.matched_users |= users
                else:
                    prev = raw_tv_recs.get(tid)
                    if prev is None:
                        raw_tv_recs[tid] = cand
                    else:
                        prev.matched_users |= users

    def _collect_theatrical_prequels(
        self,
        library_snap: MediaLibrarySnapshot,
        mp_index: MpDedupIndex,
        cfg: DiscoveryConfig,
        today: date,
        seen_collections: Set[int],
        candidates: List[DiscoveryCandidate],
    ) -> None:
        """院线热映联动：检查豆瓣正在热映影片所属系列，若库里连高分前作都没有则顺手淘回来预热。"""
        if not cfg.include_movies:
            return
        douban_chain = DoubanChain()
        media_chain = MediaChain()
        tmdb_chain = TmdbChain()
        try:
            showing = douban_chain.movie_showing(page=1, count=15) or []
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[SmartDiscover] 查询豆瓣院线热映失败: {exc}")
            return

        checked = 0
        for media in showing:
            if self._stop_event.is_set() or checked >= 6:
                break
            douban_id = _extract_douban_id(media)
            showing_title = str(getattr(media, "title", None) or "").strip()
            if not douban_id:
                continue
            checked += 1
            try:
                tmdb_dict = media_chain.convert_media_identity(
                    target_source=MediaSource.TMDB,
                    media_source=MediaSource.Douban,
                    media_id=douban_id,
                    mtype=MediaType.MOVIE,
                )
            except Exception:  # noqa: BLE001
                continue
            if not isinstance(tmdb_dict, dict):
                continue
            showing_tid = parse_tmdb_id(tmdb_dict.get("id"))
            if not showing_tid:
                continue
            try:
                detail = self.chain.tmdb_info(tmdbid=showing_tid, mtype=MediaType.MOVIE)
            except Exception:  # noqa: BLE001
                continue
            if not isinstance(detail, dict):
                continue
            showing_rel = str(detail.get("release_date") or "").strip()
            col_obj = detail.get("belongs_to_collection")
            col_id = parse_tmdb_id(
                (col_obj.get("id") if isinstance(col_obj, dict) else None) or detail.get("collection_id")
            )
            if not col_id or col_id in seen_collections:
                continue
            seen_collections.add(col_id)
            try:
                parts = tmdb_chain.tmdb_collection(col_id) or []
            except Exception:  # noqa: BLE001
                continue

            extracted = [_extract_media_info_fields(p) for p in parts]
            extracted.sort(key=lambda x: x["release_date"] or "9999-99-99")
            cutoff_rel = showing_rel or today.isoformat()
            for item in extracted:
                tid = item["tmdb_id"]
                if not tid or tid == showing_tid or not item["title"]:
                    continue
                # 仅补全已有明确上映日期且早于热映新作的前作（拦截 TBA / 未来续集）
                if not item["release_date"] or item["release_date"] >= cutoff_rel:
                    continue
                cand = DiscoveryCandidate(
                    media_type="movie",
                    tmdb_id=tid,
                    imdb_id=item["imdb_id"],
                    title=item["title"],
                    original_title=item["original_title"],
                    year=item["year"],
                    season=None,
                    channel="theatrical_prequel",
                    vote_average=item["vote_average"],
                    vote_count=item["vote_count"],
                    release_date=item["release_date"],
                    genres=item["genres"],
                    overview=item["overview"],
                    poster_url=item["poster_url"],
                    source_seed_title=showing_title or str(detail.get("title") or ""),
                    adult=item["adult"],
                )
                if is_already_known(cand, library_snap, mp_index):
                    continue
                if not validate_release_and_quality(cand, cfg, today=today):
                    continue
                candidates.append(cand)
                break  # 每个热映系列只补第一部缺失的高分前作

    def _build_or_load_taste_profile(
        self,
        library_snap: MediaLibrarySnapshot,
        *,
        favorite_directors: Sequence[str],
        favorite_actors: Sequence[str],
        recent_subscribed: Sequence[str],
        rejected_titles: Sequence[str],
        calendar: CalendarRhythm,
        today: date,
        cfg: Optional[DiscoveryConfig] = None,
    ) -> Tuple[Optional[HouseholdTasteProfile], bool]:
        """
        第一阶段 AI：家庭口味画像师与负反馈提炼（按指纹缓存 24 小时，避免重复消耗 Token）。
        返回 `(profile, llm_failed)`；若主程序 AI 异常/超时，立即返回 `llm_failed=True` 触发全链路熔断。
        """
        eff_cfg = cfg if cfg is not None else self._snapshot_config()
        fingerprint = build_library_taste_fingerprint(
            library_snap,
            favorite_directors=favorite_directors,
            recent_subscribed=recent_subscribed,
            rejected_titles=rejected_titles,
            today=today,
        )
        if eff_cfg.llm_model or eff_cfg.llm_thinking_level != "auto":
            fingerprint = f"{fingerprint}|m={eff_cfg.llm_model}|t={eff_cfg.llm_thinking_level}"
        cached = HouseholdTasteProfile.from_dict(self.get_data("taste_profile_cache"))
        if cached is not None and cached.fingerprint == fingerprint:
            logger.info(f"[SmartDiscover] 命中 24h AI 口味画像缓存（{len(cached.taste_clusters)} 个圈层）")
            return cached, False

        sys_prompt, user_prompt = build_llm_taste_profile_prompt(
            library_snap,
            favorite_directors=favorite_directors,
            favorite_actors=favorite_actors,
            recent_subscribed=recent_subscribed,
            rejected_titles=rejected_titles,
            calendar=calendar,
        )
        try:
            raw_reply = _run_coro_sync(
                self._invoke_host_llm(
                    sys_prompt,
                    user_prompt,
                    timeout=120.0,
                    model=eff_cfg.llm_model or None,
                    thinking_level=eff_cfg.llm_thinking_level,
                ),
                timeout=125.0,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[SmartDiscover] AI 口味画像提炼失败，本轮熔断降级到规则排序: {exc}")
            return None, True

        now_str = datetime.now(_resolve_host_tz()).strftime("%Y-%m-%d %H:%M:%S")
        profile = parse_llm_taste_profile(raw_reply, fingerprint=fingerprint, created_at=now_str)
        if profile is not None:
            self.save_data("taste_profile_cache", profile.to_dict())
            cluster_names = "、".join(c["name"] for c in profile.taste_clusters[:4])
            logger.info(f"[SmartDiscover] AI 提炼家庭口味圈层：{cluster_names or profile.summary}")
        else:
            logger.warning("[SmartDiscover] AI 口味画像返回内容无法解析为有效 JSON，跳过画像缓存")
        return profile, False

    def _collect_llm_brainstorm_candidates(
        self,
        library_snap: MediaLibrarySnapshot,
        mp_index: MpDedupIndex,
        cfg: DiscoveryConfig,
        today: date,
        favorite_directors: Sequence[str],
        favorite_actors: Sequence[str],
        calendar: CalendarRhythm,
        raw_movie_recs: Dict[int, DiscoveryCandidate],
        raw_tv_recs: Dict[int, DiscoveryCandidate],
        *,
        taste_profile: Optional[HouseholdTasteProfile] = None,
        recent_subscribed: Sequence[str] = (),
        pre_verified_tv_ids: Optional[Set[int]] = None,
    ) -> Tuple[int, bool]:
        """
        第二阶段 AI 跨圈层主动淘片（支持最多两轮避撞库深挖）：
        - 第一轮结合 AI 口味圈层、导演缺口与去重库内片单定向提名 20 部；
        - 当轮立即对 TV 提名核验已完结单季短剧门槛（防止连载长剧虚高存活数压制第 2 轮），并按 (mtype, tid) 防别名重复计数；
        - 若经核验与全库去重后存活不足 max(6, daily_limit*2) 部，自动把撞库/未达标清单反馈给 AI 发起第二轮冷门补挖；
        - 任意一轮 LLM 异常均返回 `llm_failed=True` 熔断后续第三阶段，避免连续挂起。
        """
        if not cfg.llm_enabled or self._stop_event.is_set():
            return 0, False
        if not cfg.include_movies and not cfg.include_short_series:
            return 0, False

        # known_titles_sample 避开 recent_liked_* 已传过的头 12/10 部，并拼入近 14 天已订未入库片名
        known_sample: List[str] = []
        seen_known: Set[str] = set()
        for t in (
            list(recent_subscribed[:20])
            + [s.title for s in library_snap.watched_movies[12:72] if s.title]
            + [s.title for s in library_snap.watched_series[10:55] if s.title]
        ):
            tc = t.strip()
            if tc and tc.casefold() not in seen_known:
                seen_known.add(tc.casefold())
                known_sample.append(tc)

        media_chain = MediaChain()
        total_verified = 0
        total_proposed = 0
        douban_fallback_lookups = 0
        triggered_round2 = False
        collision_feedback: List[str] = []
        seen_prop_keys: Set[Tuple[str, str]] = set()
        seen_verified_ids: Set[Tuple[str, int]] = set()
        round2_threshold = max(6, cfg.daily_limit * 2)

        for round_num, req_count in ((1, 20), (2, 14)):
            if self._stop_event.is_set():
                break
            if round_num == 2:
                if total_verified >= round2_threshold or not collision_feedback:
                    break
                triggered_round2 = True

            sys_prompt, user_prompt = build_llm_brainstorm_prompt(
                library_snap,
                cfg,
                favorite_directors=favorite_directors,
                favorite_actors=favorite_actors,
                calendar=calendar,
                count=req_count,
                taste_profile=taste_profile,
                known_titles_sample=known_sample[:100],
                avoid_titles_feedback=collision_feedback if round_num >= 2 else (),
                round_num=round_num,
            )
            try:
                raw_reply = _run_coro_sync(
                    self._invoke_host_llm(
                        sys_prompt,
                        user_prompt,
                        timeout=120.0,
                        model=cfg.llm_model or None,
                        thinking_level=cfg.llm_thinking_level,
                    ),
                    timeout=125.0,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[SmartDiscover] AI 跨圈层荐片第 {round_num} 轮调用失败，熔断后续 AI 阶段: {exc}")
                return total_verified, True

            proposals = parse_llm_brainstorm(raw_reply, max_items=req_count)
            total_proposed += len(proposals)
            if not proposals:
                break

            for prop in proposals:
                if self._stop_event.is_set():
                    break
                mtype = prop["media_type"]
                if mtype == "movie" and not cfg.include_movies:
                    continue
                if mtype == "tv" and not cfg.include_short_series:
                    continue

                title = prop["title"]
                orig_title = prop.get("original_title") or ""
                year = prop.get("year") or ""
                prop_sig = (mtype, title.casefold())
                if prop_sig in seen_prop_keys:
                    continue
                seen_prop_keys.add(prop_sig)
                mp_mtype = MediaType.MOVIE if mtype == "movie" else MediaType.TV

                # 优先按中文名 + 年份识别；若无结果、类型不符或年份偏差 > 1 年，则去重回退尝试原名
                query_titles: List[str] = []
                seen_q: Set[str] = set()
                for q in (title, orig_title):
                    q_clean = q.strip()
                    if q_clean and q_clean.casefold() not in seen_q:
                        seen_q.add(q_clean.casefold())
                        query_titles.append(q_clean)

                matched_item: Optional[Dict[str, Any]] = None
                for query_title in query_titles:
                    try:
                        meta = MetaInfo(f"{query_title} {year}".strip(), force_video=True, mtype=mp_mtype)
                        meta.type = mp_mtype
                        if year:
                            meta.year = year
                        recognized = media_chain.recognize_by_meta(
                            meta,
                            media_source=MediaSource.TMDB,
                            mtype=mp_mtype,
                            obtain_images=False,
                        )
                    except Exception:  # noqa: BLE001
                        recognized = None
                    if recognized is None:
                        continue
                    item = _extract_media_info_fields(recognized)
                    if not item["tmdb_id"] or not item["title"]:
                        continue
                    if item["media_type"] and item["media_type"] != mtype:
                        continue
                    if year and item["year"] and year.isdigit() and item["year"].isdigit():
                        if abs(int(year) - int(item["year"])) > 1:
                            continue
                    matched_item = item
                    break

                if matched_item is None:
                    collision_feedback.append(f"《{title}》(TMDB未匹配或年份不符)")
                    continue
                item = matched_item
                tid = item["tmdb_id"]
                if (mtype, tid) in seen_verified_ids:
                    continue

                cand = DiscoveryCandidate(
                    media_type=mtype,
                    tmdb_id=tid,
                    imdb_id=item["imdb_id"],
                    title=item["title"],
                    original_title=item["original_title"],
                    year=item["year"],
                    season=1 if mtype == "tv" else None,
                    channel="llm_pick",
                    vote_average=item["vote_average"],
                    vote_count=item["vote_count"],
                    release_date=item["release_date"],
                    genres=item["genres"],
                    overview=item["overview"],
                    poster_url=item["poster_url"],
                    source_seed_title=prop.get("cluster") or "",
                    taste_cluster=prop.get("cluster") or "",
                    runtime_minutes=item["runtime_minutes"],
                    adult=item["adult"],
                    reason=prop.get("reason") or "",
                )
                if is_already_known(cand, library_snap, mp_index):
                    collision_feedback.append(f"《{cand.title}》(库内或订阅记录已有)")
                    continue
                if not validate_release_and_quality(cand, cfg, today=today):
                    # 仅对已上映且未触发排除类型的冷门候选查豆瓣公共评分（避免对未上映/排除类型白耗外部请求额度）
                    rel_d = parse_iso_date(cand.release_date)
                    excl_l = {g.strip().lower() for g in cfg.excluded_genres if g.strip()}
                    has_excl = bool(excl_l) and any(
                        any(ex in g.lower() for ex in excl_l) for g in cand.genres
                    )
                    if (
                        cand.douban_rating <= 0
                        and not cand.adult
                        and not has_excl
                        and rel_d is not None
                        and rel_d <= today
                        and douban_fallback_lookups < 15
                    ):
                        douban_fallback_lookups += 1
                        db_score = self._lookup_douban_public_rating(cand.title, mtype, cand.year, cand.imdb_id)
                        if db_score > 0:
                            cand.douban_rating = db_score
                    if not validate_release_and_quality(cand, cfg, today=today):
                        collision_feedback.append(f"《{cand.title}》(未达评分/票数/上映门槛)")
                        continue

                # 对 AI 提名的剧集当轮立即核验完结单季短剧，防止多季连载虚高存活数压制第 2 轮补挖
                if mtype == "tv":
                    tv_detail = item.get("raw") if isinstance(item.get("raw"), dict) else None
                    if not (
                        isinstance(tv_detail, dict)
                        and tv_detail.get("status")
                        and tv_detail.get("number_of_seasons") is not None
                        and tv_detail.get("number_of_episodes") is not None
                    ):
                        try:
                            tv_detail = self.chain.tmdb_info(tmdbid=tid, mtype=MediaType.TV)
                        except Exception:  # noqa: BLE001
                            tv_detail = None
                    ok, ep_cnt, det_imdb = validate_ended_short_series(tv_detail, cfg.max_short_episodes)
                    if not ok:
                        collision_feedback.append(f"《{cand.title}》(非已完结单季短剧或超过{cfg.max_short_episodes}集)")
                        continue
                    cand.episode_count = ep_cnt
                    if det_imdb:
                        cand.imdb_id = det_imdb
                    if isinstance(tv_detail, dict):
                        cand.genres = resolve_tmdb_genres(tv_detail.get("genre_ids"), tv_detail.get("genres")) or cand.genres
                        last_air = parse_iso_date(str(tv_detail.get("last_air_date") or ""))
                        if last_air and last_air > today:
                            collision_feedback.append(f"《{cand.title}》(尚未完结播出)")
                            continue
                        if not cand.poster_url and tv_detail.get("poster_path"):
                            cand.poster_url = _build_tmdb_poster_url(str(tv_detail["poster_path"]))
                    if is_already_known(cand, library_snap, mp_index) or not validate_release_and_quality(
                        cand, cfg, today=today
                    ):
                        collision_feedback.append(f"《{cand.title}》(核验后撞库或触发排除类型)")
                        continue
                    if pre_verified_tv_ids is not None:
                        pre_verified_tv_ids.add(tid)

                seen_verified_ids.add((mtype, tid))
                if mtype == "movie":
                    prev = raw_movie_recs.get(tid)
                    if prev is not None:
                        cand.matched_users |= prev.matched_users
                        cand.douban_rating = max(cand.douban_rating, prev.douban_rating)
                        if prev.channel in ("douban_wish", "douban_consensus", "douban_peer_endorse"):
                            cand.channel = prev.channel
                            if prev.peer_note and not cand.peer_note:
                                cand.peer_note = prev.peer_note
                    raw_movie_recs[tid] = cand
                else:
                    prev = raw_tv_recs.get(tid)
                    if prev is not None:
                        cand.matched_users |= prev.matched_users
                        cand.douban_rating = max(cand.douban_rating, prev.douban_rating)
                        if prev.channel in ("douban_wish", "douban_consensus", "douban_peer_endorse"):
                            cand.channel = prev.channel
                            if prev.peer_note and not cand.peer_note:
                                cand.peer_note = prev.peer_note
                    raw_tv_recs[tid] = cand
                total_verified += 1

        logger.info(
            f"[SmartDiscover] AI 跨圈层主动荐片：共提出 {total_proposed} 部，通过 TMDB 核验与全库去重 {total_verified} 部"
            + ("（已触发第 2 轮避撞库补挖）" if triggered_round2 else "")
        )
        return total_verified, False

    def _verify_movie_candidate(
        self,
        cand: DiscoveryCandidate,
        library_snap: MediaLibrarySnapshot,
        mp_index: MpDedupIndex,
        cfg: DiscoveryConfig,
        today: date,
    ) -> bool:
        """复核候选条目的成人标记、排除类型、imdb_id 撞库与海报路径（电影补查 TMDB 详情，剧集复核最新字段）。"""
        if cand.media_type != "movie":
            if cand.adult or not validate_release_and_quality(cand, cfg, today=today):
                return False
            return not is_already_known(cand, library_snap, mp_index)
        try:
            detail = self.chain.tmdb_info(tmdbid=cand.tmdb_id, mtype=MediaType.MOVIE)
        except Exception:  # noqa: BLE001
            detail = None
        if isinstance(detail, dict):
            if detail.get("adult") is True:
                cand.adult = True
                return False
            det_genres = resolve_tmdb_genres(detail.get("genre_ids"), detail.get("genres"))
            if det_genres:
                cand.genres = det_genres
            det_imdb = extract_detail_imdb_id(detail)
            if det_imdb:
                cand.imdb_id = det_imdb
            if not cand.poster_url and detail.get("poster_path"):
                cand.poster_url = _build_tmdb_poster_url(str(detail["poster_path"]))
            raw_rt = detail.get("runtime")
            if isinstance(raw_rt, (int, float)) and not isinstance(raw_rt, bool) and int(raw_rt) > 0:
                cand.runtime_minutes = int(raw_rt)
        if cand.adult or not validate_release_and_quality(cand, cfg, today=today):
            return False
        return not is_already_known(cand, library_snap, mp_index)

    def _collect_douban_user_candidates(
        self,
        douban_picks: Sequence[Mapping[str, Any]],
        library_snap: MediaLibrarySnapshot,
        mp_index: MpDedupIndex,
        cfg: DiscoveryConfig,
        today: date,
        raw_movie_recs: Dict[int, DiscoveryCandidate],
        raw_tv_recs: Dict[int, DiscoveryCandidate],
    ) -> int:
        """将内置豆瓣用户「想看 / 全家高星共识」库外候选经 TMDB 实名核验并入统一去重池。"""
        if not douban_picks:
            return 0
        media_chain = MediaChain()
        added = 0
        lookups = 0
        for pick in douban_picks[:28]:
            if self._stop_event.is_set() or lookups >= 18:
                break
            mtype = str(pick.get("media_type") or "movie")
            if mtype == "movie" and not cfg.include_movies:
                continue
            if mtype == "tv" and not cfg.include_short_series:
                continue
            title = str(pick.get("title") or "").strip()
            year = str(pick.get("year") or "").strip()
            has_season_suffix = bool(pick.get("has_season_suffix"))
            if not title:
                continue
            lookups += 1
            mp_mtype = MediaType.MOVIE if mtype == "movie" else MediaType.TV
            query_str = title if (mtype == "tv" and has_season_suffix) else f"{title} {year}".strip()
            try:
                rec = media_chain.recognize_by_meta(
                    MetaInfo(query_str, force_video=True, mtype=mp_mtype),
                    media_source=MediaSource.TMDB,
                    mtype=mp_mtype,
                    obtain_images=False,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[SmartDiscover] 豆瓣成员候选《{title}》转 TMDB 失败: {exc}")
                continue
            if not rec:
                continue
            item = _extract_media_info_fields(rec)
            tid = item["tmdb_id"]
            if not tid or not item["title"]:
                continue
            if item["media_type"] and item["media_type"] != mtype:
                continue
            # 电影与第一季剧集严格 ±1 年校验；多季剧集后续季只要求不早于首播年前 1 年
            if year.isdigit() and item["year"].isdigit():
                if mtype == "tv" and has_season_suffix:
                    if int(year) < int(item["year"]) - 1:
                        continue
                elif abs(int(year) - int(item["year"])) > 1:
                    continue
            cand = DiscoveryCandidate(
                media_type=mtype,
                tmdb_id=tid,
                imdb_id=item["imdb_id"],
                title=item["title"],
                original_title=item["original_title"],
                year=item["year"],
                season=1 if mtype == "tv" else None,
                channel=str(pick.get("channel") or "douban_wish"),
                vote_average=item["vote_average"],
                vote_count=item["vote_count"],
                douban_rating=float(pick.get("public_rating") or 0.0),
                release_date=item["release_date"],
                genres=item["genres"] or tuple(pick.get("genres") or ()),
                overview=item["overview"],
                poster_url=item["poster_url"],
                matched_users=set(pick.get("matched_users") or ()),
                runtime_minutes=item["runtime_minutes"],
                peer_note=str(pick.get("peer_note") or ""),
                adult=item["adult"],
            )
            if is_already_known(cand, library_snap, mp_index):
                continue
            if not validate_release_and_quality(cand, cfg, today=today):
                continue
            channel_rank = {"douban_wish": 3, "douban_consensus": 2, "douban_peer_endorse": 1}
            if mtype == "movie":
                prev = raw_movie_recs.get(tid)
                if prev is None:
                    raw_movie_recs[tid] = cand
                    added += 1
                else:
                    prev.matched_users |= cand.matched_users
                    prev.douban_rating = max(prev.douban_rating, cand.douban_rating)
                    if cand.peer_note and not prev.peer_note:
                        prev.peer_note = cand.peer_note
                    if channel_rank.get(cand.channel, 0) > channel_rank.get(prev.channel, 0):
                        prev.channel = cand.channel
                    if cand.runtime_minutes > 0 and prev.runtime_minutes <= 0:
                        prev.runtime_minutes = cand.runtime_minutes
            else:
                prev = raw_tv_recs.get(tid)
                if prev is None:
                    raw_tv_recs[tid] = cand
                    added += 1
                else:
                    prev.matched_users |= cand.matched_users
                    prev.douban_rating = max(prev.douban_rating, cand.douban_rating)
                    if cand.peer_note and not prev.peer_note:
                        prev.peer_note = cand.peer_note
                    if channel_rank.get(cand.channel, 0) > channel_rank.get(prev.channel, 0):
                        prev.channel = cand.channel
        return added

    def _lookup_douban_public_rating(
        self, title: str, media_type: str, year: str, imdb_id: str = ""
    ) -> float:
        """查询豆瓣公共评分（仅用于 AI 跨圈层深挖的华语/日韩冷门佳作在 TMDB 票数偏少时二次核验，带类型与年份核对）。"""
        if not title:
            return 0.0
        mp_mtype = MediaType.MOVIE if media_type == "movie" else MediaType.TV
        try:
            info = self.chain.match_doubaninfo(
                name=title,
                imdbid=imdb_id or None,
                mtype=mp_mtype,
                year=year or None,
            )
            if isinstance(info, dict):
                ret_type = normalize_mp_media_type(info.get("type"))
                if ret_type and ret_type != media_type:
                    return 0.0
                ret_year = str(info.get("year") or "").strip()[:4]
                if year.isdigit() and ret_year.isdigit() and abs(int(year) - int(ret_year)) > 1:
                    return 0.0
                r_obj = info.get("rating")
                if isinstance(r_obj, dict):
                    raw_v = r_obj.get("value") if r_obj.get("value") is not None else r_obj.get("average")
                else:
                    raw_v = info.get("vote_average") or r_obj
                if raw_v is not None and not isinstance(raw_v, bool):
                    val = float(raw_v)
                    if 0.0 < val <= 10.0:
                        return round(val, 1)
        except Exception:  # noqa: BLE001
            pass
        return 0.0

    def _collect_douban_offlib_similar_candidates(
        self,
        library_snap: MediaLibrarySnapshot,
        mp_index: MpDedupIndex,
        cfg: DiscoveryConfig,
        today: date,
        tmdb_chain: TmdbChain,
        raw_movie_recs: Dict[int, DiscoveryCandidate],
        raw_tv_recs: Dict[int, DiscoveryCandidate],
    ) -> int:
        """将成员在豆瓣打 5★ 或想看的库外代表作转为少量 TMDB 相似片种子（最多 3 个种子，防超额请求）。"""
        seeds = list(library_snap.douban_offlib_similar_seeds or ())[:3]
        if not seeds:
            return 0
        media_chain = MediaChain()
        added = 0
        for sd in seeds:
            if self._stop_event.is_set():
                break
            mtype = str(sd.get("media_type") or "movie")
            if mtype == "movie" and not cfg.include_movies:
                continue
            if mtype == "tv" and not cfg.include_short_series:
                continue
            title = str(sd.get("title") or "").strip()
            year = str(sd.get("year") or "").strip()
            has_season_suffix = bool(sd.get("has_season_suffix"))
            if not title:
                continue
            mp_mtype = MediaType.MOVIE if mtype == "movie" else MediaType.TV
            q_str = title if (mtype == "tv" and has_season_suffix) else f"{title} {year}".strip()
            try:
                rec = media_chain.recognize_by_meta(
                    MetaInfo(q_str, force_video=True, mtype=mp_mtype),
                    media_source=MediaSource.TMDB,
                    mtype=mp_mtype,
                    obtain_images=False,
                )
            except Exception:  # noqa: BLE001
                continue
            if not rec:
                continue
            item = _extract_media_info_fields(rec)
            seed_tid = item["tmdb_id"]
            if not seed_tid or (item["media_type"] and item["media_type"] != mtype):
                continue
            if year.isdigit() and item["year"].isdigit():
                if mtype == "tv" and has_season_suffix:
                    if int(year) < int(item["year"]) - 1:
                        continue
                elif abs(int(year) - int(item["year"])) > 1:
                    continue
            try:
                recs = (
                    (tmdb_chain.movie_recommend(seed_tid) or [])
                    if mtype == "movie"
                    else (tmdb_chain.tv_recommend(seed_tid) or [])
                )
            except Exception:  # noqa: BLE001
                continue
            actor = str(sd.get("actor_id") or "")
            users_set = {actor} if actor else set()
            for media in recs[:8]:
                m_item = _extract_media_info_fields(media)
                tid = m_item["tmdb_id"]
                if not tid or not m_item["title"]:
                    continue
                cand = DiscoveryCandidate(
                    media_type=mtype,
                    tmdb_id=tid,
                    imdb_id=m_item["imdb_id"],
                    title=m_item["title"],
                    original_title=m_item["original_title"],
                    year=m_item["year"],
                    season=1 if mtype == "tv" else None,
                    channel="seed_movie" if mtype == "movie" else "seed_short_series",
                    vote_average=m_item["vote_average"],
                    vote_count=m_item["vote_count"],
                    release_date=m_item["release_date"],
                    genres=m_item["genres"],
                    overview=m_item["overview"],
                    poster_url=m_item["poster_url"],
                    source_seed_title=f"豆瓣:{title}",
                    source_seed_year=year,
                    matched_users=set(users_set),
                    runtime_minutes=m_item["runtime_minutes"],
                    adult=m_item["adult"],
                )
                if is_already_known(cand, library_snap, mp_index):
                    continue
                if not validate_release_and_quality(cand, cfg, today=today):
                    continue
                target_map = raw_movie_recs if mtype == "movie" else raw_tv_recs
                prev = target_map.get(tid)
                if prev is None:
                    target_map[tid] = cand
                    added += 1
                else:
                    prev.matched_users |= users_set
        return added

    def _collect_candidates(
        self,
        library_snap: MediaLibrarySnapshot,
        mp_index: MpDedupIndex,
        cfg: DiscoveryConfig,
        today: date,
        *,
        recent_subscribed: Sequence[str] = (),
        rejected_titles: Sequence[str] = (),
        douban_user_picks: Sequence[Mapping[str, Any]] = (),
    ) -> Tuple[List[DiscoveryCandidate], List[str], CalendarRhythm, Optional[HouseholdTasteProfile], bool]:
        """从多频道召回候选并通过质量、完结短剧、影人补完、院线前作、AI 跨圈层与全库查重过滤。"""
        tmdb_chain = TmdbChain()
        calendar = build_calendar_rhythm(today)
        candidates: List[DiscoveryCandidate] = []
        seen_collections: set[int] = set()
        favorite_directors: Dict[str, int] = {}
        favorite_actors: Dict[int, Tuple[str, int, Set[str]]] = {}

        # 1. 追更已看剧集下一季（必须已看过 has_watched，且本地已验证存在最高季）
        if cfg.include_next_seasons and not self._stop_event.is_set():
            tv_seeds = [
                s
                for s in library_snap.watched_series
                if s.has_watched and library_snap.series_max_season.get(s.tmdb_id, 0) >= 1
            ][:15]
            for seed in tv_seeds:
                if self._stop_event.is_set():
                    break
                local_max = library_snap.series_max_season.get(seed.tmdb_id, 0)
                if local_max <= 0:
                    continue
                target_season = local_max + 1
                try:
                    seasons = tmdb_chain.tmdb_seasons(seed.tmdb_id) or []
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[SmartDiscover] 查询剧集《{seed.title}》季信息失败: {exc}")
                    continue

                for sea in seasons:
                    s_num = getattr(sea, "season_number", None)
                    if s_num != target_season:
                        continue
                    ep_cnt = int(getattr(sea, "episode_count", None) or 0)
                    air_date = str(getattr(sea, "air_date", None) or "").strip()
                    vote_avg = float(getattr(sea, "vote_average", None) or 0.0)
                    poster_url = _build_tmdb_poster_url(str(getattr(sea, "poster_path", None) or ""))
                    cand = DiscoveryCandidate(
                        media_type="tv",
                        tmdb_id=seed.tmdb_id,
                        title=seed.title,
                        year=air_date[:4] if len(air_date) >= 4 else seed.year,
                        season=target_season,
                        channel="next_season",
                        vote_average=vote_avg,
                        vote_count=100 if vote_avg > 0 else 0,
                        release_date=air_date,
                        genres=seed.genres,
                        overview=str(getattr(sea, "overview", None) or "").strip(),
                        poster_url=poster_url,
                        source_seed_title=seed.title,
                        source_seed_year=seed.year,
                        matched_users=set(seed.positive_users),
                        episode_count=ep_cnt,
                    )
                    if not is_already_known(cand, library_snap, mp_index) and validate_release_and_quality(
                        cand, cfg, today=today
                    ):
                        candidates.append(cand)
                    break

        # 2. 补全已看电影系列续集 + 零额外请求顺手提取常看导演与核心主演
        if (cfg.include_sequels or cfg.include_creators or cfg.llm_enabled) and not self._stop_event.is_set():
            actually_watched_movies = [s for s in library_snap.watched_movies if s.has_watched][:12]
            for seed in actually_watched_movies:
                if self._stop_event.is_set():
                    break
                try:
                    detail = self.chain.tmdb_info(tmdbid=seed.tmdb_id, mtype=MediaType.MOVIE)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[SmartDiscover] 查询电影《{seed.title}》详情失败: {exc}")
                    continue
                if not isinstance(detail, dict):
                    continue

                # 从 tmdb_info 附带的 credits 中提取最爱导演和前 4 位主演
                credits_obj = detail.get("credits")
                if isinstance(credits_obj, dict):
                    for crew in credits_obj.get("crew") or []:
                        if isinstance(crew, dict) and crew.get("job") == "Director":
                            d_name = str(crew.get("name") or "").strip()
                            if d_name:
                                favorite_directors[d_name] = favorite_directors.get(d_name, 0) + 1
                    for cast in (credits_obj.get("cast") or [])[:4]:
                        if not isinstance(cast, dict):
                            continue
                        pid = parse_tmdb_id(cast.get("id"))
                        a_name = str(cast.get("name") or "").strip()
                        if pid and a_name:
                            prev = favorite_actors.get(pid)
                            if prev is None:
                                favorite_actors[pid] = (a_name, 1, set(seed.positive_users))
                            else:
                                favorite_actors[pid] = (prev[0], prev[1] + 1, prev[2] | seed.positive_users)

                if not cfg.include_sequels:
                    continue
                seed_rel_date = str(detail.get("release_date") or "").strip()
                col_obj = detail.get("belongs_to_collection")
                col_id = parse_tmdb_id(
                    (col_obj.get("id") if isinstance(col_obj, dict) else None) or detail.get("collection_id")
                )
                if not col_id or col_id in seen_collections:
                    continue
                seen_collections.add(col_id)

                try:
                    parts = tmdb_chain.tmdb_collection(col_id) or []
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[SmartDiscover] 查询合集 {col_id} 失败: {exc}")
                    continue

                extracted = [_extract_media_info_fields(p) for p in parts]
                extracted.sort(key=lambda x: x["release_date"] or "9999-99-99")

                later_pick: Optional[DiscoveryCandidate] = None
                earlier_pick: Optional[DiscoveryCandidate] = None
                for item in extracted:
                    tid = item["tmdb_id"]
                    if not tid or not item["title"]:
                        continue
                    is_later = True
                    if seed_rel_date and item["release_date"]:
                        is_later = item["release_date"] >= seed_rel_date
                    elif seed.year and item["year"]:
                        is_later = item["year"] >= seed.year
                    cand = DiscoveryCandidate(
                        media_type="movie",
                        tmdb_id=tid,
                        imdb_id=item["imdb_id"],
                        title=item["title"],
                        original_title=item["original_title"],
                        year=item["year"],
                        season=None,
                        channel="sequel",
                        vote_average=item["vote_average"],
                        vote_count=item["vote_count"],
                        release_date=item["release_date"],
                        genres=item["genres"],
                        overview=item["overview"],
                        poster_url=item["poster_url"],
                        source_seed_title=seed.title,
                        source_seed_year=seed.year,
                        matched_users=set(seed.positive_users),
                        adult=item["adult"],
                        is_later_sequel=is_later,
                    )
                    if is_already_known(cand, library_snap, mp_index):
                        continue
                    if not validate_release_and_quality(cand, cfg, today=today):
                        continue
                    if is_later and later_pick is None:
                        later_pick = cand
                        break
                    if not is_later and earlier_pick is None:
                        earlier_pick = cand

                chosen_franchise = later_pick or earlier_pick
                if chosen_franchise is not None:
                    candidates.append(chosen_franchise)

        # 3. 种子驱动：猜你喜欢电影 + 已完结单季短剧（融合 Emby 已看/收藏 + MoviePilot 豆瓣想看种子）
        raw_movie_recs: Dict[int, DiscoveryCandidate] = {}
        raw_tv_recs: Dict[int, DiscoveryCandidate] = {}

        if cfg.include_movies and not self._stop_event.is_set():
            for seed in library_snap.watched_movies[:10]:
                if self._stop_event.is_set():
                    break
                try:
                    recs = tmdb_chain.movie_recommend(seed.tmdb_id) or []
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[SmartDiscover] 查询电影《{seed.title}》关联推荐失败: {exc}")
                    continue
                for media in recs:
                    item = _extract_media_info_fields(media)
                    tid = item["tmdb_id"]
                    if not tid or not item["title"]:
                        continue
                    cand = DiscoveryCandidate(
                        media_type="movie",
                        tmdb_id=tid,
                        imdb_id=item["imdb_id"],
                        title=item["title"],
                        original_title=item["original_title"],
                        year=item["year"],
                        season=None,
                        channel="seed_movie",
                        vote_average=item["vote_average"],
                        vote_count=item["vote_count"],
                        release_date=item["release_date"],
                        genres=item["genres"],
                        overview=item["overview"],
                        poster_url=item["poster_url"],
                        source_seed_title=seed.title,
                        source_seed_year=seed.year,
                        matched_users=set(seed.positive_users),
                        adult=item["adult"],
                    )
                    if is_already_known(cand, library_snap, mp_index):
                        continue
                    if not validate_release_and_quality(cand, cfg, today=today):
                        continue
                    prev = raw_movie_recs.get(tid)
                    if prev is None:
                        raw_movie_recs[tid] = cand
                    else:
                        prev.matched_users |= seed.positive_users

        if cfg.include_short_series and not self._stop_event.is_set():
            for seed in library_snap.watched_series[:10]:
                if self._stop_event.is_set():
                    break
                try:
                    recs = tmdb_chain.tv_recommend(seed.tmdb_id) or []
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[SmartDiscover] 查询剧集《{seed.title}》关联推荐失败: {exc}")
                    continue
                for media in recs:
                    item = _extract_media_info_fields(media)
                    tid = item["tmdb_id"]
                    if not tid or not item["title"]:
                        continue
                    cand = DiscoveryCandidate(
                        media_type="tv",
                        tmdb_id=tid,
                        imdb_id=item["imdb_id"],
                        title=item["title"],
                        original_title=item["original_title"],
                        year=item["year"],
                        season=1,
                        channel="seed_short_series",
                        vote_average=item["vote_average"],
                        vote_count=item["vote_count"],
                        release_date=item["release_date"],
                        genres=item["genres"],
                        overview=item["overview"],
                        poster_url=item["poster_url"],
                        source_seed_title=seed.title,
                        source_seed_year=seed.year,
                        matched_users=set(seed.positive_users),
                        adult=item["adult"],
                    )
                    if is_already_known(cand, library_snap, mp_index):
                        continue
                    if not validate_release_and_quality(cand, cfg, today=today):
                        continue
                    prev = raw_tv_recs.get(tid)
                    if prev is None:
                        raw_tv_recs[tid] = cand
                    else:
                        prev.matched_users |= seed.positive_users

        # 4. 豆瓣中文口碑榜补充（复用主程序 DoubanChain + MediaChain 身份转换）
        if cfg.include_douban and not self._stop_event.is_set():
            self._collect_douban_candidates(library_snap, mp_index, cfg, today, raw_movie_recs, raw_tv_recs)

        # 4a. 内置豆瓣数据源：成员想看、全家高星共识与亲友好评安利补齐 + 库外 5★/想看相似种子召回
        if douban_user_picks and not self._stop_event.is_set():
            self._collect_douban_user_candidates(
                douban_user_picks, library_snap, mp_index, cfg, today, raw_movie_recs, raw_tv_recs
            )
        if library_snap.douban_offlib_similar_seeds and not self._stop_event.is_set():
            self._collect_douban_offlib_similar_candidates(
                library_snap, mp_index, cfg, today, tmdb_chain, raw_movie_recs, raw_tv_recs
            )
        if library_snap.douban_top_directors:
            for d_name, d_w in library_snap.douban_top_directors.items():
                favorite_directors[d_name] = favorite_directors.get(d_name, 0) + max(1, int(round(d_w)))

        # 4b. 常看影人库外代表作补完（Filmography Gap）
        if cfg.include_creators and not self._stop_event.is_set():
            self._collect_creator_candidates(
                favorite_actors, library_snap, mp_index, cfg, today, raw_movie_recs, raw_tv_recs
            )

        # 4c. 院线热映联动补全缺失前作（Theatrical Prequel Links）
        if cfg.include_theatrical and not self._stop_event.is_set():
            self._collect_theatrical_prequels(library_snap, mp_index, cfg, today, seen_collections, candidates)

        # 4d. 第一阶段 AI 口味画像 + 第二阶段 AI 两轮跨圈层主动发掘（任一异常即熔断）
        top_director_names = [
            name for name, _cnt in sorted(favorite_directors.items(), key=lambda kv: (-kv[1], kv[0]))[:8]
        ]
        top_actor_names = [
            info[0] for _pid, info in sorted(favorite_actors.items(), key=lambda kv: (-kv[1][1], kv[0]))[:6]
        ]
        taste_profile: Optional[HouseholdTasteProfile] = None
        pre_verified_tv_ids: Set[int] = set()
        llm_failed = False
        if cfg.llm_enabled and not self._stop_event.is_set():
            taste_profile, llm_failed = self._build_or_load_taste_profile(
                library_snap,
                favorite_directors=top_director_names,
                favorite_actors=top_actor_names,
                recent_subscribed=recent_subscribed,
                rejected_titles=rejected_titles,
                calendar=calendar,
                today=today,
                cfg=cfg,
            )
            if not llm_failed and not self._stop_event.is_set():
                _verified_llm, llm_failed = self._collect_llm_brainstorm_candidates(
                    library_snap,
                    mp_index,
                    cfg,
                    today,
                    top_director_names,
                    top_actor_names,
                    calendar,
                    raw_movie_recs,
                    raw_tv_recs,
                    taste_profile=taste_profile,
                    recent_subscribed=recent_subscribed,
                    pre_verified_tv_ids=pre_verified_tv_ids,
                )

        # 5. TMDB 近期口碑热门补充
        if cfg.include_trending and not self._stop_event.is_set():
            for page in (1, 2):
                if self._stop_event.is_set():
                    break
                try:
                    trending_items = tmdb_chain.tmdb_trending(page=page) or []
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[SmartDiscover] 查询 TMDB 热门第 {page} 页失败: {exc}")
                    break
                for media in trending_items:
                    item = _extract_media_info_fields(media)
                    tid = item["tmdb_id"]
                    mtype = item["media_type"]
                    if not tid or not item["title"] or mtype not in ("movie", "tv"):
                        continue
                    if mtype == "movie" and not cfg.include_movies:
                        continue
                    if mtype == "tv" and not cfg.include_short_series:
                        continue
                    cand = DiscoveryCandidate(
                        media_type=mtype,
                        tmdb_id=tid,
                        imdb_id=item["imdb_id"],
                        title=item["title"],
                        original_title=item["original_title"],
                        year=item["year"],
                        season=1 if mtype == "tv" else None,
                        channel="trending",
                        vote_average=item["vote_average"],
                        vote_count=item["vote_count"],
                        release_date=item["release_date"],
                        genres=item["genres"],
                        overview=item["overview"],
                        poster_url=item["poster_url"],
                        adult=item["adult"],
                    )
                    if is_already_known(cand, library_snap, mp_index):
                        continue
                    if not validate_release_and_quality(cand, cfg, today=today):
                        continue
                    if mtype == "movie":
                        raw_movie_recs.setdefault(tid, cand)
                    else:
                        raw_tv_recs.setdefault(tid, cand)

        candidates.extend(raw_movie_recs.values())

        # 已在阶段二当轮核验通过的 AI 短剧直接入池，不重复请求 tmdb_info
        for tid in list(pre_verified_tv_ids):
            pre_cand = raw_tv_recs.pop(tid, None)
            if pre_cand is not None:
                candidates.append(pre_cand)

        # 对其余新发现剧集按预评分排序后拉取完整 TMDB 详情（宽漏斗模式最多 36 次，非 AI 16 次），严格校验已完结单季短剧 + imdb_id 复查
        use_wide_funnel = bool(cfg.llm_enabled and not llm_failed)
        tv_cap = 36 if use_wide_funnel else 16
        tv_prelim = sorted(
            raw_tv_recs.values(),
            key=lambda c: (-score_candidate(c, library_snap, cfg, today=today, calendar=calendar), -c.vote_count),
        )[:tv_cap]
        for cand in tv_prelim:
            if self._stop_event.is_set():
                break
            try:
                detail = self.chain.tmdb_info(tmdbid=cand.tmdb_id, mtype=MediaType.TV)
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[SmartDiscover] 核验短剧《{cand.title}》详情失败: {exc}")
                continue
            ok, ep_cnt, imdb_id = validate_ended_short_series(detail, cfg.max_short_episodes)
            if not ok:
                continue
            cand.episode_count = ep_cnt
            if imdb_id:
                cand.imdb_id = imdb_id
            if isinstance(detail, dict):
                cand.genres = resolve_tmdb_genres(detail.get("genre_ids"), detail.get("genres")) or cand.genres
                last_air = parse_iso_date(str(detail.get("last_air_date") or ""))
                if last_air and last_air > today:
                    continue
                if not cand.poster_url and detail.get("poster_path"):
                    cand.poster_url = _build_tmdb_poster_url(str(detail["poster_path"]))
            if is_already_known(cand, library_snap, mp_index):
                continue
            if not validate_release_and_quality(cand, cfg, today=today):
                continue
            candidates.append(cand)

        for cand in candidates:
            cand.score = score_candidate(cand, library_snap, cfg, today=today, calendar=calendar)
            if not cand.reason:
                cand.reason = build_default_reason(cand)

        if use_wide_funnel:
            # 宽漏斗模式：保留最多 80 部跨频道高多样候选直通第三阶段 AI 语义排雷与终选；
            # 电影详情复核（adult/imdb_id/poster）后置到 AI 挑出的头部候选上执行，既保宽视野又保速度
            shortlist = select_diverse_shortlist(candidates, limit=80, max_per_seed=3, min_per_channel=5)
            return shortlist, top_director_names, calendar, taste_profile, llm_failed

        shortlist = select_diverse_shortlist(candidates, limit=18, max_per_seed=2)

        # 非 AI 模式：直接复核前 15 部进入候选池的电影详情（含片长 runtime_minutes），复核后按片长平衡重排
        verified: List[DiscoveryCandidate] = []
        for cand in shortlist:
            if self._stop_event.is_set():
                break
            if not self._verify_movie_candidate(cand, library_snap, mp_index, cfg, today):
                continue
            cand.score = score_candidate(cand, library_snap, cfg, today=today, calendar=calendar)
            verified.append(cand)
            if len(verified) >= 15:
                break

        verified.sort(key=lambda c: (-c.score, -c.vote_count, c.tmdb_id))
        return verified, top_director_names, calendar, taste_profile, llm_failed

    # ------------------------------------------------------------------
    # AI 终选（直接复用 MoviePilot 主程序 LLMHelper）
    # ------------------------------------------------------------------

    @staticmethod
    async def _invoke_host_llm(
        sys_prompt: str,
        user_prompt: str,
        timeout: float = 60.0,
        *,
        model: Optional[str] = None,
        thinking_level: str = "auto",
    ) -> str:
        from app.agent.llm.helper import LLMHelper

        # 必须显式传 thinking_level（默认 auto）：MoviePilot 省略或传 "off" 时会向 OpenAI 兼容端点透传
        # reasoning_effort="none"，LiteLLM / 部分推理模型会直接返回 400 UnsupportedParamsError；
        # 传 "auto" 不额外注入厂商思考参数，且不硬编码 temperature，兼容各类模型与网关。
        llm_kwargs: Dict[str, Any] = {
            "streaming": False,
            "thinking_level": _normalize_thinking_level(thinking_level),
        }
        clean_model = _normalize_llm_model(model)
        if clean_model:
            llm_kwargs["model"] = clean_model
        llm = await LLMHelper.get_llm(**llm_kwargs)
        try:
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

    @staticmethod
    async def _invoke_host_llm_with_tools(
        sys_prompt: str,
        user_prompt: str,
        runtime: CuratorToolRuntime,
        *,
        stop_event: Optional[threading.Event] = None,
        total_timeout: float = 300.0,
        model: Optional[str] = None,
        thinking_level: str = "auto",
    ) -> ToolLoopResult:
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
            return await run_tool_assisted_llm(
                llm,
                sys_prompt,
                user_prompt,
                runtime,
                extract_text_fn=LLMHelper.extract_text_content,
                stop_event=stop_event,
                total_timeout=total_timeout,
            )
        finally:
            await LLMHelper.close_llm(llm)

    def _build_curator_tool_runtime(
        self,
        *,
        library_snap: MediaLibrarySnapshot,
        mp_index: MpDedupIndex,
        cfg: DiscoveryConfig,
        today: date,
        shortlist: Sequence[DiscoveryCandidate],
        recent_subscribed: Sequence[str],
        rejected_titles: Sequence[str],
        taste_profile: Optional[HouseholdTasteProfile],
    ) -> CuratorToolRuntime:
        """构造绑定 MoviePilot 宿主只读能力的工具运行时（全部回调无写入副作用）。"""
        media_chain = MediaChain()
        tmdb_chain = TmdbChain()
        plugin_chain = self.chain

        def _search_media_cb(query: str, mtype: str, year: str) -> List[Dict[str, Any]]:
            mp_mtype = MediaType.MOVIE if mtype == "movie" else MediaType.TV
            meta = MetaInfo(f"{query} {year}".strip(), force_video=True, mtype=mp_mtype)
            if not getattr(meta, "name", None):
                meta.cn_name = query
            meta.type = mp_mtype
            if year and not getattr(meta, "year", None):
                meta.year = year
            raw_list = media_chain.search_medias(meta=meta, media_source=MediaSource.TMDB) or []
            records: List[Dict[str, Any]] = []
            for m in raw_list[:8]:
                item = _extract_media_info_fields(m)
                if item["tmdb_id"] and item["title"] and item["media_type"] == mtype:
                    records.append(item)
            if not records:
                recognized = media_chain.recognize_by_meta(
                    meta,
                    media_source=MediaSource.TMDB,
                    mtype=mp_mtype,
                    obtain_images=False,
                )
                if recognized is not None:
                    item = _extract_media_info_fields(recognized)
                    if item["tmdb_id"] and item["title"] and item["media_type"] == mtype:
                        records.append(item)
            return records

        def _get_media_detail_cb(tmdb_id: int, mtype: str) -> Optional[Dict[str, Any]]:
            mp_mtype = MediaType.MOVIE if mtype == "movie" else MediaType.TV
            detail = plugin_chain.tmdb_info(tmdbid=tmdb_id, mtype=mp_mtype)
            return detail if isinstance(detail, dict) else None

        def _verify_tv_short_series_cb(tmdb_id: int) -> Dict[str, Any]:
            detail = plugin_chain.tmdb_info(tmdbid=tmdb_id, mtype=MediaType.TV)
            if not isinstance(detail, dict):
                return {"ok": False, "episodes": 0, "status": ""}
            ok, ep_cnt, imdb_id = validate_ended_short_series(detail, cfg.max_short_episodes)
            last_air = parse_iso_date(str(detail.get("last_air_date") or ""))
            if last_air is not None and last_air > today:
                ok = False
            status_str = str(detail.get("status") or "").strip()
            genres = resolve_tmdb_genres(detail.get("genre_ids"), detail.get("genres"))
            poster_path = str(detail.get("poster_path") or "").strip()
            poster_url = _build_tmdb_poster_url(poster_path) if poster_path else ""
            return {
                "ok": ok,
                "episodes": ep_cnt,
                "status": status_str,
                "imdb_id": imdb_id,
                "genres": genres,
                "poster_url": poster_url,
                "adult": bool(detail.get("adult")),
            }

        def _search_person_cb(person_name: str) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
            persons = plugin_chain.search_persons(name=person_name, media_source=MediaSource.TMDB) or []
            if not persons:
                return None, []
            top = persons[0]
            pid = parse_tmdb_id(getattr(top, "id", None) if not isinstance(top, dict) else top.get("id"))
            pname = str(getattr(top, "name", None) if not isinstance(top, dict) else top.get("name") or person_name)
            dept = str(
                getattr(top, "known_for_department", None)
                if not isinstance(top, dict)
                else top.get("known_for_department") or ""
            )
            person_info = {"id": pid, "name": pname, "known_for_department": dept}
            works: List[Dict[str, Any]] = []
            known_for = getattr(top, "known_for", None) if not isinstance(top, dict) else top.get("known_for")
            if isinstance(known_for, list):
                for kf in known_for:
                    item = _extract_media_info_fields(kf)
                    if item["tmdb_id"] and item["title"] and item["media_type"] in ("movie", "tv"):
                        works.append(item)
            if pid:
                credits_list = tmdb_chain.person_credits(pid, page=1) or []
                for media in credits_list:
                    item = _extract_media_info_fields(media)
                    raw_credit = item.get("raw") or {}
                    cast_order = raw_credit.get("order")
                    if isinstance(cast_order, int) and not isinstance(cast_order, bool) and cast_order > 8:
                        continue
                    char_l = str(raw_credit.get("character") or "").strip().lower()
                    if char_l in ("self", "himself", "herself") or char_l.startswith(
                        ("self -", "self (", "himself -", "herself -")
                    ):
                        continue
                    if item["tmdb_id"] and item["title"] and item["media_type"] in ("movie", "tv"):
                        works.append(item)
            return person_info, works

        def _check_pt_cb(tmdb_id: int, mtype: str, title: str, year: str, season: int) -> Dict[str, Any]:
            return self._query_pt_availability(tmdb_id, mtype, title, year, season)

        def _web_search_cb(query: str, max_results: int) -> List[Dict[str, Any]]:
            # 直接在工作线程调用同步 DDGS，避免实例化宿主 MoviePilotTool 或跨事件循环操作全局 asyncio.Semaphore
            from ddgs import DDGS

            proxy_setting = getattr(settings, "PROXY", None)
            proxy_url: Optional[str] = None
            if isinstance(proxy_setting, dict):
                raw_p = proxy_setting.get("https") or proxy_setting.get("http")
                proxy_url = str(raw_p).strip() if raw_p else None
            elif isinstance(proxy_setting, str) and proxy_setting.strip():
                proxy_url = proxy_setting.strip()

            ddgs_kwargs: Dict[str, Any] = {"timeout": 12}
            if proxy_url:
                ddgs_kwargs["proxy"] = proxy_url

            with DDGS(**ddgs_kwargs) as ddgs:
                rows = list(ddgs.text(query, max_results=max_results, backend="auto") or [])
            out: List[Dict[str, Any]] = []
            for row in rows[:max_results]:
                if not isinstance(row, dict):
                    continue
                title = str(row.get("title") or "").strip()
                snippet = str(row.get("body") or row.get("snippet") or "").strip()
                if title or snippet:
                    out.append({"title": title, "snippet": snippet})
            return out

        def _discover_media_cb(
            mtype: str,
            with_genres: str,
            with_original_language: str,
            release_date: str,
            vote_average: float,
            sort_by: str,
        ) -> List[Dict[str, Any]]:
            mp_mtype = MediaType.MOVIE if mtype == "movie" else MediaType.TV
            raw_list = (
                tmdb_chain.tmdb_discover(
                    mtype=mp_mtype,
                    sort_by=sort_by,
                    with_genres=with_genres,
                    with_original_language=with_original_language,
                    with_keywords="",
                    with_watch_providers="",
                    vote_average=vote_average,
                    vote_count=cfg.min_votes,
                    release_date=release_date,
                    page=1,
                )
                or []
            )
            records: List[Dict[str, Any]] = []
            for m in raw_list[:20]:
                item = _extract_media_info_fields(m)
                if item["tmdb_id"] and item["title"]:
                    item["media_type"] = mtype
                    records.append(item)
            return records

        def _get_collection_cb(collection_id: int) -> List[Dict[str, Any]]:
            raw_list = tmdb_chain.tmdb_collection(collection_id) or []
            records: List[Dict[str, Any]] = []
            for m in raw_list[:20]:
                item = _extract_media_info_fields(m)
                if item["tmdb_id"] and item["title"]:
                    item["media_type"] = "movie"
                    records.append(item)
            return records

        def _match_douban_cb(title: str, mtype: str, year: str, imdb_id: str) -> Optional[Dict[str, Any]]:
            mp_mtype = MediaType.MOVIE if mtype == "movie" else MediaType.TV
            info = plugin_chain.match_doubaninfo(
                name=title,
                imdbid=imdb_id or None,
                mtype=mp_mtype,
                year=year or None,
            )
            return info if isinstance(info, dict) else None

        def _get_similar_cb(tmdb_id: int, mtype: str) -> List[Dict[str, Any]]:
            if mtype == "movie":
                raw_list = tmdb_chain.movie_recommend(tmdb_id) or tmdb_chain.movie_similar(tmdb_id) or []
            else:
                raw_list = tmdb_chain.tv_recommend(tmdb_id) or tmdb_chain.tv_similar(tmdb_id) or []
            records: List[Dict[str, Any]] = []
            for m in raw_list[:16]:
                item = _extract_media_info_fields(m)
                if item["tmdb_id"] and item["title"]:
                    item["media_type"] = mtype
                    records.append(item)
            return records

        return CuratorToolRuntime(
            library_snap=library_snap,
            mp_index=mp_index,
            cfg=cfg,
            today=today,
            shortlist=shortlist,
            recent_subscribed=recent_subscribed,
            rejected_titles=rejected_titles,
            taste_profile=taste_profile,
            search_media_fn=_search_media_cb,
            get_media_detail_fn=_get_media_detail_cb,
            search_person_fn=_search_person_cb,
            check_pt_fn=_check_pt_cb if cfg.llm_pt_check_enabled else None,
            web_search_fn=_web_search_cb if cfg.llm_web_search_enabled else None,
            verify_tv_short_series_fn=_verify_tv_short_series_cb,
            discover_media_fn=_discover_media_cb,
            get_collection_fn=_get_collection_cb,
            match_douban_fn=_match_douban_cb,
            get_similar_fn=_get_similar_cb,
            stop_event=self._stop_event,
        )

    @staticmethod
    def _query_pt_availability(
        tmdb_id: int,
        mtype: str,
        title: str,
        year: str,
        season: int,
    ) -> Dict[str, Any]:
        """按主程序搜索过滤规则只读检索 PT 站点有效做种情况，画质/中字/站点仅统计有种资源（不混入 0 做种死种）。"""
        mp_mtype = MediaType.MOVIE if mtype == "movie" else MediaType.TV
        search_chain = SearchChain()
        contexts = (
            search_chain.search_by_id(
                media_source=MediaSource.TMDB,
                media_id=str(tmdb_id),
                mtype=mp_mtype,
                season=season if mtype == "tv" else None,
                cache_local=False,
            )
            or []
        )

        total = 0
        seeded = 0
        healthy = 0
        max_seeders = 0
        resolutions: List[str] = []
        seen_res: Set[str] = set()
        has_cn_sub = False
        has_free = False
        sites: List[str] = []
        seen_sites: Set[str] = set()

        for ctx in contexts:
            tinfo = getattr(ctx, "torrent_info", None)
            minfo = getattr(ctx, "meta_info", None)
            if tinfo is None:
                continue
            total += 1
            seeders = _safe_int(getattr(tinfo, "seeders", 0), 0, 0, 1000000)
            if seeders >= 1:
                seeded += 1
            if seeders >= 3:
                healthy += 1
            if seeders > max_seeders:
                max_seeders = seeders
            if seeders < 1:
                continue

            pix = str(getattr(minfo, "resource_pix", "") or "").strip() if minfo is not None else ""
            ttitle = str(getattr(tinfo, "title", "") or "")
            tdesc = str(getattr(tinfo, "description", "") or "")
            tlabels = " ".join(str(x) for x in (getattr(tinfo, "labels", None) or []))
            if not pix:
                m_res = _PT_RES_RE.search(ttitle)
                if m_res:
                    pix = m_res.group(1).lower()
            if pix:
                pix_norm = "4K" if pix.lower() in ("2160p", "4k") else pix.lower()
                if pix_norm not in seen_res:
                    seen_res.add(pix_norm)
                    resolutions.append(pix_norm)
            haystack = f"{ttitle} {tdesc} {tlabels}".lower()
            if not has_cn_sub and any(mk in haystack for mk in _PT_SUB_MARKERS):
                has_cn_sub = True
            dl_factor = getattr(tinfo, "downloadvolumefactor", None)
            if dl_factor is not None and not isinstance(dl_factor, bool):
                try:
                    if float(dl_factor) == 0.0:
                        has_free = True
                except (TypeError, ValueError):
                    pass
            sname = str(getattr(tinfo, "site_name", "") or "").strip()
            if sname and sname not in seen_sites:
                seen_sites.add(sname)
                sites.append(sname)

        return {
            "total_torrents": total,
            "seeded_torrents": seeded,
            "healthy_torrents": healthy,
            "max_seeders": max_seeders,
            "resolutions": resolutions,
            "has_chinese_sub_hint": has_cn_sub,
            "has_free": has_free,
            "sites": sites,
        }

    def _curate_with_host_llm(
        self,
        shortlist: Sequence[DiscoveryCandidate],
        pick_count: int,
        library_snap: MediaLibrarySnapshot,
        cfg: DiscoveryConfig,
        *,
        mp_index: Optional[MpDedupIndex] = None,
        today: Optional[date] = None,
        favorite_directors: Sequence[str] = (),
        calendar: Optional[CalendarRhythm] = None,
        taste_profile: Optional[HouseholdTasteProfile] = None,
        recent_subscribed: Sequence[str] = (),
        rejected_titles: Sequence[str] = (),
        skip_llm: bool = False,
    ) -> Tuple[List[DiscoveryCandidate], Set[str]]:
        """
        第三阶段 AI 宽漏斗语义排雷与终选编排（最多 65 候选，支持只读工具深查）：
        返回 `(ranked_picks, rejected_keys)`；未开启 AI 或本轮已熔断时秒级降级到强多样性规则终选。
        """
        if not shortlist or pick_count <= 0:
            return [], set()
        if not cfg.llm_enabled or skip_llm:
            return select_diverse_picks(shortlist, pick_count), set()

        top_genres = [
            g for g, _w in sorted(library_snap.genre_positive_weights.items(), key=lambda kv: -kv[1])[:6]
        ]
        candidate_pool: List[DiscoveryCandidate] = list(shortlist)
        content = ""
        use_tools = bool(cfg.llm_tools_enabled and mp_index is not None)

        if use_tools:
            sys_prompt_tools, user_prompt_tools = build_llm_prompt(
                shortlist,
                pick_count,
                top_genres,
                favorite_directors=favorite_directors,
                calendar=calendar,
                taste_profile=taste_profile,
                recent_subscribed=recent_subscribed,
                rejected_titles=rejected_titles,
                tools_enabled=True,
                pt_check_enabled=cfg.llm_pt_check_enabled,
                web_search_enabled=cfg.llm_web_search_enabled,
            )
            runtime = self._build_curator_tool_runtime(
                library_snap=library_snap,
                mp_index=mp_index,
                cfg=cfg,
                today=today or date.today(),
                shortlist=shortlist,
                recent_subscribed=recent_subscribed,
                rejected_titles=rejected_titles,
                taste_profile=taste_profile,
            )
            try:
                loop_res = _run_coro_sync(
                    self._invoke_host_llm_with_tools(
                        sys_prompt_tools,
                        user_prompt_tools,
                        runtime,
                        stop_event=self._stop_event,
                        total_timeout=300.0,
                        model=cfg.llm_model or None,
                        thinking_level=cfg.llm_thinking_level,
                    ),
                    timeout=315.0,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[SmartDiscover] AI 工具深查循环异常，回退单轮 AI 终选: {exc}")
                loop_res = ToolLoopResult(tool_supported=False, error=str(exc))

            if loop_res.tool_supported and loop_res.content:
                content = loop_res.content
                candidate_pool = runtime.all_known_candidates()
                usage = loop_res.tool_usage
                used_parts = []
                label_map = (
                    ("get_media_detail", "详情"),
                    ("search_media_and_check_library", "查库验片"),
                    ("discover_by_filters", "条件筛片"),
                    ("get_collection_works", "系列全集"),
                    ("get_douban_info", "豆瓣口碑"),
                    ("get_similar_works", "以片找片"),
                    ("get_person_works", "影人"),
                    ("check_pt_availability", "查PT"),
                    ("query_library_taste", "片库细账"),
                    ("web_search", "联网"),
                )
                for tk, tlabel in label_map:
                    cnt = int(usage.get(tk) or 0)
                    if cnt > 0:
                        used_parts.append(f"{tlabel}{cnt}次")
                usage_summary = " / ".join(used_parts) if used_parts else "无需额外查证"
                logger.info(
                    f"[SmartDiscover] AI 工具深查完成（共 {loop_res.rounds_used} 轮，{usage_summary}，"
                    f"新发现库外可用候选 {loop_res.discovered_count} 部）"
                )
            elif not loop_res.tool_supported:
                logger.info(
                    f"[SmartDiscover] 当前主程序模型/网关不支持工具调用（{loop_res.error or '降级'}），自动回退单轮 AI 终选"
                )
            else:
                logger.warning(
                    f"[SmartDiscover] AI 工具深查未产出有效内容（{loop_res.error or '空响应'}），尝试单轮 AI 终选"
                )

        if not content:
            if self._stop_event.is_set():
                return select_diverse_picks(shortlist, pick_count), set()
            sys_prompt, user_prompt = build_llm_prompt(
                shortlist,
                pick_count,
                top_genres,
                favorite_directors=favorite_directors,
                calendar=calendar,
                taste_profile=taste_profile,
                recent_subscribed=recent_subscribed,
                rejected_titles=rejected_titles,
                tools_enabled=False,
            )
            try:
                content = _run_coro_sync(
                    self._invoke_host_llm(
                        sys_prompt,
                        user_prompt,
                        timeout=120.0,
                        model=cfg.llm_model or None,
                        thinking_level=cfg.llm_thinking_level,
                    ),
                    timeout=125.0,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"[SmartDiscover] 调用 MoviePilot 主程序 AI 终选失败，已降级为多样性规则排序: {exc}")
                return select_diverse_picks(shortlist, pick_count), set()

        if not content:
            logger.warning("[SmartDiscover] 主程序 AI 终选返回为空，已降级为多样性规则排序")
            return select_diverse_picks(shortlist, pick_count), set()

        selected, rejected_keys = parse_llm_curation(content, candidate_pool, pick_count)
        if rejected_keys:
            logger.info(
                f"[SmartDiscover] AI 宽漏斗语义排雷：从 {len(candidate_pool)} 部候选中剔除 {len(rejected_keys)} 部陷阱条目"
            )
        return selected, rejected_keys

    # ------------------------------------------------------------------
    # 主编排执行入口
    # ------------------------------------------------------------------

    def _serialize_candidate(
        self,
        cand: DiscoveryCandidate,
        *,
        status: str,
        message: str,
        now_str: str,
        subscribe_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        display_rating = round(cand.douban_rating, 1) if cand.douban_rating > 0 and cand.vote_average <= 0 else round(cand.vote_average, 1)
        return {
            "time": now_str,
            "key": cand.candidate_key,
            "media_type": cand.media_type,
            "tmdb_id": cand.tmdb_id,
            "title": cand.title,
            "display_title": cand.display_title,
            "year": cand.year,
            "season": cand.season,
            "channel": cand.channel,
            "channel_label": CHANNEL_LABELS.get(cand.channel, cand.channel),
            "rating": display_rating,
            "douban_rating": round(cand.douban_rating, 1) if cand.douban_rating > 0 else None,
            "votes": cand.vote_count,
            "score": round(cand.score, 2),
            "genres": list(cand.genres[:3]),
            "episode_count": cand.episode_count if cand.media_type == "tv" and cand.episode_count > 0 else None,
            "is_hidden_gem": bool(cand.is_hidden_gem),
            "overview": (cand.overview or "").strip()[:120],
            "poster_url": _build_tmdb_poster_url(cand.poster_url),
            "reason": cand.reason or build_default_reason(cand),
            "status": status,
            "message": message,
            "subscribe_id": subscribe_id,
        }

    def execute_discovery(self, *, dry_run: bool = False, send_global_notify: bool = True) -> Dict[str, Any]:
        """执行一次完整的淘片扫描与（非预览模式下的）自动订阅。"""
        if not self._run_lock.acquire(blocking=False):
            return {"code": 1, "msg": "正在执行淘片任务，请稍候再试"}

        mode_label = "dry_run" if dry_run else "run"
        try:
            self._stop_event.clear()
            cfg = self._snapshot_config()
            local_tz = _resolve_host_tz()
            now_dt = datetime.now(local_tz)
            now_utc = now_dt.astimezone(timezone.utc)
            now_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")
            today_str = now_dt.strftime("%Y-%m-%d")
            today = now_dt.date()

            history: List[Dict[str, Any]] = list(self.get_data("history") or [])
            ignored_keys: List[str] = list(self.get_data("ignored_keys") or [])
            ignored_reset_at: str = str(self.get_data("ignored_reset_at") or "").strip()
            already_today = count_today_subscribed(history, today_str)
            remaining = max(0, cfg.daily_limit - already_today)

            if not dry_run and remaining <= 0:
                msg = f"今日已新增 {already_today}/{cfg.daily_limit} 条淘片订阅，达到每日上限，已跳过"
                logger.info(f"[SmartDiscover] {msg}")
                self._save_status(level="info", mode=mode_label, message=msg)
                return {"code": 0, "msg": msg, "added": 0, "remaining": 0, "items": []}

            # 1. Fail-Closed 扫描媒体服务器库存与多用户观影画像
            server_name, service_info, provider, sync_libs = self._resolve_media_server(cfg.media_server)
            scan_options = ProviderScanOptions(
                sync_libraries=sync_libs,
                excluded_libraries=cfg.excluded_libraries,
                excluded_users=cfg.excluded_users,
                skip_adult_providers=cfg.skip_adult_providers,
            )
            library_snap = provider.scan(server_name=server_name, service_info=service_info, options=scan_options)

            # 1b. 正式运行时顺手同步已入库淘片的推广标签并摘除过期标签（确保下游 Emby 推荐插件第一时间识别）
            if not dry_run and (cfg.discovery_tag or cfg.tag_ttl_days > 0):
                self.sync_pending_tags(library_snap=library_snap)

            # 2. Fail-Closed 加载 MoviePilot 全量订阅 / 订阅历史 / 下载历史
            subs, sub_hist, dl_hist = self._load_mp_records()

            # 2a. 检测被管理员手动删除的旧淘片订阅 -> 写入长期忽略名单（负反馈）
            newly_rejected = detect_manually_deleted_keys(
                history,
                subs,
                sub_hist,
                dl_hist,
                library_snap,
                ignored_reset_at=ignored_reset_at,
            )
            if newly_rejected:
                existing_ignored = set(ignored_keys)
                added_ignored = [k for k in newly_rejected if k not in existing_ignored]
                if added_ignored:
                    ignored_keys.extend(added_ignored)
                    ignored_keys = ignored_keys[-1000:]
                    self.save_data("ignored_keys", ignored_keys)
                    logger.info(f"[SmartDiscover] 检测到 {len(added_ignored)} 条被手动移除的淘片订阅，已加入长期忽略名单")

            # 2b. 检查并清理超过 stale_days 天仍无进展的僵尸淘片订阅（试跑模式只统计不删除）
            stale_subs = find_stale_plugin_subscriptions(
                subs,
                history,
                download_history=dl_hist,
                plugin_username=cfg.subscribe_username,
                stale_days=cfg.stale_days,
                now_utc=now_utc,
                local_tz=local_tz,
            )
            cleaned_stale = 0
            if stale_subs and not dry_run:
                deleted_ids = self._cleanup_stale_subscriptions(stale_subs, history, ignored_keys, now_str)
                cleaned_stale = len(deleted_ids)
                if deleted_ids:
                    subs = [s for s in subs if getattr(s, "id", None) not in deleted_ids]

            # 2c. 融合 MoviePilot 中真人用户的「豆瓣想看」/手动订阅兴趣种子
            merged_wanted = merge_mp_wanted_seeds(
                library_snap,
                subs,
                sub_hist,
                dl_hist,
                plugin_username=cfg.subscribe_username,
                now_utc=now_utc,
                local_tz=local_tz,
            )

            # 2d. 可选内置豆瓣公开数据源（免 Cookie、增量缓存、1~5 星口味与库外去重，异常隔离绝不阻塞主流程）
            douban_user_picks: List[Dict[str, Any]] = []
            douban_note = ""
            if cfg.douban_enabled and cfg.douban_users and not self._stop_event.is_set():
                try:
                    parsed_douban_users = parse_douban_user_lines(cfg.douban_users)
                    if parsed_douban_users:
                        raw_db_cache = self.get_data("douban_cache")
                        updated_db_cache, db_stats = sync_douban_cache(
                            raw_db_cache if isinstance(raw_db_cache, dict) else {},
                            parsed_douban_users,
                            now_utc=now_utc,
                            stop_event=self._stop_event,
                        )
                        if db_stats.get("dirty"):
                            self.save_data("douban_cache", updated_db_cache)
                        db_merge = merge_douban_into_snapshot(
                            library_snap,
                            updated_db_cache,
                            parsed_douban_users,
                            now_utc=now_utc,
                        )
                        douban_user_picks = list(db_merge.get("consensus_picks") or [])
                        douban_note = (
                            f"，豆瓣成员 {db_merge['active_douban_users']} 人"
                            f"（看过 {db_merge['done_records']} / 想看 {db_merge['wish_records']}）"
                        )
                        if db_stats.get("rate_limited"):
                            logger.warning("[SmartDiscover] 豆瓣接口触发限流熔断，本次继续使用本地缓存数据")
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        f"[SmartDiscover] 豆瓣数据源融合异常，已平滑降级为纯媒体库模式: {sanitize_secret_text(str(exc), [])}"
                    )

            logger.info(
                f"[SmartDiscover] 媒体库「{server_name}」({library_snap.server_type}) 扫描完成："
                f"电影 {library_snap.total_movies}，剧集 {library_snap.total_series}，活跃用户 {library_snap.user_count}，"
                f"融合豆瓣想看/手动种子 {merged_wanted} 条{douban_note}，当前订阅 {len(subs)}，订阅历史 {len(sub_hist)}，下载历史 {len(dl_hist)}"
            )

            mp_index = build_mp_dedup_index(
                subs,
                sub_hist,
                dl_hist,
                history,
                ignored_keys=ignored_keys,
                ignored_reset_at=ignored_reset_at,
            )

            # 3. 提取近 14 天已淘片单与管理员删订负反馈 -> 驱动全流程 AI 召回与轮换记忆
            recent_subscribed, rejected_titles = extract_recent_and_rejected_titles(
                history,
                ignored_keys,
                now_utc=now_utc,
                local_tz=local_tz,
                recent_days=14,
                ignored_reset_at=ignored_reset_at,
            )
            shortlist, top_director_names, calendar, taste_profile, llm_failed = self._collect_candidates(
                library_snap,
                mp_index,
                cfg,
                today,
                recent_subscribed=recent_subscribed,
                rejected_titles=rejected_titles,
                douban_user_picks=douban_user_picks,
            )
            if not shortlist:
                msg = "本次未发现满足评分与去重条件的新片"
                logger.info(f"[SmartDiscover] {msg}")
                self._save_status(level="info", mode=mode_label, message=msg)
                if dry_run:
                    self.save_data(
                        "last_preview",
                        {"time": now_str, "server": server_name, "summary": msg, "items": []},
                    )
                return {"code": 0, "msg": msg, "added": 0, "items": []}

            # 4. 第三阶段 AI 宽漏斗语义排雷与终选编排（多留 10 个备选席位用于后置 TMDB 详情/已存在替补，确保每条入订均由大模型亲自甄选）
            pick_target = max(cfg.daily_limit, min(4, len(shortlist))) if dry_run else remaining
            use_wide_funnel = bool(cfg.llm_enabled and not llm_failed)
            curate_target = min(len(shortlist), max(pick_target + 10, 14)) if use_wide_funnel else pick_target
            curated_picks, rejected_keys = self._curate_with_host_llm(
                shortlist,
                curate_target,
                library_snap,
                cfg,
                mp_index=mp_index,
                today=today,
                favorite_directors=top_director_names,
                calendar=calendar,
                taste_profile=taste_profile,
                recent_subscribed=recent_subscribed,
                rejected_titles=rejected_titles,
                skip_llm=llm_failed,
            )

            # 构造按 AI 优先级排序 + 非陷阱兜底队列；
            # 宽漏斗模式下：试跑预览只核验至凑齐 pick_target 部；正式下单阶段按需懒核验，避免浪费多余 tmdb_info 且不截断顺位补齐
            ordered_raw: List[DiscoveryCandidate] = list(curated_picks)
            seen_order_keys = {c.candidate_key for c in ordered_raw}
            for cand in shortlist:
                if cand.candidate_key not in seen_order_keys and cand.candidate_key not in rejected_keys:
                    ordered_raw.append(cand)
                    seen_order_keys.add(cand.candidate_key)

            if dry_run:
                selected = []
                for cand in ordered_raw:
                    if self._stop_event.is_set() or len(selected) >= pick_target:
                        break
                    if is_already_known(cand, library_snap, mp_index):
                        continue
                    if use_wide_funnel and not self._verify_movie_candidate(cand, library_snap, mp_index, cfg, today):
                        continue
                    selected.append(cand)

                if not selected:
                    msg = "候选影片经详情复核与去重后无剩余可推荐条目"
                    logger.info(f"[SmartDiscover] {msg}")
                    self._save_status(level="info", mode=mode_label, message=msg)
                    self.save_data(
                        "last_preview",
                        {"time": now_str, "server": server_name, "summary": msg, "items": []},
                    )
                    return {"code": 0, "msg": msg, "added": 0, "items": []}

                preview_items = [
                    self._serialize_candidate(cand, status="preview", message="试跑预览（未订阅）", now_str=now_str)
                    for cand in selected
                ]
                stale_note = f"，检测到 {len(stale_subs)} 条超时可清理订阅" if stale_subs else ""
                summary = (
                    f"从「{server_name}」({library_snap.total_movies}部电影/{library_snap.total_series}部剧集/"
                    f"{library_snap.user_count}位用户，融合 {merged_wanted} 条豆瓣想看种子) 筛出 {len(shortlist)} 部候选，"
                    f"预览前 {len(preview_items)} 部{stale_note}"
                )
                preview_payload: Dict[str, Any] = {
                    "time": now_str,
                    "server": server_name,
                    "summary": summary,
                    "items": preview_items,
                }
                if taste_profile is not None:
                    preview_payload["taste_summary"] = taste_profile.summary
                    preview_payload["taste_clusters"] = [c["name"] for c in taste_profile.taste_clusters[:4]]
                self.save_data("last_preview", preview_payload)
                self._save_status(level="success", mode=mode_label, message=summary)
                logger.info(f"[SmartDiscover] 试跑完成：{summary}")
                return {"code": 0, "msg": summary, "dry_run": True, "items": preview_items}

            # 5. 正式下单订阅：若头部候选中途返回「已存在」或详情核验不通过，从 ordered_raw 顺位懒核验补足今日额度（选种由 MoviePilot 主体规则负责）
            subscribe_chain = SubscribeChain()
            added_records: List[Dict[str, Any]] = []
            run_records: List[Dict[str, Any]] = []

            for cand in ordered_raw:
                if self._stop_event.is_set() or len(added_records) >= remaining:
                    break
                if is_already_known(cand, library_snap, mp_index):
                    continue
                if use_wide_funnel and not self._verify_movie_candidate(cand, library_snap, mp_index, cfg, today):
                    continue

                mtype = MediaType.MOVIE if cand.media_type == "movie" else MediaType.TV
                try:
                    sid, err_msg = subscribe_chain.add(
                        title=cand.title,
                        year=cand.year,
                        mtype=mtype,
                        season=cand.season,
                        username=cfg.subscribe_username,
                        message=False,
                        exist_ok=False,
                        media_source=MediaSource.TMDB,
                        media_id=str(cand.tmdb_id),
                    )
                except Exception as exc:  # noqa: BLE001
                    sid, err_msg = None, str(exc)

                msg_text = str(err_msg or "").strip()
                if sid and "已存在" not in msg_text:
                    record = self._serialize_candidate(
                        cand,
                        status="subscribed",
                        message=f"订阅成功 (ID: {sid})",
                        now_str=now_str,
                        subscribe_id=int(sid),
                    )
                    added_records.append(record)
                    mp_index.known_keys.add((cand.media_type, cand.tmdb_id, cand.season))
                elif "已存在" in msg_text:
                    record = self._serialize_candidate(
                        cand,
                        status="already_exists",
                        message=msg_text or "订阅已存在",
                        now_str=now_str,
                        subscribe_id=int(sid) if sid else None,
                    )
                    mp_index.known_keys.add((cand.media_type, cand.tmdb_id, cand.season))
                else:
                    record = self._serialize_candidate(
                        cand,
                        status="failed",
                        message=msg_text or "添加订阅失败",
                        now_str=now_str,
                    )

                run_records.append(record)
                history.insert(0, record)
                history = history[:200]
                self.save_data("history", history)

            stale_text = f"，并自动清理 {cleaned_stale} 条超时未下载订阅" if cleaned_stale else ""
            summary = (
                f"本次新增淘片订阅 {len(added_records)} 部（今日累计 {already_today + len(added_records)}/{cfg.daily_limit}）"
                f"{stale_text}"
            )
            self._save_status(level="success", mode=mode_label, message=summary)
            logger.info(f"[SmartDiscover] {summary}")

            if send_global_notify and cfg.notify and added_records:
                lines = [self._format_notify_item_line(r) for r in added_records]
                if cleaned_stale:
                    lines.append(f"\n另已自动清理 {cleaned_stale} 条超过 {cfg.stale_days} 天无进展的旧淘片订阅。")
                first_poster = next((str(r["poster_url"]) for r in added_records if r.get("poster_url")), "")
                self.post_message(
                    mtype=MessageType.Subscribe,
                    title=f"智能淘片新增 {len(added_records)} 部订阅",
                    text="\n".join(lines),
                    image=first_poster or None,
                )

            return {
                "code": 0,
                "msg": summary,
                "added": len(added_records),
                "cleaned_stale": cleaned_stale,
                "items": run_records,
            }
        except (ProviderScanError, MpDedupQueryError) as exc:
            msg = str(exc)
            logger.error(f"[SmartDiscover] 安全中止（Fail-Closed）：{msg}")
            self._save_status(level="error", mode=mode_label, message=msg)
            return {"code": 1, "msg": msg}
        except Exception as exc:  # noqa: BLE001
            safe_msg = sanitize_secret_text(str(exc), [])
            logger.exception(f"[SmartDiscover] 执行异常: {safe_msg}")
            self._save_status(level="error", mode=mode_label, message=f"执行失败: {safe_msg}")
            return {"code": 1, "msg": f"执行失败: {safe_msg}"}
        finally:
            self._run_lock.release()

    # ------------------------------------------------------------------
    # Vuetify 配置表单与详情页（简洁直白中文，无冗余配置）
    # ------------------------------------------------------------------

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        """返回插件配置表单与默认值（复用主程序媒体服务器与大模型配置，无重复密钥输入）。"""
        supported = set(list_supported_server_types())
        server_items: List[Dict[str, str]] = [{"title": "自动选择（优先主媒体服务器）", "value": ""}]
        try:
            services = MediaServerHelper().get_services() or {}
            for name, svc in services.items():
                stype = str(getattr(svc, "type", "") or "").lower()
                if name and stype in supported:
                    server_items.append({"title": f"{name} ({stype})", "value": str(name)})
        except Exception:  # noqa: BLE001
            pass

        supported_hint = "、".join(sorted(supported))
        with self._config_lock:
            cur_llm_model = self._llm_model
        model_items, host_default_model = _discover_host_llm_models(extra_model=cur_llm_model)
        model_placeholder = (
            f"留空使用主程序默认（当前：{host_default_model}）"
            if host_default_model
            else "留空跟随 MoviePilot 主程序模型，可下拉选择或手动输入"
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
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "enabled", "label": "启用定时淘片"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "notify", "label": "新增订阅后发通知"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "llm_enabled", "label": "启用 AI 跨圈层淘片与终选"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "skip_adult_providers", "label": "跳过成人刮削条目"},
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
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "llm_tools_enabled",
                                            "label": "允许 AI 调用只读工具深查片库与详情",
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
                                        "props": {
                                            "model": "llm_pt_check_enabled",
                                            "label": "终选前查站点可下资源（最多 6 部）",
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
                                        "props": {
                                            "model": "llm_web_search_enabled",
                                            "label": "允许 AI 联网核实新片口碑",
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
                                            "items": _LLM_THINKING_ITEMS,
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
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "cron",
                                            "label": "定时运行周期 (Cron)",
                                            "placeholder": "0 2 * * *",
                                            "hint": "默认每天凌晨 2 点运行",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "daily_limit",
                                            "type": "number",
                                            "label": "每天最多新增订阅数",
                                            "hint": "全服共享额度，建议 1~3 部",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "stale_days",
                                            "type": "number",
                                            "label": "无进展自动撤订天数",
                                            "hint": "0 表示不自动清理，建议 7 天",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "subscribe_username",
                                            "label": "订阅来源标记",
                                            "placeholder": "智能淘片",
                                            "hint": "写入订阅记录的用户名，便于区分",
                                            "persistent-hint": True,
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
                                        "component": "VSelect",
                                        "props": {
                                            "model": "media_server",
                                            "label": "读取哪台媒体服务器",
                                            "items": server_items,
                                            "hint": f"直接复用主程序配置（当前已适配：{supported_hint}）",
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
                                        "component": "VTextField",
                                        "props": {
                                            "model": "excluded_libraries",
                                            "label": "不参与统计的媒体库（逗号分隔）",
                                            "placeholder": "例如：今日推荐,纪录片",
                                            "hint": "仅排除观影统计，仍保留全库去重防止误订",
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
                                        "component": "VTextField",
                                        "props": {
                                            "model": "excluded_users",
                                            "label": "排除的媒体库用户（逗号分隔）",
                                            "placeholder": "例如：kids,test",
                                            "hint": "留空则统计所有启用用户",
                                            "persistent-hint": True,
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
                                    {"component": "VSwitch", "props": {"model": "include_movies", "label": "推荐高分电影"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "include_short_series", "label": "推荐已完结单季短剧"},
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
                                            "model": "max_short_episodes",
                                            "type": "number",
                                            "label": "短剧最大集数",
                                            "hint": "只选单季已完结且不超过此集数的短剧",
                                            "persistent-hint": True,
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
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "include_next_seasons", "label": "追更已看剧集下一季"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "include_sequels", "label": "补全已看电影系列作品"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "include_douban", "label": "补充豆瓣口碑榜"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "include_trending", "label": "补充 TMDB 近期热门"},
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
                                        "component": "VSwitch",
                                        "props": {"model": "include_creators", "label": "补完常看影人代表作"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "include_theatrical", "label": "院线热映补全前作"},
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
                                            "model": "min_rating",
                                            "type": "number",
                                            "step": "0.1",
                                            "label": "最低评分（TMDB / 豆瓣）",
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
                                            "model": "min_votes",
                                            "type": "number",
                                            "label": "最低 TMDB 评分人数",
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
                                            "model": "excluded_genres",
                                            "label": "排除类型（逗号分隔）",
                                            "placeholder": "纪录,真人秀,脱口秀,新闻",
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
                                            "model": "discovery_tag",
                                            "label": "入库推广标签（留空关闭自动打标）",
                                            "placeholder": "智能淘片",
                                            "hint": "淘片入库后自动写入媒体服务器标签，供 Emby.DailyPicks 等推荐插件优先推上「今日推荐 / 为你推荐」",
                                            "persistent-hint": True,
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
                                            "model": "tag_ttl_days",
                                            "type": "number",
                                            "label": "推广标签保留天数",
                                            "hint": "超过此天数自动摘除标签保持媒体库整洁，0 表示不自动摘除",
                                            "persistent-hint": True,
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
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "douban_enabled",
                                            "label": "启用内置豆瓣成员数据源（可选，免 Cookie）",
                                        },
                                    },
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "import_douban_once",
                                            "label": "保存时从豆瓣同步插件导入成员",
                                        },
                                    },
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 8},
                                "content": [
                                    {
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "douban_users",
                                            "rows": 3,
                                            "label": "豆瓣成员清单（每行一条：Emby用户名=豆瓣ID 或直接填豆瓣ID）",
                                            "placeholder": "alice=10000001\nbob=sample_user\n或直接写豆瓣 ID / 主页链接",
                                            "hint": "100% 独立运行；支持与 Emby.DailyPicks 直接互拷文本。填 Emby 用户名可合并去重，不填也能作为独立成员参与淘片",
                                            "persistent-hint": True,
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
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": "媒体服务器与 AI 模型均直接复用 MoviePilot 主程序设置，无需重复填写密钥。内置题材消化率与电影片长软平衡自动生效；开启豆瓣成员数据源后自动按 1~5 星优化口味并避开成员已在站外看过的影片。",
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
            "notify": True,
            "llm_enabled": True,
            "llm_model": "",
            "llm_thinking_level": "auto",
            "llm_tools_enabled": True,
            "llm_pt_check_enabled": True,
            "llm_web_search_enabled": True,
            "skip_adult_providers": True,
            "cron": "0 2 * * *",
            "daily_limit": 2,
            "stale_days": 7,
            "subscribe_username": "智能淘片",
            "discovery_tag": "智能淘片",
            "tag_ttl_days": 14,
            "media_server": "",
            "excluded_libraries": "",
            "excluded_users": "",
            "include_movies": True,
            "include_short_series": True,
            "max_short_episodes": 16,
            "include_next_seasons": True,
            "include_sequels": True,
            "include_douban": True,
            "include_trending": True,
            "include_creators": True,
            "include_theatrical": True,
            "min_rating": 7.5,
            "min_votes": 150,
            "excluded_genres": "纪录,真人秀,脱口秀,新闻",
            "douban_enabled": False,
            "douban_users": "",
            "import_douban_once": False,
        }
        return form, defaults

    @staticmethod
    def _build_stat_card(title: str, value: str, color: str) -> dict:
        """顶部紧凑统计卡片，风格与 MoviePilot 主流卡片插件保持一致。"""
        return {
            "component": "VCol",
            "props": {"cols": 6, "md": 3},
            "content": [
                {
                    "component": "VCard",
                    "props": {"variant": "tonal", "color": color, "class": "pa-2"},
                    "content": [
                        {"component": "VCardSubtitle", "props": {"class": "pb-0"}, "text": title},
                        {"component": "VCardTitle", "props": {"class": "text-h6 pt-1"}, "text": value},
                    ],
                }
            ],
        }

    @staticmethod
    def _format_notify_item_line(item: Dict[str, Any]) -> str:
        """格式化通知消息中的单条推荐：头部展示年份/集数/评分，正文保留自然推荐语，不重复塞系统渠道黑话。"""
        title = str(item.get("display_title") or item.get("title") or "未命名影片").strip()
        meta_parts: List[str] = []
        year = str(item.get("year") or "").strip()
        if year:
            meta_parts.append(year)
        ep_count = item.get("episode_count")
        if str(item.get("media_type") or "").strip().lower() == "tv" and isinstance(ep_count, int) and ep_count > 0:
            meta_parts.append(f"共{ep_count}集")
        douban_rating = item.get("douban_rating")
        rating = item.get("rating")
        if isinstance(douban_rating, (int, float)) and not isinstance(douban_rating, bool) and douban_rating > 0:
            meta_parts.append(f"豆瓣 {douban_rating:.1f}")
        elif isinstance(rating, (int, float)) and not isinstance(rating, bool) and rating > 0:
            meta_parts.append(f"评分 {rating:.1f}")
        header = f"- {title}（{' · '.join(meta_parts)}）" if meta_parts else f"- {title}"
        reason = str(item.get("reason") or item.get("message") or "").strip()
        return f"{header}\n  {reason}" if reason else header

    @staticmethod
    def _build_media_card(item: Dict[str, Any], *, is_preview: bool = False) -> dict:
        """紧凑白底描边影视卡片：内边距海报 + 单行标题 + 精简徽章 + 两行理由 + 底部元信息，高度与海报齐平。"""
        status_meta = {
            "subscribed": ("已订阅", "success"),
            "already_exists": ("已存在", "info"),
            "expired": ("已撤订", "warning"),
            "failed": ("失败", "error"),
        }
        short_channels = {
            "追更已看剧集下一季": "追更下一季",
            "补全已看电影系列": "系列补全",
            "系列作品补全": "系列补全",
            "院线热映补全前作": "院线补前作",
            "院线热映补前作": "院线补前作",
            "常看影人代表作": "常看影人",
            "最爱影人补完": "常看影人",
            "AI 跨圈层发掘": "延伸推荐",
            "成员豆瓣想看": "豆瓣想看",
            "全家豆瓣高星典藏": "全家豆瓣高分",
            "亲友好评安利": "成员好评",
            "猜你喜欢电影": "同类电影",
            "已完结单季短剧": "完结短剧",
            "完结短剧精选": "完结短剧",
            "豆瓣口碑精选": "豆瓣高分",
            "TMDB 近期热门": "近期热门",
            "近期口碑热门": "近期热门",
        }
        title = str(item.get("display_title") or item.get("title") or "未命名影片").strip()
        year = str(item.get("year") or "").strip()
        mtype = str(item.get("media_type") or "movie").strip().lower()
        tmdb_id = parse_tmdb_id(item.get("tmdb_id"))
        poster_url = _build_tmdb_poster_url(str(item.get("poster_url") or ""))
        raw_channel = str(item.get("channel_label") or "").strip()
        channel_short = short_channels.get(raw_channel, raw_channel)
        rating = item.get("rating")
        douban_rating = item.get("douban_rating")
        ep_count = item.get("episode_count")
        genres = [str(g).strip() for g in (item.get("genres") or []) if str(g).strip()]
        reason = str(item.get("reason") or item.get("message") or "").strip()
        time_str = str(item.get("time") or "").strip()
        status = str(item.get("status") or "").strip()
        is_hidden_gem = bool(item.get("is_hidden_gem"))

        # 1. 紧凑单行片名（不把年份挤进标题，避免长片名把年份截成 "(20..."）
        if tmdb_id:
            tmdb_path = "tv" if mtype == "tv" else "movie"
            title_inner: dict = {
                "component": "a",
                "props": {
                    "href": f"https://www.themoviedb.org/{tmdb_path}/{tmdb_id}",
                    "target": "_blank",
                    "rel": "noopener noreferrer",
                    "class": "text-decoration-none",
                    "title": f"{title} ({year})" if year else title,
                },
                "text": title,
            }
        else:
            title_inner = {"component": "span", "props": {"title": title}, "text": title}

        # 2. 严格 2 枚精简徽章，绝不换行挤高卡片
        chips: List[dict] = []
        if not is_preview and status and status != "subscribed":
            st_label, st_color = status_meta.get(status, (status, "secondary"))
            chips.append(
                {
                    "component": "VChip",
                    "props": {"size": "x-small", "variant": "tonal", "color": st_color},
                    "text": st_label,
                }
            )
        else:
            if mtype == "tv" and ep_count:
                first_chip = f"剧集·{ep_count}集"
            elif year:
                first_chip = f"{'剧集' if mtype == 'tv' else '电影'}·{year}"
            else:
                first_chip = "剧集" if mtype == "tv" else "电影"
            chips.append(
                {
                    "component": "VChip",
                    "props": {"size": "x-small", "variant": "tonal", "color": "info"},
                    "text": first_chip,
                }
            )

        if rating:
            score_text = f"豆瓣 {douban_rating}" if douban_rating else f"评分 {rating}"
            chips.append(
                {
                    "component": "VChip",
                    "props": {"size": "x-small", "variant": "tonal", "color": "success"},
                    "text": score_text,
                }
            )
        elif channel_short:
            chips.append(
                {
                    "component": "VChip",
                    "props": {"size": "x-small", "variant": "tonal", "color": "success"},
                    "text": channel_short,
                }
            )

        body_items: List[dict] = [
            {
                "component": "div",
                "props": {"class": "text-subtitle-2 font-weight-bold text-truncate mb-1"},
                "content": [title_inner],
            },
            {
                "component": "div",
                "props": {"class": "d-flex flex-nowrap ga-1 mb-2 overflow-hidden"},
                "content": chips,
            },
        ]
        if reason:
            body_items.append(
                {
                    "component": "div",
                    "props": {
                        "class": "text-caption text-medium-emphasis mb-1",
                        "title": reason,
                        "style": "display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;line-height:1.4;",
                    },
                    "text": reason,
                }
            )

        # 底部单行轻信息（控制长度，避免截断日期）
        footer_parts: List[str] = []
        if channel_short:
            footer_parts.append(channel_short)
        if is_preview:
            if is_hidden_gem:
                footer_parts.append("遗珠")
            elif genres:
                footer_parts.append("/".join(genres[:2]))
        else:
            if time_str:
                # 2026-12-19 18:26:28 -> 12-19 18:26
                short_ts = time_str[5:16] if len(time_str) >= 16 else time_str
                footer_parts.append(short_ts)
        if footer_parts:
            body_items.append(
                {
                    "component": "div",
                    "props": {"class": "text-caption text-disabled text-truncate mt-auto"},
                    "text": " · ".join(footer_parts),
                }
            )

        # 左侧圆角海报（在 pa-3 内边距容器内与文字区齐平）
        if poster_url:
            poster_node: dict = {
                "component": "VImg",
                "props": {
                    "src": poster_url,
                    "height": 120,
                    "width": 80,
                    "aspect-ratio": "2/3",
                    "class": "rounded flex-shrink-0",
                    "cover": True,
                },
            }
        else:
            poster_node = {
                "component": "div",
                "props": {
                    "class": "d-flex align-center justify-center rounded bg-grey-lighten-3 text-caption text-medium-emphasis flex-shrink-0",
                    "style": "width: 80px; height: 120px;",
                },
                "content": [
                    {
                        "component": "VIcon",
                        "props": {"size": "28", "color": "medium-emphasis"},
                        "text": "mdi-television-classic" if mtype == "tv" else "mdi-movie-open-outline",
                    }
                ],
            }

        return {
            "component": "VCard",
            "props": {"variant": "outlined", "class": "h-100"},
            "content": [
                {
                    "component": "div",
                    "props": {"class": "d-flex flex-nowrap ga-3 pa-3 h-100"},
                    "content": [
                        poster_node,
                        {
                            "component": "div",
                            "props": {"class": "min-w-0 flex-grow-1 d-flex flex-column"},
                            "content": body_items,
                        },
                    ],
                }
            ],
        }

    def get_page(self) -> List[dict]:
        """返回插件详情页：顶部统计卡片、轻量操作栏、无嵌套白底影视卡片网格。"""
        plugin_id = self.__class__.__name__
        history: List[Dict[str, Any]] = list(self.get_data("history") or [])
        preview: Dict[str, Any] = dict(self.get_data("last_preview") or {})
        last_status: Dict[str, Any] = dict(self.get_data("last_status") or {})
        ignored_keys: List[str] = list(self.get_data("ignored_keys") or [])
        tag_ledger: List[Dict[str, Any]] = list(self.get_data("tag_ledger") or [])
        today_str = datetime.now(_resolve_host_tz()).strftime("%Y-%m-%d")
        today_count = count_today_subscribed(history, today_str)
        subscribed_total = sum(1 for h in history if str(h.get("status") or "") == "subscribed")
        preview_items = preview.get("items") or []

        pages: List[dict] = []

        # 1. 顶部 4 格统计卡片（参照猫眼榜单订阅等主流卡片插件）
        pages.append(
            {
                "component": "VRow",
                "props": {"class": "mb-3"},
                "content": [
                    self._build_stat_card("今日已订阅", f"{today_count} / {self._daily_limit}", "primary"),
                    self._build_stat_card("累计淘片", f"{subscribed_total} 部", "warning"),
                    self._build_stat_card("推荐曝光中", f"{len(tag_ledger)} 部", "info"),
                    self._build_stat_card(
                        "最新预览" if preview_items else "不再推荐",
                        f"{min(4, len(preview_items))} 部" if preview_items else f"{len(ignored_keys)} 部",
                        "success",
                    ),
                ],
            }
        )

        # 2. 状态提示条：仅在出错/警告时高亮 VAlert
        if last_status.get("message"):
            alert_type = str(last_status.get("level") or "info")
            if alert_type in ("warning", "error"):
                pages.append(
                    {
                        "component": "VAlert",
                        "props": {
                            "type": alert_type,
                            "variant": "tonal",
                            "density": "compact",
                            "class": "mb-3",
                            "text": f"[{last_status.get('time', '')}] {last_status.get('message', '')}",
                        },
                    }
                )

        # 紧凑操作按钮组（统一单色主次 + rounded-lg，直接融入首个区块标题行右侧，不单独占行）
        action_btns: List[dict] = []
        if not self._douban_users:
            action_btns.append(
                {
                    "component": "VBtn",
                    "props": {
                        "variant": "text",
                        "size": "x-small",
                        "rounded": "lg",
                        "color": "medium-emphasis",
                        "prepend-icon": "mdi-account-arrow-down-outline",
                    },
                    "text": "导入豆瓣成员",
                    "events": {
                        "click": {
                            "api": f"plugin/{plugin_id}/import_douban_users",
                            "method": "post",
                        }
                    },
                }
            )
        if ignored_keys:
            action_btns.append(
                {
                    "component": "VBtn",
                    "props": {
                        "variant": "text",
                        "size": "x-small",
                        "rounded": "lg",
                        "color": "medium-emphasis",
                        "prepend-icon": "mdi-restore",
                    },
                    "text": f"恢复忽略 ({len(ignored_keys)})",
                    "events": {
                        "click": {
                            "api": f"plugin/{plugin_id}/reset_ignored",
                            "method": "post",
                        }
                    },
                }
            )
        action_btns.extend(
            [
                {
                    "component": "VBtn",
                    "props": {
                        "variant": "outlined",
                        "size": "small",
                        "rounded": "lg",
                        "prepend-icon": "mdi-eye-outline",
                    },
                    "text": "预览推荐",
                    "events": {
                        "click": {
                            "api": f"plugin/{plugin_id}/dry_run",
                            "method": "post",
                        }
                    },
                },
                {
                    "component": "VBtn",
                    "props": {
                        "color": "primary",
                        "variant": "flat",
                        "size": "small",
                        "rounded": "lg",
                        "prepend-icon": "mdi-play",
                    },
                    "text": "立即淘片",
                    "events": {
                        "click": {
                            "api": f"plugin/{plugin_id}/run_now",
                            "method": "post",
                        }
                    },
                },
            ]
        )

        actions_placed = False

        # 3. 最近一次试跑预览（操作按钮直接放在标题行右侧，清空预览就近归位）
        if preview.get("time"):
            preview_cards = [self._build_media_card(it, is_preview=True) for it in preview_items[:4]]
            prev_ts = str(preview.get("time") or "")
            short_prev_ts = prev_ts[5:16] if len(prev_ts) >= 16 else prev_ts
            preview_right = [
                {
                    "component": "VBtn",
                    "props": {
                        "variant": "text",
                        "size": "x-small",
                        "rounded": "lg",
                        "color": "medium-emphasis",
                        "prepend-icon": "mdi-broom",
                    },
                    "text": "清空预览",
                    "events": {
                        "click": {
                            "api": f"plugin/{plugin_id}/clear_history",
                            "method": "post",
                        }
                    },
                },
                *action_btns,
            ]
            actions_placed = True
            preview_left_text = f"推荐预览 · {short_prev_ts}"
            raw_clusters = preview.get("taste_clusters")
            taste_clusters_preview = (
                [str(x).strip() for x in raw_clusters if str(x).strip()] if isinstance(raw_clusters, list) else []
            )
            if taste_clusters_preview:
                preview_left_text += f" · AI画像：{' / '.join(taste_clusters_preview[:4])}"
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "d-flex flex-wrap justify-space-between align-center ga-2 mb-2"},
                    "content": [
                        {
                            "component": "div",
                            "props": {"class": "text-body-2 font-weight-medium text-medium-emphasis"},
                            "text": preview_left_text,
                        },
                        {
                            "component": "div",
                            "props": {"class": "d-flex flex-wrap align-center ga-2"},
                            "content": preview_right,
                        },
                    ],
                }
            )
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "grid gap-3 grid-info-card mb-4"},
                    "content": preview_cards,
                }
                if preview_cards
                else {
                    "component": "div",
                    "props": {"class": "text-body-2 text-medium-emphasis text-center pa-4 mb-4"},
                    "text": "本次预览没有筛出可推荐的新片。",
                }
            )

        # 4. 淘片订阅记录（若无预览，操作按钮直接融入本区块标题行右侧）
        recent_history = history[:48]
        if not recent_history:
            if not actions_placed:
                pages.append(
                    {
                        "component": "div",
                        "props": {"class": "d-flex flex-wrap justify-space-between align-center ga-2 mb-2"},
                        "content": [
                            {
                                "component": "div",
                                "props": {"class": "text-body-2 font-weight-medium text-medium-emphasis"},
                                "text": "淘片订阅记录",
                            },
                            {
                                "component": "div",
                                "props": {"class": "d-flex flex-wrap align-center ga-2"},
                                "content": action_btns,
                            },
                        ],
                    }
                )
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-center pa-6 text-body-2 text-medium-emphasis"},
                    "text": "暂无淘片订阅记录",
                }
            )
        elif len(recent_history) <= 8:
            history_cards = [self._build_media_card(it, is_preview=False) for it in recent_history]
            right_node: dict = (
                {
                    "component": "div",
                    "props": {"class": "d-flex flex-wrap align-center ga-2"},
                    "content": action_btns,
                }
                if not actions_placed
                else {
                    "component": "span",
                    "props": {"class": "text-caption text-medium-emphasis"},
                    "text": f"共 {len(history_cards)} 条",
                }
            )
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "d-flex flex-wrap justify-space-between align-center ga-2 mb-2"},
                    "content": [
                        {
                            "component": "div",
                            "props": {"class": "text-body-2 font-weight-medium text-medium-emphasis"},
                            "text": f"淘片订阅记录 · {len(history_cards)} 条" if not actions_placed else "淘片订阅记录",
                        },
                        right_node,
                    ],
                }
            )
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "grid gap-3 grid-info-card"},
                    "content": history_cards,
                }
            )
        else:
            if not actions_placed:
                pages.append(
                    {
                        "component": "div",
                        "props": {"class": "d-flex flex-wrap justify-space-between align-center ga-2 mb-2"},
                        "content": [
                            {
                                "component": "div",
                                "props": {"class": "text-body-2 font-weight-medium text-medium-emphasis"},
                                "text": f"淘片订阅记录 · {len(recent_history)} 条",
                            },
                            {
                                "component": "div",
                                "props": {"class": "d-flex flex-wrap align-center ga-2"},
                                "content": action_btns,
                            },
                        ],
                    }
                )
            page_size = 8
            chunks = [recent_history[i : i + page_size] for i in range(0, len(recent_history), page_size)]
            window_items = []
            for p_idx, chunk in enumerate(chunks, start=1):
                window_items.append(
                    {
                        "component": "VWindowItem",
                        "content": [
                            {
                                "component": "div",
                                "props": {
                                    "class": "d-flex justify-space-between align-center mb-2 text-caption text-medium-emphasis"
                                },
                                "content": [
                                    {"component": "span", "text": f"第 {p_idx} / {len(chunks)} 页"},
                                    {"component": "span", "text": f"本页 {len(chunk)} 条"},
                                ],
                            },
                            {
                                "component": "div",
                                "props": {"class": "grid gap-3 grid-info-card"},
                                "content": [self._build_media_card(it, is_preview=False) for it in chunk],
                            },
                        ],
                    }
                )
            pages.append(
                {
                    "component": "VWindow",
                    "props": {"show-arrows": "hover"},
                    "content": window_items,
                }
            )

        return pages
