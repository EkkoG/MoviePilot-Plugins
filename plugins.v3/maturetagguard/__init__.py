"""MoviePilot v3 插件：限制级标签守护（新片入库触发 + 每日兜底巡检 + 宿主大模型精准打标）。"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import threading
import time
from typing import Any, Coroutine, Dict, List, Optional, Sequence, Set, Tuple, TypeVar
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from fastapi import Body, Depends, HTTPException, Request, Response, status
import requests

from app.schemas.types import EventType, MessageType
from app.sdk.config import settings
from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase
from app.sdk.services import MediaServerHelper

from .classifier import (
    DEFAULT_EROTIC_TAG,
    DEFAULT_GORE_TAG,
    ClassifyResult,
    GuardConfig,
    MediaItemBrief,
    TmdbEnrichment,
    build_classification_prompt,
    build_compact_prompt_item,
    build_deep_verify_prompt,
    fetch_tmdb_enrichment,
    filter_unreviewed_items,
    has_mature_risk_signals,
    make_item_key,
    normalize_import_ledger_entry,
    normalize_media_type,
    parse_classification_response,
    parse_deep_verify_response,
    parse_item_key,
    parse_tmdb_id,
    sanitize_secret_text,
    should_apply_tags,
)
from .emby_tagger import EmbyGuardError, EmbyItemNotFoundError, EmbyTagClient

_T = TypeVar("_T")

_TRIGGER_LABELS = {
    "manual": "手动巡检",
    "schedule": "定时巡检",
    "transfer": "入库审核",
    "manual_preview": "试跑预览",
}

_MAX_IMPORT_RECORDS = 10000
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


def _split_csv(text: Any) -> Tuple[str, ...]:
    if not text:
        return ()
    if isinstance(text, (list, tuple, set)):
        return tuple(str(x).strip() for x in text if str(x).strip())
    raw = str(text).replace("，", ",").replace("\n", ",")
    return tuple(part.strip() for part in raw.split(",") if part.strip())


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


def _now_ts() -> float:
    return datetime.now(timezone.utc).timestamp()


def _import_host_security():
    """优先从 MoviePilot v3 公共 SDK 门面导入安全校验依赖。"""
    try:
        from app.sdk.security import verify_token

        return verify_token
    except Exception:
        from app.adapters.web.security.access import verify_token

        return verify_token


def _require_admin_api_access(request: Request, response: Response) -> Any:
    """写操作与敏感操作统一强校验管理员身份（仅允许 Bearer JWT / X-API-KEY 且 super_user=True）。"""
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
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="仅管理员可执行限制级标签管理操作")
    return payload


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


def _resolve_tmdb_proxies() -> Optional[Dict[str, str]]:
    """读取 MoviePilot 配置的代理设置（settings.PROXY / PROXY_HOST）供外网 TMDB/检索请求复用。"""
    raw = getattr(settings, "PROXY", None)
    if isinstance(raw, dict):
        cleaned = {str(k): str(v).strip() for k, v in raw.items() if str(v or "").strip()}
        if cleaned:
            return cleaned
    elif isinstance(raw, str) and raw.strip():
        p = raw.strip()
        return {"http": p, "https": p}
    proxy_host = str(getattr(settings, "PROXY_HOST", "") or "").strip()
    if proxy_host:
        return {"http": proxy_host, "https": proxy_host}
    return None


class MatureTagGuard(_PluginBase):
    plugin_name = "限制级标签守护"
    plugin_desc = (
        "监听新片入库并每日兜底巡检，结合 TMDB 关键词、多地区分级与宿主大模型按自定义尺度自动写入 Emby "
        "情色/血腥限制级标签，仅锁 Tags 单字段并支持白名单防重标。"
    )
    plugin_icon = "Emby_A.png"
    plugin_version = "1.2.0"
    plugin_author = "EkkoG"
    author_url = "https://github.com/EkkoG/MoviePilot-Plugins"
    plugin_config_prefix = "maturetagguard_"
    plugin_order = 25
    auth_level = 2

    def __init__(self) -> None:
        super().__init__()
        self._config_lock = threading.RLock()
        self._data_lock = threading.RLock()
        self._run_lock = threading.Lock()
        self._stop_event = threading.Event()

        self._enabled: bool = False
        self._cron: str = "0 4 * * *"
        self._media_server: str = ""
        self._erotic_tag: str = DEFAULT_EROTIC_TAG
        self._gore_tag: str = DEFAULT_GORE_TAG
        self._include_borderline: bool = False
        self._lock_tags_field: bool = True
        self._notify: bool = True
        self._notify_borderline: bool = False
        self._transfer_delay_seconds: int = 90
        self._batch_size: int = 8
        self._max_items_per_run: int = 100
        self._excluded_libraries: str = ""
        self._custom_benchmark_note: str = ""
        self._llm_model: str = ""
        self._llm_thinking_level: str = "auto"
        self._enable_deep_verify: bool = True
        self._enable_web_search: bool = True
        self._last_batch_unverified_keys: Set[str] = set()

    def init_plugin(self, config: Optional[dict] = None) -> None:
        self._stop_event.clear()
        if not config:
            return
        with self._config_lock:
            self._enabled = bool(config.get("enabled", False))
            self._cron = str(config.get("cron") or "0 4 * * *").strip() or "0 4 * * *"
            self._media_server = str(config.get("media_server") or "").strip()
            self._erotic_tag = str(config.get("erotic_tag") or DEFAULT_EROTIC_TAG).strip() or DEFAULT_EROTIC_TAG
            self._gore_tag = str(config.get("gore_tag") or DEFAULT_GORE_TAG).strip() or DEFAULT_GORE_TAG
            self._include_borderline = bool(config.get("include_borderline", False))
            self._lock_tags_field = bool(config.get("lock_tags_field", True))
            self._notify = bool(config.get("notify", True))
            self._notify_borderline = bool(config.get("notify_borderline", False))
            self._transfer_delay_seconds = _safe_int(config.get("transfer_delay_seconds"), 90, 0, 1800)
            self._batch_size = _safe_int(config.get("batch_size"), 8, 1, 30)
            self._max_items_per_run = _safe_int(config.get("max_items_per_run"), 100, 10, 300)
            self._excluded_libraries = str(config.get("excluded_libraries") or "").strip()
            self._custom_benchmark_note = str(config.get("custom_benchmark_note") or "").strip()
            self._llm_model = _normalize_llm_model(config.get("llm_model"))
            self._llm_thinking_level = _normalize_thinking_level(config.get("llm_thinking_level"))
            self._enable_deep_verify = bool(config.get("enable_deep_verify", True))
            self._enable_web_search = bool(config.get("enable_web_search", True))

    def _snapshot_config(self) -> GuardConfig:
        with self._config_lock:
            return GuardConfig(
                enabled=self._enabled,
                media_server=self._media_server,
                erotic_tag=self._erotic_tag,
                gore_tag=self._gore_tag,
                include_borderline=self._include_borderline,
                lock_tags_field=self._lock_tags_field,
                notify=self._notify,
                notify_borderline=self._notify_borderline,
                transfer_delay_seconds=self._transfer_delay_seconds,
                batch_size=self._batch_size,
                max_items_per_run=self._max_items_per_run,
                excluded_libraries=_split_csv(self._excluded_libraries),
                custom_benchmark_note=self._custom_benchmark_note,
                llm_model=self._llm_model,
                llm_thinking_level=self._llm_thinking_level,
                enable_deep_verify=self._enable_deep_verify,
                enable_web_search=self._enable_web_search,
            )

    def get_state(self) -> bool:
        with self._config_lock:
            return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def stop_service(self) -> None:
        self._stop_event.set()

    # ------------------------------------------------------------------
    # 数据读写辅助（线程安全，绝不清空历史台账）
    # ------------------------------------------------------------------

    def _load_ledger(self) -> Dict[str, Dict[str, Any]]:
        raw = self.get_data("ledger")
        return dict(raw) if isinstance(raw, dict) else {}

    def _load_whitelist(self) -> List[str]:
        raw = self.get_data("whitelist")
        if not isinstance(raw, list):
            return []
        out: List[str] = []
        for x in raw:
            s = str(x or "").strip()
            if s and s not in out:
                out.append(s)
        return out

    def _load_blacklist(self) -> Dict[str, Dict[str, Any]]:
        raw = self.get_data("blacklist")
        return dict(raw) if isinstance(raw, dict) else {}

    def _load_pending_queue(self) -> List[Dict[str, Any]]:
        raw = self.get_data("pending_queue")
        return list(raw) if isinstance(raw, list) else []

    def _set_last_status(self, level: str, message: str) -> None:
        with self._data_lock:
            self.save_data(
                "last_status",
                {"time": _now_str(), "level": level, "message": str(message or "").strip()},
            )

    # ------------------------------------------------------------------
    # 宿主服务复用（Emby + LLMHelper + TMDB）
    # ------------------------------------------------------------------

    def _create_emby_client(self, server_name: str = "") -> Tuple[EmbyTagClient, str]:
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
        return EmbyTagClient(host=host, apikey=apikey, timeout=20), selected_name

    @staticmethod
    async def _invoke_host_llm(
        sys_prompt: str,
        user_prompt: str,
        timeout: float = 90.0,
        *,
        model: Optional[str] = None,
        thinking_level: str = "auto",
    ) -> str:
        from app.agent.llm.helper import LLMHelper

        # 必须显式传 thinking_level（默认 auto）且不硬编码 temperature，兼容推理模型与代理网关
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
    def _search_parents_guide_web(item: MediaItemBrief) -> List[Dict[str, str]]:
        """联网检索单部作品的家长分级指南摘录（只读、异常安全、绝不阻塞主流程）。"""
        base_title = (item.original_title or item.title or "").strip()
        if not base_title:
            return []
        yr = str(item.year) if item.year else ""
        query = f"{base_title} {yr} IMDb parents guide nudity violence".strip()
        try:
            from ddgs import DDGS

            proxies = _resolve_tmdb_proxies() or {}
            proxy_url = proxies.get("https") or proxies.get("http") or None
            ddgs_kwargs: Dict[str, Any] = {"timeout": 10}
            if proxy_url:
                ddgs_kwargs["proxy"] = proxy_url
            with DDGS(**ddgs_kwargs) as ddgs:
                rows = list(ddgs.text(query, max_results=4, backend="auto") or [])
            out: List[Dict[str, str]] = []
            for row in rows[:4]:
                if not isinstance(row, dict):
                    continue
                t = " ".join(
                    "".join(" " if ord(ch) < 32 or ord(ch) == 127 else ch for ch in str(row.get("title") or "")).split()
                )[:100]
                s = " ".join(
                    "".join(
                        " " if ord(ch) < 32 or ord(ch) == 127 else ch
                        for ch in str(row.get("body") or row.get("snippet") or "")
                    ).split()
                )[:260]
                if t or s:
                    out.append({"title": t, "snippet": s})
            return out
        except Exception:  # noqa: BLE001
            return []

    def _deep_verify_item(
        self,
        item: MediaItemBrief,
        enrichment: Optional[TmdbEnrichment],
        initial_verdict: Optional[ClassifyResult],
        cfg: GuardConfig,
    ) -> Tuple[Optional[ClassifyResult], bool]:
        """对单部边界项或高风险信号未打标项执行单部独立大模型二次深审。"""
        if self._stop_event.is_set():
            raise InterruptedError("收到停止信号，中止二次深审")
        web_snippets: List[Dict[str, str]] = (
            self._search_parents_guide_web(item) if cfg.enable_web_search else []
        )
        if self._stop_event.is_set():
            raise InterruptedError("收到停止信号，中止二次深审")
        deep_payload = build_compact_prompt_item(item, enrichment, deep=True)
        sys_p, user_p = build_deep_verify_prompt(
            deep_payload,
            initial_verdict=initial_verdict,
            web_snippets=web_snippets,
            erotic_tag=cfg.erotic_tag,
            gore_tag=cfg.gore_tag,
            custom_note=cfg.custom_benchmark_note,
        )
        raw_reply = _run_coro_sync(
            self._invoke_host_llm(
                sys_p,
                user_p,
                timeout=90.0,
                model=cfg.llm_model or None,
                thinking_level=cfg.llm_thinking_level,
            ),
            timeout=100.0,
        )
        return parse_deep_verify_response(
            raw_reply,
            item_key=item.item_key,
            erotic_tag=cfg.erotic_tag,
            gore_tag=cfg.gore_tag,
        )

    def _classify_batch(
        self,
        items: Sequence[MediaItemBrief],
        cfg: GuardConfig,
    ) -> List[ClassifyResult]:
        self._last_batch_unverified_keys = set()
        if not items:
            return []
        tmdb_key = str(getattr(settings, "TMDB_API_KEY", "") or "").strip()
        llm_key = str(_get_host_llm_setting("LLM_API_KEY", "") or "").strip()
        tmdb_domain = str(getattr(settings, "TMDB_API_DOMAIN", "api.themoviedb.org") or "api.themoviedb.org").strip()

        payloads: List[Dict[str, Any]] = []
        valid_keys: List[str] = []
        enrichments_by_key: Dict[str, Optional[TmdbEnrichment]] = {}
        tmdb_session: Optional[requests.Session] = None
        if tmdb_key:
            tmdb_session = requests.Session()
            proxies = _resolve_tmdb_proxies()
            if proxies:
                tmdb_session.proxies.update(proxies)
        try:
            for it in items:
                if self._stop_event.is_set():
                    raise InterruptedError("收到停止信号，中止批次审核")
                enrichment = None
                if tmdb_key and it.tmdb_id and tmdb_session is not None:
                    enrichment = fetch_tmdb_enrichment(
                        it.media_type,
                        it.tmdb_id,
                        api_key=tmdb_key,
                        api_domain=tmdb_domain,
                        session=tmdb_session,
                    )
                enrichments_by_key[it.item_key] = enrichment
                payloads.append(build_compact_prompt_item(it, enrichment))
                valid_keys.append(it.item_key)
        finally:
            if tmdb_session is not None:
                try:
                    tmdb_session.close()
                except Exception:  # noqa: BLE001
                    pass

        sys_prompt, user_prompt = build_classification_prompt(
            payloads,
            erotic_tag=cfg.erotic_tag,
            gore_tag=cfg.gore_tag,
            custom_note=cfg.custom_benchmark_note,
        )
        raw_reply = _run_coro_sync(
            self._invoke_host_llm(
                sys_prompt,
                user_prompt,
                timeout=90.0,
                model=cfg.llm_model or None,
                thinking_level=cfg.llm_thinking_level,
            ),
            timeout=100.0,
        )
        pass1_results = parse_classification_response(
            raw_reply,
            valid_keys=valid_keys,
            erotic_tag=cfg.erotic_tag,
            gore_tag=cfg.gore_tag,
        )

        if not cfg.enable_deep_verify:
            return pass1_results

        res_by_key: Dict[str, ClassifyResult] = {r.item_key: r for r in pass1_results}
        unverified_high_risk: Set[str] = set()
        deep_errors = 0
        for it in items:
            if self._stop_event.is_set():
                raise InterruptedError("收到停止信号，中止二次深审")
            k = it.item_key
            cur = res_by_key.get(k)
            enr = enrichments_by_key.get(k)
            is_high_risk_missed = cur is None and has_mature_risk_signals(it, enr)
            needs_deep = (cur is not None and cur.confidence == "borderline") or is_high_risk_missed
            if not needs_deep:
                continue
            if deep_errors >= 2:
                # 二次深审已因连续异常暂停：高风险未打标片绝不永久落账为 clean，留待下次重试
                if is_high_risk_missed:
                    unverified_high_risk.add(k)
                continue
            try:
                deep_res, parsed_ok = self._deep_verify_item(it, enr, cur, cfg)
                if parsed_ok:
                    deep_errors = 0
                    if deep_res is not None:
                        res_by_key[k] = deep_res
                    else:
                        res_by_key.pop(k, None)
                else:
                    deep_errors += 1
                    logger.warning(f"[MatureTagGuard] 单部二次深审返回无法解析，暂不落账放行 ({it.title})")
                    if is_high_risk_missed:
                        unverified_high_risk.add(k)
            except InterruptedError:
                raise
            except Exception as exc:  # noqa: BLE001
                deep_errors += 1
                safe_err = sanitize_secret_text(str(exc), [tmdb_key, llm_key])
                logger.warning(f"[MatureTagGuard] 单部二次深审失败，保留初审或延后复核 ({it.title}): {safe_err}")
                if is_high_risk_missed:
                    unverified_high_risk.add(k)

        self._last_batch_unverified_keys = unverified_high_risk
        return [res_by_key[it.item_key] for it in items if it.item_key in res_by_key]

    # ------------------------------------------------------------------
    # 入库事件监听 + 定时兜底巡检
    # ------------------------------------------------------------------

    @staticmethod
    def _field_of(obj: Any, key: str) -> Any:
        if obj is None:
            return None
        if isinstance(obj, dict):
            return obj.get(key)
        return getattr(obj, key, None)

    @eventmanager.register(EventType.TransferComplete)
    def handle_transfer_complete(self, event: Event) -> None:
        """监听整理入库事件，登记待审队列（延迟由后台轮询消化，避免阻塞整理流程与并发竞态）。"""
        if not self.get_state() or not event or not event.event_data:
            return
        mediainfo = self._field_of(event.event_data, "mediainfo")
        if mediainfo is None:
            return
        mtype = normalize_media_type(self._field_of(mediainfo, "type"))
        tmdb_id = parse_tmdb_id(self._field_of(mediainfo, "tmdb_id"))
        if not tmdb_id:
            raw_src = self._field_of(mediainfo, "media_source")
            src_str = str(getattr(raw_src, "value", raw_src) or "").strip().lower()
            if src_str in ("themoviedb", "tmdb"):
                tmdb_id = parse_tmdb_id(self._field_of(mediainfo, "media_id"))
        if not mtype or not tmdb_id:
            return

        key = make_item_key(mtype, tmdb_id)
        title = str(self._field_of(mediainfo, "title") or "").strip()
        with self._data_lock:
            ledger = self._load_ledger()
            whitelist = set(self._load_whitelist())
            if key in ledger or key in whitelist:
                return
            queue = self._load_pending_queue()
            if any(str(q.get("key") or "") == key for q in queue):
                return
            queue.append(
                {
                    "key": key,
                    "media_type": mtype,
                    "tmdb_id": tmdb_id,
                    "title": title,
                    "queued_at_ts": _now_ts(),
                    "queued_at": _now_str(),
                    "attempts": 0,
                }
            )
            self.save_data("pending_queue", queue[-200:])
        logger.info(f"[MatureTagGuard] 已登记新入库待审条目: {title or key} ({key})")

    def get_service(self) -> List[Dict[str, Any]]:
        with self._config_lock:
            enabled = self._enabled
            cron_expr = self._cron
        if not enabled:
            return []
        services: List[Dict[str, Any]] = [
            {
                "id": f"{self.__class__.__name__}_queue_worker",
                "name": "限制级标签入库队列审核",
                "trigger": IntervalTrigger(minutes=5, timezone=settings.TZ),
                "func": self.process_pending_queue,
                "kwargs": {},
            }
        ]
        if cron_expr:
            try:
                trigger = CronTrigger.from_crontab(cron_expr, timezone=settings.TZ)
                services.append(
                    {
                        "id": f"{self.__class__.__name__}_daily_scan",
                        "name": "限制级标签每日兜底巡检",
                        "trigger": trigger,
                        "func": self.run_scheduled_scan,
                        "kwargs": {},
                    }
                )
            except Exception as exc:  # noqa: BLE001
                logger.error(f"[MatureTagGuard] 定时表达式无效 ({cron_expr}): {exc}")
        return services

    def run_scheduled_scan(self) -> Dict[str, Any]:
        if not self.get_state():
            return {"success": False, "message": "插件未启用"}
        return self.execute_scan(dry_run=False, trigger="schedule")

    def process_pending_queue(self) -> Dict[str, Any]:
        """消化入库待审队列（仅处理已超过延迟阈值的条目，确保 Emby 与 MediaInfoKeeper 已稳定）。"""
        if not self.get_state() or self._stop_event.is_set():
            return {"success": True, "processed": 0}
        with self._data_lock:
            queue = self._load_pending_queue()
        if not queue:
            return {"success": True, "processed": 0}

        cfg = self._snapshot_config()
        now_ts = _now_ts()
        ready = [q for q in queue if now_ts - float(q.get("queued_at_ts") or 0) >= cfg.transfer_delay_seconds]
        if not ready:
            return {"success": True, "processed": 0}

        if not self._run_lock.acquire(blocking=False):
            return {"success": True, "processed": 0, "message": "已有巡检任务执行中"}

        client: Optional[EmbyTagClient] = None
        try:
            client, _server_name = self._create_emby_client(cfg.media_server)
            found_items: List[MediaItemBrief] = []
            expired_or_invalid_keys: Set[str] = set()
            retry_later: Dict[str, Dict[str, Any]] = {}

            slice_limit = min(cfg.batch_size, cfg.max_items_per_run)
            for q in ready[:slice_limit]:
                if self._stop_event.is_set():
                    break
                key = str(q.get("key") or "")
                mtype = str(q.get("media_type") or "")
                tid = parse_tmdb_id(q.get("tmdb_id"))
                if not key or not mtype or not tid:
                    expired_or_invalid_keys.add(key)
                    continue
                matched = client.find_items_by_tmdb(mtype, tid, excluded_libraries=cfg.excluded_libraries)
                if matched:
                    found_items.extend(matched)
                else:
                    attempts = int(q.get("attempts") or 0) + 1
                    # 等待 Emby 扫库最多 12 次（约 1 小时），超时由每日兜底巡检接管
                    if attempts < 12:
                        q_copy = dict(q)
                        q_copy["attempts"] = attempts
                        retry_later[key] = q_copy
                    else:
                        expired_or_invalid_keys.add(key)

            # Emby 尚未扫入任何匹配条目：仅更新重试次数/超时移出，不覆写 last_status 告警
            if not found_items:
                if expired_or_invalid_keys or retry_later:
                    with self._data_lock:
                        cur_queue = self._load_pending_queue()
                        next_queue: List[Dict[str, Any]] = []
                        for item in cur_queue:
                            k = str(item.get("key") or "")
                            if k in expired_or_invalid_keys:
                                continue
                            if k in retry_later:
                                next_queue.append(retry_later[k])
                            else:
                                next_queue.append(item)
                        self.save_data("pending_queue", next_queue)
                return {"success": True, "processed": 0}

            summary = self._review_and_apply_items(client, found_items, cfg, dry_run=False, trigger="transfer")
            committed_keys = set(summary.get("committed_keys") or [])
            drop_keys = expired_or_invalid_keys | committed_keys

            with self._data_lock:
                cur_queue = self._load_pending_queue()
                next_queue = []
                for item in cur_queue:
                    k = str(item.get("key") or "")
                    if k in drop_keys:
                        continue
                    if k in retry_later:
                        next_queue.append(retry_later[k])
                    else:
                        next_queue.append(item)
                self.save_data("pending_queue", next_queue)
            return summary
        except Exception as exc:  # noqa: BLE001
            safe_msg = sanitize_secret_text(str(exc), [str(getattr(settings, "TMDB_API_KEY", "") or "")])
            logger.error(f"[MatureTagGuard] 处理入库队列失败: {safe_msg}")
            self._set_last_status("error", f"入库队列审核失败：{safe_msg}")
            return {"success": False, "message": safe_msg}
        finally:
            if client is not None:
                client.close()
            self._run_lock.release()

    def execute_scan(self, *, dry_run: bool = False, trigger: str = "manual") -> Dict[str, Any]:
        """扫描 Emby 全库未审条目并执行判别与打标（支持只读试跑预览）。"""
        if not self._run_lock.acquire(blocking=False):
            return {"success": False, "message": "已有巡检任务正在执行，请稍后再试"}

        cfg = self._snapshot_config()
        client: Optional[EmbyTagClient] = None
        try:
            client, server_name = self._create_emby_client(cfg.media_server)
            all_items = client.list_library_items(excluded_libraries=cfg.excluded_libraries)
            summary = self._review_and_apply_items(client, all_items, cfg, dry_run=dry_run, trigger=trigger)
            summary["server"] = server_name
            summary["library_total"] = len(all_items)
            return summary
        except Exception as exc:  # noqa: BLE001
            safe_msg = sanitize_secret_text(str(exc), [str(getattr(settings, "TMDB_API_KEY", "") or "")])
            logger.error(f"[MatureTagGuard] 巡检失败: {safe_msg}")
            self._set_last_status("error", f"巡检失败：{safe_msg}")
            return {"success": False, "message": safe_msg}
        finally:
            if client is not None:
                client.close()
            self._run_lock.release()

    def _review_and_apply_items(
        self,
        client: EmbyTagClient,
        items: Sequence[MediaItemBrief],
        cfg: GuardConfig,
        *,
        dry_run: bool,
        trigger: str,
    ) -> Dict[str, Any]:
        managed_tags = {cfg.erotic_tag, cfg.gore_tag}
        with self._data_lock:
            ledger = self._load_ledger()
            whitelist = set(self._load_whitelist())
            blacklist = self._load_blacklist()

        unreviewed, sync_needed = filter_unreviewed_items(
            items,
            ledger=ledger,
            whitelist=whitelist,
            blacklist=blacklist,
            managed_tags=managed_tags,
        )

        # 已在台账或白名单中的输入条目直接视为已落账（便于队列清理）
        committed_keys: Set[str] = set()
        for it in items:
            if it.item_key and (it.item_key in ledger or it.item_key in whitelist):
                committed_keys.add(it.item_key)

        # 1. 补齐黑名单/已打标条目在 Emby 侧丢失的标签
        repaired_count = 0
        if not dry_run:
            for brief, req_tags in sync_needed:
                if self._stop_event.is_set():
                    break
                try:
                    client.apply_tags_and_lock(
                        brief.emby_id,
                        req_tags,
                        lock_tags_field=cfg.lock_tags_field,
                        verify_delay=1.0,
                        stop_event=self._stop_event,
                    )
                    repaired_count += 1
                    committed_keys.add(brief.item_key)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"[MatureTagGuard] 补写标签失败 {brief.title}: {exc}")

        # 2. 预先按 item_key 聚合多版本条目，避免逐批重复构建
        all_by_key: Dict[str, List[MediaItemBrief]] = {}
        for raw_it in items:
            if raw_it.item_key:
                all_by_key.setdefault(raw_it.item_key, []).append(raw_it)

        to_process = unreviewed[: cfg.max_items_per_run]
        newly_tagged: List[Dict[str, Any]] = []
        newly_borderline: List[Dict[str, Any]] = []
        clean_count = 0
        deferred_unverified_count = 0
        llm_failed = False
        now_s = _now_str()

        batches = [to_process[i : i + cfg.batch_size] for i in range(0, len(to_process), cfg.batch_size)]
        for batch in batches:
            if self._stop_event.is_set():
                break
            self._last_batch_unverified_keys = set()
            try:
                results = self._classify_batch(batch, cfg)
            except InterruptedError:
                break
            except Exception as exc:  # noqa: BLE001
                llm_failed = True
                safe_err = sanitize_secret_text(
                    str(exc),
                    [str(getattr(settings, "TMDB_API_KEY", "") or ""), str(_get_host_llm_setting("LLM_API_KEY", "") or "")],
                )
                logger.error(f"[MatureTagGuard] 宿主大模型调用失败，中止后续批次: {safe_err}")
                self._set_last_status("error", f"大模型调用失败：{safe_err}")
                break

            batch_unverified = set(self._last_batch_unverified_keys)
            res_by_key = {r.item_key: r for r in results}

            # 复检并发人工操作（防止等待大模型期间管理员手动加入白名单/打标被覆盖）
            with self._data_lock:
                live_whitelist = set(self._load_whitelist())
                live_ledger = self._load_ledger()

            batch_ledger_updates: Dict[str, Dict[str, Any]] = {}
            for brief in batch:
                if self._stop_event.is_set():
                    break
                key = brief.item_key
                existing_live = live_ledger.get(key)
                if key in live_whitelist or (
                    isinstance(existing_live, dict) and str(existing_live.get("source") or "") == "manual"
                ):
                    committed_keys.add(key)
                    continue

                verdict = res_by_key.get(key)
                if verdict is not None and should_apply_tags(verdict, include_borderline=cfg.include_borderline):
                    apply_ok = True
                    if not dry_run:
                        for target_it in all_by_key.get(key, [brief]):
                            try:
                                client.apply_tags_and_lock(
                                    target_it.emby_id,
                                    verdict.tags,
                                    lock_tags_field=cfg.lock_tags_field,
                                    verify_delay=1.0,
                                    stop_event=self._stop_event,
                                )
                            except Exception as exc:  # noqa: BLE001
                                apply_ok = False
                                logger.error(f"[MatureTagGuard] 写入 Emby 标签失败 {target_it.title}: {exc}")
                    rec = {
                        "key": key,
                        "emby_id": brief.emby_id,
                        "media_type": brief.media_type,
                        "tmdb_id": brief.tmdb_id,
                        "title": brief.title,
                        "year": brief.year,
                        "official_rating": brief.official_rating,
                        "status": "tagged",
                        "tags": list(verdict.tags),
                        "reason": verdict.reason,
                        "reviewed_at": now_s,
                        "source": "auto",
                    }
                    if apply_ok:
                        newly_tagged.append(rec)
                        if not dry_run:
                            batch_ledger_updates[key] = rec
                            committed_keys.add(key)
                elif verdict is not None and verdict.confidence == "borderline":
                    rec = {
                        "key": key,
                        "emby_id": brief.emby_id,
                        "media_type": brief.media_type,
                        "tmdb_id": brief.tmdb_id,
                        "title": brief.title,
                        "year": brief.year,
                        "official_rating": brief.official_rating,
                        "status": "borderline",
                        "tags": list(verdict.tags),
                        "reason": verdict.reason,
                        "reviewed_at": now_s,
                        "source": "auto",
                    }
                    newly_borderline.append(rec)
                    if not dry_run:
                        batch_ledger_updates[key] = rec
                        committed_keys.add(key)
                elif key in batch_unverified:
                    # 二次深审失败或被跳过的高风险片：绝不落账为 clean，留待下次巡检重试
                    deferred_unverified_count += 1
                    continue
                else:
                    clean_count += 1
                    if not dry_run:
                        batch_ledger_updates[key] = {
                            "key": key,
                            "emby_id": brief.emby_id,
                            "media_type": brief.media_type,
                            "tmdb_id": brief.tmdb_id,
                            "title": brief.title,
                            "year": brief.year,
                            "official_rating": brief.official_rating,
                            "status": "clean",
                            "tags": [],
                            "reason": "",
                            "reviewed_at": now_s,
                            "source": "auto",
                        }
                        committed_keys.add(key)

            if not dry_run and batch_ledger_updates:
                with self._data_lock:
                    cur_ledger = self._load_ledger()
                    cur_wl = set(self._load_whitelist())
                    for k, v in batch_ledger_updates.items():
                        cur_existing = cur_ledger.get(k)
                        if k in cur_wl or (
                            isinstance(cur_existing, dict) and str(cur_existing.get("source") or "") == "manual"
                        ):
                            continue
                        cur_ledger[k] = v
                    self.save_data("ledger", cur_ledger)

        remaining = max(0, len(unreviewed) - len(to_process))
        trigger_cn = _TRIGGER_LABELS.get(trigger, trigger)
        if dry_run:
            with self._data_lock:
                self.save_data(
                    "last_preview",
                    {
                        "time": now_s,
                        "checked": len(to_process),
                        "remaining": remaining,
                        "tagged": newly_tagged,
                        "borderline": newly_borderline,
                        "clean_count": clean_count,
                    },
                )
            msg = (
                f"试跑完成：待审 {len(unreviewed)} 部（本次抽查 {len(to_process)} 部），"
                f"拟打标 {len(newly_tagged)} 部，边界 {len(newly_borderline)} 部，放行 {clean_count} 部。"
            )
            if not llm_failed:
                self._set_last_status("info", msg)
        else:
            if newly_tagged or newly_borderline:
                with self._data_lock:
                    recent = list(self.get_data("recent_events") or [])
                    recent = (newly_tagged + newly_borderline + recent)[:60]
                    self.save_data("recent_events", recent)
            msg = (
                f"{trigger_cn}完成：新审 {len(to_process)} 部，已打标 {len(newly_tagged)} 部，"
                f"边界待核 {len(newly_borderline)} 部，放行 {clean_count} 部"
                + (f"，另有 {deferred_unverified_count} 部高风险片二次深审未完成已留待重试" if deferred_unverified_count else "")
                + (f"，修复失落标签 {repaired_count} 部" if repaired_count else "")
                + (f"，尚余 {remaining} 部待下次继续" if remaining else "")
                + "。"
            )
            if not llm_failed:
                self._set_last_status("warning" if deferred_unverified_count else "info", msg)

            if cfg.notify and (newly_tagged or (cfg.notify_borderline and newly_borderline)):
                self._send_notify(newly_tagged, newly_borderline)

        logger.info(f"[MatureTagGuard] {msg}")
        return {
            "success": not llm_failed,
            "llm_failed": llm_failed,
            "dry_run": dry_run,
            "checked": len(to_process),
            "remaining": remaining,
            "tagged_count": len(newly_tagged),
            "borderline_count": len(newly_borderline),
            "clean_count": clean_count,
            "repaired_count": repaired_count,
            "committed_keys": sorted(committed_keys),
            "message": msg,
        }

    def _send_notify(self, newly_tagged: Sequence[Dict[str, Any]], newly_borderline: Sequence[Dict[str, Any]]) -> None:
        lines: List[str] = []
        if newly_tagged:
            lines.append(f"已自动隐藏（打标）{len(newly_tagged)} 部：")
            for x in newly_tagged[:10]:
                t_str = "/".join(x.get("tags") or [])
                lines.append(f"- {x.get('title')}（{x.get('year') or '-'}）[{t_str}]：{x.get('reason') or '命中限制级'}")
            if len(newly_tagged) > 10:
                lines.append(f"…其余 {len(newly_tagged) - 10} 部请在插件详情页查看")
        if newly_borderline:
            lines.append(f"边界待确认 {len(newly_borderline)} 部（默认放行）：")
            for x in newly_borderline[:6]:
                lines.append(f"- {x.get('title')}（{x.get('year') or '-'}）：{x.get('reason') or '建议人工复核'}")
        try:
            self.post_message(
                mtype=MessageType.Plugin,
                title="限制级标签守护通知",
                text="\n".join(lines),
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[MatureTagGuard] 发送通知失败: {exc}")

    # ------------------------------------------------------------------
    # 人工白名单 / 手动补标 / 存量台账导入 API（统一强校验管理员身份）
    # ------------------------------------------------------------------

    def get_api(self) -> List[Dict[str, Any]]:
        admin_dep = [Depends(_require_admin_api_access)]
        return [
            {
                "path": "/dry_run",
                "endpoint": self.api_dry_run,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "只读试跑预览（仅管理员）",
                "description": "对未审新条目执行判别预览，不写入 Emby 标签也不修改台账",
            },
            {
                "path": "/scan_now",
                "endpoint": self.api_scan_now,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "立即执行增量巡检（仅管理员）",
                "description": "扫描 Emby 新增未审条目并按规则自动打标与锁定 Tags",
            },
            {
                "path": "/mark_item",
                "endpoint": self.api_mark_item,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "人工放行白名单或手动打标（仅管理员）",
                "description": "兼容 JSON Body 与 Query 参数，支持加入白名单（自动撤标）、移出白名单或手动补标",
            },
            {
                "path": "/import_ledger",
                "endpoint": self.api_import_ledger,
                "allow_anonymous": True,
                "dependencies": admin_dep,
                "methods": ["POST"],
                "summary": "导入存量审核台账（仅管理员）",
                "description": "幂等导入存量台账与白名单，严格校验数据结构且不覆盖已有人工条目",
            },
        ]

    @staticmethod
    def _api_response(success: bool, message: str = "", data: Any = None) -> Dict[str, Any]:
        """返回符合 MoviePilot v3 前端拦截器校验（严格 3 键 success/message/data）的标准响应信封。"""
        return {
            "success": bool(success),
            "message": str(message or ""),
            "data": data,
        }

    def api_dry_run(self) -> Dict[str, Any]:
        res = self.execute_scan(dry_run=True, trigger="manual_preview")
        return self._api_response(bool(res.get("success")), str(res.get("message") or ""), data=res)

    def api_scan_now(self) -> Dict[str, Any]:
        res = self.execute_scan(dry_run=False, trigger="manual")
        return self._api_response(bool(res.get("success")), str(res.get("message") or ""), data=res)

    def api_mark_item(
        self,
        payload: Optional[Dict[str, Any]] = Body(default=None),
        key: str = "",
        action: str = "",
    ) -> Dict[str, Any]:
        """
        同时兼容 MoviePilot PageRender.vue 的 POST JSON Body 与 Query 参数调用。
        action 取值：whitelist / unwhitelist / tag_erotic / tag_gore / tag_both。
        """
        body = payload if isinstance(payload, dict) else {}
        item_key = str(body.get("key") or key or "").strip()
        act = str(body.get("action") or action or "").strip().lower()
        if not item_key or act not in ("whitelist", "unwhitelist", "tag_erotic", "tag_gore", "tag_both"):
            return self._api_response(False, "参数无效")

        with self._data_lock:
            ledger = self._load_ledger()
            rec = dict(ledger.get(item_key) or {})

        # 移出白名单无需访问 Emby，直接清理白名单与台账
        if act == "unwhitelist":
            with self._data_lock:
                cur_wl = [x for x in self._load_whitelist() if x != item_key]
                cur_ledger = self._load_ledger()
                cur_ledger.pop(item_key, None)
                self.save_data("whitelist", cur_wl)
                self.save_data("ledger", cur_ledger)
            return self._api_response(
                True,
                f"已将 {rec.get('title') or item_key} 移出白名单",
                data={"key": item_key, "action": act},
            )

        cfg = self._snapshot_config()
        managed_tags = {cfg.erotic_tag, cfg.gore_tag}

        # 解析 media_type / tmdb_id / 回退 emby_id（兼容仅含 key 的导入条目）
        key_mt, key_tid, key_eid = parse_item_key(item_key)
        mtype = normalize_media_type(rec.get("media_type")) or key_mt
        tid = parse_tmdb_id(rec.get("tmdb_id")) or key_tid
        fallback_eid = str(rec.get("emby_id") or key_eid or "").strip()

        client: Optional[EmbyTagClient] = None
        try:
            client, _ = self._create_emby_client(cfg.media_server)
            live_ids: List[str] = []
            if mtype and tid:
                for brief in client.find_items_by_tmdb(mtype, tid, excluded_libraries=cfg.excluded_libraries):
                    if brief.emby_id not in live_ids:
                        live_ids.append(brief.emby_id)
                        if not rec.get("title"):
                            rec["title"] = brief.title
                        if rec.get("year") is None and brief.year is not None:
                            rec["year"] = brief.year
            emby_ids = live_ids if live_ids else ([fallback_eid] if fallback_eid else [])

            if act == "whitelist":
                for eid in emby_ids:
                    try:
                        client.remove_tags(eid, managed_tags, verify_delay=0.5, stop_event=self._stop_event)
                    except EmbyItemNotFoundError:
                        # 条目已从 Emby 删除，视为无需撤标
                        continue
                with self._data_lock:
                    cur_wl = self._load_whitelist()
                    if item_key not in cur_wl:
                        cur_wl.append(item_key)
                    cur_bl = self._load_blacklist()
                    cur_bl.pop(item_key, None)
                    cur_ledger = self._load_ledger()
                    entry = dict(cur_ledger.get(item_key) or {"key": item_key})
                    entry["key"] = item_key
                    if mtype:
                        entry["media_type"] = mtype
                    if tid:
                        entry["tmdb_id"] = tid
                    if live_ids:
                        entry["emby_id"] = live_ids[0]
                    if rec.get("title") and not entry.get("title"):
                        entry["title"] = rec["title"]
                    if rec.get("year") is not None and entry.get("year") is None:
                        entry["year"] = rec["year"]
                    entry["status"] = "whitelisted"
                    entry["tags"] = []
                    entry["reviewed_at"] = _now_str()
                    entry["source"] = "manual"
                    cur_ledger[item_key] = entry
                    self.save_data("whitelist", cur_wl)
                    self.save_data("blacklist", cur_bl)
                    self.save_data("ledger", cur_ledger)
                return self._api_response(
                    True,
                    f"已将 {rec.get('title') or item_key} 加入白名单并撤除限制级标签",
                    data={"key": item_key, "action": act},
                )

            if act == "tag_erotic":
                tags_to_add = [cfg.erotic_tag]
            elif act == "tag_gore":
                tags_to_add = [cfg.gore_tag]
            else:
                tags_to_add = [cfg.erotic_tag, cfg.gore_tag]

            if not emby_ids:
                return self._api_response(False, "未在 Emby 中定位到该条目")

            applied_any = False
            for eid in emby_ids:
                try:
                    client.apply_tags_and_lock(
                        eid,
                        tags_to_add,
                        lock_tags_field=cfg.lock_tags_field,
                        verify_delay=0.5,
                        stop_event=self._stop_event,
                    )
                    applied_any = True
                except EmbyItemNotFoundError:
                    continue
            if not applied_any:
                return self._api_response(False, "目标条目在 Emby 中已不存在")

            with self._data_lock:
                cur_wl = [x for x in self._load_whitelist() if x != item_key]
                cur_bl = self._load_blacklist()
                cur_bl[item_key] = {
                    "tags": tags_to_add,
                    "title": rec.get("title") or item_key,
                    "updated_at": _now_str(),
                }
                cur_ledger = self._load_ledger()
                entry = dict(cur_ledger.get(item_key) or {"key": item_key})
                entry["key"] = item_key
                if mtype:
                    entry["media_type"] = mtype
                if tid:
                    entry["tmdb_id"] = tid
                if live_ids:
                    entry["emby_id"] = live_ids[0]
                if rec.get("title") and not entry.get("title"):
                    entry["title"] = rec["title"]
                if rec.get("year") is not None and entry.get("year") is None:
                    entry["year"] = rec["year"]
                entry["status"] = "tagged"
                entry["tags"] = tags_to_add
                entry["reviewed_at"] = _now_str()
                entry["source"] = "manual"
                cur_ledger[item_key] = entry
                self.save_data("whitelist", cur_wl)
                self.save_data("blacklist", cur_bl)
                self.save_data("ledger", cur_ledger)
            return self._api_response(
                True,
                f"已为 {rec.get('title') or item_key} 写入标签 {' / '.join(tags_to_add)}",
                data={"key": item_key, "action": act, "tags": tags_to_add},
            )
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc), [])
            logger.error(f"[MatureTagGuard] 手动调整条目失败 ({item_key}, {act}): {safe_err}")
            return self._api_response(False, safe_err)
        finally:
            if client is not None:
                client.close()

    def api_import_ledger(self, payload: Optional[Dict[str, Any]] = Body(default=None)) -> Dict[str, Any]:
        """幂等导入存量台账与白名单：严格校验结构，不覆盖已有人工条目。"""
        if not isinstance(payload, dict):
            return self._api_response(False, "请求体必须为 JSON 对象")
        incoming_ledger = payload.get("ledger")
        incoming_wl = payload.get("whitelist")
        overwrite = bool(payload.get("overwrite", False))

        if incoming_ledger is not None and not isinstance(incoming_ledger, dict):
            return self._api_response(False, "ledger 必须为对象")
        if incoming_wl is not None and not isinstance(incoming_wl, list):
            return self._api_response(False, "whitelist 必须为数组")
        if isinstance(incoming_ledger, dict) and len(incoming_ledger) > _MAX_IMPORT_RECORDS:
            return self._api_response(False, f"单次导入台账不能超过 {_MAX_IMPORT_RECORDS} 条")
        if isinstance(incoming_wl, list) and len(incoming_wl) > _MAX_IMPORT_RECORDS:
            return self._api_response(False, f"单次导入白名单不能超过 {_MAX_IMPORT_RECORDS} 条")

        added_ledger = 0
        skipped_invalid = 0
        added_wl = 0
        with self._data_lock:
            cur_ledger = self._load_ledger()
            cur_wl = self._load_whitelist()
            cur_bl = self._load_blacklist()

            if isinstance(incoming_ledger, dict):
                for k, v in incoming_ledger.items():
                    norm = normalize_import_ledger_entry(str(k or ""), v)
                    if norm is None:
                        skipped_invalid += 1
                        continue
                    key = norm["key"]
                    existing = cur_ledger.get(key)
                    if existing and not overwrite and str(existing.get("source") or "") == "manual":
                        continue
                    if overwrite or key not in cur_ledger:
                        cur_ledger[key] = norm
                        added_ledger += 1

            if isinstance(incoming_wl, list):
                for x in incoming_wl:
                    s = str(x or "").strip()
                    if not s:
                        continue
                    if s not in cur_wl:
                        cur_wl.append(s)
                        added_wl += 1
                    cur_bl.pop(s, None)

            self.save_data("ledger", cur_ledger)
            self.save_data("whitelist", cur_wl)
            self.save_data("blacklist", cur_bl)

        msg = (
            f"导入完成：新增台账 {added_ledger} 条（总计 {len(cur_ledger)} 条），"
            f"新增白名单 {added_wl} 条"
            + (f"，忽略无效条目 {skipped_invalid} 条" if skipped_invalid else "")
            + "。"
        )
        self._set_last_status("info", msg)
        return self._api_response(
            True,
            msg,
            data={
                "added_ledger": added_ledger,
                "skipped_invalid": skipped_invalid,
                "added_whitelist": added_wl,
                "total_ledger": len(cur_ledger),
            },
        )

    # ------------------------------------------------------------------
    # Vuetify 配置表单与详情页（平实中文、零重复密钥、无清空台账按钮）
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
                                "content": [{"component": "VSwitch", "props": {"model": "enabled", "label": "启用限制级守护"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "lock_tags_field", "label": "仅锁定 Tags 单字段"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "notify", "label": "新打标时发通知"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "include_borderline", "label": "边界项也自动打标"}}],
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
                                            "label": "目标 Emby 服务器",
                                            "items": server_items,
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
                                        "props": {"model": "cron", "label": "每日兜底巡检时间（Cron）", "placeholder": "0 4 * * *"},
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
                                            "label": "排除的媒体库（逗号分隔，可留空）",
                                            "placeholder": "如：纪录片,儿童动画",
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
                                    {"component": "VTextField", "props": {"model": "erotic_tag", "label": "情色屏蔽标签名"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VTextField", "props": {"model": "gore_tag", "label": "血腥屏蔽标签名"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "transfer_delay_seconds",
                                            "label": "入库后延迟审核（秒）",
                                            "type": "number",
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
                                        "props": {"model": "batch_size", "label": "单批审核部数（1-30）", "type": "number"},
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
                                            "model": "max_items_per_run",
                                            "label": "单次巡检上限（部）",
                                            "type": "number",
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
                                        "props": {"model": "notify_borderline", "label": "出现边界项也发通知"},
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
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "enable_deep_verify",
                                            "label": "疑难片单部二次深审（降低漏检与边界误判）",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "enable_web_search",
                                            "label": "二次深审时联网查询分级参考",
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
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "custom_benchmark_note",
                                            "label": "自定义尺度补充说明（选填）",
                                            "rows": 2,
                                            "placeholder": "如：热血日漫常规战斗流血（如鬼灭之刃、咒术回战）无需打标",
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
            "cron": "0 4 * * *",
            "media_server": "",
            "erotic_tag": DEFAULT_EROTIC_TAG,
            "gore_tag": DEFAULT_GORE_TAG,
            "include_borderline": False,
            "lock_tags_field": True,
            "notify": True,
            "notify_borderline": False,
            "transfer_delay_seconds": 90,
            "batch_size": 8,
            "max_items_per_run": 100,
            "excluded_libraries": "",
            "llm_model": "",
            "llm_thinking_level": "auto",
            "enable_deep_verify": True,
            "enable_web_search": True,
            "custom_benchmark_note": "",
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
        cfg = self._snapshot_config()
        erotic_names = {cfg.erotic_tag, DEFAULT_EROTIC_TAG}
        with self._data_lock:
            ledger = self._load_ledger()
            whitelist = self._load_whitelist()
            pending = self._load_pending_queue()
            last_status = dict(self.get_data("last_status") or {})
            last_preview = dict(self.get_data("last_preview") or {})

        tagged_items = [v for v in ledger.values() if isinstance(v, dict) and v.get("status") == "tagged"]
        borderline_items = [v for v in ledger.values() if isinstance(v, dict) and v.get("status") == "borderline"]
        clean_count = sum(1 for v in ledger.values() if isinstance(v, dict) and v.get("status") == "clean")
        tagged_items.sort(key=lambda x: str(x.get("reviewed_at") or ""), reverse=True)
        borderline_items.sort(key=lambda x: str(x.get("reviewed_at") or ""), reverse=True)

        pages: List[dict] = [
            {
                "component": "VRow",
                "props": {"class": "mb-3"},
                "content": [
                    self._build_stat_card("已打标隐藏", f"{len(tagged_items)} 部", "error"),
                    self._build_stat_card("已审放行", f"{clean_count} 部", "success"),
                    self._build_stat_card("边界待核", f"{len(borderline_items)} 部", "warning"),
                    self._build_stat_card(
                        "待审队列" if pending else "白名单豁免",
                        f"{len(pending)} 部" if pending else f"{len(whitelist)} 部",
                        "info",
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
                "text": "试跑预览",
                "events": {"click": {"api": f"plugin/{plugin_id}/dry_run", "method": "post"}},
            },
            {
                "component": "VBtn",
                "props": {"variant": "flat", "color": "primary", "size": "small", "rounded": "lg"},
                "text": "立即巡检",
                "events": {"click": {"api": f"plugin/{plugin_id}/scan_now", "method": "post"}},
            },
        ]

        # 区块 1：已打标记录（首行右侧放操作按钮）
        pages.append(
            {
                "component": "div",
                "props": {"class": "d-flex align-center justify-space-between mb-2"},
                "content": [
                    {
                        "component": "div",
                        "props": {"class": "text-subtitle-1 font-weight-bold"},
                        "text": f"已打标保护（共 {len(tagged_items)} 部，展示最近 25 部）",
                    },
                    {"component": "div", "props": {"class": "d-flex ga-2"}, "content": action_btns},
                ],
            }
        )

        # 若有最近试跑预览，展示简洁摘要及拟命中明细
        if last_preview.get("time"):
            p_tagged = last_preview.get("tagged") or []
            p_border = last_preview.get("borderline") or []
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-caption text-medium-emphasis mb-2"},
                    "text": (
                        f"最近试跑（{last_preview.get('time')}）：抽查 {last_preview.get('checked', 0)} 部，"
                        f"拟打标 {len(p_tagged)} 部，边界 {len(p_border)} 部，放行 {last_preview.get('clean_count', 0)} 部"
                    ),
                }
            )
            preview_combined = [
                ("拟打标", item) for item in p_tagged[:8]
            ] + [
                ("边界", item) for item in p_border[:8]
            ]
            if preview_combined:
                p_rows = []
                for label, item in preview_combined:
                    p_rows.append(
                        {
                            "component": "tr",
                            "content": [
                                {"component": "td", "text": label},
                                {"component": "td", "text": f"{item.get('title') or item.get('key')} ({item.get('year') or '-'})"},
                                {"component": "td", "text": " / ".join(item.get("tags") or [])},
                                {"component": "td", "text": str(item.get("reason") or "-")},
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
                                            {"component": "th", "text": "试跑结果"},
                                            {"component": "th", "text": "片名"},
                                            {"component": "th", "text": "拟打标签"},
                                            {"component": "th", "text": "理由"},
                                        ],
                                    }
                                ],
                            },
                            {"component": "tbody", "content": p_rows},
                        ],
                    }
                )

        if tagged_items:
            rows = []
            for x in tagged_items[:25]:
                key = str(x.get("key") or "")
                rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": f"{x.get('title') or key} ({x.get('year') or '-'})"},
                            {"component": "td", "text": " / ".join(x.get("tags") or [])},
                            {"component": "td", "text": str(x.get("reason") or "-")},
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "primary"},
                                        "text": "放行白名单",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/mark_item",
                                                "method": "post",
                                                "params": {"key": key, "action": "whitelist"},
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
                                        {"component": "th", "text": "片名"},
                                        {"component": "th", "text": "标签"},
                                        {"component": "th", "text": "判定理由"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": rows},
                    ],
                }
            )
        else:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-body-2 text-medium-emphasis mb-4"},
                    "text": "暂无已打标记录，可点击右上角「试跑预览」或「立即巡检」开始审核。",
                }
            )

        # 区块 2：边界待核列表（供一键补标或放行）
        if borderline_items:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": f"边界待确认（默认放行，共 {len(borderline_items)} 部，展示最近 20 部）",
                }
            )
            b_rows = []
            for x in borderline_items[:20]:
                key = str(x.get("key") or "")
                x_tags = [str(t).strip() for t in (x.get("tags") or []) if str(t).strip()]
                if len(x_tags) >= 2:
                    tag_act = "tag_both"
                elif x_tags and x_tags[0] in erotic_names:
                    tag_act = "tag_erotic"
                else:
                    tag_act = "tag_gore"
                b_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": f"{x.get('title') or key} ({x.get('year') or '-'})"},
                            {"component": "td", "text": " / ".join(x_tags)},
                            {"component": "td", "text": str(x.get("reason") or "-")},
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "error"},
                                        "text": "补打标签",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/mark_item",
                                                "method": "post",
                                                "params": {"key": key, "action": tag_act},
                                            }
                                        },
                                    },
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "medium-emphasis"},
                                        "text": "永久放行",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/mark_item",
                                                "method": "post",
                                                "params": {"key": key, "action": "whitelist"},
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
                                        {"component": "th", "text": "片名"},
                                        {"component": "th", "text": "建议标签"},
                                        {"component": "th", "text": "说明"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": b_rows},
                    ],
                }
            )

        # 区块 3：白名单列表
        if whitelist:
            pages.append(
                {
                    "component": "div",
                    "props": {"class": "text-subtitle-1 font-weight-bold mb-2"},
                    "text": f"白名单豁免（共 {len(whitelist)} 部）",
                }
            )
            w_rows = []
            for key in whitelist[:30]:
                rec = ledger.get(key) or {}
                w_rows.append(
                    {
                        "component": "tr",
                        "content": [
                            {"component": "td", "text": f"{rec.get('title') or key} ({rec.get('year') or '-'})"},
                            {"component": "td", "text": key},
                            {
                                "component": "td",
                                "content": [
                                    {
                                        "component": "VBtn",
                                        "props": {"variant": "text", "size": "x-small", "color": "medium-emphasis"},
                                        "text": "移出白名单",
                                        "events": {
                                            "click": {
                                                "api": f"plugin/{plugin_id}/mark_item",
                                                "method": "post",
                                                "params": {"key": key, "action": "unwhitelist"},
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
                    "props": {"density": "compact"},
                    "content": [
                        {
                            "component": "thead",
                            "content": [
                                {
                                    "component": "tr",
                                    "content": [
                                        {"component": "th", "text": "片名"},
                                        {"component": "th", "text": "标识"},
                                        {"component": "th", "text": "操作"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": w_rows},
                    ],
                }
            )

        return pages
