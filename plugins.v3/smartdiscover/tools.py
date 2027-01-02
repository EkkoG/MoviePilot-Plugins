"""SmartDiscover v1.5 只读 AI 工具集与有界工具调用循环。

所有工具严格只读，不产生订阅、删除或标签写入副作用；
最终推荐条目仍须通过确定性全库去重、评分、类型排除与完结短剧硬门槛校验。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
import json
import re
import threading
import time
from typing import Any, Callable, Dict, List, Literal, Mapping, Optional, Sequence, Tuple

from .discovery import (
    CHANNEL_LABELS,
    DiscoveryCandidate,
    DiscoveryConfig,
    HouseholdTasteProfile,
    MediaLibrarySnapshot,
    MpDedupIndex,
    extract_detail_imdb_id,
    format_candidate_key,
    is_already_known,
    parse_iso_date,
    parse_tmdb_id,
    resolve_tmdb_genres,
    score_candidate,
    validate_release_and_quality,
)

# 单轮淘片内各外部工具上限（命中缓存不消耗额度，充足配额支持大模型多轮深度查证）
DEFAULT_MAX_SEARCH_CALLS = 18
DEFAULT_MAX_DETAIL_CALLS = 24
DEFAULT_MAX_PERSON_CALLS = 12
DEFAULT_MAX_PT_CHECKS = 12
DEFAULT_MAX_WEB_SEARCHES = 10
DEFAULT_MAX_DISCOVER_CALLS = 12
DEFAULT_MAX_COLLECTION_CALLS = 12
DEFAULT_MAX_DOUBAN_CALLS = 16
DEFAULT_MAX_SIMILAR_CALLS = 12
DEFAULT_MAX_ROUNDS = 10
DEFAULT_MAX_PARALLEL_CALLS_PER_TURN = 6

_TMDB_MOVIE_GENRE_NAME_TO_ID: Dict[str, str] = {
    "动作": "28", "action": "28",
    "冒险": "12", "adventure": "12",
    "动画": "16", "animation": "16", "动漫": "16",
    "喜剧": "35", "comedy": "35",
    "犯罪": "80", "crime": "80",
    "剧情": "18", "drama": "18",
    "家庭": "10751", "family": "10751",
    "奇幻": "14", "fantasy": "14",
    "历史": "36", "history": "36",
    "恐怖": "27", "horror": "27",
    "音乐": "10402", "music": "10402",
    "悬疑": "9648", "mystery": "9648",
    "爱情": "10749", "romance": "10749",
    "科幻": "878", "sci-fi": "878", "science fiction": "878",
    "惊悚": "53", "thriller": "53",
    "战争": "10752", "war": "10752",
    "西部": "37", "western": "37",
    "纪录": "99", "纪录片": "99", "documentary": "99",
}

_TMDB_TV_GENRE_NAME_TO_ID: Dict[str, str] = {
    "动作": "10759", "冒险": "10759", "动作冒险": "10759", "action": "10759", "adventure": "10759",
    "动画": "16", "animation": "16", "动漫": "16",
    "喜剧": "35", "comedy": "35",
    "犯罪": "80", "crime": "80",
    "剧情": "18", "drama": "18",
    "家庭": "10751", "family": "10751",
    "悬疑": "9648", "mystery": "9648",
    "科幻": "10765", "奇幻": "10765", "科幻奇幻": "10765", "sci-fi": "10765", "fantasy": "10765",
    "战争": "10768", "政治": "10768", "战争政治": "10768", "war": "10768",
    "西部": "37", "western": "37",
    "纪录": "99", "纪录片": "99", "documentary": "99",
}

_LANGUAGE_NAME_TO_ISO: Dict[str, str] = {
    "中文": "zh", "华语": "zh", "国语": "zh", "汉语": "zh", "zh": "zh", "cn": "zh",
    "粤语": "cn", "港片": "cn",
    "日语": "ja", "日本": "ja", "日剧": "ja", "ja": "ja", "jp": "ja",
    "韩语": "ko", "韩国": "ko", "韩剧": "ko", "ko": "ko", "kr": "ko",
    "英语": "en", "欧美": "en", "美国": "en", "英国": "en", "en": "en",
    "法语": "fr", "法国": "fr", "fr": "fr",
    "德语": "de", "德国": "de", "de": "de",
    "西班牙语": "es", "西班牙": "es", "es": "es",
    "意大利语": "it", "意大利": "it", "it": "it",
    "俄语": "ru", "ru": "ru",
    "泰语": "th", "泰国": "th", "th": "th",
    "印地语": "hi", "印度": "hi", "hi": "hi",
}

_CONTROL_CHAR_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]+")


def _clean_text(value: Any, max_len: int = 240) -> str:
    """清理外部文本中的控制字符并截断长度，防止异常字符破坏上下文。"""
    text = _CONTROL_CHAR_RE.sub(" ", str(value or "")).strip()
    text = re.sub(r"\s+", " ", text)
    if len(text) > max_len:
        return text[: max(1, max_len - 1)].rstrip() + "…"
    return text


def _safe_error_label(exc: BaseException) -> str:
    """只向外部模型暴露异常类名，防止代理凭据、URL query 参数或敏感密钥随异常消息外泄。"""
    return type(exc).__name__


def _dump_compact_json(payload: Any, max_chars: int = 3800) -> str:
    """将工具返回序列化为紧凑 JSON 并限制最大长度。"""
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    if len(raw) <= max_chars:
        return raw
    if isinstance(payload, dict) and isinstance(payload.get("items"), list):
        trimmed = dict(payload)
        items = list(trimmed["items"])
        while items and len(json.dumps(trimmed, ensure_ascii=False, separators=(",", ":"))) > max_chars:
            items.pop()
            trimmed["items"] = items
            trimmed["truncated"] = True
        return json.dumps(trimmed, ensure_ascii=False, separators=(",", ":"))
    return json.dumps(
        {"truncated": True, "preview": raw[: max(100, max_chars - 60)]},
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _normalize_media_type(value: Any, *, allow_all: bool = False) -> str:
    raw = str(value or "").strip().lower()
    if raw in ("movie", "movies", "电影"):
        return "movie"
    if raw in ("tv", "series", "show", "剧集", "电视剧", "短剧"):
        return "tv"
    if allow_all and raw in ("", "all", "both", "全部"):
        return "all"
    return "all" if allow_all else "movie"


def _safe_int_arg(value: Any, default: int, min_v: int, max_v: int) -> int:
    if isinstance(value, bool):
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return max(min_v, min(max_v, parsed))


@dataclass
class ToolLoopResult:
    """有界工具调用循环执行结果。"""

    content: str = ""
    tool_supported: bool = True
    rounds_used: int = 0
    tool_usage: Dict[str, int] = field(default_factory=dict)
    discovered_count: int = 0
    error: str = ""


class CuratorToolRuntime:
    """
    单次淘片任务的只读工具执行上下文（线程安全）。

    通过依赖注入回调对接 MoviePilot 宿主能力，便于本地单测与故障隔离。
    """

    def __init__(
        self,
        *,
        library_snap: MediaLibrarySnapshot,
        mp_index: MpDedupIndex,
        cfg: DiscoveryConfig,
        today: date,
        shortlist: Sequence[DiscoveryCandidate],
        recent_subscribed: Sequence[str] = (),
        rejected_titles: Sequence[str] = (),
        taste_profile: Optional[HouseholdTasteProfile] = None,
        search_media_fn: Optional[Callable[[str, str, str], List[Dict[str, Any]]]] = None,
        get_media_detail_fn: Optional[Callable[[int, str], Optional[Dict[str, Any]]]] = None,
        search_person_fn: Optional[Callable[[str], Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]]] = None,
        check_pt_fn: Optional[Callable[[int, str, str, str, int], Dict[str, Any]]] = None,
        web_search_fn: Optional[Callable[[str, int], List[Dict[str, Any]]]] = None,
        verify_tv_short_series_fn: Optional[Callable[[int], Any]] = None,
        discover_media_fn: Optional[Callable[[str, str, str, str, float, str], List[Dict[str, Any]]]] = None,
        get_collection_fn: Optional[Callable[[int], List[Dict[str, Any]]]] = None,
        match_douban_fn: Optional[Callable[[str, str, str, str], Optional[Dict[str, Any]]]] = None,
        get_similar_fn: Optional[Callable[[int, str], List[Dict[str, Any]]]] = None,
        stop_event: Optional[threading.Event] = None,
        max_search_calls: int = DEFAULT_MAX_SEARCH_CALLS,
        max_detail_calls: int = DEFAULT_MAX_DETAIL_CALLS,
        max_person_calls: int = DEFAULT_MAX_PERSON_CALLS,
        max_pt_checks: int = DEFAULT_MAX_PT_CHECKS,
        max_web_searches: int = DEFAULT_MAX_WEB_SEARCHES,
        max_discover_calls: int = DEFAULT_MAX_DISCOVER_CALLS,
        max_collection_calls: int = DEFAULT_MAX_COLLECTION_CALLS,
        max_douban_calls: int = DEFAULT_MAX_DOUBAN_CALLS,
        max_similar_calls: int = DEFAULT_MAX_SIMILAR_CALLS,
    ) -> None:
        self.library_snap = library_snap
        self.mp_index = mp_index
        self.cfg = cfg
        self.today = today
        self.shortlist_by_key: Dict[str, DiscoveryCandidate] = {c.candidate_key: c for c in shortlist}
        self.recent_subscribed = list(recent_subscribed)
        self.rejected_titles = list(rejected_titles)
        self.taste_profile = taste_profile

        self._search_media_fn = search_media_fn
        self._get_media_detail_fn = get_media_detail_fn
        self._search_person_fn = search_person_fn
        self._check_pt_fn = check_pt_fn
        self._web_search_fn = web_search_fn
        self._verify_tv_short_series_fn = verify_tv_short_series_fn
        self._discover_media_fn = discover_media_fn
        self._get_collection_fn = get_collection_fn
        self._match_douban_fn = match_douban_fn
        self._get_similar_fn = get_similar_fn
        self._stop_event = stop_event

        self._max_search_calls = max(1, max_search_calls)
        self._max_detail_calls = max(1, max_detail_calls)
        self._max_person_calls = max(1, max_person_calls)
        self._max_pt_checks = max(1, max_pt_checks)
        self._max_web_searches = max(1, max_web_searches)
        self._max_discover_calls = max(1, max_discover_calls)
        self._max_collection_calls = max(1, max_collection_calls)
        self._max_douban_calls = max(1, max_douban_calls)
        self._max_similar_calls = max(1, max_similar_calls)

        self._lock = threading.Lock()
        # PT 站搜索严格串行，防止单轮 4 路并发同时扫全站触发 429 或风控，同时避免同片重复扣额度
        self._pt_lock = threading.Lock()
        self._search_cache: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
        self._detail_cache: Dict[Tuple[str, int], Dict[str, Any]] = {}
        self._person_cache: Dict[str, Dict[str, Any]] = {}
        self._pt_cache: Dict[Tuple[str, int, int], Dict[str, Any]] = {}
        self._web_cache: Dict[str, Dict[str, Any]] = {}
        self._discover_cache: Dict[str, Dict[str, Any]] = {}
        self._collection_cache: Dict[int, Dict[str, Any]] = {}
        self._douban_cache: Dict[str, Dict[str, Any]] = {}
        self._similar_cache: Dict[Tuple[str, int], Dict[str, Any]] = {}

        self._budget_used: Dict[str, int] = {
            "search_media_and_check_library": 0,
            "get_media_detail": 0,
            "get_person_works": 0,
            "check_pt_availability": 0,
            "query_library_taste": 0,
            "web_search": 0,
            "discover_by_filters": 0,
            "get_collection_works": 0,
            "get_douban_info": 0,
            "get_similar_works": 0,
        }
        self.tool_usage: Dict[str, int] = dict(self._budget_used)
        self.discovered_candidates: Dict[str, DiscoveryCandidate] = {}

    def _record_usage(self, tool_name: str) -> None:
        with self._lock:
            self.tool_usage[tool_name] = self.tool_usage.get(tool_name, 0) + 1

    def _check_and_reserve_budget(self, tool_name: str, limit: int) -> bool:
        with self._lock:
            used = self._budget_used.get(tool_name, 0)
            if used >= limit:
                return False
            self._budget_used[tool_name] = used + 1
            return True

    def _build_candidate_from_record(
        self,
        rec: Mapping[str, Any],
        mtype: str,
        *,
        channel: str = "llm_pick",
        episode_count: int = 0,
    ) -> Optional[DiscoveryCandidate]:
        tid = parse_tmdb_id(rec.get("tmdb_id") or rec.get("id"))
        title = _clean_text(rec.get("title") or rec.get("name"), 80)
        if not tid or not title:
            return None
        year = _clean_text(rec.get("year"), 8)[:4]
        rel_date = _clean_text(rec.get("release_date") or rec.get("first_air_date"), 20)
        if not year and len(rel_date) >= 4:
            year = rel_date[:4]
        genres = resolve_tmdb_genres(rec.get("genre_ids"), rec.get("genres"))
        if not genres and isinstance(rec.get("genres"), (list, tuple)):
            genres = tuple(_clean_text(g, 20) for g in rec.get("genres") or () if isinstance(g, str) and _clean_text(g, 20))
        try:
            vote_avg = float(rec.get("vote_average") or 0.0)
        except (TypeError, ValueError):
            vote_avg = 0.0
        try:
            vote_cnt = int(rec.get("vote_count") or 0)
        except (TypeError, ValueError):
            vote_cnt = 0
        return DiscoveryCandidate(
            media_type=mtype,
            tmdb_id=tid,
            imdb_id=_clean_text(rec.get("imdb_id"), 24).lower(),
            title=title,
            original_title=_clean_text(rec.get("original_title") or rec.get("original_name"), 80),
            year=year,
            season=1 if mtype == "tv" else None,
            channel=channel,
            vote_average=vote_avg,
            vote_count=vote_cnt,
            release_date=rel_date,
            genres=genres,
            overview=_clean_text(rec.get("overview"), 200),
            poster_url=_clean_text(rec.get("poster_url"), 240),
            episode_count=episode_count,
            adult=bool(rec.get("adult")),
        )

    def _register_discovered(self, cand: DiscoveryCandidate) -> None:
        key = cand.candidate_key
        if cand.score <= 0:
            cand.score = score_candidate(cand, self.library_snap, self.cfg, today=self.today)
        with self._lock:
            if key not in self.shortlist_by_key and key not in self.discovered_candidates:
                self.discovered_candidates[key] = cand

    def all_known_candidates(self) -> List[DiscoveryCandidate]:
        with self._lock:
            merged = list(self.shortlist_by_key.values())
            merged.extend(self.discovered_candidates.values())
            return merged

    def get_usage_snapshot(self) -> Dict[str, int]:
        with self._lock:
            return dict(self.tool_usage)

    # ------------------------------------------------------------------
    # 工具 1：搜索 TMDB 并实时校验 Emby 库 / MoviePilot 查重与硬门槛
    # ------------------------------------------------------------------

    def search_media_and_check_library(
        self,
        query: str,
        media_type: str = "movie",
        year: str = "",
    ) -> str:
        self._record_usage("search_media_and_check_library")
        q = _clean_text(query, 80)
        mtype = _normalize_media_type(media_type, allow_all=False)
        yr = _clean_text(year, 8)[:4]
        if yr and not yr.isdigit():
            yr = ""
        if not q:
            return _dump_compact_json({"error": "query 不能为空"})
        if self._search_media_fn is None:
            return _dump_compact_json({"error": "当前环境未配置媒体搜索能力"})

        cache_key = (mtype, q.casefold(), yr)
        with self._lock:
            cached = self._search_cache.get(cache_key)
        if cached is not None:
            return _dump_compact_json(cached)

        if not self._check_and_reserve_budget("search_media_and_check_library", self._max_search_calls):
            return _dump_compact_json(
                {"status": "budget_exhausted", "message": "本轮查库验片次数已达上限，请基于已有候选完成终选"}
            )

        try:
            raw_results = self._search_media_fn(q, mtype, yr) or []
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": f"搜索 TMDB 失败 ({_safe_error_label(exc)})"})

        items_out: List[Dict[str, Any]] = []
        seen_ids: set[int] = set()
        for rec in raw_results[:6]:
            if not isinstance(rec, Mapping):
                continue
            cand = self._build_candidate_from_record(rec, mtype, channel="llm_pick")
            if cand is None or cand.tmdb_id in seen_ids:
                continue
            seen_ids.add(cand.tmdb_id)

            already_known = is_already_known(cand, self.library_snap, self.mp_index)
            in_shortlist = cand.candidate_key in self.shortlist_by_key
            eligible = False
            reject_reason = ""
            tv_status = ""

            if already_known:
                reject_reason = "已在媒体库/订阅/下载历史或忽略名单中"
            elif mtype == "movie" and not self.cfg.include_movies:
                reject_reason = "当前配置已关闭电影推荐"
            elif mtype == "tv" and not self.cfg.include_short_series:
                reject_reason = "当前配置已关闭短剧推荐"
            elif parse_iso_date(cand.release_date) is None:
                reject_reason = "缺少明确上映/首播日期"
            elif not validate_release_and_quality(cand, self.cfg, today=self.today):
                reject_reason = "未达到评分/评分人数/已上映/非排除类型门槛"
            elif mtype == "tv":
                if self._verify_tv_short_series_fn is None:
                    reject_reason = "无法核验单季完结短剧条件"
                else:
                    try:
                        tv_check = self._verify_tv_short_series_fn(cand.tmdb_id)
                    except Exception:  # noqa: BLE001
                        tv_check = None
                    ok_tv = False
                    ep_cnt = 0
                    tv_imdb = ""
                    tv_genres: tuple[str, ...] = ()
                    tv_poster = ""
                    tv_adult = False
                    if isinstance(tv_check, Mapping):
                        ok_tv = bool(tv_check.get("ok"))
                        ep_cnt = int(tv_check.get("episodes") or 0)
                        tv_status = _clean_text(tv_check.get("status"), 30)
                        tv_imdb = _clean_text(tv_check.get("imdb_id"), 24).lower()
                        raw_g = tv_check.get("genres")
                        if isinstance(raw_g, (list, tuple)):
                            tv_genres = tuple(str(g) for g in raw_g if str(g).strip())
                        tv_poster = _clean_text(tv_check.get("poster_url"), 240)
                        tv_adult = bool(tv_check.get("adult"))
                    elif isinstance(tv_check, tuple) and len(tv_check) >= 3:
                        ok_tv = bool(tv_check[0])
                        ep_cnt = int(tv_check[1] or 0)
                        tv_status = _clean_text(tv_check[2], 30)

                    if tv_imdb:
                        cand.imdb_id = tv_imdb
                    if tv_genres:
                        cand.genres = tv_genres
                    if tv_poster and not cand.poster_url:
                        cand.poster_url = tv_poster
                    if tv_adult:
                        cand.adult = True
                    cand.episode_count = ep_cnt

                    if not ok_tv:
                        reject_reason = f"不符合已完结单季短剧条件（状态={tv_status or '未知'}，集数={ep_cnt}）"
                    elif is_already_known(cand, self.library_snap, self.mp_index):
                        already_known = True
                        reject_reason = "已在媒体库/订阅/下载历史或忽略名单中（按 IMDB 复核命中）"
                    elif not validate_release_and_quality(cand, self.cfg, today=self.today):
                        reject_reason = "详情复核命中成人/排除类型或日期门槛"
                    else:
                        eligible = True
            else:
                eligible = True

            if eligible and not already_known:
                self._register_discovered(cand)

            entry: Dict[str, Any] = {
                "key": cand.candidate_key,
                "title": cand.display_title,
                "year": cand.year,
                "media_type": mtype,
                "rating": round(cand.vote_average, 1),
                "votes": cand.vote_count,
                "genres": list(cand.genres[:3]),
                "in_library_or_mp": already_known,
                "in_shortlist": in_shortlist,
                "eligible": eligible,
                "overview": _clean_text(cand.overview, 110),
            }
            if cand.episode_count > 0:
                entry["episodes"] = cand.episode_count
            if tv_status:
                entry["tv_status"] = tv_status
            if reject_reason:
                entry["reject_reason"] = reject_reason
            items_out.append(entry)

        payload = {"query": q, "media_type": mtype, "count": len(items_out), "items": items_out}
        with self._lock:
            self._search_cache[cache_key] = payload
        return _dump_compact_json(payload)

    # ------------------------------------------------------------------
    # 工具 2：深查单部候选完整详情（简介、导演、编剧、主演、系列、完结状态）
    # ------------------------------------------------------------------

    def get_media_detail(self, tmdb_id: int, media_type: str = "movie") -> str:
        self._record_usage("get_media_detail")
        tid = parse_tmdb_id(tmdb_id)
        mtype = _normalize_media_type(media_type, allow_all=False)
        if not tid:
            return _dump_compact_json({"error": "tmdb_id 必须为正整数"})
        if self._get_media_detail_fn is None:
            return _dump_compact_json({"error": "当前环境未配置详情查询能力"})

        cache_key = (mtype, tid)
        with self._lock:
            cached = self._detail_cache.get(cache_key)
        if cached is not None:
            return _dump_compact_json(cached)

        if not self._check_and_reserve_budget("get_media_detail", self._max_detail_calls):
            return _dump_compact_json(
                {"status": "budget_exhausted", "message": "本轮详情查询次数已达上限，请基于已有信息完成终选"}
            )

        try:
            detail = self._get_media_detail_fn(tid, mtype)
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": f"获取 TMDB 详情失败 ({_safe_error_label(exc)})"})

        if not isinstance(detail, Mapping):
            return _dump_compact_json({"error": f"未找到 {mtype}:{tid} 的 TMDB 详情"})

        title = _clean_text(detail.get("title") or detail.get("name"), 80)
        orig_title = _clean_text(detail.get("original_title") or detail.get("original_name"), 80)
        rel_date = _clean_text(detail.get("release_date") or detail.get("first_air_date"), 20)
        year = rel_date[:4] if len(rel_date) >= 4 else _clean_text(detail.get("year"), 8)[:4]

        # 统一复用 resolve_tmdb_genres 规范化中文类型名，确保与 cfg.excluded_genres 精确对齐
        genres_tuple = resolve_tmdb_genres(detail.get("genre_ids"), detail.get("genres"))
        genres_list = list(genres_tuple)

        directors: List[str] = []
        writers: List[str] = []
        top_cast: List[str] = []
        credits = detail.get("credits")
        if isinstance(credits, Mapping):
            for person in credits.get("crew") or []:
                if not isinstance(person, Mapping):
                    continue
                job = str(person.get("job") or "").strip().lower()
                pname = _clean_text(person.get("name"), 40)
                if not pname:
                    continue
                if job == "director" and pname not in directors and len(directors) < 3:
                    directors.append(pname)
                elif job in ("writer", "screenplay", "story") and pname not in writers and len(writers) < 3:
                    writers.append(pname)
            for actor in (credits.get("cast") or [])[:6]:
                if isinstance(actor, Mapping):
                    aname = _clean_text(actor.get("name"), 40)
                    if aname and aname not in top_cast:
                        top_cast.append(aname)
        if not directors and isinstance(detail.get("created_by"), list):
            for creator in detail.get("created_by")[:3]:
                if isinstance(creator, Mapping) and creator.get("name"):
                    directors.append(_clean_text(creator["name"], 40))

        col = detail.get("belongs_to_collection")
        col_name = _clean_text(col.get("name"), 60) if isinstance(col, Mapping) else ""
        origin_country = [
            _clean_text(c, 10) for c in (detail.get("origin_country") or [])[:3] if _clean_text(c, 10)
        ]
        det_imdb = extract_detail_imdb_id(detail)

        # 顺带回填候选池里缺失的字段（类型、imdb_id、海报、adult）
        key = format_candidate_key(mtype, tid, 1 if mtype == "tv" else None)
        with self._lock:
            existing = self.shortlist_by_key.get(key) or self.discovered_candidates.get(key)
            if existing is not None:
                if genres_tuple:
                    existing.genres = genres_tuple
                if det_imdb and not existing.imdb_id:
                    existing.imdb_id = det_imdb
                if detail.get("adult"):
                    existing.adult = True
                if not existing.poster_url and detail.get("poster_path"):
                    existing.poster_url = str(detail.get("poster_path"))
                douban_rating = existing.douban_rating
                ch_label = CHANNEL_LABELS.get(existing.channel, existing.channel)
            else:
                douban_rating = 0.0
                ch_label = ""

        payload: Dict[str, Any] = {
            "key": key,
            "tmdb_id": tid,
            "media_type": mtype,
            "title": title,
            "original_title": orig_title,
            "year": year,
            "release_date": rel_date,
            "rating": round(float(detail.get("vote_average") or 0.0), 1),
            "votes": int(detail.get("vote_count") or 0),
            "genres": genres_list[:5],
            "directors": directors,
            "writers": writers,
            "top_cast": top_cast,
            "origin_country": origin_country,
            "original_language": _clean_text(detail.get("original_language"), 10),
            "adult": bool(detail.get("adult")),
            "overview": _clean_text(detail.get("overview"), 320),
        }
        if mtype == "movie" and detail.get("runtime"):
            payload["runtime_min"] = detail.get("runtime")
        if mtype == "tv":
            payload["status"] = _clean_text(detail.get("status"), 30)
            payload["seasons"] = detail.get("number_of_seasons")
            payload["episodes"] = detail.get("number_of_episodes")
        if col_name:
            payload["collection"] = col_name
        if douban_rating > 0:
            payload["douban_rating"] = round(douban_rating, 1)
        if ch_label:
            payload["channel"] = ch_label

        with self._lock:
            self._detail_cache[cache_key] = payload
        return _dump_compact_json(payload)

    # ------------------------------------------------------------------
    # 工具 3：按影人（导演/编剧/演员）查询高分作品与入库状态
    # ------------------------------------------------------------------

    def get_person_works(self, person_name: str, media_type: str = "all") -> str:
        self._record_usage("get_person_works")
        name = _clean_text(person_name, 60)
        mtype_filter = _normalize_media_type(media_type, allow_all=True)
        if not name:
            return _dump_compact_json({"error": "person_name 不能为空"})
        if self._search_person_fn is None:
            return _dump_compact_json({"error": "当前环境未配置影人查询能力"})

        cache_key = f"{name.casefold()}|{mtype_filter}"
        with self._lock:
            cached = self._person_cache.get(cache_key)
        if cached is not None:
            return _dump_compact_json(cached)

        if not self._check_and_reserve_budget("get_person_works", self._max_person_calls):
            return _dump_compact_json(
                {"status": "budget_exhausted", "message": "本轮影人作品查询次数已达上限，请基于已有候选完成终选"}
            )

        try:
            person_info, credits_list = self._search_person_fn(name)
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": f"查询影人作品失败 ({_safe_error_label(exc)})"})

        if not person_info:
            return _dump_compact_json({"person": name, "found": False, "items": []})

        seen_pairs: set[Tuple[str, int]] = set()
        candidates_out: List[Tuple[float, Dict[str, Any]]] = []
        for rec in credits_list or []:
            if not isinstance(rec, Mapping):
                continue
            item_mtype = _normalize_media_type(rec.get("media_type"), allow_all=False)
            if mtype_filter != "all" and item_mtype != mtype_filter:
                continue
            cand = self._build_candidate_from_record(rec, item_mtype, channel="creator_gap")
            if cand is None or (item_mtype, cand.tmdb_id) in seen_pairs:
                continue
            seen_pairs.add((item_mtype, cand.tmdb_id))

            already_known = is_already_known(cand, self.library_snap, self.mp_index)
            eligible = False
            needs_tv_verify = False
            if (
                not already_known
                and parse_iso_date(cand.release_date) is not None
                and validate_release_and_quality(cand, self.cfg, today=self.today)
            ):
                if item_mtype == "movie" and self.cfg.include_movies:
                    eligible = True
                    self._register_discovered(cand)
                elif item_mtype == "tv" and self.cfg.include_short_series:
                    needs_tv_verify = True

            row: Dict[str, Any] = {
                "key": cand.candidate_key,
                "title": cand.display_title,
                "year": cand.year,
                "media_type": item_mtype,
                "rating": round(cand.vote_average, 1),
                "votes": cand.vote_count,
                "in_library_or_mp": already_known,
                "eligible": eligible,
            }
            if needs_tv_verify:
                row["note"] = "需先调 search_media_and_check_library 核验单季完结短剧"
            candidates_out.append((cand.vote_average, row))

        candidates_out.sort(key=lambda pair: (-pair[0], -int(pair[1].get("votes") or 0)))
        items = [row for _score, row in candidates_out[:12]]
        dept = _clean_text(person_info.get("known_for_department"), 30)
        payload: Dict[str, Any] = {
            "person": _clean_text(person_info.get("name") or name, 50),
            "department": dept,
            "found": True,
            "count": len(items),
            "items": items,
        }
        if dept.lower() in ("directing", "writing") and len(items) <= 3:
            payload["hint"] = "TMDB 人物接口以参演表为主，若需核实该导演/编剧的其他代表作，可直接调 search_media_and_check_library 逐部验库"

        with self._lock:
            self._person_cache[cache_key] = payload
        return _dump_compact_json(payload)

    # ------------------------------------------------------------------
    # 工具 4：终选前核查 PT 站点可下载资源（串行执行，严格限额，避免刷站）
    # ------------------------------------------------------------------

    def check_pt_availability(
        self,
        tmdb_id: int,
        media_type: str = "movie",
        title: str = "",
        year: str = "",
        season: int = 1,
        *,
        cancel_event: Optional[threading.Event] = None,
    ) -> str:
        if not self.cfg.llm_pt_check_enabled:
            self._record_usage("check_pt_availability")
            return _dump_compact_json({"enabled": False, "message": "管理员未开启终选前 PT 站点核查"})
        tid = parse_tmdb_id(tmdb_id)
        mtype = _normalize_media_type(media_type, allow_all=False)
        if not tid:
            self._record_usage("check_pt_availability")
            return _dump_compact_json({"error": "tmdb_id 必须为正整数"})
        if self._check_pt_fn is None:
            self._record_usage("check_pt_availability")
            return _dump_compact_json({"error": "当前环境未配置 PT 站检索能力"})

        season_num = _safe_int_arg(season, 1, 1, 200) if mtype == "tv" else 0
        cache_key = (mtype, tid, season_num)

        # 串行执行 PT 站查询，并在获锁后复核 cancel_event/stop_event，防止超时丢弃的线程醒来继续扫站和扣额度
        with self._pt_lock:
            if (self._stop_event is not None and self._stop_event.is_set()) or (
                cancel_event is not None and cancel_event.is_set()
            ):
                return _dump_compact_json({"status": "cancelled", "message": "本次 PT 查询已取消或超时"})

            self._record_usage("check_pt_availability")
            with self._lock:
                cached = self._pt_cache.get(cache_key)
            if cached is not None:
                return _dump_compact_json(cached)

            if not self._check_and_reserve_budget("check_pt_availability", self._max_pt_checks):
                return _dump_compact_json(
                    {
                        "status": "budget_exhausted",
                        "message": f"本轮 PT 站点核查额度（最多 {self._max_pt_checks} 部）已用完，请直接基于现有信息完成终选",
                    }
                )

            try:
                summary = self._check_pt_fn(
                    tid,
                    mtype,
                    _clean_text(title, 80),
                    _clean_text(year, 8)[:4],
                    season_num or 1,
                ) or {}
            except Exception as exc:  # noqa: BLE001
                return _dump_compact_json({"error": f"PT 站点检索异常 ({_safe_error_label(exc)})"})

            total_torrents = _safe_int_arg(summary.get("total_torrents"), 0, 0, 100000)
            seeded_torrents = _safe_int_arg(summary.get("seeded_torrents"), 0, 0, 100000)
            healthy_torrents = _safe_int_arg(summary.get("healthy_torrents"), 0, 0, 100000)
            max_seeders = _safe_int_arg(summary.get("max_seeders"), 0, 0, 1000000)

            downloadable = seeded_torrents > 0
            if not downloadable:
                healthy_torrents = 0
                resolutions: List[str] = []
                has_cn_sub = False
                has_free = False
                sites: List[str] = []
            else:
                resolutions = list(summary.get("resolutions") or [])[:4]
                has_cn_sub = bool(summary.get("has_chinese_sub_hint"))
                has_free = bool(summary.get("has_free"))
                sites = [_clean_text(s, 30) for s in (summary.get("sites") or [])[:3]]

            payload: Dict[str, Any] = {
                "key": format_candidate_key(mtype, tid, season_num if mtype == "tv" else None),
                "total_torrents": total_torrents,
                "seeded_torrents": seeded_torrents,
                "healthy_torrents": healthy_torrents,
                "max_seeders": max_seeders,
                "resolutions": resolutions,
                "has_chinese_sub_hint": has_cn_sub,
                "has_free": has_free,
                "sites": sites,
                "downloadable": downloadable,
            }
            if not downloadable:
                payload["warning"] = "站点暂无符合主程序过滤规则的有效做种资源"
            with self._lock:
                self._pt_cache[cache_key] = payload
            return _dump_compact_json(payload)

    # ------------------------------------------------------------------
    # 工具 5：纯内存查询家庭片库观影细账（零网络开销）
    # ------------------------------------------------------------------

    def query_library_taste(
        self,
        query: str = "",
        category: str = "watched",
        media_type: str = "all",
        limit: int = 12,
    ) -> str:
        self._record_usage("query_library_taste")
        q = _clean_text(query, 40).casefold()
        cat = str(category or "watched").strip().lower()
        mtype_filter = _normalize_media_type(media_type, allow_all=True)
        lim = _safe_int_arg(limit, 12, 1, 20)

        if cat == "rejected":
            matched = [t for t in self.rejected_titles if not q or q in t.casefold()]
            return _dump_compact_json({"category": "rejected", "count": len(matched), "items": matched[:lim]})
        if cat == "recent_subscribed":
            matched = [t for t in self.recent_subscribed if not q or q in t.casefold()]
            return _dump_compact_json(
                {"category": "recent_subscribed", "count": len(matched), "items": matched[:lim]}
            )

        if cat in ("douban_loved", "douban_disliked"):
            src_list = (
                self.library_snap.douban_loved_examples
                if cat == "douban_loved"
                else self.library_snap.douban_disliked_examples
            )
            d_out: List[Dict[str, Any]] = []
            for x in src_list:
                if mtype_filter != "all" and x.get("media_type") != mtype_filter:
                    continue
                if q:
                    hay = " ".join(
                        [
                            str(x.get("title") or ""),
                            str(x.get("year") or ""),
                            *(x.get("genres") or ()),
                            *(x.get("tags") or ()),
                        ]
                    ).casefold()
                    if q not in hay:
                        continue
                row_d: Dict[str, Any] = {
                    "title": _clean_text(x.get("title") or "", 64),
                    "year": _clean_text(x.get("year") or "", 8),
                    "media_type": x.get("media_type") or "movie",
                    "douban_star": int(x.get("rating") or 0),
                    "in_library": bool(x.get("in_library")),
                    "genres": [_clean_text(g, 20) for g in (x.get("genres") or ())[:3] if _clean_text(g, 20)],
                }
                if x.get("comment"):
                    row_d["comment"] = _clean_text(x["comment"], 64)
                d_out.append(row_d)
                if len(d_out) >= lim:
                    break
            return _dump_compact_json({"category": cat, "query": query, "count": len(d_out), "items": d_out})

        if cat == "abandoned":
            seeds = list(self.library_snap.abandoned_seeds)
        else:
            seeds = list(self.library_snap.watched_movies) + list(self.library_snap.watched_series)
            if cat == "favorites":
                seeds = [s for s in seeds if s.favorited_users]
            elif cat == "wanted":
                seeds = [s for s in seeds if s.wanted_users]

        now_utc = datetime.now(timezone.utc)
        out: List[Dict[str, Any]] = []
        for s in seeds:
            if mtype_filter != "all" and s.media_type != mtype_filter:
                continue
            if q:
                haystack = " ".join([s.title, s.year, *s.genres]).casefold()
                if q not in haystack:
                    continue
            row: Dict[str, Any] = {
                "title": s.title,
                "year": s.year,
                "media_type": s.media_type,
                "genres": list(s.genres[:3]),
                "real_watched": len(s.watched_users),
                "manual_marked": len(s.manual_watched_users),
                "favorites": len(s.favorited_users),
                "wanted": len(s.wanted_users),
            }
            if s.abandoned_users:
                row["abandoned"] = len(s.abandoned_users)
            if s.last_activity_utc is not None:
                act = s.last_activity_utc
                if act.tzinfo is None:
                    act = act.replace(tzinfo=timezone.utc)
                row["days_ago"] = max(0, int((now_utc - act).total_seconds() // 86400))
            out.append(row)
            if len(out) >= lim:
                break

        if cat == "wanted" and len(out) < lim and self.library_snap.douban_wish_examples:
            seen_t = {str(r.get("title") or "").casefold() for r in out}
            for x in self.library_snap.douban_wish_examples:
                if mtype_filter != "all" and x.get("media_type") != mtype_filter:
                    continue
                title_s = str(x.get("title") or "").strip()
                if not title_s or title_s.casefold() in seen_t:
                    continue
                if q:
                    hay = " ".join([title_s, str(x.get("year") or ""), *(x.get("genres") or ()), *(x.get("tags") or ())]).casefold()
                    if q not in hay:
                        continue
                seen_t.add(title_s.casefold())
                w_row: Dict[str, Any] = {
                    "title": _clean_text(title_s, 64),
                    "year": _clean_text(x.get("year") or "", 8),
                    "media_type": x.get("media_type") or "movie",
                    "genres": [_clean_text(g, 20) for g in (x.get("genres") or ())[:3] if _clean_text(g, 20)],
                    "in_library": bool(x.get("in_library")),
                    "source": "douban_wish",
                }
                if x.get("comment"):
                    w_row["comment"] = _clean_text(x["comment"], 56)
                out.append(w_row)
                if len(out) >= lim:
                    break

        return _dump_compact_json(
            {
                "category": cat,
                "query": query,
                "total_library": {
                    "movies": self.library_snap.total_movies,
                    "series": self.library_snap.total_series,
                    "users": self.library_snap.user_count,
                },
                "count": len(out),
                "items": out,
            }
        )

    # ------------------------------------------------------------------
    # 工具 6：联网核实新片口碑 / 烂尾争议（直接走 DDGS 同步线程，严格限额）
    # ------------------------------------------------------------------

    def web_search(self, query: str, max_results: int = 4) -> str:
        self._record_usage("web_search")
        if not self.cfg.llm_web_search_enabled:
            return _dump_compact_json({"enabled": False, "message": "管理员未开启联网搜索"})
        q = _clean_text(query, 100)
        lim = _safe_int_arg(max_results, 4, 1, 5)
        if not q:
            return _dump_compact_json({"error": "query 不能为空"})
        if self._web_search_fn is None:
            return _dump_compact_json({"error": "当前环境未配置联网搜索能力"})

        cache_key = q.casefold()
        with self._lock:
            cached = self._web_cache.get(cache_key)
        if cached is not None:
            return _dump_compact_json(cached)

        if not self._check_and_reserve_budget("web_search", self._max_web_searches):
            return _dump_compact_json(
                {"status": "budget_exhausted", "message": f"本轮联网搜索额度（最多 {self._max_web_searches} 次）已用完"}
            )

        try:
            results = self._web_search_fn(q, lim) or []
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": f"联网搜索失败 ({_safe_error_label(exc)})"})

        cleaned: List[Dict[str, str]] = []
        for item in results[:lim]:
            if not isinstance(item, Mapping):
                continue
            title = _clean_text(item.get("title"), 80)
            snippet = _clean_text(item.get("body") or item.get("snippet") or item.get("content"), 160)
            if title or snippet:
                cleaned.append({"title": title, "snippet": snippet})

        payload = {"query": q, "count": len(cleaned), "items": cleaned}
        if cleaned:
            with self._lock:
                self._web_cache[cache_key] = payload
        return _dump_compact_json(payload)

    # ------------------------------------------------------------------
    # 工具 7：按题材/语种/年代/评分实时筛选 TMDB 库外宝藏
    # ------------------------------------------------------------------

    def discover_by_filters(
        self,
        media_type: str = "movie",
        genre: str = "",
        language: str = "",
        year_from: str = "",
        year_to: str = "",
        min_rating: float = 0.0,
        sort_by: str = "vote_average.desc",
    ) -> str:
        self._record_usage("discover_by_filters")
        mtype = _normalize_media_type(media_type, allow_all=False)
        if self._discover_media_fn is None:
            return _dump_compact_json({"error": "当前环境未配置条件筛片能力"})
        if mtype == "movie" and not self.cfg.include_movies:
            return _dump_compact_json({"error": "当前配置已关闭电影推荐"})
        if mtype == "tv" and not self.cfg.include_short_series:
            return _dump_compact_json({"error": "当前配置已关闭短剧推荐"})

        genre_map = _TMDB_MOVIE_GENRE_NAME_TO_ID if mtype == "movie" else _TMDB_TV_GENRE_NAME_TO_ID
        raw_g = _clean_text(genre, 30)
        genre_ids: List[str] = []
        if raw_g:
            for part in re.split(r"[,，/\s]+", raw_g):
                p = part.strip().lower()
                if not p:
                    continue
                if p.isdigit():
                    genre_ids.append(p)
                elif p in genre_map:
                    genre_ids.append(genre_map[p])
        with_genres = ",".join(dict.fromkeys(genre_ids))

        raw_lang = _clean_text(language, 20).lower()
        lang_code = _LANGUAGE_NAME_TO_ISO.get(raw_lang, raw_lang if len(raw_lang) == 2 and raw_lang.isalpha() else "")

        yf = _clean_text(year_from, 8)[:4]
        yt = _clean_text(year_to, 8)[:4]
        yf_int = int(yf) if (len(yf) == 4 and yf.isdigit()) else 0
        yf_date = f"{yf}-01-01" if yf_int > 0 else ""
        yt_int = int(yt) if (len(yt) == 4 and yt.isdigit()) else 0

        try:
            req_rating = float(min_rating or 0.0)
        except (TypeError, ValueError):
            req_rating = 0.0
        eff_rating = max(self.cfg.min_rating, min(9.5, req_rating)) if req_rating > 0 else self.cfg.min_rating

        allowed_sorts = {"vote_average.desc", "popularity.desc", "primary_release_date.desc", "first_air_date.desc"}
        sort_clean = str(sort_by or "vote_average.desc").strip()
        if sort_clean not in allowed_sorts:
            sort_clean = "vote_average.desc"
        if mtype == "tv" and sort_clean == "primary_release_date.desc":
            sort_clean = "first_air_date.desc"
        if mtype == "movie" and sort_clean == "first_air_date.desc":
            sort_clean = "primary_release_date.desc"

        cache_key = f"{mtype}|{with_genres}|{lang_code}|{yf_date}|{yt_int}|{eff_rating:.1f}|{sort_clean}"
        with self._lock:
            cached = self._discover_cache.get(cache_key)
        if cached is not None:
            return _dump_compact_json(cached)

        if not self._check_and_reserve_budget("discover_by_filters", self._max_discover_calls):
            return _dump_compact_json(
                {"status": "budget_exhausted", "message": "本轮条件筛片次数已达上限，请基于已有候选完成终选"}
            )

        try:
            raw_list = self._discover_media_fn(mtype, with_genres, lang_code, yf_date, eff_rating, sort_clean) or []
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": f"TMDB 条件筛片失败 ({_safe_error_label(exc)})"})

        items_out: List[Dict[str, Any]] = []
        seen_ids: set[int] = set()
        for rec in raw_list:
            if not isinstance(rec, Mapping):
                continue
            cand = self._build_candidate_from_record(rec, mtype, channel="llm_pick")
            if cand is None or cand.tmdb_id in seen_ids:
                continue
            seen_ids.add(cand.tmdb_id)
            rel_d = parse_iso_date(cand.release_date)
            if rel_d is None:
                continue
            if yf_int > 0 and rel_d.year < yf_int:
                continue
            if yt_int > 0 and rel_d.year > yt_int:
                continue
            already_known = is_already_known(cand, self.library_snap, self.mp_index)
            if already_known:
                continue
            if not validate_release_and_quality(cand, self.cfg, today=self.today):
                continue

            eligible = False
            note = ""
            if mtype == "movie":
                eligible = True
                self._register_discovered(cand)
            else:
                note = "需先调 search_media_and_check_library 核验单季完结短剧"

            row: Dict[str, Any] = {
                "key": cand.candidate_key,
                "title": cand.display_title,
                "year": cand.year,
                "media_type": mtype,
                "rating": round(cand.vote_average, 1),
                "votes": cand.vote_count,
                "genres": list(cand.genres[:3]),
                "eligible": eligible,
            }
            if note:
                row["note"] = note
            items_out.append(row)
            if len(items_out) >= 8:
                break

        payload = {
            "media_type": mtype,
            "filters": {"genre": raw_g, "language": lang_code, "year_from": yf, "year_to": yt},
            "count": len(items_out),
            "items": items_out,
        }
        with self._lock:
            self._discover_cache[cache_key] = payload
        return _dump_compact_json(payload)

    # ------------------------------------------------------------------
    # 工具 8：查询电影系列全集顺序与入库状态（防误推中后段续集 / 精准补第 1 部）
    # ------------------------------------------------------------------

    def get_collection_works(self, tmdb_id: int) -> str:
        self._record_usage("get_collection_works")
        tid = parse_tmdb_id(tmdb_id)
        if not tid:
            return _dump_compact_json({"error": "tmdb_id 必须为正整数"})
        if self._get_media_detail_fn is None or self._get_collection_fn is None:
            return _dump_compact_json({"error": "当前环境未配置系列查询能力"})

        with self._lock:
            cached = self._collection_cache.get(tid)
        if cached is not None:
            return _dump_compact_json(cached)

        if not self._check_and_reserve_budget("get_collection_works", self._max_collection_calls):
            return _dump_compact_json({"status": "budget_exhausted", "message": "本轮系列查询次数已达上限"})

        try:
            detail = self._get_media_detail_fn(tid, "movie")
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": f"读取影片详情失败 ({_safe_error_label(exc)})"})

        if not isinstance(detail, Mapping):
            return _dump_compact_json({"error": f"未获取到 movie:{tid} 的 TMDB 详情"})

        col = detail.get("belongs_to_collection")
        col_id = parse_tmdb_id(col.get("id")) if isinstance(col, Mapping) else None
        col_name = _clean_text(col.get("name"), 60) if isinstance(col, Mapping) else ""
        if not col_id:
            payload = {"tmdb_id": tid, "has_collection": False, "items": []}
            with self._lock:
                self._collection_cache[tid] = payload
            return _dump_compact_json(payload)

        try:
            parts = self._get_collection_fn(col_id) or []
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": f"读取系列全集失败 ({_safe_error_label(exc)})"})

        # 先识别家庭是否真的看过该系列中的任意一部，避免未看过前作的系列误享 sequel 宽松门槛与错误文案
        watched_by_tid = {s.tmdb_id: s for s in self.library_snap.watched_movies if s.has_watched}
        watched_seed_title = ""
        watched_seed_date = ""
        raw_parts: List[Mapping[str, Any]] = []
        seen_raw_ids: set[int] = set()
        for rec in parts:
            if not isinstance(rec, Mapping):
                continue
            p_tid = parse_tmdb_id(rec.get("tmdb_id") or rec.get("id"))
            if not p_tid or p_tid in seen_raw_ids:
                continue
            seen_raw_ids.add(p_tid)
            raw_parts.append(rec)
            if p_tid in watched_by_tid:
                rd = _clean_text(rec.get("release_date"), 20)
                if not watched_seed_title or (rd and rd > watched_seed_date):
                    watched_seed_title = watched_by_tid[p_tid].title
                    watched_seed_date = rd

        has_watched_in_collection = bool(watched_seed_title) and self.cfg.include_sequels
        part_channel = "sequel" if has_watched_in_collection else "llm_pick"

        sortable: List[Tuple[str, DiscoveryCandidate]] = []
        for rec in raw_parts:
            cand = self._build_candidate_from_record(rec, "movie", channel=part_channel)
            if cand is None:
                continue
            if has_watched_in_collection:
                cand.source_seed_title = watched_seed_title
                cand.is_later_sequel = bool(cand.release_date and watched_seed_date and cand.release_date > watched_seed_date)
            else:
                cand.is_later_sequel = False
            sortable.append((cand.release_date or "9999-99-99", cand))

        sortable.sort(key=lambda pair: (pair[0], pair[1].tmdb_id))
        items_out: List[Dict[str, Any]] = []
        for idx, (_rd, cand) in enumerate(sortable[:12], start=1):
            already_known = is_already_known(cand, self.library_snap, self.mp_index)
            eligible = (
                not already_known
                and self.cfg.include_movies
                and parse_iso_date(cand.release_date) is not None
                and validate_release_and_quality(cand, self.cfg, today=self.today)
            )
            if eligible:
                self._register_discovered(cand)
            items_out.append(
                {
                    "order": idx,
                    "key": cand.candidate_key,
                    "title": cand.display_title,
                    "year": cand.year,
                    "rating": round(cand.vote_average, 1),
                    "votes": cand.vote_count,
                    "in_library_or_mp": already_known,
                    "eligible": eligible,
                }
            )

        payload: Dict[str, Any] = {
            "tmdb_id": tid,
            "has_collection": True,
            "collection_name": col_name,
            "household_watched_series": has_watched_in_collection,
            "total_parts": len(sortable),
            "count": len(items_out),
            "items": items_out,
        }
        if len(sortable) > len(items_out):
            payload["truncated"] = True
        with self._lock:
            self._collection_cache[tid] = payload
        return _dump_compact_json(payload)

    # ------------------------------------------------------------------
    # 工具 9：查豆瓣真实评分与口碑标签（中文观众排雷刚需）
    # ------------------------------------------------------------------

    def get_douban_info(
        self,
        title: str,
        media_type: str = "movie",
        year: str = "",
        tmdb_id: int = 0,
    ) -> str:
        self._record_usage("get_douban_info")
        q = _clean_text(title, 80)
        mtype = _normalize_media_type(media_type, allow_all=False)
        yr = _clean_text(year, 8)[:4]
        if yr and not yr.isdigit():
            yr = ""
        tid = parse_tmdb_id(tmdb_id) or 0
        if not q:
            return _dump_compact_json({"error": "title 不能为空"})
        if self._match_douban_fn is None:
            return _dump_compact_json({"error": "当前环境未配置豆瓣查询能力"})

        cache_key = f"{mtype}|{q.casefold()}|{yr}|{tid}"
        with self._lock:
            cached = self._douban_cache.get(cache_key)
        if cached is not None:
            return _dump_compact_json(cached)

        if not self._check_and_reserve_budget("get_douban_info", self._max_douban_calls):
            return _dump_compact_json({"status": "budget_exhausted", "message": "本轮豆瓣查询次数已达上限"})

        imdb_hint = ""
        if tid:
            key = format_candidate_key(mtype, tid, 1 if mtype == "tv" else None)
            with self._lock:
                existing = self.shortlist_by_key.get(key) or self.discovered_candidates.get(key)
                if existing is not None and existing.imdb_id:
                    imdb_hint = existing.imdb_id

        try:
            info = self._match_douban_fn(q, mtype, yr, imdb_hint)
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": f"查询豆瓣口碑失败 ({_safe_error_label(exc)})"})

        if not isinstance(info, Mapping) or not info:
            return _dump_compact_json({"title": q, "found": False})

        # 兼容 Frodo 接口（value/count/intro/genres/year）与豆瓣 v2 IMDb 接口（average/numRaters/summary/attrs）
        rating_obj = info.get("rating")
        db_val = 0.0
        db_cnt = 0
        if isinstance(rating_obj, Mapping):
            raw_val = rating_obj.get("value")
            if raw_val in (None, "", 0, "0"):
                raw_val = rating_obj.get("average")
            try:
                db_val = float(raw_val or 0.0)
            except (TypeError, ValueError):
                db_val = 0.0
            raw_cnt = rating_obj.get("count")
            if raw_cnt in (None, "", 0):
                raw_cnt = rating_obj.get("numRaters") or info.get("ratings_count")
            try:
                db_cnt = int(raw_cnt or 0)
            except (TypeError, ValueError):
                db_cnt = 0
        elif rating_obj not in (None, "") and not isinstance(rating_obj, bool):
            try:
                db_val = float(rating_obj)
            except (TypeError, ValueError):
                db_val = 0.0
        elif info.get("vote_average"):
            try:
                db_val = float(info.get("vote_average") or 0.0)
            except (TypeError, ValueError):
                db_val = 0.0

        if db_cnt == 0 and info.get("ratings_count"):
            try:
                db_cnt = int(info.get("ratings_count") or 0)
            except (TypeError, ValueError):
                db_cnt = 0

        if tid and db_val > 0:
            key = format_candidate_key(mtype, tid, 1 if mtype == "tv" else None)
            with self._lock:
                existing = self.shortlist_by_key.get(key) or self.discovered_candidates.get(key)
                if existing is not None:
                    existing.douban_rating = max(existing.douban_rating, db_val)

        attrs = info.get("attrs") if isinstance(info.get("attrs"), Mapping) else {}
        genres_raw = info.get("genres") or attrs.get("movie_type") or []
        genres = [_clean_text(g, 20) for g in genres_raw[:5] if _clean_text(g, 20)] if isinstance(genres_raw, list) else []
        raw_year = info.get("year")
        if not raw_year and isinstance(attrs.get("year"), list) and attrs.get("year"):
            raw_year = attrs["year"][0]
        intro_text = info.get("intro") or info.get("summary") or ""
        payload: Dict[str, Any] = {
            "found": True,
            "douban_id": _clean_text(info.get("id"), 24),
            "title": _clean_text(info.get("title") or info.get("alt_title") or q, 80),
            "year": _clean_text(raw_year or yr, 8)[:4],
            "douban_rating": round(db_val, 1),
            "rating_count": db_cnt,
            "genres": genres,
            "card_subtitle": _clean_text(info.get("card_subtitle"), 100),
            "intro": _clean_text(intro_text, 140),
        }
        with self._lock:
            self._douban_cache[cache_key] = payload
        return _dump_compact_json(payload)

    # ------------------------------------------------------------------
    # 工具 10：以片找片（查某部对味影片的 TMDB 高分关联推荐并验库）
    # ------------------------------------------------------------------

    def get_similar_works(self, tmdb_id: int, media_type: str = "movie") -> str:
        self._record_usage("get_similar_works")
        tid = parse_tmdb_id(tmdb_id)
        mtype = _normalize_media_type(media_type, allow_all=False)
        if not tid:
            return _dump_compact_json({"error": "tmdb_id 必须为正整数"})
        if self._get_similar_fn is None:
            return _dump_compact_json({"error": "当前环境未配置相似推荐能力"})
        if mtype == "movie" and not self.cfg.include_movies:
            return _dump_compact_json({"error": "当前配置已关闭电影推荐"})
        if mtype == "tv" and not self.cfg.include_short_series:
            return _dump_compact_json({"error": "当前配置已关闭短剧推荐"})

        cache_key = (mtype, tid)
        with self._lock:
            cached = self._similar_cache.get(cache_key)
        if cached is not None:
            return _dump_compact_json(cached)

        if not self._check_and_reserve_budget("get_similar_works", self._max_similar_calls):
            return _dump_compact_json({"status": "budget_exhausted", "message": "本轮以片找片次数已达上限"})

        try:
            raw_list = self._get_similar_fn(tid, mtype) or []
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": f"查询关联影片失败 ({_safe_error_label(exc)})"})

        items_out: List[Dict[str, Any]] = []
        seen_ids: set[int] = set()
        for rec in raw_list:
            if not isinstance(rec, Mapping):
                continue
            cand = self._build_candidate_from_record(rec, mtype, channel="seed_movie" if mtype == "movie" else "seed_short_series")
            if cand is None or cand.tmdb_id == tid or cand.tmdb_id in seen_ids:
                continue
            seen_ids.add(cand.tmdb_id)
            if parse_iso_date(cand.release_date) is None:
                continue
            if is_already_known(cand, self.library_snap, self.mp_index):
                continue
            if not validate_release_and_quality(cand, self.cfg, today=self.today):
                continue

            eligible = False
            note = ""
            if mtype == "movie" and self.cfg.include_movies:
                eligible = True
                self._register_discovered(cand)
            elif mtype == "tv" and self.cfg.include_short_series:
                note = "需先调 search_media_and_check_library 核验单季完结短剧"
            else:
                continue

            row: Dict[str, Any] = {
                "key": cand.candidate_key,
                "title": cand.display_title,
                "year": cand.year,
                "media_type": mtype,
                "rating": round(cand.vote_average, 1),
                "votes": cand.vote_count,
                "genres": list(cand.genres[:3]),
                "eligible": eligible,
            }
            if note:
                row["note"] = note
            items_out.append(row)
            if len(items_out) >= 8:
                break

        payload = {"anchor_tmdb_id": tid, "media_type": mtype, "count": len(items_out), "items": items_out}
        with self._lock:
            self._similar_cache[cache_key] = payload
        return _dump_compact_json(payload)

    # ------------------------------------------------------------------
    # 工具定义与分发（供有界循环调用）
    # ------------------------------------------------------------------

    def build_tool_specs(self) -> List[Dict[str, Any]]:
        """返回启用工具的规范列表（全部可选字段提供非空类型默认值，确保 JSON Schema 扁平无 anyOf/null）。"""
        specs: List[Dict[str, Any]] = [
            {
                "name": "search_media_and_check_library",
                "description": (
                    "搜索 TMDB 电影或剧集，并实时核查是否已在家庭 Emby 库/MoviePilot 订阅与下载历史中，"
                    "同时检查评分与单季完结短剧门槛。若未入库且达标，会自动登记为可选候选并可直接写入 picks。"
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "中文名或英文原名"},
                        "media_type": {
                            "type": "string",
                            "enum": ["movie", "tv"],
                            "description": "电影(movie)或剧集(tv)",
                        },
                        "year": {"type": "string", "default": "", "description": "可选上映年份如 2024，不确定留空字符串"},
                    },
                    "required": ["query", "media_type"],
                },
            },
            {
                "name": "get_media_detail",
                "description": (
                    "查询某部候选的完整 TMDB 详情（完整简介、导演、编剧、主演、原产地、系列归属、剧集季集与完结状态），"
                    "适合对宽漏斗中拿不准的 3-6 部候选做排雷与写推荐理由。"
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "tmdb_id": {"type": "integer", "description": "TMDB 数值 ID（来自候选 key 如 movie:12345 中的 12345）"},
                        "media_type": {
                            "type": "string",
                            "enum": ["movie", "tv"],
                            "description": "电影(movie)或剧集(tv)",
                        },
                    },
                    "required": ["tmdb_id", "media_type"],
                },
            },
            {
                "name": "get_person_works",
                "description": (
                    "按导演/编剧/演员姓名查询其 TMDB 高分作品，并标出哪些已在库中、哪些库外未收。"
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "person_name": {"type": "string", "description": "影人姓名（中文或英文）"},
                        "media_type": {
                            "type": "string",
                            "enum": ["all", "movie", "tv"],
                            "default": "all",
                            "description": "筛选类型：all、movie 或 tv",
                        },
                    },
                    "required": ["person_name"],
                },
            },
            {
                "name": "query_library_taste",
                "description": (
                    "纯内存快速查询家庭 Emby 片库的观影/收藏/想看/弃剧/近期已淘/被删记录（毫秒级零开销），"
                    "可按类型或片名关键词过滤。"
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "default": "", "description": "可选关键词（类型名如科幻/悬疑，或片名片段）"},
                        "category": {
                            "type": "string",
                            "enum": ["watched", "favorites", "wanted", "abandoned", "rejected", "recent_subscribed", "douban_loved", "douban_disliked"],
                            "default": "watched",
                            "description": "查询维度：watched(已看)、favorites(收藏)、wanted(豆瓣想看含库外)、abandoned(弃剧)、rejected(管理员删订)、recent_subscribed(近期已淘)、douban_loved(豆瓣4-5星好评含库外与短评)、douban_disliked(豆瓣1-2星避雷含库外与短评)",
                        },
                        "media_type": {
                            "type": "string",
                            "enum": ["all", "movie", "tv"],
                            "default": "all",
                            "description": "筛选类型：all、movie 或 tv",
                        },
                        "limit": {"type": "integer", "default": 12, "description": "返回条数上限（1-20，默认 12）"},
                    },
                },
            },
        ]
        if self._discover_media_fn is not None:
            specs.append(
                {
                    "name": "discover_by_filters",
                    "description": (
                        "按题材、语种/地区、年代区间与最低评分实时筛选 TMDB 库外高分影片并自动验库去重，"
                        "适合定向深挖日韩/欧洲/新片等冷门圈层（电影结果 eligible=true 可直接选入 picks）。"
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "media_type": {"type": "string", "enum": ["movie", "tv"], "default": "movie", "description": "电影(movie)或剧集(tv)"},
                            "genre": {"type": "string", "default": "", "description": "可选题材名，如 科幻、悬疑、喜剧、犯罪、动画"},
                            "language": {"type": "string", "default": "", "description": "可选语种/地区，如 日语、韩语、法语、中文、英语"},
                            "year_from": {"type": "string", "default": "", "description": "可选起始年份，如 2020"},
                            "year_to": {"type": "string", "default": "", "description": "可选截止年份，如 2026"},
                            "min_rating": {"type": "number", "default": 0.0, "description": "可选最低评分（0 表示沿用配置门槛）"},
                            "sort_by": {
                                "type": "string",
                                "enum": ["vote_average.desc", "popularity.desc", "primary_release_date.desc"],
                                "default": "vote_average.desc",
                                "description": "排序方式",
                            },
                        },
                    },
                }
            )
        if self._get_collection_fn is not None and self._get_media_detail_fn is not None:
            specs.append(
                {
                    "name": "get_collection_works",
                    "description": (
                        "查询某部电影所属系列的全部作品顺序与入库状态，避免误订家里没看过前作的第 2/3 部续集，"
                        "或精准改订该系列缺失的第 1 部。"
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "tmdb_id": {"type": "integer", "description": "电影的 TMDB 数值 ID"},
                        },
                        "required": ["tmdb_id"],
                    },
                }
            )
        if self._match_douban_fn is not None:
            specs.append(
                {
                    "name": "get_douban_info",
                    "description": (
                        "查询某部电影或剧集的豆瓣真实评分、评价人数与口碑短评摘要，避免 TMDB 评分与中文口碑割裂导致踩雷。"
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "title": {"type": "string", "description": "影片中文名或原名"},
                            "media_type": {"type": "string", "enum": ["movie", "tv"], "default": "movie", "description": "电影(movie)或剧集(tv)"},
                            "year": {"type": "string", "default": "", "description": "可选年份"},
                            "tmdb_id": {"type": "integer", "default": 0, "description": "可选 TMDB 数值 ID（传入可自动关联 IMDb 提高匹配率）"},
                        },
                        "required": ["title"],
                    },
                }
            )
        if self._get_similar_fn is not None:
            specs.append(
                {
                    "name": "get_similar_works",
                    "description": (
                        "以片找片：根据某部对味影片的 TMDB ID 实时查同类高分关联推荐并自动验库去重。"
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "tmdb_id": {"type": "integer", "description": "参考影片的 TMDB 数值 ID"},
                            "media_type": {"type": "string", "enum": ["movie", "tv"], "default": "movie", "description": "电影(movie)或剧集(tv)"},
                        },
                        "required": ["tmdb_id"],
                    },
                }
            )
        if self.cfg.llm_pt_check_enabled and self._check_pt_fn is not None:
            specs.append(
                {
                    "name": "check_pt_availability",
                    "description": (
                        f"在确定最终推荐名单前，按主程序过滤规则只读检索 PT 站点是否有有效做种资源（仅用于选片排雷，不要把画质、中字或做种情况写进推荐语）。"
                        f"全轮最多查 {self._max_pt_checks} 部，请只对最后准备入选的头部候选调用。"
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "tmdb_id": {"type": "integer", "description": "TMDB 数值 ID"},
                            "media_type": {
                                "type": "string",
                                "enum": ["movie", "tv"],
                                "description": "电影(movie)或剧集(tv)",
                            },
                            "title": {"type": "string", "default": "", "description": "片名"},
                            "year": {"type": "string", "default": "", "description": "上映年份"},
                            "season": {"type": "integer", "default": 1, "description": "剧集季数（电影可填 1）"},
                        },
                        "required": ["tmdb_id", "media_type"],
                    },
                }
            )
        if self.cfg.llm_web_search_enabled and self._web_search_fn is not None:
            specs.append(
                {
                    "name": "web_search",
                    "description": (
                        f"联网搜索新片口碑、豆瓣评价或剧集是否烂尾（全轮最多 {self._max_web_searches} 次），"
                        "适合核实 2025-2026 新片或争议作品。"
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "query": {"type": "string", "description": "简洁检索词，例如「某片名 豆瓣 口碑」"},
                            "max_results": {"type": "integer", "default": 4, "description": "返回条数（1-5，默认 4）"},
                        },
                        "required": ["query"],
                    },
                }
            )
        return specs

    def dispatch_sync(
        self,
        tool_name: str,
        args: Mapping[str, Any],
        *,
        cancel_event: Optional[threading.Event] = None,
    ) -> str:
        """同步分发单个只读工具调用，确保异常被封装为结构化 JSON 而不中断主流程。"""
        safe_args = dict(args) if isinstance(args, Mapping) else {}
        try:
            if tool_name == "search_media_and_check_library":
                return self.search_media_and_check_library(
                    query=str(safe_args.get("query") or ""),
                    media_type=str(safe_args.get("media_type") or "movie"),
                    year=str(safe_args.get("year") or ""),
                )
            if tool_name == "get_media_detail":
                return self.get_media_detail(
                    tmdb_id=safe_args.get("tmdb_id"),  # type: ignore[arg-type]
                    media_type=str(safe_args.get("media_type") or "movie"),
                )
            if tool_name == "get_person_works":
                return self.get_person_works(
                    person_name=str(safe_args.get("person_name") or ""),
                    media_type=str(safe_args.get("media_type") or "all"),
                )
            if tool_name == "check_pt_availability":
                return self.check_pt_availability(
                    tmdb_id=safe_args.get("tmdb_id"),  # type: ignore[arg-type]
                    media_type=str(safe_args.get("media_type") or "movie"),
                    title=str(safe_args.get("title") or ""),
                    year=str(safe_args.get("year") or ""),
                    season=safe_args.get("season", 1),  # type: ignore[arg-type]
                    cancel_event=cancel_event,
                )
            if tool_name == "query_library_taste":
                return self.query_library_taste(
                    query=str(safe_args.get("query") or ""),
                    category=str(safe_args.get("category") or "watched"),
                    media_type=str(safe_args.get("media_type") or "all"),
                    limit=safe_args.get("limit", 12),  # type: ignore[arg-type]
                )
            if tool_name == "web_search":
                return self.web_search(
                    query=str(safe_args.get("query") or ""),
                    max_results=safe_args.get("max_results", 4),  # type: ignore[arg-type]
                )
            if tool_name == "discover_by_filters":
                return self.discover_by_filters(
                    media_type=str(safe_args.get("media_type") or "movie"),
                    genre=str(safe_args.get("genre") or ""),
                    language=str(safe_args.get("language") or ""),
                    year_from=str(safe_args.get("year_from") or ""),
                    year_to=str(safe_args.get("year_to") or ""),
                    min_rating=safe_args.get("min_rating", 0.0),  # type: ignore[arg-type]
                    sort_by=str(safe_args.get("sort_by") or "vote_average.desc"),
                )
            if tool_name == "get_collection_works":
                return self.get_collection_works(
                    tmdb_id=safe_args.get("tmdb_id"),  # type: ignore[arg-type]
                )
            if tool_name == "get_douban_info":
                return self.get_douban_info(
                    title=str(safe_args.get("title") or ""),
                    media_type=str(safe_args.get("media_type") or "movie"),
                    year=str(safe_args.get("year") or ""),
                    tmdb_id=safe_args.get("tmdb_id", 0),  # type: ignore[arg-type]
                )
            if tool_name == "get_similar_works":
                return self.get_similar_works(
                    tmdb_id=safe_args.get("tmdb_id"),  # type: ignore[arg-type]
                    media_type=str(safe_args.get("media_type") or "movie"),
                )
            return _dump_compact_json({"error": f"未知只读工具: {tool_name}"})
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": f"工具 {tool_name} 执行失败 ({_safe_error_label(exc)})"})


def _extract_tool_calls(response: Any) -> List[Dict[str, Any]]:
    """兼容 LangChain AIMessage.tool_calls 与 dict 响应格式提取工具调用列表。"""
    raw_calls = getattr(response, "tool_calls", None)
    if not raw_calls and isinstance(response, Mapping):
        raw_calls = response.get("tool_calls")
    if not raw_calls:
        additional = getattr(response, "additional_kwargs", None)
        if isinstance(additional, Mapping) and additional.get("tool_calls"):
            raw_calls = additional.get("tool_calls")
    if not isinstance(raw_calls, list):
        return []

    parsed: List[Dict[str, Any]] = []
    for idx, call in enumerate(raw_calls):
        if not isinstance(call, Mapping):
            continue
        if "function" in call and isinstance(call["function"], Mapping):
            name = str(call["function"].get("name") or "").strip()
            raw_args = call["function"].get("arguments")
            if isinstance(raw_args, str):
                try:
                    args = json.loads(raw_args) if raw_args.strip() else {}
                except json.JSONDecodeError:
                    args = {}
            elif isinstance(raw_args, Mapping):
                args = dict(raw_args)
            else:
                args = {}
        else:
            name = str(call.get("name") or "").strip()
            raw_args = call.get("args")
            if isinstance(raw_args, str):
                try:
                    args = json.loads(raw_args) if raw_args.strip() else {}
                except json.JSONDecodeError:
                    args = {}
            elif isinstance(raw_args, Mapping):
                args = dict(raw_args)
            else:
                args = {}
        call_id = str(call.get("id") or f"call_{idx}")
        if name:
            parsed.append({"id": call_id, "name": name, "args": args})
    return parsed


def _build_langchain_tools(runtime: CuratorToolRuntime) -> List[Any]:
    """将工具规范转为 LangChain StructuredTool（保留 Literal enum 且不生成 anyOf/null，跨厂商兼容）。"""
    specs = runtime.build_tool_specs()
    try:
        from langchain_core.tools import StructuredTool
        from pydantic import BaseModel, Field, create_model

        type_map: Dict[str, Any] = {
            "string": str,
            "integer": int,
            "number": float,
            "boolean": bool,
        }
        default_map: Dict[str, Any] = {
            "string": "",
            "integer": 0,
            "number": 0.0,
            "boolean": False,
        }
        lc_tools: List[Any] = []
        for spec in specs:
            name = spec["name"]
            desc = spec["description"]
            params = spec.get("parameters") or {}
            props = params.get("properties") or {}
            required = set(params.get("required") or [])
            fields: Dict[str, Any] = {}
            for field_name, field_schema in props.items():
                schema_type = str(field_schema.get("type") or "string")
                enum_vals = field_schema.get("enum")
                if isinstance(enum_vals, list) and enum_vals:
                    py_type: Any = Literal[tuple(enum_vals)]  # type: ignore[valid-type]
                else:
                    py_type = type_map.get(schema_type, str)
                fdesc = str(field_schema.get("description") or "")
                if field_name in required:
                    fields[field_name] = (py_type, Field(..., description=fdesc))
                else:
                    default_val = field_schema.get("default", default_map.get(schema_type, ""))
                    fields[field_name] = (py_type, Field(default=default_val, description=fdesc))
            schema_cls = create_model(f"{name}_Args", __base__=BaseModel, **fields)  # type: ignore[call-overload]

            def _make_runner(tname: str) -> Callable[..., str]:
                def _runner(**kwargs: Any) -> str:
                    clean_kwargs = {k: v for k, v in kwargs.items() if v is not None}
                    return runtime.dispatch_sync(tname, clean_kwargs)

                return _runner

            lc_tools.append(
                StructuredTool.from_function(
                    func=_make_runner(name),
                    name=name,
                    description=desc,
                    args_schema=schema_cls,
                )
            )
        return lc_tools
    except Exception:  # noqa: BLE001
        return [
            {
                "type": "function",
                "function": {
                    "name": spec["name"],
                    "description": spec["description"],
                    "parameters": spec["parameters"],
                },
            }
            for spec in specs
        ]


def _extract_response_text(response: Any, extract_fn: Optional[Callable[[Any], str]] = None) -> str:
    content = getattr(response, "content", response)
    if extract_fn is not None:
        return str(extract_fn(content) or "").strip()
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        parts: List[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, Mapping) and block.get("type") == "text":
                parts.append(str(block.get("text") or ""))
        return "\n".join(p for p in parts if p).strip()
    return str(content or "").strip()


async def run_tool_assisted_llm(
    llm: Any,
    sys_prompt: str,
    user_prompt: str,
    runtime: CuratorToolRuntime,
    *,
    extract_text_fn: Optional[Callable[[Any], str]] = None,
    stop_event: Optional[threading.Event] = None,
    max_rounds: int = DEFAULT_MAX_ROUNDS,
    turn_timeout: float = 90.0,
    total_timeout: float = 300.0,
    pt_tool_timeout: float = 25.0,
    default_tool_timeout: float = 15.0,
) -> ToolLoopResult:
    """
    执行有界多轮只读工具调用循环：
    - 支持每轮最多 6 个并行只读工具调用（其中 PT 站检索在 runtime 内自动串行防刷站）；
    - 严格保持每个 tool_call_id 对应一条 ToolMessage，且全程使用 bound_llm（避免 Anthropic/Bedrock 缺 tools 报 400）；
    - 若模型或网关不支持 bind_tools，返回 tool_supported=False 由调用方无缝降级；
    - 触及轮数上限或时间预算收紧时，追加收尾提示要求停止调工具并输出最终 JSON。
    """
    if not hasattr(llm, "bind_tools"):
        return ToolLoopResult(tool_supported=False, error="模型实例不支持 bind_tools")

    try:
        lc_tools = _build_langchain_tools(runtime)
        bound_llm = llm.bind_tools(lc_tools)
    except Exception as exc:  # noqa: BLE001
        return ToolLoopResult(tool_supported=False, error=f"bind_tools 失败 ({_safe_error_label(exc)})")

    try:
        from langchain_core.messages import HumanMessage, SystemMessage, ToolMessage

        use_lc_msgs = True
        messages: List[Any] = [SystemMessage(content=sys_prompt), HumanMessage(content=user_prompt)]
    except ImportError:
        use_lc_msgs = False
        messages = [
            {"role": "system", "content": sys_prompt},
            {"role": "user", "content": user_prompt},
        ]

    deadline = time.monotonic() + max(30.0, total_timeout)
    rounds_used = 0
    total_rounds = max(2, max_rounds)
    # 异步层串行排队 PT 站与豆瓣查询，再单独起每条调用的 wait_for 计时器，防刷站/限流与连环误超时
    pt_sem = asyncio.Semaphore(1)
    douban_sem = asyncio.Semaphore(1)

    for round_idx in range(total_rounds):
        if stop_event is not None and stop_event.is_set():
            return ToolLoopResult(
                content="",
                tool_supported=True,
                rounds_used=rounds_used,
                tool_usage=runtime.get_usage_snapshot(),
                discovered_count=len(runtime.discovered_candidates),
                error="收到停止信号",
            )

        remaining_total = deadline - time.monotonic()
        if remaining_total <= 5.0:
            break

        # 最后一轮或剩余时间不足一次完整收尾轮时，保持 bound_llm（兼容 Anthropic/Bedrock 对历史 tool_use 的协议要求），
        # 并通过明确提示要求模型直接输出最终 JSON，确保收尾轮拥有充足推理时间
        final_reserve = min(max(45.0, turn_timeout), max(45.0, total_timeout * 0.35))
        is_final_forced = (round_idx == total_rounds - 1) or (round_idx > 0 and remaining_total <= final_reserve)
        if is_final_forced:
            nudge = "工具深查阶段已结束，请不要再调用任何工具，立即严格按约定格式输出最终 JSON 对象。"
            messages.append(HumanMessage(content=nudge) if use_lc_msgs else {"role": "user", "content": nudge})

        call_timeout = min(turn_timeout, max(10.0, remaining_total))
        try:
            response = await asyncio.wait_for(bound_llm.ainvoke(messages), timeout=call_timeout)
        except Exception as exc:  # noqa: BLE001
            # 第一轮即报错（常见于网关/模型不支持 tools 参数），标记 tool_supported=False 让上层无缝回退
            if round_idx == 0:
                return ToolLoopResult(
                    tool_supported=False,
                    rounds_used=0,
                    error=f"首轮工具调用失败 ({_safe_error_label(exc)})",
                )
            return ToolLoopResult(
                content="",
                tool_supported=True,
                rounds_used=rounds_used,
                tool_usage=runtime.get_usage_snapshot(),
                discovered_count=len(runtime.discovered_candidates),
                error=f"第 {round_idx + 1} 轮调用失败 ({_safe_error_label(exc)})",
            )

        rounds_used += 1
        tool_calls = _extract_tool_calls(response)
        if not tool_calls or is_final_forced:
            text = _extract_response_text(response, extract_text_fn)
            return ToolLoopResult(
                content=text,
                tool_supported=True,
                rounds_used=rounds_used,
                tool_usage=runtime.get_usage_snapshot(),
                discovered_count=len(runtime.discovered_candidates),
                error="" if text else "终轮仍未输出有效 JSON 文本",
            )

        messages.append(response)

        # 并行执行本轮前 DEFAULT_MAX_PARALLEL_CALLS_PER_TURN 个只读工具调用（PT 检索在异步层先排队再计时）
        async def _run_dispatch(cname: str, cargs: Dict[str, Any], t_timeout: float) -> str:
            rem = deadline - time.monotonic()
            if rem <= 3.0:
                return _dump_compact_json({"status": "timeout", "message": "整体时间预算不足"})
            cancel_event = threading.Event()
            try:
                return await asyncio.wait_for(
                    asyncio.to_thread(runtime.dispatch_sync, cname, cargs, cancel_event=cancel_event),
                    timeout=min(t_timeout, max(3.0, rem - 2.0)),
                )
            except asyncio.TimeoutError:
                cancel_event.set()
                return _dump_compact_json({"status": "timeout", "message": f"工具 {cname} 查询超时"})
            except Exception as exc:  # noqa: BLE001
                cancel_event.set()
                return _dump_compact_json({"error": f"工具 {cname} 异常 ({_safe_error_label(exc)})"})

        async def _exec_one(call_idx: int, call_obj: Dict[str, Any]) -> Tuple[str, str, str]:
            cid = call_obj["id"]
            cname = call_obj["name"]
            cargs = call_obj["args"]
            if call_idx >= DEFAULT_MAX_PARALLEL_CALLS_PER_TURN:
                return (
                    cid,
                    cname,
                    _dump_compact_json({"status": "skipped", "message": "单轮并行工具调用超过上限，请分批或直接终选"}),
                )
            if cname == "check_pt_availability":
                async with pt_sem:
                    out_str = await _run_dispatch(cname, cargs, pt_tool_timeout)
                return cid, cname, out_str
            if cname == "get_douban_info":
                async with douban_sem:
                    out_str = await _run_dispatch(cname, cargs, default_tool_timeout)
                return cid, cname, out_str
            out_str = await _run_dispatch(cname, cargs, default_tool_timeout)
            return cid, cname, out_str

        results = await asyncio.gather(*(_exec_one(i, c) for i, c in enumerate(tool_calls)))
        for cid, cname, out_str in results:
            if use_lc_msgs:
                messages.append(ToolMessage(content=out_str, tool_call_id=cid, name=cname))
            else:
                messages.append({"role": "tool", "tool_call_id": cid, "name": cname, "content": out_str})

    return ToolLoopResult(
        content="",
        tool_supported=True,
        rounds_used=rounds_used,
        tool_usage=runtime.get_usage_snapshot(),
        discovered_count=len(runtime.discovered_candidates),
        error="工具循环耗尽时间预算",
    )
