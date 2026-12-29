"""媒体库守护核心纯逻辑：搜索订阅预配识别词、下载预检、同步整理/覆写拦截、TMDB 分段偏移计算、四层实测校验与卡种/跨季巡检。"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
import os
import re
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

MANAGED_COMMENT_PREFIX = "# [LibraryGuard]"
MANAGED_SUB_COMMENT_PREFIX = "# [LibraryGuard-Sub"

_CN_DIGIT_MAP = {
    "零": 0,
    "一": 1,
    "二": 2,
    "两": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
    "十": 10,
}

_RE_SEASON_TAG = re.compile(r"(?<![A-Za-z0-9])S(\d{1,2})(?:E\d{1,4}|(?![A-Za-z0-9]))", re.IGNORECASE)
_RE_EPISODE_RANGE = re.compile(r"(?<![A-Za-z0-9])S(\d{1,2})E(\d{1,4})(?:\s*[-~]\s*E?(\d{1,4}))?", re.IGNORECASE)
_RE_EPISODE_ONLY = re.compile(r"(?<![A-Za-z0-9])E(\d{1,4})(?:\s*[-~]\s*E?(\d{1,4}))?(?![A-Za-z0-9])", re.IGNORECASE)
_RE_CN_SEASON = re.compile(r"第\s*([0-9]{1,2}|[一二两三四五六七八九十]{1,3})\s*[季部篇]")
_RE_EN_SEASON_STRICT = re.compile(r"\bSeason\s*(\d{1,2})\b", re.IGNORECASE)
_RE_EN_PART_COUR = re.compile(r"\b(?:Part|Cour)\s*(\d{1,2})\b", re.IGNORECASE)
# 仅在标题开头（或方括号后）匹配中文剧名紧跟数字续集，排除「国语2.0」「杜比5.1」「全景声7.1」等音轨标签
_RE_CN_AUDIO_PREFIX = re.compile(r"(?:国语|粤语|双语|三语|多语|杜比|全景声|音轨|声道|中字|简繁|字幕)$")
_RE_CN_TRAILING_NUM = re.compile(r"^(?:\[[^\]]*\][\s._-]*)?([\u4e00-\u9fff]{2,})\s*([2-9])(?![0-9A-Za-z]|\.[01](?![0-9]))")
# 排除英文分段/卷/碟标记被误当成裸续集号（如 Spy.x.Family.Part.2.E13 / Vol.2 / Disc.2）
_RE_EN_NON_SEQUEL_PREFIX = re.compile(
    r"(?:^|[.\s_-])(?:part|cour|vol|volume|disc|disk|cd|chapter|ep|episode|season|version|ver|v|bit|ch|ddp|ac|aac|dts|hdr|dv|profile)$",
    re.IGNORECASE,
)
# 匹配英文剧名后紧跟单个数字续集与年份/集号（排除声道 2.0/5.1 与带 Sxx 标记的情况）
_RE_EN_TRAILING_NUM = re.compile(
    r"^(?:\[[^\]]*\][\s._-]*)?([A-Za-z][A-Za-z'.-]{1,}(?:[.\s_-]+[A-Za-z][A-Za-z'.-]*){0,6})[.\s_-]+([2-9])(?=[.\s_-]+(?:19\d{2}|20\d{2}|E\d{1,4})(?![0-9]))",
    re.IGNORECASE,
)
_RE_MULTI_SEASON_DIR = re.compile(
    r"(?:S\d{1,2}\s*[-~]\s*S?\d{1,2}|Complete\s*Series|Collection|全\d+季|合集|全集)",
    re.IGNORECASE,
)
_RE_REMASTER_HINT = re.compile(r"(?<![A-Za-z0-9])(?:Remaster(?:ed)?|BluRay|BDRip|BDMV|修复版)(?![A-Za-z0-9])", re.IGNORECASE)
# 仅在有效边界处匹配年份，排除 1920x1080 / 2048x1080 / 2000kbps / 2000fps / 1920p 等技术参数
_RE_YEAR = re.compile(
    r"(?<![A-Za-z0-9xX×])(19\d{2}|20\d{2})(?![A-Za-z0-9xX×]|(?:kbps|mbps|fps|hz|p|i)\b)",
    re.IGNORECASE,
)
_RE_OFFSET_EXPR = re.compile(r"^EP\s*([+-])\s*(\d{1,3})$", re.IGNORECASE)
_RE_RELEASE_GROUP = re.compile(r"-([A-Za-z0-9][A-Za-z0-9_@]{1,24})(?:\.[A-Za-z0-9]{2,4})?$")
_RE_KNOWN_WEB_TAG = re.compile(
    r"(?<![A-Za-z0-9])(ADWeb|LeagueWEB|OurTV|UBWEB|HHWEB|MWeb|FRDS|HDSky|CHD|CMCT|WiKi|BiliWeb|CR|AMZN|NF|PuTao|PTerWEB|ZmWeb|FLTTH|CMCTV)(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_RE_LITERAL_TOKEN = re.compile(r"[A-Za-z0-9\u4e00-\u9fff]+")
_RE_SECRET_QS = re.compile(
    r"([?&](?:api_key|apikey|token|access_token|key|secret)=)([^&\s'\"]+)",
    re.IGNORECASE,
)
_RE_BEARER = re.compile(r"(Bearer\s+)([A-Za-z0-9._\-+/=]{8,})", re.IGNORECASE)
_RE_REPLACEMENT_BACKREF = re.compile(r"(?<!\\)(?:\\\\)*\\(?:(\d+)|g<([^>]+)>)")
_RE_RESERVED_NAMED_GROUP = re.compile(r"\(\?P<(front|mid|back)>")
_RE_OVERLAPPING_WILDCARDS = re.compile(r"\.[*+]\s*\.[*+]")
_RE_QUANTIFIER_INNER = re.compile(r"(?<!\\)(?:[*+]|\{\d*,?\d*\})")
_RE_GENERIC_SEASON_NAME = re.compile(
    r"^(?:第\s*[0-9一二两三四五六七八九十]+\s*[季部篇]|season\s*\d+|specials?|特别篇|番外篇?)$",
    re.IGNORECASE,
)
_RE_4K = re.compile(r"(?<![A-Za-z0-9])(?:2160p|4K|UHD)(?![A-Za-z0-9])", re.IGNORECASE)
_RE_1080 = re.compile(r"(?<![A-Za-z0-9])1080[pi](?![A-Za-z0-9])", re.IGNORECASE)
_RE_720 = re.compile(r"(?<![A-Za-z0-9])720[pi](?![A-Za-z0-9])", re.IGNORECASE)
_RE_HDR_COMPAT = re.compile(
    r"(?<![A-Za-z0-9])(?:HDR10\+|HDR10Plus|HDR10P|HDRVivid|HDR10|HDR|HLG|DVHDR|DoVi[\s.]?HDR|DV[\s.]?HDR|DoVi[\s.]?P8|DV[\s.]?P8|Profile[\s.]?8)(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_RE_DV = re.compile(r"(?<![A-Za-z0-9])(?:Dolby[\s.]?Vision|DoVi|DV)(?![A-Za-z0-9])", re.IGNORECASE)
_RE_SDR = re.compile(r"(?<![A-Za-z0-9])SDR(?![A-Za-z0-9])", re.IGNORECASE)
_RE_COMPACT_SPEED = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([KMGTP]?i?B?)(?:/s)?\s*$", re.IGNORECASE)


def sanitize_secret_text(text: str, extra_secrets: Sequence[str] = ()) -> str:
    """脱敏日志或页面错误中的敏感凭据。"""
    cleaned = str(text or "")
    for secret in extra_secrets:
        s = str(secret or "").strip()
        if len(s) >= 4:
            cleaned = cleaned.replace(s, "***")
    cleaned = _RE_SECRET_QS.sub(r"\1***", cleaned)
    cleaned = _RE_BEARER.sub(r"\1***", cleaned)
    return cleaned


def parse_speed_to_bps(raw: Any) -> float:
    """将下载速度（数值或格式化字符串如 '15.0B' / '512.3K' / '1.25M' / '2.1 MiB/s'）统一解析为字节/秒。"""
    if raw is None or isinstance(raw, bool):
        return 0.0
    if isinstance(raw, (int, float)):
        return max(0.0, float(raw))
    text = str(raw).strip()
    if not text:
        return 0.0
    m = _RE_COMPACT_SPEED.match(text)
    if not m:
        return 0.0
    val = float(m.group(1))
    unit = m.group(2).upper().rstrip("B").rstrip("I")
    mult = {
        "": 1.0,
        "K": 1024.0,
        "M": 1024.0 ** 2,
        "G": 1024.0 ** 3,
        "T": 1024.0 ** 4,
        "P": 1024.0 ** 5,
    }.get(unit, 1.0)
    return max(0.0, val * mult)


def normalize_media_type(raw: Any) -> str:
    """规范化媒体类型为 movie 或 tv。"""
    val = str(getattr(raw, "value", raw) or "").strip().lower()
    if val in ("movie", "电影", "film"):
        return "movie"
    if val in ("tv", "series", "episode", "电视剧", "剧集", "动漫"):
        return "tv"
    return ""


def parse_tmdb_id(raw: Any) -> Optional[int]:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = int(str(raw).strip())
        return val if val > 0 else None
    except (TypeError, ValueError):
        return None


def extract_tmdb_id_from_record(record: Dict[str, Any]) -> Optional[int]:
    """
    安全提取记录中的 TMDB ID：
    - 优先读取显式 tmdb_id / tmdbid 字段；
    - 仅当 media_source 明确为 themoviedb/tmdb（或旧记录完全未带 media_source 字段）时才回退读取 media_id。
    """
    explicit = parse_tmdb_id(record.get("tmdb_id") if record.get("tmdb_id") is not None else record.get("tmdbid"))
    if explicit is not None:
        return explicit
    raw_src = record.get("media_source")
    src_str = str(getattr(raw_src, "value", raw_src) or "").strip().lower()
    if src_str and src_str not in ("themoviedb", "tmdb"):
        return None
    return parse_tmdb_id(record.get("media_id"))


def parse_season_number(raw: Any) -> Optional[int]:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if raw >= 0 else None
    text = str(raw).strip()
    if not text:
        return None
    m = re.search(r"S(\d{1,2})", text, re.IGNORECASE)
    if m:
        return int(m.group(1))
    m2 = re.fullmatch(r"\d{1,2}", text)
    if m2:
        return int(m2.group(0))
    return None


def parse_max_episode(raw: Any) -> Optional[int]:
    """从 MoviePilot episodes 字段（如 'E01-E44' / 'E12' / '12'）提取最大集数。"""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if raw > 0 else None
    text = str(raw).strip()
    if not text:
        return None
    nums: List[int] = []
    for m in _RE_EPISODE_ONLY.finditer(text):
        nums.append(int(m.group(1)))
        if m.group(2):
            nums.append(int(m.group(2)))
    if not nums:
        for tok in re.findall(r"\b(\d{1,4})\b", text):
            v = int(tok)
            if 0 < v <= 5000:
                nums.append(v)
    return max(nums) if nums else None


def parse_year(raw: Any, *, max_year: Optional[int] = None) -> Optional[int]:
    """安全提取发行年份，自动排除 1920x1080 / 2048x1080 / 2000kbps 等分辨率与码率数字。"""
    upper = max_year if max_year is not None else (datetime.now().year + 2)
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if 1900 <= raw <= upper else None
    text = str(raw)
    for m in _RE_YEAR.finditer(text):
        val = int(m.group(1))
        if 1900 <= val <= upper:
            return val
    return None


def parse_year_from_media_path(
    path_str: str,
    *,
    max_year: Optional[int] = None,
    skip_multi_season_parent: bool = False,
) -> Optional[int]:
    """优先从文件名提取年份，仅在文件名无年份时退回直接父目录（可选跳过多季合集父目录）。"""
    raw = str(path_str or "").strip()
    if not raw:
        return None
    norm = raw.replace("\\", "/")
    base = os.path.basename(norm)
    yr = parse_year(base, max_year=max_year)
    if yr is not None:
        return yr
    parent = os.path.basename(os.path.dirname(norm))
    if parent:
        if skip_multi_season_parent and _RE_MULTI_SEASON_DIR.search(parent):
            return None
        return parse_year(parent, max_year=max_year)
    return None


def _parse_cn_number(token: str) -> Optional[int]:
    token = token.strip()
    if token.isdigit():
        return int(token)
    if token in _CN_DIGIT_MAP:
        return _CN_DIGIT_MAP[token]
    if token.startswith("十") and len(token) == 2 and token[1] in _CN_DIGIT_MAP:
        return 10 + _CN_DIGIT_MAP[token[1]]
    if len(token) == 2 and token[1] == "十" and token[0] in _CN_DIGIT_MAP:
        return _CN_DIGIT_MAP[token[0]] * 10
    if len(token) == 3 and token[1] == "十" and token[0] in _CN_DIGIT_MAP and token[2] in _CN_DIGIT_MAP:
        return _CN_DIGIT_MAP[token[0]] * 10 + _CN_DIGIT_MAP[token[2]]
    return None


def extract_sequel_hint_from_text(
    text: str,
    *,
    include_trailing_digit: bool = False,
    include_part_cour: bool = True,
) -> Optional[int]:
    """
    从原始种子名/副标题提取显式季号线索：
      1. Sxx（如 S02 / S02E01）
      2. 中文「第X季/部/篇」
      3. 英文 Season X（以及可选 Part X / Cour X）
      4. 可选：标题开头的数字续集（如「大宋提刑官2」「The.Outcast.3.2020」，排除国语2.0/杜比5.1等）
    """
    if not text:
        return None
    m_s = _RE_SEASON_TAG.search(text)
    if m_s:
        num = int(m_s.group(1))
        if 0 <= num <= 50:
            return num
    m_cn = _RE_CN_SEASON.search(text)
    if m_cn:
        num = _parse_cn_number(m_cn.group(1))
        if num is not None and 1 <= num <= 50:
            return num
    m_en = _RE_EN_SEASON_STRICT.search(text)
    if m_en:
        num = int(m_en.group(1))
        if 1 <= num <= 50:
            return num
    if include_part_cour:
        m_pc = _RE_EN_PART_COUR.search(text)
        if m_pc:
            num = int(m_pc.group(1))
            if 1 <= num <= 50:
                return num
    if include_trailing_digit:
        m_cnt = _RE_CN_TRAILING_NUM.search(text.strip())
        if m_cnt and not _RE_CN_AUDIO_PREFIX.search(m_cnt.group(1)):
            return int(m_cnt.group(2))
        m_ent = _RE_EN_TRAILING_NUM.search(text.strip())
        if m_ent and not _RE_EN_NON_SEQUEL_PREFIX.search(m_ent.group(1)):
            return int(m_ent.group(2))
    return None


def extract_release_group(title: str) -> str:
    """从种子名或文件名提取发布组或常见 WEB 标记，用于收窄识别词。"""
    if not title:
        return ""
    m_known = _RE_KNOWN_WEB_TAG.search(title)
    if m_known:
        return m_known.group(1)
    m_grp = _RE_RELEASE_GROUP.search(title.strip())
    if m_grp:
        cand = m_grp.group(1)
        if cand.lower() not in (
            "dl",
            "rip",
            "hd",
            "sdr",
            "hdr",
            "dv",
            "aac",
            "ddp",
            "hevc",
            "h265",
            "h264",
            "x265",
            "x264",
        ):
            return cand
    return ""


def _parse_iso_date(raw: Any) -> Optional[date]:
    text = str(raw or "").strip()[:10]
    if not text:
        return None
    try:
        return datetime.strptime(text, "%Y-%m-%d").date()
    except ValueError:
        return None


@dataclass(frozen=True)
class GuardConfig:
    enabled: bool = False
    enable_download_guard: bool = True
    enable_transfer_guard: bool = True
    enable_overwrite_guard: bool = True
    enable_subscribe_prerule: bool = True
    auto_pause_mismatch: bool = True
    auto_apply_rules: bool = True
    auto_retransfer_healed: bool = True
    enable_strm_sync: bool = False
    enable_llm: bool = True
    notify: bool = True
    media_server: str = ""
    cron: str = "0 5 * * *"
    strm_sync_interval_minutes: int = 30
    strm_root: str = ""
    emby_strm_prefix: str = ""
    mediainfo_json_dir: str = ""
    audit_lookback_days: int = 30
    strm_max_per_run: int = 40
    stalled_hours: int = 72
    llm_model: str = ""
    llm_thinking_level: str = "auto"


@dataclass(frozen=True)
class TmdbSeasonInfo:
    season_number: int
    episode_count: int = 0
    air_year: Optional[int] = None
    name: str = ""


@dataclass(frozen=True)
class TmdbEpisodeInfo:
    episode_number: int
    air_date: str = ""
    name: str = ""


@dataclass(frozen=True)
class TorrentCandidate:
    download_hash: str
    downloader: str
    torrent_title: str
    torrent_subtitle: str = ""
    media_type: str = "tv"
    tmdb_id: Optional[int] = None
    media_title: str = ""
    media_year: Optional[int] = None
    meta_season: Optional[int] = None
    meta_begin_episode: Optional[int] = None
    meta_end_episode: Optional[int] = None
    meta_year: Optional[int] = None
    episodes: Tuple[int, ...] = ()
    applied_words: Tuple[str, ...] = ()


@dataclass(frozen=True)
class PrecheckSignal:
    code: str
    severity: str  # "high" | "medium"
    summary: str
    details: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CourOffsetEstimate:
    target_season: int
    offset: int
    cour_start_episode: int
    cour_year: Optional[int]
    gap_days: int
    confidence: str  # "exact" | "probable"
    reason: str
    cour_index: int = 2


@dataclass(frozen=True)
class ParsedRule:
    raw: str
    kind: str  # "replace" | "replace_and_offset" | "offset"
    replaced: str = ""
    replacement: str = ""
    front: str = ""
    back: str = ""
    offset_expr: str = ""
    offset_value: int = 0


@dataclass(frozen=True)
class SimulationResult:
    prepared_title: str
    season: Optional[int]
    begin_episode: Optional[int]
    end_episode: Optional[int]
    applied_words: Tuple[str, ...]
    error: str = ""


@dataclass(frozen=True)
class SandboxResult:
    passed: bool
    stage_failed: str = ""  # "" | "syntax" | "simulation" | "regression" | "duplicate"
    reason: str = ""
    normalized_rule: str = ""
    sample_outputs: Tuple[Dict[str, Any], ...] = ()
    colliding_filename: str = ""


@dataclass(frozen=True)
class CrossSeasonFinding:
    finding_id: str
    kind: str  # "multi_year_same_season" | "season_out_of_range" | "episode_out_of_range"
    tmdb_id: Optional[int]
    title: str
    season: Optional[int]
    summary: str
    years: Tuple[int, ...] = ()
    sample_paths: Tuple[str, ...] = ()
    transfer_count: int = 0


@dataclass(frozen=True)
class SubscriptionFinding:
    finding_id: str
    kind: str  # "effect_lock" | "multi_cour_offset_hint"
    sub_id: int
    title: str
    season: Optional[int]
    summary: str
    suggested_offset: Optional[int] = None


@dataclass(frozen=True)
class TransferInterceptDecision:
    should_cancel: bool
    reason_code: str = ""
    summary: str = ""
    details: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class OverwriteDecision:
    reject_overwrite: bool
    reason_code: str = ""
    summary: str = ""


@dataclass(frozen=True)
class QualityProfile:
    resolution_rank: int  # 3=4K, 2=1080p, 1=720p, 0=unknown
    dynamic_range: str  # "hdr_compat" | "dv_p5" | "sdr" | "unknown"


@dataclass(frozen=True)
class StalledTorrentInfo:
    download_hash: str
    downloader: str
    title: str
    progress_pct: float
    dlspeed_bps: float
    stalled_hours: float


# ------------------------------------------------------------------
# 1. 下载前确定性预检（快速筛选可疑种子，正常下载 0 大模型消耗）
# ------------------------------------------------------------------


def precheck_torrent_candidate(
    candidate: TorrentCandidate,
    tmdb_seasons: Sequence[TmdbSeasonInfo],
) -> List[PrecheckSignal]:
    """对新加入下载器的剧集种子执行确定性预检，返回异常信号列表。"""
    if candidate.media_type != "tv":
        return []

    signals: List[PrecheckSignal] = []
    season_map: Dict[int, TmdbSeasonInfo] = {
        s.season_number: s for s in tmdb_seasons if s.season_number >= 0
    }
    regular_seasons = {num: s for num, s in season_map.items() if num > 0}

    raw_hint_title = extract_sequel_hint_from_text(candidate.torrent_title, include_trailing_digit=True)
    raw_hint_sub = extract_sequel_hint_from_text(candidate.torrent_subtitle, include_trailing_digit=True)
    raw_season_hint = raw_hint_title if raw_hint_title is not None else raw_hint_sub

    effective_season = candidate.meta_season if candidate.meta_season is not None else raw_season_hint
    torrent_year = parse_year(candidate.torrent_title) or parse_year(candidate.torrent_subtitle) or candidate.meta_year

    target_season_info = season_map.get(effective_season) if effective_season is not None else None
    max_ep_candidates: List[int] = [ep for ep in candidate.episodes if isinstance(ep, int) and ep > 0]
    if candidate.meta_begin_episode:
        max_ep_candidates.append(candidate.meta_begin_episode)
    if candidate.meta_end_episode:
        max_ep_candidates.append(candidate.meta_end_episode)
    max_ep = max(max_ep_candidates) if max_ep_candidates else None

    already_handled_by_rule = bool(
        candidate.applied_words
        and candidate.meta_season is not None
        and candidate.meta_season in season_map
        and (
            max_ep is None
            or season_map[candidate.meta_season].episode_count <= 0
            or max_ep <= season_map[candidate.meta_season].episode_count
        )
    )

    explicit_hint = extract_sequel_hint_from_text(candidate.torrent_title, include_trailing_digit=False)
    if explicit_hint is None:
        explicit_hint = extract_sequel_hint_from_text(candidate.torrent_subtitle, include_trailing_digit=False)
    if (
        not already_handled_by_rule
        and regular_seasons
        and explicit_hint is not None
        and explicit_hint > 1
        and explicit_hint not in regular_seasons
    ):
        max_tmdb_season = max(regular_seasons)
        s1 = regular_seasons.get(1)
        signals.append(
            PrecheckSignal(
                code="season_not_in_tmdb",
                severity="high",
                summary=f"种子标注第 {explicit_hint} 季，但 TMDB 仅有第 1~{max_tmdb_season} 季",
                details={
                    "raw_season_hint": explicit_hint,
                    "max_tmdb_season": max_tmdb_season,
                    "season1_episode_count": s1.episode_count if s1 else 0,
                },
            )
        )

    if (
        raw_season_hint is not None
        and candidate.meta_season is not None
        and raw_season_hint != candidate.meta_season
        and not candidate.applied_words
        and (explicit_hint is not None or raw_season_hint in regular_seasons)
    ):
        signals.append(
            PrecheckSignal(
                code="sequel_hint_conflict",
                severity="high",
                summary=f"种子文本指向第 {raw_season_hint} 季，但系统识别为第 {candidate.meta_season} 季",
                details={
                    "raw_season_hint": raw_season_hint,
                    "meta_season": candidate.meta_season,
                },
            )
        )

    exp_title = extract_sequel_hint_from_text(candidate.torrent_title, include_trailing_digit=False)
    exp_sub = extract_sequel_hint_from_text(candidate.torrent_subtitle, include_trailing_digit=False)
    if (
        exp_title is not None
        and exp_sub is not None
        and exp_title != exp_sub
        and not candidate.applied_words
    ):
        signals.append(
            PrecheckSignal(
                code="title_subtitle_season_conflict",
                severity="high",
                summary=f"主标题标注第 {exp_title} 季，副标题标注第 {exp_sub} 季",
                details={
                    "title_season": exp_title,
                    "subtitle_season": exp_sub,
                },
            )
        )

    if target_season_info and target_season_info.episode_count > 0 and max_ep is not None:
        if max_ep > target_season_info.episode_count:
            signals.append(
                PrecheckSignal(
                    code="episode_overflow",
                    severity="high",
                    summary=(
                        f"种子最大集数 E{max_ep:02d} 超过 TMDB 第 {target_season_info.season_number} 季"
                        f"总集数（{target_season_info.episode_count} 集）"
                    ),
                    details={
                        "max_episode": max_ep,
                        "tmdb_episode_count": target_season_info.episode_count,
                        "season": target_season_info.season_number,
                    },
                )
            )

    if target_season_info and target_season_info.air_year and torrent_year:
        year_diff = abs(torrent_year - target_season_info.air_year)
        if year_diff >= 2:
            better_seasons = [
                s
                for s in regular_seasons.values()
                if s.season_number != target_season_info.season_number
                and s.air_year is not None
                and abs(torrent_year - s.air_year) <= 1
            ]
            if better_seasons and not already_handled_by_rule:
                better_str = " / ".join(f"S{s.season_number:02d}({s.air_year})" for s in better_seasons)
                signals.append(
                    PrecheckSignal(
                        code="year_gap_better_season",
                        severity="high",
                        summary=(
                            f"种子年份 {torrent_year} 与所选第 {target_season_info.season_number} 季"
                            f"（{target_season_info.air_year}）相差 {year_diff} 年，更接近 {better_str}"
                        ),
                        details={
                            "torrent_year": torrent_year,
                            "target_season_year": target_season_info.air_year,
                            "better_seasons": [s.season_number for s in better_seasons],
                        },
                    )
                )
            elif (
                not already_handled_by_rule
                and len(regular_seasons) == 1
                and target_season_info.season_number == 1
                and target_season_info.episode_count >= 20
                and (torrent_year - target_season_info.air_year) >= 2
            ):
                signals.append(
                    PrecheckSignal(
                        code="year_gap_merged_season",
                        severity="medium",
                        summary=(
                            f"种子年份 {torrent_year} 晚于 TMDB 单季首播年份 {target_season_info.air_year}，"
                            f"可能属于合并季续篇"
                        ),
                        details={
                            "torrent_year": torrent_year,
                            "target_season_year": target_season_info.air_year,
                            "season1_episode_count": target_season_info.episode_count,
                        },
                    )
                )

    return signals


# ------------------------------------------------------------------
# 2. 合并季分段集数偏移精确计算（完全基于 TMDB 连续分集播出日期）
# ------------------------------------------------------------------


def estimate_cour_episode_offset(
    season_episodes: Sequence[TmdbEpisodeInfo],
    *,
    target_season: int = 1,
    declared_season: Optional[int] = None,
    torrent_year: Optional[int] = None,
    min_gap_days: int = 120,
) -> Optional[CourOffsetEstimate]:
    """从 TMDB 合并季相邻两集播出日期断层精确计算新篇章的集数偏移量与篇章序号。"""
    dated: List[Tuple[int, date]] = []
    for ep in season_episodes:
        if ep.episode_number <= 0:
            continue
        d = _parse_iso_date(ep.air_date)
        if d is not None:
            dated.append((ep.episode_number, d))
    if len(dated) < 2:
        return None
    dated.sort(key=lambda x: x[0])

    cours: List[Dict[str, Any]] = [
        {"index": 1, "start_ep": dated[0][0], "start_date": dated[0][1], "gap_days": 0}
    ]
    for idx in range(1, len(dated)):
        prev_ep, prev_d = dated[idx - 1]
        cur_ep, cur_d = dated[idx]
        if cur_ep != prev_ep + 1:
            continue
        gap = (cur_d - prev_d).days
        if gap >= min_gap_days and cur_ep > 1:
            cours.append(
                {
                    "index": len(cours) + 1,
                    "start_ep": cur_ep,
                    "start_date": cur_d,
                    "gap_days": gap,
                }
            )

    if len(cours) < 2:
        if torrent_year is not None and torrent_year > dated[0][1].year:
            first_in_year = next((ep_no for ep_no, d in dated if d.year == torrent_year), None)
            if first_in_year is not None and first_in_year > 1:
                return CourOffsetEstimate(
                    target_season=target_season,
                    offset=first_in_year - 1,
                    cour_start_episode=first_in_year,
                    cour_year=torrent_year,
                    gap_days=0,
                    confidence="probable",
                    reason=f"TMDB 第 {target_season} 季在 {torrent_year} 年从第 {first_in_year} 集起播，参考偏移 EP+{first_in_year - 1}",
                    cour_index=2,
                )
        return None

    if declared_season is not None and 2 <= declared_season <= len(cours):
        chosen = cours[declared_season - 1]
        if torrent_year is None or abs(chosen["start_date"].year - torrent_year) <= 1:
            start_ep = int(chosen["start_ep"])
            return CourOffsetEstimate(
                target_season=target_season,
                offset=start_ep - 1,
                cour_start_episode=start_ep,
                cour_year=chosen["start_date"].year,
                gap_days=int(chosen["gap_days"]),
                confidence="exact",
                reason=(
                    f"TMDB 第 {target_season} 季第 {declared_season} 篇章于 {chosen['start_date'].isoformat()} "
                    f"从第 {start_ep} 集开播（前作间隔 {chosen['gap_days']} 天），偏移量为 EP+{start_ep - 1}"
                ),
                cour_index=int(chosen["index"]),
            )

    if torrent_year is not None:
        year_matches = [c for c in cours[1:] if c["start_date"].year == torrent_year]
        if len(year_matches) == 1:
            chosen = year_matches[0]
            start_ep = int(chosen["start_ep"])
            return CourOffsetEstimate(
                target_season=target_season,
                offset=start_ep - 1,
                cour_start_episode=start_ep,
                cour_year=chosen["start_date"].year,
                gap_days=int(chosen["gap_days"]),
                confidence="exact",
                reason=(
                    f"TMDB 第 {target_season} 季 {torrent_year} 年新篇章于 {chosen['start_date'].isoformat()} "
                    f"从第 {start_ep} 集开播，偏移量为 EP+{start_ep - 1}"
                ),
                cour_index=int(chosen["index"]),
            )

    return None


# ------------------------------------------------------------------
# 3. MoviePilot 自定义识别词解析、安全校验、生成与四层实测
# ------------------------------------------------------------------


def parse_mp_rule_syntax(raw_rule: str) -> Tuple[Optional[ParsedRule], str]:
    """按 MoviePilot WordsMatcher 语法解析单条识别词，拒绝不合法、过宽、含非法反向引用或 ReDoS 风险规则。"""
    rule = str(raw_rule or "").strip()
    if not rule:
        return None, "规则为空"
    if "\n" in rule or "\r" in rule:
        return None, "规则只能为单行"
    if rule.startswith("#"):
        return None, "注释行不可作为有效规则"

    if " && " in rule:
        parts = rule.split(" && ")
        if len(parts) != 2:
            return None, "组合规则只能包含一个 && 分隔符"
        left_part, right_part = parts[0].strip(), parts[1].strip()
        if " => " not in left_part:
            return None, "组合规则左侧必须为 '被替换词 => 替换词'"
        rep_parts = left_part.split(" => ")
        if len(rep_parts) != 2:
            return None, "替换部分只能包含一个 => 分隔符"
        replaced, replacement = rep_parts[0].strip(), rep_parts[1].strip()
        if " >> " not in right_part or " <> " not in right_part:
            return None, "组合规则右侧必须为 '前定位词 <> 后定位词 >> EP+偏移量'"
        loc_part, off_part = right_part.split(" >> ", 1)
        loc_parts = loc_part.split(" <> ")
        if len(loc_parts) != 2:
            return None, "定位部分必须包含唯一的 <> 分隔符"
        front, back = loc_parts[0].strip(), loc_parts[1].strip()
        offset_expr = off_part.strip()
        off_val, off_err = _validate_offset_expr(offset_expr)
        if off_err:
            return None, off_err
        err = _validate_regex_and_anchor(replaced, replacement, front=front, back=back)
        if err:
            return None, err
        return (
            ParsedRule(
                raw=rule,
                kind="replace_and_offset",
                replaced=replaced,
                replacement=replacement,
                front=front,
                back=back,
                offset_expr=offset_expr,
                offset_value=off_val,
            ),
            "",
        )

    if " => " in rule:
        rep_parts = rule.split(" => ")
        if len(rep_parts) != 2:
            return None, "替换规则只能包含一个 => 分隔符"
        replaced, replacement = rep_parts[0].strip(), rep_parts[1].strip()
        err = _validate_regex_and_anchor(replaced, replacement)
        if err:
            return None, err
        return (
            ParsedRule(
                raw=rule,
                kind="replace",
                replaced=replaced,
                replacement=replacement,
            ),
            "",
        )

    if " >> " in rule and " <> " in rule:
        loc_part, off_part = rule.split(" >> ", 1)
        loc_parts = loc_part.split(" <> ")
        if len(loc_parts) != 2:
            return None, "偏移规则必须包含唯一的 <> 分隔符"
        front, back = loc_parts[0].strip(), loc_parts[1].strip()
        offset_expr = off_part.strip()
        off_val, off_err = _validate_offset_expr(offset_expr)
        if off_err:
            return None, off_err
        err = _validate_regex_and_anchor(front, front, front=front, back=back)
        if err:
            return None, err
        return (
            ParsedRule(
                raw=rule,
                kind="offset",
                front=front,
                back=back,
                offset_expr=offset_expr,
                offset_value=off_val,
            ),
            "",
        )

    return None, "不支持屏蔽词或未知语法，仅允许替换（=>）与偏移（<> ... >> EP±N）规则"


def _validate_offset_expr(expr: str) -> Tuple[int, str]:
    m = _RE_OFFSET_EXPR.fullmatch(expr.strip())
    if not m:
        return 0, f"集数偏移格式无效：{expr}（需形如 EP+28）"
    sign = 1 if m.group(1) == "+" else -1
    val = int(m.group(2))
    if val <= 0 or val > 500:
        return 0, f"集数偏移量超出安全范围：{expr}"
    return sign * val, ""


def _split_top_level_alternation(pattern: str) -> List[str]:
    branches: List[str] = []
    buf: List[str] = []
    depth = 0
    in_class = False
    escaped = False
    for ch in pattern:
        if escaped:
            buf.append(ch)
            escaped = False
            continue
        if ch == "\\":
            buf.append(ch)
            escaped = True
            continue
        if in_class:
            buf.append(ch)
            if ch == "]":
                in_class = False
            continue
        if ch == "[":
            in_class = True
            buf.append(ch)
        elif ch == "(":
            depth += 1
            buf.append(ch)
        elif ch == ")":
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch == "|" and depth == 0:
            branches.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
    branches.append("".join(buf))
    return branches


def _has_nested_quantifier_risk(pattern: str) -> bool:
    if _RE_OVERLAPPING_WILDCARDS.search(pattern):
        return True
    stack: List[int] = []
    in_class = False
    escaped = False
    n = len(pattern)
    i = 0
    while i < n:
        ch = pattern[i]
        if escaped:
            escaped = False
            i += 1
            continue
        if ch == "\\":
            escaped = True
            i += 1
            continue
        if in_class:
            if ch == "]":
                in_class = False
            i += 1
            continue
        if ch == "[":
            in_class = True
        elif ch == "(":
            stack.append(i)
        elif ch == ")" and stack:
            start = stack.pop()
            inner = pattern[start + 1 : i]
            nxt = pattern[i + 1] if i + 1 < n else ""
            is_quantified = nxt in ("+", "*") or (nxt == "{" and not pattern[i + 1 :].startswith("{0,1}"))
            if is_quantified and (_RE_QUANTIFIER_INNER.search(inner) or "|" in inner):
                return True
        i += 1
    return False


def _extract_required_literals_for_branch(branch: str) -> str:
    out: List[str] = []
    n = len(branch)
    i = 0
    while i < n:
        ch = branch[i]
        if ch == "\\":
            if i + 1 < n:
                nxt = branch[i + 1]
                after = branch[i + 2] if i + 2 < n else ""
                is_opt = after in ("?", "*") or branch[i + 2 :].startswith("{0")
                if nxt not in "dDwWsSbB" and not is_opt:
                    out.append(nxt)
                i += 2
                continue
            i += 1
            continue
        if ch == "[":
            j = i + 1
            esc = False
            while j < n:
                if esc:
                    esc = False
                elif branch[j] == "\\":
                    esc = True
                elif branch[j] == "]":
                    break
                j += 1
            i = j + 1
            continue
        if ch == "(":
            depth = 1
            j = i + 1
            in_cls = False
            esc = False
            while j < n and depth > 0:
                c = branch[j]
                if esc:
                    esc = False
                elif c == "\\":
                    esc = True
                elif in_cls:
                    if c == "]":
                        in_cls = False
                elif c == "[":
                    in_cls = True
                elif c == "(":
                    depth += 1
                elif c == ")":
                    depth -= 1
                j += 1
            group_body = branch[i + 1 : max(i + 1, j - 1)]
            tail = branch[j:]
            is_opt_group = tail.startswith(("?", "*", "{0"))
            is_negative_look = group_body.startswith(("?!", "?<!"))
            if not is_opt_group and not is_negative_look:
                if group_body.startswith("?="):
                    inner_expr = group_body[2:]
                elif group_body.startswith("?<="):
                    inner_expr = group_body[3:]
                elif group_body.startswith("?:"):
                    inner_expr = group_body[2:]
                elif group_body.startswith("?P<") and ">" in group_body:
                    inner_expr = group_body.split(">", 1)[1]
                else:
                    inner_expr = group_body
                sub_branches = _split_top_level_alternation(inner_expr)
                if len(sub_branches) == 1:
                    out.append(_extract_required_literals_for_branch(sub_branches[0]))
            i = j
            continue
        if ch in ".*+?^$|{}":
            i += 1
            continue
        after = branch[i + 1] if i + 1 < n else ""
        if after in ("?", "*") or branch[i + 1 :].startswith("{0"):
            i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(_RE_LITERAL_TOKEN.findall("".join(out)))


def _validate_replacement_template(compiled_replaced: re.Pattern, replacement: str) -> str:
    trailing_bs = len(replacement) - len(replacement.rstrip("\\"))
    if trailing_bs % 2 == 1:
        return "替换目标包含无效的末尾反斜杠"

    for m in _RE_REPLACEMENT_BACKREF.finditer(replacement):
        num_s, name_s = m.group(1), m.group(2)
        if num_s is not None:
            idx = int(num_s)
            if idx <= 0 or idx > compiled_replaced.groups:
                return f"替换目标引用了不存在的捕获组 \\{idx}"
        elif name_s is not None:
            if name_s.isdigit():
                idx = int(name_s)
                if idx < 0 or idx > compiled_replaced.groups:
                    return f"替换目标引用了不存在的捕获组 \\g<{name_s}>"
            elif name_s not in compiled_replaced.groupindex:
                return f"替换目标引用了不存在的命名捕获组 \\g<{name_s}>"

    try:
        compiled_replaced.sub(replacement, "")
    except re.error as exc:
        return f"替换目标模板语法错误：{exc}"
    return ""


def _validate_regex_and_anchor(
    replaced: str,
    replacement: str,
    *,
    front: str = "",
    back: str = "",
) -> str:
    if not replaced:
        return "被替换表达式不能为空"
    if not replacement:
        return "替换目标不能为空（不允许自动生成屏蔽/清空规则）"
    if replaced == replacement and not front:
        return "替换前后完全相同，无实际效果"

    compiled_replaced: Optional[re.Pattern] = None
    for label, pat in (("被替换表达式", replaced), ("前定位词", front), ("后定位词", back)):
        if not pat:
            continue
        if len(pat) > 220:
            return f"{label}过长（超过 220 字符）"
        if _has_nested_quantifier_risk(pat):
            return f"{label}包含嵌套量词或重叠通配，存在正则回溯风险"
        try:
            comp = re.compile(pat)
        except re.error as exc:
            return f"{label}正则语法错误：{exc}"
        if label == "被替换表达式":
            compiled_replaced = comp
        elif _RE_RESERVED_NAMED_GROUP.search(pat):
            return f"{label}不能使用保留命名分组名"

    if compiled_replaced is not None:
        rep_err = _validate_replacement_template(compiled_replaced, replacement)
        if rep_err:
            return rep_err

    branches = _split_top_level_alternation(replaced)
    for br in branches:
        anchor_text = _extract_required_literals_for_branch(br)
        cjk_chars = len(re.findall(r"[\u4e00-\u9fff]", anchor_text))
        if len(anchor_text) < 6 and cjk_chars < 3:
            return f"规则特征锚点过短（分支必现字面字符仅 {len(anchor_text)} 个），存在误伤其他剧集风险"
        stripped_generic = re.sub(r"(?:S\d{1,2}E?\d{0,4}|19\d{2}|20\d{2})", "", anchor_text, flags=re.IGNORECASE)
        stripped_cjk = len(re.findall(r"[\u4e00-\u9fff]", stripped_generic))
        if len(stripped_generic) < 4 and stripped_cjk < 3:
            return "规则缺少剧名或发布组特征，禁止写入泛化季号规则"

    if front and not back:
        return "集数偏移规则必须同时提供前定位词与后定位词"
    return ""


def fallback_simulate_mp_rule(rule: str, filename: str) -> SimulationResult:
    """纯 Python 轻量模拟器（仅在无 MoviePilot 宿主环境的单元测试中使用；运行态走真实 WordsMatcher + MetaInfo）。"""
    parsed, err = parse_mp_rule_syntax(rule)
    if err or parsed is None:
        return SimulationResult(
            prepared_title=filename,
            season=None,
            begin_episode=None,
            end_episode=None,
            applied_words=(),
            error=err or "语法无效",
        )

    title = filename
    applied: List[str] = []

    try:
        if parsed.kind in ("replace", "replace_and_offset"):
            new_title, count = re.subn(parsed.replaced, parsed.replacement, title)
            if count == 0:
                season, ep1, ep2 = _fallback_parse_season_ep(title)
                return SimulationResult(
                    prepared_title=title,
                    season=season,
                    begin_episode=ep1,
                    end_episode=ep2,
                    applied_words=(),
                )
            title = new_title
            if parsed.kind == "replace":
                applied.append(rule)

        if parsed.kind in ("offset", "replace_and_offset"):
            span_re = re.compile(f"(?P<front>{parsed.front})(?P<mid>.*?)(?P<back>{parsed.back})")

            def _shift_match(m: re.Match) -> str:
                mid = m.group("mid")

                def _shift_num(nm: re.Match) -> str:
                    raw_num = nm.group(0)
                    val = int(raw_num) + parsed.offset_value
                    width = max(2, len(raw_num))
                    return str(max(0, val)).zfill(width)

                shifted_mid = re.sub(r"\d+", _shift_num, mid)
                return f"{m.group('front')}{shifted_mid}{m.group('back')}"

            new_title, count = span_re.subn(_shift_match, title)
            if count > 0:
                title = new_title
                applied.append(rule)
    except re.error as exc:
        return SimulationResult(
            prepared_title=filename,
            season=None,
            begin_episode=None,
            end_episode=None,
            applied_words=(),
            error=f"正则执行失败：{exc}",
        )

    season, ep1, ep2 = _fallback_parse_season_ep(title)
    return SimulationResult(
        prepared_title=title,
        season=season,
        begin_episode=ep1,
        end_episode=ep2,
        applied_words=tuple(applied),
    )


def _fallback_parse_season_ep(text: str) -> Tuple[Optional[int], Optional[int], Optional[int]]:
    m = _RE_EPISODE_RANGE.search(text)
    if m:
        s = int(m.group(1))
        e1 = int(m.group(2))
        e2 = int(m.group(3)) if m.group(3) else e1
        return s, e1, e2
    ms = _RE_SEASON_TAG.search(text)
    if ms:
        e_m = _RE_EPISODE_ONLY.search(text[ms.end() :])
        ep1 = int(e_m.group(1)) if e_m else None
        ep2 = int(e_m.group(2)) if (e_m and e_m.group(2)) else ep1
        return int(ms.group(1)), ep1, ep2
    return None, None, None


def verify_custom_identifier_rule(
    proposed_rule: str,
    *,
    positive_samples: Sequence[Tuple[str, Optional[int], Optional[int]]],
    expected_offset: Optional[int] = None,
    existing_rules: Sequence[str] = (),
    regression_filenames: Sequence[str] = (),
    simulator: Optional[Callable[[str, str], SimulationResult]] = None,
) -> SandboxResult:
    """四层确定性实测校验：语法/安全锚点 -> 去重 -> 宿主引擎仿真 -> 200 条无关历史零误伤回归。"""
    parsed, err = parse_mp_rule_syntax(proposed_rule)
    if err or parsed is None:
        return SandboxResult(passed=False, stage_failed="syntax", reason=err or "规则语法无效")

    if expected_offset is not None and parsed.offset_value != expected_offset:
        return SandboxResult(
            passed=False,
            stage_failed="syntax",
            reason=f"规则集数偏移量（{parsed.offset_value}）与期望偏移量（{expected_offset}）不一致",
            normalized_rule=parsed.raw,
        )

    norm_rule = parsed.raw
    existing_norm = {str(r or "").strip() for r in existing_rules if str(r or "").strip()}
    if norm_rule in existing_norm:
        return SandboxResult(
            passed=False,
            stage_failed="duplicate",
            reason="自定义识别词中已存在相同规则",
            normalized_rule=norm_rule,
        )

    if not positive_samples:
        return SandboxResult(
            passed=False,
            stage_failed="simulation",
            reason="缺少可用于实测验证的样本文件名",
            normalized_rule=norm_rule,
        )

    sim_fn = simulator or fallback_simulate_mp_rule
    outputs: List[Dict[str, Any]] = []
    for raw_name, exp_season, exp_ep in positive_samples:
        res = sim_fn(norm_rule, raw_name)
        outputs.append(
            {
                "input": raw_name,
                "output": res.prepared_title,
                "season": res.season,
                "episode": res.begin_episode,
                "expected_season": exp_season,
                "expected_episode": exp_ep,
                "applied": bool(res.applied_words),
            }
        )
        if res.error:
            return SandboxResult(
                passed=False,
                stage_failed="simulation",
                reason=f"实测执行出错：{res.error}",
                normalized_rule=norm_rule,
                sample_outputs=tuple(outputs),
            )
        if not res.applied_words:
            return SandboxResult(
                passed=False,
                stage_failed="simulation",
                reason=f"规则未命中样本：{raw_name}",
                normalized_rule=norm_rule,
                sample_outputs=tuple(outputs),
            )
        if exp_season is not None and res.season != exp_season:
            return SandboxResult(
                passed=False,
                stage_failed="simulation",
                reason=f"季号实测不符：期望 S{exp_season:02d}，实际为 {res.season}（样本：{raw_name}）",
                normalized_rule=norm_rule,
                sample_outputs=tuple(outputs),
            )
        if exp_ep is not None and res.begin_episode != exp_ep:
            return SandboxResult(
                passed=False,
                stage_failed="simulation",
                reason=f"集数实测不符：期望 E{exp_ep:02d}，实际为 {res.begin_episode}（样本：{raw_name}）",
                normalized_rule=norm_rule,
                sample_outputs=tuple(outputs),
            )

    for fn in list(regression_filenames)[:200]:
        clean_fn = str(fn or "").strip()
        if not clean_fn:
            continue
        reg_res = sim_fn(norm_rule, clean_fn)
        if reg_res.error:
            return SandboxResult(
                passed=False,
                stage_failed="regression",
                reason=f"回归检测执行出错：{reg_res.error}",
                normalized_rule=norm_rule,
                sample_outputs=tuple(outputs),
                colliding_filename=clean_fn,
            )
        if reg_res.applied_words or reg_res.prepared_title != clean_fn:
            return SandboxResult(
                passed=False,
                stage_failed="regression",
                reason=f"规则误伤无关历史文件：{clean_fn}",
                normalized_rule=norm_rule,
                sample_outputs=tuple(outputs),
                colliding_filename=clean_fn,
            )

    return SandboxResult(
        passed=True,
        normalized_rule=norm_rule,
        sample_outputs=tuple(outputs),
    )


def _extract_immediate_back_anchor(raw: str, ep_end_pos: int) -> Optional[str]:
    tail = raw[ep_end_pos:]
    if not tail:
        return None
    m_tok = re.match(r"^([.\s_-])([A-Za-z0-9\u4e00-\u9fff]+)", tail)
    if m_tok:
        sep, tok = m_tok.group(1), m_tok.group(2)
        esc_sep = r"\." if sep == "." else re.escape(sep)
        return f"{esc_sep}{re.escape(tok)}"
    if tail[0] in "._- ":
        return r"\." if tail[0] == "." else re.escape(tail[0])
    return None


def synthesize_candidate_rule(
    torrent_title: str,
    *,
    source_season: int,
    target_season: int,
    episode_offset: int = 0,
    torrent_year: Optional[int] = None,
) -> Optional[str]:
    """根据种子名、来源季、目标季与可选集数偏移，生成精确且窄范围的 MoviePilot 识别词候选。"""
    raw = str(torrent_title or "").strip()
    if not raw or source_season < 0 or target_season < 0:
        return None

    group = extract_release_group(raw)
    year = torrent_year or parse_year(raw)
    lookahead = f"(?=.*{re.escape(group)})" if group else (f"(?=.*{year})" if year else "")

    m = re.search(
        rf"^(?P<prefix>.+?)(?P<sep>[.\s_-])(?P<stag>S0?{source_season})(?P<ep>E?)(?P<epnum>\d{{1,4}}(?:\s*[-~]\s*E?\d{{1,4}})?)?(?=\b|[.\s_-]|$)",
        raw,
        re.IGNORECASE,
    )
    if m:
        if source_season == target_season and episode_offset == 0:
            return None
        prefix = m.group("prefix").strip()
        sep = m.group("sep")
        raw_stag = m.group("stag")
        has_e = bool(m.group("ep"))
        epnum = m.group("epnum") or ""
        if len(_extract_required_literals_for_branch(re.escape(prefix))) < 4 and len(re.findall(r"[\u4e00-\u9fff]", prefix)) < 3:
            return None

        src_token = f"{re.escape(raw_stag)}{'E' if has_e else ''}"
        dst_token = f"S{target_season:02d}{'E' if has_e else ''}"
        escaped_prefix = re.escape(prefix).replace(r"\ ", r"[\s.]")
        escaped_sep = r"\." if sep == "." else re.escape(sep)
        safe_prefix_rep = prefix.replace("\\", r"\\")
        right = f"{safe_prefix_rep}{sep}{dst_token}"

        if episode_offset != 0:
            sign = "+" if episode_offset > 0 else "-"
            back_anchor = _extract_immediate_back_anchor(raw, m.end()) if (has_e and epnum) else None
            if not back_anchor:
                after_stag = raw[m.end() :]
                if year and str(year) in after_stag and not re.search(r"\d", after_stag.split(str(year), 1)[0]):
                    back_anchor = str(year)
                else:
                    back_anchor = _extract_immediate_back_anchor(raw, m.end()) or r"\.(?:1080p|2160p|720p|WEB)"
            # 替换前瞻紧锁「集数数字 + 紧邻后定位词」，保证不会出现只改季号不偏移或误移分辨率数字
            tight_la = f"(?=\\d{{1,3}}(?:[-~]E?\\d{{1,3}})?{back_anchor})" if has_e else ""
            left = f"{escaped_prefix}{escaped_sep}{src_token}{tight_la}{lookahead}"
            return f"{left} => {right} && {dst_token} <> {back_anchor} >> EP{sign}{abs(episode_offset)}"

        left = f"{escaped_prefix}{escaped_sep}{src_token}{lookahead}"
        return f"{left} => {right}"

    if episode_offset == 0 and target_season >= 2:
        m_num = re.search(
            rf"^(?P<prefix>.+?)(?P<sep>[.\s_-]?)(?P<num>{target_season})(?=[.\s_-]+(?:19\d{{2}}|20\d{{2}}|E\d{{1,4}}|WEB|HD|4K|2160p|1080p))",
            raw,
            re.IGNORECASE,
        )
        if m_num:
            prefix = m_num.group("prefix").strip()
            sep = m_num.group("sep") or "."
            if len(_extract_required_literals_for_branch(re.escape(prefix))) >= 4 or len(re.findall(r"[\u4e00-\u9fff]", prefix)) >= 3:
                escaped_prefix = re.escape(prefix).replace(r"\ ", r"[\s.]")
                escaped_sep = r"\." if sep == "." else (re.escape(sep) if m_num.group("sep") else "")
                safe_prefix_rep = prefix.replace("\\", r"\\")
                left = f"{escaped_prefix}{escaped_sep}{target_season}(?![0-9A-Za-z]|\\.[01](?![0-9]))(?![.\\s_-]*S\\d){lookahead}"
                right = f"{safe_prefix_rep}{sep}S{target_season:02d}"
                return f"{left} => {right}"

    return None


def build_positive_samples_for_torrent(
    torrent_title: str,
    *,
    source_season: int,
    target_season: int,
    episode_offset: int = 0,
) -> List[Tuple[str, Optional[int], Optional[int]]]:
    raw = str(torrent_title or "").strip()
    if not raw:
        return []

    m_ep = re.search(rf"S0?{source_season}E(\d{{1,4}})(?:\s*-\s*E?\d{{1,4}})?", raw, re.IGNORECASE)
    if m_ep:
        ep1 = int(m_ep.group(1))
        ep2 = ep1 + 1
        sample1 = raw
        sample2 = re.sub(
            rf"(S0?{source_season}E)\d{{1,4}}",
            lambda mm: f"{mm.group(1)}{ep2:02d}",
            raw,
            count=1,
            flags=re.IGNORECASE,
        )
        return [
            (sample1, target_season, ep1 + episode_offset),
            (sample2, target_season, ep2 + episode_offset),
        ]

    m_s = re.search(rf"(S0?{source_season})(?![A-Za-z0-9])", raw, re.IGNORECASE)
    if m_s:
        if episode_offset != 0:
            s1 = re.sub(rf"S0?{source_season}(?![A-Za-z0-9])", f"S{source_season:02d}E01", raw, count=1, flags=re.IGNORECASE)
            s2 = re.sub(rf"S0?{source_season}(?![A-Za-z0-9])", f"S{source_season:02d}E02", raw, count=1, flags=re.IGNORECASE)
            return [
                (s1, target_season, 1 + episode_offset),
                (s2, target_season, 2 + episode_offset),
            ]
        return [(raw, target_season, None)]

    if episode_offset == 0 and target_season >= 2:
        m_eonly = _RE_EPISODE_ONLY.search(raw)
        exp_ep = int(m_eonly.group(1)) if m_eonly else None
        return [(raw, target_season, exp_ep)]

    return []


def _escape_title_pattern(title: str) -> str:
    cleaned = re.sub(r"\s+", " ", str(title or "").strip())
    if not cleaned:
        return ""
    parts = [re.escape(p) for p in re.split(r"[\s._-]+", cleaned) if p]
    return r"[\s._-]+".join(parts)


def build_subscription_pre_rules(
    *,
    cn_title: str,
    en_title: str = "",
    target_season: int,
    season_air_year: Optional[int] = None,
    season_name: str = "",
    cour_estimate: Optional[CourOffsetEstimate] = None,
    existing_rules: Sequence[str] = (),
    regression_filenames: Sequence[str] = (),
    simulator: Optional[Callable[[str, str], SimulationResult]] = None,
) -> List[str]:
    """
    面向搜索匹配阶段（写入全局 CustomIdentifiers，带订阅注释便于按订阅一键撤回）自动生成带年份锁定的精准识别词：
      - 多季剧（S02+）：让「大宋提刑官2」「The.Outcast.3」和独立季名（如「神断狄仁杰」）在搜索阶段直接命中 S02/S03/S04；
      - 合并季跨年连载（S01 + exact CourOffsetEstimate）：提前预配紧锚定 offset 规则，确保仅在集数紧邻年份时才触发替换与偏移，
        绝不会出现只改 S01 不偏移或误改 1080p/H265 数字。
    每条候选规则均通过完整四层校验（语法/锚点 + 去重 + 实测 + 历史零误伤回归）。
    """
    sim_fn = simulator or fallback_simulate_mp_rule
    rules: List[str] = []
    seen_existing = list(existing_rules)

    def _try_add(rule: str, sample: str, exp_season: int, exp_ep: Optional[int] = None, exp_offset: int = 0) -> None:
        if rule in rules:
            return
        sb = verify_custom_identifier_rule(
            rule,
            positive_samples=[(sample, exp_season, exp_ep)],
            expected_offset=exp_offset,
            existing_rules=seen_existing,
            regression_filenames=regression_filenames,
            simulator=sim_fn,
        )
        if sb.passed:
            rules.append(sb.normalized_rule)
            seen_existing.append(sb.normalized_rule)

    clean_cn = str(cn_title or "").strip()
    clean_en = str(en_title or "").strip()
    clean_sname = str(season_name or "").strip()

    # 场景 A：第 2 季及以上的独立季订阅（必须有 season_air_year 做年份锁定）
    if target_season >= 2 and season_air_year is not None:
        yr = season_air_year
        s_tag = f"S{target_season:02d}"
        year_la = f"(?=.*{yr})"
        # 严格禁止匹配声道 2.0/5.1、英文后缀 2ch，或紧跟已有季标 S01/S02
        safe_digit_tail = r"(?![0-9A-Za-z]|\.[01](?![0-9]))(?![.\s_-]*S\d)"

        # A1. 英文剧名 + 数字续集（如 Judge.of.Song.Dynasty.2.2006 / The.Outcast.3.2020）
        if clean_en and len(re.findall(r"[A-Za-z0-9]", clean_en)) >= 4:
            en_pat = _escape_title_pattern(clean_en)
            en_rep = re.sub(r"\s+", ".", clean_en).replace("\\", r"\\")
            rule_en = f"{en_pat}[\\s._-]+{target_season}{safe_digit_tail}{year_la} => {en_rep}.{s_tag}"
            sample_en = f"{en_rep}.{target_season}.{yr}.E01.2160p.WEB-DL.mkv"
            _try_add(rule_en, sample_en, target_season, 1, 0)

        # A2. 中文剧名 + 数字续集（如 大宋提刑官2 / 一人之下3）
        if clean_cn and len(re.findall(r"[\u4e00-\u9fff]", clean_cn)) >= 3:
            cn_pat = _escape_title_pattern(clean_cn)
            cn_rep = clean_cn.replace("\\", r"\\")
            rule_cn = f"{cn_pat}[\\s._-]*{target_season}{safe_digit_tail}{year_la} => {cn_rep}.{s_tag}"
            sample_cn = f"{cn_rep}{target_season}.{yr}.E01.2160p.WEB-DL.mkv"
            _try_add(rule_cn, sample_cn, target_season, 1, 0)

        # A3. TMDB 独立季名（如「神断狄仁杰」对应「神探狄仁杰」S04）
        if (
            clean_sname
            and clean_cn
            and clean_sname.lower() != clean_cn.lower()
            and not _RE_GENERIC_SEASON_NAME.fullmatch(clean_sname)
            and (len(re.findall(r"[\u4e00-\u9fff]", clean_sname)) >= 3 or len(re.findall(r"[A-Za-z0-9]", clean_sname)) >= 6)
        ):
            sn_pat = _escape_title_pattern(clean_sname)
            cn_rep = clean_cn.replace("\\", r"\\")
            # 年份可在季名与 S01 之间或 S01 之后，因此 year_la 紧贴独立季名之后，中间采用惰性匹配避免跨越
            rule_sn_s01 = f"{sn_pat}{year_la}[\\s._-][^\\r\\n]{{0,40}}?S0?1(?![0-9]) => {cn_rep}.{s_tag}"
            sample_sn_s01 = f"{clean_sname}.Alias.S01E01.{yr}.2160p.WEB-DL.mkv"
            _try_add(rule_sn_s01, sample_sn_s01, target_season, 1, 0)
            rule_sn_plain = f"{sn_pat}(?!.*S\\d{{1,2}}){year_la} => {cn_rep}.{s_tag}"
            sample_sn_plain = f"{clean_sname}.{yr}.E01.2160p.WEB-DL.mkv"
            _try_add(rule_sn_plain, sample_sn_plain, target_season, 1, 0)

    # 场景 B：合并季（Season 1）且 TMDB 存在明确断层的新篇章（按 cour_index 匹配 S02E/S03E，且前瞻紧锁集数+年份防误改）
    if (
        target_season == 1
        and cour_estimate is not None
        and cour_estimate.confidence == "exact"
        and cour_estimate.offset > 0
        and cour_estimate.cour_year
    ):
        cy = cour_estimate.cour_year
        off = cour_estimate.offset
        ci = max(2, min(9, int(cour_estimate.cour_index or 2)))
        src_stag = f"S{ci:02d}E"
        # 紧前瞻要求紧跟 S02E 之后就是 1~3 位集数 + 分隔符 + 年份，确保 replace 与 offset 同生共死且不破坏分辨率/编码数字
        tight_la = f"(?=\\d{{1,3}}(?:[-~]E?\\d{{1,3}})?\\.{cy}(?!\\d))"
        for cand_title, is_en in ((clean_en, True), (clean_cn, False)):
            if not cand_title:
                continue
            if is_en and len(re.findall(r"[A-Za-z0-9]", cand_title)) < 4:
                continue
            if not is_en and len(re.findall(r"[\u4e00-\u9fff]", cand_title)) < 3:
                continue
            t_pat = _escape_title_pattern(cand_title)
            t_rep = re.sub(r"\s+", ".", cand_title).replace("\\", r"\\") if is_en else cand_title.replace("\\", r"\\")
            rule_off = f"{t_pat}[\\s._-]+{src_stag}{tight_la} => {t_rep}.S01E && S01E <> \\.{cy} >> EP+{off}"
            sample_off = f"{t_rep}.{src_stag}01.{cy}.2160p.WEB-DL.mkv"
            _try_add(rule_off, sample_off, 1, 1 + off, off)

    return rules


def append_managed_rule_to_list(
    existing_rules: Sequence[str],
    rule: str,
    *,
    title: str,
    date_str: str,
    comment_prefix: str = MANAGED_COMMENT_PREFIX,
) -> Tuple[List[str], str]:
    """向 CustomIdentifiers 列表追加带来源注释的托管规则（幂等不重复）。"""
    out = [str(r) for r in (existing_rules or [])]
    norm_rule = rule.strip()
    if any(r.strip() == norm_rule for r in out):
        return out, ""
    safe_title = re.sub(r"[\r\n]+", " ", str(title or "未命名")).strip()[:40]
    comment = f"{comment_prefix} {safe_title} ({date_str})"
    out.append(comment)
    out.append(norm_rule)
    return out, comment


def remove_managed_rule_from_list(existing_rules: Sequence[str], rule: str) -> Tuple[List[str], bool]:
    """从 CustomIdentifiers 列表中精确撤回指定规则及其紧邻的 LibraryGuard 托管注释行。"""
    target = str(rule or "").strip()
    if not target:
        return [str(r) for r in (existing_rules or [])], False

    lines = [str(r) for r in (existing_rules or [])]
    removed = False
    out: List[str] = []
    for line in lines:
        if line.strip() == target:
            removed = True
            if out and (
                out[-1].strip().startswith(MANAGED_COMMENT_PREFIX)
                or out[-1].strip().startswith(MANAGED_SUB_COMMENT_PREFIX)
            ):
                out.pop()
            continue
        out.append(line)
    return out, removed


# ------------------------------------------------------------------
# 4. 同步整理前拦截（TransferIntercept）与覆写降级保护（TransferOverwriteCheck）
# ------------------------------------------------------------------


def evaluate_transfer_intercept(
    *,
    src_path: str,
    meta_season: Optional[int],
    meta_begin_episode: Optional[int],
    meta_end_episode: Optional[int],
    tmdb_seasons: Sequence[TmdbSeasonInfo],
    applied_words: Sequence[str] = (),
) -> TransferInterceptDecision:
    """
    毫秒级同步整理前判定（纯内存逻辑，0 阻塞，低误报设计）：
      1. 目标季在 TMDB 不存在（如 S05E11 / 芙莉莲 S02E01）
      2. 目标集数超过 TMDB 当季总集数（如 E34 > 10 / S01E44 > 30）
      3. 源片年份与目标季首播年相差 >= 2 年且 TMDB 存在更匹配的季（跳过多季合集父目录与 BluRay 重制版）
      4. 文件名/父目录开头包含明确数字续集指向 TMDB 另一有效季（排除国语2.0/杜比5.1 与 Part/Cour）
    """
    if not tmdb_seasons or meta_season is None or meta_season <= 0:
        return TransferInterceptDecision(should_cancel=False)

    regular_seasons = {s.season_number: s for s in tmdb_seasons if s.season_number > 0}
    if not regular_seasons:
        return TransferInterceptDecision(should_cancel=False)

    # 1. 目标季号超出 TMDB 有效季清单
    if meta_season not in regular_seasons:
        return TransferInterceptDecision(
            should_cancel=True,
            reason_code="season_not_in_tmdb",
            summary=f"文件被识别为第 {meta_season} 季，但 TMDB 仅有第 {min(regular_seasons)}~{max(regular_seasons)} 季",
            details={"meta_season": meta_season, "valid_seasons": sorted(regular_seasons)},
        )

    target_info = regular_seasons[meta_season]
    max_ep = max([ep for ep in (meta_begin_episode, meta_end_episode) if isinstance(ep, int) and ep > 0], default=None)

    # 2. 集数超出 TMDB 当季总集数
    if target_info.episode_count > 0 and max_ep is not None and max_ep > target_info.episode_count:
        return TransferInterceptDecision(
            should_cancel=True,
            reason_code="episode_out_of_range",
            summary=f"集数 E{max_ep:02d} 超出 TMDB 第 {meta_season} 季总集数（{target_info.episode_count} 集）",
            details={"meta_season": meta_season, "max_episode": max_ep, "tmdb_episode_count": target_info.episode_count},
        )

    if applied_words:
        return TransferInterceptDecision(should_cancel=False)

    norm = str(src_path or "").replace("\\", "/")
    base = os.path.basename(norm)
    parent = os.path.basename(os.path.dirname(norm))
    src_year = parse_year_from_media_path(src_path, skip_multi_season_parent=True)

    # 3. 源文件名/直接父目录包含明确季标或开头数字续集，指向 TMDB 另一有效季（排除 Part/Cour 与音轨数字）
    hint = extract_sequel_hint_from_text(base, include_trailing_digit=True, include_part_cour=False)
    if hint is None and parent and not _RE_MULTI_SEASON_DIR.search(parent):
        hint = extract_sequel_hint_from_text(parent, include_trailing_digit=True, include_part_cour=False)
    if hint is not None and hint != meta_season and hint in regular_seasons:
        hint_info = regular_seasons[hint]
        # 若该续集季有首播年份且源路径也带年份，要求年份大致匹配；若无年份则仅信任显式季标（避免 Babylon.5 误拦）
        explicit_hint = extract_sequel_hint_from_text(base, include_trailing_digit=False, include_part_cour=False)
        if explicit_hint is None and parent and not _RE_MULTI_SEASON_DIR.search(parent):
            explicit_hint = extract_sequel_hint_from_text(parent, include_trailing_digit=False, include_part_cour=False)
        year_ok = (
            (src_year is not None and hint_info.air_year is not None and abs(src_year - hint_info.air_year) <= 1)
            or (explicit_hint == hint and (src_year is None or hint_info.air_year is None or abs(src_year - hint_info.air_year) <= 1))
        )
        if year_ok:
            return TransferInterceptDecision(
                should_cancel=True,
                reason_code="trailing_sequel_mismatch",
                summary=f"源路径包含第 {hint} 季特征，但系统准备归入第 {meta_season} 季",
                details={"hint_season": hint, "meta_season": meta_season},
            )

    # 4. 源片年份与目标季首播年相差 >= 2 年且 TMDB 有更贴合的其它季
    # 跳过蓝光重制版（Remaster/BluRay）及已显式标出非 S01 匹配季标的文件，防止蓝光洗版误拦
    if (
        src_year is not None
        and target_info.air_year is not None
        and abs(src_year - target_info.air_year) >= 2
        and not _RE_REMASTER_HINT.search(base)
        and not _RE_REMASTER_HINT.search(parent)
    ):
        has_explicit_matching_non_s1 = bool(meta_season > 1 and _RE_SEASON_TAG.search(base))
        if not has_explicit_matching_non_s1:
            better = [
                s
                for s in regular_seasons.values()
                if s.season_number != meta_season and s.air_year is not None and abs(src_year - s.air_year) <= 1
            ]
            if better:
                better_str = " / ".join(f"S{s.season_number:02d}({s.air_year})" for s in better)
                return TransferInterceptDecision(
                    should_cancel=True,
                    reason_code="cross_season_year_mismatch",
                    summary=f"源片年份 {src_year} 与目标第 {meta_season} 季（{target_info.air_year}）不符，更接近 {better_str}",
                    details={
                        "src_year": src_year,
                        "target_season_year": target_info.air_year,
                        "better_seasons": [s.season_number for s in better],
                    },
                )

    return TransferInterceptDecision(should_cancel=False)


def parse_quality_from_name(text: str) -> QualityProfile:
    """从文件名或父目录名提取分辨率与动态范围等级，兼容 HDRVivid / HDR10P / DV P8。"""
    s = str(text or "")
    if _RE_4K.search(s):
        res = 3
    elif _RE_1080.search(s):
        res = 2
    elif _RE_720.search(s):
        res = 1
    else:
        res = 0

    has_hdr = bool(_RE_HDR_COMPAT.search(s))
    has_dv = bool(_RE_DV.search(s))
    has_sdr = bool(_RE_SDR.search(s))

    if has_hdr:
        dr = "hdr_compat"
    elif has_dv:
        dr = "dv_p5"
    elif has_sdr:
        dr = "sdr"
    else:
        dr = "unknown"
    return QualityProfile(resolution_rank=res, dynamic_range=dr)


def parse_quality_from_media_path(path_str: str) -> QualityProfile:
    """优先从文件名提取画质，缺失分辨率或动态范围时自动回退直接父目录补充。"""
    norm = str(path_str or "").replace("\\", "/")
    base_q = parse_quality_from_name(os.path.basename(norm))
    parent = os.path.basename(os.path.dirname(norm))
    if not parent or (base_q.resolution_rank > 0 and base_q.dynamic_range != "unknown"):
        return base_q
    par_q = parse_quality_from_name(parent)
    return QualityProfile(
        resolution_rank=base_q.resolution_rank if base_q.resolution_rank > 0 else par_q.resolution_rank,
        dynamic_range=base_q.dynamic_range if base_q.dynamic_range != "unknown" else par_q.dynamic_range,
    )


def evaluate_overwrite_check(
    *,
    src_path: str,
    existing_src_hint: str = "",
    meta_season: Optional[int] = None,
    tmdb_seasons: Sequence[TmdbSeasonInfo] = (),
) -> OverwriteDecision:
    """
    同路径覆盖前的同步裁判：
      1. 分辨率降级保护（如 4K 被 1080p 覆盖 -> 拒绝）
      2. 动态范围降级保护（如 HDR 兼容版被同/低分辨率 SDR 或纯 DV P5 覆盖 -> 拒绝）
      3. 跨年跨季覆盖保护（原片与新片年份相差 >= 2 年且 TMDB 存在对应新片年份的其它季 -> 拒绝）
    """
    if not existing_src_hint:
        return OverwriteDecision(reject_overwrite=False)

    new_q = parse_quality_from_media_path(src_path)
    old_q = parse_quality_from_media_path(existing_src_hint)

    if old_q.resolution_rank >= 2 and 0 < new_q.resolution_rank < old_q.resolution_rank:
        return OverwriteDecision(
            reject_overwrite=True,
            reason_code="quality_downgrade",
            summary="拒绝分辨率降级覆盖（新文件清晰度低于库内已有版本）",
        )

    if (
        old_q.dynamic_range == "hdr_compat"
        and new_q.dynamic_range in ("sdr", "unknown", "dv_p5")
        and (new_q.resolution_rank == 0 or old_q.resolution_rank == 0 or new_q.resolution_rank <= old_q.resolution_rank)
    ):
        kind_txt = "纯杜比视界 P5" if new_q.dynamic_range == "dv_p5" else "SDR"
        return OverwriteDecision(
            reject_overwrite=True,
            reason_code="quality_downgrade",
            summary=f"拒绝画质降级覆盖：库内已有 HDR 兼容版本，拦截 {kind_txt} 覆写",
        )

    new_yr = parse_year_from_media_path(src_path, skip_multi_season_parent=True)
    old_yr = parse_year_from_media_path(existing_src_hint, skip_multi_season_parent=True)
    if new_yr is not None and old_yr is not None and abs(new_yr - old_yr) >= 2 and tmdb_seasons and meta_season:
        regular_seasons = {s.season_number: s for s in tmdb_seasons if s.season_number > 0}
        better = [
            s
            for s in regular_seasons.values()
            if s.season_number != meta_season and s.air_year is not None and abs(new_yr - s.air_year) <= 1
        ]
        if better:
            return OverwriteDecision(
                reject_overwrite=True,
                reason_code="cross_year_same_season",
                summary=f"拒绝跨年覆写：库内第 {meta_season} 季为 {old_yr} 年源片，新文件为 {new_yr} 年，更匹配 S{better[0].season_number:02d}",
            )

    return OverwriteDecision(reject_overwrite=False)


# ------------------------------------------------------------------
# 5. 卡死下载任务检测 + 整理记录跨季审计 + 订阅异常巡检
# ------------------------------------------------------------------


def detect_stalled_torrents(
    active_torrents: Sequence[Dict[str, Any]],
    tracker_state: Dict[str, Dict[str, Any]],
    *,
    now_ts: float,
    stalled_hours: int = 72,
    min_speed_bps: float = 10240.0,
) -> Tuple[List[StalledTorrentInfo], Dict[str, Dict[str, Any]]]:
    """
    跟踪未完成下载任务进度（MoviePilot DownloaderTorrent.progress 为 0..100 百分数），
    识别持续超过 stalled_hours 无实质推进且速度 < 10 KiB/s 的卡死种子。
    """
    next_state: Dict[str, Dict[str, Any]] = {}
    stalled: List[StalledTorrentInfo] = []
    threshold_sec = max(1, stalled_hours) * 3600.0

    for t in active_torrents:
        dl_hash = str(t.get("hash") or "").strip()
        if not dl_hash:
            continue
        try:
            pct = float(t.get("progress") or 0.0)
        except (TypeError, ValueError):
            pct = 0.0
        if pct >= 99.9:
            continue
        speed = parse_speed_to_bps(t.get("dlspeed"))
        title = str(t.get("title") or t.get("name") or dl_hash).strip()
        downloader = str(t.get("downloader") or "").strip()

        prev = tracker_state.get(dl_hash)
        if prev is None or (pct - float(prev.get("progress_pct") or 0.0)) >= 0.5:
            next_state[dl_hash] = {
                "progress_pct": round(pct, 2),
                "last_progress_ts": now_ts,
                "title": title,
            }
            continue

        last_ts = float(prev.get("last_progress_ts") or now_ts)
        next_state[dl_hash] = {
            "progress_pct": float(prev.get("progress_pct") or pct),
            "last_progress_ts": last_ts,
            "title": title,
        }
        elapsed = max(0.0, now_ts - last_ts)
        if elapsed >= threshold_sec and speed < min_speed_bps:
            stalled.append(
                StalledTorrentInfo(
                    download_hash=dl_hash,
                    downloader=downloader,
                    title=title,
                    progress_pct=round(pct, 1),
                    dlspeed_bps=speed,
                    stalled_hours=round(elapsed / 3600.0, 1),
                )
            )

    stalled.sort(key=lambda x: x.stalled_hours, reverse=True)
    return stalled, next_state


def audit_transfer_history_rows(
    rows: Sequence[Dict[str, Any]],
    *,
    tmdb_seasons_by_id: Optional[Dict[int, Sequence[TmdbSeasonInfo]]] = None,
) -> List[CrossSeasonFinding]:
    """巡检近期成功整理记录，发现跨年混入、季号超界与集数超界。"""
    seasons_lookup = tmdb_seasons_by_id or {}
    grouped: Dict[Tuple[int, int], Dict[str, Any]] = {}
    out_of_range_buckets: Dict[Tuple[int, int], Dict[str, Any]] = {}
    ep_overflow_buckets: Dict[Tuple[int, int], Dict[str, Any]] = {}
    findings: List[CrossSeasonFinding] = []

    for row in rows:
        if not row.get("status"):
            continue
        if normalize_media_type(row.get("type")) != "tv":
            continue
        tid = extract_tmdb_id_from_record(row)
        season = parse_season_number(row.get("seasons"))
        if tid is None or season is None or season <= 0:
            continue

        title = str(row.get("title") or f"TMDB:{tid}").strip()
        src = str(row.get("src") or "").strip()
        dest = str(row.get("dest") or "").strip()
        src_year = parse_year_from_media_path(src, skip_multi_season_parent=True)
        max_ep = parse_max_episode(row.get("episodes"))

        key = (tid, season)
        bucket = grouped.setdefault(
            key,
            {"title": title, "years": set(), "paths": [], "count": 0},
        )
        bucket["count"] += 1
        if src_year is not None:
            bucket["years"].add(src_year)
        if src and len(bucket["paths"]) < 4 and src not in bucket["paths"]:
            bucket["paths"].append(src)

        known_seasons = seasons_lookup.get(tid)
        if known_seasons:
            season_map = {s.season_number: s for s in known_seasons if s.season_number > 0}
            if season_map and season not in season_map:
                ob = out_of_range_buckets.setdefault(
                    key,
                    {
                        "title": title,
                        "valid_min": min(season_map),
                        "valid_max": max(season_map),
                        "paths": [],
                        "count": 0,
                    },
                )
                ob["count"] += 1
                sample_p = dest or src
                if sample_p and len(ob["paths"]) < 3 and sample_p not in ob["paths"]:
                    ob["paths"].append(sample_p)
            elif season in season_map and max_ep is not None:
                ep_cnt = season_map[season].episode_count
                if ep_cnt > 0 and max_ep > ep_cnt:
                    eb = ep_overflow_buckets.setdefault(
                        key,
                        {
                            "title": title,
                            "max_ep": max_ep,
                            "ep_cnt": ep_cnt,
                            "paths": [],
                            "count": 0,
                        },
                    )
                    eb["count"] += 1
                    eb["max_ep"] = max(eb["max_ep"], max_ep)
                    sample_p = dest or src
                    if sample_p and len(eb["paths"]) < 3 and sample_p not in eb["paths"]:
                        eb["paths"].append(sample_p)

    for (tid, season), ob in out_of_range_buckets.items():
        findings.append(
            CrossSeasonFinding(
                finding_id=f"sor:{tid}:s{season:02d}",
                kind="season_out_of_range",
                tmdb_id=tid,
                title=ob["title"],
                season=season,
                summary=f"整理写入了第 {season} 季（{ob['count']} 条），但 TMDB 仅有第 {ob['valid_min']}~{ob['valid_max']} 季",
                sample_paths=tuple(ob["paths"]),
                transfer_count=int(ob["count"]),
            )
        )

    for (tid, season), eb in ep_overflow_buckets.items():
        findings.append(
            CrossSeasonFinding(
                finding_id=f"eor:{tid}:s{season:02d}",
                kind="episode_out_of_range",
                tmdb_id=tid,
                title=eb["title"],
                season=season,
                summary=f"第 {season} 季出现 E{eb['max_ep']:02d}，超出 TMDB 当季总集数（{eb['ep_cnt']} 集）",
                sample_paths=tuple(eb["paths"]),
                transfer_count=int(eb["count"]),
            )
        )

    for (tid, season), bucket in grouped.items():
        years = sorted(bucket["years"])
        if len(years) >= 2 and (years[-1] - years[0]) >= 2:
            year_span = " / ".join(str(y) for y in years)
            findings.append(
                CrossSeasonFinding(
                    finding_id=f"my:{tid}:s{season:02d}",
                    kind="multi_year_same_season",
                    tmdb_id=tid,
                    title=bucket["title"],
                    season=season,
                    summary=f"同一第 {season} 季混入了不同年份源片（{year_span}），请核查是否跨季覆盖",
                    years=tuple(years),
                    sample_paths=tuple(bucket["paths"][:3]),
                    transfer_count=int(bucket["count"]),
                )
            )

    order_map = {"season_out_of_range": 0, "episode_out_of_range": 1, "multi_year_same_season": 2}
    findings.sort(key=lambda f: (order_map.get(f.kind, 9), -f.transfer_count, f.title))
    return findings


def audit_subscriptions(
    subscriptions: Sequence[Dict[str, Any]],
    *,
    season1_episodes_by_tmdb: Optional[Dict[int, Sequence[TmdbEpisodeInfo]]] = None,
    current_year: Optional[int] = None,
) -> List[SubscriptionFinding]:
    """巡检活跃订阅：独立特效硬锁提醒 + 单季停播断层集数偏移提示。"""
    ep_lookup = season1_episodes_by_tmdb or {}
    cur_year = current_year or datetime.now().year
    findings: List[SubscriptionFinding] = []

    for sub in subscriptions:
        sub_id = int(sub.get("id") or 0)
        title = str(sub.get("name") or f"订阅#{sub_id}").strip()
        season = parse_season_number(sub.get("season"))
        effect = str(sub.get("effect") or "").strip()
        state = str(sub.get("state") or "").strip().upper()
        best_version = bool(sub.get("best_version", False))
        lack_ep = int(sub.get("lack_episode") or 0)
        total_ep = int(sub.get("total_episode") or 0)
        tid = extract_tmdb_id_from_record(sub)

        if effect and not best_version and state not in ("S", "STOPPED"):
            findings.append(
                SubscriptionFinding(
                    finding_id=f"eff:{sub_id}",
                    kind="effect_lock",
                    sub_id=sub_id,
                    title=title,
                    season=season,
                    summary=f"订阅单独限定了特效「{effect}」，可能导致非该特效的更新或完结包被跳过",
                )
            )

        if (
            not best_version
            and state not in ("S", "STOPPED")
            and tid is not None
            and season == 1
            and lack_ep > 0
            and total_ep >= 20
            and tid in ep_lookup
        ):
            est = estimate_cour_episode_offset(
                ep_lookup[tid],
                target_season=1,
                declared_season=None,
                torrent_year=cur_year,
            )
            if est is not None and est.confidence == "exact" and est.gap_days >= 120 and est.offset > 0:
                findings.append(
                    SubscriptionFinding(
                        finding_id=f"cour:{sub_id}:{est.offset}",
                        kind="multi_cour_offset_hint",
                        sub_id=sub_id,
                        title=title,
                        season=1,
                        summary=(
                            f"第 1 季当前缺 {lack_ep} 集，{est.reason}；"
                            f"若站点按新季号发种，可配合识别词 EP+{est.offset} 入库"
                        ),
                        suggested_offset=est.offset,
                    )
                )

    return findings
