"""媒体库守护核心纯逻辑：搜索订阅预配识别词、综艺专项护栏、下载预检、同步整理/覆写拦截、TMDB 分段偏移计算、四层实测校验与健康巡检。"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
import json
import math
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
# 仅在有效边界处匹配年份，排除 1920x1080 / 1920*1080 / 1920_1080 / 1920 x 1080 / 2000 kbps / 1920p 等技术参数，
# 同时保留下划线分隔片名（如 Show_Name_2024_S01E01.mkv）的年份识别
_RE_YEAR = re.compile(
    r"(?<![A-Za-z0-9xX×*])(?!(?:1920|2048)_\d{3,4}\b)(19\d{2}|20\d{2})(?![A-Za-z0-9xX×*]|\s*(?:[xX×*]\s*\d{3,4}\b|(?:kbps|mbps|fps|hz)\b)|(?:p|i)\b)",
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
    r"""((?:[?&]|(?<![A-Za-z0-9_]))["']?[A-Za-z0-9_-]*(?:api_?key|apikey|token|passkey|secret|password)["']?\s*[:=]\s*["']?)([^&\s'",;}\]]+)""",
    re.IGNORECASE,
)
_RE_COOKIE_SECRET = re.compile(
    r"""((?:[?&]|(?<![A-Za-z0-9_]))["']?[A-Za-z0-9_-]*cookie["']?\s*[:=]\s*["']?)([^\r\n'"]+)""",
    re.IGNORECASE,
)
_RE_BEARER = re.compile(
    r"((?:Authorization\s*:\s*)?(?:Bearer|Basic|Token)\s+)([A-Za-z0-9._\-+/=]{6,})",
    re.IGNORECASE,
)
_RE_URL_CREDS = re.compile(r"(://)([^\s/@:'\"]+:[^\s/@'\"]+)(@)")
_RE_REPLACEMENT_BACKREF = re.compile(r"(?<!\\)(?:\\\\)*\\(?:(\d+)|g<([^>]+)>)")
_RE_RESERVED_NAMED_GROUP = re.compile(r"\(\?P<(front|mid|back)>")
_RE_OVERLAPPING_WILDCARDS = re.compile(r"\.[*+]\s*\.[*+]")
_RE_QUANTIFIER_INNER = re.compile(r"(?<!\\)(?:[*+]|\{\d*,?\d*\})")
_RE_GENERIC_SEASON_NAME = re.compile(
    r"^(?:第\s*[0-9一二两三四五六七八九十]+\s*[季部篇]|season\s*\d+|specials?|特别篇|番外篇?)$",
    re.IGNORECASE,
)
_RE_4K_EXPLICIT = re.compile(
    r"(?<![A-Za-z0-9])(?:2160[pi]|x2160|(?:3840|4096)\s*[x×*]\s*2160|BD(?:66|100))(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_RE_4K = re.compile(r"(?<![A-Za-z0-9])(?:2160[pi]|x2160|4K(?!bps|hz)|UHD)(?![A-Za-z0-9])", re.IGNORECASE)
_RE_1080 = re.compile(r"(?<![A-Za-z0-9])(?:1080[pi]|x1080)(?![A-Za-z0-9])", re.IGNORECASE)
_RE_720 = re.compile(r"(?<![A-Za-z0-9])(?:720[pi]|x720)(?![A-Za-z0-9])", re.IGNORECASE)
_RE_HDR_COMPAT = re.compile(
    r"(?<![A-Za-z0-9])(?:HDR10\+|HDR10Plus|HDR10P|HDRVivid|HDR10|HDR|HLG|DVHDR|DoVi[\s._-]?HDR|DV[\s._-]?HDR|DoVi[\s._-]?P[78]|DV[\s._-]?P[78]|Profile[\s._-]?[78])(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_RE_DV = re.compile(r"(?<![A-Za-z0-9])(?:Dolby[\s._-]?Vision|DoVi|DV)(?![A-Za-z0-9])", re.IGNORECASE)
_RE_DV_DISC_SOURCE = re.compile(
    r"(?<![A-Za-z0-9])(?:Blu-?Ray|REMUX|BDRip|BD25|BD50|BD66|BD100|UHDBD|UHD[\s._-]?Blu-?Ray)(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_RE_WEB_SOURCE = re.compile(r"(?<![A-Za-z0-9])(?:WEB-?DL|WEB-?RIP)(?![A-Za-z0-9])", re.IGNORECASE)
_RE_SDR = re.compile(r"(?<![A-Za-z0-9])SDR(?![A-Za-z0-9])", re.IGNORECASE)

# 综艺专项识别与过滤常量（TMDB 10764=真人秀/Reality，10767=脱口秀/Talk）
VARIETY_GENRE_IDS = frozenset({10764, 10767})
_VARIETY_CATEGORY_KEYWORDS = ("综艺", "綜藝", "真人秀", "脱口秀", "脫口秀", "reality", "talk")
_VARIETY_EXTRA_CN_PAIRS: Tuple[Tuple[str, ...], ...] = (
    ("纯享", "純享"),
    ("加更",),
    ("花絮",),
    ("先导", "先導"),
    ("预告", "預告"),
    ("番外",),
    ("衍生",),
    ("未播",),
    ("精编", "精編"),
    ("幕后", "幕後"),
    ("陪看",),
    ("超前营业", "超前營業"),
    ("超前聚会", "超前聚會"),
    ("直拍",),
    ("特辑", "特輯"),
    ("抢先看", "搶先看"),
    ("售后", "售後"),
    ("直播版",),
    ("特别企划", "特別企劃"),
)
_VARIETY_EXTRA_CN_TOKENS: Tuple[str, ...] = tuple(tok for grp in _VARIETY_EXTRA_CN_PAIRS for tok in grp)
_VARIETY_EXTRA_EN_TOKENS: Tuple[str, ...] = (
    "Pure",
    "Plus",
    "Extras",
    "Extra",
    "Featurettes",
    "Featurette",
    "Trailers",
    "Trailer",
    "Bonus",
    "Behind.The.Scenes",
    "Preview",
    "Pilot",
    "Aftershow",
    "Spinoff",
    "Recap",
)
_RE_STREAMING_PLUS_BRANDS = re.compile(
    r"(?<![A-Za-z0-9])(?:HDR10|Dolby[\s._-]*Digital|Digital|DD|DTS|Disney|Paramount|Apple[\s._-]*TV|Discovery|ESPN|BET|AMC|MGM|MGTV|Mango)[\s._-]*Plus(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_RE_VARIETY_MAIN_OVERRIDE = re.compile(r"(?<!非)正片")
_RE_CALENDAR_DATE = re.compile(r"(?<![A-Za-z0-9])(19\d{2}|20[0-3]\d)(?P<dsep>[._-]?)([01]\d)(?P=dsep)([0-3]\d)(?![A-Za-z0-9])")
_RE_VARIETY_PART_CN_PERIOD = re.compile(
    r"第\s*(\d{1,3})\s*[期集话話]\s*[.\s_(\[【（-]*([上中下])(?:[集部篇])?(?![\u4e00-\u9fff0-9])"
)
_RE_VARIETY_PART_EP_CN = re.compile(
    r"(?<![A-Za-z0-9])(?:S\d{1,2})?E(?:P)?(\d{1,3})[.\s_(\[【（-]*([上中下])(?:[集部篇])?(?![\u4e00-\u9fff0-9])",
    re.IGNORECASE,
)
_RE_VARIETY_PART_EP_EN = re.compile(
    r"(?<![A-Za-z0-9])(?:S\d{1,2})?E(?:P)?(\d{1,3})[.\s_-]*(?:Part|Pt)[.\s_-]*0?([1-3])(?![0-9A-Za-z])",
    re.IGNORECASE,
)
_RE_VARIETY_PART_EP_AB = re.compile(
    r"(?<![A-Za-z0-9])(?:S\d{1,2})?E(?:P)?(\d{1,3})([AB])(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_RE_VARIETY_PART_DATE = re.compile(
    r"(?<![A-Za-z0-9])(?:19\d{2}|20[0-3]\d)(?P<dsep>[._-]?)([01]\d)(?P=dsep)([0-3]\d)[.\s_(\[【（-]*(?:(?P<cn>[上中下])|(?:Part|Pt)[.\s_-]*0?(?P<en>[1-3]))(?![0-9A-Za-z\u4e00-\u9fff])",
    re.IGNORECASE,
)
_RE_TMDB_SPLIT_UPPER = re.compile(r"(?:[（(\[【\s._-]|第\s*\d+\s*[期集])[上](?:[集部篇）)\]】\s._\-:：]|$)|(?<![A-Za-z0-9])Part[\s._-]*0?1(?![0-9])", re.IGNORECASE)
_RE_TMDB_SPLIT_LOWER = re.compile(r"(?:[（(\[【\s._-]|第\s*\d+\s*[期集])[下](?:[集部篇）)\]】\s._\-:：]|$)|(?<![A-Za-z0-9])Part[\s._-]*0?2(?![0-9])", re.IGNORECASE)
_RE_TMDB_PILOT_TITLE = re.compile(r"先导|先導|超前|序章|第\s*0\s*[期集]|EP\s*00\b|\bPilot\b", re.IGNORECASE)
_RE_TMDB_EP1_TITLE = re.compile(r"第\s*(?:0?1|一)\s*[期集]|(?<![A-Za-z0-9])E(?:P)?0?1(?![0-9])", re.IGNORECASE)
_RE_TMDB_PLUS_TITLE = re.compile(r"加更|加长|加長|(?<![A-Za-z0-9])Plus(?![A-Za-z0-9])", re.IGNORECASE)
_RE_LEADING_GLOBAL_FLAGS = re.compile(r"^\(\?([aiLmsux]+)\)(.*)$", re.DOTALL)


def sanitize_secret_text(text: str, extra_secrets: Sequence[str] = ()) -> str:
    """脱敏日志或页面错误中的敏感凭据（含 URL 凭据、JSON/引号键值、带前缀密钥、Bearer/Basic 与多段 Cookie）。"""
    cleaned = str(text or "")
    for secret in extra_secrets:
        s = str(secret or "").strip()
        if len(s) >= 4:
            cleaned = cleaned.replace(s, "***")
    cleaned = _RE_URL_CREDS.sub(r"\1***:***\3", cleaned)
    cleaned = _RE_COOKIE_SECRET.sub(r"\1***", cleaned)
    cleaned = _RE_SECRET_QS.sub(r"\1***", cleaned)
    cleaned = _RE_BEARER.sub(r"\1***", cleaned)
    return cleaned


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
    enable_rename_align: bool = True
    enable_duplicate_folder_guard: bool = True
    enable_subscribe_prerule: bool = True
    enable_smart_sub_rules: bool = False
    auto_unblock_subs: bool = True
    enable_pt_probe_for_llm: bool = True
    enable_variety_guard: bool = True
    enable_variety_learning: bool = True
    auto_pause_mismatch: bool = True
    auto_apply_rules: bool = True
    auto_retransfer_healed: bool = True
    enable_strm_sync: bool = False
    enable_transfer_retry: bool = True
    transfer_retry_interval_minutes: int = 30
    transfer_retry_max_attempts: int = 3
    transfer_retry_max_per_run: int = 5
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
    is_variety: bool = False
    media_alt_titles: Tuple[str, ...] = ()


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
class VarietyPartHint:
    period_num: Optional[int]
    part_index: int  # 1, 2, or 3
    part_label: str  # "Part1" | "Part2" | "Part3"
    raw_token: str


# ------------------------------------------------------------------
# 0.5 综艺专项识别、非正片过滤、日期映射与上下集拆分策略
# ------------------------------------------------------------------


def is_variety_media(
    *,
    genre_ids: Sequence[Any] = (),
    category: str = "",
    tmdb_info: Optional[Dict[str, Any]] = None,
) -> bool:
    """判断剧集是否为综艺/真人秀/脱口秀（仅依 TMDB genre_ids 10764/10767 或宿主明确分类，避免误伤常规剧/纪录片）。"""
    ids: Set[int] = set()
    for g in genre_ids or ():
        try:
            ids.add(int(g))
        except (TypeError, ValueError):
            pass
    if isinstance(tmdb_info, dict):
        for g in tmdb_info.get("genre_ids") or ():
            try:
                ids.add(int(g))
            except (TypeError, ValueError):
                pass
        for g in tmdb_info.get("genres") or ():
            if isinstance(g, dict) and g.get("id") is not None:
                try:
                    ids.add(int(g["id"]))
                except (TypeError, ValueError):
                    pass
    if ids & VARIETY_GENRE_IDS:
        return True
    cat_l = str(category or "").strip().lower()
    if cat_l and any(k in cat_l for k in _VARIETY_CATEGORY_KEYWORDS):
        return True
    return False


def classify_variety_extra_tag(
    text: str,
    *,
    show_titles: Sequence[str] = (),
    allow_main_override: bool = True,
    extra_learned_tokens: Sequence[str] = (),
) -> str:
    """
    判断综艺文件名/种子标题是否属于非正片（纯享/加更/花絮/先导/衍生/陪看等 + 已通过零误伤回归的自学习词条）。
    自动剥离节目本身片名与 HDR10+/Dolby Digital Plus/Disney+ 等音视频和流媒体厂牌，避免自撞与误伤。
    命中返回具体标签，正片返回空串。
    """
    raw = str(text or "").strip()
    if not raw:
        return ""
    cleaned = raw
    for title in show_titles:
        t = str(title or "").strip()
        if len(t) >= 2:
            cleaned = re.sub(re.escape(t), " ", cleaned, flags=re.IGNORECASE)
    if allow_main_override and _RE_VARIETY_MAIN_OVERRIDE.search(cleaned):
        return ""
    cleaned_no_brands = _RE_STREAMING_PLUS_BRANDS.sub(" ", cleaned)

    for tok in _VARIETY_EXTRA_CN_TOKENS:
        if tok in cleaned_no_brands:
            return tok

    for tok in _VARIETY_EXTRA_EN_TOKENS:
        pat = re.escape(tok).replace(r"\.", r"[\s._-]+")
        if re.search(rf"(?<![A-Za-z0-9]){pat}(?![A-Za-z0-9])", cleaned_no_brands, re.IGNORECASE):
            return tok

    for tok in extra_learned_tokens or ():
        t = str(tok or "").strip()
        if not t:
            continue
        if all("\u4e00" <= ch <= "\u9fff" for ch in t):
            if t in cleaned_no_brands:
                return t
        else:
            segs = [re.escape(seg) for seg in re.split(r"[\s._-]+", t) if seg]
            if not segs:
                continue
            pat = r"[\s._-]+".join(segs)
            if re.search(rf"(?<![A-Za-z0-9]){pat}(?![A-Za-z0-9])", cleaned_no_brands, re.IGNORECASE):
                return t
    return ""


def _wrap_regex_branch(pattern: str) -> str:
    """将正则分支安全包装为非捕获组，自动把行首全局标志 (?i) 转换为局部作用域 (?i:...) 防止 Python 3.11+ 报错。"""
    p = str(pattern or "").strip()
    if not p:
        return ""
    m = _RE_LEADING_GLOBAL_FLAGS.match(p)
    if m:
        return f"(?{m.group(1)}:{m.group(2)})"
    return f"(?:{p})"


def has_scrapable_variety_plus_specials(
    s0_episodes: Sequence[TmdbEpisodeInfo],
    *,
    season_number: Optional[int] = None,
) -> bool:
    """
    判断 TMDB Season 0（特别篇）是否持续维护了该综艺的「加更/Plus」词条（可正常刮削入库）：
      - 若指定季号在 S00 中已有 >= 2 条「第N季...加更/Plus」，或 S00 累计 >= 3 条「加更/Plus」，判定为可正常刮削；
      - 否则判定为不可稳定刮削，订阅阶段继续排除加更避免污染或无元数据。
    """
    if not s0_episodes:
        return False
    plus_eps = [e for e in s0_episodes if e.name and _RE_TMDB_PLUS_TITLE.search(e.name)]
    if len(plus_eps) >= 3:
        return True
    if season_number is not None and season_number >= 1:
        s_pat = re.compile(rf"第\s*0?{int(season_number)}\s*季|(?<![A-Za-z0-9])S0?{int(season_number)}(?![0-9])", re.IGNORECASE)
        season_hits = [e for e in plus_eps if s_pat.search(e.name)]
        if len(season_hits) >= 2:
            return True
    return False


def match_variety_plus_special_episode(
    filename: str,
    *,
    season_number: int,
    episode_number: Optional[int],
    s0_episodes: Sequence[TmdbEpisodeInfo],
    file_date: Optional[date] = None,
) -> Optional[TmdbEpisodeInfo]:
    """
    当综艺「加更/Plus」文件误入正片季时，尝试在 TMDB Season 0 中寻找唯一对应的加更特别篇用于安全改道入库：
      1. 优先按文件名播出日期在 S00 加更条目中精确唯一匹配；
      2. 次选按「第{season}季 + 第{episode}期 + 加更」唯一匹配（出现多条如「加更」与「还有加更」时不瞎猜，返回 None 保持拦截）。
    """
    if not s0_episodes or season_number <= 0:
        return None
    plus_eps = [e for e in s0_episodes if e.episode_number > 0 and e.name and _RE_TMDB_PLUS_TITLE.search(e.name)]
    if not plus_eps:
        return None

    eff_date = file_date or extract_air_date_from_filename(filename)
    if eff_date is not None:
        matched = match_variety_episode_by_date(eff_date, plus_eps, max_day_diff=0)
        if matched is not None:
            return matched

    if episode_number is not None and episode_number > 0:
        s_pat = re.compile(rf"第\s*0?{int(season_number)}\s*季|(?<![A-Za-z0-9])S0?{int(season_number)}(?![0-9])", re.IGNORECASE)
        e_pat = re.compile(rf"第\s*0?{int(episode_number)}\s*[期集]|(?<![A-Za-z0-9])E(?:P)?0?{int(episode_number)}(?![0-9])", re.IGNORECASE)
        hits = [e for e in plus_eps if s_pat.search(e.name) and e_pat.search(e.name)]
        if len(hits) == 1:
            return hits[0]
    return None


def build_variety_exclude_for_show(
    *,
    cn_title: str = "",
    en_title: str = "",
    existing_default_exclude: str = "",
    allow_plus: bool = False,
    extra_learned_tokens: Sequence[str] = (),
) -> str:
    """
    为综艺订阅生成防误伤的非正片排除正则：
      - 自动剔除出现在该综艺自身中英文片名里的词（含简繁成对与分隔符归一化），绝不屏蔽自己；
      - 合并已通过 200 条正片零误伤回归的自学习词条；
      - 当 allow_plus=True（TMDB Season 0 持续维护了加更可正常刮削）时放行「加更/Plus」；
      - Plus 词前加流媒体厂牌与音视频编码负向回顾，不误杀 HDR10.Plus / Dolby.Digital.Plus / Disney.Plus 等；
      - 若宿主配置了全局默认订阅排除词，安全转换行首全局标志并合并保留，返回前用 re.compile 校验。
    """
    cn_l = str(cn_title or "").strip()
    en_norm = re.sub(r"[\s._-]+", " ", str(en_title or "").strip()).lower()

    cn_kept: List[str] = []
    for grp in _VARIETY_EXTRA_CN_PAIRS:
        if allow_plus and "加更" in grp:
            continue
        if any(tok in cn_l for tok in grp):
            continue
        cn_kept.extend(grp)

    en_kept: List[str] = []
    for tok in _VARIETY_EXTRA_EN_TOKENS:
        if allow_plus and tok == "Plus":
            continue
        tok_plain = tok.replace(".", " ").lower()
        if tok_plain in en_norm:
            continue
        if tok == "Plus":
            en_kept.append(
                r"(?<!HDR10.)(?<!Digital.)(?<!DD.)(?<!DTS.)(?<!Disney.)(?<!Paramount.)"
                r"(?<!TV.)(?<!Discovery.)(?<!ESPN.)(?<!BET.)(?<!AMC.)(?<!MGM.)Plus"
            )
        else:
            en_kept.append(re.escape(tok).replace(r"\.", r"[\s._-]+"))

    for raw_t in extra_learned_tokens or ():
        t = str(raw_t or "").strip()
        if not t:
            continue
        if all("\u4e00" <= ch <= "\u9fff" for ch in t):
            if t not in cn_l and t not in cn_kept:
                cn_kept.append(re.escape(t))
        else:
            t_plain = re.sub(r"[\s._-]+", " ", t).lower()
            if t_plain not in en_norm:
                segs = [re.escape(seg) for seg in re.split(r"[\s._-]+", t) if seg]
                if segs:
                    ep = r"[\s._-]+".join(segs)
                    if ep not in en_kept:
                        en_kept.append(ep)

    parts: List[str] = []
    if cn_kept:
        parts.append("|".join(cn_kept))
    if en_kept:
        parts.append(rf"(?i:(?<![A-Za-z0-9])(?:{'|'.join(en_kept)})(?![A-Za-z0-9]))")
    variety_regex = "|".join(parts)
    if not variety_regex:
        return str(existing_default_exclude or "").strip()

    default_ex = str(existing_default_exclude or "").strip()
    if default_ex:
        if variety_regex in default_ex:
            return default_ex
        merged = f"{_wrap_regex_branch(default_ex)}|(?:{variety_regex})"
        try:
            re.compile(merged, re.IGNORECASE)
            return merged
        except re.error:
            pass
    try:
        re.compile(variety_regex, re.IGNORECASE)
        return variety_regex
    except re.error:
        return default_ex


def extract_air_date_from_filename(text: str) -> Optional[date]:
    """从综艺文件名提取完整播出日期（YYYYMMDD / YYYY-MM-DD / YYYY.MM.DD，要求分隔符一致且不误匹配 2025.0720p 或哈希）。"""
    s = str(text or "")
    for m in _RE_CALENDAR_DATE.finditer(s):
        y, mo, d = int(m.group(1)), int(m.group(3)), int(m.group(4))
        if 1990 <= y <= 2035 and 1 <= mo <= 12 and 1 <= d <= 31:
            try:
                return date(y, mo, d)
            except ValueError:
                continue
    return None


def match_variety_episode_by_date(
    file_date: date,
    episodes: Sequence[TmdbEpisodeInfo],
    *,
    max_day_diff: int = 1,
) -> Optional[TmdbEpisodeInfo]:
    """
    将综艺文件名里的播出日期与 TMDB 分集 air_date 对齐：
      - 优先精确匹配当天（diff == 0），且仅当该日唯一对应 1 集时返回（避免上/下两集同日播出时瞎猜）；
      - 无精确匹配时再检查 ±max_day_diff 天（如抢先看/时区差 1 天），同样要求唯一命中。
    """
    exact: List[TmdbEpisodeInfo] = []
    near: List[Tuple[int, TmdbEpisodeInfo]] = []
    for ep in episodes:
        ep_date = _parse_iso_date(ep.air_date)
        if ep_date is None:
            continue
        diff = abs((ep_date - file_date).days)
        if diff == 0:
            exact.append(ep)
        elif diff <= max_day_diff:
            near.append((diff, ep))
    if len(exact) == 1:
        return exact[0]
    if len(exact) > 1:
        return None
    if len(near) == 1:
        return near[0][1]
    return None


def extract_variety_part_from_filename(filename: str) -> Optional[VarietyPartHint]:
    """从综艺文件名提取「上/中/下」「Part1/2/3」「A/B」等单期分段标记，确保上/中/下三段标识互不碰撞。"""
    base = os.path.basename(str(filename or "").replace("\\", "/"))
    if not base:
        return None

    def _cn_part_idx(ch: str) -> Tuple[int, str]:
        if ch == "上":
            return 1, "Part1"
        if ch == "中":
            return 3, "PartMid"
        return 2, "Part2"

    m = _RE_VARIETY_PART_CN_PERIOD.search(base)
    if m:
        p_idx, p_lbl = _cn_part_idx(m.group(2))
        return VarietyPartHint(period_num=int(m.group(1)), part_index=p_idx, part_label=p_lbl, raw_token=m.group(2))

    m2 = _RE_VARIETY_PART_EP_CN.search(base)
    if m2:
        p_idx, p_lbl = _cn_part_idx(m2.group(2))
        return VarietyPartHint(period_num=int(m2.group(1)), part_index=p_idx, part_label=p_lbl, raw_token=m2.group(2))

    m3 = _RE_VARIETY_PART_EP_EN.search(base)
    if m3:
        idx = int(m3.group(2))
        return VarietyPartHint(period_num=int(m3.group(1)), part_index=idx, part_label=f"Part{idx}", raw_token=f"Part{idx}")

    m4 = _RE_VARIETY_PART_EP_AB.search(base)
    if m4:
        ch = m4.group(2).upper()
        idx = 1 if ch == "A" else 2
        return VarietyPartHint(period_num=int(m4.group(1)), part_index=idx, part_label=f"Part{idx}", raw_token=ch)

    m5 = _RE_VARIETY_PART_DATE.search(base)
    if m5:
        cn_tok = m5.group("cn")
        if cn_tok:
            p_idx, p_lbl = _cn_part_idx(cn_tok)
            return VarietyPartHint(period_num=None, part_index=p_idx, part_label=p_lbl, raw_token=cn_tok)
        idx = int(m5.group("en"))
        return VarietyPartHint(period_num=None, part_index=idx, part_label=f"Part{idx}", raw_token=f"Part{idx}")

    return None


def detect_tmdb_variety_split_strategy(episodes: Sequence[TmdbEpisodeInfo]) -> str:
    """
    分析 TMDB 综艺当季分集是按「每期拆上/下两集（split_two）」还是「每期 1 集（single）」建档。
    兼容新季首周仅有 2~3 集时的上下拆集识别；仅有 1 集时返回 unknown 不盲判。
    """
    valid = sorted([e for e in episodes if e.episode_number > 0], key=lambda e: e.episode_number)
    if len(valid) < 2:
        return "unknown"

    paired_hits = 0
    i = 0
    while i + 1 < len(valid):
        n1 = str(valid[i].name or "")
        n2 = str(valid[i + 1].name or "")
        if _RE_TMDB_SPLIT_UPPER.search(n1) and _RE_TMDB_SPLIT_LOWER.search(n2):
            paired_hits += 1
            i += 2
            continue
        i += 1
    if (len(valid) <= 3 and paired_hits >= 1) or (paired_hits >= 2 and (paired_hits * 2) / len(valid) >= 0.4):
        return "split_two"
    return "single"


def is_tmdb_episode_pilot(episodes: Sequence[TmdbEpisodeInfo], episode_number: int) -> bool:
    """判断 TMDB 指定集号本身标题是否为先导片/超前聚会等特别开篇，用于统一放行合法的先导片 E01。"""
    for ep in episodes:
        if ep.episode_number == episode_number and ep.name and _RE_TMDB_PILOT_TITLE.search(ep.name):
            return True
    return False


def detect_variety_pilot_offset(episodes: Sequence[TmdbEpisodeInfo]) -> Optional[Tuple[int, str]]:
    """
    检测 TMDB 是否把「先导片/超前」编成了第 1 集，导致第 1 期正片落到第 2 集（整季需 +1 偏移）。
    """
    by_num = {e.episode_number: e for e in episodes if e.episode_number > 0}
    e1 = by_num.get(1)
    e2 = by_num.get(2)
    if not e1 or not e2:
        return None
    n1 = str(e1.name or "").strip()
    n2 = str(e2.name or "").strip()
    if n1 and n2 and _RE_TMDB_PILOT_TITLE.search(n1) and _RE_TMDB_EP1_TITLE.search(n2) and not _RE_TMDB_PILOT_TITLE.search(n2):
        return (1, f"TMDB 第 1 集为「{n1}」，第 2 集才是「{n2}」，正片集号相对站点期号整体 +1")
    return None


def resolve_variety_split_target(
    *,
    part_hint: VarietyPartHint,
    file_date: Optional[date],
    tmdb_episodes: Sequence[TmdbEpisodeInfo],
    meta_begin_episode: Optional[int],
    meta_part: str = "",
) -> Optional[Tuple[int, str, str]]:
    """
    结合 TMDB 分集策略决定综艺「上/下」分段文件的正确落位，返回 (target_episode, target_part, reason) 或 None（无需干预）：
      - 仅当建档策略明确为 split_two 或 single 时介入（unknown 不盲猜）；
      - split_two：按日期同日两集或期号×2 精确定位到对应单集（仅在集号不等时拦截，不因已有 meta_part 陷入重整死循环，且绝不把「中」塞进两集槽位）；
      - single：保留目标期号，若 MoviePilot 未保留分段标识（meta_part 为空）则补上 Part1/Part2/PartMid 防互相覆盖。
    """
    if not tmdb_episodes:
        return None
    strategy = detect_tmdb_variety_split_strategy(tmdb_episodes)
    if strategy == "unknown":
        return None
    valid = sorted([e for e in tmdb_episodes if e.episode_number > 0], key=lambda e: e.episode_number)
    if not valid:
        return None
    pilot = detect_variety_pilot_offset(valid)
    pilot_shift = pilot[0] if pilot else 0

    if strategy == "split_two":
        if part_hint.raw_token == "中" or part_hint.part_index not in (1, 2):
            return None
        # 优先按播出日期同日两集精确配对
        if file_date is not None:
            same_day = [e for e in valid if _parse_iso_date(e.air_date) == file_date]
            if len(same_day) == 2:
                chosen = same_day[part_hint.part_index - 1]
                if chosen.episode_number != meta_begin_episode:
                    return (
                        chosen.episode_number,
                        "",
                        f"TMDB 按上下拆集建档，{file_date.isoformat()} {part_hint.raw_token} 对应 E{chosen.episode_number:02d}",
                    )
                return None

        # 次选按期号映射：第 N 期上 -> pilot_shift + 2N-1，第 N 期下 -> pilot_shift + 2N
        if part_hint.period_num is not None and part_hint.period_num >= 1:
            expected_ep = pilot_shift + (part_hint.period_num - 1) * 2 + part_hint.part_index
            valid_nums = {e.episode_number for e in valid}
            if expected_ep in valid_nums and expected_ep != meta_begin_episode:
                return (
                    expected_ep,
                    "",
                    f"TMDB 按上下拆集建档，第 {part_hint.period_num} 期{part_hint.raw_token} 应映射至 E{expected_ep:02d}",
                )
        return None

    # single 策略：每期 1 集，未保留 Part 标记时补齐 Part1/Part2/PartMid 防止上/中/下互相覆盖
    target_ep: Optional[int] = None
    if file_date is not None:
        matched = match_variety_episode_by_date(file_date, valid, max_day_diff=1)
        if matched is not None:
            target_ep = matched.episode_number
    if target_ep is None:
        base_ep = part_hint.period_num if part_hint.period_num is not None else meta_begin_episode
        if base_ep is not None:
            target_ep = base_ep + pilot_shift if (pilot_shift and part_hint.period_num is not None) else base_ep

    if target_ep is None:
        return None
    if not str(meta_part or "").strip():
        return (
            target_ep,
            part_hint.part_label,
            f"TMDB 每期合并为 1 集，文件名带「{part_hint.raw_token}」但未保留分段标识，补齐 {part_hint.part_label} 防止上下集互相覆盖",
        )
    if meta_begin_episode is not None and target_ep != meta_begin_episode:
        return (
            target_ep,
            part_hint.part_label,
            f"综艺分段期号应对应 E{target_ep:02d}-{part_hint.part_label}",
        )
    return None


# ------------------------------------------------------------------
# 1. 下载前确定性预检（快速筛选可疑种子，正常下载 0 大模型消耗）
# ------------------------------------------------------------------


def precheck_torrent_candidate(
    candidate: TorrentCandidate,
    tmdb_seasons: Sequence[TmdbSeasonInfo],
    *,
    extra_learned_tokens: Sequence[str] = (),
) -> List[PrecheckSignal]:
    """对新加入下载器的剧集种子执行确定性预检，返回异常信号列表。"""
    if candidate.media_type != "tv":
        return []

    signals: List[PrecheckSignal] = []
    # 综艺非正片混入正片季预检（区分主标题强命中与仅副标题提及，避免副标题「含彩蛋/下期预告」误暂停正片）
    if candidate.is_variety and (candidate.meta_season is None or candidate.meta_season > 0):
        show_titles = [t for t in (candidate.media_title, *candidate.media_alt_titles) if t]
        title_tag = classify_variety_extra_tag(
            candidate.torrent_title,
            show_titles=show_titles,
            extra_learned_tokens=extra_learned_tokens,
        )
        sub_tag = (
            ""
            if title_tag
            else classify_variety_extra_tag(
                candidate.torrent_subtitle,
                show_titles=show_titles,
                extra_learned_tokens=extra_learned_tokens,
            )
        )
        if title_tag:
            signals.append(
                PrecheckSignal(
                    code="variety_non_main_content",
                    severity="high",
                    summary=f"检测到综艺非正片（{title_tag}）被识别进正片季，可能挤占正片集数或覆盖正片",
                    details={"extra_tag": title_tag, "meta_season": candidate.meta_season, "subtitle_only": False},
                )
            )
        elif sub_tag:
            signals.append(
                PrecheckSignal(
                    code="variety_non_main_content",
                    severity="medium",
                    summary=f"种子副标题包含综艺非正片特征（{sub_tag}），建议核查是否为正片",
                    details={"extra_tag": sub_tag, "meta_season": candidate.meta_season, "subtitle_only": True},
                )
            )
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
    is_variety: bool = False,
    show_titles: Sequence[str] = (),
    tmdb_season_episodes: Sequence[TmdbEpisodeInfo] = (),
    meta_part: str = "",
    extra_learned_tokens: Sequence[str] = (),
) -> TransferInterceptDecision:
    """
    毫秒级同步整理前判定（纯内存逻辑，0 阻塞，低误报设计）：
      1. 目标季在 TMDB 不存在（如 S05E11 / 芙莉莲 S02E01）
      2. 综艺专项护栏（仅在 is_variety=True 时激活）：
         - 非正片（纯享/加更/花絮/先导/衍生等）试图写入正片季（Season 1+）时秒拦（若 TMDB 当集本身即先导片则放行）；
         - 日期命名（YYYYMMDD）与 TMDB air_date 映射不符时秒拦并给出准确集号；
         - 单期上/下分段与 TMDB 建档策略不符（拆两集需重算集号，或合 1 集缺失 Part 标记防覆盖）时秒拦；
      3. 目标集数超过 TMDB 当季总集数（如 E34 > 10 / S01E44 > 30）
      4. 源片年份与目标季首播年相差 >= 2 年且 TMDB 存在更匹配的季（跳过多季合集父目录与 BluRay 重制版）
      5. 文件名/父目录开头包含明确数字续集指向 TMDB 另一有效季（排除国语2.0/杜比5.1 与 Part/Cour）
    """
    if not tmdb_seasons or meta_season is None or meta_season <= 0:
        return TransferInterceptDecision(should_cancel=False)

    regular_seasons = {s.season_number: s for s in tmdb_seasons if s.season_number > 0}
    if not regular_seasons:
        return TransferInterceptDecision(should_cancel=False)

    norm = str(src_path or "").replace("\\", "/")
    base = os.path.basename(norm)
    parent = os.path.basename(os.path.dirname(norm))

    # 1. 目标季号超出 TMDB 有效季清单
    if meta_season not in regular_seasons:
        return TransferInterceptDecision(
            should_cancel=True,
            reason_code="season_not_in_tmdb",
            summary=f"文件被识别为第 {meta_season} 季，但 TMDB 仅有第 {min(regular_seasons)}~{max(regular_seasons)} 季",
            details={"meta_season": meta_season, "valid_seasons": sorted(regular_seasons)},
        )

    # 2. 综艺专项同步护栏（非正片入正片季 / 日期命名映射 / 上下分段策略对齐）
    if is_variety:
        # 2a. 仅检查文件名（不检查父目录，因为多组会把正片与纯享/加更放在同一个父目录下）
        extra_tag = classify_variety_extra_tag(base, show_titles=show_titles, extra_learned_tokens=extra_learned_tokens)
        if extra_tag:
            # 若 TMDB 当集标题本身就包含该标签（例如 TMDB 明确把先导片编成 E01），则视为合法正片位不误拦
            ep_title_allows = False
            if meta_begin_episode is not None and tmdb_season_episodes:
                ep_map = {e.episode_number: e for e in tmdb_season_episodes}
                cur_ep = ep_map.get(meta_begin_episode)
                if cur_ep and cur_ep.name:
                    if extra_tag.lower() in cur_ep.name.lower() or (
                        extra_tag in ("先导", "先導", "Pilot") and _RE_TMDB_PILOT_TITLE.search(cur_ep.name)
                    ):
                        ep_title_allows = True
            if not ep_title_allows:
                return TransferInterceptDecision(
                    should_cancel=True,
                    reason_code="variety_extra_in_main_season",
                    summary=f"拦截综艺非正片（{extra_tag}）写入第 {meta_season} 季正片目录，防止挤占或覆盖正片",
                    details={"extra_tag": extra_tag, "meta_season": meta_season, "meta_episode": meta_begin_episode},
                )

        file_date = extract_air_date_from_filename(base)
        part_hint = extract_variety_part_from_filename(base)

        # 2b. 单期上/中/下或 Part 分段策略对齐（优先于纯日期匹配，因为上/下两集常共享同一播出日期）
        if part_hint is not None and tmdb_season_episodes:
            split_res = resolve_variety_split_target(
                part_hint=part_hint,
                file_date=file_date,
                tmdb_episodes=tmdb_season_episodes,
                meta_begin_episode=meta_begin_episode,
                meta_part=meta_part,
            )
            if split_res is not None:
                target_ep, target_part, split_reason = split_res
                return TransferInterceptDecision(
                    should_cancel=True,
                    reason_code="variety_part_split_mismatch",
                    summary=split_reason,
                    details={
                        "meta_season": meta_season,
                        "meta_episode": meta_begin_episode,
                        "target_episode": target_ep,
                        "target_part": target_part,
                        "raw_token": part_hint.raw_token,
                    },
                )

        # 2c. 无显式集号标签且非多集文件的日期命名（如 20250412）按 TMDB air_date 精确对齐
        is_multi_ep = bool(
            meta_begin_episode is not None and meta_end_episode is not None and meta_end_episode > meta_begin_episode
        )
        if (
            file_date is not None
            and tmdb_season_episodes
            and not is_multi_ep
            and not _RE_EPISODE_RANGE.search(base)
            and not _RE_EPISODE_ONLY.search(base)
        ):
            matched_ep = match_variety_episode_by_date(file_date, tmdb_season_episodes, max_day_diff=1)
            if matched_ep is not None and matched_ep.episode_number != meta_begin_episode:
                return TransferInterceptDecision(
                    should_cancel=True,
                    reason_code="variety_date_episode_mismatch",
                    summary=(
                        f"综艺日期 {file_date.isoformat()} 对应 TMDB 第 {meta_season} 季 E{matched_ep.episode_number:02d}"
                        + (f"（原识别为 E{meta_begin_episode:02d}）" if meta_begin_episode else "（原未识别出集号）")
                    ),
                    details={
                        "meta_season": meta_season,
                        "meta_episode": meta_begin_episode,
                        "file_date": file_date.isoformat(),
                        "target_episode": matched_ep.episode_number,
                    },
                )

    target_info = regular_seasons[meta_season]
    max_ep = max([ep for ep in (meta_begin_episode, meta_end_episode) if isinstance(ep, int) and ep > 0], default=None)

    # 3. 集数超出 TMDB 当季总集数
    if target_info.episode_count > 0 and max_ep is not None and max_ep > target_info.episode_count:
        return TransferInterceptDecision(
            should_cancel=True,
            reason_code="episode_out_of_range",
            summary=f"集数 E{max_ep:02d} 超出 TMDB 第 {meta_season} 季总集数（{target_info.episode_count} 集）",
            details={"meta_season": meta_season, "max_episode": max_ep, "tmdb_episode_count": target_info.episode_count},
        )

    if applied_words:
        return TransferInterceptDecision(should_cancel=False)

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
        has_explicit_matching_non_s1 = bool(
            meta_season > 1 and any(int(m.group(1)) == meta_season for m in _RE_SEASON_TAG.finditer(base))
        )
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
    """
    从文件名或父目录名提取分辨率与动态范围等级：
      - 显式 2160p/x2160/BD66/BD100 优先判为 4K，避免 UHD.BluRay.1080p 被裸 UHD 误判成 4K；
      - 蓝光/Remux 来源的杜比视界（非 WEB-DL）必含 HDR10 基础层（Profile 7/8.1），按 hdr_compat 处理；
      - 仅无 HDR 标记且非蓝光/Remux 的流媒体杜比视界判为 dv_p5。
    """
    s = str(text or "")
    if _RE_4K_EXPLICIT.search(s):
        res = 3
    elif _RE_1080.search(s):
        res = 2
    elif _RE_720.search(s):
        res = 1
    elif _RE_4K.search(s):
        res = 3
    else:
        res = 0

    has_hdr = bool(_RE_HDR_COMPAT.search(s))
    has_dv = bool(_RE_DV.search(s))
    has_disc = bool(_RE_DV_DISC_SOURCE.search(s))
    has_web = bool(_RE_WEB_SOURCE.search(s))
    has_sdr = bool(_RE_SDR.search(s))

    if has_hdr or (has_dv and has_disc and not has_web):
        dr = "hdr_compat"
    elif has_dv:
        dr = "dv_p5"
    elif has_sdr:
        dr = "sdr"
    else:
        dr = "unknown"
    return QualityProfile(resolution_rank=res, dynamic_range=dr)


def parse_quality_from_media_path(path_str: str) -> QualityProfile:
    """优先从文件名提取画质，缺失分辨率/动态范围或仅判为 dv_p5 时回退直接父目录补充（如父目录标明 BluRay/HDR）。"""
    norm = str(path_str or "").replace("\\", "/")
    base_q = parse_quality_from_name(os.path.basename(norm))
    parent = os.path.basename(os.path.dirname(norm))
    if not parent or (base_q.resolution_rank > 0 and base_q.dynamic_range not in ("unknown", "dv_p5")):
        return base_q
    par_q = parse_quality_from_name(parent)
    dr = base_q.dynamic_range
    if dr == "unknown":
        dr = par_q.dynamic_range
    elif dr == "dv_p5" and (par_q.dynamic_range == "hdr_compat" or (_RE_DV_DISC_SOURCE.search(parent) and not _RE_WEB_SOURCE.search(parent))):
        dr = "hdr_compat"
    return QualityProfile(
        resolution_rank=base_q.resolution_rank if base_q.resolution_rank > 0 else par_q.resolution_rank,
        dynamic_range=dr,
    )


def evaluate_overwrite_check(
    *,
    src_path: str,
    existing_src_hint: str = "",
    meta_season: Optional[int] = None,
    tmdb_seasons: Sequence[TmdbSeasonInfo] = (),
    is_variety: bool = False,
    show_titles: Sequence[str] = (),
    extra_learned_tokens: Sequence[str] = (),
) -> OverwriteDecision:
    """
    同路径覆盖前的同步裁判：
      1. 综艺正片与分段保护（拒绝纯享/加更/花絮/先导覆写正片；拒绝不同上/下分段互相覆写）
      2. 分辨率降级保护（如 4K 被 1080p 覆盖 -> 拒绝）
      3. 动态范围降级保护（如 HDR 兼容版被同/低分辨率 SDR 或纯 DV P5 覆盖 -> 拒绝）
      4. 跨年跨季覆盖保护（原片与新片年份相差 >= 2 年且 TMDB 存在对应新片年份的其它季 -> 拒绝；已显式标明匹配的 S02+ 洗版放行）
    """
    if not existing_src_hint:
        return OverwriteDecision(reject_overwrite=False)

    new_base = os.path.basename(str(src_path or "").replace("\\", "/"))
    old_base = os.path.basename(str(existing_src_hint or "").replace("\\", "/"))

    if is_variety:
        new_extra = classify_variety_extra_tag(new_base, show_titles=show_titles, extra_learned_tokens=extra_learned_tokens)
        old_extra = classify_variety_extra_tag(old_base, show_titles=show_titles, extra_learned_tokens=extra_learned_tokens)
        if new_extra and not old_extra:
            return OverwriteDecision(
                reject_overwrite=True,
                reason_code="variety_extra_overwrite_main",
                summary=f"拒绝综艺非正片（{new_extra}）覆盖库内已有正片",
            )
        new_part = extract_variety_part_from_filename(new_base)
        old_part = extract_variety_part_from_filename(old_base)
        if (
            new_part is not None
            and old_part is not None
            and (new_part.part_index, new_part.part_label) != (old_part.part_index, old_part.part_label)
        ):
            return OverwriteDecision(
                reject_overwrite=True,
                reason_code="variety_part_overwrite_conflict",
                summary=f"拒绝综艺分段互相覆盖：库内为「{old_part.raw_token}」，新文件为「{new_part.raw_token}」",
            )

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
    has_explicit_matching_non_s1 = bool(
        meta_season
        and meta_season > 1
        and any(int(m.group(1)) == meta_season for m in _RE_SEASON_TAG.finditer(new_base))
    )
    if (
        new_yr is not None
        and old_yr is not None
        and abs(new_yr - old_yr) >= 2
        and tmdb_seasons
        and meta_season
        and not has_explicit_matching_non_s1
    ):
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
# 5. 整理记录跨季审计 + 订阅异常巡检
# ------------------------------------------------------------------


def audit_transfer_history_rows(
    rows: Sequence[Dict[str, Any]],
    *,
    tmdb_seasons_by_id: Optional[Dict[int, Sequence[TmdbSeasonInfo]]] = None,
    variety_tmdb_ids: Optional[Set[int]] = None,
    enable_variety_audit: bool = True,
    extra_learned_tokens: Sequence[str] = (),
) -> List[CrossSeasonFinding]:
    """巡检近期成功整理记录，发现跨年混入、季号超界、集数超界与综艺非正片混入正片季。"""
    seasons_lookup = tmdb_seasons_by_id or {}
    variety_ids = variety_tmdb_ids or set()
    grouped: Dict[Tuple[int, int], Dict[str, Any]] = {}
    out_of_range_buckets: Dict[Tuple[int, int], Dict[str, Any]] = {}
    ep_overflow_buckets: Dict[Tuple[int, int], Dict[str, Any]] = {}
    variety_extra_buckets: Dict[Tuple[int, int], Dict[str, Any]] = {}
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
        if enable_variety_audit and (tid in variety_ids or "综艺" in dest or "綜藝" in dest):
            base_src = os.path.basename(src.replace("\\", "/"))
            extra_tag = classify_variety_extra_tag(base_src, show_titles=[title], extra_learned_tokens=extra_learned_tokens)
            if extra_tag:
                vb = variety_extra_buckets.setdefault(
                    key,
                    {"title": title, "tags": set(), "paths": [], "count": 0},
                )
                vb["count"] += 1
                vb["tags"].add(extra_tag)
                sample_p = src or dest
                if sample_p and len(vb["paths"]) < 3 and sample_p not in vb["paths"]:
                    vb["paths"].append(sample_p)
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

    for (tid, season), vb in variety_extra_buckets.items():
        tags_str = " / ".join(sorted(vb["tags"])[:4])
        findings.append(
            CrossSeasonFinding(
                finding_id=f"vex:{tid}:s{season:02d}",
                kind="variety_extra_in_main_season",
                tmdb_id=tid,
                title=vb["title"],
                season=season,
                summary=f"第 {season} 季正片目录混入了 {vb['count']} 个综艺非正片（{tags_str}），建议核查并替换回正片",
                sample_paths=tuple(vb["paths"]),
                transfer_count=int(vb["count"]),
            )
        )

    order_map = {
        "season_out_of_range": 0,
        "episode_out_of_range": 1,
        "variety_extra_in_main_season": 2,
        "multi_year_same_season": 3,
    }
    findings.sort(key=lambda f: (order_map.get(f.kind, 9), -f.transfer_count, f.title))
    return findings


def is_tv_or_unspecified_media_type(raw_type: Any) -> bool:
    """判断媒体类型是否为剧集或未指定（显式为电影/音乐/合集等非剧集类型时返回 False）。"""
    raw = str(getattr(raw_type, "value", raw_type) or "").strip()
    if not raw:
        return True
    return normalize_media_type(raw) == "tv"


def _safe_nonneg_int(value: Any, default: int = 0) -> int:
    if value is None or isinstance(value, bool):
        return default
    if isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            return default
        val = int(value)
        return val if val >= 0 else default
    try:
        val = int(str(value).strip())
    except (TypeError, ValueError):
        return default
    return val if val >= 0 else default


def is_full_or_non_tv_wash_subscription(sub: Dict[str, Any]) -> bool:
    """
    判断订阅是否为「全集洗版 / 非剧集洗版」（应跳过追更期综艺自动排除词、合并季提示与缺集自诊）：
      - 普通追更订阅（best_version=False）-> False（正常守护）
      - 剧集分集洗版订阅（best_version=True 且 best_version_full=False，type 为剧集或空）-> False（兼容开启默认分集洗版的用户，照常守护）
      - 剧集全集洗版订阅（best_version=True 且 best_version_full=True）-> True（跳过）
      - 电影/音乐等非剧集洗版订阅（best_version=True 且 type 显式非剧集）-> True（跳过）
    """
    if not bool(sub.get("best_version", False)):
        return False
    if bool(sub.get("best_version_full", False)):
        return True
    return not is_tv_or_unspecified_media_type(sub.get("type"))


def extract_downloaded_episodes_from_sub(sub: Dict[str, Any]) -> Set[int]:
    """
    从订阅快照的 note（已入库集号列表）与 episode_priority（分集洗版已下集号优先级表）
    提取已经拿到至少一个版本的正整数集号集合，兼容列表/字典与 JSON 字符串格式。
    """
    out: Set[int] = set()
    raw_note = sub.get("note")
    if isinstance(raw_note, str) and raw_note.strip():
        try:
            raw_note = json.loads(raw_note)
        except (ValueError, TypeError):
            raw_note = None
    if isinstance(raw_note, (list, tuple, set)):
        for ep in raw_note:
            if isinstance(ep, (bool, float)):
                continue
            try:
                val = int(ep)
            except (TypeError, ValueError):
                continue
            if val > 0:
                out.add(val)

    raw_ep_pri = sub.get("episode_priority")
    if isinstance(raw_ep_pri, str) and raw_ep_pri.strip():
        try:
            raw_ep_pri = json.loads(raw_ep_pri)
        except (ValueError, TypeError):
            raw_ep_pri = None
    if isinstance(raw_ep_pri, dict):
        for k, v in raw_ep_pri.items():
            if isinstance(k, (bool, float)) or isinstance(v, bool):
                continue
            try:
                ep_num = int(k)
                pri = float(v)
            except (TypeError, ValueError):
                continue
            if ep_num > 0 and math.isfinite(pri) and pri > 0:
                out.add(ep_num)
    return out


def compute_effective_missing_episodes(sub: Dict[str, Any], *, fallback_total: int = 0) -> int:
    """
    同时兼容「普通追更」与「分集洗版」的真实缺失集数估算：
      - lack_episode 始终是真实缺集数的上界（分集洗版下含待洗集数，为 0 时说明媒体库已齐无缺集）；
      - 当存在 note / episode_priority 记录且目标集范围有效时，取 min(lack_episode, target_cnt - dl_in_range)，
        既避免分集洗版将「已下 1080p 等洗 4K」误算为缺集，也避免库内原本已有旧集时被局部 note 误报缺集；
      - 两者均未提供时直接返回 lack_episode。
    """
    lack = _safe_nonneg_int(sub.get("lack_episode"), 0)
    if lack <= 0:
        return 0
    raw_total = _safe_nonneg_int(sub.get("total_episode"), 0)
    total_ep = raw_total if raw_total > 0 else _safe_nonneg_int(fallback_total, 0)
    start_ep = max(1, _safe_nonneg_int(sub.get("start_episode"), 1))
    downloaded = extract_downloaded_episodes_from_sub(sub)
    if downloaded and total_ep >= start_ep:
        target_cnt = total_ep - start_ep + 1
        dl_in_range = sum(1 for ep in downloaded if start_ep <= ep <= total_ep)
        progress_missing = max(0, target_cnt - dl_in_range)
        return min(lack, progress_missing)
    return lack


def audit_subscriptions(
    subscriptions: Sequence[Dict[str, Any]],
    *,
    season1_episodes_by_tmdb: Optional[Dict[int, Sequence[TmdbEpisodeInfo]]] = None,
    variety_tmdb_ids: Optional[Set[int]] = None,
    variety_season_episodes_by_key: Optional[Dict[Tuple[int, int], Sequence[TmdbEpisodeInfo]]] = None,
    current_year: Optional[int] = None,
) -> List[SubscriptionFinding]:
    """巡检活跃订阅：独立特效硬锁提醒、单季停播断层集数偏移提示、综艺未配非正片排除词与先导片 +1 偏移提醒（同时兼容普通订阅与分集洗版订阅）。"""
    ep_lookup = season1_episodes_by_tmdb or {}
    v_ids = variety_tmdb_ids or set()
    v_ep_lookup = variety_season_episodes_by_key or {}
    cur_year = current_year or datetime.now().year
    findings: List[SubscriptionFinding] = []

    for sub in subscriptions:
        sub_id = int(sub.get("id") or 0)
        title = str(sub.get("name") or f"订阅#{sub_id}").strip()
        season = parse_season_number(sub.get("season"))
        effect = str(sub.get("effect") or "").strip()
        exclude = str(sub.get("exclude") or "").strip()
        state = str(sub.get("state") or "").strip().upper()
        pure_wash = is_full_or_non_tv_wash_subscription(sub)
        lack_ep = compute_effective_missing_episodes(sub)
        total_ep = int(sub.get("total_episode") or 0)
        tid = extract_tmdb_id_from_record(sub)

        if effect and not pure_wash and state not in ("S", "STOPPED"):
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

        if not pure_wash and state not in ("S", "STOPPED") and tid is not None and tid in v_ids:
            if not exclude:
                findings.append(
                    SubscriptionFinding(
                        finding_id=f"vex_sub:{sub_id}",
                        kind="variety_missing_exclude",
                        sub_id=sub_id,
                        title=title,
                        season=season,
                        summary="综艺订阅未配置非正片排除词，可能误下纯享/加更/花絮并挤占正片集数（可点击「预配订阅词」自动补齐）",
                    )
                )
            if season is not None and season >= 1 and (tid, season) in v_ep_lookup:
                pilot = detect_variety_pilot_offset(v_ep_lookup[(tid, season)])
                if pilot is not None:
                    findings.append(
                        SubscriptionFinding(
                            finding_id=f"vpilot:{sub_id}:s{season:02d}",
                            kind="variety_pilot_offset_hint",
                            sub_id=sub_id,
                            title=title,
                            season=season,
                            summary=pilot[1],
                            suggested_offset=pilot[0],
                        )
                    )

        if (
            not pure_wash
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


# ------------------------------------------------------------------
# 8. PT 站内真实资源分析、规范化订阅规则校验与受阻订阅候选筛选（v2.5.0）
# ------------------------------------------------------------------

CANONICAL_RESOLUTION_4K = "4K|2160p|x2160"
CANONICAL_RESOLUTION_1080P = "1080[pi]|x1080"
CANONICAL_RESOLUTION_720P = "720[pi]|x720"

CANONICAL_EFFECT_DV = r"Dolby[\s.]+Vision|DOVI|[\s.]+DV[\s.]+"
CANONICAL_EFFECT_ATMOS = r"Dolby[\s.]*\+?Atmos|Atmos"
CANONICAL_EFFECT_HDR = r"[\s.]+HDR[\s.]+|HDR10|HDR10\+"
CANONICAL_EFFECT_SDR = r"[\s.]+SDR[\s.]+"

_RESOLUTION_ALIAS_MAP: Dict[str, str] = {
    "": "",
    "all": "",
    "any": "",
    "不限": "",
    "全部": "",
    "4k": CANONICAL_RESOLUTION_4K,
    "2160p": CANONICAL_RESOLUTION_4K,
    "uhd": CANONICAL_RESOLUTION_4K,
    CANONICAL_RESOLUTION_4K.lower(): CANONICAL_RESOLUTION_4K,
    "1080p": CANONICAL_RESOLUTION_1080P,
    "1080i": CANONICAL_RESOLUTION_1080P,
    "1080": CANONICAL_RESOLUTION_1080P,
    CANONICAL_RESOLUTION_1080P.lower(): CANONICAL_RESOLUTION_1080P,
    "720p": CANONICAL_RESOLUTION_720P,
    "720": CANONICAL_RESOLUTION_720P,
    CANONICAL_RESOLUTION_720P.lower(): CANONICAL_RESOLUTION_720P,
}

_EFFECT_ALIAS_MAP: Dict[str, str] = {
    "": "",
    "all": "",
    "any": "",
    "不限": "",
    "全部": "",
    "dv": CANONICAL_EFFECT_DV,
    "dovi": CANONICAL_EFFECT_DV,
    "dolby vision": CANONICAL_EFFECT_DV,
    "杜比视界": CANONICAL_EFFECT_DV,
    CANONICAL_EFFECT_DV.lower(): CANONICAL_EFFECT_DV,
    "atmos": CANONICAL_EFFECT_ATMOS,
    "dolby atmos": CANONICAL_EFFECT_ATMOS,
    "杜比全景声": CANONICAL_EFFECT_ATMOS,
    CANONICAL_EFFECT_ATMOS.lower(): CANONICAL_EFFECT_ATMOS,
    "hdr": CANONICAL_EFFECT_HDR,
    "hdr10": CANONICAL_EFFECT_HDR,
    "hdr10+": CANONICAL_EFFECT_HDR,
    CANONICAL_EFFECT_HDR.lower(): CANONICAL_EFFECT_HDR,
    "sdr": CANONICAL_EFFECT_SDR,
    CANONICAL_EFFECT_SDR.lower(): CANONICAL_EFFECT_SDR,
}

_RE_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f]+")
_ALLOWED_CLEAR_SUB_FIELDS = frozenset({"resolution", "effect", "include", "exclude"})
_ALLOWED_SET_SUB_FIELDS = frozenset({"resolution", "effect", "exclude"})

# 与 MoviePilot app/domain/torrent.py 对齐的运行期短标签与边界放宽映射（纯 Python 兜底）
_MP_QUALITY_ALIASES: Dict[str, str] = {
    "蓝光原盘": "Blu-?Ray.+VC-?1|Blu-?Ray.+AVC|UHD.+blu-?ray.+HEVC|MiniBD",
    "藍光原盤": "Blu-?Ray.+VC-?1|Blu-?Ray.+AVC|UHD.+blu-?ray.+HEVC|MiniBD",
    "blu-ray original": "Blu-?Ray.+VC-?1|Blu-?Ray.+AVC|UHD.+blu-?ray.+HEVC|MiniBD",
    "bluray original": "Blu-?Ray.+VC-?1|Blu-?Ray.+AVC|UHD.+blu-?ray.+HEVC|MiniBD",
    "remux": "Remux",
    "bluray": "Blu-?Ray",
    "blu-ray": "Blu-?Ray",
    "uhd": "UHD|UltraHD",
    "web-dl": "WEB-?DL|WEB-?RIP",
    "webdl": "WEB-?DL|WEB-?RIP",
    "hdtv": "HDTV",
    "h265": "[Hx].?265|HEVC",
    "h.265": "[Hx].?265|HEVC",
    "hevc": "[Hx].?265|HEVC",
    "h264": "[Hx].?264|AVC",
    "h.264": "[Hx].?264|AVC",
    "avc": "[Hx].?264|AVC",
}
_MP_RUNTIME_EFFECT_OVERRIDES: Dict[str, str] = {
    CANONICAL_EFFECT_DV: r"Dolby[\s.]+Vision|DOVI|(?<![A-Za-z0-9])DV(?![A-Za-z0-9])",
    CANONICAL_EFFECT_HDR: r"(?<![A-Za-z0-9])HDR(?![A-Za-z0-9])|HDR10|HDR10\+",
    CANONICAL_EFFECT_SDR: r"(?<![A-Za-z0-9])SDR(?![A-Za-z0-9])",
}
_RE_CANON_4K = re.compile(r"(?<![A-Za-z0-9])(?:4K|2160p|x2160)(?![A-Za-z0-9])", re.IGNORECASE)
_RE_CANON_1080 = re.compile(r"(?<![A-Za-z0-9])(?:1080[pi]|x1080)(?![A-Za-z0-9])", re.IGNORECASE)
_RE_CANON_720 = re.compile(r"(?<![A-Za-z0-9])(?:720[pi]|x720)(?![A-Za-z0-9])", re.IGNORECASE)
_RE_CANON_HDR = re.compile(_MP_RUNTIME_EFFECT_OVERRIDES[CANONICAL_EFFECT_HDR], re.IGNORECASE)
_RE_CANON_DV = re.compile(_MP_RUNTIME_EFFECT_OVERRIDES[CANONICAL_EFFECT_DV], re.IGNORECASE)
_RE_CANON_SDR = re.compile(_MP_RUNTIME_EFFECT_OVERRIDES[CANONICAL_EFFECT_SDR], re.IGNORECASE)
_RE_CANON_ATMOS = re.compile(r"(?<![A-Za-z0-9])(?:Dolby[\s.]*\+?Atmos|Atmos)(?![A-Za-z0-9])", re.IGNORECASE)


def sanitize_pt_text(raw: Any, max_len: int = 180) -> str:
    """清洗来自外部 PT 站点的非受信标题/副标题文本：剥离控制字符并折叠空白。"""
    text = _RE_CONTROL_CHARS.sub(" ", str(raw or ""))
    text = re.sub(r"\s+", " ", text).strip()
    return text[:max_len]


_RESOLUTION_TOKEN_FAMILY: Dict[str, str] = {
    "4k": "4k",
    "2160p": "4k",
    "2160": "4k",
    "x2160": "4k",
    "uhd": "4k",
    "1080p": "1080p",
    "1080i": "1080p",
    "1080[pi]": "1080p",
    "1080": "1080p",
    "x1080": "1080p",
    "720p": "720p",
    "720i": "720p",
    "720[pi]": "720p",
    "720": "720p",
    "x720": "720p",
}

_EFFECT_TOKEN_FAMILY: Dict[str, str] = {
    "dv": "dv",
    "dovi": "dv",
    "dolby vision": "dv",
    r"dolby[\s.]+vision": "dv",
    r"dolby[.\s]+vision": "dv",
    r"[\s.]+dv[\s.]+": "dv",
    "杜比视界": "dv",
    "hdr": "hdr",
    "hdr10": "hdr",
    "hdr10+": "hdr",
    r"hdr10\+": "hdr",
    r"[\s.]+hdr[\s.]+": "hdr",
    "sdr": "sdr",
    r"[\s.]+sdr[\s.]+": "sdr",
    "atmos": "atmos",
    "dolby atmos": "atmos",
    r"dolby[\s.]*\+?atmos": "atmos",
    r"dolby[.\s]*\+?atmos": "atmos",
    "杜比全景声": "atmos",
}


def _is_multi_canonical_relaxation(raw: Any, kind: str) -> bool:
    """判断大模型在松绑时是否把多个标准清晰度/特效拼接成复合串（如 4K|2160p|x2160|1080p|x1080 或 HDR|SDR）。"""
    if raw is None or isinstance(raw, bool):
        return False
    s = str(raw).strip().lower()
    if not s:
        return False
    if kind == "resolution":
        parts = [p.strip() for p in re.split(r"[|,/\s]+", s) if p.strip()]
        table = _RESOLUTION_TOKEN_FAMILY
    elif kind == "effect":
        parts = [p.strip() for p in re.split(r"[|,/]+", s) if p.strip()]
        table = _EFFECT_TOKEN_FAMILY
    else:
        return False
    if len(parts) < 2:
        return False
    families: set[str] = set()
    for p in parts:
        fam = table.get(p)
        if not fam:
            return False
        families.add(fam)
    return len(families) >= 2


def normalize_canonical_resolution(raw: Any) -> Optional[str]:
    """将分辨率标签规范化为 MoviePilot v3 标准下拉正则；无法识别时返回 None（拒绝写入）。"""
    if raw is None or isinstance(raw, bool):
        return None
    norm = str(raw).strip().lower()
    return _RESOLUTION_ALIAS_MAP.get(norm)


def normalize_canonical_effect(raw: Any) -> Optional[str]:
    """将特效标签规范化为 MoviePilot v3 标准下拉正则；无法识别时返回 None（拒绝写入）。"""
    if raw is None or isinstance(raw, bool):
        return None
    norm = str(raw).strip().lower()
    return _EFFECT_ALIAS_MAP.get(norm)


def resolve_mp_runtime_filter_pattern(field: str, raw_pattern: str) -> str:
    """按 MoviePilot 运行期规则展开短标签并应用特效非字母数字边界放宽（优先复用宿主函数，失败回退纯 Python 等价实现）。"""
    pat = str(raw_pattern or "").strip()
    if not pat:
        return ""
    try:
        from app.domain.torrent import resolve_runtime_filter_pattern as _host_resolve

        resolved = _host_resolve(field, pat)
        if isinstance(resolved, str) and resolved:
            return resolved
    except Exception:  # noqa: BLE001
        pass

    if field == "resolution":
        canon = normalize_canonical_resolution(pat)
        return canon if canon is not None else pat
    if field == "effect":
        canon = normalize_canonical_effect(pat)
        eff = canon if canon is not None else pat
        return _MP_RUNTIME_EFFECT_OVERRIDES.get(eff, eff)
    if field == "quality":
        return _MP_QUALITY_ALIASES.get(pat.casefold(), pat)
    return pat


def _item_matches_target_season(item: Dict[str, Any], target_season: Optional[int]) -> bool:
    """判断检索条目是否属于目标季（target_season 为 None 时不过滤；无季号条目仅按 MoviePilot 约定归入第 1 季）。"""
    if target_season is None or int(target_season) <= 0:
        return True
    item_season = parse_season_number(item.get("season"))
    if item_season is None:
        return int(target_season) == 1
    return item_season == int(target_season)


def _match_mp_sub_filter(pattern: str, text: str) -> Optional[bool]:
    """按 MoviePilot 订阅过滤语义做不区分大小写的正则匹配；正则语法错误时返回 None。"""
    if not pattern:
        return True
    if _has_nested_quantifier_risk(pattern):
        return None
    try:
        return bool(re.search(pattern, text or "", re.IGNORECASE))
    except re.error:
        return None


def summarize_pt_torrents(
    pt_items: Sequence[Dict[str, Any]],
    *,
    max_samples: int = 18,
    target_season: Optional[int] = None,
) -> Dict[str, Any]:
    """
    汇总 PT 站内真实检索结果：
      - 样本列表保留全部检索结果（含跨季/错标命名供大模型规划识别词）；
      - 分辨率与特效有种计数严格按 MoviePilot 标准标题匹配正则统计，并在指定 target_season 时只统计归属目标季的有种资源。
    """
    seeded: List[Dict[str, Any]] = []
    zero_seeded: List[Dict[str, Any]] = []

    seeded_target_total = 0
    seeded_4k = 0
    zero_4k = 0
    seeded_1080p = 0
    seeded_720p = 0
    seeded_hdr = 0
    seeded_dv = 0
    seeded_sdr = 0
    seeded_atmos = 0

    for item in pt_items or ():
        if not isinstance(item, dict):
            continue
        title = sanitize_pt_text(item.get("title"), max_len=180)
        if not title:
            continue
        subtitle = sanitize_pt_text(item.get("subtitle"), max_len=120)
        site = sanitize_pt_text(item.get("site"), max_len=40)
        raw_labels = item.get("labels")
        labels = [
            sanitize_pt_text(lb, max_len=32)
            for lb in (raw_labels if isinstance(raw_labels, (list, tuple)) else ())
            if sanitize_pt_text(lb, max_len=32)
        ][:8]
        volume_factor = sanitize_pt_text(item.get("volume_factor"), max_len=32)
        try:
            seeders = int(item.get("seeders") or 0)
        except (TypeError, ValueError):
            seeders = 0
        seeders = max(0, seeders)
        pix_hint = sanitize_pt_text(item.get("pix"), max_len=24)
        eff_hint = sanitize_pt_text(item.get("effect"), max_len=40)

        # 严格对齐 MoviePilot resolution/effect 仅匹配 torrent.title 的标准正则
        is_4k = bool(_RE_CANON_4K.search(title))
        is_1080 = (not is_4k) and bool(_RE_CANON_1080.search(title))
        is_720 = (not is_4k and not is_1080) and bool(_RE_CANON_720.search(title))
        is_hdr = bool(_RE_CANON_HDR.search(title))
        is_dv = bool(_RE_CANON_DV.search(title))
        is_sdr = bool(_RE_CANON_SDR.search(title))
        is_atmos = bool(_RE_CANON_ATMOS.search(title))
        in_target_season = _item_matches_target_season(item, target_season)

        compact = {
            "title": title,
            "subtitle": subtitle,
            "site": site,
            "seeders": seeders,
            "pix": pix_hint or ("2160p" if is_4k else ("1080p" if is_1080 else ("720p" if is_720 else ""))),
            "effect": eff_hint,
            "season": item.get("season"),
            "episodes": str(item.get("episodes") or "")[:32],
            "size_gb": item.get("size_gb"),
            "labels": labels,
            "volume_factor": volume_factor,
        }
        if seeders > 0:
            seeded.append(compact)
            if in_target_season:
                seeded_target_total += 1
                if is_4k:
                    seeded_4k += 1
                elif is_1080:
                    seeded_1080p += 1
                elif is_720:
                    seeded_720p += 1
                if is_hdr:
                    seeded_hdr += 1
                if is_dv:
                    seeded_dv += 1
                if is_sdr:
                    seeded_sdr += 1
                if is_atmos:
                    seeded_atmos += 1
        else:
            zero_seeded.append(compact)
            if in_target_season and is_4k:
                zero_4k += 1

    seeded.sort(key=lambda x: (-int(x["seeders"]), x["title"]))
    zero_seeded.sort(key=lambda x: (0 if _RE_CANON_4K.search(x["title"]) else 1, x["title"]))

    return {
        "total": len(seeded) + len(zero_seeded),
        "seeded_total": seeded_target_total if target_season is not None else len(seeded),
        "seeded_all_seasons_total": len(seeded),
        "zero_seeder_total": len(zero_seeded),
        "seeded_4k_count": seeded_4k,
        "zero_seeder_4k_count": zero_4k,
        "seeded_1080p_count": seeded_1080p,
        "seeded_720p_count": seeded_720p,
        "seeded_hdr_count": seeded_hdr,
        "seeded_dv_count": seeded_dv,
        "seeded_sdr_count": seeded_sdr,
        "seeded_atmos_count": seeded_atmos,
        "seeded_samples": seeded[:max_samples],
        "zero_seeder_samples": zero_seeded[:6],
    }


def evaluate_sub_filter_blocks(
    sub: Dict[str, Any],
    pt_items: Sequence[Dict[str, Any]],
    *,
    default_params: Optional[Dict[str, Any]] = None,
    target_season: Optional[int] = None,
) -> Dict[str, Any]:
    """
    精确模拟 MoviePilot 订阅文本过滤条件（include / exclude / quality / resolution / effect，
    含 labels + volume_factor、SubscribeDefaultParams 继承、短标签展开与运行期边界放宽），
    统计目标季站内有种资源有多少被当前订阅规则挡住、分别被哪个字段挡住。
    """
    defaults = default_params if isinstance(default_params, dict) else {}
    field_specs = (
        ("include", True, True),
        ("exclude", False, True),
        ("quality", True, False),
        ("resolution", True, False),
        ("effect", True, False),
    )
    active_filters: Dict[str, str] = {}
    invalid_regex_fields: List[str] = []
    for key, _exp, _use_content in field_specs:
        raw_pat = str(sub.get(key) or defaults.get(key) or "").strip()
        if not raw_pat:
            continue
        eff_pat = resolve_mp_runtime_filter_pattern(key, raw_pat) if key in ("quality", "resolution", "effect") else raw_pat
        if _has_nested_quantifier_risk(eff_pat):
            invalid_regex_fields.append(key)
            continue
        try:
            re.compile(eff_pat, re.IGNORECASE)
        except re.error:
            invalid_regex_fields.append(key)
            continue
        active_filters[key] = eff_pat

    seeded_total = 0
    passed_seeded = 0
    blocked_by_field: Dict[str, int] = {}
    blocked_samples: List[Dict[str, Any]] = []

    for item in pt_items or ():
        if not isinstance(item, dict):
            continue
        if not _item_matches_target_season(item, target_season):
            continue
        try:
            seeders = int(item.get("seeders") or 0)
        except (TypeError, ValueError):
            seeders = 0
        if seeders <= 0:
            continue
        title = sanitize_pt_text(item.get("title"), max_len=180)
        if not title:
            continue
        seeded_total += 1
        subtitle = sanitize_pt_text(item.get("subtitle"), max_len=120)
        raw_labels = item.get("labels")
        labels_str = " ".join(
            sanitize_pt_text(lb, max_len=32)
            for lb in (raw_labels if isinstance(raw_labels, (list, tuple)) else ())
            if sanitize_pt_text(lb, max_len=32)
        )
        vol = sanitize_pt_text(item.get("volume_factor"), max_len=32)
        content = f"{title} {subtitle} {labels_str} {vol}".strip()

        blocked_key = ""
        for key, expected, use_content in field_specs:
            pat = active_filters.get(key)
            if not pat:
                continue
            subject = content if use_content else title
            matched = _match_mp_sub_filter(pat, subject)
            if matched is None:
                continue
            if matched != expected:
                blocked_key = key
                break
        if not blocked_key:
            passed_seeded += 1
        else:
            blocked_by_field[blocked_key] = blocked_by_field.get(blocked_key, 0) + 1
            if len(blocked_samples) < 8:
                blocked_samples.append({"field": blocked_key, "title": title[:120], "seeders": seeders})

    return {
        "seeded_total": seeded_total,
        "passed_seeded": passed_seeded,
        "blocked_by_field": blocked_by_field,
        "blocked_samples": blocked_samples,
        "invalid_regex_fields": invalid_regex_fields,
    }


def validate_safe_exclude_regex(
    pattern: str,
    *,
    show_titles: Sequence[str] = (),
    seeded_main_titles: Sequence[str] = (),
    max_len: int = 500,
) -> Tuple[bool, str]:
    """校验订阅 exclude 正则的安全性：语法合法、无回溯风险、不匹配空串、不自撞剧名且不把站内正片全拦死。"""
    pat = str(pattern or "").strip()
    if not pat:
        return False, "排除词不能为空"
    if len(pat) > max_len:
        return False, f"排除词过长（超过 {max_len} 字符）"
    if _has_nested_quantifier_risk(pat):
        return False, "排除词包含嵌套量词或重叠通配，存在回溯风险"
    try:
        compiled = re.compile(pat, re.IGNORECASE)
    except re.error as exc:
        return False, f"排除词正则语法错误：{exc}"
    if compiled.search("") is not None:
        return False, "排除词匹配空字符串，会拦截所有资源"

    for st in show_titles or ():
        t = str(st or "").strip()
        if len(t) >= 2 and compiled.search(t) is not None:
            return False, f"排除词命中剧集自身片名「{t}」，存在自屏蔽风险"

    clean_mains = [str(x).strip() for x in (seeded_main_titles or ()) if str(x or "").strip()]
    if clean_mains:
        surviving = [t for t in clean_mains if compiled.search(t) is None]
        if not surviving:
            return False, "排除词命中了所有在站有种正片标题，会彻底卡死下载"
    return True, ""


def validate_sub_field_updates(
    sub: Dict[str, Any],
    *,
    clear_fields: Sequence[str] = (),
    set_fields: Optional[Dict[str, Any]] = None,
    pt_summary: Optional[Dict[str, Any]] = None,
    pt_items: Sequence[Dict[str, Any]] = (),
    show_titles: Sequence[str] = (),
    is_variety: bool = False,
    mode: str = "unblock",
    default_params: Optional[Dict[str, Any]] = None,
    target_season: Optional[int] = None,
) -> Tuple[Dict[str, Optional[str]], List[str]]:
    """
    对大模型提议的订阅字段改动执行严格确定性校验：
      - 仅允许白名单字段（清空：resolution/effect/include/exclude；设置：resolution/effect/exclude，禁止随意写 include）；
      - resolution / effect 强制落入 MoviePilot 标准正则，且目标清晰度/特效必须在站内确有对应有种资源佐证（含 4K/1080p/720p/HDR/DV/SDR/Atmos）；
      - preprovision 模式只填充当前为空的字段，绝不覆盖用户手写配置；
      - unblock 模式结合 SubscribeDefaultParams 继承计算真实放行提升，杜绝盲目清空或无效改写。
    """
    rejections: List[str] = []
    proposed: Dict[str, Optional[str]] = {}
    summary = pt_summary if pt_summary is not None else summarize_pt_torrents(pt_items, target_season=target_season)
    seeded_total = int(summary.get("seeded_total") or 0)

    clean_clear: List[str] = []
    for raw_k in clear_fields or ():
        k = str(raw_k or "").strip().lower()
        if not k:
            continue
        if mode == "preprovision":
            rejections.append(f"预配阶段不允许清空字段 {k}")
            continue
        if k not in _ALLOWED_CLEAR_SUB_FIELDS:
            rejections.append(f"不允许清空受保护字段 {k}")
            continue
        if not str(sub.get(k) or "").strip():
            continue
        if k not in clean_clear:
            clean_clear.append(k)
            proposed[k] = None

    # 汇总站内目标季有种正片标题（综艺先剔除已知非正片样本）用于验证 exclude 不误拦正片
    seeded_main_titles: List[str] = []
    for item in pt_items or ():
        if not isinstance(item, dict):
            continue
        if not _item_matches_target_season(item, target_season):
            continue
        try:
            sd = int(item.get("seeders") or 0)
        except (TypeError, ValueError):
            sd = 0
        if sd <= 0:
            continue
        t_txt = sanitize_pt_text(item.get("title"), max_len=180)
        sub_txt = sanitize_pt_text(item.get("subtitle"), max_len=120)
        if not t_txt:
            continue
        if is_variety and classify_variety_extra_tag(f"{t_txt} {sub_txt}", show_titles=show_titles):
            continue
        seeded_main_titles.append(f"{t_txt} {sub_txt}".strip())

    for raw_k, raw_v in (set_fields or {}).items():
        k = str(raw_k or "").strip().lower()
        if k not in _ALLOWED_SET_SUB_FIELDS:
            rejections.append(f"不允许自动写入字段 {k}")
            continue
        v_str = str(raw_v or "").strip()
        cur_val = str(sub.get(k) or "").strip()
        if mode == "preprovision" and cur_val:
            rejections.append(f"预配不覆盖用户已有 {k}")
            continue
        if not v_str:
            if mode == "unblock" and cur_val:
                proposed[k] = None
            continue

        if k == "resolution":
            canon = normalize_canonical_resolution(v_str)
            if canon is None:
                if mode == "unblock" and cur_val and _is_multi_canonical_relaxation(v_str, "resolution"):
                    proposed[k] = None
                    continue
                rejections.append(f"分辨率「{v_str}」不在标准选项中")
                continue
            if canon == CANONICAL_RESOLUTION_4K and int(summary.get("seeded_4k_count") or 0) <= 0:
                rejections.append("站内当前无有种 4K 资源，拒绝锁定 4K")
                continue
            if canon == CANONICAL_RESOLUTION_1080P and int(summary.get("seeded_1080p_count") or 0) <= 0:
                rejections.append("站内当前无有种 1080p 资源，拒绝锁定 1080p")
                continue
            if canon == CANONICAL_RESOLUTION_720P and int(summary.get("seeded_720p_count") or 0) <= 0:
                rejections.append("站内当前无有种 720p 资源，拒绝锁定 720p")
                continue
            if canon != cur_val:
                proposed[k] = canon or None
        elif k == "effect":
            canon = normalize_canonical_effect(v_str)
            if canon is None:
                if mode == "unblock" and cur_val and _is_multi_canonical_relaxation(v_str, "effect"):
                    proposed[k] = None
                    continue
                rejections.append(f"特效「{v_str}」不在标准选项中")
                continue
            if canon == CANONICAL_EFFECT_HDR and int(summary.get("seeded_hdr_count") or 0) <= 0:
                rejections.append("站内当前无有种 HDR 资源，拒绝锁定 HDR")
                continue
            if canon == CANONICAL_EFFECT_DV and int(summary.get("seeded_dv_count") or 0) <= 0:
                rejections.append("站内当前无有种杜比视界资源，拒绝锁定杜比视界")
                continue
            if canon == CANONICAL_EFFECT_SDR and int(summary.get("seeded_sdr_count") or 0) <= 0:
                rejections.append("站内当前无有种 SDR 资源，拒绝锁定 SDR")
                continue
            if canon == CANONICAL_EFFECT_ATMOS and int(summary.get("seeded_atmos_count") or 0) <= 0:
                rejections.append("站内当前无有种全景声资源，拒绝锁定全景声")
                continue
            if canon != cur_val:
                proposed[k] = canon or None
        elif k == "exclude":
            ok_ex, err_ex = validate_safe_exclude_regex(
                v_str,
                show_titles=show_titles,
                seeded_main_titles=seeded_main_titles,
            )
            if not ok_ex:
                rejections.append(err_ex)
                continue
            if v_str != cur_val:
                proposed[k] = v_str

    if not proposed:
        return {}, rejections

    # 结合站内真实有种资源与全局默认参数继承校验改动后的真实放行效果
    if mode == "unblock" and (pt_items or pt_summary is not None):
        before_eval = evaluate_sub_filter_blocks(
            sub, pt_items, default_params=default_params, target_season=target_season
        )
        merged_sub = dict(sub)
        for k, v in proposed.items():
            merged_sub[k] = v or ""
        after_eval = evaluate_sub_filter_blocks(
            merged_sub, pt_items, default_params=default_params, target_season=target_season
        )
        before_passed = int(before_eval.get("passed_seeded") or 0)
        after_passed = int(after_eval.get("passed_seeded") or 0)
        fixed_invalid = bool(
            set(before_eval.get("invalid_regex_fields") or ()) - set(after_eval.get("invalid_regex_fields") or ())
        )
        if seeded_total <= 0 and not fixed_invalid:
            rejections.append("站内暂无任何有种资源，暂不盲目清空订阅条件")
            return {}, rejections
        if seeded_total > 0 and after_passed <= before_passed and not fixed_invalid:
            rejections.append(
                f"调整后通过筛选的有种数未提升（{before_passed} -> {after_passed}），拒绝无效改写"
            )
            return {}, rejections
    elif mode == "preprovision" and pt_items:
        before_eval = evaluate_sub_filter_blocks(
            sub, pt_items, default_params=default_params, target_season=target_season
        )
        merged_sub = dict(sub)
        for k, v in proposed.items():
            merged_sub[k] = v or ""
        after_eval = evaluate_sub_filter_blocks(
            merged_sub, pt_items, default_params=default_params, target_season=target_season
        )
        before_passed = int(before_eval.get("passed_seeded") or 0)
        after_passed = int(after_eval.get("passed_seeded") or 0)
        if before_passed > 0 and after_passed <= 0:
            rejections.append("预配规则会拦掉站内全部有种资源，已取消写入")
            return {}, rejections

    return proposed, rejections


def _parse_sub_timestamp(raw: Any, *, tz: Any = None) -> Optional[float]:
    text = str(raw or "").strip()
    if not text:
        return None
    norm = text.replace("T", " ").replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(norm)
        if dt.tzinfo is None and tz is not None:
            dt = dt.replace(tzinfo=tz)
        return dt.timestamp()
    except ValueError:
        pass
    for fmt, width in (("%Y-%m-%d %H:%M:%S", 19), ("%Y-%m-%d %H:%M", 16), ("%Y-%m-%d", 10)):
        if len(text) < width:
            continue
        try:
            dt = datetime.strptime(text[:width], fmt)
            if tz is not None:
                dt = dt.replace(tzinfo=tz)
            return dt.timestamp()
        except ValueError:
            continue
    return None


def select_blocked_subscription_candidates(
    subscriptions: Sequence[Dict[str, Any]],
    *,
    now_ts: float,
    tz: Any = None,
    cooldowns: Optional[Dict[str, float]] = None,
    user_rolled_back_sub_ids: Optional[Set[int]] = None,
    min_age_hours: float = 6.0,
    stale_hours: float = 24.0,
    long_stale_hours: float = 72.0,
    cooldown_hours: float = 24.0,
    max_subs: int = 8,
    force: bool = False,
) -> List[Dict[str, Any]]:
    """
    筛选疑似下载受阻的活跃订阅供大模型核查：
      1. 仅限活跃影视订阅（state in R/N，排除音乐/其他类型、已暂停/待定及电影/整季洗版订阅，绝不拆掉用户刻意等待高画质洗版的过滤锁）；
      2. 分集洗版剧集仅当真实缺失集数 > 0 时纳入排查，已下低清晰度待洗版的不算受阻；
      3. 尊重新建保护期（默认 6 小时）、单订阅排查冷却（默认 24 小时）与用户已手动撤回锁定（force=True 时可人工复查）；
      4. 优先挑选带自定义过滤条件（分辨率/特效/包含/排除）且超过 24 小时无更新的订阅，其次挑选超过 72 小时无更新的缺集/电影订阅。
    """
    cd_map = cooldowns or {}
    rb_ids = user_rolled_back_sub_ids or set()
    scored: List[Tuple[int, float, Dict[str, Any]]] = []

    for sub in subscriptions or ():
        if not isinstance(sub, dict):
            continue
        try:
            sub_id = int(sub.get("id") or 0)
        except (TypeError, ValueError):
            continue
        if sub_id <= 0:
            continue
        state = str(sub.get("state") or "").strip().upper()
        if state not in ("R", "N"):
            continue
        mtype = normalize_media_type(sub.get("type"))
        if mtype != "movie" and not is_tv_or_unspecified_media_type(sub.get("type")):
            continue
        if is_full_or_non_tv_wash_subscription(sub):
            continue
        tid = extract_tmdb_id_from_record(sub)
        if tid is None:
            continue

        if not force and sub_id in rb_ids:
            continue
        if not force:
            last_cd = float(cd_map.get(str(sub_id)) or 0.0)
            if last_cd > 0 and (now_ts - last_cd) < cooldown_hours * 3600.0:
                continue

        created_ts = _parse_sub_timestamp(sub.get("date"), tz=tz)
        if not force and created_ts is not None and (now_ts - created_ts) < min_age_hours * 3600.0:
            continue

        is_tv = mtype != "movie"
        if is_tv:
            if compute_effective_missing_episodes(sub) <= 0:
                continue

        has_filters = any(
            bool(str(sub.get(k) or "").strip())
            for k in ("resolution", "effect", "include", "exclude")
        )
        upd_ts = _parse_sub_timestamp(sub.get("last_update"), tz=tz)
        age_since_update = (now_ts - upd_ts) if upd_ts is not None else (
            (now_ts - created_ts) if created_ts is not None else (long_stale_hours * 3600.0 + 1.0)
        )

        if has_filters and (force or age_since_update >= stale_hours * 3600.0):
            priority = 0 if (sub.get("resolution") or sub.get("effect")) else 1
            scored.append((priority, -age_since_update, sub))
        elif force or age_since_update >= long_stale_hours * 3600.0:
            scored.append((2, -age_since_update, sub))

    scored.sort(key=lambda x: (x[0], x[1]))
    return [row for _p, _age, row in scored[: max(1, int(max_subs))]]


# ------------------------------------------------------------------
# 9. 同 TMDB 改名目录防分裂对齐与重复目录巡检（v2.6.0）
# ------------------------------------------------------------------

_RE_SEASON_DIR_NAME = re.compile(r"^(?:Season\s*\d+|Specials|SPs|S\d{1,2}|第\s*\d+\s*季)$", re.IGNORECASE)
_RE_TRAILING_FOLDER_YEAR = re.compile(r"^(.*?)\s*[\(（](19\d{2}|20\d{2})[\)）]\s*$")
_RE_DISC_SUBDIR_NAME = re.compile(r"^(?:BDMV|VIDEO_TS|CERTIFICATE)$", re.IGNORECASE)
_KNOWN_MEDIA_FILE_EXTS = frozenset(
    {
        ".mkv",
        ".mp4",
        ".m4v",
        ".mov",
        ".avi",
        ".ts",
        ".m2ts",
        ".rmvb",
        ".flv",
        ".wmv",
        ".webm",
        ".mpg",
        ".mpeg",
        ".vob",
        ".iso",
        ".strm",
        ".bdmv",
        ".srt",
        ".ass",
        ".ssa",
        ".sub",
        ".sup",
        ".vtt",
        ".nfo",
        ".jpg",
        ".jpeg",
        ".png",
        ".webp",
        ".flac",
        ".mp3",
        ".wav",
        ".aac",
        ".ape",
        ".dsf",
    }
)
_GENERIC_MEDIA_ROOT_DIRS = frozenset(
    {
        "media",
        "movies",
        "movie",
        "serials",
        "series",
        "tv",
        "tvshows",
        "shows",
        "anime",
        "downloads",
        "download",
        "other",
        "variety",
        "chinese",
        "电影",
        "电视剧",
        "华语电影",
        "外语电影",
        "国产剧",
        "欧美剧",
        "日韩剧",
        "港台剧",
        "动漫",
        "动画电影",
        "纪录片",
        "综艺",
        "未分类",
    }
)


def strip_trailing_year(folder_name: str) -> Tuple[str, Optional[int]]:
    """从媒体目录名（如「哈利·波特 (2026)」）分离片名主体与末尾括号年份。"""
    raw = str(folder_name or "").strip()
    if not raw:
        return "", None
    m = _RE_TRAILING_FOLDER_YEAR.match(raw)
    if m:
        return m.group(1).strip(), int(m.group(2))
    return raw, None


def extract_media_root_folder(
    dest_path: str,
    media_type: str = "tv",
    *,
    is_dir: Optional[bool] = None,
) -> Optional[Tuple[str, str]]:
    """
    从入库目标文件或蓝光目录路径提取 (父分类目录, 媒体根目录名)。
    例：
      - TV 文件: /media/tv/us/哈利·波特 (2026)/Season 1/哈利·波特 - S01E01.mkv
        -> ('/media/tv/us', '哈利·波特 (2026)')
      - Movie 文件: /media/movies/drama/还有明天 (2023)/还有明天 (2023) - 2160p.mkv
        -> ('/media/movies/drama', '还有明天 (2023)')
      - Movie 蓝光目录: /media/movies/华语电影/还有明天 (2023)
        -> ('/media/movies/华语电影', '还有明天 (2023)')
    """
    norm = str(dest_path or "").replace("\\", "/").strip().rstrip("/")
    if not norm or "/" not in norm:
        return None
    mtype = normalize_media_type(media_type) or "tv"
    base = os.path.basename(norm)
    if is_dir is None:
        ext = os.path.splitext(base)[1].lower()
        path_is_dir = ext not in _KNOWN_MEDIA_FILE_EXTS
    else:
        path_is_dir = bool(is_dir)

    if path_is_dir:
        cur = norm
        if _RE_DISC_SUBDIR_NAME.match(os.path.basename(cur)):
            cur = os.path.dirname(cur).rstrip("/")
        if not cur or cur == "/":
            return None
        if mtype == "tv" and _RE_SEASON_DIR_NAME.match(os.path.basename(cur)):
            root_dir = os.path.dirname(cur).rstrip("/")
        else:
            root_dir = cur
    else:
        parent = os.path.dirname(norm).rstrip("/")
        if not parent or parent == "/":
            return None
        if _RE_DISC_SUBDIR_NAME.match(os.path.basename(parent)):
            parent = os.path.dirname(parent).rstrip("/")
        if not parent or parent == "/":
            return None
        parent_base = os.path.basename(parent)
        if mtype == "tv" and _RE_SEASON_DIR_NAME.match(parent_base):
            root_dir = os.path.dirname(parent).rstrip("/")
        else:
            root_dir = parent

    if not root_dir or root_dir == "/":
        return None
    folder_name = os.path.basename(root_dir).strip()
    parent_dir = os.path.dirname(root_dir).rstrip("/")
    if not folder_name or not parent_dir or folder_name.lower() in _GENERIC_MEDIA_ROOT_DIRS:
        return None
    return parent_dir, folder_name


def extract_render_target_folder_context(
    base_path: str,
    render_str: str,
    *,
    media_type: str,
    current_title: str = "",
    current_title_year: str = "",
) -> Optional[Tuple[str, int, str]]:
    """
    解析 TransferRename 阶段的 (目标父目录, 媒体根目录在 render_str 中的段索引, 当前渲染目录名)。
    仅在段名明确匹配 current_title_year 或 current_title 时返回，绝不误改分类目录或其他层级。
    """
    base_norm = str(base_path or "").replace("\\", "/").strip().rstrip("/")
    rel_norm = str(render_str or "").replace("\\", "/").strip().lstrip("/")
    if not base_norm or not rel_norm:
        return None
    segs = [s for s in rel_norm.split("/") if s]
    if len(segs) < 2:
        return None
    if any(s in (".", "..") for s in segs):
        return None

    mtype = normalize_media_type(media_type)
    if mtype not in ("tv", "movie"):
        return None

    if mtype == "tv" and len(segs) >= 3 and _RE_SEASON_DIR_NAME.match(segs[-2]):
        folder_idx = len(segs) - 3
    else:
        folder_idx = len(segs) - 2

    cand_folder = segs[folder_idx].strip()
    if not cand_folder or cand_folder.lower() in _GENERIC_MEDIA_ROOT_DIRS:
        return None

    t_year = str(current_title_year or "").strip()
    t_plain = str(current_title or "").strip()
    cand_base, _ = strip_trailing_year(cand_folder)
    matches_expected = False
    if t_year and cand_folder == t_year:
        matches_expected = True
    elif t_plain and (cand_folder == t_plain or cand_base == t_plain):
        matches_expected = True
    if not matches_expected:
        return None

    prefix_segs = segs[:folder_idx]
    target_parent_dir = f"{base_norm}/{'/'.join(prefix_segs)}" if prefix_segs else base_norm
    return target_parent_dir.rstrip("/"), folder_idx, cand_folder


def choose_canonical_folder_from_history(
    rows: Sequence[Dict[str, Any]],
    *,
    media_type: str,
    tmdb_id: int,
    target_parent_dir: str,
    existing_folder_checker: Optional[Callable[[str, str, str, str], Optional[bool]]] = None,
) -> Optional[str]:
    """
    从同一 (media_type, tmdb_id, target_parent_dir) 的已成功入库记录中选出主目录名：
      - 若提供了 existing_folder_checker(storage, full_path, folder_name, latest_date) 且明确返回 False（已删除），则剔除绝不复活旧目录；
      - 多个候选并存时按「明确存活优先 -> 文件数最多 -> 最近入库时间最新」选出唯一主目录。
    """
    norm_type = normalize_media_type(media_type)
    norm_parent = str(target_parent_dir or "").replace("\\", "/").strip().rstrip("/")
    if norm_type not in ("tv", "movie") or not tmdb_id or not norm_parent:
        return None

    stats: Dict[str, Dict[str, Any]] = {}
    for row in rows or ():
        if not isinstance(row, dict) or not row.get("status"):
            continue
        if normalize_media_type(row.get("type")) != norm_type:
            continue
        if extract_tmdb_id_from_record(row) != int(tmdb_id):
            continue
        dest = str(row.get("dest") or "").strip()
        if not dest:
            continue
        extracted = extract_media_root_folder(
            dest,
            media_type=norm_type,
            is_dir=row.get("dest_is_dir") if "dest_is_dir" in row else None,
        )
        if extracted is None:
            continue
        p_dir, fname = extracted
        if p_dir.rstrip("/") != norm_parent:
            continue
        storage = str(row.get("dest_storage") or "local").strip().lower()
        entry = stats.setdefault(fname, {"count": 0, "latest_date": "", "storage": storage})
        entry["count"] += 1
        d_str = str(row.get("date") or "").strip()
        if d_str >= entry["latest_date"]:
            entry["latest_date"] = d_str
            entry["storage"] = storage

    if not stats:
        return None

    ranked: List[Tuple[int, int, str, str]] = []
    for fname, info in stats.items():
        full_dir = f"{norm_parent}/{fname}"
        live_flag = 0
        if existing_folder_checker is not None:
            chk = existing_folder_checker(str(info["storage"]), full_dir, fname, str(info["latest_date"]))
            if chk is False:
                continue
            if chk is True:
                live_flag = 1
        ranked.append((live_flag, int(info["count"]), str(info["latest_date"]), fname))

    if not ranked:
        return None
    ranked.sort(reverse=True)
    return ranked[0][3]


def align_rendered_transfer_path(
    render_str: str,
    *,
    folder_idx: int,
    current_title: str,
    canonical_folder: str,
) -> Optional[str]:
    """
    将新渲染的相对路径对齐到已有主目录名，并同步对齐文件名前缀（仅当文件名前缀与新译名精确匹配且后接分隔符时），
    保证洗版入库能落到完全一致的文件路径从而触发原地覆盖。
    """
    canon = str(canonical_folder or "").strip()
    if not canon or canon in (".", "..") or any(ch in canon for ch in ("/", "\\", "\x00", "\r", "\n")):
        return None

    rel_norm = str(render_str or "").replace("\\", "/").strip().lstrip("/")
    segs = [s for s in rel_norm.split("/") if s]
    if folder_idx < 0 or folder_idx >= len(segs) - 1:
        return None

    old_seg = segs[folder_idx].strip()
    if not old_seg or old_seg == canon:
        return None

    old_base_title, old_year = strip_trailing_year(old_seg)
    canon_base_title, canon_year = strip_trailing_year(canon)
    # 若两者均带年份且年份不同，说明可能是不同年份翻拍版本，绝不跨年份合并
    if old_year is not None and canon_year is not None and old_year != canon_year:
        return None

    segs[folder_idx] = canon

    # 同步对齐文件名前缀，确保同集洗版命中同一路径原地覆盖
    new_title_prefix = str(current_title or "").strip() or old_base_title
    if canon_base_title and new_title_prefix and canon_base_title != new_title_prefix:
        fname = segs[-1]
        if fname.startswith(new_title_prefix):
            rest = fname[len(new_title_prefix) :]
            if not rest or rest[0] in (" ", "-", ".", "_", "(", "（"):
                segs[-1] = f"{canon_base_title}{rest}"

    aligned = "/".join(segs)
    return aligned if aligned != rel_norm else None


def audit_duplicate_tmdb_folders_in_history(
    rows: Sequence[Dict[str, Any]],
    *,
    existing_folder_checker: Optional[Callable[[str, str, str, str], Optional[bool]]] = None,
) -> List[Dict[str, Any]]:
    """
    按 (media_type, tmdb_id, dest_storage, parent_dir) 聚合近期成功整理记录，
    检出因 TMDB 译名变动导致同一作品分裂出多个目录的情况（可选跳过已删除旧目录）。
    """
    groups: Dict[Tuple[str, int, str, str], Dict[str, Dict[str, Any]]] = {}
    for row in rows or ():
        if not isinstance(row, dict) or not row.get("status"):
            continue
        mtype = normalize_media_type(row.get("type"))
        if mtype not in ("tv", "movie"):
            continue
        tid = extract_tmdb_id_from_record(row)
        if tid is None:
            continue
        dest = str(row.get("dest") or "").strip()
        if not dest:
            continue
        extracted = extract_media_root_folder(
            dest,
            media_type=mtype,
            is_dir=row.get("dest_is_dir") if "dest_is_dir" in row else None,
        )
        if extracted is None:
            continue
        p_dir, fname = extracted
        storage = str(row.get("dest_storage") or "local").strip().lower()
        gkey = (mtype, int(tid), storage, p_dir)
        fmap = groups.setdefault(gkey, {})
        rec = fmap.setdefault(fname, {"name": fname, "path": f"{p_dir}/{fname}", "count": 0, "latest_date": ""})
        rec["count"] += 1
        d_str = str(row.get("date") or "").strip()
        if d_str > rec["latest_date"]:
            rec["latest_date"] = d_str

    findings: List[Dict[str, Any]] = []
    seen_ids: Set[str] = set()
    for (mtype, tid, storage, _p_dir), fmap in groups.items():
        if len(fmap) < 2:
            continue
        live_folders: List[Dict[str, Any]] = []
        for fname, finfo in fmap.items():
            if existing_folder_checker is not None:
                chk = existing_folder_checker(storage, finfo["path"], fname, str(finfo.get("latest_date") or ""))
                if chk is False:
                    continue
            live_folders.append(finfo)
        if len(live_folders) < 2:
            continue
        live_folders.sort(key=lambda x: (int(x["count"]), str(x["latest_date"])), reverse=True)
        fid = f"dupf:{mtype}:{tid}"
        if fid in seen_ids:
            continue
        seen_ids.add(fid)
        primary_title = strip_trailing_year(live_folders[0]["name"])[0] or live_folders[0]["name"]
        names_desc = " / ".join(f"「{f['name']}」({f['count']}条)" for f in live_folders[:4])
        findings.append(
            {
                "id": fid,
                "kind": "duplicate_tmdb_folder",
                "media_type": mtype,
                "tmdb_id": tid,
                "title": primary_title,
                "folders": live_folders[:6],
                "summary": f"同一作品（TMDB {tid}）存在 {len(live_folders)} 个目录：{names_desc}，疑似译名变动导致目录分裂",
            }
        )
    return findings


# ------------------------------------------------------------------
# 8. 重剪版 / 半集切分合集（集数显著超标）下载前拦截
# ------------------------------------------------------------------

_RE_RECUT_MULTI_SEASON = re.compile(
    r"(?:"
    r"(?<![A-Za-z0-9])S\d{1,2}\s*[-~+至到]\s*S?\d{1,2}(?![A-Za-z0-9])"
    r"|第\s*\d{1,2}\s*[-~+至到]\s*\d{1,2}\s*[季部]"
    r"|第\s*[一二两三四五六七八九十]+\s*[-~+至到]\s*[一二两三四五六七八九十]+\s*[季部]"
    r"|全\s*(?:[2-9]|[1-9]\d|[二两三四五六七八九十]+)\s*[季部]"
    r"|全系列"
    r"|(?<![A-Za-z0-9])\d{1,2}\s*[-~+]\s*\d{1,2}\s*[季部]"
    r"|\bSeasons?[\s._-]*\d{1,2}\s*[-~+]\s*(?:Seasons?[\s._-]*)?\d{1,2}\b"
    r"|\bComplete[\s._-]+(?:Series|Collection)\b"
    r")",
    re.IGNORECASE,
)
_RE_RECUT_TOTAL_EP_DECL = re.compile(
    r"(?:(?:全|共)\s*(\d{2,4})\s*[集话話]"
    r"|(?:(?<!\d)|^)(\d{2,4})\s*[集话話]\s*(?:全|完结|完結))"
)
_RE_RECUT_RANGE_BEFORE_TOTAL = re.compile(r"(?:\d\s*[-~至到]\s*|第\s*)$")
_RE_RECUT_PARTIAL_EP_MARKER = re.compile(
    r"(?:"
    r"更新[至到]\s*第?\s*\d{1,4}"
    r"|更至\s*第?\s*\d{1,4}"
    r"|第\s*\d{1,4}\s*[集话話](?!\s*[-~至到]\s*第?\s*\d)"
    r"|第\s*\d{1,4}\s*[-~至到]\s*第?\s*\d{1,4}\s*[集话話]"
    r"|(?<![A-Za-z0-9\-~])(?:S\d{1,2}\s*)?EP?[\s._]*\d{1,4}(?![A-Za-z0-9])"
    r")",
    re.IGNORECASE,
)
_RE_RECUT_TITLE_EP_RANGE = re.compile(
    r"(?<![A-Za-z0-9])(?:S\d{1,2}\s*)?EP?(\d{1,4})\s*[-~]\s*(?:S\d{1,2}\s*)?(?:EP?)?(\d{1,4})(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_RE_RECUT_PACK_HINT = re.compile(
    r"(?:complete|全集|合集|完结|完結|(?:全|共)\s*\d{2,4}\s*[集话話]|\d{2,4}\s*[集话話]\s*(?:全|完结|完結))",
    re.IGNORECASE,
)
_RE_RECUT_NON_MAIN_FILE = re.compile(
    r"(?:"
    r"(?<![A-Za-z0-9])S00E\d+"
    r"|(?:^|/)(?:specials?|extras?|featurettes?|bonus|ova|oad|sps?|ncop|nced|pv|cm|sample|trailers?|menus?|previews?)/"
    r"|(?<![A-Za-z0-9])(?:sample|trailer|preview\d*|ncop\d*|nced\d*|pv\d*|cm\d*|menu\d*|ova\d*|oad\d*|sp\d*|making|interview)(?![A-Za-z0-9])"
    r"|花絮|预告|預告|幕后|幕後|特辑|特輯|特典|彩蛋|番外|先导|先導|精编|精編|加更|宣传片|宣傳片|访谈|訪談|采访|採訪|小剧场|小劇場|总集篇|總集篇"
    r")",
    re.IGNORECASE,
)
_RE_FILE_EP_ONLY = re.compile(
    r"(?:(?<![A-Za-z0-9])EP?[\s._]*(\d{1,4})(?:\s*[-~]\s*EP?[\s._]*(\d{1,4}))?(?![A-Za-z0-9])"
    r"|第\s*(\d{1,4})\s*(?:[-~至到]\s*第?\s*(\d{1,4})\s*)?[集话話])",
    re.IGNORECASE,
)
_RE_FILE_BRACKET_OR_DASH_EP = re.compile(
    r"(?:\[\s*(\d{1,4})\s*\]|\s-\s*(\d{1,4})(?=\s|\[|\.|$)|-(\d{2,4})(?=\.|\[|\s|$)|^(\d{1,4})(?=\.|\s|_|-)|\.(\d{2,3})(?=\.(?:1080|2160|720|480|4k|web|hd|bluray|hevc|h\.?26[45]|x26[45]|aac|ddp|ac3|mkv|mp4|avi|ts|myTVSUPER)))",
    re.IGNORECASE,
)
_RECUT_VIDEO_EXTS = frozenset({".mkv", ".mp4", ".avi", ".ts", ".m2ts", ".mov", ".wmv", ".flv", ".rmvb", ".webm", ".m4v", ".mpg", ".mpeg"})
_ONGOING_TV_STATUSES = frozenset({"returning series", "in production", "planned"})


def _is_recut_video_file(path_str: str) -> bool:
    ext = os.path.splitext(str(path_str or "").strip())[1].lower()
    return ext in _RECUT_VIDEO_EXTS


def _extract_season_counts_from_mediainfo(media_info: Any) -> Dict[int, int]:
    """零网络 IO 从 MoviePilot MediaInfo 提取所有正片季号 -> 总集数映射。"""
    counts: Dict[int, int] = {}
    if media_info is None:
        return counts
    seasons_map = (
        media_info.get("seasons")
        if isinstance(media_info, dict)
        else getattr(media_info, "seasons", None)
    )
    if isinstance(seasons_map, dict):
        for k, eps in seasons_map.items():
            try:
                sn = int(k)
            except (TypeError, ValueError):
                continue
            if sn > 0 and isinstance(eps, (list, tuple, set)) and len(eps) > 0:
                counts[sn] = len(eps)
    season_info = (
        media_info.get("season_info")
        if isinstance(media_info, dict)
        else getattr(media_info, "season_info", None)
    )
    if isinstance(season_info, (list, tuple)):
        for item in season_info:
            sn = item.get("season_number") if isinstance(item, dict) else getattr(item, "season_number", None)
            ec = item.get("episode_count") if isinstance(item, dict) else getattr(item, "episode_count", None)
            try:
                if sn is not None and int(sn) > 0 and ec is not None and int(ec) > 0:
                    counts.setdefault(int(sn), int(ec))
            except (TypeError, ValueError):
                continue
    return counts


def _is_ongoing_latest_season(media_info: Any, target_season: int, season_counts: Dict[int, int]) -> bool:
    """若作品状态为连载中且目标季是最新一季，TMDB 分集可能尚未补全，跳过重剪拦截以防误杀。"""
    if media_info is None:
        return False
    raw_status = (
        media_info.get("status")
        if isinstance(media_info, dict)
        else getattr(media_info, "status", None)
    )
    if str(raw_status or "").strip().lower() not in _ONGOING_TV_STATUSES:
        return False
    if not season_counts:
        return True
    return int(target_season) >= max(season_counts)


def _infer_single_season_from_text(text: str) -> Optional[int]:
    if not text or _RE_RECUT_MULTI_SEASON.search(text):
        return None
    ms = _RE_SEASON_TAG.search(text) or _RE_EN_SEASON_STRICT.search(text)
    if ms:
        try:
            return int(ms.group(1))
        except ValueError:
            pass
    mc = _RE_CN_SEASON.search(text)
    if mc:
        val = _parse_cn_number(mc.group(1))
        if val is not None:
            return val
    return None


def extract_season_episode_count_from_mediainfo(
    media_info: Any,
    season: Optional[int],
    *,
    allow_single_season_default: bool = True,
) -> Optional[int]:
    """零网络 IO 从 MoviePilot MediaInfo 提取目标季总集数（季号为空时仅在单季剧安全回退到第 1 季）。"""
    counts = _extract_season_counts_from_mediainfo(media_info)
    if not counts:
        return None
    if season is not None and int(season) > 0:
        return counts.get(int(season))
    if allow_single_season_default and len(counts) == 1:
        return next(iter(counts.values()))
    return None


def _is_recut_overflow(observed: int, expected: int) -> bool:
    """判定实测集数是否显著超出 TMDB 季总集数（同时满足 >= 1.25 倍且多出 >= 5 集）。"""
    if expected < 6 or observed < 8 or observed <= expected:
        return False
    return observed >= math.ceil(expected * 1.25) and (observed - expected) >= 5


def _extract_declared_total_episodes(text: str) -> Optional[int]:
    if not text:
        return None
    found: List[int] = []
    for m in _RE_RECUT_TOTAL_EP_DECL.finditer(text):
        if m.group(2):
            prefix = text[: m.start(2)]
            if _RE_RECUT_RANGE_BEFORE_TOTAL.search(prefix):
                continue
        raw = m.group(1) or m.group(2)
        if not raw:
            continue
        try:
            val = int(raw)
        except ValueError:
            continue
        if 8 <= val <= 2000:
            found.append(val)
    # 副标题若同时写「全12集（含特典共18集）」，取较小的主季声明值避免误伤
    return min(found) if found else None


def evaluate_recut_pack_selection(
    *,
    torrent_title: str,
    torrent_subtitle: str,
    meta_season: Optional[int],
    meta_end_season: Optional[int],
    meta_ep: Optional[int],
    meta_ep2: Optional[int],
    expected_episodes: Optional[int],
    is_variety: bool = False,
) -> Optional[Tuple[int, int, str]]:
    """
    选种阶段（ResourceSelection）重剪版/半集切分合集判定（零网络 IO）：
      - 仅针对普通电视剧单季整季合集（跳过综艺、S00、多季合集、单集/部分更新种子、低集数未完善条目）；
      - 当显式多集跨度（如 E01-E49）或整季包标题/副标题标明「全N集」（如 myTVSUPER 全49集）
        显著超出 TMDB 季总集数（>= 1.25 倍且多出 >= 5 集）时拦截，让宿主自动回退选原版。
    """
    if is_variety or expected_episodes is None or expected_episodes < 6:
        return None
    if meta_season is not None and meta_season <= 0:
        return None
    if meta_end_season is not None and meta_season is not None and meta_end_season > meta_season:
        return None

    t_title = torrent_title or ""
    t_sub = torrent_subtitle or ""
    combined = f"{t_title} {t_sub}".strip()
    if not combined or _RE_RECUT_MULTI_SEASON.search(combined):
        return None

    observed: Optional[int] = None
    source_desc = ""

    # 1) 显式多集区间（使用跨度 meta_ep2 - meta_ep + 1，避免跨季连续编号如 E25-E48 误伤）
    if meta_ep is not None and meta_ep2 is not None and meta_ep2 > meta_ep:
        span = meta_ep2 - meta_ep + 1
        if span >= 8:
            observed = span
            source_desc = f"集数区间 E{meta_ep:02d}-E{meta_ep2:02d}（共 {span} 集）"
    elif meta_ep is None and meta_ep2 is None:
        rm = _RE_RECUT_TITLE_EP_RANGE.search(t_title)
        if rm:
            r1, r2 = int(rm.group(1)), int(rm.group(2))
            if r2 > r1 and (r2 - r1 + 1) >= 8:
                observed = r2 - r1 + 1
                source_desc = f"集数区间 E{r1:02d}-E{r2:02d}（共 {observed} 集）"

    # 2) 单季整季包（无单集号且不含单集/更至/局部区间标记）且明确声明「全N集」
    if observed is None and meta_ep is None and meta_ep2 is None:
        if not _RE_RECUT_PARTIAL_EP_MARKER.search(t_title) and not _RE_RECUT_PARTIAL_EP_MARKER.search(t_sub):
            if _RE_RECUT_PACK_HINT.search(combined):
                decl = _extract_declared_total_episodes(combined)
                if decl is not None:
                    observed = decl
                    source_desc = f"合集标注全 {decl} 集"

    if observed is None or not _is_recut_overflow(observed, expected_episodes):
        return None

    s_label = f"S{int(meta_season):02d}" if meta_season else "当季"
    reason = (
        f"疑似重剪/半集切分版：{source_desc}，显著超出 TMDB {s_label} 总集数（{expected_episodes} 集），"
        f"避免拆包截断覆盖完整原版"
    )
    return observed, expected_episodes, reason


def _parse_season_from_parent_segments(parent_path: str) -> Optional[int]:
    """从最内层目录向外逐段解析季号（识别 S00/S02/Season 0/第二季，防止外层多季目录覆盖内层季号）。"""
    if not parent_path:
        return None
    for seg in reversed([p for p in parent_path.split("/") if p]):
        if _RE_RECUT_MULTI_SEASON.search(seg):
            continue
        ms = _RE_SEASON_TAG.search(seg) or _RE_EN_SEASON_STRICT.search(seg)
        if ms:
            try:
                return int(ms.group(1))
            except ValueError:
                pass
        mc = _RE_CN_SEASON.search(seg)
        if mc:
            val = _parse_cn_number(mc.group(1))
            if val is not None:
                return val
    return None


def _parse_main_video_season_eps(filepath: str) -> Tuple[Optional[int], List[int]]:
    norm = str(filepath or "").replace("\\", "/")
    base = os.path.basename(norm)
    parent = os.path.dirname(norm)
    s, e1, e2 = _fallback_parse_season_ep(base)
    if s is None:
        s = _parse_season_from_parent_segments(parent)
    if e1 is not None:
        end_e = e2 if (e2 is not None and e2 >= e1 and (e2 - e1) <= 10) else e1
        return s, list(range(e1, end_e + 1))

    me = _RE_FILE_EP_ONLY.search(base)
    if me:
        raw1 = me.group(1) or me.group(3)
        raw2 = me.group(2) or me.group(4)
        try:
            ep1 = int(raw1)
            ep2 = int(raw2) if raw2 else ep1
            if 1 <= ep1 <= 2000:
                end_e = ep2 if (ep2 >= ep1 and (ep2 - ep1) <= 10) else ep1
                return s, list(range(ep1, end_e + 1))
        except (TypeError, ValueError):
            pass

    for mb in _RE_FILE_BRACKET_OR_DASH_EP.finditer(base):
        raw = mb.group(1) or mb.group(2) or mb.group(3) or mb.group(4) or mb.group(5)
        if not raw:
            continue
        try:
            ep = int(raw)
        except ValueError:
            continue
        if 1 <= ep <= 1500 and ep not in (480, 720, 1080, 2160) and not (1900 <= ep <= 2099):
            return s, [ep]
    return s, []


def evaluate_recut_pack_submit(
    *,
    file_list: Sequence[str],
    meta_season: Optional[int],
    meta_end_season: Optional[int],
    expected_episodes: Optional[int] = None,
    expected_episodes_resolver: Optional[Callable[[Optional[int]], Optional[int]]] = None,
    torrent_title: str = "",
    torrent_subtitle: str = "",
    is_variety: bool = False,
) -> Optional[Tuple[int, int, str]]:
    """
    提交下载器前（ResourceSubmit）按种子真实内部 file_list 判定重剪/半集切分合集：
      - 过滤非视频文件与 S00/花絮/预告/SP/特典 等非正片附件；
      - 多季合集包（标题/副标题含多季特征，或内部含多个不同正片季号文件）放行，不误伤；
      - 按实际不重复正片集数（len(ep_nums)，而非最大集号）与 TMDB 季总集数比对，
        不误伤跨季连续编号的半季番（如 E25-E48 共 24 集）；
      - 当实际正片集数显著超标（>= 1.25 倍且多出 >= 5 集）时取消提交，避免下载器按前 N 集静默截断。
    """
    if is_variety:
        return None
    if meta_season is not None and meta_season <= 0:
        return None
    if meta_end_season is not None and meta_season is not None and meta_end_season > meta_season:
        return None
    combined_meta = f"{torrent_title or ''} {torrent_subtitle or ''}".strip()
    if combined_meta and _RE_RECUT_MULTI_SEASON.search(combined_meta):
        return None
    if not file_list:
        return None

    seasons_found: Set[int] = set()
    ep_nums: Set[int] = set()
    for raw_f in file_list:
        f_str = str(raw_f or "").strip()
        if not f_str or not _is_recut_video_file(f_str):
            continue
        norm_f = f_str.replace("\\", "/")
        if _RE_RECUT_NON_MAIN_FILE.search(norm_f):
            continue
        s_num, eps = _parse_main_video_season_eps(norm_f)
        if s_num == 0:
            continue
        if s_num is not None and s_num > 0:
            seasons_found.add(s_num)
        for ep in eps:
            if ep > 0:
                ep_nums.add(ep)

    # 包含多个不同正片季号 -> 多季大合集，不按单季重剪版拦截
    if len(seasons_found) > 1:
        return None

    observed_count = len(ep_nums)
    if observed_count < 8:
        return None

    s_eff: Optional[int] = (
        next(iter(seasons_found))
        if len(seasons_found) == 1
        else (meta_season if meta_season is not None else _infer_single_season_from_text(combined_meta))
    )
    resolved_expected = expected_episodes
    if expected_episodes_resolver is not None and (resolved_expected is None or (s_eff is not None and meta_season != s_eff)):
        resolved_expected = expected_episodes_resolver(s_eff)
    if resolved_expected is None or not _is_recut_overflow(observed_count, resolved_expected):
        return None

    s_label = f"S{int(s_eff):02d}" if s_eff else "当季"
    reason = (
        f"种子内含 {observed_count} 个正片分集文件（疑似半集重剪版），显著超出 TMDB {s_label} 总集数（{resolved_expected} 集），"
        f"已取消提交避免下载器仅下前 {resolved_expected} 集造成剧情截断"
    )
    return observed_count, resolved_expected, reason


_RE_MOVIE_COLLECTION_HINT = re.compile(
    r"(?:Complete[\s._-]+Collection|Trilogy|Quadrilogy|Pentalogy|Hexalogy|Anthology|Film[\s._-]+Collection|"
    r"\b(?:1|I)\s*[-~]\s*(?:[2-9]|II|III|IV|V|VI)\b|合集|全集|系列|三部曲|四部曲|五部曲)",
    re.IGNORECASE,
)
_RE_MOVIE_REMASTER_HINT = re.compile(
    r"(?:Remaster(?:ed)?|Restor(?:ed|ation)|Anniversary|Reissue|Re-?Release|重映|修复版?|修復版?)",
    re.IGNORECASE,
)
_RE_SP_EN_STRICT_TOKEN = re.compile(
    r"(?<![A-Za-z0-9])(SP\d{1,2}|SPs|SP|OVA\d{0,2}|OAD\d{0,2}|OAV\d{0,2}|Specials)(?![A-Za-z0-9])",
    re.IGNORECASE,
)
# 仅在无具体正片分集号（SxxExx）且非 Special Edition/Cut/Features 时匹配单数英文 Special
_RE_SP_EN_BARE_SPECIAL = re.compile(
    r"(?<![A-Za-z0-9])(Special)(?!\s*[\s._-]*(?:Edition|Cut|Features?|Release|Collector|Packaging|Delivery))(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_RE_SP_CN_TOKEN = re.compile(
    r"(番外篇|番外|特别篇|特別篇|总集篇|總集篇|SP篇|剧场版|劇場版)",
)
_RE_SP_MIXED_PACK_HINT = re.compile(
    r"(?:(?:\+|含|附|带|帶|加|with|&)\s*(?:SP\d{0,2}|SPs?|Specials?|OVA|OAD|OAV|番外|特别篇|特別篇|特典|花絮|剧场版|劇場版)|"
    r"(?:Complete|全\s*\d+\s*[集话話期]|合集|全集))",
    re.IGNORECASE,
)
_RE_SP_SUBDIR_NON_MAIN = re.compile(
    r"^(?:SPs?|Extras?|Bonus|Specials?|Featurettes?|Menus?|Previews?|Trailers?|PVs?|CMs?|NCOP|NCED|OVA|OAD|OAV|花絮|特典|预告|預告|番外篇?|特别篇|特別篇|剧场版|劇場版|总集篇|總集篇)$",
    re.IGNORECASE,
)
_RE_SP_STRICT_MAIN_EP = re.compile(r"(?<![A-Za-z0-9])S0*([1-9]\d?)E\d{1,4}(?![A-Za-z0-9])", re.IGNORECASE)
_RE_TITLE_SEP_NORM = re.compile(r"[\s._\-'\"&·・:：/\\]+")


def _extract_all_years(text: str, *, max_year: Optional[int] = None) -> List[int]:
    """提取文本中所有合法年份（去重保序），自动排除分辨率/码率等技术数字。"""
    if not text:
        return []
    upper = max_year if max_year is not None else (datetime.now().year + 2)
    out: List[int] = []
    seen: Set[int] = set()
    for m in _RE_YEAR.finditer(str(text)):
        val = int(m.group(1))
        if 1900 <= val <= upper and val not in seen:
            seen.add(val)
            out.append(val)
    return out


def extract_season_years_from_mediainfo(mediainfo: Any) -> Dict[int, int]:
    """零网络 IO 提取 MediaInfo 内各正片季的首播年份映射 {season_num: year}。"""
    result: Dict[int, int] = {}
    if mediainfo is None:
        return result

    def _collect(seq: Any) -> None:
        if not isinstance(seq, (list, tuple)):
            return
        for item in seq:
            if isinstance(item, dict):
                s_raw = item.get("season_number")
                air = item.get("air_date") or item.get("first_air_date")
            else:
                s_raw = getattr(item, "season_number", None)
                air = getattr(item, "air_date", None) or getattr(item, "first_air_date", None)
            try:
                s_num = int(s_raw)
            except (TypeError, ValueError):
                continue
            if s_num <= 0 or not air:
                continue
            yr = parse_year(str(air)[:4])
            if yr is not None and s_num not in result:
                result[s_num] = yr

    if isinstance(mediainfo, dict):
        _collect(mediainfo.get("seasons"))
        _collect(mediainfo.get("season_info"))
        tmdb_info = mediainfo.get("tmdb_info")
        if isinstance(tmdb_info, dict):
            _collect(tmdb_info.get("seasons"))
    else:
        _collect(getattr(mediainfo, "seasons", None))
        _collect(getattr(mediainfo, "season_info", None))
        tmdb_info = getattr(mediainfo, "tmdb_info", None)
        if isinstance(tmdb_info, dict):
            _collect(tmdb_info.get("seasons"))
    return result


def evaluate_remake_year_mismatch(
    *,
    media_type: str,
    torrent_title: str,
    media_year: Optional[int],
    show_titles: Sequence[str] = (),
    meta_season: Optional[int] = None,
    meta_end_season: Optional[int] = None,
    season_years: Optional[Dict[int, int]] = None,
    is_ongoing_target_season: bool = False,
) -> Optional[Tuple[int, int, str, str]]:
    """
    下载前跨年份翻拍 / 明确错季年份护栏（仅解析种子主标题，忽略剧名自带年份，零误杀保守放行）：
      1. 电视剧：
         - 跳过多季合集包；
         - 若主标题全部有效发行年份均早于该剧 TMDB 首播年 2 年及以上（如 1986 版混入 2002 版），拦截；
         - 若为明确多季剧单季订阅（season_years >= 2 季），且主标题年份与目标季年份相差 >= 2 年、
           同时精确命中另一不同正片季首播年（且目标季非连载年番），拦截（如 S01 混入 2010 年的 S04）。
      2. 电影：
         - 跳过系列合集与修复/重映标题；
         - 若主标题全部有效发行年份均与订阅年份相差 >= 3 年（如 2017 真人版混入 1995 动画版），拦截。
    返回 (candidate_year, expected_year, reason_code, reason) 或 None。
    """
    t_title = str(torrent_title or "").strip()
    if not t_title or media_year is None or media_year < 1900:
        return None

    # 剥离尾部的发布组后缀，收集剧名/片名中自带的字面年份（如 1923 / 1899 / 1917 / 2049）
    clean_title = _RE_RELEASE_GROUP.sub("", t_title)
    title_literal_years: Set[int] = set()
    for st in show_titles or ():
        for y in _extract_all_years(str(st or "")):
            title_literal_years.add(y)

    cand_years = [y for y in _extract_all_years(clean_title) if y not in title_literal_years]
    if not cand_years:
        return None

    mtype = str(media_type or "").strip().lower()
    if mtype == "tv":
        if meta_season is not None and meta_season <= 0:
            return None
        if meta_end_season is not None and meta_season is not None and meta_end_season > meta_season:
            return None
        if _RE_RECUT_MULTI_SEASON.search(clean_title):
            return None

        # 规则 A：早于订阅首播年 >= 2 年 -> 跨年份翻拍/旧版误配（如 1986 版混入 2002 版）
        if all(y <= media_year - 2 for y in cand_years):
            obs_year = max(cand_years)
            reason = (
                f"疑似跨年份旧版/翻拍误配：种子标题年份为 {obs_year}，"
                f"早于订阅剧集首播年（{media_year}）超过 1 年，已自动跳过"
            )
            return obs_year, media_year, "remake_year_mismatch", reason

        # 规则 B：多季剧单季订阅，标题年份偏离目标季 >= 2 年且精确命中另一季首播年
        # 注意：西方/PT 常见在 S02+ 标题里沿用剧集首播年（media_year == S01 年份，如 Game.of.Thrones.2011.S04），
        # 因此当 meta_season >= 2 时，严禁把等于 media_year 的年份误判为 S01 错季！
        if (
            meta_season is not None
            and meta_season >= 1
            and not is_ongoing_target_season
            and season_years
            and len(season_years) >= 2
            and meta_season in season_years
        ):
            target_s_year = season_years[meta_season]
            # 只要主标题含与目标季 ±1 年内一致的年份，或者 S02+ 携带剧集首播年（±1 年），放行
            if not any(abs(y - target_s_year) <= 1 for y in cand_years) and not (
                meta_season >= 2 and any(abs(y - media_year) <= 1 for y in cand_years)
            ):
                for y in cand_years:
                    if abs(y - target_s_year) < 2:
                        continue
                    if meta_season >= 2 and abs(y - media_year) <= 1:
                        continue
                    matched_other = [
                        s_num
                        for s_num, s_yr in season_years.items()
                        if s_num != meta_season and s_yr == y and abs(s_yr - target_s_year) >= 2
                    ]
                    if matched_other:
                        other_s = sorted(matched_other)[0]
                        reason = (
                            f"疑似错季年份资源：种子标题年份为 {y}（对应 TMDB S{other_s:02d}），"
                            f"与当前订阅 S{meta_season:02d}（{target_s_year} 年）不符，已自动跳过"
                        )
                        return y, target_s_year, "wrong_season_year_mismatch", reason
        return None

    if mtype == "movie":
        if _RE_MOVIE_COLLECTION_HINT.search(clean_title) or _RE_MOVIE_REMASTER_HINT.search(clean_title):
            return None
        if any(abs(y - media_year) <= 2 for y in cand_years):
            return None
        obs_year = cand_years[0]
        reason = (
            f"疑似同名不同年份影片误配：种子标题年份为 {obs_year}，"
            f"与订阅影片年份（{media_year}）相差 {abs(obs_year - media_year)} 年，已自动跳过"
        )
        return obs_year, media_year, "remake_year_mismatch", reason

    return None


def _strip_show_titles_for_sp(text: str, show_titles: Sequence[str] = ()) -> str:
    """移除剧名本身片段（兼容标点/点号/空格差异，如 Special Ops: Lioness vs Special.Ops.Lioness）与尾部发布组标签。"""
    cleaned = _RE_RELEASE_GROUP.sub("", str(text or ""))
    uniq = sorted({str(t or "").strip() for t in (show_titles or ()) if len(str(t or "").strip()) >= 2}, key=len, reverse=True)
    for st in uniq:
        parts = [p for p in _RE_TITLE_SEP_NORM.split(st) if p]
        if not parts:
            continue
        if len(parts) == 1:
            pat = re.escape(parts[0])
        else:
            pat = r"[\s._\-'\"&·・:：]*".join(re.escape(p) for p in parts)
        cleaned = re.sub(pat, " ", cleaned, flags=re.IGNORECASE)
    return cleaned


def _extract_sp_marker(text: str, *, show_titles: Sequence[str] = (), allow_bare_special: bool = True) -> Optional[str]:
    cleaned = _strip_show_titles_for_sp(text, show_titles=show_titles)
    if not cleaned:
        return None
    mc = _RE_SP_CN_TOKEN.search(cleaned)
    if mc:
        return mc.group(1)
    me = _RE_SP_EN_STRICT_TOKEN.search(cleaned)
    if me:
        return me.group(1)
    # 单数英文 Special 仅在不含明确正片分集编号（如 S06E05）时才视为特别篇，防止单集标题 Special Delivery 误杀
    if allow_bare_special and not _RE_SP_STRICT_MAIN_EP.search(cleaned):
        ms = _RE_SP_EN_BARE_SPECIAL.search(cleaned)
        if ms:
            return ms.group(1)
    return None


def evaluate_sp_as_main_selection(
    *,
    torrent_title: str,
    torrent_subtitle: str = "",
    meta_season: Optional[int] = None,
    meta_ep: Optional[int] = None,
    meta_ep2: Optional[int] = None,
    show_titles: Sequence[str] = (),
    is_variety: bool = False,
) -> Optional[Tuple[str, str]]:
    """
    选种阶段（ResourceSelection）SP / 番外 / 特别篇误入普通剧集正片季护栏：
      - 跳过综艺（由综艺专属护栏处理）和 S00 特别篇订阅；
      - 仅检查种子主标题（避免副标题里「含花絮/番外介绍」误杀）；
      - 若标题或副标题包含「Complete / 全N集 / +SP / 含SP」或多集区间（如 E01-E26.SP）等混合合集提示，
        放行交给 ResourceSubmit 按真实 file_list 判定；
      - 否则命中独立 SP / OVA / OAD / 番外 / 特别篇 / 剧场版 标记时直接拦截。
    """
    if is_variety:
        return None
    if meta_season is not None and meta_season <= 0:
        return None
    t_title = str(torrent_title or "").strip()
    if not t_title:
        return None
    marker = _extract_sp_marker(t_title, show_titles=show_titles)
    if not marker:
        return None
    combined = f"{t_title} {torrent_subtitle or ''}"
    if _RE_SP_MIXED_PACK_HINT.search(combined):
        return None
    # 若标题本身带明确多集区间（如 S01E01-E26 SP），视为混合合集交给 ResourceSubmit 核验 file_list
    if meta_ep is not None and meta_ep2 is not None and (meta_ep2 - meta_ep + 1) >= 6:
        return None
    rm = _RE_RECUT_TITLE_EP_RANGE.search(t_title)
    if rm and (int(rm.group(2)) - int(rm.group(1)) + 1) >= 6:
        return None
    s_label = f"S{int(meta_season):02d}" if meta_season else "正片季"
    reason = f"疑似独立特别篇/番外资源（命中标记「{marker}」）误匹配为 {s_label} 正片，已自动跳过"
    return marker, reason


def evaluate_sp_as_main_submit(
    *,
    file_list: Sequence[str],
    torrent_title: str = "",
    meta_season: Optional[int] = None,
    show_titles: Sequence[str] = (),
    is_variety: bool = False,
) -> Optional[Tuple[str, str]]:
    """
    提交下载器前（ResourceSubmit）按种子真实内部视频文件拦截纯 SP / 番外 / S00 资源误入正片季：
      - 逐段检查路径：忽略含混合合集提示的根文件夹（如 S01.Complete+SP/），不因剧名或发布组误伤正片；
      - 同时捕获「独立特别篇/剧场版/SP 目录 + 纯数字文件名」（如 `沧元图 特别篇/01.mkv`、`Show.S01.Special/01.mkv`）；
      - 只要种子内包含至少 1 个普通正片季视频文件（例如正片全集附带花絮/SP），立即放行；
      - 仅当种子内所有视频文件均为 S00 / SP / OVA / OAD / 番外 / 特别篇 / 剧场版时取消提交。
    """
    if is_variety:
        return None
    if meta_season is not None and meta_season <= 0:
        return None
    video_files = [str(f).strip() for f in (file_list or ()) if str(f).strip() and _is_recut_video_file(str(f))]
    if not video_files:
        return None

    matched_markers: List[str] = []
    for vf in video_files:
        norm_f = vf.replace("\\", "/").lstrip("/")
        parts = [p for p in norm_f.split("/") if p]
        if not parts:
            continue
        base = parts[-1]
        base_stem = os.path.splitext(base)[0]
        dir_parts = parts[:-1]

        s_num, _eps = _parse_main_video_season_eps(norm_f)
        if s_num == 0:
            matched_markers.append("S00")
            continue

        # 1) 检查文件自身是否带独立 SP/番外/特别篇/剧场版标记（已剥离剧名与发布组，且不误伤 S06E05.Special.Delivery）
        fm = _extract_sp_marker(base_stem, show_titles=show_titles)
        if fm:
            matched_markers.append(fm)
            continue

        # 2) 检查子目录与独立非混合根目录（跳过带 Complete/+SP/全N集 等混合合集提示的根目录，防止 S01.Complete+SP/S01E01.mkv 误杀）
        dir_marker: Optional[str] = None
        for idx, seg in enumerate(dir_parts):
            is_root = (idx == 0)
            if _RE_SP_SUBDIR_NON_MAIN.fullmatch(seg.strip()):
                dir_marker = seg.strip()
                break
            if is_root:
                if _RE_SP_MIXED_PACK_HINT.search(seg):
                    continue
                rm_root = _RE_RECUT_TITLE_EP_RANGE.search(seg)
                if rm_root and (int(rm_root.group(2)) - int(rm_root.group(1)) + 1) >= 6:
                    continue
            sm = _extract_sp_marker(seg, show_titles=show_titles)
            if sm and (not is_root or not _RE_SP_STRICT_MAIN_EP.search(base_stem)):
                dir_marker = sm
                break
        if dir_marker:
            matched_markers.append(dir_marker)
            continue

        # 存在至少 1 个正常正片视频文件 -> 混合整季包放行
        return None

    if not matched_markers:
        return None
    uniq = " / ".join(dict.fromkeys(matched_markers))
    s_label = f"S{int(meta_season):02d}" if meta_season else "正片季"
    reason = f"种子内全部 {len(video_files)} 个视频文件均为特别篇/番外/非正片（{uniq}），已阻止误入 {s_label} 正片下载"
    return uniq, reason


def resolve_equivalent_storage_keys(
    storage: Optional[str],
    *,
    storage_configs: Optional[Sequence[Any]] = None,
    host_aliases: Optional[Dict[str, str]] = None,
) -> List[str]:
    """
    解析同一存储的等价键列表（保序去重，保留原始大小写）：
      - 仅当某存储类型唯一绑定到该实例（或宿主官方 StorageHelper 将该类型映射到该主实例）时，
        才建立 `instance_id` ↔ `type` 的双向等价关系；
      - 多实例同类型（如 storage-a / storage-b 同为 u115，或 local + storage-local2）时，
        非主实例绝不映射到共享类型名，防止跨实例误匹配；
      - 绝不跨存储类型映射（如 local 绝不匹配 u115）。
    """
    raw = str(storage or "").strip()
    if not raw:
        return []
    out: List[str] = [raw]
    seen_lower: Set[str] = {raw.lower()}

    def _add(val: Any) -> None:
        s = str(val or "").strip()
        if s and s.lower() not in seen_lower:
            seen_lower.add(s.lower())
            out.append(s)

    raw_l = raw.lower()
    # 1) 宿主 StorageHelper 官方 type -> primary_instance_id 映射（作为权威主实例绑定）
    host_type_to_id: Dict[str, str] = {}
    if isinstance(host_aliases, dict):
        for ref_k, inst_id in host_aliases.items():
            rk = str(ref_k or "").strip()
            ik = str(inst_id or "").strip()
            if not rk or not ik or rk.lower() == ik.lower():
                continue
            host_type_to_id[rk.lower()] = ik
            if raw_l == ik.lower():
                _add(rk)
            elif raw_l == rk.lower():
                _add(ik)

    # 2) SystemConfigKey.Storages 配置表 [{id, type, ...}]（双向均严格校验单实例且不与 host_aliases 冲突）
    type_to_ids: Dict[str, List[str]] = {}
    type_to_seen: Dict[str, Set[str]] = {}
    id_to_type: Dict[str, str] = {}
    for item in storage_configs or ():
        if isinstance(item, dict):
            sid = str(item.get("id") or "").strip()
            stype = str(item.get("type") or "").strip()
        else:
            sid = str(getattr(item, "id", None) or "").strip()
            stype = str(getattr(item, "type", None) or "").strip()
        if sid and stype:
            st_l = stype.lower()
            id_to_type[sid.lower()] = stype
            seen_ids = type_to_seen.setdefault(st_l, set())
            if sid.lower() not in seen_ids:
                seen_ids.add(sid.lower())
                type_to_ids.setdefault(st_l, []).append(sid)

    if raw_l in id_to_type:
        stype = id_to_type[raw_l]
        st_l = stype.lower()
        bound_primary = host_type_to_id.get(st_l)
        if bound_primary is not None:
            if bound_primary.lower() == raw_l:
                _add(stype)
        elif len(type_to_ids.get(st_l, [])) == 1:
            _add(stype)
    elif raw_l in type_to_ids:
        if raw_l not in host_type_to_id:
            ids = type_to_ids[raw_l]
            if len(ids) == 1:
                _add(ids[0])

    return out


def compute_episode_priority_floor(
    episode_priority: Any,
    *,
    total_episode: Optional[int] = None,
    start_episode: Optional[int] = None,
) -> Optional[int]:
    """
    计算剧集目标集范围内单集优先级的最低门槛（只读，不修改订阅表）：
      - 仅当 episode_priority 完整覆盖 [start..total] 且每一集优先级均 > 0 时返回最小值；
      - 任意目标集缺失或优先级 <= 0 时返回 None（保守放行）。
    """
    if isinstance(total_episode, bool) or isinstance(start_episode, bool):
        return None
    try:
        tot = int(total_episode or 0)
    except (TypeError, ValueError, OverflowError):
        return None
    if tot <= 0 or tot > 5000:
        return None
    try:
        start = int(start_episode or 1)
    except (TypeError, ValueError, OverflowError):
        start = 1
    if start <= 0:
        start = 1
    if start > tot:
        return None

    raw_map = episode_priority
    if isinstance(raw_map, str):
        raw_str = raw_map.strip()
        if not raw_str:
            return None
        try:
            raw_map = json.loads(raw_str)
        except Exception:
            return None
    if not isinstance(raw_map, dict) or not raw_map:
        return None

    norm: Dict[int, int] = {}
    for k, v in raw_map.items():
        if isinstance(v, bool) or v is None:
            continue
        try:
            ep = int(str(k).strip())
            pri = int(v)
        except (TypeError, ValueError, OverflowError):
            continue
        if ep > 0 and pri > 0:
            norm[ep] = max(norm.get(ep, 0), pri)

    floor: Optional[int] = None
    for ep in range(start, tot + 1):
        pri = norm.get(ep)
        if pri is None or pri <= 0:
            return None
        if floor is None or pri < floor:
            floor = pri
    return floor


def evaluate_full_pack_downgrade(
    *,
    candidate_priority: Optional[int],
    episode_floor: Optional[int],
    current_priority: Optional[int] = None,
    meta_season: Optional[int] = None,
    meta_end_season: Optional[int] = None,
    meta_ep: Optional[int] = None,
    meta_ep2: Optional[int] = None,
    target_episodes_count: Optional[int] = None,
    video_file_count: Optional[int] = None,
    torrent_title: str = "",
    torrent_subtitle: str = "",
) -> Optional[Tuple[int, int, str]]:
    """
    全集洗版（best_version_full=1）只读防降级护栏：
      - 仅作用于单季整季包（跳过单集、部分区间分集、S00、多季合集包与单文件非整季提交）；
      - 取已有单集最低优先级 episode_floor 作为门槛；
      - 候选整季包优先级 candidate_priority 严格低于 episode_floor 时拒绝，
        同档或更高（>= episode_floor）放行交由主程序原生逻辑处理；
      - 不修改订阅表 current_priority，零跨插件写冲突。
    """
    if episode_floor is None or episode_floor <= 0:
        return None
    if candidate_priority is None or isinstance(candidate_priority, bool):
        return None
    try:
        cand_pri = int(candidate_priority)
    except (TypeError, ValueError, OverflowError):
        return None
    if cand_pri <= 0:
        return None
    if meta_season is not None and meta_season <= 0:
        return None
    if meta_end_season is not None and meta_end_season > (meta_season if meta_season is not None else 1):
        return None

    combined = f"{torrent_title or ''} {torrent_subtitle or ''}".strip()
    if combined and _RE_RECUT_MULTI_SEASON.search(combined):
        return None

    # 跳过单集或局部区间分集，仅拦截整季包
    if meta_ep is not None:
        if meta_ep2 is None or meta_ep2 <= meta_ep:
            return None
        if target_episodes_count is not None and target_episodes_count >= 2:
            if (meta_ep2 - meta_ep + 1) < target_episodes_count:
                return None
    else:
        if _RE_RECUT_PARTIAL_EP_MARKER.search(torrent_title or "") or _RE_RECUT_PARTIAL_EP_MARKER.search(torrent_subtitle or ""):
            return None

    # ResourceSubmit 阶段若已知种子内正片视频数明显少于目标全集数（如单集文件），放行
    if video_file_count is not None and target_episodes_count is not None and target_episodes_count >= 2:
        if video_file_count < target_episodes_count:
            return None

    if cand_pri >= episode_floor:
        return None

    s_label = f"S{int(meta_season):02d}" if meta_season else "当季"
    cur_hint = f"（当前基线={current_priority}）" if current_priority is not None else ""
    reason = (
        f"全集洗版防降级：候选整季包优先级 {cand_pri} 低于 {s_label} 已有单集最低质量门槛（{episode_floor}）{cur_hint}，"
        f"已跳过低画质整季包"
    )
    return cand_pri, episode_floor, reason
