"""综艺搜索/匹配闭环自强化核心逻辑：样本归纳、200 条正片零误伤回归闸门、日志缺集自诊与节目策略档案。"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta
import json
import os
from pathlib import Path
import re
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from .guard_rules import (
    TmdbEpisodeInfo,
    classify_variety_extra_tag,
    compute_effective_missing_episodes,
    detect_tmdb_variety_split_strategy,
    detect_variety_pilot_offset,
    extract_air_date_from_filename,
    extract_downloaded_episodes_from_sub,
    extract_tmdb_id_from_record,
    extract_variety_part_from_filename,
    has_scrapable_variety_plus_specials,
    is_full_or_non_tv_wash_subscription,
    is_tv_or_unspecified_media_type,
    normalize_media_type,
    parse_season_number,
    sanitize_secret_text,
)

VIDEO_EXTENSIONS = frozenset({".mkv", ".mp4", ".ts", ".m2ts", ".avi", ".mov", ".wmv", ".flv", ".webm", ".rmvb"})

_RE_CJK_TOKEN = re.compile(r"^[\u4e00-\u9fff]{2,8}$")
_RE_EN_TOKEN = re.compile(r"^[A-Za-z]{2,}(?:[._-][A-Za-z]{2,})*$")
_RE_CN_ORDINAL_REJECT = re.compile(
    r"^(?:第[一二三四五六七八九十百\d]+[季期集部篇]|全[一二三四五六七八九十百\d]+[季期集]|[上中下][集部篇]?)$"
)
_RE_CN_BRACKET_MOD = re.compile(r"[【\[（(]([\u4e00-\u9fff]{2,6})[】\]）)]")
_RE_DOT_CN_MOD = re.compile(r"[.\s_-]([\u4e00-\u9fff]{2,5}(?:版|篇|集|秀|看|聊|访|记|录|谈))(?=[.\s_-]|$)")
_RE_DOT_EN_MOD = re.compile(
    r"(?<![A-Za-z0-9])S\d{1,2}E\d{1,3}[.\s_-]+([A-Za-z]{4,14})(?=[.\s_-]+(?:19\d{2}|20\d{2}|2160p|1080p|720p|4K|WEB|HDR|SDR|H265|H264|HEVC|AAC|DDP))",
    re.IGNORECASE,
)

# 严禁被自学习纳入非正片排除词典的通用技术词、流媒体/来源词、字幕词、状态/分段词与正片词
FORBIDDEN_LEARNED_TOKENS = frozenset(
    {
        # 编码/清晰度/音视频/封装
        "1080p",
        "2160p",
        "720p",
        "4k",
        "uhd",
        "hdr",
        "hdr10",
        "hdr10p",
        "hdr10plus",
        "hdrvivid",
        "dovi",
        "dolby",
        "vision",
        "dv",
        "sdr",
        "hlg",
        "hevc",
        "h265",
        "h264",
        "x265",
        "x264",
        "av1",
        "vp9",
        "aac",
        "ddp",
        "ac3",
        "dts",
        "flac",
        "opus",
        "atmos",
        "truehd",
        "web",
        "web-dl",
        "webdl",
        "webrip",
        "bluray",
        "bdrip",
        "dvdrip",
        "remux",
        "hdtv",
        "hfr",
        "50fps",
        "60fps",
        "120fps",
        "10bit",
        "8bit",
        "mkv",
        "mp4",
        "hybrid",
        "mandarin",
        "cantonese",
        "subbed",
        # 通用剧集结构词、状态词、类别词与正片词
        "complete",
        "part",
        "part1",
        "part2",
        "part3",
        "season",
        "episode",
        "full",
        "main",
        "live",
        "special",
        "watch",
        "game",
        "show",
        "movie",
        "film",
        "china",
        "chinese",
        "uncut",
        "extended",
        "remastered",
        "proper",
        "repack",
        "internal",
        "finale",
        "final",
        "plus",  # 加更/Plus 由 Season 0 可刮削逻辑单独管理，不进自学习硬排除
        "加更",
        "加更版",
        "正片",
        "完整",
        "完整版",
        "高清",
        "高清版",
        "超清",
        "超清版",
        "蓝光",
        "蓝光版",
        "国语",
        "国语版",
        "粤语",
        "粤语版",
        "中字",
        "中文字幕",
        "简体中文",
        "繁体中文",
        "内嵌中字",
        "内封中字",
        "简繁中字",
        "简繁字幕",
        "官方中字",
        "双语",
        "简繁",
        "字幕",
        "全集",
        "合集",
        "完结",
        "已完结",
        "更新中",
        "连载中",
        "上集",
        "下集",
        "中集",
        "上下集",
        "杜比视界",
        "杜比全景声",
        "高帧率",
        "帧享",
        "臻彩",
        "臻彩版",
        "高码",
        "高码版",
        "高码率",
        "无台标",
        "无广告",
        "无广告版",
        "纯净版",
        "官方",
        "官方版",
        "海外版",
        "国际版",
        "网络版",
        "电视版",
        "重制版",
        "修复版",
        "会员",
        "会员版",
        "會員版",
        "尊享",
        "尊享版",
        "未删减",
        "未删减版",
        "加长",
        "加长版",
        "无水印",
        "真人秀",
        "脱口秀",
        "综艺",
        "大结局",
        "总决赛",
        "特别",
        "独家",
        "现场",
        # 常见 PT 站点前缀地区/类型/频道标签（如北洋园 [大陆][美剧][国产]）
        "大陆",
        "中国大陆",
        "中国",
        "内地",
        "港台",
        "香港",
        "台湾",
        "日本",
        "韩国",
        "日韩",
        "欧美",
        "美国",
        "英国",
        "法国",
        "泰国",
        "印度",
        "国剧",
        "国产",
        "国产剧",
        "大陆剧",
        "陆剧",
        "港剧",
        "台剧",
        "日剧",
        "韩剧",
        "美剧",
        "英剧",
        "泰剧",
        "剧集",
        "电视剧",
        "电影",
        "动画",
        "动漫",
        "国漫",
        "日漫",
        "纪录片",
        "记录片",
        "喜剧",
        "悬疑",
        "爱情",
        "动作",
        "科幻",
        "剧情",
        "奇幻",
        "犯罪",
        "古装",
        "音乐",
        "体育",
        "晚会",
        # 流媒体平台缩写与常见发布组
        "amzn",
        "dsnp",
        "atvp",
        "hmax",
        "pmtp",
        "wetv",
        "cctv",
        "viutv",
        "tving",
        "wavve",
        "hulu",
        "kktv",
        "bili",
        "qiyi",
        "viu",
        "linetv",
        "youtube",
        "paramount",
        "peacock",
        "discovery",
        "tencent",
        "youku",
        "iqiyi",
        "mgtv",
        "mango",
        "bilibili",
        "netflix",
        "amazon",
        "disney",
        "apple",
        "friday",
        "mewatch",
        "mytvsuper",
        "adweb",
        "hhweb",
        "ubweb",
        "ourtv",
        "hdsky",
        "hdsweb",
        "chd",
        "chdweb",
        "frds",
        "cmct",
        "cmctv",
        "wiki",
        "zmweb",
        "fltth",
        "pterweb",
        "leagueweb",
        "mweb",
        "腾讯",
        "优酷",
        "爱奇艺",
        "芒果",
        "哔哩哔哩",
    }
)

# 内置基准正片样例，确保即便库内历史记录较少，也不会学出误伤正片的宽泛词
_BUILTIN_MAIN_SANITY_CORPUS: Tuple[str, ...] = (
    "现在就出发.Natural.High.S04E01.2026.2160p.TX.WEB-DL.H265.DDP2.0-ADWeb.mkv",
    "喜人奇妙夜.Amazing.Night.S03E02.2026.2160p.TX.WEB-DL.H265.DDP2.0-ADWeb.mkv",
    "奔跑吧.Keep.Running.S12E01.20250412.2160p.WEB-DL.H265.AAC-HHWEB.mkv",
    "十三邀.Thirteen.Talks.S09E01.2026.2160p.WEB-DL.H265.DDP2.0-ADWeb.mkv",
    "一饭封神.Chef.of.China.S01E01.2025.1080p.WEB-DL.H264.AAC-HHWEB.mp4",
    "Show.S01E01.2025.2160p.AMZN.DSNP.ATVP.WeTV.HDR10.Plus.Dolby.Digital.Plus.Disney.Plus.WEB-DL.mkv",
    "某综艺.第1期正片.上集.下集.2026.2160p.完整版.臻彩版.官方版.杜比视界.高帧率.中文字幕.内封中字.国语中字.mkv",
    "某综艺.第2期上.大结局.2026.2160p.会员版.已完结.WEB-DL.mkv",
)

_LOG_DIAG_KEYWORDS = (
    "未匹配",
    "没有找到",
    "未找到",
    "跳过",
    "过滤",
    "排除",
    "识别失败",
    "整理失败",
    "拦截",
    "取消",
    "不满足",
    "不符合",
    "匹配到可选资源",
    "exclude",
    "include",
    "transferfailed",
    "error",
    "warning",
)


@dataclass(frozen=True)
class TokenValidationResult:
    passed: bool
    normalized_token: str = ""
    lang: str = ""  # "cn" | "en"
    reason: str = ""
    colliding_filename: str = ""


@dataclass(frozen=True)
class CandidateLearnedToken:
    token: str
    lang: str
    reason: str
    samples: Tuple[str, ...] = ()


@dataclass(frozen=True)
class OverdueVarietySub:
    sub_id: int
    tmdb_id: int
    title: str
    season: int
    lack_episode: int
    overdue_episodes: Tuple[int, ...] = ()
    latest_aired_date: str = ""


@dataclass(frozen=True)
class VarietyDiagResult:
    sub_id: int
    tmdb_id: int
    title: str
    season: int
    summary: str
    root_cause: str = ""
    suggested_rule: str = ""
    suggested_whitelist_token: str = ""
    log_sample_count: int = 0
    obs_sample_count: int = 0


def is_video_filename(path_str: str) -> bool:
    ext = os.path.splitext(str(path_str or "").strip())[1].lower()
    return ext in VIDEO_EXTENSIONS


def normalize_learned_token(token: str) -> Tuple[str, str]:
    """规范化候选词并判定语言（cn/en），拒绝非法字符、连续标点（防 ReDoS）与中文序数/分段词。"""
    t = str(token or "").strip()
    if not t:
        return "", ""
    if _RE_CJK_TOKEN.fullmatch(t):
        if _RE_CN_ORDINAL_REJECT.fullmatch(t):
            return "", ""
        return t, "cn"
    if 4 <= len(t) <= 20 and _RE_EN_TOKEN.fullmatch(t):
        return t, "en"
    return "", ""


def _build_en_token_regex(token: str) -> str:
    segs = [re.escape(seg) for seg in re.split(r"[\s._-]+", token) if seg]
    return r"[\s._-]+".join(segs)


def _token_matches_text(token: str, lang: str, text: str) -> bool:
    if not token or not text:
        return False
    if lang == "cn":
        return token in text
    pat = _build_en_token_regex(token)
    if not pat:
        return False
    return bool(re.search(rf"(?<![A-Za-z0-9]){pat}(?![A-Za-z0-9])", text, re.IGNORECASE))


def validate_learned_extra_token(
    token: str,
    *,
    main_filenames: Sequence[str] = (),
    show_titles: Sequence[str] = (),
    existing_learned: Sequence[str] = (),
    whitelist: Sequence[str] = (),
) -> TokenValidationResult:
    """
    自学习综艺非正片候选词的严格安全闸门（零误伤正片回归）：
      1. 语法与长度规范（纯中文 2~8 字 或 英文词 4~20 字符，严禁正则元字符）
      2. 不在白名单、不在禁学通用词表、不与内置或已有自学习词重复
      3. 不出现在已知活跃综艺片名中（防自撞）
      4. 回归近期真实入库正片文件名（最多 200 条）+ 内置基准正片样例，只要误伤 1 条即拒收
    """
    norm, lang = normalize_learned_token(token)
    if not norm:
        return TokenValidationResult(passed=False, reason=f"候选词格式或长度不符合安全要求：{token}")

    norm_l = norm.lower()
    if norm_l in FORBIDDEN_LEARNED_TOKENS:
        return TokenValidationResult(passed=False, normalized_token=norm, lang=lang, reason=f"禁止学习通用技术/平台/正片词：{norm}")

    wl_set = {str(w or "").strip().lower() for w in whitelist if str(w or "").strip()}
    if norm_l in wl_set:
        return TokenValidationResult(passed=False, normalized_token=norm, lang=lang, reason=f"该词已在用户白名单中：{norm}")

    ex_set = {str(x or "").strip().lower() for x in existing_learned if str(x or "").strip()}
    if norm_l in ex_set:
        return TokenValidationResult(passed=False, normalized_token=norm, lang=lang, reason=f"该词已在自学习词典中：{norm}")

    # 若内置词表已能识别，无需重复学习
    probe = f"测试综艺.{norm}.S01E01.2026.mkv"
    if classify_variety_extra_tag(probe):
        return TokenValidationResult(passed=False, normalized_token=norm, lang=lang, reason=f"内置非正片词表已覆盖：{norm}")

    # 检查不与已知节目片名自撞
    for st in show_titles:
        s = str(st or "").strip()
        if not s:
            continue
        if _token_matches_text(norm, lang, s):
            return TokenValidationResult(
                passed=False,
                normalized_token=norm,
                lang=lang,
                reason=f"候选词与节目片名「{s}」冲突",
            )

    # 验证可安全编译
    try:
        if lang == "en":
            pat = _build_en_token_regex(norm)
            re.compile(rf"(?<![A-Za-z0-9]){pat}(?![A-Za-z0-9])", re.IGNORECASE)
        else:
            re.compile(re.escape(norm))
    except re.error as exc:
        return TokenValidationResult(passed=False, normalized_token=norm, lang=lang, reason=f"正则编译失败：{exc}")

    # 200 条真实入库正片 + 内置基准正片零误伤回归
    corpus: List[str] = list(_BUILTIN_MAIN_SANITY_CORPUS)
    for fn in main_filenames[:200]:
        base = os.path.basename(str(fn or "").replace("\\", "/")).strip()
        if not base:
            continue
        # 跳过本身已命中内置非正片标记的历史文件，仅对真实正片做回归
        if classify_variety_extra_tag(base):
            continue
        corpus.append(base)

    for sample in corpus:
        if _token_matches_text(norm, lang, sample):
            return TokenValidationResult(
                passed=False,
                normalized_token=norm,
                lang=lang,
                reason=f"误伤已有正片文件：{sample}",
                colliding_filename=sample,
            )

    return TokenValidationResult(passed=True, normalized_token=norm, lang=lang)


def _obs_unit_key_and_text(obs: Dict[str, Any]) -> Tuple[str, str]:
    """将单条观测归约为一个候选种子单元，杜绝用同一条种子的 inner_files 反过来对照它自己的 torrent_title。"""
    t_title = str(obs.get("torrent_title") or "").strip()
    v_files = [
        os.path.basename(str(fn or "").replace("\\", "/")).strip()
        for fn in (obs.get("inner_files") or ())
        if is_video_filename(str(fn or ""))
    ]
    parts = [p for p in ([t_title] + v_files) if p]
    if not parts:
        return "", ""
    key = (t_title or v_files[0]).lower()
    return key, " ".join(parts)


def _strip_leading_site_prefix_brackets(text: str, show_title: str = "") -> str:
    """
    剥离 PT 站点加在标题最开头的地区/分类前缀方括号（如 `[大陆][一年一度笑声大会][...]` 中的 `[大陆]`），
    避免把站点统一前缀误当作剧名/集号之后的衍生片修饰词。
    """
    s = str(text or "").strip()
    if not s:
        return ""
    if show_title and len(show_title) >= 2:
        idx = s.lower().find(show_title.lower())
        if idx > 0:
            prefix = s[:idx]
            # 若片名之前全是 [xxx]/【xxx】 形式的站点分类前缀，直接裁掉该前缀
            if re.fullmatch(r"(?:\s*[【\[（(][^】\]）)]{1,16}[】\]）)]\s*)+", prefix):
                return s[idx:]
    # 无片名定位时，剥离开头连续的短括号前缀（仅当后面仍有实质内容时）
    m = re.match(r"^((?:[【\[][^】\]]{1,8}[】\]])+)\s*(.+)$", s)
    if m and len(m.group(2)) >= 6:
        return m.group(2)
    return s


def _collect_episode_buckets(observations: Sequence[Dict[str, Any]]) -> Dict[Tuple[int, int, int], Dict[str, str]]:
    """按 (tmdb_id, season, episode) 归集去重后的候选种子单元 {obs_key: combined_text}。"""
    buckets: Dict[Tuple[int, int, int], Dict[str, str]] = {}
    for obs in observations:
        tid = int(obs.get("tmdb_id") or 0)
        season = parse_season_number(obs.get("season")) or 0
        eps = [int(e) for e in (obs.get("episodes") or ()) if isinstance(e, int) and e > 0]
        if tid <= 0 or season <= 0 or not eps:
            continue
        obs_key, combined = _obs_unit_key_and_text(obs)
        if not obs_key or not combined:
            continue
        for ep in eps[:4]:
            b = buckets.setdefault((tid, season, ep), {})
            prev = b.get(obs_key, "")
            if len(combined) > len(prev):
                b[obs_key] = combined
    return buckets


def verify_token_grounded_in_observations(
    token: str,
    observations: Sequence[Dict[str, Any]],
    *,
    min_occurrences: int = 2,
    require_contrastive: bool = True,
) -> bool:
    """
    验证候选词（含大模型提炼词）确实锚定在观测样本中：
      1. 至少出现在 min_occurrences 条不同观测候选（按 torrent_title 去重）中；
      2. 若 require_contrastive=True，要求至少存在 1 个同 (tmdb_id, season, ep) 桶同时包含
         「带该词的候选」与「另一条不同候选且整条不含该词、非已知非正片的同集正片样本」，
         杜绝同一条种子的 inner_files 自我对照或站点前缀标签被错学。
    """
    norm, lang = normalize_learned_token(token)
    if not norm:
        return False

    matched_obs_keys: Set[str] = set()
    for obs in observations:
        obs_key, combined = _obs_unit_key_and_text(obs)
        if obs_key and combined and _token_matches_text(norm, lang, combined):
            matched_obs_keys.add(obs_key)
    if len(matched_obs_keys) < max(1, min_occurrences):
        return False

    if not require_contrastive:
        return True

    ep_buckets = _collect_episode_buckets(observations)
    for unit_map in ep_buckets.values():
        if len(unit_map) < 2:
            continue
        with_tok_keys = [k for k, txt in unit_map.items() if _token_matches_text(norm, lang, txt)]
        if not with_tok_keys:
            continue
        has_clean_sibling = any(
            k not in with_tok_keys
            and not _token_matches_text(norm, lang, txt)
            and not classify_variety_extra_tag(txt)
            for k, txt in unit_map.items()
        )
        if has_clean_sibling:
            return True
    return False


def extract_candidate_extra_tokens_from_observations(
    observations: Sequence[Dict[str, Any]],
    *,
    existing_learned: Sequence[str] = (),
    min_occurrences: int = 2,
) -> List[CandidateLearnedToken]:
    """
    从搜索候选、提交文件清单与整理拦截观测样本中确定性挖掘反复出现的新非正片修饰词：
      - 强制对比证据（Contrastive Evidence）：仅当同节目同季同集存在不带该修饰词的干净正片对照样本，
        且该未知修饰词在不同样本中出现 >= min_occurrences 次时才提出候选，杜绝把普通正片的平台/格式标签误学成非正片词。
    """
    token_samples: Dict[str, Dict[str, Any]] = {}

    def _record(raw_tok: str, sample_text: str, hint_reason: str) -> None:
        norm, lang = normalize_learned_token(raw_tok)
        if not norm:
            return
        if norm.lower() in FORBIDDEN_LEARNED_TOKENS:
            return
        if classify_variety_extra_tag(f"测试.{norm}.S01E01.mkv", extra_learned_tokens=existing_learned):
            return
        key = norm.lower()
        bucket = token_samples.setdefault(
            key,
            {"token": norm, "lang": lang, "samples": [], "reason": hint_reason},
        )
        if sample_text not in bucket["samples"] and len(bucket["samples"]) < 5:
            bucket["samples"].append(sample_text)

    for obs in observations:
        show_title = str(obs.get("title") or "").strip()
        texts: List[str] = []
        t_title = str(obs.get("torrent_title") or "").strip()
        if t_title:
            texts.append(t_title)
        for fn in obs.get("inner_files") or ():
            base = os.path.basename(str(fn or "").replace("\\", "/")).strip()
            if base and is_video_filename(base):
                texts.append(base)

        for txt in texts:
            stripped = _strip_leading_site_prefix_brackets(txt, show_title=show_title)
            cleaned = re.sub(re.escape(show_title), " ", stripped, flags=re.IGNORECASE) if len(show_title) >= 2 else stripped
            # 1) 中文括号修饰词：【陪聊版】/【反应篇】（已剥离站点前缀 [大陆]/[美剧]）
            for m in _RE_CN_BRACKET_MOD.finditer(cleaned):
                _record(m.group(1), txt, "在同集存在正片对照时于多个综艺候选标题括号标注中高频出现")
            # 2) 分隔符后的中文版本词：.陪聊版. / .反应篇.
            for m in _RE_DOT_CN_MOD.finditer(cleaned):
                _record(m.group(1), txt, "在同集存在正片对照时于多个综艺文件名修饰段中高频出现")
            # 3) SxxExx 紧跟的英文版本后缀：S04E01.Reaction.2026
            for m in _RE_DOT_EN_MOD.finditer(cleaned):
                _record(m.group(1), txt, "在同集存在正片对照时于多个综艺 SxxExx 集号后作为英文后缀高频出现")

    out: List[CandidateLearnedToken] = []
    for bucket in token_samples.values():
        if len(bucket["samples"]) >= max(1, min_occurrences) and verify_token_grounded_in_observations(
            bucket["token"],
            observations,
            min_occurrences=min_occurrences,
            require_contrastive=True,
        ):
            out.append(
                CandidateLearnedToken(
                    token=bucket["token"],
                    lang=bucket["lang"],
                    reason=bucket["reason"],
                    samples=tuple(bucket["samples"]),
                )
            )
    out.sort(key=lambda x: (-len(x.samples), x.token))
    return out[:10]


def update_variety_show_profile(
    existing_profile: Optional[Dict[str, Any]],
    *,
    tmdb_id: int,
    title: str,
    season_episodes: Sequence[TmdbEpisodeInfo] = (),
    s0_episodes: Sequence[TmdbEpisodeInfo] = (),
    season_number: Optional[int] = None,
    release_group: str = "",
    extra_tag: str = "",
    updated_at: str = "",
) -> Dict[str, Any]:
    """更新单部综艺的持久化发布策略档案（TMDB 拆集策略、先导片偏移、Season 0 加更可刮削性及各发布组统计）。"""
    prof = dict(existing_profile or {})
    prof["tmdb_id"] = int(tmdb_id)
    if title:
        prof["title"] = str(title).strip()
    if season_episodes:
        prof["split_strategy"] = detect_tmdb_variety_split_strategy(season_episodes)
        pilot = detect_variety_pilot_offset(season_episodes)
        prof["pilot_offset"] = pilot[0] if pilot else 0
    if s0_episodes:
        prof["scrapable_plus"] = has_scrapable_variety_plus_specials(s0_episodes, season_number=season_number)

    groups = dict(prof.get("observed_groups") or {})
    grp = str(release_group or "").strip()
    if grp:
        g_entry = dict(groups.get(grp) or {"main_count": 0, "extra_count": 0, "extra_tags": []})
        if extra_tag:
            g_entry["extra_count"] = int(g_entry.get("extra_count") or 0) + 1
            tags = list(g_entry.get("extra_tags") or [])
            if extra_tag not in tags and len(tags) < 10:
                tags.append(extra_tag)
            g_entry["extra_tags"] = tags
        else:
            g_entry["main_count"] = int(g_entry.get("main_count") or 0) + 1
        groups[grp] = g_entry
        if len(groups) > 12:
            # 保留交互最多的前 12 个发布组
            sorted_g = sorted(
                groups.items(),
                key=lambda kv: int(kv[1].get("main_count") or 0) + int(kv[1].get("extra_count") or 0),
                reverse=True,
            )[:12]
            groups = dict(sorted_g)
    prof["observed_groups"] = groups
    if updated_at:
        prof["updated_at"] = updated_at
    return prof


def extract_relevant_log_lines(
    log_dir: str,
    *,
    keywords: Sequence[str],
    max_tail_bytes: int = 262144,
    max_lines: int = 25,
) -> List[str]:
    """
    只读抽取 MoviePilot 日志尾部（最多 256 KiB，O(1) 定位文件尾，不扫描整份大日志），
    过滤同时包含目标节目名称与匹配/过滤/失败关键词的脱敏日志行。
    """
    if not log_dir:
        return []
    clean_kws = [str(k or "").strip().lower() for k in keywords if len(str(k or "").strip()) >= 2]
    if not clean_kws:
        return []

    base_dir = Path(log_dir)
    if not base_dir.is_dir():
        return []

    candidates = [base_dir / "moviepilot.log", base_dir / "moviepilot.log.1"]
    matched: List[str] = []
    seen: Set[str] = set()

    for log_path in candidates:
        if len(matched) >= max_lines:
            break
        if not log_path.is_file():
            continue
        try:
            size = log_path.stat().st_size
            read_len = min(size, max(4096, max_tail_bytes))
            with log_path.open("rb") as fh:
                if size > read_len:
                    fh.seek(size - read_len)
                chunk = fh.read(read_len)
            text = chunk.decode("utf-8", errors="ignore")
            lines = text.splitlines()
            if size > read_len and lines:
                lines = lines[1:]  # 丢弃从半行切开的首行
            for raw_line in reversed(lines):
                line = raw_line.strip()
                if not line:
                    continue
                low = line.lower()
                if not any(kw in low for kw in clean_kws):
                    continue
                if not any(dk in low for dk in _LOG_DIAG_KEYWORDS):
                    continue
                safe = sanitize_secret_text(line)[:260]
                if safe not in seen:
                    seen.add(safe)
                    matched.append(safe)
                    if len(matched) >= max_lines:
                        break
        except OSError:
            continue

    matched.reverse()
    return matched


def find_overdue_variety_subscriptions(
    subscriptions: Sequence[Dict[str, Any]],
    *,
    variety_tmdb_ids: Set[int],
    episodes_by_key: Dict[Tuple[int, int], Sequence[TmdbEpisodeInfo]],
    today: Optional[date] = None,
) -> List[OverdueVarietySub]:
    """筛选活跃且已有剧集过了 TMDB 播出日至少 1 天却仍缺集的综艺订阅，用于缺集自诊。"""
    ref_day = today or date.today()
    cutoff = ref_day - timedelta(days=1)
    out: List[OverdueVarietySub] = []

    for sub in subscriptions:
        state = str(sub.get("state") or "").strip().upper()
        if state in ("S", "STOPPED") or is_full_or_non_tv_wash_subscription(sub):
            continue
        if not is_tv_or_unspecified_media_type(sub.get("type")):
            continue
        sub_id = int(sub.get("id") or 0)
        tid = extract_tmdb_id_from_record(sub)
        if tid is None or tid not in variety_tmdb_ids:
            continue
        season = parse_season_number(sub.get("season")) or 0
        if sub_id <= 0 or season <= 0:
            continue

        eps = episodes_by_key.get((tid, season)) or ()
        raw_total = sub.get("total_episode")
        try:
            parsed_total = int(raw_total) if raw_total is not None and not isinstance(raw_total, bool) else 0
        except (TypeError, ValueError):
            parsed_total = 0
        max_tmdb_ep = max((ep.episode_number for ep in eps if ep.episode_number > 0), default=0)
        total_ep = parsed_total if parsed_total > 0 else max(len(eps), max_tmdb_ep)
        try:
            raw_start = sub.get("start_episode")
            start_ep = max(1, int(raw_start) if raw_start is not None and not isinstance(raw_start, bool) else 1)
        except (TypeError, ValueError):
            start_ep = 1
        if total_ep < start_ep and max_tmdb_ep >= start_ep:
            total_ep = max_tmdb_ep

        raw_lack = sub.get("lack_episode")
        try:
            raw_lack_int = max(0, int(raw_lack) if raw_lack is not None and not isinstance(raw_lack, bool) else 0)
        except (TypeError, ValueError):
            raw_lack_int = 0
        lack = compute_effective_missing_episodes(sub, fallback_total=total_ep)
        if lack <= 0:
            continue

        aired_eps: List[Tuple[date, int]] = []
        for ep in eps:
            if ep.episode_number < start_ep or not ep.air_date:
                continue
            try:
                y, mo, d = (int(x) for x in str(ep.air_date)[:10].split("-"))
                ad = date(y, mo, d)
            except (ValueError, TypeError):
                continue
            if ad <= cutoff:
                aired_eps.append((ad, ep.episode_number))
        if not aired_eps:
            continue
        aired_eps.sort()

        downloaded_eps = extract_downloaded_episodes_from_sub(sub)
        target_span = max(0, total_ep - start_ep + 1) if total_ep >= start_ep else 0
        if downloaded_eps:
            missing_aired = [(ad, ep_num) for ad, ep_num in aired_eps if ep_num not in downloaded_eps]
            if not missing_aired:
                # 所有已播集均已拿到至少一个版本（如分集洗版已下 1080p 等洗 4K），绝不误报缺集
                continue
            dl_in_range = (
                sum(1 for ep_num in downloaded_eps if start_ep <= ep_num <= total_ep)
                if total_ep >= start_ep
                else 0
            )
            progress_missing = max(0, target_span - dl_in_range)
            # 若 raw_lack < progress_missing，说明部分不在 note 中的老集已预先存在于媒体库，须按 raw_lack 防误报
            if target_span > 0 and raw_lack_int < progress_missing:
                dl_from_lack = max(0, target_span - raw_lack_int)
                if len(aired_eps) <= dl_from_lack:
                    continue
            overdue_nums = tuple(ep_no for _d, ep_no in missing_aired[-min(6, len(missing_aired)) :])
            latest_ad = missing_aired[-1][0]
        else:
            dl_from_lack = max(0, target_span - lack) if target_span > 0 else 0
            if len(aired_eps) <= dl_from_lack:
                continue
            overdue_nums = tuple(ep_no for _d, ep_no in aired_eps[-min(6, len(aired_eps)) :])
            latest_ad = aired_eps[-1][0]

        out.append(
            OverdueVarietySub(
                sub_id=sub_id,
                tmdb_id=tid,
                title=str(sub.get("name") or f"TMDB:{tid}").strip(),
                season=season,
                lack_episode=lack,
                overdue_episodes=overdue_nums,
                latest_aired_date=latest_ad.isoformat(),
            )
        )
    return out


def diagnose_overdue_variety_deterministic(
    overdue: OverdueVarietySub,
    *,
    sub_exclude: str = "",
    observations: Sequence[Dict[str, Any]] = (),
    log_lines: Sequence[str] = (),
    season_episodes: Sequence[TmdbEpisodeInfo] = (),
) -> Optional[VarietyDiagResult]:
    """不消耗大模型的确定性缺集自诊（先导片偏移 / 日期命名未对齐 / 上下集拆集 / 排除词疑似拦截）。"""
    pilot = detect_variety_pilot_offset(season_episodes)
    if pilot is not None:
        return VarietyDiagResult(
            sub_id=overdue.sub_id,
            tmdb_id=overdue.tmdb_id,
            title=overdue.title,
            season=overdue.season,
            root_cause="pilot_offset",
            summary=f"已播至 {overdue.latest_aired_date} 仍缺 {overdue.lack_episode} 集：{pilot[1]}",
            log_sample_count=len(log_lines),
            obs_sample_count=len(observations),
        )

    date_hits = 0
    part_hits = 0
    for obs in observations:
        txt = str(obs.get("torrent_title") or "")
        if extract_air_date_from_filename(txt) is not None:
            date_hits += 1
        if extract_variety_part_from_filename(txt) is not None:
            part_hits += 1

    strategy = detect_tmdb_variety_split_strategy(season_episodes) if season_episodes else "unknown"
    if date_hits >= 1:
        return VarietyDiagResult(
            sub_id=overdue.sub_id,
            tmdb_id=overdue.tmdb_id,
            title=overdue.title,
            season=overdue.season,
            root_cause="date_naming",
            summary=(
                f"已播至 {overdue.latest_aired_date} 仍缺 {overdue.lack_episode} 集；"
                f"观测到 {date_hits} 个站点资源按播出日期命名（YYYYMMDD），整理阶段已开启日期自动对齐"
            ),
            log_sample_count=len(log_lines),
            obs_sample_count=len(observations),
        )

    if part_hits >= 1 and strategy == "split_two":
        return VarietyDiagResult(
            sub_id=overdue.sub_id,
            tmdb_id=overdue.tmdb_id,
            title=overdue.title,
            season=overdue.season,
            root_cause="split_two_naming",
            summary=(
                f"已播至 {overdue.latest_aired_date} 仍缺 {overdue.lack_episode} 集；"
                f"TMDB 按每期上/下拆成两集建档，站点候选带分段标记（观测到 {part_hits} 条）"
            ),
            log_sample_count=len(log_lines),
            obs_sample_count=len(observations),
        )

    if sub_exclude and any("排除" in ln or "exclude" in ln.lower() for ln in log_lines):
        return VarietyDiagResult(
            sub_id=overdue.sub_id,
            tmdb_id=overdue.tmdb_id,
            title=overdue.title,
            season=overdue.season,
            root_cause="exclude_blocked",
            summary=(
                f"已播至 {overdue.latest_aired_date} 仍缺 {overdue.lack_episode} 集；"
                f"日志显示存在候选被排除词过滤，请核查订阅排除词或撤回误杀词条"
            ),
            log_sample_count=len(log_lines),
            obs_sample_count=len(observations),
        )

    return None


def build_variety_learning_prompt(
    observations: Sequence[Dict[str, Any]],
    *,
    existing_learned: Sequence[str] = (),
    whitelist: Sequence[str] = (),
) -> Tuple[str, str]:
    """构建大模型自学习提示词：从一批综艺搜索/文件样本中提炼新的高置信度非正片修饰词。"""
    sys_prompt = (
        "你是综艺媒体库命名分析助手。请分析最近观测到的综艺种子标题与内部文件名样本，"
        "仅提炼**确定属于非正片（衍生、陪看、反应、直拍、未播片段、特别企划等）且尚未被内置词表覆盖**的新修饰词。\n"
        "严格要求：\n"
        "1. 绝对不要输出分辨率、编码、音频、流媒体平台、发布组、节目片名、上/中/下分段词、正片/完整版/会员版/加更/Plus。\n"
        "2. 每个候选词必须是纯中文 2~8 字，或纯英文单词 4~20 字符（不含正则符号），且确实在样本里出现。\n"
        "3. 如果没有明确的新非正片词，必须返回空数组 []，宁缺毋滥。\n"
        "仅输出合法 JSON：\n"
        '{"new_extra_tokens": [{"token": "词条", "lang": "cn|en", "reason": "不超过40字说明", "samples": ["样本标题"]}]}'
    )
    compact_obs = [
        {
            "title": str(o.get("title") or "")[:40],
            "torrent_title": str(o.get("torrent_title") or "")[:140],
            "subtitle": str(o.get("subtitle") or "")[:100],
            "inner_files": [os.path.basename(str(f))[:100] for f in (o.get("inner_files") or ())[:4]],
        }
        for o in observations[:30]
    ]
    payload = {
        "already_learned": list(existing_learned[:40]),
        "whitelisted_never_learn": list(whitelist[:40]),
        "recent_variety_observations": compact_obs,
    }
    return sys_prompt, json.dumps(payload, ensure_ascii=False, indent=2)


def _extract_balanced_json_object(raw_text: str) -> Optional[Dict[str, Any]]:
    """使用括号平衡扫描解析首个合法 JSON 对象，避免大模型散文中夹带多余花括号导致贪婪正则失败。"""
    text = str(raw_text or "").strip()
    if not text:
        return None
    fenced = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.DOTALL | re.IGNORECASE)
    if fenced:
        try:
            parsed = json.loads(fenced.group(1))
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass
    start = 0
    while True:
        idx = text.find("{", start)
        if idx < 0:
            return None
        depth = 0
        in_str = False
        escaped = False
        for j in range(idx, len(text)):
            ch = text[j]
            if in_str:
                if escaped:
                    escaped = False
                elif ch == "\\":
                    escaped = True
                elif ch == '"':
                    in_str = False
                continue
            if ch == '"':
                in_str = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    try:
                        parsed = json.loads(text[idx : j + 1])
                        if isinstance(parsed, dict):
                            return parsed
                    except json.JSONDecodeError:
                        break
        start = idx + 1


def parse_variety_learning_response(raw_text: str) -> List[CandidateLearnedToken]:
    """容错解析大模型返回的自学习候选非正片词列表。"""
    obj = _extract_balanced_json_object(raw_text)
    if obj is None:
        return []
    raw_list = obj.get("new_extra_tokens")
    if not isinstance(raw_list, list):
        return []
    out: List[CandidateLearnedToken] = []
    for item in raw_list[:8]:
        if not isinstance(item, dict):
            continue
        norm, lang = normalize_learned_token(str(item.get("token") or ""))
        if not norm:
            continue
        samples_raw = item.get("samples")
        samples = tuple(str(s)[:140] for s in samples_raw[:4] if str(s or "").strip()) if isinstance(samples_raw, list) else ()
        out.append(
            CandidateLearnedToken(
                token=norm,
                lang=lang,
                reason=str(item.get("reason") or "大模型从近期综艺观测样本提炼").strip()[:80],
                samples=samples,
            )
        )
    return out


def build_variety_missing_diag_prompt(
    overdue: OverdueVarietySub,
    *,
    sub_exclude: str = "",
    observations: Sequence[Dict[str, Any]] = (),
    log_lines: Sequence[str] = (),
    season_episodes: Sequence[TmdbEpisodeInfo] = (),
) -> Tuple[str, str]:
    """构建活跃综艺「已过播出日但缺集」的大模型根因诊断提示词。"""
    sys_prompt = (
        "你是 MoviePilot 综艺订阅诊断助手。某个活跃综艺订阅已有剧集过了 TMDB 播出日却仍缺集，"
        "请结合近期搜索观测样本、MoviePilot 日志片段、当前订阅排除词与 TMDB 分集信息，找出最可能的原因。\n"
        "仅输出合法 JSON：\n"
        '{"root_cause": "naming_mismatch|exclude_overfilter|no_source_yet|split_strategy|other", '
        '"summary": "不超过70字的平实中文结论与建议", '
        '"suggested_whitelist_token": "若怀疑某个自学习词误杀正片则填该词，否则留空"}'
    )
    payload = {
        "subscription": {
            "sub_id": overdue.sub_id,
            "title": overdue.title,
            "season": overdue.season,
            "lack_episode": overdue.lack_episode,
            "latest_aired_date": overdue.latest_aired_date,
            "overdue_episodes": list(overdue.overdue_episodes),
            "exclude": sub_exclude[:300],
        },
        "tmdb_recent_episodes": [
            {"ep": e.episode_number, "air_date": e.air_date, "name": e.name[:40]}
            for e in season_episodes[-10:]
        ],
        "recent_observations": [
            {"torrent_title": str(o.get("torrent_title") or "")[:140], "subtitle": str(o.get("subtitle") or "")[:80]}
            for o in observations[:10]
        ],
        "recent_log_lines": list(log_lines[:15]),
    }
    return sys_prompt, json.dumps(payload, ensure_ascii=False, indent=2)


def parse_variety_missing_diag_response_ex(
    raw_text: str,
    overdue: OverdueVarietySub,
    *,
    log_sample_count: int = 0,
    obs_sample_count: int = 0,
) -> Tuple[Optional[VarietyDiagResult], bool]:
    """解析缺集自诊结果，并返回 (diag_or_none, parsed_ok) 以区分「明确无资源」与「返回无法解析」。"""
    obj = _extract_balanced_json_object(raw_text)
    if obj is None:
        return None, False
    root_cause = str(obj.get("root_cause") or "other").strip()[:40]
    if root_cause == "no_source_yet":
        return None, True
    summary = str(obj.get("summary") or "").strip()[:120]
    if not summary:
        return None, False
    return (
        VarietyDiagResult(
            sub_id=overdue.sub_id,
            tmdb_id=overdue.tmdb_id,
            title=overdue.title,
            season=overdue.season,
            root_cause=root_cause,
            summary=summary,
            suggested_whitelist_token=str(obj.get("suggested_whitelist_token") or "").strip()[:30],
            log_sample_count=log_sample_count,
            obs_sample_count=obs_sample_count,
        ),
        True,
    )


def parse_variety_missing_diag_response(
    raw_text: str,
    overdue: OverdueVarietySub,
    *,
    log_sample_count: int = 0,
    obs_sample_count: int = 0,
) -> Optional[VarietyDiagResult]:
    diag, _ok = parse_variety_missing_diag_response_ex(
        raw_text,
        overdue,
        log_sample_count=log_sample_count,
        obs_sample_count=obs_sample_count,
    )
    return diag


def build_variety_token_review_prompt(
    candidates: Sequence[CandidateLearnedToken],
    *,
    show_titles: Sequence[str] = (),
    existing_learned: Sequence[str] = (),
    whitelist: Sequence[str] = (),
) -> Tuple[str, str]:
    """构建候选综艺非正片修饰词的大模型语义终审提示词，杜绝规则聚类误学地区/站点/画质/片名词。"""
    sys_prompt = (
        "你是综艺媒体库词典审查助手。下面是一批由统计聚类或初筛提取出的候选修饰词及对应样本标题，"
        "请你逐词从语义上严格审核：该词是否**确切表示综艺的非正片内容**（如纯享/陪看/反应/衍生/直拍/未播/幕后/特辑/独家彩蛋等）。\n"
        "严厉拒绝以下误学词：\n"
        "- 地区、国家、语言、频道、平台或站点分类标签（如 大陆、国产、华语、日韩、欧美、内娱、真人秀、脱口秀、芒果、腾讯等）；\n"
        "- 画质、帧率、编码、音轨、压制组、字幕组或发布站缩写；\n"
        "- 节目片名、嘉宾/主持人姓名、期数或分段词（上/中/下）；\n"
        "- 正片常见修饰词（正片、完整版、会员版、无删减、高能等）。\n"
        "仅输出合法 JSON，只保留你**明确同意**收入非正片词典的词条：\n"
        '{"approved_tokens": [{"token": "原词条", "reason": "不超过40字的平实中文依据"}]}'
    )
    payload = {
        "candidates": [
            {
                "token": c.token,
                "lang": c.lang,
                "initial_reason": c.reason[:80],
                "sample_titles": list(c.samples[:4]),
            }
            for c in candidates[:15]
        ],
        "active_show_titles": list(show_titles[:25]),
        "already_learned": list(existing_learned[:30]),
        "whitelisted_never_learn": list(whitelist[:30]),
    }
    return sys_prompt, json.dumps(payload, ensure_ascii=False, indent=2)


def parse_variety_token_review_response(
    raw_text: str,
    candidates: Sequence[CandidateLearnedToken],
) -> Optional[List[CandidateLearnedToken]]:
    """
    解析大模型对候选非正片词的语义终审结果。
    返回 None 表示大模型响应无法解析；返回列表（可为空）表示终审通过的候选词。
    """
    obj = _extract_balanced_json_object(raw_text)
    if obj is None or "approved_tokens" not in obj:
        return None
    raw_list = obj.get("approved_tokens")
    if not isinstance(raw_list, list):
        return None
    by_lower: Dict[str, CandidateLearnedToken] = {c.token.lower(): c for c in candidates}
    approved: List[CandidateLearnedToken] = []
    seen: Set[str] = set()
    for item in raw_list[:15]:
        if isinstance(item, str):
            tok = item.strip()
            new_reason = ""
        elif isinstance(item, dict):
            tok = str(item.get("token") or "").strip()
            new_reason = str(item.get("reason") or "").strip()[:80]
        else:
            continue
        key = tok.lower()
        orig = by_lower.get(key)
        if orig is None or key in seen:
            continue
        seen.add(key)
        approved.append(
            CandidateLearnedToken(
                token=orig.token,
                lang=orig.lang,
                reason=new_reason or orig.reason,
                samples=orig.samples,
            )
        )
    return approved
