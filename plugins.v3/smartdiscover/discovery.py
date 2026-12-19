"""智能淘片核心算法、多源兴趣融合、去重与僵尸订阅判定（纯 Python，无 MoviePilot 运行时依赖）。"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
import json
import math
import re
from typing import Any, Iterable, Mapping, Optional, Sequence


# TMDB 标准类型 ID -> 中文名称映射（覆盖电影与剧集常用类型）
TMDB_GENRE_MAP: dict[int, str] = {
    12: "冒险",
    14: "奇幻",
    16: "动画",
    18: "剧情",
    27: "恐怖",
    28: "动作",
    35: "喜剧",
    36: "历史",
    37: "西部",
    53: "惊悚",
    80: "犯罪",
    99: "纪录",
    878: "科幻",
    9648: "悬疑",
    10402: "音乐",
    10749: "爱情",
    10751: "家庭",
    10752: "战争",
    10759: "动作冒险",
    10762: "儿童",
    10763: "新闻",
    10764: "真人秀",
    10765: "科幻奇幻",
    10766: "肥皂剧",
    10767: "脱口秀",
    10768: "战争政治",
    10770: "电视电影",
}

CHANNEL_LABELS: dict[str, str] = {
    "next_season": "追更下一季",
    "sequel": "系列作品补全",
    "seed_movie": "猜你喜欢电影",
    "seed_short_series": "完结短剧精选",
    "douban": "豆瓣口碑精选",
    "trending": "近期口碑热门",
}

ADULT_PROVIDER_KEYS = frozenset({"metatube", "javdb", "javbus", "fanza", "dmm", "fc2", "av"})
ADULT_GENRE_KEYWORDS = ("成人", "情色", "伦理", "av", "jav", "hentai", "adult", "xxx")

# 自动同步或榜单机器人用户名关键字，不计为真人兴趣种子
AUTO_BOT_USER_KEYWORDS = (
    "猫眼",
    "豆瓣榜单",
    "豆瓣热门",
    "订阅助手",
    "榜单",
    "热门",
    "rss",
    "tmdb",
    "bangumi",
    "moviepilot",
    "system",
    "auto",
)

_DOUBAN_WANT_RE = re.compile(r"豆瓣\[([^\]]+)\]想看")
_TITLE_CLEAN_RE = re.compile(r"[\s\-_·:：,，.。!！?？'\"“”‘’()（）\[\]【】/\\]+")
_SEASON_RE = re.compile(r"S(\d+)", re.IGNORECASE)


@dataclass(frozen=True)
class DiscoveryConfig:
    """淘片策略配置快照（不可变，防止运行时配置并发撕裂）。"""

    media_server: str = ""
    notify: bool = True
    llm_enabled: bool = False
    daily_limit: int = 2
    min_rating: float = 7.5
    min_votes: int = 150
    include_movies: bool = True
    include_short_series: bool = True
    max_short_episodes: int = 16
    include_next_seasons: bool = True
    include_sequels: bool = True
    include_douban: bool = True
    include_trending: bool = True
    stale_days: int = 7
    excluded_genres: tuple[str, ...] = ()
    excluded_libraries: tuple[str, ...] = ()
    excluded_users: tuple[str, ...] = ()
    skip_adult_providers: bool = True
    subscribe_username: str = "智能淘片"
    discovery_tag: str = "智能淘片"
    tag_ttl_days: int = 14


@dataclass
class MediaSeed:
    """媒体库或豆瓣想看中的用户兴趣种子作品。"""

    media_type: str  # "movie" | "tv"
    tmdb_id: int
    title: str
    year: str
    genres: tuple[str, ...] = ()
    watched_users: set[str] = field(default_factory=set)
    favorited_users: set[str] = field(default_factory=set)
    wanted_users: set[str] = field(default_factory=set)
    abandoned_users: set[str] = field(default_factory=set)

    @property
    def resonance_score(self) -> float:
        """多人共振权重：收藏 > 豆瓣想看 > 已看，弃剧扣分。"""
        return (
            len(self.favorited_users) * 2.2
            + len(self.wanted_users) * 1.5
            + len(self.watched_users) * 1.0
            - len(self.abandoned_users) * 0.8
        )

    @property
    def positive_users(self) -> set[str]:
        return self.watched_users | self.favorited_users | self.wanted_users

    @property
    def positive_user_count(self) -> int:
        return len(self.positive_users)


@dataclass
class MediaLibrarySnapshot:
    """与具体媒体服务器解耦的标准化库存与多用户画像快照。"""

    server_type: str = ""
    server_name: str = ""
    movie_tmdb_ids: set[int] = field(default_factory=set)
    tv_tmdb_ids: set[int] = field(default_factory=set)
    imdb_ids: set[str] = field(default_factory=set)
    title_keys: set[tuple[str, str, str]] = field(default_factory=set)
    series_max_season: dict[int, int] = field(default_factory=dict)
    series_seasons: dict[int, set[int]] = field(default_factory=dict)
    watched_movies: list[MediaSeed] = field(default_factory=list)
    watched_series: list[MediaSeed] = field(default_factory=list)
    genre_positive_weights: dict[str, float] = field(default_factory=dict)
    genre_abandoned_weights: dict[str, float] = field(default_factory=dict)
    total_movies: int = 0
    total_series: int = 0
    user_count: int = 0


@dataclass
class MpDedupIndex:
    """MoviePilot 全量订阅、订阅历史、下载历史、插件台账与长期忽略名单去重索引。"""

    known_keys: set[tuple[str, int, Optional[int]]] = field(default_factory=set)
    # 仅针对缺少 TMDB ID 的历史条目做 (media_type, norm_title, year, season) 标题兜底，避免误伤同名翻拍
    known_title_keys: set[tuple[str, str, str, Optional[int]]] = field(default_factory=set)
    ignored_keys: set[tuple[str, int, Optional[int]]] = field(default_factory=set)


@dataclass
class DiscoveryCandidate:
    """单条淘片候选。"""

    media_type: str  # "movie" | "tv"
    tmdb_id: int
    title: str
    year: str
    season: Optional[int] = None
    channel: str = "seed_movie"
    imdb_id: str = ""
    original_title: str = ""
    vote_average: float = 0.0
    vote_count: int = 0
    douban_rating: float = 0.0
    release_date: str = ""
    genres: tuple[str, ...] = ()
    overview: str = ""
    poster_url: str = ""
    source_seed_title: str = ""
    source_seed_year: str = ""
    matched_users: set[str] = field(default_factory=set)
    episode_count: int = 0
    adult: bool = False
    is_later_sequel: bool = True
    score: float = 0.0
    reason: str = ""

    @property
    def matched_user_count(self) -> int:
        return len(self.matched_users)

    @property
    def candidate_key(self) -> str:
        if self.media_type == "tv":
            season_num = self.season if self.season is not None else 1
            return f"tv:{self.tmdb_id}:s{season_num}"
        return f"movie:{self.tmdb_id}"

    @property
    def display_title(self) -> str:
        if self.media_type == "tv" and self.season:
            return f"{self.title} 第{self.season}季"
        return self.title


def normalize_title(title: Optional[str]) -> str:
    """将标题标准化，忽略空白与标点，便于无 TMDB ID 条目兜底查重。"""
    if not title:
        return ""
    return _TITLE_CLEAN_RE.sub("", str(title).strip().casefold())


def parse_tmdb_id(value: Any) -> Optional[int]:
    """解析正整数 TMDB ID，无效值返回 None。"""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        num = int(text)
    except ValueError:
        return None
    return num if num > 0 else None


def parse_iso_date(value: Optional[str]) -> Optional[date]:
    """解析 YYYY-MM-DD（或 ISO datetime 前 10 位）为 date 对象。"""
    if not value:
        return None
    text = str(value).strip()
    if len(text) < 10:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def parse_iso_datetime(value: Optional[str], *, default_tz: Any = timezone.utc) -> Optional[datetime]:
    """解析 ISO8601 或 'YYYY-MM-DD HH:MM:SS' 时间字符串为带时区的 UTC datetime。"""
    if not value:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        match = re.match(r"^(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2})\.(\d+)([+-]\d{2}:\d{2})?$", text)
        if match:
            frac = match.group(2)[:6].ljust(6, "0")
            tz_part = match.group(3) or ""
            text = f"{match.group(1)}.{frac}{tz_part}"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=default_tz or timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def extract_provider_ids(item: Mapping[str, Any]) -> tuple[Optional[int], str, bool]:
    """提取媒体条目的 (tmdb_id, imdb_id_lower, has_adult_provider)。"""
    raw = item.get("ProviderIds")
    if not isinstance(raw, Mapping):
        return None, "", False

    tmdb_id: Optional[int] = None
    imdb_id = ""
    has_adult_provider = False

    for key, val in raw.items():
        key_l = str(key or "").strip().lower()
        val_s = str(val or "").strip()
        if not val_s:
            continue
        if key_l in ("tmdb", "tmdbid", "tmdb_id"):
            if tmdb_id is None:
                tmdb_id = parse_tmdb_id(val_s)
        elif key_l in ("imdb", "imdbid", "imdb_id"):
            if not imdb_id:
                imdb_id = val_s.lower()
        elif key_l in ADULT_PROVIDER_KEYS or any(token in key_l for token in ("metatube", "jav", "dmm", "fanza")):
            has_adult_provider = True

    return tmdb_id, imdb_id, has_adult_provider


def is_adult_media_item(item: Mapping[str, Any], has_adult_provider: bool) -> bool:
    """判断媒体库条目是否疑似成人内容。"""
    if has_adult_provider:
        return True
    genres = item.get("Genres") or []
    for genre in genres:
        g = str(genre or "").strip().lower()
        if any(kw in g for kw in ADULT_GENRE_KEYWORDS):
            return True
    return False


def build_library_snapshot(
    library_items: Sequence[Mapping[str, Any]],
    user_signals: Mapping[str, Mapping[str, Sequence[Mapping[str, Any]]]],
    *,
    server_type: str = "",
    server_name: str = "",
    seed_excluded_library_ids: Iterable[str] = (),
    skip_adult_providers: bool = True,
    restrict_signals_to_library: bool = False,
    now_utc: Optional[datetime] = None,
) -> MediaLibrarySnapshot:
    """
    从标准化媒体库条目与多用户观影行为构建库存与画像快照。

    关键设计：
    - 所有非成人库条目全部计入去重库存集合（movie_tmdb_ids / tv_tmdb_ids / imdb_ids / title_keys / series_max_season），
      防止被排除媒体库里的影片被误当作「库外新片」重复订阅；
    - `seed_excluded_library_ids` 仅排除观影统计与种子提取，不破坏全库去重；
    - `resumable` 同时支持 `Movie` 与 `Episode`（Emby/Jellyfin 仅在可播放条目 Movie/Episode 上维护 PlaybackPositionTicks），
      `Episode` 通过 `SeriesId` 归并到所属 `Series` 识别剧集弃坑。
    """
    now = now_utc or datetime.now(timezone.utc)
    abandoned_cutoff = now - timedelta(days=30)
    seed_excluded_ids = {str(x).strip() for x in seed_excluded_library_ids if str(x).strip()}

    snap = MediaLibrarySnapshot(
        server_type=server_type,
        server_name=server_name,
        user_count=len(user_signals),
    )
    # item_id -> (mtype, tmdb_id, title, year, genres, allowed_for_seed)
    item_id_to_meta: dict[str, tuple[str, Optional[int], str, str, tuple[str, ...], bool]] = {}
    seasons_raw: list[Mapping[str, Any]] = []
    adult_series_ids: set[str] = set()

    # 第一遍：扫描全量非成人 Movie 和 Series 建去重库存，同时标记是否允许参与种子统计
    for item in library_items:
        item_type = str(item.get("Type") or "")
        if item_type == "Season":
            seasons_raw.append(item)
            continue
        if item_type not in ("Movie", "Series"):
            continue

        item_id = str(item.get("Id") or "").strip()
        parent_id = str(item.get("ParentId") or "").strip()
        library_id = str(item.get("_LibraryId") or parent_id).strip()

        tmdb_id, imdb_id, has_adult_provider = extract_provider_ids(item)
        if skip_adult_providers and is_adult_media_item(item, has_adult_provider):
            if item_type == "Series" and item_id:
                adult_series_ids.add(item_id)
            continue

        allowed_for_seed = not (library_id and library_id in seed_excluded_ids)
        mtype = "movie" if item_type == "Movie" else "tv"
        title = str(item.get("Name") or "").strip()
        orig_title = str(item.get("OriginalTitle") or "").strip()
        year = str(item.get("ProductionYear") or "").strip()
        genres = tuple(str(g).strip() for g in (item.get("Genres") or []) if str(g).strip())

        existing_meta = item_id_to_meta.get(item_id) if item_id else None
        if existing_meta is not None:
            # 同一条目若同时出现在主库和虚拟库/排除库中，不重复计数，且只要任一库允许作为种子就保留 True
            item_id_to_meta[item_id] = (
                existing_meta[0],
                existing_meta[1] or tmdb_id,
                existing_meta[2] or title,
                existing_meta[3] or year,
                existing_meta[4] or genres,
                existing_meta[5] or allowed_for_seed,
            )
            continue

        if mtype == "movie":
            snap.total_movies += 1
            if tmdb_id:
                snap.movie_tmdb_ids.add(tmdb_id)
        else:
            snap.total_series += 1
            if tmdb_id:
                snap.tv_tmdb_ids.add(tmdb_id)

        if imdb_id:
            snap.imdb_ids.add(imdb_id)
        for raw_t in (title, orig_title):
            nt = normalize_title(raw_t)
            if nt:
                snap.title_keys.add((mtype, nt, year))
                snap.title_keys.add((mtype, nt, ""))

        if item_id:
            item_id_to_meta[item_id] = (mtype, tmdb_id, title, year, genres, allowed_for_seed)

    # 第二遍：扫描 Season，按 SeriesId 或 ParentId 关联剧集，按 tmdb_id 聚合最高本地季号（绝不默认给 1）
    for season_item in seasons_raw:
        series_id = str(season_item.get("SeriesId") or season_item.get("ParentId") or "").strip()
        if not series_id or series_id in adult_series_ids:
            continue
        meta = item_id_to_meta.get(series_id)
        if not meta or meta[0] != "tv" or not meta[1]:
            continue
        series_tmdb_id = meta[1]
        raw_idx = season_item.get("IndexNumber")
        if raw_idx is None or isinstance(raw_idx, bool):
            continue
        try:
            season_num = int(raw_idx)
        except (TypeError, ValueError):
            continue
        if season_num <= 0:
            continue
        snap.series_seasons.setdefault(series_tmdb_id, set()).add(season_num)
        prev = snap.series_max_season.get(series_tmdb_id, 0)
        if season_num > prev:
            snap.series_max_season[series_tmdb_id] = season_num

    # 第三遍：聚合多用户观影 / 收藏 / 弃剧信号
    seeds_by_key: dict[tuple[str, int], MediaSeed] = {}

    def _get_or_create_seed(raw_item: Mapping[str, Any]) -> Optional[MediaSeed]:
        item_type = str(raw_item.get("Type") or "")
        # Episode（来自 IsResumable 查询）映射到所属 Series
        if item_type == "Episode":
            series_id = str(raw_item.get("SeriesId") or "").strip()
            if not series_id or series_id in adult_series_ids:
                return None
            meta = item_id_to_meta.get(series_id)
            if not meta or meta[0] != "tv" or not meta[5]:
                return None
            mtype, tmdb_id, title, year, genres, _allowed = meta
        elif item_type in ("Movie", "Series"):
            item_id = str(raw_item.get("Id") or "").strip()
            if item_id and item_id in adult_series_ids:
                return None
            meta = item_id_to_meta.get(item_id) if item_id else None
            if meta:
                mtype, tmdb_id, title, year, genres, allowed_for_seed = meta
                if not allowed_for_seed:
                    return None
            elif restrict_signals_to_library:
                return None
            else:
                parent_id = str(raw_item.get("ParentId") or "").strip()
                library_id = str(raw_item.get("_LibraryId") or parent_id).strip()
                if library_id and library_id in seed_excluded_ids:
                    return None
                tmdb_id, _, has_adult = extract_provider_ids(raw_item)
                if skip_adult_providers and is_adult_media_item(raw_item, has_adult):
                    return None
                mtype = "movie" if item_type == "Movie" else "tv"
                title = str(raw_item.get("Name") or "").strip()
                year = str(raw_item.get("ProductionYear") or "").strip()
                genres = tuple(str(g).strip() for g in (raw_item.get("Genres") or []) if str(g).strip())
        else:
            return None

        if not tmdb_id:
            return None
        key = (mtype, tmdb_id)
        seed = seeds_by_key.get(key)
        if seed is None:
            seed = MediaSeed(media_type=mtype, tmdb_id=tmdb_id, title=title, year=year, genres=genres)
            seeds_by_key[key] = seed
        return seed

    for user_id, buckets in user_signals.items():
        uid = str(user_id)
        for raw_item in buckets.get("played") or ():
            seed = _get_or_create_seed(raw_item)
            if seed is not None:
                seed.watched_users.add(uid)
                for g in seed.genres:
                    snap.genre_positive_weights[g] = snap.genre_positive_weights.get(g, 0.0) + 1.0

        for raw_item in buckets.get("favorite") or ():
            seed = _get_or_create_seed(raw_item)
            if seed is not None:
                seed.favorited_users.add(uid)
                for g in seed.genres:
                    snap.genre_positive_weights[g] = snap.genre_positive_weights.get(g, 0.0) + 1.8

        abandoned_seen_for_user: set[tuple[str, int]] = set()
        for raw_item in buckets.get("resumable") or ():
            user_data = raw_item.get("UserData") or {}
            if user_data.get("Played"):
                continue
            ticks = user_data.get("PlaybackPositionTicks") or 0
            if ticks <= 0:
                continue
            last_played = parse_iso_datetime(user_data.get("LastPlayedDate"))
            if last_played is None or last_played > abandoned_cutoff:
                continue
            seed = _get_or_create_seed(raw_item)
            if seed is None:
                continue
            key = (seed.media_type, seed.tmdb_id)
            if key in abandoned_seen_for_user:
                continue
            abandoned_seen_for_user.add(key)
            seed.abandoned_users.add(uid)
            for g in seed.genres:
                snap.genre_abandoned_weights[g] = snap.genre_abandoned_weights.get(g, 0.0) + 0.6

    _finalize_seed_lists(snap, seeds_by_key)
    return snap


def _finalize_seed_lists(snap: MediaLibrarySnapshot, seeds_by_key: Mapping[tuple[str, int], MediaSeed]) -> None:
    movies: list[MediaSeed] = []
    series: list[MediaSeed] = []
    for seed in seeds_by_key.values():
        if seed.positive_user_count <= 0 or seed.resonance_score <= 0:
            continue
        if seed.media_type == "movie":
            movies.append(seed)
        else:
            series.append(seed)
    movies.sort(key=lambda s: (-s.resonance_score, -len(s.favorited_users), -len(s.wanted_users), s.tmdb_id))
    series.sort(key=lambda s: (-s.resonance_score, -len(s.favorited_users), -len(s.wanted_users), s.tmdb_id))
    snap.watched_movies = movies
    snap.watched_series = series


def extract_real_mp_user(username: Optional[str], *, plugin_username: str = "智能淘片") -> Optional[str]:
    """从 MoviePilot 订阅/下载记录用户名识别真人用户（如 '豆瓣[JackeyXia]想看'），过滤机器人账号。"""
    raw = str(username or "").strip()
    if not raw:
        return None
    if plugin_username and raw.casefold() == plugin_username.strip().casefold():
        return None

    douban_match = _DOUBAN_WANT_RE.search(raw)
    if douban_match:
        real_name = douban_match.group(1).strip()
        return f"douban:{real_name}" if real_name else None

    raw_l = raw.casefold()
    if any(kw in raw_l for kw in AUTO_BOT_USER_KEYWORDS):
        return None
    return f"mp:{raw}"


def merge_mp_wanted_seeds(
    snap: MediaLibrarySnapshot,
    subscriptions: Sequence[Any],
    subscription_history: Sequence[Any],
    download_history: Sequence[Any],
    *,
    plugin_username: str = "智能淘片",
    recent_days: int = 180,
    now_utc: Optional[datetime] = None,
    local_tz: Any = timezone.utc,
) -> int:
    """
    将 MoviePilot 中真人用户的「豆瓣想看」与手动订阅/下载记录合并进兴趣种子，
    补充近期强烈想看信号（不写入 watched_users，因此不会误触发未看前作的续集/下一季补全）。
    """
    now = now_utc or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=recent_days)

    seeds_by_key: dict[tuple[str, int], MediaSeed] = {}
    for s in snap.watched_movies:
        seeds_by_key[("movie", s.tmdb_id)] = s
    for s in snap.watched_series:
        seeds_by_key[("tv", s.tmdb_id)] = s

    touched: set[tuple[str, int]] = set()

    def _consume(records: Sequence[Any], *, title_attr: str, check_date: bool) -> None:
        for item in records:
            real_user = extract_real_mp_user(getattr(item, "username", None), plugin_username=plugin_username)
            if not real_user:
                continue
            mtype = normalize_mp_media_type(getattr(item, "type", None))
            if mtype not in ("movie", "tv"):
                continue
            src = str(
                getattr(getattr(item, "media_source", None), "value", getattr(item, "media_source", None)) or ""
            ).lower()
            if src not in ("themoviedb", "tmdb"):
                continue
            tmdb_id = parse_tmdb_id(getattr(item, "media_id", None))
            if not tmdb_id:
                continue
            if check_date:
                rec_dt = parse_iso_datetime(getattr(item, "date", None), default_tz=local_tz)
                if rec_dt is not None and rec_dt < cutoff:
                    continue
            title = str(getattr(item, title_attr, None) or "").strip()
            year = str(getattr(item, "year", None) or "").strip()
            key = (mtype, tmdb_id)
            seed = seeds_by_key.get(key)
            if seed is None:
                seed = MediaSeed(media_type=mtype, tmdb_id=tmdb_id, title=title, year=year)
                seeds_by_key[key] = seed
            if real_user not in seed.wanted_users:
                seed.wanted_users.add(real_user)
                touched.add(key)

    _consume(subscriptions, title_attr="name", check_date=False)
    _consume(subscription_history, title_attr="name", check_date=True)
    _consume(download_history, title_attr="title", check_date=True)

    _finalize_seed_lists(snap, seeds_by_key)
    return len(touched)


def parse_seasons_field(seasons_val: Any) -> list[int]:
    """解析 DownloadHistory.seasons（如 'S01', 'S01-S02', 'S01, S02', '1'）为季号列表。"""
    if seasons_val is None or isinstance(seasons_val, bool):
        return []
    if isinstance(seasons_val, int) and seasons_val > 0:
        return [seasons_val]
    text = str(seasons_val).strip()
    if not text:
        return []
    range_match = re.match(r"^S?(\d+)\s*[-~]\s*S?(\d+)$", text, re.IGNORECASE)
    if range_match:
        start, end = int(range_match.group(1)), int(range_match.group(2))
        if 0 < start <= end and (end - start) <= 50:
            return list(range(start, end + 1))
    matches = _SEASON_RE.findall(text)
    if matches:
        return sorted({int(m) for m in matches if int(m) > 0})
    if text.isdigit() and int(text) > 0:
        return [int(text)]
    return []


def normalize_mp_media_type(raw_type: Any) -> Optional[str]:
    """把 MoviePilot 类型值归一化为 'movie' 或 'tv'，非影视类型返回 None。"""
    if raw_type is None:
        return None
    text = str(getattr(raw_type, "value", raw_type) or "").strip().lower()
    if text in ("电影", "movie", "movies"):
        return "movie"
    if text in ("电视剧", "tv", "series", "tvshows"):
        return "tv"
    return None


def parse_candidate_key_tuple(key_str: str) -> Optional[tuple[str, int, Optional[int]]]:
    """解析 'movie:123' 或 'tv:456:s2' 为 (media_type, tmdb_id, season)。"""
    text = str(key_str or "").strip().lower()
    if text.startswith("movie:"):
        tid = parse_tmdb_id(text[6:])
        return ("movie", tid, None) if tid else None
    if text.startswith("tv:"):
        parts = text.split(":")
        if len(parts) >= 2:
            tid = parse_tmdb_id(parts[1])
            if not tid:
                return None
            season_num: Optional[int] = None
            if len(parts) >= 3 and parts[2].startswith("s"):
                season_num = parse_tmdb_id(parts[2][1:])
            return ("tv", tid, season_num)
    return None


def format_candidate_key(media_type: str, tmdb_id: int, season: Optional[int]) -> str:
    if media_type == "tv":
        s = season if season is not None else 1
        return f"tv:{tmdb_id}:s{s}"
    return f"movie:{tmdb_id}"


def _add_mp_record(
    index: MpDedupIndex,
    *,
    raw_type: Any,
    media_source: Any,
    media_id: Any,
    title: Optional[str],
    year: Optional[str] = None,
    season: Optional[int] = None,
    seasons_list: Optional[Sequence[int]] = None,
) -> None:
    mtype = normalize_mp_media_type(raw_type)
    if mtype is None:
        return

    src_text = str(getattr(media_source, "value", media_source) or "").strip().lower()
    tmdb_id = parse_tmdb_id(media_id) if src_text in ("themoviedb", "tmdb") else None
    norm_title = normalize_title(title)
    norm_year = str(year or "").strip()

    if mtype == "movie":
        if tmdb_id:
            index.known_keys.add(("movie", tmdb_id, None))
        elif norm_title:
            # 仅在缺少 TMDB ID 时才按标题+年份兜底，避免老片与翻拍片（如 1984 vs 2021 沙丘）互伤
            index.known_title_keys.add(("movie", norm_title, norm_year, None))
            if not norm_year:
                index.known_title_keys.add(("movie", norm_title, "", None))
        return

    resolved_seasons: list[Optional[int]] = []
    if seasons_list:
        resolved_seasons.extend(s for s in seasons_list if s and not isinstance(s, bool) and s > 0)
    elif season is not None and not isinstance(season, bool) and season > 0:
        resolved_seasons.append(int(season))
    else:
        resolved_seasons.append(None)

    for s in resolved_seasons:
        if tmdb_id:
            index.known_keys.add(("tv", tmdb_id, s))
        elif norm_title:
            index.known_title_keys.add(("tv", norm_title, norm_year, s))
            if not norm_year:
                index.known_title_keys.add(("tv", norm_title, "", s))


def build_mp_dedup_index(
    subscriptions: Sequence[Any],
    subscription_history: Sequence[Any],
    download_history: Sequence[Any],
    plugin_history: Sequence[Mapping[str, Any]],
    ignored_keys: Iterable[str] = (),
    ignored_reset_at: str = "",
) -> MpDedupIndex:
    """构建 MoviePilot 全量去重索引（活动订阅 + 订阅历史 + 下载历史 + 插件台账 + 长期忽略名单）。"""
    index = MpDedupIndex()

    for item in subscriptions:
        _add_mp_record(
            index,
            raw_type=getattr(item, "type", None),
            media_source=getattr(item, "media_source", None),
            media_id=getattr(item, "media_id", None),
            title=getattr(item, "name", None),
            year=getattr(item, "year", None),
            season=getattr(item, "season", None),
        )

    for item in subscription_history:
        _add_mp_record(
            index,
            raw_type=getattr(item, "type", None),
            media_source=getattr(item, "media_source", None),
            media_id=getattr(item, "media_id", None),
            title=getattr(item, "name", None),
            year=getattr(item, "year", None),
            season=getattr(item, "season", None),
        )

    for item in download_history:
        seasons_list = parse_seasons_field(getattr(item, "seasons", None))
        _add_mp_record(
            index,
            raw_type=getattr(item, "type", None),
            media_source=getattr(item, "media_source", None),
            media_id=getattr(item, "media_id", None),
            title=getattr(item, "title", None),
            year=getattr(item, "year", None),
            seasons_list=seasons_list or None,
        )

    reset_ts = str(ignored_reset_at or "").strip()
    for record in plugin_history:
        status = str(record.get("status") or "").strip().lower()
        # expired / rejected 统一由 ignored_keys 权威控制，确保「重置忽略名单」能真正放行
        if status not in ("subscribed", "already_exists"):
            continue
        rec_time = str(record.get("time") or "").strip()
        if reset_ts and rec_time and rec_time <= reset_ts:
            continue
        mtype = normalize_mp_media_type(record.get("media_type"))
        tmdb_id = parse_tmdb_id(record.get("tmdb_id"))
        season_val = record.get("season")
        season_num = (
            int(season_val) if isinstance(season_val, int) and not isinstance(season_val, bool) and season_val > 0 else None
        )
        if mtype and tmdb_id:
            index.known_keys.add((mtype, tmdb_id, None if mtype == "movie" else season_num))
        elif mtype:
            norm_title = normalize_title(record.get("title"))
            norm_year = str(record.get("year") or "").strip()
            if norm_title:
                index.known_title_keys.add((mtype, norm_title, norm_year, None if mtype == "movie" else season_num))

    for key_str in ignored_keys:
        parsed = parse_candidate_key_tuple(key_str)
        if parsed is not None:
            index.ignored_keys.add(parsed)
            index.known_keys.add(parsed)

    return index


def detect_manually_deleted_keys(
    plugin_history: Sequence[Mapping[str, Any]],
    subscriptions: Sequence[Any],
    subscription_history: Sequence[Any],
    download_history: Sequence[Any],
    library_snap: MediaLibrarySnapshot,
    *,
    ignored_reset_at: str = "",
) -> list[str]:
    """
    识别由本插件创建、但既不在当前订阅里、也没完成进入订阅历史/下载历史/媒体库的条目。
    这类条目大概率被管理员手动删除，加入长期忽略名单作为负反馈。
    已超时撤订（expired）或早于 ignored_reset_at 的历史条目不再重复写回忽略名单。
    """
    active_sub_ids = {int(getattr(s, "id")) for s in subscriptions if getattr(s, "id", None) is not None}
    expired_sub_ids = {
        int(rec["subscribe_id"])
        for rec in plugin_history
        if str(rec.get("status") or "").strip().lower() == "expired"
        and isinstance(rec.get("subscribe_id"), int)
        and not isinstance(rec.get("subscribe_id"), bool)
    }
    mp_completed_or_active = build_mp_dedup_index(subscriptions, subscription_history, download_history, ())
    reset_ts = str(ignored_reset_at or "").strip()

    newly_ignored: list[str] = []
    seen: set[str] = set()
    for rec in plugin_history:
        if str(rec.get("status") or "").strip().lower() != "subscribed":
            continue
        rec_time = str(rec.get("time") or "").strip()
        if reset_ts and rec_time and rec_time <= reset_ts:
            continue
        sid = rec.get("subscribe_id")
        if sid is None or isinstance(sid, bool):
            continue
        try:
            sid_int = int(sid)
        except (TypeError, ValueError):
            continue
        if sid_int in active_sub_ids or sid_int in expired_sub_ids:
            continue

        mtype = normalize_mp_media_type(rec.get("media_type"))
        tmdb_id = parse_tmdb_id(rec.get("tmdb_id"))
        if not mtype or not tmdb_id:
            continue
        raw_season = rec.get("season")
        season = (
            int(raw_season)
            if isinstance(raw_season, int) and not isinstance(raw_season, bool) and raw_season > 0
            else (1 if mtype == "tv" else None)
        )

        if mtype == "movie":
            if tmdb_id in library_snap.movie_tmdb_ids or ("movie", tmdb_id, None) in mp_completed_or_active.known_keys:
                continue
        else:
            local_max = library_snap.series_max_season.get(tmdb_id, 0)
            if (season is not None and local_max >= season) or (
                ("tv", tmdb_id, season) in mp_completed_or_active.known_keys
                or ("tv", tmdb_id, None) in mp_completed_or_active.known_keys
            ):
                continue

        key_str = format_candidate_key(mtype, tmdb_id, season)
        if key_str not in seen:
            seen.add(key_str)
            newly_ignored.append(key_str)
    return newly_ignored


def find_stale_plugin_subscriptions(
    subscriptions: Sequence[Any],
    plugin_history: Sequence[Mapping[str, Any]],
    *,
    download_history: Sequence[Any] = (),
    plugin_username: str,
    stale_days: int,
    now_utc: Optional[datetime] = None,
    local_tz: Any = timezone.utc,
) -> list[Any]:
    """
    找出由本插件创建、超过 stale_days 天仍无下载进展的僵尸订阅。
    仅检查本插件创建的订阅（按 subscribe_id 台账或 username 匹配），绝不误删用户订阅、
    已暂停订阅或已在下载历史中开始下载的订阅。
    """
    if stale_days <= 0:
        return []
    now = now_utc or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=stale_days)

    dl_index = build_mp_dedup_index((), (), download_history, ())

    plugin_sub_ids: set[int] = set()
    for rec in plugin_history:
        if str(rec.get("status") or "").strip().lower() != "subscribed":
            continue
        sid = rec.get("subscribe_id")
        if isinstance(sid, int) and not isinstance(sid, bool) and sid > 0:
            plugin_sub_ids.add(sid)

    target_user_l = (plugin_username or "").strip().casefold()
    stale: list[Any] = []
    for sub in subscriptions:
        sid = getattr(sub, "id", None)
        sub_user_l = str(getattr(sub, "username", None) or "").strip().casefold()
        is_ours = (
            isinstance(sid, int) and not isinstance(sid, bool) and sid in plugin_sub_ids
        ) or (bool(target_user_l) and sub_user_l == target_user_l)
        if not is_ours:
            continue

        # 跳过用户手动暂停的订阅（state == "S"）
        if str(getattr(sub, "state", None) or "").strip().upper() == "S":
            continue

        created_dt = parse_iso_datetime(getattr(sub, "date", None), default_tz=local_tz)
        if created_dt is None or created_dt > cutoff:
            continue

        mtype = normalize_mp_media_type(getattr(sub, "type", None))
        tmdb_id = parse_tmdb_id(getattr(sub, "media_id", None))
        season = getattr(sub, "season", None)
        # 若该订阅在 download_history 中已有下载记录（例如慢速 PT 正在拖种），绝不误删
        if mtype == "movie" and tmdb_id and ("movie", tmdb_id, None) in dl_index.known_keys:
            continue
        if mtype == "tv" and tmdb_id and (
            ("tv", tmdb_id, season) in dl_index.known_keys or ("tv", tmdb_id, None) in dl_index.known_keys
        ):
            continue

        if mtype == "tv":
            total_ep = getattr(sub, "total_episode", None)
            lack_ep = getattr(sub, "lack_episode", None)
            if (
                isinstance(total_ep, int)
                and not isinstance(total_ep, bool)
                and total_ep > 0
                and isinstance(lack_ep, int)
                and not isinstance(lack_ep, bool)
                and lack_ep < total_ep
            ):
                continue
        stale.append(sub)
    return stale


def _matches_mp_title(
    mp_index: MpDedupIndex,
    mtype: str,
    titles: Sequence[str],
    year: str,
    season: Optional[int],
) -> bool:
    for nt in titles:
        if not nt:
            continue
        if year and (mtype, nt, year, season) in mp_index.known_title_keys:
            return True
        if (mtype, nt, "", season) in mp_index.known_title_keys:
            return True
    return False


def is_already_known(
    candidate: DiscoveryCandidate,
    library_snap: MediaLibrarySnapshot,
    mp_index: MpDedupIndex,
) -> bool:
    """判断候选是否已存在于媒体库、MoviePilot 任意历史记录或长期忽略名单中。"""
    mtype = candidate.media_type
    tmdb_id = candidate.tmdb_id
    imdb_l = (candidate.imdb_id or "").strip().lower()
    norm_titles = tuple(t for t in (normalize_title(candidate.title), normalize_title(candidate.original_title)) if t)
    year = (candidate.year or "").strip()

    if mtype == "movie":
        if tmdb_id in library_snap.movie_tmdb_ids:
            return True
        if imdb_l and imdb_l in library_snap.imdb_ids:
            return True
        for nt in norm_titles:
            if year and ("movie", nt, year) in library_snap.title_keys:
                return True
            if not year and ("movie", nt, "") in library_snap.title_keys:
                return True
        if ("movie", tmdb_id, None) in mp_index.known_keys:
            return True
        if _matches_mp_title(mp_index, "movie", norm_titles, year, None):
            return True
        return False

    season = candidate.season if candidate.season is not None else 1

    if candidate.channel == "next_season":
        local_max = library_snap.series_max_season.get(tmdb_id, 0)
        if local_max <= 0 or season <= local_max:
            return True
        if ("tv", tmdb_id, season) in mp_index.known_keys:
            return True
        if _matches_mp_title(mp_index, "tv", norm_titles, year, season):
            return True
        return False

    if tmdb_id in library_snap.tv_tmdb_ids:
        return True
    if imdb_l and imdb_l in library_snap.imdb_ids:
        return True
    for nt in norm_titles:
        if year and ("tv", nt, year) in library_snap.title_keys:
            return True
        if not year and ("tv", nt, "") in library_snap.title_keys:
            return True
    if ("tv", tmdb_id, season) in mp_index.known_keys or ("tv", tmdb_id, None) in mp_index.known_keys:
        return True
    if _matches_mp_title(mp_index, "tv", norm_titles, year, season) or _matches_mp_title(
        mp_index, "tv", norm_titles, year, None
    ):
        return True
    return False


def validate_ended_short_series(
    tmdb_detail: Optional[Mapping[str, Any]],
    max_short_episodes: int,
) -> tuple[bool, int, str]:
    """严格校验新发现剧集是否为「已完结单季短剧」。"""
    if not isinstance(tmdb_detail, Mapping):
        return False, 0, ""
    if tmdb_detail.get("adult") is True:
        return False, 0, ""

    status = str(tmdb_detail.get("status") or "").strip().lower()
    if status != "ended":
        return False, 0, ""

    num_seasons = tmdb_detail.get("number_of_seasons")
    num_episodes = tmdb_detail.get("number_of_episodes")
    if not isinstance(num_seasons, int) or isinstance(num_seasons, bool) or num_seasons != 1:
        return False, 0, ""
    if (
        not isinstance(num_episodes, int)
        or isinstance(num_episodes, bool)
        or num_episodes < 3
        or num_episodes > max_short_episodes
    ):
        return False, 0, ""

    imdb_id = extract_detail_imdb_id(tmdb_detail)
    return True, num_episodes, imdb_id


def extract_detail_imdb_id(detail: Optional[Mapping[str, Any]]) -> str:
    """从 TMDB 详情字典中提取规范化的 IMDb ID（兼容 external_ids.imdb_id 为 None 时回退顶层 imdb_id）。"""
    if not isinstance(detail, Mapping):
        return ""
    ext_ids = detail.get("external_ids")
    if isinstance(ext_ids, Mapping) and ext_ids.get("imdb_id"):
        return str(ext_ids["imdb_id"]).strip().lower()
    if detail.get("imdb_id"):
        return str(detail["imdb_id"]).strip().lower()
    return ""


def resolve_tmdb_genres(genre_ids: Optional[Sequence[Any]], genre_objs: Optional[Sequence[Any]] = None) -> tuple[str, ...]:
    """把 TMDB genre_ids 或 genres 对象列表解析为中文类型名元组。"""
    names: list[str] = []
    seen: set[str] = set()
    for obj in genre_objs or ():
        if isinstance(obj, Mapping):
            gid = obj.get("id")
            name = (
                TMDB_GENRE_MAP.get(int(gid))
                if isinstance(gid, int) and not isinstance(gid, bool)
                else None
            )
            name = name or str(obj.get("name") or "").strip()
        else:
            name = str(obj or "").strip()
        if name and name not in seen:
            seen.add(name)
            names.append(name)
    for raw_id in genre_ids or ():
        if isinstance(raw_id, bool):
            continue
        try:
            gid = int(raw_id)
        except (TypeError, ValueError):
            continue
        name = TMDB_GENRE_MAP.get(gid)
        if name and name not in seen:
            seen.add(name)
            names.append(name)
    return tuple(names)


def validate_release_and_quality(
    candidate: DiscoveryCandidate,
    cfg: DiscoveryConfig,
    *,
    today: Optional[date] = None,
) -> bool:
    """校验上映/播出日期、成人标记、评分、人数与排除类型门槛。"""
    ref_today = today or date.today()

    if candidate.adult:
        return False

    if cfg.excluded_genres and candidate.genres:
        excluded_l = [g.strip().lower() for g in cfg.excluded_genres if g.strip()]
        for g in candidate.genres:
            gl = g.lower()
            if any(ex in gl or gl in ex for ex in excluded_l):
                return False

    rel_date = parse_iso_date(candidate.release_date)
    if rel_date is None:
        if candidate.channel in ("sequel", "next_season"):
            return False
    else:
        if rel_date > ref_today:
            return False
        days_since = (ref_today - rel_date).days
        if candidate.channel == "sequel" and days_since < 21 and candidate.vote_count < 20:
            return False

    if candidate.channel == "next_season":
        if candidate.episode_count <= 0:
            return False
        if candidate.vote_average > 0 and candidate.vote_average < max(6.0, cfg.min_rating - 1.0):
            return False
        return True

    if candidate.channel == "sequel":
        if candidate.vote_count < max(20, min(50, cfg.min_votes // 3)):
            return False
        if candidate.vote_average < max(6.2, cfg.min_rating - 0.8):
            return False
        return True

    if candidate.channel == "douban":
        effective_rating = max(candidate.vote_average, candidate.douban_rating)
        if effective_rating < cfg.min_rating:
            return False
        if candidate.douban_rating >= cfg.min_rating:
            min_tmdb_votes = 15 if candidate.douban_rating >= 8.0 else max(15, min(30, cfg.min_votes // 5))
            if candidate.vote_count < min_tmdb_votes:
                return False
        else:
            if candidate.vote_count < cfg.min_votes:
                return False
        return True

    if candidate.vote_average < cfg.min_rating:
        return False
    if candidate.vote_count < cfg.min_votes:
        return False
    return True


def score_candidate(
    candidate: DiscoveryCandidate,
    library_snap: MediaLibrarySnapshot,
    cfg: DiscoveryConfig,
    *,
    today: Optional[date] = None,
) -> float:
    """计算候选项的综合推荐分（贝叶斯口碑 + 多人共振 + 频道优先级 + 口味匹配）。"""
    ref_today = today or date.today()

    prior_votes = 120.0
    prior_mean = 7.2
    v = max(0.0, float(candidate.vote_count))
    base_rating = candidate.vote_average if candidate.vote_average > 0 else candidate.douban_rating
    if candidate.douban_rating > 0 and candidate.vote_average > 0:
        base_rating = candidate.vote_average * 0.55 + candidate.douban_rating * 0.45
    r = float(base_rating) if base_rating > 0 else prior_mean
    bayesian_rating = (v / (v + prior_votes)) * r + (prior_votes / (v + prior_votes)) * prior_mean

    channel_bonus = {
        "next_season": 1.8,
        "sequel": 1.5 if candidate.is_later_sequel else 1.25,
        "seed_short_series": 1.05,
        "seed_movie": 1.0,
        "douban": 0.9,
        "trending": 0.45,
    }.get(candidate.channel, 0.5)

    resonance_bonus = min(1.8, math.log1p(max(0, candidate.matched_user_count)) * 0.9)

    genre_bonus = 0.0
    if candidate.genres and (library_snap.genre_positive_weights or library_snap.genre_abandoned_weights):
        max_pos = max(library_snap.genre_positive_weights.values(), default=1.0) or 1.0
        pos_sum = sum(library_snap.genre_positive_weights.get(g, 0.0) / max_pos for g in candidate.genres)
        neg_sum = sum(library_snap.genre_abandoned_weights.get(g, 0.0) / max_pos for g in candidate.genres)
        avg_affinity = (pos_sum - neg_sum * 0.8) / len(candidate.genres)
        genre_bonus = max(-0.8, min(1.0, avg_affinity * 1.1))

    recency_bonus = 0.0
    rel_date = parse_iso_date(candidate.release_date)
    if rel_date is not None:
        age_years = max(0.0, (ref_today - rel_date).days / 365.25)
        if age_years <= 2.0:
            recency_bonus = 0.35
        elif age_years <= 5.0:
            recency_bonus = 0.2

    total = bayesian_rating + channel_bonus + resonance_bonus + genre_bonus + recency_bonus
    return round(total, 4)


def build_default_reason(candidate: DiscoveryCandidate) -> str:
    """生成说人话的中文推荐理由（无 AI 时或 AI 降级兜底）。"""
    if candidate.douban_rating > 0 and candidate.vote_average > 0:
        rating_text = f"豆瓣 {candidate.douban_rating:.1f} / TMDB {candidate.vote_average:.1f}"
    elif candidate.douban_rating > 0:
        rating_text = f"豆瓣 {candidate.douban_rating:.1f}分"
    elif candidate.vote_average > 0:
        rating_text = f"TMDB {candidate.vote_average:.1f}分"
    else:
        rating_text = "口碑不错"

    if candidate.channel == "next_season":
        return f"库里已追完前作，第{candidate.season}季已开播（共{candidate.episode_count}集），自动补齐续季"
    if candidate.channel == "sequel":
        seed = f"《{candidate.source_seed_title}》" if candidate.source_seed_title else "前作"
        if candidate.is_later_sequel:
            return f"已看过同系列{seed}，这部续作已上线且评分达标（{rating_text}）"
        return f"已看过同系列{seed}，这部同系列高分作品尚未入库（{rating_text}）"
    if candidate.channel == "seed_short_series":
        seed = f"《{candidate.source_seed_title}》" if candidate.source_seed_title else "高分剧集"
        return f"全季已完结共{candidate.episode_count}集，喜欢{seed}的观众常看（{rating_text}）"
    if candidate.channel == "seed_movie":
        seed = f"《{candidate.source_seed_title}》" if candidate.source_seed_title else "常看电影"
        people = f"，{candidate.matched_user_count}位成员口味重合" if candidate.matched_user_count >= 2 else ""
        return f"喜欢{seed}的观众常看{people}（{rating_text}）"
    if candidate.channel == "douban":
        extra = f"，全季完结共{candidate.episode_count}集" if candidate.media_type == "tv" and candidate.episode_count else ""
        return f"豆瓣高分口碑榜入选{extra}，库里尚未收录（{rating_text}）"
    return f"近期高分口碑新作，库里尚未收录（{rating_text}）"


def select_diverse_shortlist(
    candidates: Sequence[DiscoveryCandidate],
    limit: int = 15,
) -> list[DiscoveryCandidate]:
    """按 candidate_key 去重（保留更高分并合并 matched_users），控制单种子集中度，产出最终候选池。"""
    merged: dict[str, DiscoveryCandidate] = {}
    for cand in candidates:
        key = cand.candidate_key
        existing = merged.get(key)
        if existing is None:
            merged[key] = cand
        elif cand.score > existing.score:
            cand.matched_users |= existing.matched_users
            merged[key] = cand
        else:
            existing.matched_users |= cand.matched_users

    ranked = sorted(
        merged.values(),
        key=lambda c: (-c.score, -c.vote_average, -c.vote_count, c.candidate_key),
    )

    shortlist: list[DiscoveryCandidate] = []
    seed_counts: dict[str, int] = {}
    overflow: list[DiscoveryCandidate] = []

    for cand in ranked:
        seed_key = cand.source_seed_title.strip() if cand.source_seed_title else ""
        if seed_key and seed_counts.get(seed_key, 0) >= 3:
            overflow.append(cand)
            continue
        shortlist.append(cand)
        if seed_key:
            seed_counts[seed_key] = seed_counts.get(seed_key, 0) + 1
        if len(shortlist) >= limit:
            break

    if len(shortlist) < limit:
        for cand in overflow:
            shortlist.append(cand)
            if len(shortlist) >= limit:
                break

    return shortlist


def build_llm_prompt(
    shortlist: Sequence[DiscoveryCandidate],
    daily_limit: int,
    top_genres: Sequence[str],
) -> tuple[str, str]:
    """构造供 MoviePilot 主程序大模型使用的系统提示词与用户提示词。"""
    system_prompt = (
        "你是家庭影音库的选片编辑。请从给定候选列表中挑选最值得今天加入下载订阅的作品，"
        "严格输出 JSON 对象，不要输出任何额外解释或代码块以外的文字。"
        '格式为：{"picks": [{"key": "候选key", "reason": "不超过35字的中文推荐理由"}]}。'
        "只允许使用候选列表中存在的 key，理由简洁自然、说人话，不要使用表情符号。"
    )
    items_payload = []
    for c in shortlist:
        items_payload.append(
            {
                "key": c.candidate_key,
                "title": c.display_title,
                "year": c.year,
                "type": "电影" if c.media_type == "movie" else "剧集",
                "channel": CHANNEL_LABELS.get(c.channel, c.channel),
                "tmdb_rating": round(c.vote_average, 1),
                "douban_rating": round(c.douban_rating, 1) if c.douban_rating > 0 else None,
                "votes": c.vote_count,
                "genres": list(c.genres[:4]),
                "source_seed": c.source_seed_title,
                "matched_users": c.matched_user_count,
                "episodes": c.episode_count if c.media_type == "tv" else None,
                "overview": (c.overview or "")[:120],
            }
        )
    user_prompt = json.dumps(
        {
            "pick_count": daily_limit,
            "household_top_genres": list(top_genres[:6]),
            "preferences": "优先照顾多人想看或续集/下一季缺口，同时兼顾题材与华语/外语搭配不重复",
            "candidates": items_payload,
        },
        ensure_ascii=False,
    )
    return system_prompt, user_prompt


def parse_llm_selection(
    raw_text: str,
    shortlist: Sequence[DiscoveryCandidate],
    daily_limit: int,
) -> list[DiscoveryCandidate]:
    """解析 LLM 返回的精选结果；严格校验 key 合法性，过滤幻觉项，并在不足时按综合分补齐。"""
    if daily_limit <= 0 or not shortlist:
        return []

    by_key = {c.candidate_key: c for c in shortlist}
    selected: list[DiscoveryCandidate] = []
    used_keys: set[str] = set()

    text = (raw_text or "").strip()
    if text:
        fence = re.search(r"```(?:json)?\s*(\{.*?\}|\[.*?\])\s*```", text, re.DOTALL)
        if fence:
            text = fence.group(1)
        else:
            start = text.find("{")
            end = text.rfind("}")
            if start != -1 and end > start:
                text = text[start : end + 1]
        try:
            data = json.loads(text)
            picks = data.get("picks") if isinstance(data, dict) else (data if isinstance(data, list) else [])
            if isinstance(picks, list):
                for entry in picks:
                    if not isinstance(entry, Mapping):
                        continue
                    key = str(entry.get("key") or "").strip()
                    if not key or key in used_keys or key not in by_key:
                        continue
                    cand = by_key[key]
                    reason = str(entry.get("reason") or "").strip()
                    if reason:
                        cand.reason = reason[:80]
                    elif not cand.reason:
                        cand.reason = build_default_reason(cand)
                    used_keys.add(key)
                    selected.append(cand)
                    if len(selected) >= daily_limit:
                        break
        except (ValueError, TypeError):
            pass

    for cand in shortlist:
        if len(selected) >= daily_limit:
            break
        if cand.candidate_key in used_keys:
            continue
        if not cand.reason:
            cand.reason = build_default_reason(cand)
        used_keys.add(cand.candidate_key)
        selected.append(cand)

    return selected


def count_today_subscribed(history: Sequence[Mapping[str, Any]], today_str: str) -> int:
    """统计今日真正新增订阅的数量（不计入 preview、already_exists、expired 或 failed）。"""
    count = 0
    for item in history:
        if str(item.get("status") or "").strip().lower() != "subscribed":
            continue
        run_time = str(item.get("time") or "").strip()
        if run_time.startswith(today_str):
            count += 1
    return count


def sanitize_secret_text(text: str, secrets: Iterable[Optional[str]]) -> str:
    """从日志或错误消息中脱敏敏感密钥。"""
    result = str(text or "")
    for secret in secrets:
        s = (secret or "").strip()
        if s and len(s) >= 4:
            result = result.replace(s, "***")
    return result


def format_discovery_tag(base_tag: str, reason: str = "", *, max_reason_len: int = 40) -> str:
    """将推广标签与简短淘片依据拼为单条结构化标签（例如 '智能淘片：5人常看《仙逆》关联高分'）。"""
    prefix = (base_tag or "").strip().rstrip("：:")
    if not prefix:
        return ""
    clean_reason = re.sub(r"\s+", " ", str(reason or "")).strip().lstrip("：:")
    if not clean_reason:
        return prefix
    if len(clean_reason) > max_reason_len:
        clean_reason = clean_reason[: max(1, max_reason_len - 1)].rstrip() + "…"
    return f"{prefix}：{clean_reason}"


def plan_tag_sync_actions(
    history: Sequence[Mapping[str, Any]],
    pending_tags: Sequence[Mapping[str, Any]],
    tag_ledger: Sequence[Mapping[str, Any]],
    *,
    library_snap: Optional[MediaLibrarySnapshot] = None,
    discovery_tag: str = "智能淘片",
    tag_ttl_days: int = 14,
    now_utc: Optional[datetime] = None,
    local_tz: Any = timezone.utc,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """
    计算本轮需要打标的待处理条目、需要摘除的过期标签记录以及过期失效的 pending 项。

    :return: (to_tag_list, to_untag_list, kept_pending_list)
    """
    now = now_utc or datetime.now(timezone.utc)
    clean_tag = (discovery_tag or "").strip()
    active_ttl = max(1, tag_ttl_days) if tag_ttl_days > 0 else 30
    sub_cutoff = now - timedelta(days=active_ttl)
    pending_expire_cutoff = now - timedelta(days=7)

    # 已打标集合：(media_type, tmdb_id)
    already_tagged_pairs: set[tuple[str, int]] = set()
    to_untag: list[dict[str, Any]] = []
    for entry in tag_ledger:
        mtype = normalize_mp_media_type(entry.get("media_type"))
        tid = parse_tmdb_id(entry.get("tmdb_id"))
        if mtype and tid:
            already_tagged_pairs.add((mtype, tid))
        if tag_ttl_days > 0:
            tagged_dt = parse_iso_datetime(entry.get("tagged_at"), default_tz=local_tz)
            if tagged_dt is not None and tagged_dt <= (now - timedelta(days=tag_ttl_days)):
                to_untag.append(dict(entry))

    if not clean_tag:
        return [], to_untag, []

    # 合并 pending_tags 与（若传入 library_snap）近期已入库但尚未打标的 subscribed 历史
    to_tag_map: dict[tuple[str, int], dict[str, Any]] = {}
    for p in pending_tags:
        mtype = normalize_mp_media_type(p.get("media_type"))
        tid = parse_tmdb_id(p.get("tmdb_id"))
        if not mtype or not tid or (mtype, tid) in already_tagged_pairs:
            continue
        enq_dt = parse_iso_datetime(p.get("queued_at"), default_tz=local_tz)
        if enq_dt is not None and enq_dt < pending_expire_cutoff:
            continue
        to_tag_map[(mtype, tid)] = {
            "media_type": mtype,
            "tmdb_id": tid,
            "title": str(p.get("title") or "").strip(),
            "reason": str(p.get("reason") or "").strip(),
            "queued_at": str(p.get("queued_at") or "").strip(),
        }

    if library_snap is not None:
        now_local_str = now.astimezone(local_tz or timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        for rec in history:
            if str(rec.get("status") or "").strip().lower() != "subscribed":
                continue
            rec_dt = parse_iso_datetime(rec.get("time"), default_tz=local_tz)
            if rec_dt is not None and rec_dt < sub_cutoff:
                continue
            mtype = normalize_mp_media_type(rec.get("media_type"))
            tid = parse_tmdb_id(rec.get("tmdb_id"))
            if not mtype or not tid or (mtype, tid) in already_tagged_pairs or (mtype, tid) in to_tag_map:
                continue
            if mtype == "movie":
                in_lib = tid in library_snap.movie_tmdb_ids
            else:
                raw_season = rec.get("season")
                season_num = (
                    int(raw_season)
                    if isinstance(raw_season, int) and not isinstance(raw_season, bool) and raw_season > 0
                    else parse_tmdb_id(raw_season)
                )
                if season_num:
                    # 追更下一季（next_season）必须等该目标季真正扫入媒体库后才打标，避免仅凭第 1 季提前误标
                    known_seasons = library_snap.series_seasons.get(tid)
                    if known_seasons is not None:
                        in_lib = season_num in known_seasons
                    else:
                        in_lib = library_snap.series_max_season.get(tid, 0) >= season_num
                else:
                    in_lib = tid in library_snap.tv_tmdb_ids
            if in_lib:
                to_tag_map[(mtype, tid)] = {
                    "media_type": mtype,
                    "tmdb_id": tid,
                    "title": str(rec.get("title") or "").strip(),
                    "reason": str(rec.get("reason") or "").strip(),
                    "queued_at": now_local_str,
                }

    to_tag = list(to_tag_map.values())
    return to_tag, to_untag, list(to_tag)
