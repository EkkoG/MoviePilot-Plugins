"""Emby REST API & MoviePilot v3 host history collector for AnnualReport plugin.

Security & Transport Guarantees:
- Zero hardcoded URLs or API keys; credentials are provided by MoviePilot's MediaServerHelper.
- Uses per-thread `requests.Session()` with `trust_env = False` so container proxy env vars
  never hijack LAN requests and worker threads never share a mutable Session.
- `allow_redirects = False` prevents accidental token leakage on cross-host redirects.
- Secret values are stripped from error messages before surfacing to logs or UI.
"""

from __future__ import annotations

import base64
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
from statistics import median
import tempfile
import threading
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

import requests

_SAFE_IMAGE_MIMES = {"image/jpeg", "image/jpg", "image/png", "image/webp", "image/gif"}
_SNAPSHOT_SCHEMA_VERSION = 2

# Emby 4.8 (VideoPlayback/VideoPlaybackStopped) & Emby 4.9/4.10/4.11+ (playback.start/playback.stop)
PLAYBACK_START_TYPES = frozenset({"VideoPlayback", "playback.start"})
PLAYBACK_STOP_TYPES = frozenset({"VideoPlaybackStopped", "playback.stop"})
PLAYBACK_EVENT_TYPES = PLAYBACK_START_TYPES | PLAYBACK_STOP_TYPES
_NON_VIDEO_ITEM_TYPES = frozenset({"Audio", "AudioBook", "MusicAlbum", "MusicArtist", "TvChannel", "Photo", "Book", "Playlist"})
_WS_COLLAPSE_RE = re.compile(r"\s+")

# Verified against Emby 4.8 & 4.10.3.0 Emby.Resources.*.dll localization templates.
# All patterns operate on whitespace-collapsed text with literal single spaces (O(N), zero ReDoS):
# 1. zh-CN/TW/HK 4.8 start/stop & 4.9/4.10+ start: "{user} 在 {device} 上开始/開始/停止播放 {title}"
_VP_CN_USER_DEV_RE = re.compile(r"^(.+?) 在 (.+?) 上(?:开始|開始|停止|已停止|已完成)播放 (.+)$")
# 2. zh-HK 4.9/4.10+ start/stop: "{user} 正在 {device} 上播放 {title}" / "{user} 已在 {device} 上完成播放 {title}"
_VP_HK_RE = re.compile(r"^(.+?) (?:正在|已在) (.+?) 上(?:完成|停止)?播放 (.+)$")
# 3. zh-TW 4.9/4.10+ start/stop: "{user} 正在 {device} 播放 {title}" / "{user} 已經在 {device} 停止播放 {title}"
_VP_TW_RE = re.compile(r"^(.+?) (?:正在|已經在|已在) (.+?) (?:停止|完成)?播放 (.+)$")
# 4. en-US/en-GB 4.8 & 4.9/4.10+: "{user} is playing / has started|stopped|finished playing {title} on {device}"
_VP_EN_RE = re.compile(
    r"^(.+?) (?:is playing|has started playing|has stopped playing|has finished playing) (.+) on (.+)$",
    re.I,
)
# 5. zh-CN 4.9/4.10+ stop ONLY (device & user swapped!): "{device} 上 {user} 已停止播放 {title}"
_VP_CN_DEV_USER_RE = re.compile(r"^(.+?) 上 (.+?) 已(?:停止|完成)播放 (.+)$")


def clean_emby_item_id(val: Any) -> str:
    """Normalize Emby ItemId, treating unset sentinel `"0"` as empty string."""
    s = str(val or "").strip()
    return "" if s in ("", "0") else s


def parse_playback_activity_entry(entry: Dict[str, Any]) -> Optional[Tuple[str, str, str, str]]:
    """Parse an Emby ActivityLog playback entry (4.8 through 4.11+) into `(user, device, act, title)`.

    `act` is normalized to `"开始"` or `"停止"` authoritatively from the event `Type`
    (`VideoPlayback`/`playback.start` vs `VideoPlaybackStopped`/`playback.stop`).
    Returns `None` for non-playback entries or unrecognized text.
    """
    etype = str(entry.get("type") or entry.get("Type") or "").strip()
    if etype in PLAYBACK_START_TYPES:
        act = "开始"
    elif etype in PLAYBACK_STOP_TYPES:
        act = "停止"
    else:
        return None

    raw_name = _WS_COLLAPSE_RE.sub(" ", str(entry.get("name") or entry.get("Name") or "")).strip()
    if not raw_name:
        return None

    m = _VP_CN_USER_DEV_RE.match(raw_name)
    if m:
        user, dev, title = m.groups()
        return user.strip(), dev.strip(), act, title.strip()

    m = _VP_HK_RE.match(raw_name)
    if m:
        user, dev, title = m.groups()
        return user.strip(), dev.strip(), act, title.strip()

    m = _VP_TW_RE.match(raw_name)
    if m:
        user, dev, title = m.groups()
        return user.strip(), dev.strip(), act, title.strip()

    m = _VP_EN_RE.match(raw_name)
    if m:
        user, title, dev = m.groups()
        return user.strip(), dev.strip(), act, title.strip()

    if act == "停止":
        m = _VP_CN_DEV_USER_RE.match(raw_name)
        if m:
            dev, user, title = m.groups()
            return user.strip(), dev.strip(), act, title.strip()

    return None


def normalize_emby_base_url(host: str) -> str:
    base = (host or "").strip()
    if not base:
        return ""
    if not base.lower().startswith(("http://", "https://")):
        base = f"http://{base}"
    base = base.rstrip("/")
    if base.lower().endswith("/emby"):
        base = base[:-5].rstrip("/")
    return base


def sanitize_secret_text(text: str, secrets: Iterable[str]) -> str:
    out = str(text or "")
    for s in secrets:
        sv = str(s or "").strip()
        if sv and len(sv) >= 6:
            out = out.replace(sv, "***")
    return out


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".ar_tmp_", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _atomic_write_json(path: Path, data: Any) -> None:
    _atomic_write_text(path, json.dumps(data, ensure_ascii=False))


class EmbyReportClient:
    """Direct read-only Emby 4.8+ REST client (thread-local Session, trust_env=False, allow_redirects=False)."""

    def __init__(self, host: str, apikey: str, timeout: int = 30) -> None:
        base = normalize_emby_base_url(host)
        if not base:
            raise ValueError("Emby 服务器地址为空")
        if not (apikey or "").strip():
            raise ValueError("Emby API Key 为空")
        self._base_url = base
        self._apikey = apikey.strip()
        self._timeout = timeout
        self._tls = threading.local()
        self._sessions_lock = threading.Lock()
        self._sessions: List[requests.Session] = []
        # Create main thread session eagerly so attributes like `_session.trust_env` can be inspected
        self._session = self._get_session()

    def _get_session(self) -> requests.Session:
        sess = getattr(self._tls, "session", None)
        if sess is None:
            sess = requests.Session()
            sess.trust_env = False
            self._tls.session = sess
            with self._sessions_lock:
                self._sessions.append(sess)
        return sess

    def close(self) -> None:
        with self._sessions_lock:
            sessions = list(self._sessions)
            self._sessions.clear()
        for sess in sessions:
            try:
                sess.close()
            except Exception:
                pass

    def _get_json(self, path: str, params: Optional[Dict[str, Any]] = None) -> Any:
        url = f"{self._base_url}{path}"
        headers = {"X-Emby-Token": self._apikey, "Accept": "application/json"}
        try:
            resp = self._get_session().get(
                url,
                params=params,
                headers=headers,
                timeout=self._timeout,
                allow_redirects=False,
            )
            if resp.status_code >= 300:
                raise RuntimeError(f"Emby 接口 {path} 返回 HTTP {resp.status_code}")
            return resp.json()
        except RuntimeError:
            raise
        except Exception as exc:
            raise RuntimeError(
                f"请求 Emby 接口 {path} 失败: {sanitize_secret_text(str(exc), [self._apikey])}"
            ) from exc

    def _get_bytes(self, path: str, params: Optional[Dict[str, Any]] = None) -> Optional[Tuple[bytes, str]]:
        url = f"{self._base_url}{path}"
        headers = {"X-Emby-Token": self._apikey}
        try:
            resp = self._get_session().get(
                url,
                params=params,
                headers=headers,
                timeout=min(self._timeout, 15),
                allow_redirects=False,
            )
            if resp.status_code != 200 or not resp.content:
                return None
            ctype = resp.headers.get("Content-Type", "").split(";")[0].strip().lower()
            if ctype not in _SAFE_IMAGE_MIMES:
                return None
            if ctype == "image/jpg":
                ctype = "image/jpeg"
            return resp.content, ctype
        except Exception:
            return None

    def _paginate_items(
        self,
        path: str,
        params: Dict[str, Any],
        *,
        page_size: int = 500,
        max_pages: int = 120,
        stop_event: Optional[threading.Event] = None,
    ) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        start = 0
        for _ in range(max_pages):
            if stop_event is not None and stop_event.is_set():
                raise RuntimeError("任务已取消")
            req_p = dict(params)
            req_p["StartIndex"] = start
            req_p["Limit"] = page_size
            data = self._get_json(path, req_p)
            items = data.get("Items") if isinstance(data, dict) else []
            if not isinstance(items, list) or not items:
                break
            out.extend(x for x in items if isinstance(x, dict))
            total = data.get("TotalRecordCount") if isinstance(data, dict) else None
            start += len(items)
            if len(items) < page_size:
                break
            if isinstance(total, int) and start >= total:
                break
        return out

    def get_system_info(self) -> Dict[str, Any]:
        info = self._get_json("/emby/System/Info")
        if not isinstance(info, dict):
            return {"name": "Emby", "version": ""}
        return {
            "name": str(info.get("ServerName") or "Emby"),
            "version": str(info.get("Version") or ""),
        }

    def get_users(self) -> List[Dict[str, Any]]:
        """Lightweight fetch of active (non-disabled) Emby users."""
        raw_users = self._get_json("/emby/Users")
        return [
            {
                "id": str(u.get("Id") or ""),
                "name": str(u.get("Name") or ""),
                "is_admin": bool((u.get("Policy") or {}).get("IsAdministrator")),
                "last_activity": u.get("LastActivityDate") or "",
            }
            for u in (raw_users if isinstance(raw_users, list) else [])
            if isinstance(u, dict) and u.get("Id") and not (u.get("Policy") or {}).get("IsDisabled")
        ]

    def _find_non_video_item_ids(
        self,
        raw_logs: List[Dict[str, Any]],
        known_video_ids: set[str],
        stop_event: Optional[threading.Event] = None,
    ) -> set[str]:
        """For Emby 4.9/4.10+ unified playback.start/stop logs, identify Audio/LiveTV/Photo ItemIds to exclude."""
        unknown_ids = sorted({
            iid
            for e in raw_logs
            if e.get("Type") in ("playback.start", "playback.stop")
            if (iid := clean_emby_item_id(e.get("ItemId"))) and iid not in known_video_ids
        })
        if not unknown_ids:
            return set()
        non_video: set[str] = set()
        for i in range(0, len(unknown_ids), 100):
            if stop_event is not None and stop_event.is_set():
                break
            batch = unknown_ids[i : i + 100]
            try:
                data = self._get_json(
                    "/emby/Items",
                    {"Ids": ",".join(batch), "Recursive": "true"},
                )
            except Exception:
                continue
            for it in (data.get("Items") if isinstance(data, dict) else []) or []:
                if not isinstance(it, dict):
                    continue
                iid = clean_emby_item_id(it.get("Id"))
                if not iid:
                    continue
                itype = str(it.get("Type") or "")
                mtype = str(it.get("MediaType") or "")
                if itype in _NON_VIDEO_ITEM_TYPES or (mtype and mtype != "Video"):
                    non_video.add(iid)
        return non_video

    def collect_main_snapshot(
        self,
        *,
        cache_dir: Path,
        force_refresh: bool = False,
        stop_event: Optional[threading.Event] = None,
        progress_cb: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        cache_file = cache_dir / "emby_main_snapshot.json"
        if cache_file.exists() and not force_refresh:
            try:
                cached = json.loads(cache_file.read_text(encoding="utf-8"))
                if isinstance(cached, dict) and cached.get("schema_version") == _SNAPSHOT_SCHEMA_VERSION:
                    return cached
            except Exception:
                pass

        if progress_cb:
            progress_cb("读取 Emby 服务器信息与用户列表...")
        server = self.get_system_info()
        raw_users = self._get_json("/emby/Users")
        users = [
            {
                "id": str(u.get("Id") or ""),
                "name": str(u.get("Name") or ""),
                "is_admin": bool((u.get("Policy") or {}).get("IsAdministrator")),
                "last_activity": u.get("LastActivityDate") or "",
            }
            for u in (raw_users if isinstance(raw_users, list) else [])
            if isinstance(u, dict) and u.get("Id") and not (u.get("Policy") or {}).get("IsDisabled")
        ]

        if progress_cb:
            progress_cb("扫描电影、剧集与分集片库元数据...")
        item_fields = "Genres,People,Studios,ProductionLocations,DateCreated,Path,Overview,RunTimeTicks,CommunityRating,OfficialRating,OriginalTitle,RecursiveItemCount"
        raw_movies = self._paginate_items(
            "/emby/Items",
            {"Recursive": "true", "IncludeItemTypes": "Movie", "Fields": item_fields},
            page_size=500,
            stop_event=stop_event,
        )
        raw_series = self._paginate_items(
            "/emby/Items",
            {"Recursive": "true", "IncludeItemTypes": "Series", "Fields": item_fields},
            page_size=500,
            stop_event=stop_event,
        )
        raw_episodes = self._paginate_items(
            "/emby/Items",
            {"Recursive": "true", "IncludeItemTypes": "Episode", "Fields": "RunTimeTicks,SeriesName,SeriesId,ParentIndexNumber,IndexNumber"},
            page_size=1000,
            max_pages=200,
            stop_event=stop_event,
        )

        def _compact_item(it: Dict[str, Any]) -> Dict[str, Any]:
            people = [
                {"name": str(p.get("Name") or ""), "type": str(p.get("Type") or "Actor")}
                for p in (it.get("People") or [])[:16]
                if isinstance(p, dict) and p.get("Name") and p.get("Type") in ("Actor", "Director")
            ]
            img_tags = it.get("ImageTags") or {}
            return {
                "id": str(it.get("Id") or ""),
                "name": str(it.get("Name") or ""),
                "original_title": str(it.get("OriginalTitle") or ""),
                "type": str(it.get("Type") or ""),
                "year": it.get("ProductionYear"),
                "rating": it.get("CommunityRating"),
                "runtime_ticks": it.get("RunTimeTicks") or 0,
                "genres": [str(g) for g in (it.get("Genres") or []) if g],
                "people": people,
                "studios": [str(s.get("Name") or "") for s in (it.get("Studios") or []) if isinstance(s, dict) and s.get("Name")],
                "locations": [str(loc) for loc in (it.get("ProductionLocations") or []) if loc],
                "date_created": str(it.get("DateCreated") or ""),
                "path": str(it.get("Path") or ""),
                "has_poster": bool(isinstance(img_tags, dict) and img_tags.get("Primary")),
                "has_backdrop": bool(it.get("BackdropImageTags")),
            }

        movies = [_compact_item(m) for m in raw_movies]
        series = [_compact_item(s) for s in raw_series]
        episodes = [
            {
                "id": str(e.get("Id") or ""),
                "name": str(e.get("Name") or ""),
                "series_id": str(e.get("SeriesId") or ""),
                "series_name": str(e.get("SeriesName") or ""),
                "season_num": e.get("ParentIndexNumber"),
                "episode_num": e.get("IndexNumber"),
                "runtime_ticks": e.get("RunTimeTicks") or 0,
            }
            for e in raw_episodes
        ]

        if progress_cb:
            progress_cb("拉取全量播放活动日志（ActivityLog）...")
        raw_logs = self._paginate_items(
            "/emby/System/ActivityLog/Entries",
            {},
            page_size=2000,
            max_pages=200,
            stop_event=stop_event,
        )
        known_video_ids = (
            {m["id"] for m in movies if m.get("id")}
            | {s["id"] for s in series if s.get("id")}
            | {ep["id"] for ep in episodes if ep.get("id")}
        )
        non_video_ids = self._find_non_video_item_ids(raw_logs, known_video_ids, stop_event=stop_event)
        activity_logs = [
            {
                "id": e.get("Id"),
                "name": str(e.get("Name") or ""),
                "type": str(e.get("Type") or ""),
                "date": str(e.get("Date") or ""),
                "user_id": str(e.get("UserId") or ""),
                "item_id": clean_emby_item_id(e.get("ItemId")),
            }
            for e in raw_logs
            if e.get("Type") in PLAYBACK_EVENT_TYPES
            and clean_emby_item_id(e.get("ItemId")) not in non_video_ids
        ]

        if progress_cb:
            progress_cb(f"同步 {len(users)} 位成员的已看与收藏记录...")
        user_played: Dict[str, List[Dict[str, Any]]] = {}
        user_favorites: Dict[str, List[Dict[str, Any]]] = {}
        for u in users:
            uid, uname = u["id"], u["name"]
            if not uid or not uname:
                continue
            played_items = self._paginate_items(
                f"/emby/Users/{uid}/Items",
                {
                    "Recursive": "true",
                    "IncludeItemTypes": "Movie,Episode",
                    "Filters": "IsPlayed",
                    "Fields": "UserData,UserDataLastPlayedDate,UserDataPlayCount,SeriesId,SeriesName,RunTimeTicks",
                },
                page_size=1000,
                max_pages=60,
                stop_event=stop_event,
            )
            user_played[uname] = [
                {
                    "id": str(it.get("Id") or ""),
                    "type": str(it.get("Type") or ""),
                    "name": str(it.get("Name") or ""),
                    "series_id": str(it.get("SeriesId") or ""),
                    "series_name": str(it.get("SeriesName") or ""),
                    "runtime_ticks": it.get("RunTimeTicks") or 0,
                    "play_count": (it.get("UserData") or {}).get("PlayCount") or 0,
                    "last_played": str((it.get("UserData") or {}).get("LastPlayedDate") or ""),
                    "is_favorite": bool((it.get("UserData") or {}).get("IsFavorite")),
                }
                for it in played_items
            ]
            fav_items = self._paginate_items(
                f"/emby/Users/{uid}/Items",
                {
                    "Recursive": "true",
                    "IncludeItemTypes": "Movie,Series",
                    "Filters": "IsFavorite",
                },
                page_size=500,
                max_pages=20,
                stop_event=stop_event,
            )
            user_favorites[uname] = [
                {
                    "id": str(it.get("Id") or ""),
                    "type": str(it.get("Type") or ""),
                    "name": str(it.get("Name") or ""),
                }
                for it in fav_items
            ]

        snapshot = {
            "schema_version": _SNAPSHOT_SCHEMA_VERSION,
            "collected_at": datetime.now(timezone.utc).isoformat(),
            "server": server,
            "users": users,
            "movies": movies,
            "series": series,
            "episodes": episodes,
            "activity_logs": activity_logs,
            "user_played": user_played,
            "user_favorites": user_favorites,
        }
        _atomic_write_json(cache_file, snapshot)
        return snapshot

    def collect_emby18_snapshot(
        self,
        *,
        cache_dir: Path,
        force_refresh: bool = False,
        stop_event: Optional[threading.Event] = None,
        progress_cb: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        cache_file = cache_dir / "emby18_snapshot.json"
        if cache_file.exists() and not force_refresh:
            try:
                cached = json.loads(cache_file.read_text(encoding="utf-8"))
                if isinstance(cached, dict) and cached.get("schema_version") == _SNAPSHOT_SCHEMA_VERSION:
                    return cached
            except Exception:
                pass

        if progress_cb:
            progress_cb("读取 Emby18 服务器信息、用户与合集...")
        server = self.get_system_info()
        raw_users = self._get_json("/emby/Users")
        users = [
            {
                "id": str(u.get("Id") or ""),
                "name": str(u.get("Name") or ""),
                "is_admin": bool((u.get("Policy") or {}).get("IsAdministrator")),
                "last_activity": u.get("LastActivityDate") or "",
            }
            for u in (raw_users if isinstance(raw_users, list) else [])
            if isinstance(u, dict) and u.get("Id") and not (u.get("Policy") or {}).get("IsDisabled")
        ]

        raw_boxsets = self._paginate_items(
            "/emby/Items",
            {"Recursive": "true", "IncludeItemTypes": "BoxSet"},
            page_size=200,
            max_pages=10,
            stop_event=stop_event,
        )
        boxsets: Dict[str, List[str]] = {}
        for bs in raw_boxsets:
            bid, bname = str(bs.get("Id") or ""), str(bs.get("Name") or "")
            if not bid or not bname:
                continue
            children = self._paginate_items(
                "/emby/Items",
                {"ParentId": bid, "Recursive": "true", "IncludeItemTypes": "Movie"},
                page_size=500,
                max_pages=20,
                stop_event=stop_event,
            )
            boxsets[bname] = [str(c.get("Id") or "") for c in children if c.get("Id")]

        if progress_cb:
            progress_cb("扫描 Emby18 作品馆藏元数据...")
        raw_movies = self._paginate_items(
            "/emby/Items",
            {
                "Recursive": "true",
                "IncludeItemTypes": "Movie",
                "Fields": "Genres,Tags,People,Studios,DateCreated,Path,RunTimeTicks,CommunityRating,CriticRating,OriginalTitle",
            },
            page_size=1000,
            max_pages=200,
            stop_event=stop_event,
        )
        movies = []
        for m in raw_movies:
            acts = [
                str(p.get("Name") or "")
                for p in (m.get("People") or [])[:10]
                if isinstance(p, dict) and p.get("Name") and p.get("Type") == "Actor"
            ]
            img_tags = m.get("ImageTags") or {}
            movies.append({
                "id": str(m.get("Id") or ""),
                "name": str(m.get("Name") or ""),
                "original_title": str(m.get("OriginalTitle") or ""),
                "year": m.get("ProductionYear"),
                "rating": m.get("CommunityRating"),
                "critic_rating": m.get("CriticRating"),
                "runtime_ticks": m.get("RunTimeTicks") or 0,
                "genres": [str(g) for g in (m.get("Genres") or []) if g],
                "tags": [str(t) for t in (m.get("Tags") or []) if t],
                "studios": [str(s.get("Name") or "") for s in (m.get("Studios") or []) if isinstance(s, dict) and s.get("Name")],
                "actresses": acts,
                "date_created": str(m.get("DateCreated") or ""),
                "path": str(m.get("Path") or ""),
                "has_thumb": bool(isinstance(img_tags, dict) and img_tags.get("Thumb")),
                "has_primary": bool(isinstance(img_tags, dict) and img_tags.get("Primary")),
            })

        if progress_cb:
            progress_cb("拉取 Emby18 播放活动日志...")
        raw_logs = self._paginate_items(
            "/emby/System/ActivityLog/Entries",
            {},
            page_size=2000,
            max_pages=200,
            stop_event=stop_event,
        )
        known_video_ids18 = {m["id"] for m in movies if m.get("id")}
        non_video_ids18 = self._find_non_video_item_ids(raw_logs, known_video_ids18, stop_event=stop_event)
        activity_logs = [
            {
                "id": e.get("Id"),
                "name": str(e.get("Name") or ""),
                "type": str(e.get("Type") or ""),
                "date": str(e.get("Date") or ""),
                "user_id": str(e.get("UserId") or ""),
                "item_id": clean_emby_item_id(e.get("ItemId")),
            }
            for e in raw_logs
            if e.get("Type") in PLAYBACK_EVENT_TYPES
            and clean_emby_item_id(e.get("ItemId")) not in non_video_ids18
        ]

        snapshot = {
            "schema_version": _SNAPSHOT_SCHEMA_VERSION,
            "collected_at": datetime.now(timezone.utc).isoformat(),
            "server": server,
            "users": users,
            "boxsets": boxsets,
            "movies": movies,
            "activity_logs": activity_logs,
            "user_played": {},
            "user_favorites": {},
        }
        _atomic_write_json(cache_file, snapshot)
        return snapshot

    def fetch_posters_base64(
        self,
        item_ids: List[str],
        *,
        cache_dir: Path,
        force_refresh: bool = False,
        max_width: int = 240,
        quality: int = 76,
        stop_event: Optional[threading.Event] = None,
    ) -> Dict[str, str]:
        pdir = cache_dir / "posters"
        pdir.mkdir(parents=True, exist_ok=True)
        unique_ids = list(dict.fromkeys(str(i) for i in item_ids if i))
        result: Dict[str, str] = {}
        missing: List[str] = []

        for iid in unique_ids:
            safe_id = re.sub(r"[^A-Za-z0-9_-]", "", iid)
            if not safe_id:
                continue
            cf = pdir / f"{safe_id}.b64"
            if cf.exists() and not force_refresh:
                val = cf.read_text(encoding="utf-8").strip()
                if val.startswith("data:image/"):
                    result[iid] = val
                    continue
            missing.append(iid)

        def _fetch_one(iid: str) -> Tuple[str, str]:
            if stop_event is not None and stop_event.is_set():
                return iid, ""
            res = self._get_bytes(
                f"/emby/Items/{iid}/Images/Primary",
                {"maxWidth": max_width, "quality": quality},
            )
            if not res:
                return iid, ""
            raw, ctype = res
            b64 = f"data:{ctype};base64,{base64.b64encode(raw).decode('ascii')}"
            safe_id = re.sub(r"[^A-Za-z0-9_-]", "", iid)
            if safe_id:
                try:
                    _atomic_write_text(pdir / f"{safe_id}.b64", b64)
                except Exception:
                    pass
            return iid, b64

        if missing:
            with ThreadPoolExecutor(max_workers=6) as ex:
                for iid, b64 in ex.map(_fetch_one, missing):
                    if b64:
                        result[iid] = b64
        return result

    def fetch_covers18_base64(
        self,
        specs: List[Tuple[str, bool]],
        *,
        cache_dir: Path,
        force_refresh: bool = False,
        stop_event: Optional[threading.Event] = None,
    ) -> Dict[str, str]:
        cdir = cache_dir / "covers18"
        cdir.mkdir(parents=True, exist_ok=True)
        result: Dict[str, str] = {}
        missing: List[Tuple[str, bool]] = []

        for iid, has_thumb in specs:
            safe_id = re.sub(r"[^A-Za-z0-9_-]", "", str(iid))
            if not safe_id:
                continue
            cf = cdir / f"{safe_id}.b64"
            if cf.exists() and not force_refresh:
                val = cf.read_text(encoding="utf-8").strip()
                if val.startswith("data:image/"):
                    result[iid] = val
                    continue
            missing.append((iid, has_thumb))

        def _fetch_one(spec: Tuple[str, bool]) -> Tuple[str, str]:
            if stop_event is not None and stop_event.is_set():
                return spec[0], ""
            iid, has_thumb = spec
            img_types = ("Thumb", "Primary") if has_thumb else ("Primary", "Thumb")
            for itype in img_types:
                res = self._get_bytes(
                    f"/emby/Items/{iid}/Images/{itype}",
                    {"maxWidth": 340, "quality": 76},
                )
                if res:
                    raw, ctype = res
                    b64 = f"data:{ctype};base64,{base64.b64encode(raw).decode('ascii')}"
                    safe_id = re.sub(r"[^A-Za-z0-9_-]", "", str(iid))
                    if safe_id:
                        try:
                            _atomic_write_text(cdir / f"{safe_id}.b64", b64)
                        except Exception:
                            pass
                    return iid, b64
            return iid, ""

        if missing:
            with ThreadPoolExecutor(max_workers=6) as ex:
                for iid, b64 in ex.map(_fetch_one, missing):
                    if b64:
                        result[iid] = b64
        return result


# ------------------------------------------------------------------
# MoviePilot v3 Native Operational Telemetry (Transfer / Download / Subscribe)
# ------------------------------------------------------------------

def _extract_year_prefix(dt_str: Any) -> Optional[int]:
    s = str(dt_str or "").strip()
    if len(s) >= 4 and s[:4].isdigit():
        return int(s[:4])
    return None


def _extract_date_str(dt_str: Any) -> Optional[str]:
    s = str(dt_str or "").strip()
    if len(s) >= 10 and re.fullmatch(r"\d{4}-\d{2}-\d{2}", s[:10]):
        return s[:10]
    return None


def _extract_file_size_bytes(fileitem: Any) -> int:
    if isinstance(fileitem, dict):
        sz = fileitem.get("size")
        if isinstance(sz, (int, float)) and sz > 0:
            return int(sz)
    return 0


def _normalize_source_label(raw_user: Any) -> str:
    u = str(raw_user or "").strip()
    if not u:
        return "自动规则"
    if u.lower() == "admin":
        return "手动添加"
    return u


def _detect_torrent_quality_flags(torrent_name: str) -> List[str]:
    t = (torrent_name or "").lower()
    if not t:
        return []
    flags: List[str] = []
    if "2160p" in t or re.search(r"\b4k\b", t):
        flags.append("4K / 2160p")
    if re.search(r"(?:dovi|dolby[\s._-]*vision|\bdv\b)", t):
        flags.append("杜比视界")
    if "hdr" in t:
        flags.append("HDR")
    if "remux" in t:
        flags.append("REMUX 原盘")
    return flags


def _public_supply_bucket(raw_source: str, is_self: bool = False) -> str:
    """Privacy-safe supply channel bucket for personal reports (no cross-user private leaks)."""
    if is_self:
        return "本人点片 / 订阅"
    s = (raw_source or "").strip()
    if not s:
        return "自动规则"
    sl = s.lower()
    if sl == "admin" or s in ("手动下单", "手动添加"):
        return "管理员手动添加"
    if "豆瓣" in s and "想看" in s:
        return "豆瓣想看同步"
    if "豆瓣" in s:
        return "豆瓣榜单"
    if "猫眼" in s:
        return "猫眼订阅"
    if "智能淘片" in s:
        return "智能淘片"
    if "订阅助手" in s:
        return "订阅助手"
    if "rss" in sl:
        return "RSS 订阅"
    return "片库成员点片"


_USER_SETTING_IDENTITY_KEYS = (
    "nickname",
    "telegram_userid",
    "wechat_userid",
    "discord_userid",
    "slack_userid",
    "vocechat_userid",
    "synologychat_userid",
)


def parse_user_identity_map(raw_map: str) -> Dict[str, List[str]]:
    """Parse multi-line admin mapping `emby_user = mp_user, wechat_id, douban_alias`.

    Returns `{emby_user_lower: [alias1, alias2, ...]}`.
    """
    result: Dict[str, List[str]] = {}
    for raw_line in str(raw_map or "").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        sep = "=" if "=" in line else (":" if ":" in line else ("：" if "：" in line else None))
        if not sep:
            continue
        left, right = line.split(sep, 1)
        emby_key = left.strip().lower()
        if not emby_key:
            continue
        aliases = [
            tok.strip()
            for tok in re.split(r"[,，;；]+", right)
            if tok and tok.strip()
        ]
        if aliases:
            bucket = result.setdefault(emby_key, [])
            for a in aliases:
                if a not in bucket:
                    bucket.append(a)
    return result


_SYSTEM_MP_SOURCES = {
    "猫眼订阅",
    "豆瓣榜单",
    "豆瓣想看",
    "订阅助手",
    "订阅助手-ekko修改版",
    "智能淘片",
    "rss订阅",
    "自动规则",
    "手动下单",
    "手动添加",
}


def emby_identity_field_key(emby_user: str) -> str:
    """Deterministic ASCII config key for per-Emby-user VCombobox mapping."""
    digest = hashlib.sha1((emby_user or "").strip().casefold().encode("utf-8")).hexdigest()[:8]
    return f"idmap_{digest}"


def _extract_combobox_aliases(raw_val: Any) -> List[str]:
    """Normalize VCombobox multiple values (strings or {title, value} dicts) into clean strings."""
    if raw_val is None:
        return []
    items = raw_val if isinstance(raw_val, (list, tuple, set)) else [raw_val]
    out: List[str] = []
    for it in items:
        if isinstance(it, dict):
            s = str(it.get("value") or it.get("title") or "").strip()
        else:
            s = str(it or "").strip()
        if s and s not in out:
            out.append(s)
    return out


def _mask_actor_label(raw_actor: str) -> str:
    """Mask raw Telegram numeric IDs / WeChat IDs before sending to external LLM or HTML."""
    s = (raw_actor or "").strip()
    if len(s) <= 2:
        return "*" * len(s)
    if len(s) <= 5:
        return f"{s[0]}***{s[-1]}"
    return f"{s[:2]}***{s[-2:]}"


def merge_identity_mappings(
    emby_users: List[str],
    idmap_fields: Optional[Dict[str, Any]] = None,
    raw_text_map: str = "",
) -> Dict[str, List[str]]:
    """Merge per-user VCombobox selections (`idmap_<hash>`) with legacy text `user_identity_map`.

    Returns structured `{emby_user_casefold: [alias1, ...]}` without lossy re-joining/splitting.
    """
    merged: Dict[str, List[str]] = parse_user_identity_map(raw_text_map)
    fields = idmap_fields if isinstance(idmap_fields, dict) else {}
    for eu in emby_users:
        key = emby_identity_field_key(eu)
        selected = _extract_combobox_aliases(fields.get(key))
        if not selected:
            continue
        el = eu.strip().casefold()
        bucket = merged.setdefault(el, [])
        for s in reversed(selected):
            if s in bucket:
                bucket.remove(s)
            bucket.insert(0, s)
    return {k: v for k, v in sorted(merged.items()) if v}


def _format_storage_label(raw_storage: Any) -> str:
    s = str(raw_storage or "").strip()
    if not s:
        return "未知存储"
    sl = s.lower()
    mapping = {
        "local": "本地存储",
        "u115": "115 网盘",
        "alipan": "阿里云盘",
        "rclone": "Rclone",
        "smb": "SMB 共享",
        "alist": "Alist 网盘",
    }
    if sl in mapping:
        return mapping[sl]
    if sl.startswith("storage-") and len(s) > 16:
        return "扩展存储"
    return s[:18]


def _sanitize_ops_reason(raw_msg: Any) -> str:
    """Group and redact private NAS paths, internal IPs, URLs, and credentials from error messages."""
    s = str(raw_msg or "").replace("\r", "\n").split("\n", 1)[0].strip()
    if not s:
        return "未知原因"
    # Strip any scheme URL (http/https/smb/socks5/ftp/etc.) and user:pass@ credentials
    s = re.sub(r"[a-zA-Z][a-zA-Z0-9+.-]*://\S+", "", s)
    s = re.sub(r"\b[^\s:@/]+:[^\s@/]+@[^\s/]+", "", s)
    # Redact inline key/token/cookie/secret pairs
    s = re.sub(r"(?i)\b(?:passkey|apikey|api_key|token|cookie|secret|password)\s*[=:]\s*\S+", "", s)
    # Redact IPv4 addresses (with optional port) and host='...' / port=...
    s = re.sub(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b", "[内网地址]", s)
    s = re.sub(r"host=['\"][^'\"]+['\"]", "host='[已隐藏]'", s)
    # Redact UNC paths, Windows paths, and generic Unix filesystem paths
    s = re.sub(r"\\\\[^\s\\]+\\[^\s]+", "", s)
    s = re.sub(r"[A-Za-z]:\\[^\s]+", "", s)
    s = re.sub(r"(?:/[^\s/：:，,。\]）】]+){2,}.*", "", s)
    s = s.replace("【u115】", "115 网盘：").strip(" ：:，,。")
    s = re.sub(r"\s+", " ", s)
    if not s:
        return "目标存储访问或路径异常"
    if len(s) > 36:
        s = s[:36].rstrip("，,、:： ") + "…"
    return s


def _load_mp_auxiliary_tables(year: int) -> Dict[str, Any]:
    """Read-only load of MoviePilot User, ChannelAuthorization, SiteUserData, Message, AgentChat & Ops Health.

    Strictly selects non-secret columns only; gracefully degrades to empty dicts outside MP host.
    """
    out: Dict[str, Any] = {
        "mp_users": [],
        "channel_auths": [],
        "site_userdata_rows": [],
        "inbound_messages": [],
        "outbound_message_count": 0,
        "agent_chats": [],
        "site_stats": [],
        "site_counts": {"active": 0, "total": 0},
        "download_failures": [],
        "pending_queues": {"transfer": 0, "download": 0},
        "plugins_summary": {"enabled": 0, "total": 0},
        "agent_invocations": {"total": 0, "succeeded": 0, "failed": 0},
    }
    try:
        from sqlalchemy import func, select
        from app.db.uow import run_sync_transaction
    except Exception:
        return out

    y_start_day = f"{year}-01-01"
    y_end_day = f"{year}-12-31"
    y_start_ts = f"{year}-01-01"
    y_next_ts = f"{year + 1}-01-01"

    # 1. MoviePilot users (strictly non-secret identity fields only)
    try:
        from app.db.models.user import User

        def _q_users(db: Any) -> List[Dict[str, Any]]:
            rows = db.execute(
                select(User.id, User.name, User.is_active, User.is_superuser, User.settings)
            ).all()
            res: List[Dict[str, Any]] = []
            for uid, uname, active, is_su, raw_settings in rows:
                if not active or not uname:
                    continue
                settings_obj: Dict[str, Any] = {}
                if isinstance(raw_settings, dict):
                    settings_obj = raw_settings
                elif isinstance(raw_settings, str) and raw_settings.strip():
                    try:
                        parsed = json.loads(raw_settings)
                        if isinstance(parsed, dict):
                            settings_obj = parsed
                    except Exception:
                        pass
                safe_ids = {
                    k: str(settings_obj.get(k) or "").strip()
                    for k in _USER_SETTING_IDENTITY_KEYS
                    if str(settings_obj.get(k) or "").strip()
                }
                res.append({
                    "id": uid,
                    "name": str(uname).strip(),
                    "is_superuser": bool(is_su),
                    "identities": safe_ids,
                })
            return res

        out["mp_users"] = run_sync_transaction(_q_users)
    except Exception:
        pass

    # 1b. Approved ChannelAuthorization bindings (Telegram / WeChat / Feishu / Slack etc.)
    try:
        from app.db.models.authorization import ChannelAuthorization

        def _q_auths(db: Any) -> List[Dict[str, Any]]:
            rows = db.execute(
                select(
                    ChannelAuthorization.channel,
                    ChannelAuthorization.sender_id,
                    ChannelAuthorization.display_name,
                    ChannelAuthorization.role,
                    ChannelAuthorization.user_id,
                    ChannelAuthorization.linked_user_id,
                    ChannelAuthorization.aliases,
                    ChannelAuthorization.notification_id,
                ).where(ChannelAuthorization.status == "approved")
            ).all()
            res: List[Dict[str, Any]] = []
            for ch, sid, dname, role, uid, luid, als, nid in rows:
                sid_s = str(sid or "").strip()
                if not sid_s:
                    continue
                res.append({
                    "channel": str(ch or "").strip(),
                    "sender_id": sid_s,
                    "display_name": str(dname or "").strip(),
                    "role": str(role or "").strip(),
                    "user_id": uid,
                    "linked_user_id": luid,
                    "aliases": [str(a).strip() for a in (als or []) if str(a or "").strip()] if isinstance(als, list) else [],
                    "notification_id": str(nid or "").strip(),
                })
            return res

        out["channel_auths"] = run_sync_transaction(_q_auths)
    except Exception:
        pass

    # 2. PT SiteUserData annual growth (filter out failed scrape rows with err_msg)
    try:
        from sqlalchemy import or_
        from app.db.models.siteuserdata import SiteUserData

        def _q_sites(db: Any) -> List[Dict[str, Any]]:
            rows = db.execute(
                select(
                    SiteUserData.id,
                    SiteUserData.domain,
                    SiteUserData.name,
                    SiteUserData.upload,
                    SiteUserData.download,
                    SiteUserData.ratio,
                    SiteUserData.seeding,
                    SiteUserData.seeding_size,
                    SiteUserData.bonus,
                    SiteUserData.updated_day,
                )
                .where(
                    SiteUserData.updated_day >= y_start_day,
                    SiteUserData.updated_day <= y_end_day,
                    or_(SiteUserData.err_msg.is_(None), SiteUserData.err_msg == ""),
                )
                .order_by(SiteUserData.updated_day.asc(), SiteUserData.id.asc())
            ).all()
            return [
                {
                    "domain": str(r[1] or "").strip(),
                    "name": str(r[2] or r[1] or "").strip(),
                    "upload": float(r[3] or 0.0),
                    "download": float(r[4] or 0.0),
                    "ratio": float(r[5] or 0.0),
                    "seeding": float(r[6] or 0.0),
                    "seeding_size": float(r[7] or 0.0),
                    "bonus": float(r[8] or 0.0),
                    "updated_day": str(r[9] or "").strip(),
                }
                for r in rows
                if r[1]
            ]

        out["site_userdata_rows"] = run_sync_transaction(_q_sites)
    except Exception:
        pass

    # 3. Message history (inbound user bot requests action=0 + outbound notification total)
    try:
        from app.db.models.message import Message

        def _q_msgs(db: Any) -> Tuple[List[Dict[str, Any]], int]:
            in_rows = db.execute(
                select(Message.userid, Message.channel, Message.reg_time, Message.source)
                .where(
                    Message.action == 0,
                    Message.reg_time >= y_start_ts,
                    Message.reg_time < y_next_ts,
                )
            ).all()
            out_cnt = db.execute(
                select(func.count(Message.id))
                .where(
                    Message.action == 1,
                    Message.reg_time >= y_start_ts,
                    Message.reg_time < y_next_ts,
                )
            ).scalar() or 0
            return (
                [
                    {
                        "userid": str(r[0] or "").strip(),
                        "channel": str(r[1] or "").strip(),
                        "reg_time": str(r[2] or "").strip(),
                        "source": str(r[3] or "").strip(),
                    }
                    for r in in_rows
                    if str(r[0] or "").strip()
                ],
                int(out_cnt),
            )

        in_msgs, out_cnt = run_sync_transaction(_q_msgs)
        out["inbound_messages"] = in_msgs
        out["outbound_message_count"] = out_cnt
    except Exception:
        pass

    # 4. AgentChat sessions (MoviePilot v3 native AI agent interactions)
    try:
        from app.db.models.agentchat import AgentChat

        def _q_chats(db: Any) -> List[Dict[str, Any]]:
            rows = db.execute(
                select(AgentChat.username, AgentChat.channel, AgentChat.created_at)
                .where(
                    AgentChat.created_at >= y_start_ts,
                    AgentChat.created_at < y_next_ts,
                )
            ).all()
            return [
                {
                    "username": str(r[0] or "").strip(),
                    "channel": str(r[1] or "").strip(),
                    "created_at": str(r[2] or "").strip(),
                }
                for r in rows
                if str(r[0] or "").strip()
            ]

        out["agent_chats"] = run_sync_transaction(_q_chats)
    except Exception:
        pass

    # 5. PT Site connectivity & health (Site + SiteStatistic, strictly non-secret columns)
    try:
        from app.db.models.site import Site
        from app.db.models.sitestatistic import SiteStatistic

        def _q_site_health(db: Any) -> Tuple[Dict[str, int], List[Dict[str, Any]]]:
            sites_rows = db.execute(select(Site.domain, Site.name, Site.is_active)).all()
            domain_to_name: Dict[str, str] = {}
            active_domains: set[str] = set()
            active_cnt = 0
            for dom, sname, is_act in sites_rows:
                ds = str(dom or "").strip().lower()
                if ds:
                    domain_to_name[ds] = str(sname or ds).strip()
                    if is_act:
                        active_domains.add(ds)
                        active_cnt += 1
            stat_rows = db.execute(
                select(
                    SiteStatistic.domain,
                    SiteStatistic.success,
                    SiteStatistic.fail,
                    SiteStatistic.seconds,
                    SiteStatistic.lst_state,
                )
            ).all()
            stats_list: List[Dict[str, Any]] = []
            for dom, succ, fail, secs, lst_st in stat_rows:
                ds = str(dom or "").strip().lower()
                if not ds or (sites_rows and ds not in active_domains):
                    continue
                s_n = int(succ or 0)
                f_n = int(fail or 0)
                if s_n + f_n <= 0:
                    continue
                stats_list.append({
                    "domain": ds,
                    "name": domain_to_name.get(ds) or ds,
                    "success": s_n,
                    "fail": f_n,
                    "seconds": int(secs or 0),
                    "lst_state": int(lst_st or 0),
                })
            return {"active": active_cnt, "total": len(sites_rows)}, stats_list

        scounts, sstats = run_sync_transaction(_q_site_health)
        out["site_counts"] = scounts
        out["site_stats"] = sstats
    except Exception:
        pass

    # 6. DownloadFailure records in `year`
    try:
        from app.db.models.downloadfailure import DownloadFailure

        def _q_dl_fail(db: Any) -> List[Dict[str, Any]]:
            rows = db.execute(
                select(
                    DownloadFailure.site_name,
                    DownloadFailure.error_message,
                    DownloadFailure.retry_count,
                    DownloadFailure.first_failed_at,
                ).where(
                    DownloadFailure.first_failed_at >= y_start_ts,
                    DownloadFailure.first_failed_at < y_next_ts,
                )
            ).all()
            return [
                {
                    "site_name": str(r[0] or "").strip(),
                    "error_message": str(r[1] or "").strip(),
                    "retry_count": int(r[2] or 0),
                }
                for r in rows
            ]

        out["download_failures"] = run_sync_transaction(_q_dl_fail)
    except Exception:
        pass

    # 7. Pending queues + enabled plugins + AI agent tool invocations (each isolated so missing models never break others)
    try:
        from app.db.models.transferpending import TransferPending

        def _q_pending_tr(db: Any) -> int:
            return int(db.execute(select(func.count(TransferPending.id))).scalar() or 0)

        out["pending_queues"]["transfer"] = run_sync_transaction(_q_pending_tr)
    except Exception:
        pass

    try:
        from app.db.models.plugininstance import PluginInstance

        def _q_plugins(db: Any) -> Dict[str, int]:
            rows = db.execute(select(PluginInstance.is_enabled)).all()
            en = sum(1 for (x,) in rows if x)
            return {"enabled": en, "total": len(rows)}

        out["plugins_summary"] = run_sync_transaction(_q_plugins)
    except Exception:
        pass

    try:
        from app.db.models.agentinvocation import AgentInvocation

        def _q_agent_inv(db: Any) -> Dict[str, int]:
            rows = db.execute(
                select(AgentInvocation.status, func.count(AgentInvocation.id))
                .where(
                    AgentInvocation.created_at >= y_start_ts,
                    AgentInvocation.created_at < y_next_ts,
                )
                .group_by(AgentInvocation.status)
            ).all()
            tot = 0
            succ = 0
            fail = 0
            for st, cnt in rows:
                c = int(cnt or 0)
                tot += c
                if str(st or "").lower() == "succeeded":
                    succ += c
                elif str(st or "").lower() == "failed":
                    fail += c
            return {"total": tot, "succeeded": succ, "failed": fail}

        out["agent_invocations"] = run_sync_transaction(_q_agent_inv)
    except Exception:
        pass

    return out


def discover_mp_identity_options(
    year: int,
    *,
    aux_override: Optional[Dict[str, Any]] = None,
    extra_requesters: Optional[List[Tuple[str, int]]] = None,
) -> List[Dict[str, str]]:
    """Build rich labeled dropdown options (`[{title, value}]`) of all real MoviePilot identities.

    Sources combined and deduplicated (case-insensitive on `value`):
    1. MoviePilot local users (`user` table)
    2. Approved channel authorizations (`channelauthorization` & `channel_*` users)
    3. Douban wishlist aliases (`豆瓣[...]想看` from subscribe / subscribehistory / downloadhistory)
    4. Active WeChat / TG bot & download requesters (`message(action=0)` & `downloadhistory`)
    """
    aux = aux_override if isinstance(aux_override, dict) else _load_mp_auxiliary_tables(year)
    options: List[Dict[str, str]] = []
    seen_low: set[str] = set()

    def _add(val: str, label: str) -> None:
        v = str(val or "").strip()
        if not v:
            return
        vl = v.lower()
        if vl in seen_low or vl in _SYSTEM_MP_SOURCES:
            return
        seen_low.add(vl)
        options.append({"title": label, "value": v})

    # 1. Local MP user accounts
    for u in aux.get("mp_users") or []:
        name = str(u.get("name") or "").strip()
        ids = u.get("identities") or {}
        if not name or name.startswith("channel_"):
            continue
        extra_bits: List[str] = []
        if u.get("is_superuser"):
            extra_bits.append("管理员")
        if ids.get("telegram_userid"):
            extra_bits.append(f"TG:{ids['telegram_userid']}")
        if ids.get("wechat_userid"):
            extra_bits.append(f"微信:{ids['wechat_userid']}")
        suffix = f"（MP 账号 · {' / '.join(extra_bits)}）" if extra_bits else "（MP 账号）"
        _add(name, f"{name}{suffix}")

    # 2. Approved ChannelAuthorization senders & channel_* bound users
    for ca in aux.get("channel_auths") or []:
        sid = str(ca.get("sender_id") or "").strip()
        ch = str(ca.get("channel") or "渠道").strip()
        dname = str(ca.get("display_name") or "").strip()
        note = f"{ch}授权" + (f" · {dname}" if dname and dname.lower() != sid.lower() else "")
        _add(sid, f"{sid}（{note}）")
        for al in ca.get("aliases") or []:
            _add(al, f"{al}（{ch}别名）")

    for u in aux.get("mp_users") or []:
        name = str(u.get("name") or "").strip()
        if not name.startswith("channel_"):
            continue
        ids = u.get("identities") or {}
        if ids.get("wechat_userid"):
            _add(ids["wechat_userid"], f"{ids['wechat_userid']}（微信渠道）")
        if ids.get("telegram_userid"):
            _add(ids["telegram_userid"], f"{ids['telegram_userid']}（Telegram 渠道）")

    # 3. Query Douban wishlists & human download/subscribe requesters directly from MP DB (fast GROUP BY)
    douban_counts: Counter = Counter()
    dl_actor_counts: Counter = Counter()
    if extra_requesters is not None:
        for actor, cnt in extra_requesters:
            a = str(actor or "").strip()
            if not a:
                continue
            if a.startswith("豆瓣[") and a.endswith("]想看"):
                douban_counts[a] += int(cnt or 1)
            else:
                dl_actor_counts[a] += int(cnt or 1)
    elif aux_override is None:
        try:
            from sqlalchemy import func, select
            from app.db.uow import run_sync_transaction
            from app.db.models.downloadhistory import DownloadHistory
            from app.db.models.subscribe import Subscribe
            from app.db.models.subscribehistory import SubscribeHistory

            y_start = f"{year}-01-01"

            def _q_req_actors(db: Any) -> Tuple[List[Tuple[str, int]], List[Tuple[str, int]]]:
                db_rows: List[Tuple[str, int]] = []
                act_rows: List[Tuple[str, int]] = []
                for model, col in (
                    (Subscribe, Subscribe.username),
                    (SubscribeHistory, SubscribeHistory.username),
                    (DownloadHistory, DownloadHistory.username),
                    (DownloadHistory, DownloadHistory.userid),
                ):
                    stmt = select(col, func.count()).where(col.is_not(None), col != "")
                    if hasattr(model, "date") and model is not Subscribe:
                        stmt = stmt.where(model.date >= y_start)
                    for val, cnt in db.execute(stmt.group_by(col)).all():
                        vs = str(val or "").strip()
                        if not vs:
                            continue
                        if vs.startswith("豆瓣[") and vs.endswith("]想看"):
                            db_rows.append((vs, int(cnt or 0)))
                        else:
                            act_rows.append((vs, int(cnt or 0)))
                return db_rows, act_rows

            db_r, act_r = run_sync_transaction(_q_req_actors)
            for k, c in db_r:
                douban_counts[k] += c
            for k, c in act_r:
                dl_actor_counts[k] += c
        except Exception:
            pass

    for dname, cnt in douban_counts.most_common(20):
        _add(dname, f"{dname}（豆瓣想看 · {cnt} 次）")

    # 4. Inbound WeChat / TG bot interactions + non-system download actors
    bot_counts: Counter = Counter()
    bot_channel: Dict[str, str] = {}
    for m in aux.get("inbound_messages") or []:
        uid = str(m.get("userid") or "").strip()
        if uid:
            bot_counts[uid] += 1
            if m.get("channel") and uid not in bot_channel:
                bot_channel[uid] = str(m["channel"]).strip()

    for uid, cnt in bot_counts.most_common(20):
        ch = bot_channel.get(uid) or "消息"
        _add(uid, f"{uid}（{ch}互动 · {cnt} 次）")

    for actor, cnt in dl_actor_counts.most_common(20):
        _add(actor, f"{actor}（点片 / 订阅 · {cnt} 次）")

    return options


def discover_mp_identities_preview(year: int) -> Dict[str, List[str]]:
    """Lightweight discovery of MP users and active requester aliases for plugin config hints."""
    opts = discover_mp_identity_options(year)
    return {
        "mp_users": [o["value"] for o in opts[:12]],
        "bot_users": [],
    }


def _compute_pt_growth(site_rows: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not site_rows:
        return None
    by_domain: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in site_rows:
        dom = r.get("domain")
        if dom:
            by_domain[dom].append(r)

    per_site: List[Dict[str, Any]] = []
    tot_up_delta = 0.0
    tot_dl_delta = 0.0
    tot_seeding = 0
    tot_seeding_bytes = 0.0

    for dom, rows in by_domain.items():
        # Filter out failed scrape rows (non-empty err_msg) and sort chronologically
        valid_rows = [
            r for r in rows
            if not str(r.get("err_msg") or "").strip()
        ]
        if not valid_rows:
            continue
        valid_rows.sort(key=lambda r: str(r.get("updated_day") or ""))
        # Skip all-zero glitch rows if positive traffic/seeding rows exist for this site
        positive_rows = [
            r for r in valid_rows
            if any(float(r.get(k) or 0.0) > 0.0 for k in ("upload", "download", "seeding", "seeding_size"))
        ]
        if positive_rows:
            valid_rows = positive_rows
        first_r = valid_rows[0]
        last_r = valid_rows[-1]
        up_d = max(0.0, float(last_r.get("upload") or 0.0) - float(first_r.get("upload") or 0.0))
        dl_d = max(0.0, float(last_r.get("download") or 0.0) - float(first_r.get("download") or 0.0))
        seed_n = int(round(float(last_r.get("seeding") or 0.0)))
        seed_b = max(0.0, float(last_r.get("seeding_size") or 0.0))
        ratio = round(float(last_r.get("ratio") or 0.0), 2)
        tot_up_delta += up_d
        tot_dl_delta += dl_d
        tot_seeding += seed_n
        tot_seeding_bytes += seed_b
        per_site.append({
            "domain": dom,
            "name": last_r.get("name") or dom,
            "upload_delta_tb": round(up_d / (1024 ** 4), 2),
            "upload_delta_gb": round(up_d / (1024 ** 3), 1),
            "download_delta_tb": round(dl_d / (1024 ** 4), 2),
            "seeding_count": seed_n,
            "seeding_tb": round(seed_b / (1024 ** 4), 2),
            "ratio": ratio,
            "span_days": f"{first_r.get('updated_day', '')}..{last_r.get('updated_day', '')}",
        })

    if not per_site:
        return None
    up_tb = round(tot_up_delta / (1024 ** 4), 2)
    dl_tb = round(tot_dl_delta / (1024 ** 4), 2)
    seed_tb = round(tot_seeding_bytes / (1024 ** 4), 2)
    top_upload = [
        s for s in sorted(per_site, key=lambda x: x["upload_delta_gb"], reverse=True)
        if s["upload_delta_gb"] >= 1.0
    ][:6]
    top_seeding = [
        s for s in sorted(per_site, key=lambda x: x["seeding_tb"], reverse=True)
        if s["seeding_count"] > 0
    ][:6]
    return {
        "has_data": True,
        "sites_count": len(per_site),
        "upload_delta_tb": up_tb,
        "upload_label": f"+{up_tb} TB" if up_tb >= 1.0 else f"+{round(tot_up_delta / (1024 ** 3), 1)} GB",
        "download_delta_tb": dl_tb,
        "download_label": f"+{dl_tb} TB" if dl_tb >= 1.0 else f"+{round(tot_dl_delta / (1024 ** 3), 1)} GB",
        "seeding_count": tot_seeding,
        "seeding_tb": seed_tb,
        "seeding_label": f"{seed_tb} TB" if seed_tb >= 1.0 else f"{round(tot_seeding_bytes / (1024 ** 3), 1)} GB",
        "top_upload_sites": top_upload,
        "top_seeding_sites": top_seeding,
    }


def _is_wechat_channel(ch_low: str) -> bool:
    return ("wechat" in ch_low or "微信" in ch_low) and "clawbot" not in ch_low


def _build_identity_graph(
    emby_users: List[str],
    mp_users: List[Dict[str, Any]],
    user_identity_map: Any = "",
    channel_auths: Optional[List[Dict[str, Any]]] = None,
    inbound_channel_index: Optional[Dict[str, Tuple[str, str]]] = None,
) -> Tuple[Dict[str, set[str]], Dict[str, str], Dict[str, str], Dict[str, Dict[str, Any]]]:
    """Resolve Emby user <-> MoviePilot user & alias graph.

    Security & Determinism Guarantees:
    - Manual mappings (Pass 1) take precedence and claim aliases/MP users exclusively (first-claimer wins,
      preventing two Emby users from silently sharing the same push target or MP login).
    - Pass 2 auto-matching skips MP-user attachment for any Emby user already explicitly mapped in Pass 1,
      so an Emby user bound to a different MP user cannot be hijacked by a same-name MP account.
    - Approved `ChannelAuthorization` senders populate push contacts even when not linked to a local MP `User`.
    """
    if isinstance(user_identity_map, dict):
        manual_map = {
            str(k).strip().casefold(): [str(a).strip() for a in (v or []) if str(a or "").strip()]
            for k, v in user_identity_map.items()
            if str(k or "").strip()
        }
    else:
        manual_map = {
            k.strip().casefold(): v
            for k, v in parse_user_identity_map(str(user_identity_map or "")).items()
        }

    mp_by_name: Dict[str, Dict[str, Any]] = {}
    mp_by_channel_id: Dict[str, Dict[str, Any]] = {}
    for mu in mp_users:
        mname = str(mu.get("name") or "").strip()
        if not mname:
            continue
        mp_by_name[mname.casefold()] = mu
        for v in (mu.get("identities") or {}).values():
            if v:
                mp_by_channel_id.setdefault(str(v).strip().casefold(), mu)

    # Index approved ChannelAuthorization sender_id -> (channel_low, original_sender_id, aliases, notification_id)
    auth_sender_index: Dict[str, Tuple[str, str, List[str], str]] = {}
    for ca in channel_auths or []:
        sid = str(ca.get("sender_id") or "").strip()
        ch_low = str(ca.get("channel") or "").strip().lower()
        als = [str(a).strip() for a in (ca.get("aliases") or []) if str(a or "").strip()]
        nid = str(ca.get("notification_id") or "").strip()
        if sid:
            auth_sender_index.setdefault(sid.casefold(), (ch_low, sid, als, nid))
            for a in als:
                auth_sender_index.setdefault(a.casefold(), (ch_low, sid, als, nid))

    emby_aliases: Dict[str, set[str]] = {}
    alias_to_emby: Dict[str, str] = {}
    mp_user_to_emby: Dict[str, str] = {}
    emby_to_mp_contact: Dict[str, Dict[str, Any]] = {}
    manually_configured: set[str] = set()

    def _claim_alias(emby_u: str, raw_alias: str) -> bool:
        al = str(raw_alias or "").strip().casefold()
        if not al:
            return False
        if al in alias_to_emby:
            return alias_to_emby[al] == emby_u
        alias_to_emby[al] = emby_u
        emby_aliases.setdefault(emby_u, set()).add(al)
        return True

    inbound_idx = inbound_channel_index or {}

    def _attach_inbound_sender(emby_u: str, al_cf: str) -> None:
        """Attach an inbound WeChat/TG sender as push contact ONLY for explicitly admin-mapped aliases."""
        info = inbound_idx.get(al_cf)
        if not info:
            return
        ch_low = str(info[0] or "")
        sid = str(info[1] or "")
        src_name = str(info[2] or "").strip() if len(info) >= 3 else ""
        is_tg = "telegram" in ch_low
        is_wx = _is_wechat_channel(ch_low)
        if not (is_tg or is_wx):
            return
        if not _claim_alias(emby_u, sid):
            return
        contact = emby_to_mp_contact.setdefault(
            emby_u, {"mp_user": "", "telegram_userid": "", "wechat_userid": "", "aliases": []}
        )
        if is_tg:
            if not contact["telegram_userid"]:
                contact["telegram_userid"] = sid
            if src_name and not contact.get("telegram_source"):
                contact["telegram_source"] = src_name
        elif is_wx:
            if not contact["wechat_userid"]:
                contact["wechat_userid"] = sid
            if src_name and not contact.get("wechat_source"):
                contact["wechat_source"] = src_name

    def _attach_channel_sender(emby_u: str, al_cf: str) -> None:
        info = auth_sender_index.get(al_cf)
        if not info:
            return
        ch_low, sid, als, nid = info
        if not _claim_alias(emby_u, sid):
            return
        for a in als:
            _claim_alias(emby_u, a)
        contact = emby_to_mp_contact.setdefault(
            emby_u, {"mp_user": "", "telegram_userid": "", "wechat_userid": "", "aliases": []}
        )
        if "telegram" in ch_low:
            if not contact["telegram_userid"]:
                contact["telegram_userid"] = sid
            if nid and not contact.get("telegram_notification_id"):
                contact["telegram_notification_id"] = nid
        elif _is_wechat_channel(ch_low):
            if not contact["wechat_userid"]:
                contact["wechat_userid"] = sid
            if nid and not contact.get("wechat_notification_id"):
                contact["wechat_notification_id"] = nid

    def _attach_mp_user(emby_u: str, mu: Dict[str, Any]) -> bool:
        mname = str(mu.get("name") or "").strip()
        ml = mname.casefold()
        if ml in mp_user_to_emby and mp_user_to_emby[ml] != emby_u:
            # Already claimed exclusively by another Emby user
            return False
        mp_user_to_emby[ml] = emby_u
        if not mname.startswith("channel_"):
            _claim_alias(emby_u, mname)
        ids = mu.get("identities") or {}
        for v in ids.values():
            if v:
                _claim_alias(emby_u, v)
        contact = emby_to_mp_contact.setdefault(
            emby_u, {"mp_user": "", "telegram_userid": "", "wechat_userid": "", "aliases": []}
        )
        if mname and not mname.startswith("channel_") and not contact["mp_user"]:
            contact["mp_user"] = mname
        if ids.get("telegram_userid") and not contact["telegram_userid"]:
            contact["telegram_userid"] = ids["telegram_userid"]
        if ids.get("wechat_userid") and not contact["wechat_userid"]:
            contact["wechat_userid"] = ids["wechat_userid"]
        ch_srcs = mu.get("channel_sources") or {}
        for sk in ("telegram_notification_id", "wechat_notification_id", "telegram_source", "wechat_source"):
            if ch_srcs.get(sk) and not contact.get(sk):
                contact[sk] = ch_srcs[sk]
        return True

    # Pass 1: explicit admin configuration (highest priority, exclusive claim)
    for emby_u in emby_users:
        el = emby_u.strip().casefold()
        emby_aliases.setdefault(emby_u, set())
        explicit_aliases = manual_map.get(el) or []
        if explicit_aliases:
            manually_configured.add(emby_u)
        for raw_a in explicit_aliases:
            if not _claim_alias(emby_u, raw_a):
                continue
            al = raw_a.strip().casefold()
            if not raw_a.startswith("豆瓣["):
                _claim_alias(emby_u, f"豆瓣[{raw_a}]想看")
            if al in mp_by_name:
                _attach_mp_user(emby_u, mp_by_name[al])
            elif al in mp_by_channel_id:
                _attach_mp_user(emby_u, mp_by_channel_id[al])
            _attach_channel_sender(emby_u, al)
            _attach_inbound_sender(emby_u, al)

    # Pass 2: automatic matching by Emby username == MP user.name / channel ID (only for non-manually-bound users)
    for emby_u in emby_users:
        el = emby_u.strip().casefold()
        _claim_alias(emby_u, emby_u)
        _claim_alias(emby_u, f"豆瓣[{emby_u}]想看")
        if emby_u in manually_configured:
            continue
        if el in mp_by_name:
            _attach_mp_user(emby_u, mp_by_name[el])
        elif el in mp_by_channel_id:
            _attach_mp_user(emby_u, mp_by_channel_id[el])
        _attach_channel_sender(emby_u, el)

    for emby_u, contact in emby_to_mp_contact.items():
        contact["aliases"] = sorted(emby_aliases.get(emby_u) or set())

    return emby_aliases, alias_to_emby, mp_user_to_emby, emby_to_mp_contact


def collect_mp_ops_stats(
    year: int,
    *,
    watched_titles: Optional[set[str]] = None,
    watched_first_dates: Optional[Dict[str, str]] = None,
    emby_users: Optional[List[str]] = None,
    per_user_watched: Optional[Dict[str, Dict[str, Any]]] = None,
    user_identity_map: Any = "",
    aux_data_override: Optional[Dict[str, Any]] = None,
    stop_event: Optional[threading.Event] = None,
    max_pages: int = 120,
) -> Optional[Dict[str, Any]]:
    """Aggregate MoviePilot's rich operational + per-user identity-linked telemetry.

    Includes:
    - Auto-transfer volume (TB/GB), success rate, monthly rhythm, heaviest disk-hog works
    - Download source channel attribution & real Emby watch conversion rate
    - Top PT site contribution, 4K/DV/HDR/REMUX quality obsession, AND PT SiteUserData annual growth
    - Per-user Emby <-> MoviePilot closure: personal request fulfillment rate, abandoned wishlists,
      fastest request-to-watch, hitchhiking vs self-ordered ratio, community influence (带货力),
      WeChat/TG bot interactions, active subscriptions, and MP-user self-service lookup index
    """
    try:
        from app.sdk.queries import (
            DownloadHistoryFilter,
            MAX_QUERY_PAGE_SIZE,
            QueryPageRequest,
            SubscriptionFilter,
            SubscriptionHistoryFilter,
            TransferHistoryFilter,
            list_download_history,
            list_subscription_history,
            list_subscriptions,
            list_transfer_history,
        )
    except Exception:
        return None

    watched_norm = {t.strip().lower() for t in (watched_titles or set()) if t and t.strip()}
    first_play_norm = {
        k.strip().lower(): v for k, v in (watched_first_dates or {}).items() if k and v
    }

    def _paginated_scan_year(query_fn: Any, filter_obj: Any, cap_pages: int) -> List[Any]:
        """Scan descending by date and early-stop once a full page is older than `year`."""
        items: List[Any] = []
        for pno in range(1, cap_pages + 1):
            if stop_event is not None and stop_event.is_set():
                break
            try:
                page = query_fn(filter_obj, QueryPageRequest(page=pno, count=MAX_QUERY_PAGE_SIZE))
            except Exception:
                break
            batch = list(getattr(page, "items", None) or [])
            if not batch:
                break
            page_years = [y for it in batch if (y := _extract_year_prefix(getattr(it, "date", None))) is not None]
            for it in batch:
                if _extract_year_prefix(getattr(it, "date", None)) == year:
                    items.append(it)
            if not getattr(page, "has_next", False):
                break
            if page_years and max(page_years) < year:
                break
        return items

    transfers = _paginated_scan_year(list_transfer_history, TransferHistoryFilter(), max_pages)
    downloads = _paginated_scan_year(list_download_history, DownloadHistoryFilter(), min(60, max_pages))
    sub_hist = _paginated_scan_year(list_subscription_history, SubscriptionHistoryFilter(), min(30, max_pages))

    active_subs: List[Any] = []
    try:
        for pno in range(1, 11):
            if stop_event is not None and stop_event.is_set():
                break
            page = list_subscriptions(SubscriptionFilter(), QueryPageRequest(page=pno, count=MAX_QUERY_PAGE_SIZE))
            batch = list(getattr(page, "items", None) or [])
            if not batch:
                break
            active_subs.extend(batch)
            if not getattr(page, "has_next", False):
                break
    except Exception:
        active_subs = []

    aux = aux_data_override if isinstance(aux_data_override, dict) else _load_mp_auxiliary_tables(year)
    mp_users = [dict(u) for u in (aux.get("mp_users") or [])]
    # Enrich mp_users identities with approved ChannelAuthorization sender_ids (for both matching & push)
    mp_by_id = {u.get("id"): u for u in mp_users if u.get("id") is not None}
    for ca in aux.get("channel_auths") or []:
        sid = str(ca.get("sender_id") or "").strip()
        ch_low = str(ca.get("channel") or "").strip().lower()
        nid = str(ca.get("notification_id") or "").strip()
        if not sid:
            continue
        target_u = mp_by_id.get(ca.get("linked_user_id")) or mp_by_id.get(ca.get("user_id"))
        if target_u is not None:
            ids = dict(target_u.get("identities") or {})
            ch_srcs = dict(target_u.get("channel_sources") or {})
            if "telegram" in ch_low:
                if not ids.get("telegram_userid"):
                    ids["telegram_userid"] = sid
                if nid and not ch_srcs.get("telegram_notification_id"):
                    ch_srcs["telegram_notification_id"] = nid
            elif _is_wechat_channel(ch_low):
                if not ids.get("wechat_userid"):
                    ids["wechat_userid"] = sid
                if nid and not ch_srcs.get("wechat_notification_id"):
                    ch_srcs["wechat_notification_id"] = nid
            target_u["identities"] = ids
            if ch_srcs:
                target_u["channel_sources"] = ch_srcs
    inbound_messages = list(aux.get("inbound_messages") or [])
    outbound_msg_count = int(aux.get("outbound_message_count") or 0)
    agent_chats = list(aux.get("agent_chats") or [])
    pt_growth = _compute_pt_growth(list(aux.get("site_userdata_rows") or []))

    inbound_channel_index: Dict[str, Tuple[str, str, str]] = {}
    for m in inbound_messages:
        uid_s = str(m.get("userid") or "").strip()
        ch_low = str(m.get("channel") or "").strip().lower()
        src_s = str(m.get("source") or "").strip()
        if uid_s and ("telegram" in ch_low or _is_wechat_channel(ch_low)):
            key = uid_s.casefold()
            prev = inbound_channel_index.get(key)
            if prev is None or (not prev[2] and src_s):
                inbound_channel_index[key] = (ch_low, uid_s, src_s)

    emby_user_list = list(emby_users or (list((per_user_watched or {}).keys())))
    emby_aliases, alias_to_emby, mp_user_to_emby, emby_to_mp_contact = _build_identity_graph(
        emby_user_list,
        mp_users,
        user_identity_map,
        channel_auths=list(aux.get("channel_auths") or []),
        inbound_channel_index=inbound_channel_index,
    )

    tr_count = 0
    tr_success = 0
    tr_bytes = 0
    tr_titles: set[str] = set()
    tr_earliest_date: Dict[str, str] = {}
    tr_title_bytes: Counter = Counter()
    tr_title_bytes_low: Counter = Counter()
    tr_title_files: Counter = Counter()
    tr_title_cat: Dict[str, str] = {}
    tr_by_cat: Counter = Counter()
    tr_by_month: Counter = Counter()
    tr_storage_routes: Counter = Counter()
    tr_downloaders: Counter = Counter()
    tr_fail_reasons: Counter = Counter()
    tr_fail_count = 0

    for it in transfers:
        tr_count += 1
        if getattr(it, "status", False):
            tr_success += 1
        else:
            tr_fail_count += 1
            tr_fail_reasons[_sanitize_ops_reason(getattr(it, "errmsg", None))] += 1
        src_st = getattr(it, "src_storage", None)
        dst_st = getattr(it, "dest_storage", None)
        if src_st and dst_st:
            tr_storage_routes[f"{_format_storage_label(src_st)} → {_format_storage_label(dst_st)}"] += 1
        dlr_tr = str(getattr(it, "downloader", None) or "").strip()
        if dlr_tr:
            tr_downloaders[dlr_tr] += 1
        sz = _extract_file_size_bytes(getattr(it, "src_fileitem", None)) or _extract_file_size_bytes(
            getattr(it, "dest_fileitem", None)
        )
        tr_bytes += sz
        title = str(getattr(it, "title", None) or "").strip()
        cat = str(getattr(it, "category", None) or getattr(it, "type", None) or "其他").strip()
        tr_by_cat[cat] += 1
        dstr = _extract_date_str(getattr(it, "date", None))
        if title:
            tlow = title.lower()
            tr_titles.add(title)
            if sz > 0:
                tr_title_bytes[title] += sz
                tr_title_bytes_low[tlow] += sz
            tr_title_files[title] += 1
            tr_title_cat.setdefault(title, cat)
            if dstr:
                if tlow not in tr_earliest_date or dstr < tr_earliest_date[tlow]:
                    tr_earliest_date[tlow] = dstr
        if dstr:
            tr_by_month[int(dstr[5:7])] += 1

    dl_count = 0
    dl_sites: Counter = Counter()
    dl_downloaders: Counter = Counter()
    dl_titles: set[str] = set()
    source_dl_counts: Counter = Counter()
    source_titles: Dict[str, set[str]] = defaultdict(set)
    quality_hits: Counter = Counter()
    dl_named_total = 0

    # Per-title & per-requester provenance for Emby <-> MP user closure
    title_raw_requesters: Dict[str, set[str]] = defaultdict(set)
    title_emby_owners: Dict[str, set[str]] = defaultdict(set)
    title_display_name: Dict[str, str] = {}
    title_req_date: Dict[str, str] = {}
    emby_dl_counts: Counter = Counter()
    emby_sub_counts: Counter = Counter()
    emby_req_titles: Dict[str, set[str]] = defaultdict(set)
    requester_titles_all: Dict[str, set[str]] = defaultdict(set)
    detected_requester_counter: Counter = Counter()

    def _resolve_emby_owner(raw_username: Any, raw_userid: Any = None) -> Optional[str]:
        for cand in (raw_userid, raw_username):
            cs = str(cand or "").strip().lower()
            if cs and cs in alias_to_emby:
                return alias_to_emby[cs]
        return None

    # Pre-scan subscriptions to separate quality-upgrade ("洗版", best_version=True) from new-title requests
    src_wash_cnt: Counter = Counter()
    src_normal_cnt: Counter = Counter()
    wash_src_title_pairs: set[Tuple[str, str]] = set()
    normal_src_title_pairs: set[Tuple[str, str]] = set()
    wash_titles_low: set[str] = set()
    normal_sub_titles_low: set[str] = set()
    wash_sub_completed_count = 0
    wash_sub_active_count = 0
    wash_sources_counter: Counter = Counter()

    for it in sub_hist:
        name = str(getattr(it, "name", None) or "").strip()
        raw_u = str(getattr(it, "username", None) or "").strip()
        src_lbl = _normalize_source_label(raw_u)
        is_wash = bool(getattr(it, "best_version", False))
        if is_wash:
            wash_sub_completed_count += 1
            src_wash_cnt[src_lbl.casefold()] += 1
            wash_sources_counter[src_lbl] += 1
            if name:
                tlow = name.lower()
                wash_src_title_pairs.add((src_lbl.casefold(), tlow))
                wash_titles_low.add(tlow)
        else:
            src_normal_cnt[src_lbl.casefold()] += 1
            if name:
                tlow = name.lower()
                normal_src_title_pairs.add((src_lbl.casefold(), tlow))
                normal_sub_titles_low.add(tlow)

    for it in active_subs:
        name = str(getattr(it, "name", None) or "").strip()
        raw_u = str(getattr(it, "username", None) or "").strip()
        src_lbl = _normalize_source_label(raw_u)
        is_wash = bool(getattr(it, "best_version", False))
        if is_wash:
            wash_sub_active_count += 1
            src_wash_cnt[src_lbl.casefold()] += 1
            wash_sources_counter[src_lbl] += 1
            if name:
                tlow = name.lower()
                wash_src_title_pairs.add((src_lbl.casefold(), tlow))
                wash_titles_low.add(tlow)
        else:
            src_normal_cnt[src_lbl.casefold()] += 1
            if name:
                tlow = name.lower()
                normal_src_title_pairs.add((src_lbl.casefold(), tlow))
                normal_sub_titles_low.add(tlow)

    # Any source where 100% of its subscriptions are best_version=True (e.g. 订阅助手 / 订阅助手-Ekko修改版)
    pure_wash_sources: set[str] = {
        sl for sl, wc in src_wash_cnt.items() if wc > 0 and src_normal_cnt.get(sl, 0) == 0
    }
    wash_only_pairs: set[Tuple[str, str]] = wash_src_title_pairs - normal_src_title_pairs
    wash_dl_count = 0

    for it in downloads:
        dl_count += 1
        site = str(getattr(it, "torrent_site", None) or "").strip()
        if site:
            dl_sites[site] += 1
        dlr_dl = str(getattr(it, "downloader", None) or "").strip()
        if dlr_dl:
            dl_downloaders[dlr_dl] += 1
        tname = str(getattr(it, "torrent_name", None) or "").strip()
        if tname:
            dl_named_total += 1
            for qf in _detect_torrent_quality_flags(tname):
                quality_hits[qf] += 1

        title = str(getattr(it, "title", None) or "").strip()
        raw_u = str(getattr(it, "username", None) or "").strip()
        raw_uid = str(getattr(it, "userid", None) or "").strip()
        src_lbl = _normalize_source_label(raw_u or raw_uid)
        src_cf = src_lbl.casefold()
        tlow = title.lower() if title else ""

        is_wash_dl = (src_cf in pure_wash_sources) or (bool(tlow) and (src_cf, tlow) in wash_only_pairs)
        if is_wash_dl:
            wash_dl_count += 1
            if tlow:
                wash_titles_low.add(tlow)
            continue

        source_dl_counts[src_lbl] += 1
        if raw_u:
            detected_requester_counter[raw_u] += 1
        if raw_uid and raw_uid != raw_u:
            detected_requester_counter[raw_uid] += 1

        owner_emby = _resolve_emby_owner(raw_u, raw_uid)
        if owner_emby:
            emby_dl_counts[owner_emby] += 1

        dstr = _extract_date_str(getattr(it, "date", None))
        if title:
            dl_titles.add(title)
            title_display_name.setdefault(tlow, title)
            source_titles[src_lbl].add(title)
            title_raw_requesters[tlow].add(raw_u or raw_uid or src_lbl)
            requester_titles_all[src_lbl].add(title)
            if dstr and (tlow not in title_req_date or dstr < title_req_date[tlow]):
                title_req_date[tlow] = dstr
            if owner_emby:
                title_emby_owners[tlow].add(owner_emby)
                emby_req_titles[owner_emby].add(title)

    sub_completed_count = 0
    sub_titles: set[str] = set()
    for it in sub_hist:
        if bool(getattr(it, "best_version", False)):
            continue
        sub_completed_count += 1
        name = str(getattr(it, "name", None) or "").strip()
        raw_u = str(getattr(it, "username", None) or "").strip()
        src_lbl = _normalize_source_label(raw_u)
        if raw_u:
            detected_requester_counter[raw_u] += 1
        owner_emby = _resolve_emby_owner(raw_u)
        if owner_emby:
            emby_sub_counts[owner_emby] += 1
        dstr = _extract_date_str(getattr(it, "date", None))
        if name:
            tlow = name.lower()
            sub_titles.add(name)
            title_display_name.setdefault(tlow, name)
            title_raw_requesters[tlow].add(raw_u or src_lbl)
            requester_titles_all[src_lbl].add(name)
            if dstr and (tlow not in title_req_date or dstr < title_req_date[tlow]):
                title_req_date[tlow] = dstr
            if owner_emby:
                title_emby_owners[tlow].add(owner_emby)
                emby_req_titles[owner_emby].add(name)

    active_sub_by_emby: Dict[str, List[str]] = defaultdict(list)
    active_normal_sub_count = 0
    for it in active_subs:
        if bool(getattr(it, "best_version", False)):
            continue
        active_normal_sub_count += 1
        name = str(getattr(it, "name", None) or "").strip()
        raw_u = str(getattr(it, "username", None) or "").strip()
        owner_emby = _resolve_emby_owner(raw_u)
        if owner_emby and name and name not in active_sub_by_emby[owner_emby]:
            active_sub_by_emby[owner_emby].append(name)

    if tr_count == 0 and dl_count == 0 and sub_completed_count == 0 and wash_sub_completed_count == 0 and not pt_growth:
        return None

    # Bot / WeChat / TG & AgentChat attribution
    bot_msg_by_actor: Counter = Counter()
    bot_msg_by_emby: Counter = Counter()
    bot_hours_by_emby: Dict[str, Counter] = defaultdict(Counter)
    for m in inbound_messages:
        uid = m.get("userid") or ""
        if not uid:
            continue
        bot_msg_by_actor[uid] += 1
        detected_requester_counter[uid] += 1
        owner_emby = alias_to_emby.get(uid.lower())
        if owner_emby:
            bot_msg_by_emby[owner_emby] += 1
            rt = m.get("reg_time") or ""
            if len(rt) >= 13 and rt[11:13].isdigit():
                bot_hours_by_emby[owner_emby][int(rt[11:13])] += 1

    agent_chat_by_emby: Counter = Counter()
    for ch in agent_chats:
        u = ch.get("username") or ""
        owner_emby = alias_to_emby.get(u.lower())
        if owner_emby:
            agent_chat_by_emby[owner_emby] += 1

    # Normalize per-user Emby watch maps for cross-analysis
    user_watch_norm: Dict[str, Dict[str, Any]] = {}
    title_viewers: Dict[str, Dict[str, float]] = defaultdict(dict)
    for uname, uinfo in (per_user_watched or {}).items():
        tnorm = {str(t).strip().lower() for t in (uinfo.get("titles") or set()) if t and str(t).strip()}
        fd_norm = {
            str(k).strip().lower(): str(v)
            for k, v in (uinfo.get("first_dates") or {}).items()
            if k and v
        }
        hb_norm = {
            str(k).strip().lower(): float(v or 0.0)
            for k, v in (uinfo.get("hours_by_title") or {}).items()
            if k
        }
        user_watch_norm[uname] = {"titles": tnorm, "first_dates": fd_norm, "hours": hb_norm}
        for tlow in tnorm:
            title_viewers[tlow][uname] = hb_norm.get(tlow, 0.0)

    # Overall download/transfer -> Emby real watch conversion (excluding wash-only upgrade titles)
    normal_dl_sub_low = {t.strip().lower() for t in (dl_titles | sub_titles) if t.strip()}
    wash_only_titles_low = wash_titles_low - normal_dl_sub_low
    ingested_titles = {
        t for t in (tr_titles | dl_titles | sub_titles)
        if t.strip() and t.strip().lower() not in wash_only_titles_low
    }
    ingested_norm = {t.strip().lower() for t in ingested_titles if t.strip()}
    watched_ingested = [t for t in ingested_titles if t.strip().lower() in watched_norm]
    untouched_ingested = [t for t in sorted(ingested_titles) if t.strip().lower() not in watched_norm]
    conv_pct = round(len(watched_ingested) / max(len(ingested_titles), 1) * 100.0, 1) if ingested_titles else 0.0

    # Per-user MoviePilot closure (strictly isolated per Emby user!)
    per_user_mp: Dict[str, Dict[str, Any]] = {}
    for uname in emby_user_list:
        uw = user_watch_norm.get(uname) or {"titles": set(), "first_dates": {}, "hours": {}}
        u_watched_set: set[str] = uw["titles"]
        u_first_dates: Dict[str, str] = uw["first_dates"]
        req_titles_orig = emby_req_titles.get(uname) or set()
        req_low_map = {t.strip().lower(): t for t in req_titles_orig if t.strip()}
        req_low_set = set(req_low_map.keys())
        contact = emby_to_mp_contact.get(uname) or {}
        mp_user_name = contact.get("mp_user") or ""
        bot_cnt = int(bot_msg_by_emby.get(uname, 0))
        agent_cnt = int(agent_chat_by_emby.get(uname, 0))
        active_sub_list = active_sub_by_emby.get(uname) or []
        linked = bool(mp_user_name or req_low_set or bot_cnt > 0 or agent_cnt > 0 or active_sub_list)

        # Personal fulfillment: requested vs watched
        self_watched_low = req_low_set & u_watched_set
        abandoned_titles = [
            req_low_map[tlow]
            for tlow in sorted(req_low_set - u_watched_set)
            if tlow in ingested_norm
        ][:6]
        fulfillment_pct = (
            round(len(self_watched_low) / max(len(req_low_set), 1) * 100.0, 1)
            if req_low_set
            else None
        )
        req_bytes = sum(tr_title_bytes_low.get(tlow, 0) for tlow in req_low_set)

        # Request/ingest -> personal first watch latency
        u_latencies: List[Tuple[int, str]] = []
        for tlow in self_watched_low:
            play_d = u_first_dates.get(tlow)
            base_d = tr_earliest_date.get(tlow) or title_req_date.get(tlow)
            if play_d and base_d:
                try:
                    delta = (date.fromisoformat(play_d) - date.fromisoformat(base_d)).days
                    if delta >= 0:
                        u_latencies.append((delta, req_low_map[tlow]))
                except ValueError:
                    pass
        u_latencies.sort(key=lambda x: x[0])
        u_med_days = round(float(median([x[0] for x in u_latencies])), 1) if u_latencies else None
        fastest_watch = (
            {"title": u_latencies[0][1], "days": u_latencies[0][0]} if u_latencies else None
        )

        # Community impact (带货力): how much OTHER users watched what THIS user requested (aggregate only!)
        co_watched_titles = 0
        other_viewers_hours = 0.0
        other_viewers_set: set[str] = set()
        top_hit: Optional[Dict[str, Any]] = None
        for tlow, orig_t in req_low_map.items():
            viewers = title_viewers.get(tlow) or {}
            others = {ou: oh for ou, oh in viewers.items() if ou != uname}
            if others:
                co_watched_titles += 1
                oh_sum = sum(others.values())
                other_viewers_hours += oh_sum
                other_viewers_set.update(others.keys())
                if top_hit is None or oh_sum > top_hit["other_hours"]:
                    top_hit = {
                        "title": orig_t,
                        "other_hours": round(oh_sum, 1),
                        "other_viewers": len(others),
                    }

        # Hitchhike vs self-ordered breakdown (computed for EVERY Emby user!)
        mp_supplied_watched = u_watched_set & ingested_norm
        self_ordered_watched = len(mp_supplied_watched & req_low_set)
        hitchhiked_watched = max(0, len(mp_supplied_watched) - self_ordered_watched)
        hitchhike_pct = (
            round(hitchhiked_watched / max(len(mp_supplied_watched), 1) * 100.0, 1)
            if mp_supplied_watched
            else None
        )
        supply_buckets: Counter = Counter()
        for tlow in mp_supplied_watched:
            if tlow in req_low_set:
                supply_buckets["本人点片 / 订阅"] += 1
            else:
                raw_reqs = title_raw_requesters.get(tlow) or set()
                if raw_reqs:
                    picked_bucket = _public_supply_bucket(sorted(raw_reqs)[0], is_self=False)
                else:
                    picked_bucket = "自动入库片源"
                supply_buckets[picked_bucket] += 1

        peak_bot_h = (
            bot_hours_by_emby[uname].most_common(1)[0][0]
            if bot_hours_by_emby.get(uname)
            else None
        )

        has_personal_mp = bool(linked or len(mp_supplied_watched) >= 2)
        if has_personal_mp:
            per_user_mp[uname] = {
                "has_data": True,
                "linked": linked,
                "mp_user": mp_user_name or None,
                "requested_titles_count": len(req_low_set),
                "download_count": int(emby_dl_counts.get(uname, 0)),
                "subscribe_count": int(emby_sub_counts.get(uname, 0)),
                "requested_gb": round(req_bytes / (1024 ** 3), 1),
                "self_watched_count": len(self_watched_low),
                "fulfillment_pct": fulfillment_pct,
                "median_request_to_watch_days": u_med_days,
                "fastest_watch": fastest_watch,
                "abandoned_requests": abandoned_titles,
                "shared_impact": {
                    "co_watched_titles": co_watched_titles,
                    "other_viewers_count": len(other_viewers_set),
                    "other_viewers_hours": round(other_viewers_hours, 1),
                    "top_hit": top_hit,
                } if co_watched_titles > 0 else None,
                "hitchhike": {
                    "mp_supplied_watched": len(mp_supplied_watched),
                    "self_ordered_watched": self_ordered_watched,
                    "hitchhiked_watched": hitchhiked_watched,
                    "hitchhike_pct": hitchhike_pct,
                    "top_supply_sources": [
                        {"source": k, "count": v} for k, v in supply_buckets.most_common(4)
                    ],
                } if mp_supplied_watched else None,
                "bot_stats": {
                    "inbound_messages": bot_cnt,
                    "peak_hour": peak_bot_h,
                    "agent_chat_sessions": agent_cnt,
                } if (bot_cnt > 0 or agent_cnt > 0) else None,
                "active_subscribe_count": len(active_sub_list),
                "active_subscribe_samples": active_sub_list[:5],
            }

    # Global admin requester impact leaderboard (who orders, who watches, who drives server hours)
    requester_impact: List[Dict[str, Any]] = []
    # Merge requester groups: mapped Emby users + unmapped top MP sources
    grouped_req_titles: Dict[str, set[str]] = defaultdict(set)
    grouped_meta: Dict[str, Dict[str, Any]] = {}
    for uname, tset in emby_req_titles.items():
        if tset:
            lbl = f"{uname}（MP 已绑定）"
            grouped_req_titles[lbl].update(tset)
            grouped_meta[lbl] = {"emby_user": uname, "linked": True}
    for src_lbl, tset in requester_titles_all.items():
        if not tset:
            continue
        # Skip raw aliases already merged into a mapped Emby user
        if src_lbl.lower() in alias_to_emby or (src_lbl in ("手动下单", "手动添加") and "admin" in alias_to_emby):
            continue
        grouped_req_titles[src_lbl].update(tset)
        grouped_meta.setdefault(src_lbl, {"emby_user": None, "linked": False})

    for lbl, tset in sorted(grouped_req_titles.items(), key=lambda kv: len(kv[1]), reverse=True)[:8]:
        tlows = {t.strip().lower() for t in tset if t.strip()}
        watched_by_all = [tl for tl in tlows if tl in watched_norm]
        comm_hours = sum(sum((title_viewers.get(tl) or {}).values()) for tl in tlows)
        meta = grouped_meta.get(lbl) or {}
        eu = meta.get("emby_user")
        self_w = len(tlows & (user_watch_norm.get(eu, {}).get("titles") or set())) if eu else None
        requester_impact.append({
            "label": lbl,
            "linked": bool(meta.get("linked")),
            "requested_titles": len(tlows),
            "watched_by_all": len(watched_by_all),
            "hit_rate_pct": round(len(watched_by_all) / max(len(tlows), 1) * 100.0, 1),
            "self_watched": self_w,
            "self_fulfillment_pct": round(self_w / max(len(tlows), 1) * 100.0, 1) if self_w is not None else None,
            "community_hours": round(comm_hours, 1),
        })

    # Source-channel conversion breakdown
    source_channels = []
    for src_lbl, cnt in source_dl_counts.most_common(6):
        tset = source_titles.get(src_lbl) or set()
        w_cnt = sum(1 for t in tset if t.strip().lower() in watched_norm)
        source_channels.append({
            "source": src_lbl,
            "downloads": cnt,
            "unique_titles": len(tset),
            "watched_count": w_cnt,
            "conversion_pct": round(w_cnt / max(len(tset), 1) * 100.0, 1) if tset else 0.0,
        })

    # Ingest -> first Emby watch latency (days)
    latencies: List[int] = []
    for tlow, ing_d in tr_earliest_date.items():
        play_d = first_play_norm.get(tlow)
        if play_d:
            try:
                delta = (date.fromisoformat(play_d) - date.fromisoformat(ing_d)).days
                if delta >= 0:
                    latencies.append(delta)
            except ValueError:
                pass
    med_latency = round(float(median(latencies)), 1) if latencies else None

    # Heaviest disk-hog works by cumulative transfer size
    top_heavy_works = [
        {
            "title": title,
            "gb": round(b / (1024 ** 3), 1),
            "files": tr_title_files[title],
            "category": tr_title_cat.get(title, ""),
        }
        for title, b in tr_title_bytes.most_common(5)
        if b >= 1024 ** 3
    ]

    # Quality obsession profile
    quality_profile = [
        {
            "label": qf,
            "count": quality_hits[qf],
            "pct": round(quality_hits[qf] / max(dl_named_total, 1) * 100.0, 1),
        }
        for qf in ("4K / 2160p", "杜比视界", "HDR", "REMUX 原盘")
        if quality_hits[qf] > 0
    ]

    sub_watched = [t for t in sub_titles if t.strip().lower() in watched_norm]
    sub_conv_pct = round(len(sub_watched) / max(len(sub_titles), 1) * 100.0, 1) if sub_titles else None

    total_tb = round(tr_bytes / (1024 ** 4), 2) if tr_bytes > 0 else 0.0
    total_gb = round(tr_bytes / (1024 ** 3), 1) if tr_bytes > 0 else 0.0
    peak_m = tr_by_month.most_common(1)[0] if tr_by_month else None

    bot_ops = (
        {
            "inbound_total": len(inbound_messages),
            "outbound_total": outbound_msg_count,
            "agent_chat_total": len(agent_chats),
            "top_bot_requesters": [
                {
                    "actor": alias_to_emby.get(k.casefold()) or _mask_actor_label(k),
                    "count": v,
                    "emby_user": alias_to_emby.get(k.casefold()),
                }
                for k, v in bot_msg_by_actor.most_common(6)
            ],
        }
        if (inbound_messages or outbound_msg_count or agent_chats)
        else None
    )

    # MoviePilot System Operations & Health Telemetry (Admin Global ONLY)
    site_stats_raw = list(aux.get("site_stats") or [])
    site_counts = dict(aux.get("site_counts") or {})
    site_health: Optional[Dict[str, Any]] = None
    if site_stats_raw or site_counts.get("total"):
        tot_req = sum(int(s.get("success", 0)) + int(s.get("fail", 0)) for s in site_stats_raw)
        tot_succ = sum(int(s.get("success", 0)) for s in site_stats_raw)
        enriched_sites = []
        for s in site_stats_raw:
            reqs = int(s.get("success", 0)) + int(s.get("fail", 0))
            spct = round(int(s.get("success", 0)) / max(reqs, 1) * 100.0, 1)
            enriched_sites.append({
                "name": s.get("name") or s.get("domain") or "",
                "requests": reqs,
                "fail": int(s.get("fail", 0)),
                "success_pct": spct,
                "seconds": int(s.get("seconds", 0)),
            })
        watch_sites = sorted(
            [s for s in enriched_sites if s["requests"] >= 50 and (s["success_pct"] < 95.0 or s["seconds"] >= 4)],
            key=lambda x: (x["success_pct"], -x["fail"]),
        )[:4]
        watch_names = {s["name"] for s in watch_sites}
        best_sites = sorted(
            [
                s for s in enriched_sites
                if s["requests"] >= 50 and s["success_pct"] >= 98.0 and s["seconds"] < 4 and s["name"] not in watch_names
            ],
            key=lambda x: (-x["requests"], -x["success_pct"]),
        )[:4]
        site_health = {
            "active_sites": int(site_counts.get("active") or 0),
            "total_sites": int(site_counts.get("total") or 0),
            "total_requests": tot_req,
            "overall_success_pct": round(tot_succ / max(tot_req, 1) * 100.0, 1) if tot_req else 0.0,
            "best_sites": best_sites,
            "watch_sites": watch_sites,
        }

    dl_fail_rows = list(aux.get("download_failures") or [])
    dl_fail_reasons: Counter = Counter()
    dl_fail_sites: Counter = Counter()
    for df in dl_fail_rows:
        dl_fail_reasons[_sanitize_ops_reason(df.get("error_message"))] += 1
        sname = str(df.get("site_name") or "").strip()
        if sname:
            dl_fail_sites[sname] += 1
    download_failures = (
        {
            "total": len(dl_fail_rows),
            "top_reasons": [{"reason": k, "count": v} for k, v in dl_fail_reasons.most_common(4)],
            "top_sites": [{"name": k, "count": v} for k, v in dl_fail_sites.most_common(4)],
        }
        if dl_fail_rows
        else None
    )

    dlr_counter = dl_downloaders if dl_downloaders else tr_downloaders
    dlr_total = sum(dlr_counter.values()) or 1
    route_total = sum(tr_storage_routes.values()) or 1
    pending_q = dict(aux.get("pending_queues") or {})
    plugins_s = dict(aux.get("plugins_summary") or {})
    agent_inv = dict(aux.get("agent_invocations") or {})
    agent_inv_tot = int(agent_inv.get("total") or 0)
    agent_inv_succ = int(agent_inv.get("succeeded") or 0)

    ops_health = (
        {
            "has_data": True,
            "site_health": site_health,
            "transfer_fail_count": tr_fail_count,
            "transfer_fail_reasons": [{"reason": k, "count": v} for k, v in tr_fail_reasons.most_common(4)],
            "download_failures": download_failures,
            "storage_routes": [
                {"route": k, "count": v, "pct": round(v / route_total * 100.0, 1)}
                for k, v in tr_storage_routes.most_common(4)
            ],
            "downloader_split": [
                {"name": k, "count": v, "pct": round(v / dlr_total * 100.0, 1)}
                for k, v in dlr_counter.most_common(4)
            ],
            "pending_transfer": int(pending_q.get("transfer") or 0),
            "pending_download": int(pending_q.get("download") or 0),
            "plugins_enabled": int(plugins_s.get("enabled") or 0),
            "plugins_total": int(plugins_s.get("total") or 0),
            "agent_invocations": {
                "total": agent_inv_tot,
                "succeeded": agent_inv_succ,
                "failed": int(agent_inv.get("failed") or 0),
                "success_pct": round(agent_inv_succ / max(agent_inv_tot, 1) * 100.0, 1) if agent_inv_tot else 0.0,
            } if agent_inv_tot > 0 else None,
        }
        if (
            site_health
            or tr_storage_routes
            or dlr_counter
            or tr_fail_count
            or dl_fail_rows
            or pending_q.get("transfer")
            or plugins_s.get("total")
            or agent_inv_tot
        )
        else None
    )

    wash_summary = (
        {
            "completed_subs": wash_sub_completed_count,
            "active_subs": wash_sub_active_count,
            "downloads": wash_dl_count,
            "sources": [k for k, _ in wash_sources_counter.most_common(4)],
        }
        if (wash_sub_completed_count > 0 or wash_sub_active_count > 0 or wash_dl_count > 0)
        else None
    )

    return {
        "has_data": True,
        "year": year,
        "transfer_total": tr_count,
        "transfer_success": tr_success,
        "transfer_success_pct": round(tr_success / max(tr_count, 1) * 100.0, 1) if tr_count else 0.0,
        "transfer_gb": total_gb,
        "transfer_tb": total_tb,
        "volume_label": f"{total_tb} TB" if total_tb >= 1.0 else f"{total_gb} GB",
        "download_total": dl_count,
        "sub_completed_total": sub_completed_count,
        "active_subscribe_total": active_normal_sub_count,
        "wash_summary": wash_summary,
        "ingested_unique_titles": len(ingested_titles),
        "watched_ingested_count": len(watched_ingested),
        "conversion_pct": conv_pct,
        "untouched_pct": round(100.0 - conv_pct, 1) if ingested_titles else 0.0,
        "untouched_samples": untouched_ingested[:8],
        "median_ingest_to_watch_days": med_latency,
        "sub_conversion_pct": sub_conv_pct,
        "source_channels": source_channels,
        "quality_profile": quality_profile,
        "top_heavy_works": top_heavy_works,
        "top_sites": [{"name": k, "count": v} for k, v in dl_sites.most_common(6)],
        "top_categories": [{"name": k, "count": v} for k, v in tr_by_cat.most_common(6)],
        "peak_ingest_month": {"month": peak_m[0], "count": peak_m[1]} if peak_m else None,
        "monthly_ingests": [{"month": m, "count": tr_by_month[m]} for m in range(1, 13)],
        "pt_growth": pt_growth,
        "requester_impact": requester_impact,
        "bot_ops": bot_ops,
        "ops_health": ops_health,
        "linked_users_count": sum(1 for v in per_user_mp.values() if v.get("linked")),
        "per_user_mp": per_user_mp,
        "mp_user_to_emby": mp_user_to_emby,
        "emby_to_mp_contact": emby_to_mp_contact,
        "detected_aliases": [
            k for k, _ in detected_requester_counter.most_common(30)
            if k.strip().casefold() not in _SYSTEM_MP_SOURCES
        ][:20],
    }
