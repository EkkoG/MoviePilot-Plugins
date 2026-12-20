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
                return json.loads(cache_file.read_text(encoding="utf-8"))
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
        activity_logs = [
            {
                "id": e.get("Id"),
                "name": str(e.get("Name") or ""),
                "type": str(e.get("Type") or ""),
                "date": str(e.get("Date") or ""),
                "user_id": str(e.get("UserId") or ""),
                "item_id": str(e.get("ItemId") or ""),
            }
            for e in raw_logs
            if e.get("Type") in ("VideoPlayback", "VideoPlaybackStopped")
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
                return json.loads(cache_file.read_text(encoding="utf-8"))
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
        activity_logs = [
            {
                "id": e.get("Id"),
                "name": str(e.get("Name") or ""),
                "type": str(e.get("Type") or ""),
                "date": str(e.get("Date") or ""),
                "user_id": str(e.get("UserId") or ""),
                "item_id": str(e.get("ItemId") or ""),
            }
            for e in raw_logs
            if e.get("Type") in ("VideoPlayback", "VideoPlaybackStopped")
        ]

        snapshot = {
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
        return "手动下单"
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


def collect_mp_ops_stats(
    year: int,
    *,
    watched_titles: Optional[set[str]] = None,
    watched_first_dates: Optional[Dict[str, str]] = None,
    stop_event: Optional[threading.Event] = None,
    max_pages: int = 120,
) -> Optional[Dict[str, Any]]:
    """Aggregate MoviePilot's rich 2026 operational telemetry via `app.sdk.queries`.

    Includes:
    - Auto-transfer volume (TB/GB), success rate, monthly rhythm, heaviest disk-hog works
    - Download source channel attribution & real Emby watch conversion rate (e.g. 智能淘片 vs 猫眼订阅 vs 豆瓣想看 vs 手动下单)
    - Top PT site contribution & 4K / DV / HDR / REMUX quality obsession profile
    - Median ingest-to-first-watch latency & untouched backlog samples
    """
    try:
        from app.sdk.queries import (
            DownloadHistoryFilter,
            MAX_QUERY_PAGE_SIZE,
            QueryPageRequest,
            SubscriptionHistoryFilter,
            TransferHistoryFilter,
            list_download_history,
            list_subscription_history,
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

    tr_count = 0
    tr_success = 0
    tr_bytes = 0
    tr_titles: set[str] = set()
    tr_earliest_date: Dict[str, str] = {}
    tr_title_bytes: Counter = Counter()
    tr_title_files: Counter = Counter()
    tr_title_cat: Dict[str, str] = {}
    tr_by_cat: Counter = Counter()
    tr_by_month: Counter = Counter()

    for it in transfers:
        tr_count += 1
        if getattr(it, "status", False):
            tr_success += 1
        sz = _extract_file_size_bytes(getattr(it, "src_fileitem", None)) or _extract_file_size_bytes(
            getattr(it, "dest_fileitem", None)
        )
        tr_bytes += sz
        title = str(getattr(it, "title", None) or "").strip()
        cat = str(getattr(it, "category", None) or getattr(it, "type", None) or "其他").strip()
        tr_by_cat[cat] += 1
        dstr = _extract_date_str(getattr(it, "date", None))
        if title:
            tr_titles.add(title)
            if sz > 0:
                tr_title_bytes[title] += sz
            tr_title_files[title] += 1
            tr_title_cat.setdefault(title, cat)
            if dstr:
                tlow = title.lower()
                if tlow not in tr_earliest_date or dstr < tr_earliest_date[tlow]:
                    tr_earliest_date[tlow] = dstr
        if dstr:
            tr_by_month[int(dstr[5:7])] += 1

    dl_count = 0
    dl_sites: Counter = Counter()
    dl_titles: set[str] = set()
    source_dl_counts: Counter = Counter()
    source_titles: Dict[str, set[str]] = defaultdict(set)
    quality_hits: Counter = Counter()
    dl_named_total = 0

    for it in downloads:
        dl_count += 1
        site = str(getattr(it, "torrent_site", None) or "").strip()
        if site:
            dl_sites[site] += 1
        title = str(getattr(it, "title", None) or "").strip()
        src_lbl = _normalize_source_label(getattr(it, "username", None))
        source_dl_counts[src_lbl] += 1
        if title:
            dl_titles.add(title)
            source_titles[src_lbl].add(title)
        tname = str(getattr(it, "torrent_name", None) or "").strip()
        if tname:
            dl_named_total += 1
            for qf in _detect_torrent_quality_flags(tname):
                quality_hits[qf] += 1

    sub_completed_count = 0
    sub_titles: set[str] = set()
    for it in sub_hist:
        sub_completed_count += 1
        name = str(getattr(it, "name", None) or "").strip()
        if name:
            sub_titles.add(name)

    if tr_count == 0 and dl_count == 0 and sub_completed_count == 0:
        return None

    # Overall download/transfer -> Emby real watch conversion
    ingested_titles = tr_titles | dl_titles | sub_titles
    watched_ingested = [t for t in ingested_titles if t.strip().lower() in watched_norm]
    untouched_ingested = [t for t in sorted(ingested_titles) if t.strip().lower() not in watched_norm]
    conv_pct = round(len(watched_ingested) / max(len(ingested_titles), 1) * 100.0, 1) if ingested_titles else 0.0

    # Source-channel conversion breakdown (智能淘片 vs 猫眼订阅 vs 豆瓣想看 vs 手动下单)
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
        "ingested_unique_titles": len(ingested_titles),
        "watched_ingested_count": len(watched_ingested),
        "conversion_pct": conv_pct,
        "untouched_pct": round(100.0 - conv_pct, 1),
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
    }
