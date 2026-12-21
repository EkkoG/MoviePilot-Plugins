"""Analyzer fusing Emby ActivityLog playback sessions with Emby catalog & UserData."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any

from .collector import clean_emby_item_id, parse_playback_activity_entry

TZ_CN = timezone(timedelta(hours=8))
_EP_SEASON_PREFIX_RE = re.compile(r"^S(\d+)\s*,?\s*Ep\.?\s*0*(\d+)(?:\s*-\s*)?", re.I)
EP_NUM_RE = re.compile(r"(?:第\s*0*(\d+)\s*集|Episode\s+0*(\d+)|E0*(\d+)|^0*(\d+)$)", re.I)

# Lightweight Traditional -> Simplified map for common movie/show titles
_T2S = str.maketrans(
    "離機醫後劍傳風雲龍鳳愛夢國華語樂錄記劇動漫時長間點開關門問聽見說讀寫買賣車馬魚鳥書畫電網線號歲萬億無與為這那個們對還進過遠近邊廳廣廠場館園樓橋路鐵飛船艦島灣港洲國區縣鎮鄉村莊園",
    "离机医后剑传风云龙凤爱梦国华语乐录记剧动漫时长间点开关门问听见说读写买卖车马鱼鸟书画电网线号岁万亿无与为这那个们对还进过远近边厅广厂场馆园楼桥路铁飞船舰岛湾港洲国区县镇乡村庄园",
)

PATH_CATEGORY_RULES: list[tuple[str, str]] = [
    ("/movies/chinese", "华语电影"),
    ("/movies/cartoon", "动画电影"),
    ("/movies/other", "外语电影"),
    ("/serials/chinese-cartoon", "国产动画"),
    ("/serials/japanese-cartoon", "日本动漫"),
    ("/serials/chinese", "国产剧"),
    ("/serials/us-eu", "欧美剧"),
    ("/serials/jp-kr", "日韩剧"),
    ("/serials/documentary", "纪录片"),
    ("/serials/show", "综艺"),
    ("/serials/child", "少儿"),
    ("/serials/other", "其他剧"),
]

# Known title aliases when a show was renamed in Emby after playback
TITLE_ALIASES: dict[str, str] = {
    "机智医生生活": "机智的医生生活",
    "莫离": "莫离",
}


def _norm(s: str) -> str:
    s = s.replace("\u200b", "").replace("\ufeff", "").strip().translate(_T2S).lower()
    s = re.sub(r"[\s\u3000·•:：\-—_!！?？,，.。'\"“”‘’()（）\[\]【】《》]+", "", s)
    return s


def _parse_dt(iso_str: str) -> datetime | None:
    if not iso_str:
        return None
    s = iso_str.replace("Z", "+00:00")
    if "." in s:
        p, r = s.split(".", 1)
        if "+" in r:
            frac, tz = r.split("+", 1)
            s = f"{p}.{frac[:6]}+{tz}"
        elif "-" in r:
            frac, tz = r.split("-", 1)
            s = f"{p}.{frac[:6]}-{tz}"
        else:
            s = f"{p}.{r[:6]}+00:00"
    try:
        return datetime.fromisoformat(s).astimezone(TZ_CN)
    except Exception:
        return None


def _categorize_path(path: str, item_type: str) -> str:
    p = (path or "").lower()
    for substr, label in PATH_CATEGORY_RULES:
        if substr in p:
            return label
    return "电影" if item_type == "Movie" else "剧集"


def _classify_device_group(raw: str) -> str:
    low = raw.lower()
    if any(k in low for k in ("iphone", "oneplus", "ady-", "pixel", "xiaomi", "huawei", "oppo", "vivo", "mi ", "redmi")):
        return "手机端"
    if any(k in low for k in ("ipad", "pad")):
        return "平板端"
    if any(k in low for k in ("shield", "mitv", "apple tv", "smart tv", "hn55", "t982", "tv", "b1")):
        return "电视 / 盒子"
    if any(k in low for k in ("macos", "mac", "desktop-", "windows", "edge", "chrome", "safari", "firefox", "jellume", "senplayer", "infuse")):
        return "电脑 / 桌面端"
    return "其他设备"


def _decade_label(year: int | None) -> str:
    if not year or year < 1900:
        return "未知年代"
    if year < 1990:
        return "1990年前"
    if year < 2000:
        return "1990年代"
    if year < 2010:
        return "2000年代"
    if year < 2020:
        return "2010年代"
    return "2020年代"


class CatalogIndex:
    def __init__(self, snapshot: dict[str, Any]):
        self.movies_by_id: dict[str, dict[str, Any]] = {}
        self.series_by_id: dict[str, dict[str, Any]] = {}
        self.movies_by_name: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.movies_by_norm: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.series_by_name: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.series_by_norm: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.series_names_desc: list[str] = []

        # Episode runtime & title lookup: (series_id, ep_name_norm) -> sec, (series_id, ep_num) -> sec
        self.ep_runtime_by_name: dict[tuple[str, str], float] = {}
        self.ep_runtime_by_num: dict[tuple[str, int], float] = {}
        self.ep_runtime_by_se: dict[tuple[str, int, int], float] = {}
        self.series_ep_names: dict[str, set[str]] = defaultdict(set)
        self.series_ep_count: Counter = Counter()
        self.series_median_ep_sec: dict[str, float] = {}

        # Per-user played item_id sets for disambiguating duplicate names
        self.user_played_movie_ids: dict[str, set[str]] = defaultdict(set)
        self.user_played_series_ids: dict[str, set[str]] = defaultdict(set)
        for uname, plist in snapshot.get("user_played", {}).items():
            for it in plist:
                if it.get("type") == "Movie" and it.get("id"):
                    self.user_played_movie_ids[uname].add(it["id"])
                elif it.get("type") == "Episode" and it.get("series_id"):
                    self.user_played_series_ids[uname].add(it["series_id"])

        for m in snapshot.get("movies", []):
            m = dict(m)
            m["name"] = m["name"].replace("\u200b", "").strip()
            m["category"] = _categorize_path(m.get("path", ""), "Movie")
            self.movies_by_id[m["id"]] = m
            if m["name"]:
                self.movies_by_name[m["name"]].append(m)
                self.movies_by_norm[_norm(m["name"])].append(m)
            if m.get("original_title"):
                self.movies_by_norm[_norm(m["original_title"])].append(m)

        for s in snapshot.get("series", []):
            s = dict(s)
            s["name"] = s["name"].replace("\u200b", "").strip()
            s["category"] = _categorize_path(s.get("path", ""), "Series")
            self.series_by_id[s["id"]] = s
            if s["name"]:
                self.series_by_name[s["name"]].append(s)
                self.series_by_norm[_norm(s["name"])].append(s)
            if s.get("original_title"):
                self.series_by_norm[_norm(s["original_title"])].append(s)

        self.series_names_desc = sorted(self.series_by_name.keys(), key=len, reverse=True)
        self.episodes_by_id: dict[str, dict[str, Any]] = {}

        ep_secs_by_series: dict[str, list[float]] = defaultdict(list)
        for ep in snapshot.get("episodes", []):
            ep_id = str(ep.get("id") or "").strip()
            if ep_id:
                self.episodes_by_id[ep_id] = ep
            sid = ep.get("series_id") or ""
            if not sid:
                continue
            self.series_ep_count[sid] += 1
            ep_norm = _norm(ep.get("name") or "")
            if ep_norm:
                self.series_ep_names[sid].add(ep_norm)
            ticks = ep.get("runtime_ticks") or 0
            if ticks <= 0:
                continue
            sec = ticks / 10_000_000.0
            ep_secs_by_series[sid].append(sec)
            if ep_norm:
                self.ep_runtime_by_name[(sid, ep_norm)] = sec
            if ep.get("episode_num") is not None:
                if ep.get("season_num") is not None:
                    self.ep_runtime_by_se[(sid, int(ep["season_num"]), int(ep["episode_num"]))] = sec
                if ep.get("season_num") != 0:
                    self.ep_runtime_by_num.setdefault((sid, int(ep["episode_num"])), sec)

        for sid, secs in ep_secs_by_series.items():
            self.series_median_ep_sec[sid] = median(secs)

    def _pick_movie(self, candidates: list[dict[str, Any]], user: str) -> dict[str, Any]:
        if len(candidates) == 1:
            return candidates[0]
        played_ids = self.user_played_movie_ids.get(user, set())
        matched = [c for c in candidates if c["id"] in played_ids]
        pool = matched or candidates
        return max(
            pool,
            key=lambda c: (
                1 if c.get("has_poster") else 0,
                float(c.get("rating") or 0.0),
                int(c.get("year") or 0),
            ),
        )

    def _pick_series(self, candidates: list[dict[str, Any]], ep_part: str, user: str) -> dict[str, Any]:
        if len(candidates) == 1:
            return candidates[0]
        # 1. Exact episode title match (e.g. 凡人修仙传 动画 "慕兰之战28" vs 真人剧 "第1集", or 4.10 "S0, Ep1 - 集名")
        ep_clean = _EP_SEASON_PREFIX_RE.sub("", ep_part).strip() if ep_part else ""
        ep_norm = _norm(ep_clean or ep_part) if ep_part else ""
        if ep_norm:
            ep_matched = [c for c in candidates if ep_norm in self.series_ep_names.get(c["id"], set())]
            if len(ep_matched) == 1:
                return ep_matched[0]
            if ep_matched:
                candidates = ep_matched
        # 2. Check user's played series IDs
        played_sids = self.user_played_series_ids.get(user, set())
        u_matched = [c for c in candidates if c["id"] in played_sids]
        if len(u_matched) == 1:
            return u_matched[0]
        if u_matched:
            candidates = u_matched
        # 3. Prefer series with actual episodes, poster, and higher rating
        return max(
            candidates,
            key=lambda c: (
                self.series_ep_count.get(c["id"], 0),
                1 if c.get("has_poster") else 0,
                float(c.get("rating") or 0.0),
            ),
        )

    def resolve_title(self, raw_title: str, user: str = "", item_id: str = "") -> dict[str, Any]:
        """Resolve an ActivityLog entry (preferring Emby 4.9/4.10+ ItemId, falling back to title)."""
        iid = clean_emby_item_id(item_id)
        if iid:
            if iid in self.movies_by_id:
                m = self.movies_by_id[iid]
                rt = (m.get("runtime_ticks") or 0) / 10_000_000.0
                return {
                    "kind": "Movie",
                    "work_key": f"movie:{m['id']}",
                    "item_id": m["id"],
                    "title": m["name"],
                    "episode_label": "",
                    "runtime_sec": rt if rt > 0 else 6600.0,
                    "meta": m,
                    "matched": True,
                }
            if iid in self.episodes_by_id:
                ep = self.episodes_by_id[iid]
                sid = str(ep.get("series_id") or "")
                series_item = self.series_by_id.get(sid)
                if series_item is not None:
                    ep_ticks = ep.get("runtime_ticks") or 0
                    ep_name = str(ep.get("name") or "").strip()
                    rt = (ep_ticks / 10_000_000.0) if ep_ticks > 0 else self._lookup_ep_runtime(sid, ep_name)
                    s_num = ep.get("season_num")
                    e_num = ep.get("episode_num")
                    if ep_name:
                        ep_lbl = ep_name
                    elif e_num is not None and s_num is not None:
                        ep_lbl = f"S{s_num}E{e_num}"
                    elif e_num is not None:
                        ep_lbl = f"第{e_num}集"
                    else:
                        ep_lbl = ""
                    return {
                        "kind": "Series",
                        "work_key": f"series:{sid}",
                        "item_id": sid,
                        "title": series_item["name"],
                        "episode_label": ep_lbl,
                        "runtime_sec": rt,
                        "meta": series_item,
                        "matched": True,
                    }
            if iid in self.series_by_id:
                series_item = self.series_by_id[iid]
                sid = series_item["id"]
                return {
                    "kind": "Series",
                    "work_key": f"series:{sid}",
                    "item_id": sid,
                    "title": series_item["name"],
                    "episode_label": "",
                    "runtime_sec": self.series_median_ep_sec.get(sid, 2400.0),
                    "meta": series_item,
                    "matched": True,
                }

        t = raw_title.replace("\u200b", "").strip()

        # 1. Exact movie match
        if t in self.movies_by_name:
            m = self._pick_movie(self.movies_by_name[t], user)
            rt = (m.get("runtime_ticks") or 0) / 10_000_000.0
            return {
                "kind": "Movie",
                "work_key": f"movie:{m['id']}",
                "item_id": m["id"],
                "title": m["name"],
                "episode_label": "",
                "runtime_sec": rt if rt > 0 else 6600.0,
                "meta": m,
                "matched": True,
            }

        # 2. Series - Episode split
        series_cands: list[dict[str, Any]] = []
        ep_part = ""
        if " - " in t:
            prefix, rest = t.split(" - ", 1)
            series_cands = self._find_series_candidates(prefix)
            if series_cands:
                ep_part = rest.strip()
            else:
                for sn in self.series_names_desc:
                    if t.startswith(sn + " - "):
                        series_cands = self.series_by_name[sn]
                        ep_part = t[len(sn) + 3 :].strip()
                        break

        if not series_cands:
            nm = _norm(t)
            if nm in self.movies_by_norm:
                m = self._pick_movie(self.movies_by_norm[nm], user)
                rt = (m.get("runtime_ticks") or 0) / 10_000_000.0
                return {
                    "kind": "Movie",
                    "work_key": f"movie:{m['id']}",
                    "item_id": m["id"],
                    "title": m["name"],
                    "episode_label": "",
                    "runtime_sec": rt if rt > 0 else 6600.0,
                    "meta": m,
                    "matched": True,
                }
            series_cands = self._find_series_candidates(t)

        if series_cands:
            series_item = self._pick_series(series_cands, ep_part, user)
            sid = series_item["id"]
            rt = self._lookup_ep_runtime(sid, ep_part)
            return {
                "kind": "Series",
                "work_key": f"series:{sid}",
                "item_id": sid,
                "title": series_item["name"],
                "episode_label": ep_part,
                "runtime_sec": rt,
                "meta": series_item,
                "matched": True,
            }

        # 3. Unmatched fallback (deleted/renamed item)
        if " - " in t:
            prefix, rest = t.split(" - ", 1)
            clean_series = prefix.strip().translate(_T2S)
            return {
                "kind": "Series",
                "work_key": f"unmatched_series:{_norm(clean_series)}",
                "item_id": "",
                "title": clean_series,
                "episode_label": rest.strip(),
                "runtime_sec": 2400.0,
                "meta": None,
                "matched": False,
            }

        clean_movie = t.translate(_T2S)
        return {
            "kind": "Movie",
            "work_key": f"unmatched_movie:{_norm(clean_movie)}",
            "item_id": "",
            "title": clean_movie,
            "episode_label": "",
            "runtime_sec": 6000.0,
            "meta": None,
            "matched": False,
        }

    def _find_series_candidates(self, name: str) -> list[dict[str, Any]]:
        s = name.replace("\u200b", "").strip()
        if s in self.series_by_name:
            return self.series_by_name[s]
        alias = TITLE_ALIASES.get(s) or TITLE_ALIASES.get(s.translate(_T2S))
        if alias and alias in self.series_by_name:
            return self.series_by_name[alias]
        ns = _norm(s)
        if ns in self.series_by_norm:
            return self.series_by_norm[ns]
        return []

    def _lookup_ep_runtime(self, series_id: str, ep_part: str) -> float:
        if ep_part:
            ep_clean = _EP_SEASON_PREFIX_RE.sub("", ep_part).strip()
            for cand in (ep_part, ep_clean):
                if cand:
                    rt = self.ep_runtime_by_name.get((series_id, _norm(cand)))
                    if rt and rt > 0:
                        return rt
            m_se = _EP_SEASON_PREFIX_RE.match(ep_part)
            if m_se:
                s_num, e_num = int(m_se.group(1)), int(m_se.group(2))
                rt_se = self.ep_runtime_by_se.get((series_id, s_num, e_num))
                if rt_se and rt_se > 0:
                    return rt_se
                # Do NOT map Season 0 specials to Season 1 Ep N
                if s_num != 0:
                    rt_n = self.ep_runtime_by_num.get((series_id, e_num))
                    if rt_n and rt_n > 0:
                        return rt_n
                return self.series_median_ep_sec.get(series_id, 2400.0)
            m = EP_NUM_RE.search(ep_part)
            if m:
                num_str = next((g for g in m.groups() if g), None)
                if num_str:
                    rt2 = self.ep_runtime_by_num.get((series_id, int(num_str)))
                    if rt2 and rt2 > 0:
                        return rt2
        return self.series_median_ep_sec.get(series_id, 2400.0)


def extract_sessions(
    snapshot: dict[str, Any], catalog: CatalogIndex
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Pair Emby 4.8/4.9/4.10/4.11+ playback start/stop events into accurate viewing sessions."""
    raw_events: list[tuple[datetime, str, str, str, str, str]] = []
    for row in snapshot.get("activity_logs", []):
        parsed = parse_playback_activity_entry(row)
        if parsed is None:
            continue
        user, dev, act, title = parsed
        dt = _parse_dt(row.get("date", ""))
        if dt is None:
            continue
        iid = clean_emby_item_id(row.get("item_id"))
        raw_events.append((dt, user, dev, act, title, iid))

    # Sort chronologically; on identical timestamps put Start before Stop
    raw_events.sort(key=lambda x: (x[0], 0 if x[3] == "开始" else 1))

    # Pair starts & stops with dual-key lookup (handles asymmetric item_id between start & stop)
    open_starts: dict[tuple[str, str, str], datetime] = {}
    last_closed: dict[tuple[str, str, str], dict[str, Any]] = {}
    sessions: list[dict[str, Any]] = []
    resolved_cache: dict[tuple[str, str, str], dict[str, Any]] = {}

    def get_resolved(user: str, title: str, item_id: str = "") -> dict[str, Any]:
        ck = (user, title, item_id)
        if ck not in resolved_cache:
            resolved_cache[ck] = catalog.resolve_title(title, user=user, item_id=item_id)
        return resolved_cache[ck]

    for dt, user, dev, act, title, item_id in raw_events:
        k_title = (user, dev, title)
        k_id = (user, dev, f"id:{item_id}") if item_id else None
        res = get_resolved(user, title, item_id)
        rt = res["runtime_sec"]
        cap_sec = min(max(rt * 1.15, 600.0), 4.5 * 3600.0)
        stale_limit = min(max(rt * 4.0, 6.0 * 3600.0), 16.0 * 3600.0)

        if act == "开始":
            open_starts[k_title] = dt
            if k_id is not None:
                open_starts[k_id] = dt
        else:
            st = None
            if k_id is not None and k_id in open_starts:
                st = open_starts.pop(k_id)
                if open_starts.get(k_title) == st:
                    open_starts.pop(k_title, None)
            elif k_title in open_starts:
                st = open_starts.pop(k_title)
                if k_id is not None and open_starts.get(k_id) == st:
                    open_starts.pop(k_id, None)

            if st is not None:
                raw_sec = max(0.0, (dt - st).total_seconds())
                if raw_sec > stale_limit:
                    continue
                eff_sec = min(raw_sec, cap_sec)
                sess = {
                    "user": user,
                    "device": dev,
                    "device_group": _classify_device_group(dev),
                    "raw_title": title,
                    "start": st,
                    "end": dt,
                    "raw_sec": raw_sec,
                    "duration_sec": eff_sec,
                    "year": st.year,
                    "month": st.month,
                    "date_str": st.strftime("%Y-%m-%d"),
                    "hour": st.hour,
                    "weekday": st.weekday(),  # 0=Mon .. 6=Sun
                    "resolved": res,
                }
                sessions.append(sess)
                last_closed[k_title] = sess
                if k_id is not None:
                    last_closed[k_id] = sess
            else:
                prev = (last_closed.get(k_id) if k_id is not None else None) or last_closed.get(k_title)
                if prev is not None:
                    gap = (dt - prev["end"]).total_seconds()
                    total_span = (dt - prev["start"]).total_seconds()
                    # Extend session if duplicate stop arrives within 30 min & within reasonable runtime
                    if 0 < gap <= 1800 and total_span <= min(max(rt * 1.25, 900.0), 3.5 * 3600.0):
                        prev["end"] = dt
                        prev["raw_sec"] = total_span
                        prev["duration_sec"] = min(total_span, cap_sec)

    # Keep effective viewing sessions (>= 30 seconds), strictly sorted by start time
    effective = sorted((s for s in sessions if s["duration_sec"] >= 30.0), key=lambda s: s["start"])

    earliest_dt = raw_events[0][0] if raw_events else None
    latest_dt = raw_events[-1][0] if raw_events else None
    meta = {
        "total_raw_events": len(raw_events),
        "total_paired_sessions": len(sessions),
        "total_effective_sessions": len(effective),
        "earliest_date": earliest_dt.strftime("%Y-%m-%d") if earliest_dt else "",
        "latest_date": latest_dt.strftime("%Y-%m-%d") if latest_dt else "",
    }
    return effective, meta


def _longest_streak(date_strs: set[str]) -> tuple[int, str, str]:
    if not date_strs:
        return 0, "", ""
    dates = sorted(date.fromisoformat(d) for d in date_strs)
    best_len = 1
    best_start = dates[0]
    best_end = dates[0]
    cur_len = 1
    cur_start = dates[0]
    for i in range(1, len(dates)):
        if (dates[i] - dates[i - 1]).days == 1:
            cur_len += 1
        else:
            if cur_len > best_len:
                best_len = cur_len
                best_start = cur_start
                best_end = dates[i - 1]
            cur_len = 1
            cur_start = dates[i]
    if cur_len > best_len:
        best_len = cur_len
        best_start = cur_start
        best_end = dates[-1]
    return best_len, best_start.isoformat(), best_end.isoformat()


def _build_persona(
    total_hours: float,
    movies_count: int,
    series_hours: float,
    movie_hours: float,
    night_share: float,
    weekend_share: float,
    top_category: str,
    active_days: int,
    longest_streak: int,
) -> tuple[str, str]:
    """Generate a grounded, plain-Chinese viewer persona title & 1-sentence summary."""
    if total_hours < 2:
        return "年度浅尝访客", "今年偶尔来片库转了转，轻度点播了几部感兴趣的作品。"

    series_ratio = series_hours / max(total_hours, 0.01)
    movie_ratio = movie_hours / max(total_hours, 0.01)

    if total_hours >= 250:
        title = "片库年度头号影迷"
    elif top_category in ("国产动画", "日本动漫") and series_ratio >= 0.55:
        title = "硬核追番主力"
    elif night_share >= 0.22:
        title = "深夜影院守夜人"
    elif movie_ratio >= 0.55 and movies_count >= 8:
        title = "大银幕电影派"
    elif series_ratio >= 0.80 and total_hours >= 50:
        title = "长剧沉浸马拉松选手"
    elif weekend_share >= 0.42:
        title = "周末片库常客"
    elif active_days >= 80:
        title = "每日片库打卡家"
    elif series_ratio >= 0.60:
        title = "稳健追剧达人"
    else:
        title = "多元观影探索者"

    parts = []
    if series_ratio >= 0.72:
        parts.append(f"今年把 {series_ratio * 100:.0f}% 的观影时间都交给了剧集")
    elif movie_ratio >= 0.55:
        parts.append(f"更偏爱电影节奏，电影时长占了 {movie_ratio * 100:.0f}%")
    else:
        parts.append("电影与剧集两手抓，观影口味相当均衡")

    if night_share >= 0.18:
        parts.append(f"凌晨 0 点到 5 点的深夜时段贡献了 {night_share * 100:.0f}% 的陪伴")
    elif longest_streak >= 7:
        parts.append(f"最长曾连续 {longest_streak} 天打开 Emby")
    elif weekend_share >= 0.38:
        parts.append("周末是你最放松的观影主力档")
    elif top_category:
        parts.append(f"最常流连于「{top_category}」分区")

    return title, "，".join(parts) + "。"


def _split_hourly_slices(start_dt: datetime, duration_sec: float) -> list[tuple[datetime, float]]:
    """Split [start_dt, start_dt + duration_sec] across hour boundaries so midnight-crossing sessions distribute accurately."""
    slices: list[tuple[datetime, float]] = []
    cur = start_dt
    rem = duration_sec
    while rem > 0.01:
        next_hour = cur.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        chunk = min(rem, (next_hour - cur).total_seconds())
        slices.append((cur, chunk))
        cur = cur + timedelta(seconds=chunk)
        rem -= chunk
    return slices


def _aggregate_scope(
    sessions_year: list[dict[str, Any]],
    sessions_prev: list[dict[str, Any]],
    year: int,
    prev_year: int,
    end_date_str: str,
    prev_log_start_md: str | None = None,
    is_global: bool = False,
    username: str = "",
    user_played_list: list[dict[str, Any]] | None = None,
    user_favorites_list: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    total_sec = sum(s["duration_sec"] for s in sessions_year)
    total_hours = round(total_sec / 3600.0, 1)
    session_count = len(sessions_year)

    # Monthly hours (1..12) with midnight/month-boundary splitting
    monthly_sec = [0.0] * 12
    monthly_sessions = [0] * 12
    monthly_users_sets: list[set[str]] = [set() for _ in range(12)]
    for s in sessions_year:
        touched_months: set[int] = set()
        for sl_dt, sl_sec in _split_hourly_slices(s["start"], s["duration_sec"]):
            if sl_dt.year == year:
                m_idx = sl_dt.month - 1
                monthly_sec[m_idx] += sl_sec
                touched_months.add(m_idx)
        if not touched_months:
            touched_months.add(s["month"] - 1)
        for m_idx in touched_months:
            monthly_sessions[m_idx] += 1
            monthly_users_sets[m_idx].add(s["user"])

    prev_monthly_sec = [0.0] * 12
    prev_monthly_sessions = [0] * 12
    prev_monthly_users_sets: list[set[str]] = [set() for _ in range(12)]
    for s in sessions_prev:
        touched_prev_months: set[int] = set()
        for sl_dt, sl_sec in _split_hourly_slices(s["start"], s["duration_sec"]):
            if sl_dt.year == prev_year:
                m_idx = sl_dt.month - 1
                prev_monthly_sec[m_idx] += sl_sec
                touched_prev_months.add(m_idx)
        if not touched_prev_months:
            touched_prev_months.add(s["month"] - 1)
        for m_idx in touched_prev_months:
            prev_monthly_sessions[m_idx] += 1
            prev_monthly_users_sets[m_idx].add(s["user"])

    # Exact day-for-day same-window comparison using server-wide prev-year log start date
    end_md = end_date_str[5:] if len(end_date_str) == 10 else ""
    yoy_window_label = ""
    cur_window_h = 0.0
    prev_window_h = 0.0
    yoy_hours_pct = None
    has_elapsed = bool(sessions_year) or (datetime.now(TZ_CN).date() >= date(year, 1, 1))
    if has_elapsed and prev_log_start_md and end_md and prev_log_start_md <= end_md:
        yoy_window_label = f"{prev_log_start_md} 至 {end_md}"
        cur_window_h = sum(
            s["duration_sec"] for s in sessions_year if prev_log_start_md <= s["date_str"][5:] <= end_md
        ) / 3600.0
        prev_window_h = sum(
            s["duration_sec"] for s in sessions_prev if prev_log_start_md <= s["date_str"][5:] <= end_md
        ) / 3600.0
        if prev_window_h >= 0.5:
            yoy_hours_pct = round((cur_window_h - prev_window_h) / prev_window_h * 100.0, 1)
    prev_total_hours = round(sum(prev_monthly_sec) / 3600.0, 1)

    # Daily calendar, hourly, weekday (accurate across midnight boundaries)
    daily_sec: dict[str, float] = defaultdict(float)
    daily_sessions: dict[str, int] = defaultdict(int)
    daily_work_sec: dict[str, Counter] = defaultdict(Counter)
    hourly_sec = [0.0] * 24
    weekday_sec = [0.0] * 7

    # Work-level aggregation
    works: dict[str, dict[str, Any]] = {}
    ep_sec_by_key: dict[tuple[str, str], float] = defaultdict(float)
    device_sec: Counter = Counter()
    device_group_sec: Counter = Counter()
    genre_sec: Counter = Counter()
    category_sec: Counter = Counter()
    decade_sec: Counter = Counter()
    rating_weighted_sum = 0.0
    rating_weight_total = 0.0
    movie_sec_total = 0.0
    series_sec_total = 0.0

    for s in sessions_year:
        sec = s["duration_sec"]
        dstr = s["date_str"]
        res = s["resolved"]
        wk = res["work_key"]
        meta = res["meta"]

        touched_days: set[str] = set()
        for sl_dt, sl_sec in _split_hourly_slices(s["start"], sec):
            if sl_dt.year == year:
                sl_dstr = sl_dt.strftime("%Y-%m-%d")
                daily_sec[sl_dstr] += sl_sec
                daily_work_sec[sl_dstr][res["title"]] += sl_sec
                hourly_sec[sl_dt.hour] += sl_sec
                weekday_sec[sl_dt.weekday()] += sl_sec
                touched_days.add(sl_dstr)
        if not touched_days:
            touched_days.add(dstr)
        for td in touched_days:
            daily_sessions[td] += 1
        device_sec[s["device"]] += sec
        device_group_sec[s["device_group"]] += sec

        if res["kind"] == "Movie":
            movie_sec_total += sec
        else:
            series_sec_total += sec
            ep_label = res["episode_label"] or s["raw_title"]
            ep_sec_by_key[(wk, ep_label)] += sec

        if wk not in works:
            works[wk] = {
                "work_key": wk,
                "item_id": res["item_id"],
                "kind": res["kind"],
                "title": res["title"],
                "year": meta.get("year") if meta else None,
                "rating": round(float(meta["rating"]), 1) if (meta and meta.get("rating")) else None,
                "genres": (meta.get("genres") or []) if meta else [],
                "category": (meta.get("category") or ("电影" if res["kind"] == "Movie" else "剧集")) if meta else ("电影" if res["kind"] == "Movie" else "剧集"),
                "people": (meta.get("people") or []) if meta else [],
                "runtime_sec": res["runtime_sec"],
                "total_sec": 0.0,
                "sessions": 0,
                "days": set(),
                "users": set(),
                "user_sec": defaultdict(float),
                "episodes": set(),
                "first_date": dstr,
                "last_date": dstr,
            }
        w = works[wk]
        w["total_sec"] += sec
        w["sessions"] += 1
        w["days"].add(dstr)
        w["users"].add(s["user"])
        w["user_sec"][s["user"]] += sec
        if res["kind"] == "Series":
            w["episodes"].add(res["episode_label"] or s["raw_title"])
        if dstr < w["first_date"]:
            w["first_date"] = dstr
        if dstr > w["last_date"]:
            w["last_date"] = dstr

        if meta:
            cat = meta.get("category") or ("电影" if res["kind"] == "Movie" else "剧集")
            category_sec[cat] += sec
            genres = meta.get("genres") or []
            if genres:
                per_g = sec / len(genres)
                for g in genres:
                    genre_sec[g] += per_g
            decade_sec[_decade_label(meta.get("year"))] += sec
            if meta.get("rating"):
                rating_weighted_sum += float(meta["rating"]) * sec
                rating_weight_total += sec
        else:
            category_sec["电影" if res["kind"] == "Movie" else "剧集"] += sec

    # Qualified works (avoid 40-second accidental clicks inflating movie/series counts)
    qual_movies = []
    qual_series = []
    for wk, w in works.items():
        if w["kind"] == "Movie":
            if w["total_sec"] >= 300.0 or (w["runtime_sec"] > 0 and w["total_sec"] >= w["runtime_sec"] * 0.25):
                qual_movies.append(w)
        else:
            if w["total_sec"] >= 180.0:
                qual_series.append(w)

    qual_episodes_count = sum(1 for (wk, ep), sec in ep_sec_by_key.items() if sec >= 120.0)

    # People rankings (weighted by hours across distinct works, with bonus for multiple works)
    director_stats: dict[str, dict[str, Any]] = {}
    actor_stats: dict[str, dict[str, Any]] = {}
    for w in qual_movies + qual_series:
        w_hrs = w["total_sec"] / 3600.0
        for p in w["people"]:
            pname = p["name"]
            bucket = director_stats if p["type"] == "Director" else actor_stats
            if pname not in bucket:
                bucket[pname] = {"name": pname, "works": set(), "hours": 0.0}
            bucket[pname]["works"].add(w["title"])
            bucket[pname]["hours"] += w_hrs

    def _top_people(bucket: dict[str, dict[str, Any]], limit: int) -> list[dict[str, Any]]:
        ranked = sorted(
            bucket.values(),
            key=lambda x: (len(x["works"]), x["hours"]),
            reverse=True,
        )[:limit]
        return [
            {
                "name": x["name"],
                "work_count": len(x["works"]),
                "hours": round(x["hours"], 1),
                "sample_works": sorted(x["works"])[:3],
            }
            for x in ranked
        ]

    # Active days & streaks
    active_days_set = set(daily_sec.keys())
    active_days = len(active_days_set)
    streak_len, streak_start, streak_end = _longest_streak(active_days_set)

    # Busiest day
    busiest_day = None
    if daily_sec:
        bd = max(daily_sec.items(), key=lambda x: x[1])
        top_w = daily_work_sec[bd[0]].most_common(1)[0][0] if daily_work_sec[bd[0]] else ""
        busiest_day = {
            "date": bd[0],
            "hours": round(bd[1] / 3600.0, 1),
            "sessions": daily_sessions[bd[0]],
            "top_title": top_w,
        }

    # Latest night watch (deepest moment in 00:00..04:59 for sessions >= 3 min, including midnight-crossing)
    late_candidates: list[tuple[int, float, datetime, dict[str, Any]]] = []
    for s in sessions_year:
        if s["duration_sec"] < 180.0:
            continue
        eff_end = s["start"] + timedelta(seconds=s["duration_sec"])
        for sl_dt, sl_sec in _split_hourly_slices(s["start"], s["duration_sec"]):
            if sl_dt.year == year and 0 <= sl_dt.hour <= 4 and sl_sec >= 60.0:
                # Use the latest active timestamp inside 00:00..04:59
                sl_end = min(eff_end, sl_dt.replace(minute=59, second=59, microsecond=0))
                minute_of_day = sl_end.hour * 60 + sl_end.minute
                late_candidates.append((minute_of_day, s["duration_sec"], sl_end, s))
    latest_night = None
    if late_candidates:
        _, _, pick_dt, pick = max(late_candidates, key=lambda x: (x[0], x[1]))
        latest_night = {
            "date": pick_dt.strftime("%Y-%m-%d"),
            "time": pick_dt.strftime("%H:%M"),
            "title": pick["resolved"]["title"],
            "episode": pick["resolved"]["episode_label"],
            "minutes": round(pick["duration_sec"] / 60.0),
            "user": pick["user"],
        }

    # First & last meaningful watch of the year
    meaningful = [s for s in sessions_year if s["duration_sec"] >= 180.0] or sessions_year
    first_watch = None
    last_watch = None
    if meaningful:
        fw = meaningful[0]
        lw = meaningful[-1]
        first_watch = {
            "date": fw["date_str"],
            "time": fw["start"].strftime("%H:%M"),
            "title": fw["resolved"]["title"],
            "episode": fw["resolved"]["episode_label"],
            "device": fw["device"],
        }
        last_watch = {
            "date": lw["date_str"],
            "time": lw["start"].strftime("%H:%M"),
            "title": lw["resolved"]["title"],
            "episode": lw["resolved"]["episode_label"],
            "device": lw["device"],
        }

    # Peak month
    peak_month_idx = max(range(12), key=lambda i: monthly_sec[i]) if total_sec > 0 else 0
    peak_month = {
        "month": peak_month_idx + 1,
        "hours": round(monthly_sec[peak_month_idx] / 3600.0, 1),
        "sessions": monthly_sessions[peak_month_idx],
    }

    # Time-of-day shares
    night_sec = sum(hourly_sec[h] for h in range(0, 5))
    prime_sec = sum(hourly_sec[h] for h in range(19, 24))
    weekend_sec = weekday_sec[5] + weekday_sec[6]
    night_share = night_sec / max(total_sec, 1.0)
    weekend_share = weekend_sec / max(total_sec, 1.0)
    peak_hour = max(range(24), key=lambda h: hourly_sec[h]) if total_sec > 0 else 21

    # Format top series & movies (use qualified unique_users for consistency)
    def _qual_user_count(w: dict[str, Any]) -> int:
        min_sec = 300.0 if w["kind"] == "Movie" else 180.0
        cnt = sum(1 for sec in w["user_sec"].values() if sec >= min_sec)
        return cnt or len(w["users"])

    def _qual_ep_count(wk: str) -> int:
        return sum(1 for (wkey, _ep), sec in ep_sec_by_key.items() if wkey == wk and sec >= 120.0)

    def _format_work(w: dict[str, Any]) -> dict[str, Any]:
        return {
            "item_id": w["item_id"],
            "title": w["title"],
            "kind": w["kind"],
            "year": w["year"],
            "rating": w["rating"],
            "genres": w["genres"][:3],
            "category": w["category"],
            "hours": round(w["total_sec"] / 3600.0, 1),
            "sessions": w["sessions"],
            "episodes_watched": _qual_ep_count(w["work_key"]) if w["kind"] == "Series" else 0,
            "days_watched": len(w["days"]),
            "unique_users": _qual_user_count(w),
            "first_date": w["first_date"],
            "last_date": w["last_date"],
        }

    top_series = [
        _format_work(w)
        for w in sorted(qual_series, key=lambda x: (x["total_sec"], _qual_user_count(x)), reverse=True)[:10]
    ]
    if is_global:
        top_movies = [
            _format_work(w)
            for w in sorted(qual_movies, key=lambda x: (_qual_user_count(x), x["total_sec"]), reverse=True)[:10]
        ]
    else:
        top_movies = [
            _format_work(w)
            for w in sorted(qual_movies, key=lambda x: (x["total_sec"], x["sessions"]), reverse=True)[:8]
        ]

    # Signature work (#1 by total hours overall)
    all_qual = sorted(qual_series + qual_movies, key=lambda x: x["total_sec"], reverse=True)
    signature_work = _format_work(all_qual[0]) if all_qual else None

    # Rewatch / most accompanied work (most distinct days)
    rewatch_work = None
    if all_qual:
        rw = max(all_qual, key=lambda x: (len(x["days"]), x["sessions"]))
        if len(rw["days"]) >= 2:
            rewatch_work = _format_work(rw)

    # Genres, categories, decades, devices
    def _dist(counter: Counter, limit: int) -> list[dict[str, Any]]:
        tot = sum(counter.values()) or 1.0
        return [
            {
                "name": k,
                "hours": round(v / 3600.0, 1),
                "pct": round(v / tot * 100.0, 1),
            }
            for k, v in counter.most_common(limit)
            if v >= 60.0
        ]

    categories_dist = _dist(category_sec, 10)
    top_cat = categories_dist[0]["name"] if categories_dist else ""
    persona_title, persona_summary = _build_persona(
        total_hours=total_hours,
        movies_count=len(qual_movies),
        series_hours=series_sec_total / 3600.0,
        movie_hours=movie_sec_total / 3600.0,
        night_share=night_share,
        weekend_share=weekend_share,
        top_category=top_cat,
        active_days=active_days,
        longest_streak=streak_len,
    )

    # Full calendar entries for heatmap (only non-zero days, frontend builds full Jan 1 .. end_date grid)
    calendar_days = {
        d: {
            "h": round(sec / 3600.0, 2),
            "s": daily_sessions[d],
            "t": daily_work_sec[d].most_common(1)[0][0] if daily_work_sec[d] else "",
        }
        for d, sec in sorted(daily_sec.items())
    }

    # UserData catalog summary (for personal reports — distinguishes real play vs all-time/manual mark)
    userdata_summary = None
    if not is_global and user_played_list is not None:
        played_movies_all = sum(1 for x in user_played_list if x["type"] == "Movie")
        played_eps_all = sum(1 for x in user_played_list if x["type"] == "Episode")
        played_series_all = len({x["series_id"] for x in user_played_list if x["type"] == "Episode" and x["series_id"]})
        # Count items with 2026 LastPlayedDate whose title didn't appear in 2026 real playback
        watched_titles_norm = {_norm(w["title"]) for w in works.values()}
        manual_2026_movies = 0
        manual_2026_series: set[str] = set()
        for x in user_played_list:
            lp_dt = _parse_dt(x.get("last_played") or "")
            if lp_dt and lp_dt.year == year:
                if x["type"] == "Movie" and _norm(x["name"]) not in watched_titles_norm:
                    manual_2026_movies += 1
                elif x["type"] == "Episode" and x["series_name"] and _norm(x["series_name"]) not in watched_titles_norm:
                    manual_2026_series.add(x["series_name"])
        userdata_summary = {
            "all_time_movies": played_movies_all,
            "all_time_series": played_series_all,
            "all_time_episodes": played_eps_all,
            "favorites_count": len(user_favorites_list or []),
            "manual_marked_2026_movies": manual_2026_movies,
            "manual_marked_2026_series": len(manual_2026_series),
        }

    return {
        "year": year,
        "prev_year": prev_year,
        "end_date": end_date_str,
        "total_hours": total_hours,
        "equivalent_days": round(total_hours / 24.0, 1),
        "session_count": session_count,
        "active_days": active_days,
        "longest_streak": {
            "days": streak_len,
            "start": streak_start,
            "end": streak_end,
        },
        "movies_count": len(qual_movies),
        "series_count": len(qual_series),
        "episodes_count": qual_episodes_count,
        "movie_hours": round(movie_sec_total / 3600.0, 1),
        "series_hours": round(series_sec_total / 3600.0, 1),
        "avg_session_minutes": round((total_sec / max(session_count, 1)) / 60.0, 1),
        "avg_rating": round(rating_weighted_sum / rating_weight_total, 2) if rating_weight_total > 0 else None,
        "peak_hour": peak_hour,
        "night_hours": round(night_sec / 3600.0, 1),
        "night_share_pct": round(night_share * 100.0, 1),
        "prime_share_pct": round(prime_sec / max(total_sec, 1.0) * 100.0, 1),
        "weekend_share_pct": round(weekend_share * 100.0, 1),
        "prev_year_total_hours": prev_total_hours,
        "yoy_window_label": yoy_window_label,
        "yoy_apr_dec_hours_pct": yoy_hours_pct,
        "cur_apr_dec_hours": round(cur_window_h, 1),
        "prev_apr_dec_hours": round(prev_window_h, 1),
        "monthly": [
            {
                "month": i + 1,
                "hours": round(monthly_sec[i] / 3600.0, 1),
                "sessions": monthly_sessions[i],
                "users": len(monthly_users_sets[i]),
                "prev_hours": round(prev_monthly_sec[i] / 3600.0, 1),
                "prev_sessions": prev_monthly_sessions[i],
                "prev_users": len(prev_monthly_users_sets[i]),
            }
            for i in range(12)
        ],
        "hourly_hours": [round(x / 3600.0, 2) for x in hourly_sec],
        "weekday_hours": [round(x / 3600.0, 1) for x in weekday_sec],
        "calendar_days": calendar_days,
        "busiest_day": busiest_day,
        "latest_night": latest_night,
        "first_watch": first_watch,
        "last_watch": last_watch,
        "peak_month": peak_month,
        "signature_work": signature_work,
        "rewatch_work": rewatch_work,
        "top_series": top_series,
        "top_movies": top_movies,
        "genres": _dist(genre_sec, 8),
        "categories": categories_dist,
        "decades": _dist(decade_sec, 6),
        "devices": _dist(device_sec, 12 if is_global else 6),
        "device_groups": _dist(device_group_sec, 5),
        "top_directors": _top_people(director_stats, 6),
        "top_actors": _top_people(actor_stats, 10),
        "persona": {
            "title": persona_title,
            "summary": persona_summary,
        },
        "userdata_summary": userdata_summary,
    }


def analyze_snapshot(
    snapshot: dict[str, Any],
    year: int = 2026,
    min_user_minutes: float = 5.0,
) -> dict[str, Any]:
    prev_year = year - 1
    catalog = CatalogIndex(snapshot)
    all_sessions, log_meta = extract_sessions(snapshot, catalog)

    sessions_cur = [s for s in all_sessions if s["year"] == year]
    sessions_prev = [s for s in all_sessions if s["year"] == prev_year]

    today_cn = datetime.now(TZ_CN).date()
    year_cap = max(date(year, 1, 1), min(today_cn, date(year, 12, 31))).isoformat()
    if sessions_cur:
        max_sl_date = max(
            (sl_dt.strftime("%Y-%m-%d") for s in sessions_cur for sl_dt, _ in _split_hourly_slices(s["start"], s["duration_sec"]) if sl_dt.year == year),
            default=year_cap,
        )
        end_date_str = min(max_sl_date, f"{year}-12-31")
    else:
        end_date_str = year_cap
    prev_log_start_md = min(s["date_str"][5:] for s in sessions_prev) if sessions_prev else None
    prev_log_earliest_date = min(s["date_str"] for s in sessions_prev) if sessions_prev else ""

    # Global stats
    global_stats = _aggregate_scope(
        sessions_year=sessions_cur,
        sessions_prev=sessions_prev,
        year=year,
        prev_year=prev_year,
        end_date_str=end_date_str,
        prev_log_start_md=prev_log_start_md,
        is_global=True,
    )
    global_stats["prev_log_earliest_date"] = prev_log_earliest_date

    # Multi-user shared consensus works (watched by >= 2 users)
    work_viewers: dict[str, dict[str, Any]] = {}
    for s in sessions_cur:
        res = s["resolved"]
        wk = res["work_key"]
        if wk not in work_viewers:
            work_viewers[wk] = {
                "item_id": res["item_id"],
                "title": res["title"],
                "kind": res["kind"],
                "year": res["meta"].get("year") if res["meta"] else None,
                "rating": round(float(res["meta"]["rating"]), 1) if (res["meta"] and res["meta"].get("rating")) else None,
                "category": (res["meta"].get("category") if res["meta"] else ("电影" if res["kind"] == "Movie" else "剧集")),
                "user_sec": defaultdict(float),
            }
        work_viewers[wk]["user_sec"][s["user"]] += s["duration_sec"]

    shared_works = []
    for wk, info in work_viewers.items():
        min_sec = 300.0 if info["kind"] == "Movie" else 180.0
        qual_users = [u for u, sec in info["user_sec"].items() if sec >= min_sec]
        if len(qual_users) >= 2:
            shared_works.append(
                {
                    "item_id": info["item_id"],
                    "title": info["title"],
                    "kind": info["kind"],
                    "year": info["year"],
                    "rating": info["rating"],
                    "category": info["category"],
                    "unique_users": len(qual_users),
                    "hours": round(sum(info["user_sec"].values()) / 3600.0, 1),
                }
            )
    shared_works.sort(key=lambda x: (x["unique_users"], x["hours"]), reverse=True)
    global_stats["shared_works"] = shared_works[:8]

    # Library stats & year additions (using aggregated work duration matching KPI thresholds)
    movies_total = len(snapshot.get("movies", []))
    series_total = len(snapshot.get("series", []))
    episodes_total = len(snapshot.get("episodes", []))

    def _created_in_year(item: dict[str, Any]) -> bool:
        dt = _parse_dt(item.get("date_created") or "")
        return bool(dt and dt.year == year)

    added_movies_cur = [m for m in snapshot.get("movies", []) if _created_in_year(m)]
    added_series_cur = [s for s in snapshot.get("series", []) if _created_in_year(s)]

    movie_total_sec: dict[str, float] = defaultdict(float)
    movie_rt_sec: dict[str, float] = {}
    series_total_sec: dict[str, float] = defaultdict(float)
    for s in sessions_cur:
        res = s["resolved"]
        iid = res["item_id"]
        if not iid:
            continue
        if res["kind"] == "Movie":
            movie_total_sec[iid] += s["duration_sec"]
            movie_rt_sec[iid] = res["runtime_sec"]
        else:
            series_total_sec[iid] += s["duration_sec"]

    watched_movie_ids = {
        iid
        for iid, sec in movie_total_sec.items()
        if sec >= 300.0 or (movie_rt_sec.get(iid, 0) > 0 and sec >= movie_rt_sec[iid] * 0.25)
    }
    watched_series_ids = {iid for iid, sec in series_total_sec.items() if sec >= 180.0}
    added_movies_watched = sum(1 for m in added_movies_cur if m["id"] in watched_movie_ids)
    added_series_watched = sum(1 for s in added_series_cur if s["id"] in watched_series_ids)

    global_stats["library"] = {
        "movies_total": movies_total,
        "series_total": series_total,
        "episodes_total": episodes_total,
        "movies_watched": len(watched_movie_ids),
        "series_watched": len(watched_series_ids),
        "movies_coverage_pct": round(len(watched_movie_ids) / max(movies_total, 1) * 100.0, 1),
        "series_coverage_pct": round(len(watched_series_ids) / max(series_total, 1) * 100.0, 1),
        "added_movies": len(added_movies_cur),
        "added_series": len(added_series_cur),
        "added_movies_watched": added_movies_watched,
        "added_series_watched": added_series_watched,
    }

    # Per-user analysis
    by_user_cur: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_user_prev: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for s in sessions_cur:
        by_user_cur[s["user"]].append(s)
    for s in sessions_prev:
        by_user_prev[s["user"]].append(s)

    user_meta_map = {u["name"]: u for u in snapshot.get("users", [])}
    user_played_map = snapshot.get("user_played", {})
    user_fav_map = snapshot.get("user_favorites", {})

    users_reports: dict[str, dict[str, Any]] = {}
    leaderboard: list[dict[str, Any]] = []

    for uname, u_sessions in sorted(
        by_user_cur.items(), key=lambda kv: sum(x["duration_sec"] for x in kv[1]), reverse=True
    ):
        total_min = sum(x["duration_sec"] for x in u_sessions) / 60.0
        if total_min < min_user_minutes:
            continue
        u_stats = _aggregate_scope(
            sessions_year=u_sessions,
            sessions_prev=by_user_prev.get(uname, []),
            year=year,
            prev_year=prev_year,
            end_date_str=end_date_str,
            prev_log_start_md=prev_log_start_md,
            is_global=False,
            username=uname,
            user_played_list=user_played_map.get(uname, []),
            user_favorites_list=user_fav_map.get(uname, []),
        )
        u_info = user_meta_map.get(uname, {})
        u_stats["username"] = uname
        u_stats["is_admin"] = bool(u_info.get("is_admin"))
        u_stats["server_name"] = snapshot["server"]["name"]
        users_reports[uname] = u_stats

        top_series_title = u_stats["top_series"][0]["title"] if u_stats["top_series"] else ""
        leaderboard.append(
            {
                "username": uname,
                "is_admin": bool(u_info.get("is_admin")),
                "hours": u_stats["total_hours"],
                "share_pct": round(u_stats["total_hours"] / max(global_stats["total_hours"], 0.1) * 100.0, 1),
                "sessions": u_stats["session_count"],
                "active_days": u_stats["active_days"],
                "longest_streak": u_stats["longest_streak"]["days"],
                "movies_count": u_stats["movies_count"],
                "series_count": u_stats["series_count"],
                "episodes_count": u_stats["episodes_count"],
                "night_hours": u_stats["night_hours"],
                "peak_hour": u_stats["peak_hour"],
                "top_work": u_stats["signature_work"]["title"] if u_stats["signature_work"] else "—",
                "top_series_title": top_series_title,
                "top_device": u_stats["devices"][0]["name"] if u_stats["devices"] else "—",
                "persona": u_stats["persona"]["title"],
                "busiest_day_hours": u_stats["busiest_day"]["hours"] if u_stats["busiest_day"] else 0.0,
                "busiest_day_date": u_stats["busiest_day"]["date"] if u_stats["busiest_day"] else "",
            }
        )

    # Global active user counts & server awards
    global_stats["active_users_total"] = len(by_user_cur)
    global_stats["report_users_count"] = len(users_reports)
    global_stats["deep_users_count"] = sum(1 for r in leaderboard if r["hours"] >= 10.0)
    global_stats["avg_hours_per_active_user"] = round(
        global_stats["total_hours"] / max(len(users_reports), 1), 1
    )
    global_stats["prev_active_users"] = len(by_user_prev)

    awards = []
    if leaderboard:
        top_h = leaderboard[0]
        if top_h["hours"] > 0:
            awards.append({
                "award": "年度总时长冠军",
                "user": top_h["username"],
                "metric": f"{top_h['hours']} 小时",
                "detail": f"占全服总时长的 {top_h['share_pct']}%，活跃 {top_h['active_days']} 天",
            })
        top_m = max(leaderboard, key=lambda x: (x["movies_count"], x["hours"]))
        if top_m["movies_count"] > 0:
            awards.append({
                "award": "年度电影达人",
                "user": top_m["username"],
                "metric": f"{top_m['movies_count']} 部电影",
                "detail": f"最常使用 {top_m['top_device']} 观影",
            })
        top_ep = max(leaderboard, key=lambda x: (x["episodes_count"], x["hours"]))
        if top_ep["episodes_count"] > 0:
            fav_s = f"，最爱《{top_ep['top_series_title']}》" if top_ep.get("top_series_title") else ""
            awards.append({
                "award": "年度追剧集数王",
                "user": top_ep["username"],
                "metric": f"{top_ep['episodes_count']} 集",
                "detail": f"跨越 {top_ep['series_count']} 部剧集{fav_s}",
            })
        top_night = max(leaderboard, key=lambda x: x["night_hours"])
        if top_night["night_hours"] > 0:
            awards.append({
                "award": "深夜影院守夜人",
                "user": top_night["username"],
                "metric": f"{top_night['night_hours']} 小时",
                "detail": "凌晨 0:00 至 5:00 累计观影时长全服第一",
            })
        top_streak = max(leaderboard, key=lambda x: x["longest_streak"])
        if top_streak["longest_streak"] > 0:
            awards.append({
                "award": "连续打卡之王",
                "user": top_streak["username"],
                "metric": f"连续 {top_streak['longest_streak']} 天",
                "detail": f"全年累计活跃 {top_streak['active_days']} 天",
            })
        top_day = max(leaderboard, key=lambda x: x["busiest_day_hours"])
        if top_day["busiest_day_hours"] > 0:
            awards.append({
                "award": "单日沉浸之最",
                "user": top_day["username"],
                "metric": f"{top_day['busiest_day_hours']} 小时",
                "detail": f"发生在 {top_day['busiest_day_date']}",
            })
    global_stats["awards"] = awards
    global_stats["leaderboard"] = leaderboard

    return {
        "generated_at": datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M"),
        "server_name": snapshot["server"]["name"],
        "server_version": snapshot["server"]["version"],
        "year": year,
        "prev_year": prev_year,
        "log_meta": log_meta,
        "global": global_stats,
        "users": users_reports,
    }
