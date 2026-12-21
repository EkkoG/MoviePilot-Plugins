"""Dedicated analyzer for Emby18 (18+ single-work library).

Models 18+-specific viewing behavior:
- Preview / browsing (< 2 min) vs locked-in deep viewing (>= 2 min)
- Session burst clustering (20-min gap = 1 viewing round / 回合)
- Decision metrics (browse-to-lock ratio, first-hit rate, single-session duration distribution)
- Actress (女优) rankings, studio (厂牌) rankings, rewatch gems (反复回味),
  separated version attributes (中字/无码/LTX) vs pure thematic XP genres,
  and curated BoxSet hit rates (镇库神作/剧情封神榜/实用度天花板/每日精选).
"""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any

from .collector import clean_emby_item_id, parse_playback_activity_entry

TZ_CN = timezone(timedelta(hours=8))

# Code extraction patterns (ordered from specific to general)
CODE_PATTERNS = [
    re.compile(r"\b(FC2(?:[\s\-_]?PPV)?[\s\-_]?\d{5,8})\b", re.I),
    re.compile(r"\b(\d{6}[\-_]\d{2,4})\b"),
    re.compile(r"\b(HEYZO[\-_]\d{3,5})\b", re.I),
    re.compile(r"\b(\d{2,3}[A-Z]{2,6}[\-_]\d{2,5})\b", re.I),
    re.compile(r"\b([A-Z][A-Z0-9]{1,5}[\-_][A-Z]?\d{2,5})\b", re.I),
]

PREFIX_TAG_RE = re.compile(r"^(?:\[[^\]]+\]\s*)+")

# Technical / non-thematic genres & tags to exclude from pure XP thematic chart
VERSION_NOISE_TAGS = {
    "中文字幕", "中字", "字幕", "无码", "無碼", "无码破解", "破解", "有码", "高清",
    "4K", "4k", "1080p", "2160p", "单体作品", "單體作品", "单人作品", "精选", "合集",
    "数字马赛克", "数位马赛克", "薄码", "薄马", "薄码破解", "薄马破解", "HD", "FHD",
    "LTX", "LTX中字", "国产", "日本", "AV", "JAV", "无码流出", "流出",
}

PREVIEW_MIN_SEC = 5.0
DEEP_MIN_SEC = 120.0  # >= 2 minutes counts as locked-in viewing
BURST_GAP_SEC = 20 * 60.0  # 20 minutes between stops & next start = same viewing round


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


def extract_code(text: str) -> str:
    if not text:
        return ""
    for pat in CODE_PATTERNS:
        m = pat.search(text)
        if m:
            code = m.group(1).upper().replace("_", "-").replace(" ", "-")
            code = re.sub(r"-+", "-", code)
            return code
    return ""


def clean_display_title(raw_title: str, code: str) -> str:
    t = PREFIX_TAG_RE.sub("", (raw_title or "").strip()).strip()
    if code:
        # Remove leading code duplication from display subtitle
        t = re.sub(rf"^{re.escape(code)}(?:[\-_][A-Z]+)?\s*[:：\-—]?\s*", "", t, flags=re.I).strip()
    return t or raw_title.strip()


def detect_version_flags(raw_title: str, path: str, genres: list[str], tags: list[str]) -> list[str]:
    flags: list[str] = []
    combined = f"{raw_title} {path} {' '.join(genres)} {' '.join(tags)}"
    low = combined.lower()
    if "中字" in combined or "中文字幕" in combined or re.search(r"-(?:uc|c)(?:\.|/|$|\b)", low):
        flags.append("中文字幕")
    if "无码" in combined or "無碼" in combined or "破解" in combined or re.search(r"-(?:uc|u)(?:\.|/|$|\b)", low):
        flags.append("无码/破解")
    if "[ltx" in low or "/ltx" in low:
        flags.append("LTX精选")
    if "4k" in low or "2160p" in low:
        flags.append("4K高清")
    return flags


def _decade_label(year: int | None) -> str:
    if not year or year < 1990:
        return "早期经典"
    if year < 2015:
        return "2015年前"
    if year < 2020:
        return "2015–2019"
    if year < 2023:
        return "2020–2022"
    if year < 2025:
        return "2023–2024"
    return "2025–2026新作"


def _split_hourly_slices(start_dt: datetime, duration_sec: float) -> list[tuple[datetime, float]]:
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


class Catalog18Index:
    def __init__(self, snapshot: dict[str, Any]):
        self.by_id: dict[str, dict[str, Any]] = {}
        self.by_name: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.by_code: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.user_played_ids: dict[str, set[str]] = defaultdict(set)
        self.item_boxsets: dict[str, list[str]] = defaultdict(list)

        for bname, id_list in (snapshot.get("boxsets") or {}).items():
            for iid in id_list:
                self.item_boxsets[iid].append(bname)

        for uname, plist in (snapshot.get("user_played") or {}).items():
            for it in plist:
                if it.get("id"):
                    self.user_played_ids[uname].add(it["id"])

        for m in snapshot.get("movies", []):
            m = dict(m)
            code = extract_code(m.get("name", "")) or extract_code(m.get("path", ""))
            m["code"] = code
            m["boxsets"] = self.item_boxsets.get(m["id"], [])
            self.by_id[m["id"]] = m
            if m["name"]:
                self.by_name[m["name"]].append(m)
            if code:
                self.by_code[code].append(m)

    def _pick(self, cands: list[dict[str, Any]], user: str, raw_title: str) -> dict[str, Any]:
        if len(cands) == 1:
            return cands[0]
        played = self.user_played_ids.get(user, set())
        u_hit = [c for c in cands if c["id"] in played]
        pool = u_hit or cands
        want_ltx = "[ltx" in raw_title.lower()
        return max(
            pool,
            key=lambda c: (
                1 if (want_ltx and "[ltx" in c["name"].lower()) else 0,
                1 if c.get("actresses") else 0,
                1 if c.get("has_thumb") else 0,
                len(c.get("genres") or []),
                float(c.get("rating") or 0.0),
            ),
        )

    def resolve(self, raw_title: str, user: str = "", item_id: str = "") -> dict[str, Any]:
        t = (raw_title or "").strip()
        code = extract_code(t)
        matched_item = None

        iid = clean_emby_item_id(item_id)
        if iid and iid in self.by_id:
            matched_item = self.by_id[iid]
        elif t in self.by_name:
            matched_item = self._pick(self.by_name[t], user, t)
        elif code and code in self.by_code:
            matched_item = self._pick(self.by_code[code], user, t)

        if matched_item is not None:
            rt = (matched_item.get("runtime_ticks") or 0) / 10_000_000.0
            final_code = matched_item.get("code") or code
            vflags = detect_version_flags(
                t or matched_item["name"],
                matched_item.get("path", ""),
                matched_item.get("genres") or [],
                matched_item.get("tags") or [],
            )
            xp_tags = [
                g for g in (matched_item.get("genres") or []) + (matched_item.get("tags") or [])
                if g and g not in VERSION_NOISE_TAGS
            ]
            # Deduplicate preserving order
            xp_tags = list(dict.fromkeys(xp_tags))
            return {
                "work_key": f"code:{final_code}" if final_code else f"id:{matched_item['id']}",
                "item_id": matched_item["id"],
                "code": final_code,
                "raw_title": matched_item["name"],
                "clean_title": clean_display_title(matched_item["name"], final_code),
                "year": matched_item.get("year"),
                "rating": round(float(matched_item["rating"]), 1) if matched_item.get("rating") else None,
                "actresses": matched_item.get("actresses") or [],
                "studios": matched_item.get("studios") or [],
                "xp_tags": xp_tags,
                "version_flags": vflags,
                "boxsets": matched_item.get("boxsets") or [],
                "has_thumb": bool(matched_item.get("has_thumb")),
                "runtime_sec": rt if rt > 0 else 7200.0,
                "matched": True,
            }

        # Fallback for deleted / unmatched item
        vflags = detect_version_flags(t, "", [], [])
        return {
            "work_key": f"code:{code}" if code else f"raw:{t.lower()}",
            "item_id": "",
            "code": code,
            "raw_title": t,
            "clean_title": clean_display_title(t, code),
            "year": None,
            "rating": None,
            "actresses": [],
            "studios": [],
            "xp_tags": [],
            "version_flags": vflags,
            "boxsets": [],
            "has_thumb": False,
            "runtime_sec": 7200.0,
            "matched": False,
        }


def extract_sessions18(
    snapshot: dict[str, Any], catalog: Catalog18Index
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    raw_events: list[tuple[datetime, str, str, str, str, str]] = []
    for row in snapshot.get("activity_logs", []):
        parsed = parse_playback_activity_entry(row)
        if parsed is None:
            continue
        user, dev, act, title = parsed
        dt = _parse_dt(row.get("date", ""))
        if dt is None:
            continue
        # Normalize duplicate device name quirks like "iPhone iPhone"
        dev_clean = re.sub(r"^(\S+)\s+\1$", r"\1", dev)
        iid = clean_emby_item_id(row.get("item_id"))
        raw_events.append((dt, user, dev_clean, act, title, iid))

    raw_events.sort(key=lambda x: (x[0], 0 if x[3] == "开始" else 1))

    open_starts: dict[tuple[str, str, str], datetime] = {}
    last_closed: dict[tuple[str, str, str], dict[str, Any]] = {}
    sessions: list[dict[str, Any]] = []
    res_cache: dict[tuple[str, str, str], dict[str, Any]] = {}

    def get_res(user: str, title: str, item_id: str = "") -> dict[str, Any]:
        ck = (user, title, item_id)
        if ck not in res_cache:
            res_cache[ck] = catalog.resolve(title, user=user, item_id=item_id)
        return res_cache[ck]

    for dt, user, dev, act, title, item_id in raw_events:
        k_title = (user, dev, title)
        k_id = (user, dev, f"id:{item_id}") if item_id else None
        res = get_res(user, title, item_id)
        rt = res["runtime_sec"]
        cap_sec = min(max(rt * 1.1, 1800.0), 3.0 * 3600.0)
        stale_limit = min(max(rt * 3.0, 4.0 * 3600.0), 8.0 * 3600.0)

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
                    "raw_title": title,
                    "start": st,
                    "end": dt,
                    "duration_sec": eff_sec,
                    "is_deep": eff_sec >= DEEP_MIN_SEC,
                    "is_preview": PREVIEW_MIN_SEC <= eff_sec < DEEP_MIN_SEC,
                    "year": st.year,
                    "month": st.month,
                    "date_str": st.strftime("%Y-%m-%d"),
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
                    span = (dt - prev["start"]).total_seconds()
                    if 0 < gap <= 1200 and span <= cap_sec:
                        prev["end"] = dt
                        prev["duration_sec"] = min(span, cap_sec)
                        prev["is_deep"] = prev["duration_sec"] >= DEEP_MIN_SEC
                        prev["is_preview"] = PREVIEW_MIN_SEC <= prev["duration_sec"] < DEEP_MIN_SEC

    # Keep all sessions >= 5s (both previews and deep watches), sorted by start time
    kept = sorted((s for s in sessions if s["duration_sec"] >= PREVIEW_MIN_SEC), key=lambda s: s["start"])
    earliest = raw_events[0][0].strftime("%Y-%m-%d") if raw_events else ""
    latest = raw_events[-1][0].strftime("%Y-%m-%d") if raw_events else ""
    return kept, {
        "total_raw_events": len(raw_events),
        "total_paired": len(sessions),
        "earliest_date": earliest,
        "latest_date": latest,
    }


def _compute_bursts(sessions: list[dict[str, Any]]) -> dict[str, Any]:
    """Cluster each user's consecutive sessions (gap <= 20 min) into viewing rounds (回合)."""
    by_user: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for s in sessions:
        by_user[s["user"]].append(s)

    total_bursts = 0
    deep_bursts = 0
    first_hit_bursts = 0
    previews_before_lock: list[int] = []

    for _u, us in by_user.items():
        us_sorted = sorted(us, key=lambda x: x["start"])
        cur_burst: list[dict[str, Any]] = []
        burst_max_end: datetime | None = None
        bursts: list[list[dict[str, Any]]] = []
        for s in us_sorted:
            if not cur_burst:
                cur_burst = [s]
                burst_max_end = s["end"]
            else:
                assert burst_max_end is not None
                if (s["start"] - burst_max_end).total_seconds() <= BURST_GAP_SEC:
                    cur_burst.append(s)
                    if s["end"] > burst_max_end:
                        burst_max_end = s["end"]
                else:
                    bursts.append(cur_burst)
                    cur_burst = [s]
                    burst_max_end = s["end"]
        if cur_burst:
            bursts.append(cur_burst)

        for b in bursts:
            total_bursts += 1
            first_deep_idx = next((i for i, x in enumerate(b) if x["is_deep"]), None)
            if first_deep_idx is not None:
                deep_bursts += 1
                previews_before_lock.append(first_deep_idx)
                if first_deep_idx == 0:
                    first_hit_bursts += 1

    avg_previews_before_lock = (
        round(sum(previews_before_lock) / len(previews_before_lock), 1)
        if previews_before_lock
        else 0.0
    )
    first_hit_rate = round(first_hit_bursts / max(deep_bursts, 1) * 100.0, 1) if deep_bursts else 0.0
    return {
        "total_bursts": total_bursts,
        "deep_bursts": deep_bursts,
        "first_hit_rate_pct": first_hit_rate,
        "avg_previews_before_lock": avg_previews_before_lock,
    }


def _build_persona18(
    deep_hours: float,
    deep_count: int,
    first_hit_rate: float,
    avg_deep_min: float,
    night_share: float,
    sub_pct: float,
    uncensored_pct: float,
    top_actress: str,
) -> tuple[str, str]:
    if deep_count < 5:
        return "轻度巡库鉴赏家", "今年偶尔进入片库翻阅了几部精选作品，属于克制而随性的观影节奏。"
    if first_hit_rate >= 58 and deep_count >= 15:
        title = "精准直达型老司机"
    elif avg_deep_min >= 13.0:
        title = "沉浸式慢品鉴赏家"
    elif night_share >= 0.28:
        title = "深夜独处常客"
    elif uncensored_pct >= 35.0:
        title = "无码破解收藏派"
    elif first_hit_rate <= 32.0:
        title = "精挑细选严苛鉴片官"
    else:
        title = "稳健节奏老熟客"

    bits = [f"单次深度观影平均 {avg_deep_min:.1f} 分钟"]
    if first_hit_rate >= 50:
        bits.append(f"挑片果断，一击命中率达 {first_hit_rate:.0f}%")
    else:
        bits.append("习惯先试看几部再锁定最合胃口的正片")
    if top_actress:
        bits.append(f"年度头号本命是 {top_actress}")
    elif sub_pct >= 70:
        bits.append(f"中文字幕作品占比高达 {sub_pct:.0f}%")
    return title, "，".join(bits) + "。"


def _aggregate_scope18(
    sessions_year: list[dict[str, Any]],
    sessions_prev: list[dict[str, Any]],
    year: int,
    prev_year: int,
    end_date_str: str,
    prev_log_start_md: str | None = None,
    is_global: bool = False,
    user_played_list: list[dict[str, Any]] | None = None,
    user_fav_list: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    deep_cur = [s for s in sessions_year if s["is_deep"]]
    preview_cur = [s for s in sessions_year if s["is_preview"]]
    deep_prev = [s for s in sessions_prev if s["is_deep"]]

    # Strict deep-only core for viewing metrics so deep KPIs & charts stay 100% consistent
    core = deep_cur
    total_deep_sec = sum(s["duration_sec"] for s in deep_cur)
    total_all_sec = sum(s["duration_sec"] for s in sessions_year)
    deep_hours = round(total_deep_sec / 3600.0, 1)

    # Burst / round analytics (computed on ALL >=5s sessions so browsing funnel is accurate)
    bursts = _compute_bursts(sessions_year)
    try:
        elapsed_days = max(1, (date.fromisoformat(end_date_str) - date(year, 1, 1)).days + 1)
    except Exception:
        elapsed_days = 354
    bursts_per_week = round(bursts["deep_bursts"] / (elapsed_days / 7.0), 1)

    # Duration distribution for deep watches
    dur_mins = [s["duration_sec"] / 60.0 for s in deep_cur]
    avg_deep_min = round(sum(dur_mins) / len(dur_mins), 1) if dur_mins else 0.0
    median_deep_min = round(median(dur_mins), 1) if dur_mins else 0.0
    bucket_defs = [
        ("2–5 分钟", 2, 5),
        ("5–10 分钟", 5, 10),
        ("10–15 分钟", 10, 15),
        ("15–30 分钟", 15, 30),
        ("30 分钟+", 30, 9999),
    ]
    duration_buckets = []
    for label, lo, hi in bucket_defs:
        cnt = sum(1 for m in dur_mins if lo <= m < hi)
        pct = round(cnt / max(len(dur_mins), 1) * 100.0, 1) if dur_mins else 0.0
        duration_buckets.append({"label": label, "count": cnt, "pct": pct})

    # Monthly (deep hours) with midnight/month splitting
    monthly_sec = [0.0] * 12
    monthly_deep = [0] * 12
    prev_monthly_sec = [0.0] * 12
    prev_monthly_deep = [0] * 12
    for s in deep_cur:
        monthly_deep[s["month"] - 1] += 1
        for sl_dt, sl_sec in _split_hourly_slices(s["start"], s["duration_sec"]):
            if sl_dt.year == year:
                monthly_sec[sl_dt.month - 1] += sl_sec
    for s in deep_prev:
        prev_monthly_deep[s["month"] - 1] += 1
        for sl_dt, sl_sec in _split_hourly_slices(s["start"], s["duration_sec"]):
            if sl_dt.year == prev_year:
                prev_monthly_sec[sl_dt.month - 1] += sl_sec

    end_md = end_date_str[5:] if len(end_date_str) == 10 else ""
    yoy_window_label = ""
    cur_win_h = 0.0
    prev_win_h = 0.0
    yoy_pct = None
    if prev_log_start_md and end_md and prev_log_start_md <= end_md:
        yoy_window_label = f"{prev_log_start_md} 至 {end_md}"
        cur_win_h = sum(s["duration_sec"] for s in deep_cur if prev_log_start_md <= s["date_str"][5:] <= end_md) / 3600.0
        prev_win_h = sum(s["duration_sec"] for s in deep_prev if prev_log_start_md <= s["date_str"][5:] <= end_md) / 3600.0
        if prev_win_h >= 0.3:
            yoy_pct = round((cur_win_h - prev_win_h) / prev_win_h * 100.0, 1)
    prev_total_hours = round(sum(prev_monthly_sec) / 3600.0, 1)

    # Calendar, hourly, weekday (deep sessions)
    daily_sec: dict[str, float] = defaultdict(float)
    daily_deep_cnt: dict[str, int] = defaultdict(int)
    daily_work_sec: dict[str, Counter] = defaultdict(Counter)
    hourly_sec = [0.0] * 24
    weekday_sec = [0.0] * 7
    device_sec: Counter = Counter()

    works: dict[str, dict[str, Any]] = {}
    actress_stats: dict[str, dict[str, Any]] = {}
    studio_sec: Counter = Counter()
    studio_works: dict[str, set[str]] = defaultdict(set)
    xp_sec: Counter = Counter()
    decade_sec: Counter = Counter()
    version_deep_cnt: Counter = Counter()
    boxset_works: dict[str, set[str]] = defaultdict(set)
    rating_sum = 0.0
    rating_wt = 0.0

    for s in core:
        sec = s["duration_sec"]
        dstr = s["date_str"]
        res = s["resolved"]
        wk = res["work_key"]

        touched_days: set[str] = set()
        disp_label = res["code"] or res["clean_title"][:18]
        for sl_dt, sl_sec in _split_hourly_slices(s["start"], sec):
            if sl_dt.year == year:
                sl_d = sl_dt.strftime("%Y-%m-%d")
                daily_sec[sl_d] += sl_sec
                daily_work_sec[sl_d][disp_label] += sl_sec
                hourly_sec[sl_dt.hour] += sl_sec
                weekday_sec[sl_dt.weekday()] += sl_sec
                touched_days.add(sl_d)
        if not touched_days:
            touched_days.add(dstr)
        for td in touched_days:
            daily_deep_cnt[td] += 1

        device_sec[s["device"]] += sec

        if wk not in works:
            works[wk] = {
                "work_key": wk,
                "item_id": res["item_id"],
                "code": res["code"],
                "clean_title": res["clean_title"],
                "year": res["year"],
                "rating": res["rating"],
                "actresses": res["actresses"],
                "studios": res["studios"],
                "xp_tags": res["xp_tags"],
                "version_flags": res["version_flags"],
                "boxsets": res["boxsets"],
                "has_thumb": res["has_thumb"],
                "total_sec": 0.0,
                "deep_sessions": 0,
                "days": set(),
                "users": set(),
                "first_date": dstr,
                "last_date": dstr,
            }
        else:
            w_existing = works[wk]
            # Upgrade metadata if earlier session was unmatched/deleted and later session matched catalog
            if not w_existing["item_id"] and res["item_id"]:
                w_existing["item_id"] = res["item_id"]
                w_existing["clean_title"] = res["clean_title"]
                w_existing["year"] = res["year"]
                w_existing["rating"] = res["rating"]
                w_existing["actresses"] = res["actresses"]
                w_existing["studios"] = res["studios"]
                w_existing["xp_tags"] = res["xp_tags"]
                w_existing["version_flags"] = res["version_flags"]
                w_existing["boxsets"] = res["boxsets"]
                w_existing["has_thumb"] = res["has_thumb"]
        w = works[wk]
        w["total_sec"] += sec
        w["deep_sessions"] += 1
        w["days"].add(dstr)
        w["users"].add(s["user"])
        if dstr < w["first_date"]:
            w["first_date"] = dstr
        if dstr > w["last_date"]:
            w["last_date"] = dstr

        for vf in res["version_flags"]:
            version_deep_cnt[vf] += 1
        for bs in res["boxsets"]:
            boxset_works[bs].add(wk)

        if res["actresses"]:
            per_a = sec / len(res["actresses"])
            for act_name in res["actresses"]:
                if act_name not in actress_stats:
                    actress_stats[act_name] = {
                        "name": act_name,
                        "sec": 0.0,
                        "sessions": 0,
                        "days": set(),
                        "works": {},  # wk -> sec
                    }
                ast = actress_stats[act_name]
                ast["sec"] += per_a
                ast["sessions"] += 1
                ast["days"].add(dstr)
                ast["works"][wk] = ast["works"].get(wk, 0.0) + sec

        if res["studios"]:
            per_st = sec / len(res["studios"])
            for st_name in res["studios"]:
                studio_sec[st_name] += per_st
                studio_works[st_name].add(wk)

        if res["xp_tags"]:
            per_xp = sec / len(res["xp_tags"])
            for tg in res["xp_tags"]:
                xp_sec[tg] += per_xp

        decade_sec[_decade_label(res["year"])] += sec
        if res["rating"]:
            rating_sum += float(res["rating"]) * sec
            rating_wt += sec

    # Filter out trivial < 30s midnight spillover slivers from calendar active_days
    active_daily_sec = {d: sec for d, sec in daily_sec.items() if sec >= 30.0}
    active_days_set = set(active_daily_sec.keys())
    active_days = len(active_days_set)
    streak_len, streak_start, streak_end = _longest_streak(active_days_set)

    busiest_day = None
    if active_daily_sec:
        bd = max(active_daily_sec.items(), key=lambda x: x[1])
        top_w = daily_work_sec[bd[0]].most_common(1)[0][0] if daily_work_sec[bd[0]] else ""
        busiest_day = {
            "date": bd[0],
            "minutes": max(1, round(bd[1] / 60.0)),
            "hours": round(bd[1] / 3600.0, 1),
            "sessions": max(1, daily_deep_cnt.get(bd[0], 0)),
            "top_code": top_w,
        }

    # Longest single session (endurance record)
    longest_single = None
    if core:
        ls = max(core, key=lambda x: x["duration_sec"])
        longest_single = {
            "minutes": round(ls["duration_sec"] / 60.0, 1),
            "date": ls["date_str"],
            "time": ls["start"].strftime("%H:%M"),
            "code": ls["resolved"]["code"] or ls["resolved"]["clean_title"][:16],
            "title": ls["resolved"]["clean_title"],
            "actresses": ls["resolved"]["actresses"][:2],
            "device": ls["device"],
            "user": ls["user"],
        }

    # Latest night watch (00:00..04:59 overlap)
    late_cands: list[tuple[int, float, datetime, dict[str, Any]]] = []
    for s in core:
        eff_end = s["start"] + timedelta(seconds=s["duration_sec"])
        for sl_dt, sl_sec in _split_hourly_slices(s["start"], s["duration_sec"]):
            if sl_dt.year == year and 0 <= sl_dt.hour <= 4 and sl_sec >= 60.0:
                sl_end = min(eff_end, sl_dt.replace(minute=59, second=59, microsecond=0))
                late_cands.append((sl_end.hour * 60 + sl_end.minute, s["duration_sec"], sl_end, s))
    latest_night = None
    if late_cands:
        _, _, pick_dt, pick = max(late_cands, key=lambda x: (x[0], x[1]))
        latest_night = {
            "date": pick_dt.strftime("%Y-%m-%d"),
            "time": pick_dt.strftime("%H:%M"),
            "code": pick["resolved"]["code"] or pick["resolved"]["clean_title"][:16],
            "title": pick["resolved"]["clean_title"],
            "minutes": round(pick["duration_sec"] / 60.0),
            "user": pick["user"],
        }

    first_watch = None
    last_watch = None
    if core:
        fw, lw = core[0], core[-1]
        first_watch = {
            "date": fw["date_str"],
            "time": fw["start"].strftime("%H:%M"),
            "code": fw["resolved"]["code"] or fw["resolved"]["clean_title"][:16],
            "title": fw["resolved"]["clean_title"],
            "device": fw["device"],
        }
        last_watch = {
            "date": lw["date_str"],
            "time": lw["start"].strftime("%H:%M"),
            "code": lw["resolved"]["code"] or lw["resolved"]["clean_title"][:16],
            "title": lw["resolved"]["clean_title"],
            "device": lw["device"],
        }

    peak_month_idx = max(range(12), key=lambda i: monthly_sec[i]) if total_deep_sec > 0 else 0
    peak_month = {"month": peak_month_idx + 1, "hours": round(monthly_sec[peak_month_idx] / 3600.0, 1)}

    tot_time = sum(hourly_sec) or 1.0
    night_sec = sum(hourly_sec[h] for h in range(0, 5))
    prime_sec = sum(hourly_sec[h] for h in range(19, 24))
    afternoon_sec = sum(hourly_sec[h] for h in range(12, 19))
    weekend_sec = weekday_sec[5] + weekday_sec[6]
    night_share = night_sec / tot_time
    weekend_share = weekend_sec / tot_time
    peak_hour = max(range(24), key=lambda h: hourly_sec[h]) if total_deep_sec > 0 else 22

    def _fmt_work(w: dict[str, Any]) -> dict[str, Any]:
        return {
            "item_id": w["item_id"],
            "has_thumb": w["has_thumb"],
            "code": w["code"] or "未编号",
            "title": w["clean_title"],
            "year": w["year"],
            "rating": w["rating"],
            "actresses": w["actresses"][:3],
            "studio": w["studios"][0] if w["studios"] else "",
            "version_flags": w["version_flags"][:3],
            "minutes": round(w["total_sec"] / 60.0),
            "hours": round(w["total_sec"] / 3600.0, 1),
            "deep_sessions": w["deep_sessions"],
            "days_watched": len(w["days"]),
            "unique_users": len(w["users"]),
            "first_date": w["first_date"],
            "last_date": w["last_date"],
        }

    all_works = list(works.values())
    top_works = [
        _fmt_work(w)
        for w in sorted(all_works, key=lambda x: (x["total_sec"], x["deep_sessions"]), reverse=True)[: (10 if is_global else 8)]
    ]
    rewatch_works = [
        _fmt_work(w)
        for w in sorted(
            (x for x in all_works if len(x["days"]) >= 2),
            key=lambda x: (len(x["days"]), x["deep_sessions"], x["total_sec"]),
            reverse=True,
        )[:8]
    ]

    # Top actresses & signature actress
    ranked_actresses = sorted(
        actress_stats.values(),
        key=lambda a: (a["sec"], len(a["works"]), a["sessions"]),
        reverse=True,
    )
    top_actresses = []
    for a in ranked_actresses[:12]:
        best_wk = max(a["works"].items(), key=lambda kv: kv[1])[0]
        bw = works.get(best_wk)
        sample_codes = [
            works[wk]["code"]
            for wk, _ in sorted(a["works"].items(), key=lambda kv: kv[1], reverse=True)
            if wk in works and works[wk]["code"]
        ][:3]
        top_actresses.append({
            "name": a["name"],
            "hours": round(a["sec"] / 3600.0, 1),
            "minutes": round(a["sec"] / 60.0),
            "works_count": len(a["works"]),
            "sessions": a["sessions"],
            "days": len(a["days"]),
            "sample_codes": sample_codes,
            "cover_item_id": bw["item_id"] if bw else "",
            "cover_has_thumb": bw["has_thumb"] if bw else False,
            "top_code": bw["code"] if bw else "",
        })
    signature_actress = top_actresses[0] if top_actresses else None

    def _dist(counter: Counter, limit: int, min_sec: float = 60.0) -> list[dict[str, Any]]:
        tot = sum(counter.values()) or 1.0
        rows = [
            {
                "name": k,
                "hours": round(v / 3600.0, 1),
                "minutes": max(1, round(v / 60.0)),
                "pct": round(v / tot * 100.0, 1),
            }
            for k, v in counter.most_common(limit)
            if v >= min_sec
        ]
        if not rows and counter:
            rows = [
                {
                    "name": k,
                    "hours": round(v / 3600.0, 1),
                    "minutes": max(1, round(v / 60.0)),
                    "pct": round(v / tot * 100.0, 1),
                }
                for k, v in counter.most_common(limit)
                if v > 0
            ]
        return rows

    top_studios = []
    tot_st = sum(studio_sec.values()) or 1.0
    for st_name, sec in studio_sec.most_common(8):
        if sec < 60.0:
            continue
        top_studios.append({
            "name": st_name,
            "hours": round(sec / 3600.0, 1),
            "minutes": round(sec / 60.0),
            "works_count": len(studio_works[st_name]),
            "pct": round(sec / tot_st * 100.0, 1),
        })

    # Version preference percentages (out of core sessions)
    n_core = max(len(core), 1)
    sub_pct = round(version_deep_cnt["中文字幕"] / n_core * 100.0, 1)
    uncensored_pct = round(version_deep_cnt["无码/破解"] / n_core * 100.0, 1)
    ltx_pct = round(version_deep_cnt["LTX精选"] / n_core * 100.0, 1)
    version_prefs = [
        {"name": "中文字幕", "count": version_deep_cnt["中文字幕"], "pct": sub_pct},
        {"name": "LTX 精选源", "count": version_deep_cnt["LTX精选"], "pct": ltx_pct},
        {"name": "无码 / 破解", "count": version_deep_cnt["无码/破解"], "pct": uncensored_pct},
    ]

    # BoxSet hit counts
    boxset_hits = [
        {"name": bname, "watched_count": len(wks)}
        for bname, wks in sorted(boxset_works.items(), key=lambda kv: len(kv[1]), reverse=True)
        if wks
    ]

    persona_title, persona_summary = _build_persona18(
        deep_hours=deep_hours,
        deep_count=len(deep_cur),
        first_hit_rate=bursts["first_hit_rate_pct"],
        avg_deep_min=avg_deep_min,
        night_share=night_share,
        sub_pct=sub_pct,
        uncensored_pct=uncensored_pct,
        top_actress=signature_actress["name"] if signature_actress else "",
    )

    calendar_days = {
        d: {
            "h": round(sec / 3600.0, 2),
            "m": max(1, round(sec / 60.0)),
            "s": max(1, daily_deep_cnt.get(d, 0)),
            "t": daily_work_sec[d].most_common(1)[0][0] if daily_work_sec[d] else "",
        }
        for d, sec in sorted(active_daily_sec.items())
    }

    userdata_summary = None
    if not is_global and user_played_list is not None:
        userdata_summary = {
            "all_time_played": len(user_played_list),
            "favorites_count": len(user_fav_list or []),
        }

    return {
        "year": year,
        "prev_year": prev_year,
        "end_date": end_date_str,
        "deep_hours": deep_hours,
        "total_all_hours": round(total_all_sec / 3600.0, 1),
        "deep_count": len(deep_cur),
        "preview_count": len(preview_cur),
        "total_opens": len(sessions_year),
        "unique_works_count": len(works),
        "active_days": active_days,
        "longest_streak": {"days": streak_len, "start": streak_start, "end": streak_end},
        "bursts": bursts,
        "bursts_per_week": bursts_per_week,
        "avg_deep_minutes": avg_deep_min,
        "median_deep_minutes": median_deep_min,
        "duration_buckets": duration_buckets,
        "avg_rating": round(rating_sum / rating_wt, 2) if rating_wt > 0 else None,
        "peak_hour": peak_hour,
        "night_hours": round(night_sec / 3600.0, 1),
        "night_share_pct": round(night_share * 100.0, 1),
        "prime_share_pct": round(prime_sec / tot_time * 100.0, 1),
        "afternoon_share_pct": round(afternoon_sec / tot_time * 100.0, 1),
        "weekend_share_pct": round(weekend_share * 100.0, 1),
        "prev_year_total_hours": prev_total_hours,
        "yoy_window_label": yoy_window_label,
        "yoy_pct": yoy_pct,
        "cur_window_hours": round(cur_win_h, 1),
        "prev_window_hours": round(prev_win_h, 1),
        "monthly": [
            {
                "month": i + 1,
                "hours": round(monthly_sec[i] / 3600.0, 1),
                "sessions": monthly_deep[i],
                "prev_hours": round(prev_monthly_sec[i] / 3600.0, 1),
                "prev_sessions": prev_monthly_deep[i],
            }
            for i in range(12)
        ],
        "hourly_hours": [round(x / 3600.0, 2) for x in hourly_sec],
        "weekday_hours": [round(x / 3600.0, 1) for x in weekday_sec],
        "calendar_days": calendar_days,
        "busiest_day": busiest_day,
        "longest_single": longest_single,
        "latest_night": latest_night,
        "first_watch": first_watch,
        "last_watch": last_watch,
        "peak_month": peak_month,
        "signature_actress": signature_actress,
        "top_actresses": top_actresses,
        "top_works": top_works,
        "rewatch_works": rewatch_works,
        "top_studios": top_studios,
        "xp_genres": _dist(xp_sec, 10, min_sec=15.0),
        "version_prefs": version_prefs,
        "boxset_hits": boxset_hits,
        "decades": _dist(decade_sec, 6),
        "devices": _dist(device_sec, 8),
        "persona": {"title": persona_title, "summary": persona_summary},
        "userdata_summary": userdata_summary,
    }


def analyze_emby18_snapshot(
    snapshot: dict[str, Any],
    year: int = 2026,
    min_user_minutes: float = 2.0,
) -> dict[str, Any]:
    prev_year = year - 1
    catalog = Catalog18Index(snapshot)
    all_sessions, log_meta = extract_sessions18(snapshot, catalog)

    sessions_cur = [s for s in all_sessions if s["year"] == year]
    sessions_prev = [s for s in all_sessions if s["year"] == prev_year]

    today_cn = datetime.now(TZ_CN).date()
    year_cap = min(today_cn, date(year, 12, 31)).isoformat()
    if sessions_cur:
        max_sl_date = max(
            (
                sl_dt.strftime("%Y-%m-%d")
                for s in sessions_cur
                if s["is_deep"]
                for sl_dt, sl_sec in _split_hourly_slices(s["start"], s["duration_sec"])
                if sl_dt.year == year and sl_sec >= 30.0
            ),
            default=max(s["date_str"] for s in sessions_cur),
        )
        end_date_str = min(max_sl_date, f"{year}-12-31")
    else:
        end_date_str = year_cap

    # Derive server-level prev-year log coverage start date from all logs
    earliest_all = log_meta.get("earliest_date") or ""
    if earliest_all and earliest_all[:4] < str(prev_year):
        prev_log_start_md = "01-01"
        prev_log_earliest_date = f"{prev_year}-01-01"
    elif sessions_prev:
        prev_log_earliest_date = min(s["date_str"] for s in sessions_prev)
        prev_log_start_md = prev_log_earliest_date[5:]
    else:
        prev_log_start_md = None
        prev_log_earliest_date = ""

    global_stats = _aggregate_scope18(
        sessions_year=sessions_cur,
        sessions_prev=sessions_prev,
        year=year,
        prev_year=prev_year,
        end_date_str=end_date_str,
        prev_log_start_md=prev_log_start_md,
        is_global=True,
    )
    global_stats["prev_log_earliest_date"] = prev_log_earliest_date

    # Library stats across 19,853 items
    movies_total = len(snapshot.get("movies", []))
    def _created_in_year(m: dict[str, Any]) -> bool:
        dt = _parse_dt(m.get("date_created") or "")
        return bool(dt and dt.year == year)
    added_cur = [m for m in snapshot.get("movies", []) if _created_in_year(m)]
    deep_ids = {s["resolved"]["item_id"] for s in sessions_cur if s["is_deep"] and s["resolved"]["item_id"]}
    browsed_ids = {s["resolved"]["item_id"] for s in sessions_cur if s["resolved"]["item_id"]}
    added_watched = sum(1 for m in added_cur if m["id"] in deep_ids)
    global_stats["library"] = {
        "movies_total": movies_total,
        "deep_watched_unique": len(deep_ids),
        "browsed_unique": len(browsed_ids),
        "deep_coverage_pct": round(len(deep_ids) / max(movies_total, 1) * 100.0, 2),
        "added_cur": len(added_cur),
        "added_watched": added_watched,
        "boxsets_total": {k: len(v) for k, v in (snapshot.get("boxsets") or {}).items()},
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
        by_user_cur.items(),
        key=lambda kv: sum(x["duration_sec"] for x in kv[1] if x["is_deep"]),
        reverse=True,
    ):
        deep_min = sum(x["duration_sec"] for x in u_sessions if x["is_deep"]) / 60.0
        if deep_min < min_user_minutes:
            continue
        u_stats = _aggregate_scope18(
            sessions_year=u_sessions,
            sessions_prev=by_user_prev.get(uname, []),
            year=year,
            prev_year=prev_year,
            end_date_str=end_date_str,
            prev_log_start_md=prev_log_start_md,
            is_global=False,
            user_played_list=user_played_map.get(uname, []),
            user_fav_list=user_fav_map.get(uname, []),
        )
        u_info = user_meta_map.get(uname, {})
        u_stats["username"] = uname
        u_stats["is_admin"] = bool(u_info.get("is_admin"))
        u_stats["server_name"] = snapshot["server"]["name"]
        users_reports[uname] = u_stats

        leaderboard.append({
            "username": uname,
            "is_admin": bool(u_info.get("is_admin")),
            "deep_hours": u_stats["deep_hours"],
            "share_pct": round(u_stats["deep_hours"] / max(global_stats["deep_hours"], 0.1) * 100.0, 1),
            "deep_count": u_stats["deep_count"],
            "preview_count": u_stats["preview_count"],
            "bursts": u_stats["bursts"]["deep_bursts"],
            "first_hit_rate_pct": u_stats["bursts"]["first_hit_rate_pct"],
            "avg_deep_minutes": u_stats["avg_deep_minutes"],
            "active_days": u_stats["active_days"],
            "unique_works": u_stats["unique_works_count"],
            "top_actress": u_stats["signature_actress"]["name"] if u_stats["signature_actress"] else "—",
            "top_studio": u_stats["top_studios"][0]["name"] if u_stats["top_studios"] else "—",
            "top_device": u_stats["devices"][0]["name"] if u_stats["devices"] else "—",
            "persona": u_stats["persona"]["title"],
        })

    # Multi-user overlap (shared works & shared actresses across >= 2 users on deep watches)
    work_users: dict[str, set[str]] = defaultdict(set)
    work_sec_map: Counter = Counter()
    work_info: dict[str, dict[str, Any]] = {}
    actress_users: dict[str, set[str]] = defaultdict(set)
    actress_sec_map: Counter = Counter()
    for s in sessions_cur:
        if not s["is_deep"]:
            continue
        res = s["resolved"]
        wk = res["work_key"]
        work_users[wk].add(s["user"])
        work_sec_map[wk] += s["duration_sec"]
        if wk not in work_info or (not work_info[wk]["item_id"] and res["item_id"]):
            work_info[wk] = res
        if res["actresses"]:
            per_a = s["duration_sec"] / len(res["actresses"])
            for a in res["actresses"]:
                actress_users[a].add(s["user"])
                actress_sec_map[a] += per_a

    shared_works = []
    for wk, uset in sorted(work_users.items(), key=lambda kv: (len(kv[1]), work_sec_map[kv[0]]), reverse=True):
        if len(uset) >= 2:
            info = work_info[wk]
            shared_works.append({
                "item_id": info["item_id"],
                "has_thumb": info["has_thumb"],
                "code": info["code"] or "未编号",
                "title": info["clean_title"],
                "actresses": info["actresses"][:2],
                "studio": info["studios"][0] if info["studios"] else "",
                "year": info["year"],
                "rating": info["rating"],
                "version_flags": info["version_flags"][:2],
                "minutes": round(work_sec_map[wk] / 60.0),
                "unique_users": len(uset),
            })
    shared_actresses = [
        {"name": a, "unique_users": len(uset), "hours": round(actress_sec_map[a] / 3600.0, 1)}
        for a, uset in sorted(actress_users.items(), key=lambda kv: (len(kv[1]), actress_sec_map[kv[0]]), reverse=True)
        if len(uset) >= 2
    ][:8]

    global_stats["active_users_count"] = len(users_reports)
    global_stats["leaderboard"] = leaderboard
    global_stats["shared_works"] = shared_works[:8]
    global_stats["shared_actresses"] = shared_actresses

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
