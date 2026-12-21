"""Strictly scoped read-only investigation tools for the LLM Annual Report Agent.

Privacy & Safety Invariants:
- When scope == "user", sessions, played marks, and favorites are filtered to `scope_user`
  at construction. Admin tools (`compare_users`, `get_library_health`, `get_concurrent_moments`)
  are NOT registered in user mode, making cross-user data access physically impossible.
- Every tool is strictly read-only and returns compact, grounded JSON facts.
- Also provides deterministic ground-truth resolvers so every LLM-chosen widget renders with
  100% verified data, dates, posters, and SVG coordinates.
"""

from __future__ import annotations

import hashlib
import random
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any

from .analyzer_main import _classify_device_group, _parse_dt
from .analyzer_18 import BURST_GAP_SEC, clean_display_title, extract_code

TZ_CN = timezone(timedelta(hours=8))

# Country / region English -> concise Chinese mapping for Main Emby geo voyage
REGION_ZH: dict[str, str] = {
    "United States of America": "美国",
    "United States": "美国",
    "USA": "美国",
    "China": "中国大陆",
    "Hong Kong": "中国香港",
    "Taiwan": "中国台湾",
    "Japan": "日本",
    "South Korea": "韩国",
    "Korea": "韩国",
    "United Kingdom": "英国",
    "UK": "英国",
    "France": "法国",
    "Germany": "德国",
    "Canada": "加拿大",
    "Italy": "意大利",
    "Spain": "西班牙",
    "Australia": "澳大利亚",
    "India": "印度",
    "Thailand": "泰国",
    "Russia": "俄罗斯",
    "Sweden": "瑞典",
    "Denmark": "丹麦",
    "Belgium": "比利时",
    "New Zealand": "新西兰",
    "Switzerland": "瑞士",
    "Mexico": "墨西哥",
    "Brazil": "巴西",
    "Ireland": "爱尔兰",
    "Netherlands": "荷兰",
    "Poland": "波兰",
    "Singapore": "新加坡",
    "Norway": "挪威",
    "Czech Republic": "捷克",
    "Austria": "奥地利",
    "Argentina": "阿根廷",
}


def _is_big_screen_device(device: str, device_group: str = "") -> bool:
    if device_group:
        return device_group == "电视 / 盒子"
    return _classify_device_group(device) == "电视 / 盒子"


def _fmt_delta_hours(hours: float) -> str:
    if hours < 1.0:
        return f"入库 {max(1, int(round(hours * 60)))} 分钟后即播"
    if hours < 48.0:
        return f"入库 {round(hours, 1)} 小时后即播"
    return f"入库 {int(round(hours / 24.0))} 天后首播"


class ReportToolbox:
    def __init__(
        self,
        *,
        kind: str,  # "main" or "emby18"
        scope: str,  # "user" or "global"
        scope_user: str | None,
        year: int,
        report: dict[str, Any],
        sessions_cur: list[dict[str, Any]],
        sessions_prev: list[dict[str, Any]],
        snapshot: dict[str, Any] | None = None,
    ):
        self.kind = kind
        self.scope = scope
        self.scope_user = scope_user if scope == "user" else None
        self.year = year
        self.prev_year = year - 1

        if scope == "user":
            if not scope_user or scope_user not in (report.get("users") or {}):
                raise ValueError(f"Unknown scope_user: {scope_user}")
            self._scope_data: dict[str, Any] = report["users"][scope_user]
            self._sessions_cur = [s for s in sessions_cur if s["user"] == scope_user]
            self._sessions_prev = [s for s in sessions_prev if s["user"] == scope_user]
            self._global_data: dict[str, Any] | None = None
        else:
            self._scope_data = report["global"]
            self._sessions_cur = list(sessions_cur)
            self._sessions_prev = list(sessions_prev)
            self._global_data = report["global"]

        self._server_name = report.get("server_name") or ("Emby18" if kind == "emby18" else "Emby")
        self._work_lookup = self._build_work_lookup()

        # Shared read-only catalog metadata + strictly user-scoped UserData
        self._items_by_id: dict[str, dict[str, Any]] = {}
        self._series_ep_total: Counter = Counter()
        self._boxset_by_item: dict[str, list[str]] = defaultdict(list)
        self._boxsets_raw: dict[str, list[str]] = {}
        self._user_played_scoped: list[dict[str, Any]] = []
        self._user_favorites_scoped: list[dict[str, Any]] = []

        if isinstance(snapshot, dict):
            for m in snapshot.get("movies") or []:
                if m.get("id"):
                    self._items_by_id[str(m["id"])] = m
            for sr in snapshot.get("series") or []:
                if sr.get("id"):
                    self._items_by_id[str(sr["id"])] = sr
            for ep in snapshot.get("episodes") or []:
                sid = str(ep.get("series_id") or "")
                if sid:
                    self._series_ep_total[sid] += 1
            bsets = snapshot.get("boxsets")
            if isinstance(bsets, dict):
                self._boxsets_raw = bsets
                for bname, ids in bsets.items():
                    for iid in ids or []:
                        self._boxset_by_item[str(iid)].append(bname)
            if scope == "user" and scope_user:
                self._user_played_scoped = list((snapshot.get("user_played") or {}).get(scope_user) or [])
                self._user_favorites_scoped = list((snapshot.get("user_favorites") or {}).get(scope_user) or [])

    def _build_work_lookup(self) -> dict[str, dict[str, Any]]:
        """Map exact title / code (and upper/lower normalized variants) -> formatted work dict."""
        lookup: dict[str, dict[str, Any]] = {}
        buckets = (
            ("top_series", "top_movies", "shared_works")
            if self.kind == "main"
            else ("rewatch_works", "top_works", "shared_works")
        )
        for b in buckets:
            for w in self._scope_data.get(b) or []:
                for key in (w.get("title"), w.get("code")):
                    if key:
                        lookup.setdefault(key, w)
                        lookup.setdefault(key.strip().lower(), w)
        sig = self._scope_data.get("signature_work")
        if sig and sig.get("title"):
            lookup.setdefault(sig["title"], sig)
            lookup.setdefault(sig["title"].strip().lower(), sig)
        return lookup

    def _session_label(self, s: dict[str, Any]) -> str:
        res = s["resolved"]
        if self.kind == "emby18":
            return res.get("code") or res.get("clean_title", "")[:24]
        return res.get("title", "")

    def _session_brief(self, s: dict[str, Any]) -> dict[str, Any]:
        res = s["resolved"]
        base: dict[str, Any] = {
            "date": s["date_str"],
            "time": s["start"].strftime("%H:%M"),
            "minutes": round(s["duration_sec"] / 60.0, 1),
            "device": s["device"],
        }
        if self.scope == "global":
            base["user"] = s["user"]
        if self.kind == "emby18":
            base["code"] = res.get("code") or "未编号"
            base["title"] = (res.get("clean_title") or "")[:36]
            base["actresses"] = (res.get("actresses") or [])[:2]
            base["mode"] = "深看" if s.get("is_deep") else "试看"
        else:
            base["title"] = res.get("title") or ""
            base["kind"] = res.get("kind") or ""
            if res.get("episode_label"):
                base["episode"] = res["episode_label"][:28]
        return base

    def tool_schemas(self) -> list[dict[str, Any]]:
        schemas: list[dict[str, Any]] = [
            {
                "type": "function",
                "name": "get_overview",
                "description": "获取当前报告对象的年度核心概览（总时长、活跃天数、月度走势、时段占比、代表作/本命女优、18+挑片回合漏斗等）。",
                "parameters": {"type": "object", "properties": {}, "required": []},
            },
            {
                "type": "function",
                "name": "search_sessions",
                "description": "按月份、小时区间、片名/番号关键词或最小时长筛选真实播放记录，用于深挖峰值月份、深夜观影或长片马拉松细节。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "month": {"type": "integer", "description": "可选，1-12 指定月份"},
                        "hour_min": {"type": "integer", "description": "可选，0-23 起始小时（含）"},
                        "hour_max": {"type": "integer", "description": "可选，0-23 结束小时（含）"},
                        "keyword": {"type": "string", "description": "可选，按片名/番号/演员模糊过滤"},
                        "min_minutes": {"type": "number", "description": "可选，最低单次时长（分钟）"},
                        "sort_by": {"type": "string", "enum": ["duration", "date_asc", "date_desc"], "description": "排序方式，默认 duration"},
                        "limit": {"type": "integer", "description": "最多返回条数（1-25，默认 12）"},
                    },
                    "required": [],
                },
            },
            {
                "type": "function",
                "name": "get_day_diary",
                "description": "查询某一天的完整逐条观影日记（按时间顺序列出当天每一次播放、时间、时长、作品与设备），可用于撰写具体日期故事或渲染日记时间轴组件。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "date_str": {"type": "string", "description": "日期，格式 YYYY-MM-DD"},
                        "limit": {"type": "integer", "description": "可选，最多返回条数（默认 40，上限 60）"},
                    },
                    "required": ["date_str"],
                },
            },
            {
                "type": "function",
                "name": "get_work_timeline",
                "description": "追踪某部电影、剧集或番号全年完整的观看轨迹（开看日、收官日、跨越天数、最长断更间隔、月度分布、常用设备与演员）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "作品名或番号，例如 凡人修仙传 或 IPX-580"},
                    },
                    "required": ["query"],
                },
            },
            {
                "type": "function",
                "name": "get_taste_breakdown",
                "description": "按指定维度拉取详细排行数据（主库支持 genres/categories/actors/directors/decades/devices/top_series/top_movies；18+支持 actresses/studios/xp_genres/version_prefs/boxsets/rewatches/top_works/decades/devices）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "dimension": {"type": "string", "description": "要查询的维度名称"},
                    },
                    "required": ["dimension"],
                },
            },
            {
                "type": "function",
                "name": "compare_with_prev_year",
                "description": "对比去年与今年的观看变化：同口径同比增幅、两年都在看的跨年老熟人作品/女优、以及今年新入坑的代表作。",
                "parameters": {"type": "object", "properties": {}, "required": []},
            },
            {
                "type": "function",
                "name": "get_freshness_archaeology",
                "description": "挖出全年最烫手的「NAS 抢鲜」（刚入库几小时就被播）与最深的「硬盘考古」（沉睡最久唤醒或出品年代最早的老片），可配套渲染 freshness_archaeology 积木。",
                "parameters": {"type": "object", "properties": {}, "required": []},
            },
            {
                "type": "function",
                "name": "get_device_personas",
                "description": "拆解「双屏人格分账单」（大屏端 vs 小屏/桌面端消费反差及跨设备无缝接力；单设备用户自动切换为工作日夜 vs 周末白天分账），可配套渲染 device_receipts 积木。",
                "parameters": {"type": "object", "properties": {}, "required": []},
            },
            {
                "type": "function",
                "name": "get_behavior_forensics",
                "description": "行为黑匣子取证：18+ 挖全年最纠结的挑片兜圈轨迹与「嘴上常点 vs 身体诚实」标签；主库挖只标已看未放清单、收藏吃灰清单与慢热真香剧，可配套渲染 behavior_forensics 积木。",
                "parameters": {"type": "object", "properties": {}, "required": []},
            },
            {
                "type": "function",
                "name": "get_constellation_insights",
                "description": "银幕缘分星图：主库挖「跨片年度熟脸」演员/导演与制片地「云游航线」；18+ 挖「梦幻共演连线」与「厂牌依赖 vs 单女优带飞」归因，可配套渲染 constellation_map 积木。",
                "parameters": {"type": "object", "properties": {}, "required": []},
            },
            {
                "type": "function",
                "name": "get_next_year_prescription",
                "description": "生成明年待看处方签：主库抓追到一半的未完悬案剧与吃灰收藏；18+ 抓试看过却未深看的精选遗珠与本命女优在库未拆封库存，可配套渲染 next_prescription 积木。",
                "parameters": {"type": "object", "properties": {}, "required": []},
            },
        ]

        if self.scope == "user" and self.kind == "main" and self._scope_data.get("mp_profile"):
            schemas.append({
                "type": "function",
                "name": "get_user_mp_profile",
                "description": "仅个人视角可用：获取当前成员在 MoviePilot 中的点片下单/豆瓣想看兑现率、嘴上想看却鸽了的片单、选片带货力（带动其他成员观影小时数）、片库蹭车比例与微信/TG 找片足迹，可配套渲染 mp_user_closure 积木。",
                "parameters": {"type": "object", "properties": {}, "required": []},
            })

        if self.scope == "global":
            schemas.extend([
                {
                    "type": "function",
                    "name": "compare_users",
                    "description": "仅管理员可用：对比全服活跃成员数据、年度奖项归属、taste_twins（灵魂拍档）、taste_opposites（口味两极）及多人同看交集。",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "sort_by": {"type": "string", "description": "可选排序字段，如 hours / active_days / movies_count / deep_hours"},
                        },
                        "required": [],
                    },
                },
                {
                    "type": "function",
                    "name": "get_library_health",
                    "description": "仅管理员可用：查看全库资产总量、本年覆盖率、本年新入库转化率及分区热度对比。",
                    "parameters": {"type": "object", "properties": {}, "required": []},
                },
            ])
            if self.kind == "main":
                schemas.append({
                    "type": "function",
                    "name": "get_concurrent_moments",
                    "description": "仅主库管理员可用：找出全年同时在线人数最高的「多厅并行夜」甘特排片表，以及全服最长跨用户无缝接力亮灯纪录，可配套渲染 concurrent_gantt 积木。",
                    "parameters": {"type": "object", "properties": {}, "required": []},
                })
            if self._global_data and self._global_data.get("mp_ops"):
                schemas.append({
                    "type": "function",
                    "name": "get_mp_pipeline_insights",
                    "description": "仅 MoviePilot 管理员全局可用：获取 MoviePilot 本年度自动整理/下载/完结订阅战绩、总搬运体积（TB/GB）、PT 站点全年上传与保种成长战报、全服点片供需与带货榜、微信/TG 催片与智能体互动以及入库消化率，可配套渲染 mp_ops_pipeline 积木。",
                    "parameters": {"type": "object", "properties": {}, "required": []},
                })
        return schemas

    def call_tool(self, name: str, arguments: dict[str, Any] | None) -> dict[str, Any]:
        args = arguments if isinstance(arguments, dict) else {}

        def _opt_int(val: Any) -> int | None:
            if val is None or val == "":
                return None
            try:
                return int(val)
            except (TypeError, ValueError):
                return None

        def _opt_float(val: Any) -> float | None:
            if val is None or val == "":
                return None
            try:
                return float(val)
            except (TypeError, ValueError):
                return None

        if name == "get_overview":
            return self.get_overview()
        if name == "search_sessions":
            return self.search_sessions(
                month=_opt_int(args.get("month")),
                hour_min=_opt_int(args.get("hour_min")),
                hour_max=_opt_int(args.get("hour_max")),
                keyword=str(args.get("keyword") or "") or None,
                min_minutes=_opt_float(args.get("min_minutes")),
                sort_by=str(args.get("sort_by") or "duration"),
                limit=_opt_int(args.get("limit")) or 12,
            )
        if name == "get_day_diary":
            return self.get_day_diary(
                str(args.get("date_str") or ""),
                limit=_opt_int(args.get("limit")) or 40,
            )
        if name == "get_work_timeline":
            return self.get_work_timeline(str(args.get("query") or ""))
        if name == "get_taste_breakdown":
            return self.get_taste_breakdown(str(args.get("dimension") or ""))
        if name == "compare_with_prev_year":
            return self.compare_with_prev_year()
        if name == "get_freshness_archaeology":
            return self.get_freshness_archaeology()
        if name == "get_device_personas":
            return self.get_device_personas()
        if name == "get_behavior_forensics":
            return self.get_behavior_forensics()
        if name == "get_constellation_insights":
            return self.get_constellation_insights()
        if name == "get_next_year_prescription":
            return self.get_next_year_prescription()
        if self.scope == "user" and self.kind == "main" and name == "get_user_mp_profile":
            return self.get_user_mp_profile()
        if self.scope == "global" and name == "compare_users":
            return self.compare_users(str(args.get("sort_by") or ""))
        if self.scope == "global" and name == "get_library_health":
            return self.get_library_health()
        if self.scope == "global" and self.kind == "main" and name == "get_concurrent_moments":
            return self.get_concurrent_moments()
        if self.scope == "global" and name == "get_mp_pipeline_insights":
            return self.get_mp_pipeline_insights()
        return {"error": f"Unknown or disallowed tool: {name}"}

    # --- Existing Tool Implementations ---

    def get_overview(self) -> dict[str, Any]:
        d = self._scope_data
        monthly_active = [f"{m['month']}月:{m['hours']}h" for m in (d.get("monthly") or []) if m.get("hours", 0) > 0]
        if self.kind == "main":
            return {
                "server_name": self._server_name,
                "scope": self.scope,
                "username": self.scope_user,
                "year": self.year,
                "end_date": d["end_date"],
                "total_hours": d["total_hours"],
                "equivalent_days": d["equivalent_days"],
                "session_count": d["session_count"],
                "active_days": d["active_days"],
                "longest_streak": d["longest_streak"],
                "movies_count": d["movies_count"],
                "series_count": d["series_count"],
                "episodes_count": d["episodes_count"],
                "movie_hours": d["movie_hours"],
                "series_hours": d["series_hours"],
                "avg_session_minutes": d["avg_session_minutes"],
                "avg_rating": d["avg_rating"],
                "peak_hour": d["peak_hour"],
                "night_hours": d["night_hours"],
                "night_share_pct": d["night_share_pct"],
                "prime_share_pct": d["prime_share_pct"],
                "weekend_share_pct": d["weekend_share_pct"],
                "peak_month": d["peak_month"],
                "monthly_active": monthly_active,
                "yoy_window": d.get("yoy_window_label"),
                "yoy_pct": d.get("yoy_apr_dec_hours_pct"),
                "signature_work": d.get("signature_work"),
                "busiest_day": d.get("busiest_day"),
                "latest_night": (
                    {k: d["latest_night"][k] for k in ("date", "time", "title", "minutes")}
                    if d.get("latest_night") else None
                ),
                "first_watch": d.get("first_watch"),
                "last_watch": d.get("last_watch"),
            }
        return {
            "server_name": self._server_name,
            "scope": self.scope,
            "username": self.scope_user,
            "year": self.year,
            "end_date": d["end_date"],
            "deep_hours": d["deep_hours"],
            "deep_count": d["deep_count"],
            "preview_count": d["preview_count"],
            "unique_works_count": d["unique_works_count"],
            "active_days": d["active_days"],
            "longest_streak": d["longest_streak"],
            "bursts": d["bursts"],
            "bursts_per_week": d["bursts_per_week"],
            "avg_deep_minutes": d["avg_deep_minutes"],
            "median_deep_minutes": d["median_deep_minutes"],
            "duration_buckets": d["duration_buckets"],
            "peak_hour": d["peak_hour"],
            "night_share_pct": d["night_share_pct"],
            "prime_share_pct": d["prime_share_pct"],
            "afternoon_share_pct": d["afternoon_share_pct"],
            "weekend_share_pct": d["weekend_share_pct"],
            "peak_month": d["peak_month"],
            "monthly_active": monthly_active,
            "yoy_window": d.get("yoy_window_label"),
            "yoy_pct": d.get("yoy_pct"),
            "signature_actress": d.get("signature_actress"),
            "busiest_day": d.get("busiest_day"),
            "longest_single": (
                {k: d["longest_single"][k] for k in ("minutes", "date", "time", "code", "actresses")}
                if d.get("longest_single") else None
            ),
            "latest_night": (
                {k: d["latest_night"][k] for k in ("date", "time", "code", "minutes")}
                if d.get("latest_night") else None
            ),
            "first_watch": d.get("first_watch"),
            "last_watch": d.get("last_watch"),
        }

    def search_sessions(
        self,
        month: int | None = None,
        hour_min: int | None = None,
        hour_max: int | None = None,
        keyword: str | None = None,
        min_minutes: float | None = None,
        sort_by: str = "duration",
        limit: int = 12,
        **_extra: Any,
    ) -> dict[str, Any]:
        lim = max(1, min(int(limit or 12), 25))
        kw = (keyword or "").strip().lower()
        pool = []
        for s in self._sessions_cur:
            if self.kind == "emby18" and not s.get("is_deep") and (min_minutes is None or min_minutes >= 2):
                continue
            if month is not None and s["month"] != int(month):
                continue
            hr = s["start"].hour
            if hour_min is not None and hour_max is not None and int(hour_min) > int(hour_max):
                # Support midnight wrap-around ranges like 22..4
                if not (hr >= int(hour_min) or hr <= int(hour_max)):
                    continue
            else:
                if hour_min is not None and hr < int(hour_min):
                    continue
                if hour_max is not None and hr > int(hour_max):
                    continue
            mins = s["duration_sec"] / 60.0
            if min_minutes is not None and mins < float(min_minutes):
                continue
            if kw:
                res = s["resolved"]
                hay = " ".join([
                    str(res.get("title") or ""),
                    str(res.get("code") or ""),
                    str(res.get("clean_title") or ""),
                    " ".join(res.get("actresses") or []),
                    str(s.get("device") or ""),
                ]).lower()
                if kw not in hay:
                    continue
            pool.append(s)

        if sort_by == "date_asc":
            pool.sort(key=lambda x: x["start"])
        elif sort_by == "date_desc":
            pool.sort(key=lambda x: x["start"], reverse=True)
        else:
            pool.sort(key=lambda x: x["duration_sec"], reverse=True)

        total_min = round(sum(x["duration_sec"] for x in pool) / 60.0, 1)
        by_work = Counter(self._session_label(x) for x in pool).most_common(5)
        return {
            "matched_count": len(pool),
            "total_minutes": total_min,
            "top_titles": [{"title": k, "count": v} for k, v in by_work],
            "items": [self._session_brief(x) for x in pool[:lim]],
        }

    def get_day_diary(self, date_str: str, limit: int = 40) -> dict[str, Any]:
        ds = (date_str or "").strip()
        lim = max(5, min(int(limit or 40), 60))
        day_sessions = [s for s in self._sessions_cur if s["date_str"] == ds]
        if self.kind == "emby18":
            deep_only = [s for s in day_sessions if s.get("is_deep")]
            day_sessions = deep_only or day_sessions
        day_sessions.sort(key=lambda x: x["start"])
        if not day_sessions:
            return {"date": ds, "found": False, "entries": []}
        total_min = round(sum(x["duration_sec"] for x in day_sessions) / 60.0, 1)
        return {
            "date": ds,
            "found": True,
            "total_minutes": total_min,
            "session_count": len(day_sessions),
            "truncated": len(day_sessions) > lim,
            "entries": [self._session_brief(x) for x in day_sessions[:lim]],
        }

    def get_work_timeline(self, query: str) -> dict[str, Any]:
        q = (query or "").strip().lower()
        if not q:
            return {"found": False}
        exact: list[dict[str, Any]] = []
        fuzzy_by_title: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for s in self._sessions_cur:
            if self.kind == "emby18" and not s.get("is_deep"):
                continue
            res = s["resolved"]
            primary = (res.get("code") if self.kind == "emby18" else res.get("title")) or ""
            if primary.strip().lower() == q:
                exact.append(s)
            else:
                hay = f"{res.get('title') or ''} {res.get('code') or ''} {res.get('clean_title') or ''}".lower()
                if q in hay:
                    fuzzy_by_title[primary or self._session_label(s)].append(s)

        other_titles: list[str] = []
        if exact:
            matched = exact
        elif fuzzy_by_title:
            ranked = sorted(
                fuzzy_by_title.items(),
                key=lambda kv: sum(x["duration_sec"] for x in kv[1]),
                reverse=True,
            )
            matched = ranked[0][1]
            other_titles = [t for t, _ in ranked[1:5]]
        else:
            return {"query": query, "found": False}
        matched.sort(key=lambda x: x["start"])
        dates = sorted({x["date_str"] for x in matched})
        max_gap = 0
        if len(dates) >= 2:
            d_objs = [date.fromisoformat(d) for d in dates]
            max_gap = max((d_objs[i] - d_objs[i - 1]).days for i in range(1, len(d_objs)))
        monthly = Counter(x["month"] for x in matched)
        devices = Counter(x["device"] for x in matched).most_common(3)
        first_res = matched[0]["resolved"]
        out: dict[str, Any] = {
            "found": True,
            "title": (first_res.get("code") or self._session_label(matched[0])) if self.kind == "emby18" else first_res.get("title"),
            "total_minutes": round(sum(x["duration_sec"] for x in matched) / 60.0, 1),
            "sessions": len(matched),
            "active_days": len(dates),
            "first_date": dates[0],
            "last_date": dates[-1],
            "max_gap_days": max_gap,
            "monthly_sessions": {f"{m}月": c for m, c in sorted(monthly.items())},
            "devices": [d for d, _ in devices],
            "sample_dates": list(dict.fromkeys(dates[:6] + (dates[-3:] if len(dates) > 6 else []))),
        }
        if other_titles:
            out["other_matched_titles"] = other_titles
        if self.kind == "emby18":
            out["actresses"] = first_res.get("actresses") or []
            out["studios"] = first_res.get("studios") or []
        else:
            eps = list(dict.fromkeys(x["resolved"].get("episode_label") for x in matched if x["resolved"].get("episode_label")))
            out["episodes_sample"] = eps[:6]
            out["unique_episodes"] = len(eps)
        return out

    def get_taste_breakdown(self, dimension: str) -> dict[str, Any]:
        dim = (dimension or "").strip().lower()
        d = self._scope_data
        mapping = {
            "genres": d.get("genres"),
            "categories": d.get("categories"),
            "actors": d.get("top_actors"),
            "directors": d.get("top_directors"),
            "actresses": d.get("top_actresses"),
            "studios": d.get("top_studios"),
            "xp_genres": d.get("xp_genres"),
            "version_prefs": d.get("version_prefs"),
            "boxsets": d.get("boxset_hits"),
            "rewatches": d.get("rewatch_works"),
            "decades": d.get("decades"),
            "devices": d.get("devices"),
            "top_series": d.get("top_series"),
            "top_movies": d.get("top_movies"),
            "top_works": d.get("top_works"),
        }
        if dim not in mapping or mapping[dim] is None:
            return {"dimension": dim, "available": [k for k, v in mapping.items() if v]}
        return {"dimension": dim, "items": mapping[dim][:12]}

    def compare_with_prev_year(self) -> dict[str, Any]:
        d = self._scope_data
        cur_pool = [s for s in self._sessions_cur if (s.get("is_deep") if self.kind == "emby18" else True)]
        prev_pool = [s for s in self._sessions_prev if (s.get("is_deep") if self.kind == "emby18" else True)]

        cur_works: Counter = Counter()
        prev_works: Counter = Counter()
        for s in cur_pool:
            cur_works[self._session_label(s)] += s["duration_sec"] / 60.0
        for s in prev_pool:
            prev_works[self._session_label(s)] += s["duration_sec"] / 60.0

        returning = [
            {"name": k, "cur_min": round(cur_works[k], 1), "prev_min": round(prev_works[k], 1)}
            for k in (set(cur_works) & set(prev_works))
            if cur_works[k] >= 5 and prev_works[k] >= 5
        ]
        returning.sort(key=lambda x: x["cur_min"], reverse=True)
        new_in_cur = [
            {"name": k, "cur_min": round(v, 1)}
            for k, v in cur_works.most_common(12)
            if k not in prev_works and v >= 10
        ][:6]

        out: dict[str, Any] = {
            "year": self.year,
            "prev_year": self.prev_year,
            "yoy_window": d.get("yoy_window_label"),
            "yoy_pct": d.get("yoy_apr_dec_hours_pct") if self.kind == "main" else d.get("yoy_pct"),
            "cur_window_hours": d.get("cur_apr_dec_hours") if self.kind == "main" else d.get("cur_window_hours"),
            "prev_window_hours": d.get("prev_apr_dec_hours") if self.kind == "main" else d.get("prev_window_hours"),
            "prev_total_hours": d.get("prev_year_total_hours"),
            "returning_works": returning[:6],
            "new_favorites": new_in_cur,
        }
        if self.kind == "emby18":
            cur_a: Counter = Counter()
            prev_a: Counter = Counter()
            for s in cur_pool:
                for a in s["resolved"].get("actresses") or []:
                    cur_a[a] += s["duration_sec"] / 60.0
            for s in prev_pool:
                for a in s["resolved"].get("actresses") or []:
                    prev_a[a] += s["duration_sec"] / 60.0
            ret_a = [
                {"name": a, "cur_min": round(cur_a[a], 1), "prev_min": round(prev_a[a], 1)}
                for a in (set(cur_a) & set(prev_a))
                if cur_a[a] >= 5 and prev_a[a] >= 5
            ]
            ret_a.sort(key=lambda x: x["cur_min"], reverse=True)
            out["returning_actresses"] = ret_a[:6]
        return out

    # --- 6 NEW Creative Director Investigation Tools ---

    def get_freshness_archaeology(self) -> dict[str, Any]:
        """Tool #7: Shortest NAS ingest-to-play grab vs deepest dormant / oldest release archaeology."""
        pool = [s for s in self._sessions_cur if (s.get("is_deep") if self.kind == "emby18" else True)]
        if not pool:
            return {"has_data": False}

        prev_watched_wks = {
            (s["resolved"].get("work_key") or self._session_label(s))
            for s in self._sessions_prev
            if (s.get("is_deep") if self.kind == "emby18" else True)
        }

        first_play: dict[str, tuple[datetime, dict[str, Any]]] = {}
        for s in sorted(pool, key=lambda x: x["start"]):
            res = s["resolved"]
            wk = res.get("work_key") or self._session_label(s)
            if wk not in first_play:
                first_play[wk] = (s["start"], s)

        grab_records: list[dict[str, Any]] = []
        oldest_records: list[dict[str, Any]] = []
        age_weights: list[tuple[float, float]] = []

        for wk, (play_dt, s) in first_play.items():
            res = s["resolved"]
            iid = str(res.get("item_id") or "")
            meta_res = (res.get("meta") if self.kind == "main" else None) or {}
            cat = self._items_by_id.get(iid) or meta_res
            dc_raw = cat.get("date_created") or meta_res.get("date_created") or ""
            dc_dt = _parse_dt(dc_raw) if dc_raw else None
            rel_year = cat.get("year") or meta_res.get("year") or res.get("year")
            if isinstance(rel_year, str) and rel_year.isdigit():
                rel_year = int(rel_year)
            if not isinstance(rel_year, int) or rel_year < 1920 or rel_year > self.year:
                rel_year = None

            label = self._session_label(s)
            kind_zh = {"Movie": "电影", "Series": "剧集"}.get(str(res.get("kind") or ""), str(res.get("kind") or ""))
            sub = (
                " / ".join((res.get("actresses") or [])[:2])
                if self.kind == "emby18"
                else (meta_res.get("category") or cat.get("category") or kind_zh)
            )
            # Exclude works already watched in prev_year from "first-ever grab / dormant wake" metrics
            if dc_dt and play_dt >= dc_dt and wk not in prev_watched_wks:
                delta_h = (play_dt - dc_dt).total_seconds() / 3600.0
                grab_records.append({
                    "title": label,
                    "sub": sub,
                    "date_created": dc_dt.strftime("%Y-%m-%d"),
                    "first_watched": play_dt.strftime("%Y-%m-%d %H:%M"),
                    "delta_hours": round(delta_h, 1),
                    "delta_days": round(delta_h / 24.0, 1),
                    "delta_label": _fmt_delta_hours(delta_h),
                    "release_year": rel_year,
                })
            if rel_year is not None:
                age = max(0, self.year - rel_year)
                age_weights.append((float(age), 1.0))
                oldest_records.append({
                    "title": label,
                    "sub": sub,
                    "release_year": rel_year,
                    "age_years": age,
                    "first_watched": play_dt.strftime("%Y-%m-%d"),
                })

        grab_records.sort(key=lambda x: x["delta_hours"])
        oldest_records.sort(key=lambda x: (x["release_year"], x["first_watched"]))

        freshest = grab_records[0] if grab_records else None
        deepest_dormant = grab_records[-1] if len(grab_records) >= 2 else None
        if deepest_dormant and freshest and deepest_dormant["title"] == freshest["title"]:
            deepest_dormant = None
        oldest_work = oldest_records[0] if oldest_records else None
        fresh_7d = sum(1 for r in grab_records if r["delta_days"] <= 7.0)
        med_days = round(median([r["delta_days"] for r in grab_records]), 1) if grab_records else None
        avg_age = round(sum(a for a, _ in age_weights) / len(age_weights), 1) if age_weights else None

        return {
            "has_data": bool(freshest or oldest_work),
            "tracked_works": len(grab_records),
            "fresh_within_7d_count": fresh_7d,
            "median_grab_days": med_days,
            "avg_work_age_years": avg_age,
            "freshest_grab": freshest,
            "deepest_dormant": deepest_dormant,
            "oldest_work": oldest_work,
        }

    def get_device_personas(self) -> dict[str, Any]:
        """Tool #8: Big-screen vs mobile/desktop dual receipt + handoffs (or weekday-night vs weekend-day fallback)."""
        pool = [s for s in self._sessions_cur if (s.get("is_deep") if self.kind == "emby18" else True)]
        if len(pool) < 4:
            return {"has_data": False}

        big_s = [s for s in pool if _is_big_screen_device(s["device"], s.get("device_group", ""))]
        small_s = [s for s in pool if not _is_big_screen_device(s["device"], s.get("device_group", ""))]
        total_sec = sum(s["duration_sec"] for s in pool) or 1.0
        big_sec = sum(s["duration_sec"] for s in big_s)
        small_sec = sum(s["duration_sec"] for s in small_s)

        if len(big_s) >= 2 and len(small_s) >= 2 and min(big_sec, small_sec) / total_sec >= 0.08:
            mode = "dual_screen"
            left_label, right_label = "客厅大屏账单", "随身小屏账单"
            left_sub, right_sub = "电视 / 盒子正襟危坐", "手机 / 平板 / 电脑放飞模式"
            left_pool, right_pool = big_s, small_s
        else:
            mode = "time_split"
            left_label, right_label = "工作日晚间账单", "周末与白昼账单"
            left_sub, right_sub = "周一至周五 18:00–05:59", "周末全天与工作日白天"
            left_pool = [
                s for s in pool
                if s["start"].weekday() < 5 and (s["start"].hour >= 18 or s["start"].hour < 6)
            ]
            right_pool = [
                s for s in pool
                if not (s["start"].weekday() < 5 and (s["start"].hour >= 18 or s["start"].hour < 6))
            ]
            if not left_pool or not right_pool:
                return {"has_data": False}

        def _summarize_bucket(items: list[dict[str, Any]], label: str, sub: str) -> dict[str, Any]:
            sec = sum(x["duration_sec"] for x in items)
            hours = round(sec / 3600.0, 1)
            minutes = round(sec / 60.0, 1)
            avg_min = round((sec / 60.0) / max(len(items), 1), 1)
            hr_cnt: Counter = Counter()
            dev_cnt: Counter = Counter()
            work_dur: Counter = Counter()
            tag_dur: Counter = Counter()
            ratings: list[float] = []
            for x in items:
                hr_cnt[x["start"].hour] += x["duration_sec"]
                dev_cnt[x["device"]] += x["duration_sec"]
                work_dur[self._session_label(x)] += x["duration_sec"]
                res = x["resolved"]
                if self.kind == "main":
                    meta = res.get("meta") or {}
                    raw_kind = str(res.get("kind") or "")
                    cat = meta.get("category") or {"Movie": "电影", "Series": "剧集"}.get(raw_kind, raw_kind or "其他")
                    tag_dur[cat] += x["duration_sec"]
                    if meta.get("rating"):
                        ratings.append(float(meta["rating"]))
                else:
                    for t in (res.get("xp_tags") or [])[:3]:
                        tag_dur[t] += x["duration_sec"]
            peak_h = hr_cnt.most_common(1)[0][0] if hr_cnt else 22
            return {
                "label": label,
                "subtitle": sub,
                "devices": [d for d, _ in dev_cnt.most_common(2)],
                "hours": hours,
                "minutes": minutes,
                "share_pct": round(sec / total_sec * 100.0, 1),
                "sessions": len(items),
                "avg_minutes": avg_min,
                "peak_hour": peak_h,
                "avg_rating": round(sum(ratings) / len(ratings), 1) if ratings else None,
                "top_tags": [t for t, _ in tag_dur.most_common(3)],
                "top_works": [w for w, _ in work_dur.most_common(3)],
            }

        # Count seamless cross-device handoffs on the same work within 4 hours (deduped by work for examples)
        handoffs: list[dict[str, Any]] = []
        by_user_work: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for s in sorted(pool, key=lambda x: x["start"]):
            wk = s["resolved"].get("work_key") or self._session_label(s)
            by_user_work[(s["user"], wk)].append(s)
        for (_, _wk), seq in by_user_work.items():
            for i in range(1, len(seq)):
                prev_s, cur_s = seq[i - 1], seq[i]
                if prev_s["device"] != cur_s["device"]:
                    prev_eff_end = prev_s["start"] + timedelta(seconds=prev_s["duration_sec"])
                    gap_h = (cur_s["start"] - prev_eff_end).total_seconds() / 3600.0
                    if -0.1 <= gap_h <= 4.0:
                        handoffs.append({
                            "work": self._session_label(cur_s),
                            "from_device": prev_s["device"],
                            "to_device": cur_s["device"],
                            "date": cur_s["date_str"],
                            "gap_hours": round(max(0.0, gap_h), 1),
                        })
        handoffs.sort(key=lambda x: (x["gap_hours"], x["date"]))
        dedup_examples: list[dict[str, Any]] = []
        seen_hw: set[str] = set()
        for h in handoffs:
            if h["work"] not in seen_hw:
                seen_hw.add(h["work"])
                dedup_examples.append(h)
            if len(dedup_examples) >= 3:
                break

        return {
            "has_data": True,
            "mode": mode,
            "left": _summarize_bucket(left_pool, left_label, left_sub),
            "right": _summarize_bucket(right_pool, right_label, right_sub),
            "handoff_count": len(handoffs),
            "handoff_examples": dedup_examples,
        }

    def get_behavior_forensics(self) -> dict[str, Any]:
        """Tool #9: Emby18 indecisive browse burst & mouth-vs-body tags; Main manual-marked / dusty favorites / slow-burn binges."""
        if self.kind == "emby18":
            return self._forensics_emby18()
        return self._forensics_main()

    def _forensics_emby18(self) -> dict[str, Any]:
        # Cluster sessions per user into 20-min browsing bursts (running max end)
        by_user: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for s in self._sessions_cur:
            by_user[s["user"]].append(s)

        prev_deep_user_codes = {
            (s["user"], s["resolved"].get("code"))
            for s in self._sessions_prev
            if s.get("is_deep") and s["resolved"].get("code")
        }

        best_burst: dict[str, Any] | None = None
        seen_deep_before: set[tuple[str, str]] = set()

        for uname, seq in by_user.items():
            seq.sort(key=lambda x: x["start"])
            clusters: list[list[dict[str, Any]]] = []
            cur_cluster: list[dict[str, Any]] = []
            running_end: datetime | None = None
            for s in seq:
                if not cur_cluster:
                    cur_cluster = [s]
                    running_end = s["end"]
                elif running_end and (s["start"] - running_end).total_seconds() <= BURST_GAP_SEC:
                    cur_cluster.append(s)
                    if s["end"] > running_end:
                        running_end = s["end"]
                else:
                    clusters.append(cur_cluster)
                    cur_cluster = [s]
                    running_end = s["end"]
            if cur_cluster:
                clusters.append(cur_cluster)

            for cl in clusters:
                previews = [x for x in cl if not x.get("is_deep")]
                deeps = [x for x in cl if x.get("is_deep")]
                if len(previews) >= 2:
                    final_deep = deeps[-1] if deeps else None
                    final_code = final_deep["resolved"].get("code") if final_deep else ""
                    is_old_friend = bool(
                        final_code and (
                            (uname, final_code) in seen_deep_before or (uname, final_code) in prev_deep_user_codes
                        )
                    )
                    score = (len(previews), 1 if deeps else 0, len(cl))
                    if best_burst is None or score > best_burst["_score"]:
                        browse_min = round(sum(x["duration_sec"] for x in previews) / 60.0, 1)
                        # Preserve first 8 steps + final deep-locked step if burst > 10 entries
                        if len(cl) <= 10:
                            shown_steps = cl
                        elif final_deep is not None and final_deep not in cl[:9]:
                            shown_steps = cl[:8] + [final_deep]
                        else:
                            shown_steps = cl[:10]
                        best_burst = {
                            "_score": score,
                            "date": cl[0]["date_str"],
                            "start_time": cl[0]["start"].strftime("%H:%M"),
                            "end_time": max(x["end"] for x in cl).strftime("%H:%M"),
                            "preview_count": len(previews),
                            "deep_count": len(deeps),
                            "total_browse_min": browse_min,
                            "ended_with_deep": bool(deeps),
                            "final_code": final_code or "（挑完未锁定）",
                            "final_actresses": (final_deep["resolved"].get("actresses") or [])[:2] if final_deep else [],
                            "final_minutes": round(final_deep["duration_sec"] / 60.0, 1) if final_deep else 0.0,
                            "returned_to_old_friend": is_old_friend,
                            "steps": [
                                {
                                    "time": x["start"].strftime("%H:%M"),
                                    "code": x["resolved"].get("code") or "未编号",
                                    "mode": "深看锁定" if x.get("is_deep") else "试看划走",
                                    "is_deep": bool(x.get("is_deep")),
                                    "minutes": round(x["duration_sec"] / 60.0, 1),
                                    "actresses": (x["resolved"].get("actresses") or [])[:1],
                                }
                                for x in shown_steps
                            ],
                        }
                for d in deeps:
                    c = d["resolved"].get("code")
                    if c:
                        seen_deep_before.add((uname, c))

        if best_burst:
            best_burst.pop("_score", None)

        # Mouth vs Body: preview-drop XP tags vs deep-retention XP tags
        tag_prev: Counter = Counter()
        tag_deep: Counter = Counter()
        for s in self._sessions_cur:
            tags = s["resolved"].get("xp_tags") or []
            for t in tags:
                if s.get("is_deep"):
                    tag_deep[t] += 1
                else:
                    tag_prev[t] += 1

        tag_stats = []
        for t in set(tag_prev) | set(tag_deep):
            p, d = tag_prev[t], tag_deep[t]
            tot = p + d
            if tot >= 4:
                tag_stats.append({
                    "tag": t,
                    "previews": p,
                    "deeps": d,
                    "total": tot,
                    "drop_pct": round(p / tot * 100.0, 1),
                    "retention_pct": round(d / tot * 100.0, 1),
                })

        mouth_tags = sorted(
            [x for x in tag_stats if x["previews"] >= 3],
            key=lambda x: (x["drop_pct"], x["previews"]),
            reverse=True,
        )[:3]
        body_tags = sorted(
            [x for x in tag_stats if x["deeps"] >= 3],
            key=lambda x: (x["retention_pct"], x["deeps"]),
            reverse=True,
        )[:3]

        return {
            "kind": "emby18",
            "has_data": bool(best_burst or mouth_tags or body_tags),
            "most_indecisive_burst": best_burst,
            "mouth_tags": mouth_tags,
            "body_tags": body_tags,
        }

    def _forensics_main(self) -> dict[str, Any]:
        played_ids_all: set[str] = set()
        played_ids_cur: set[str] = set()
        played_titles_all: set[str] = set()
        for s in self._sessions_cur + self._sessions_prev:
            res = s["resolved"]
            if res.get("item_id"):
                played_ids_all.add(str(res["item_id"]))
            if res.get("title"):
                played_titles_all.add(res["title"])
        for s in self._sessions_cur:
            res = s["resolved"]
            if res.get("item_id"):
                played_ids_cur.add(str(res["item_id"]))

        manual_unwatched: list[dict[str, Any]] = []
        seen_m: set[str] = set()
        for it in self._user_played_scoped:
            iid = str(it.get("series_id") or it.get("id") or "")
            name = it.get("series_name") or it.get("name") or ""
            if not name or name in seen_m:
                continue
            if iid not in played_ids_all and name not in played_titles_all:
                seen_m.add(name)
                manual_unwatched.append({
                    "title": name,
                    "kind": "剧集" if it.get("type") in ("Episode", "Series") else "电影",
                })

        dusty_favs: list[dict[str, Any]] = []
        seen_f: set[str] = set()
        for it in self._user_favorites_scoped:
            iid = str(it.get("id") or "")
            name = it.get("name") or ""
            if not name or name in seen_f:
                continue
            if iid not in played_ids_cur:
                seen_f.add(name)
                dusty_favs.append({
                    "title": name,
                    "kind": "剧集" if it.get("type") == "Series" else "电影",
                })

        # Slow-burn binges: series with initial gap >= 7 days then sprint >= 2.5h in 2 days
        by_series: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for s in self._sessions_cur:
            res = s["resolved"]
            if res.get("kind") == "Series" and res.get("title"):
                by_series[res["title"]].append(s)

        slow_burns: list[dict[str, Any]] = []
        for title, seq in by_series.items():
            day_sec: dict[str, float] = defaultdict(float)
            for s in seq:
                day_sec[s["date_str"]] += s["duration_sec"]
            sorted_days = sorted(day_sec.keys())
            if len(sorted_days) < 3:
                continue
            d_objs = [date.fromisoformat(d) for d in sorted_days]
            first_gap = (d_objs[1] - d_objs[0]).days
            if first_gap < 7:
                continue
            # Find peak 2-day sprint after day 1
            best_2d = 0.0
            for i in range(1, len(d_objs)):
                window_sec = day_sec[sorted_days[i]]
                if i + 1 < len(d_objs) and (d_objs[i + 1] - d_objs[i]).days <= 1:
                    window_sec += day_sec[sorted_days[i + 1]]
                if window_sec > best_2d:
                    best_2d = window_sec
            if best_2d >= 2.0 * 3600:
                slow_burns.append({
                    "title": title,
                    "initial_gap_days": first_gap,
                    "peak_sprint_hours": round(best_2d / 3600.0, 1),
                    "total_hours": round(sum(day_sec.values()) / 3600.0, 1),
                    "days_watched": len(sorted_days),
                })
        slow_burns.sort(key=lambda x: (x["peak_sprint_hours"], x["initial_gap_days"]), reverse=True)

        # Quick-drop movies: single session < 15 min for a full-length movie (>= 60 min)
        movie_sessions: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for s in self._sessions_cur:
            res = s["resolved"]
            if res.get("kind") == "Movie" and res.get("title"):
                movie_sessions[res["title"]].append(s)
        quick_drops = []
        for title, seq in movie_sessions.items():
            tot_min = sum(x["duration_sec"] for x in seq) / 60.0
            rt_sec = seq[0]["resolved"].get("runtime_sec") or 0
            if len(seq) == 1 and 1.0 <= tot_min <= 15.0 and (rt_sec == 0 or rt_sec >= 3600):
                quick_drops.append({"title": title, "minutes": round(tot_min, 1), "date": seq[0]["date_str"]})
        quick_drops.sort(key=lambda x: x["minutes"])

        out: dict[str, Any] = {
            "kind": "main",
            "is_global": self.scope == "global",
            "has_data": bool(manual_unwatched or dusty_favs or slow_burns or quick_drops),
            "slow_burn_binges": slow_burns[:3],
            "quick_drop_count": len(quick_drops),
            "quick_drop_samples": quick_drops[:4],
        }
        if self.scope == "user":
            out["manual_marked_count"] = len(manual_unwatched)
            out["manual_marked_samples"] = manual_unwatched[:6]
            out["dusty_favorites_count"] = len(dusty_favs)
            out["dusty_favorites_samples"] = dusty_favs[:6]
        return out

    def get_constellation_insights(self) -> dict[str, Any]:
        """Tool #10: Main cross-work familiar faces + geo voyage; Emby18 co-star links + studio carry ratio."""
        if self.kind == "emby18":
            return self._constellation_emby18()
        return self._constellation_main()

    def _constellation_main(self) -> dict[str, Any]:
        # Cross-work faces: people appearing in >= 2 distinct watched works
        person_works: dict[tuple[str, str], dict[str, float]] = defaultdict(lambda: defaultdict(float))
        region_works: dict[str, set[str]] = defaultdict(set)
        region_sec: Counter = Counter()
        region_work_sec: dict[str, Counter] = defaultdict(Counter)
        quarter_region_sec: dict[int, Counter] = defaultdict(Counter)

        cat_region_fallback = {
            "国产剧": "中国大陆",
            "国产动画": "中国大陆",
            "华语电影": "中国大陆",
            "日本动漫": "日本",
            "日韩剧": "日韩",
            "欧美剧": "欧美",
        }
        total_all_sec = 0.0
        covered_sec = 0.0

        for s in self._sessions_cur:
            res = s["resolved"]
            title = res.get("title") or ""
            meta = res.get("meta") or {}
            if not title or not meta:
                continue
            sec = s["duration_sec"]
            total_all_sec += sec
            seen_p: set[tuple[str, str]] = set()
            # Focus on top 6 billed cast + directors to avoid uncredited background extras
            billed_actors = [p for p in (meta.get("people") or []) if (p.get("type") or "Actor") == "Actor"][:6]
            directors = [p for p in (meta.get("people") or []) if p.get("type") == "Director"][:2]
            for p in billed_actors + directors:
                pname = (p.get("name") or "").strip()
                ptype = p.get("type") or "Actor"
                if pname and (pname, ptype) not in seen_p:
                    seen_p.add((pname, ptype))
                    person_works[(pname, ptype)][title] += sec

            locs = meta.get("locations") or []
            zh_locs = list(dict.fromkeys(REGION_ZH.get(loc, loc) for loc in locs if loc))
            if not zh_locs:
                fb = cat_region_fallback.get(meta.get("category") or "")
                if fb:
                    zh_locs = [fb]
            if zh_locs:
                covered_sec += sec
                share = sec / len(zh_locs)
                q = (s["month"] - 1) // 3 + 1
                for r in zh_locs:
                    region_works[r].add(title)
                    region_sec[r] += share
                    region_work_sec[r][title] += share
                    quarter_region_sec[q][r] += share

        cross_faces = []
        for (pname, ptype), wmap in person_works.items():
            if len(wmap) >= 2:
                tot_h = round(sum(wmap.values()) / 3600.0, 1)
                top_w = [w for w, _ in sorted(wmap.items(), key=lambda kv: kv[1], reverse=True)[:4]]
                cross_faces.append({
                    "name": pname,
                    "role": "导演" if ptype == "Director" else "演员",
                    "works_count": len(wmap),
                    "hours": tot_h,
                    "works": top_w,
                })
        cross_faces.sort(key=lambda x: (x["works_count"], x["hours"]), reverse=True)

        total_r_sec = sum(region_sec.values()) or 1.0
        top_regions = [
            {
                "region": r,
                "works_count": len(region_works[r]),
                "hours": round(sec / 3600.0, 1),
                "share_pct": round(sec / total_r_sec * 100.0, 1),
                "sample_work": region_work_sec[r].most_common(1)[0][0] if region_work_sec[r] else "",
            }
            for r, sec in region_sec.most_common(6)
        ]
        quarterly = []
        for q in (1, 2, 3, 4):
            if quarter_region_sec[q]:
                top_r, sec = quarter_region_sec[q].most_common(1)[0]
                quarterly.append({"quarter": f"Q{q}", "top_region": top_r, "hours": round(sec / 3600.0, 1)})

        return {
            "kind": "main",
            "has_data": bool(cross_faces or top_regions),
            "cross_work_faces": cross_faces[:6],
            "country_count": len(region_sec),
            "region_coverage_pct": round(covered_sec / max(total_all_sec, 1.0) * 100.0, 1),
            "top_regions": top_regions,
            "quarterly_focus": quarterly,
        }

    def _constellation_emby18(self) -> dict[str, Any]:
        deep = [s for s in self._sessions_cur if s.get("is_deep")]
        pair_works: dict[tuple[str, str], set[str]] = defaultdict(set)
        pair_sec: Counter = Counter()
        actress_sec: Counter = Counter()

        studio_sec: Counter = Counter()
        studio_works: dict[str, set[str]] = defaultdict(set)
        studio_actress_sec: dict[str, Counter] = defaultdict(Counter)

        for s in deep:
            res = s["resolved"]
            code = res.get("code") or self._session_label(s)
            acts = list(dict.fromkeys(res.get("actresses") or []))
            studs = list(dict.fromkeys(res.get("studios") or []))
            sec = s["duration_sec"]

            for a in acts:
                actress_sec[a] += sec / max(len(acts), 1)

            if len(acts) >= 2:
                # Prefer intimate 2-3 actress pairings; weight omnibus pairs lower
                capped = acts[:6]
                pair_weight = 1.0 if len(acts) <= 3 else (0.35 / max(len(capped) - 1, 1))
                for i in range(len(capped)):
                    for j in range(i + 1, len(capped)):
                        a1, a2 = sorted((capped[i], capped[j]))
                        pair_works[(a1, a2)].add(code)
                        pair_sec[(a1, a2)] += sec * pair_weight

            for st in studs:
                studio_sec[st] += sec
                studio_works[st].add(code)
                for a in acts:
                    studio_actress_sec[st][a] += sec / max(len(acts), 1)

        # Deduplicate so a single omnibus compilation contributes at most 1 link
        costar_links: list[dict[str, Any]] = []
        used_single_code: set[str] = set()
        for (a1, a2), score_sec in pair_sec.most_common(30):
            codes = sorted(pair_works[(a1, a2)])
            if len(codes) == 1 and codes[0] in used_single_code:
                continue
            if len(codes) == 1:
                used_single_code.add(codes[0])
            costar_links.append({
                "a1": a1,
                "a2": a2,
                "shared_works": len(codes),
                "sample_codes": codes[:2],
                "minutes": round(score_sec / 60.0, 1),
            })
            if len(costar_links) >= 6:
                break

        studio_carry = []
        for st, sec in studio_sec.most_common(6):
            if sec < 600 and len(studio_works[st]) < 2:
                continue
            top_a_list = studio_actress_sec[st].most_common(1)
            if not top_a_list:
                continue
            top_a, top_a_sec = top_a_list[0]
            share_pct = round(min(100.0, top_a_sec / max(sec, 1.0) * 100.0), 1)
            studio_carry.append({
                "studio": st,
                "hours": round(sec / 3600.0, 1),
                "minutes": round(sec / 60.0, 1),
                "works_count": len(studio_works[st]),
                "top_actress": top_a,
                "top_actress_share_pct": share_pct,
                "verdict": "单人带飞" if share_pct >= 55.0 else "厂牌通吃",
            })

        return {
            "kind": "emby18",
            "has_data": bool(costar_links or studio_carry),
            "costar_links": costar_links[:6],
            "studio_carry": studio_carry,
        }

    def get_next_year_prescription(self) -> dict[str, Any]:
        """Tool #11: Main unfinished series + dusty favorites; Emby18 previewed BoxSet gems + unwatched top-actress picks."""
        if self.kind == "emby18":
            return self._prescription_emby18()
        return self._prescription_main()

    def _prescription_main(self) -> dict[str, Any]:
        unfinished = []
        for sr in self._scope_data.get("top_series") or []:
            iid = str(sr.get("item_id") or "")
            total_eps = self._series_ep_total.get(iid) or 0
            watched_eps = int(sr.get("episodes_watched") or 0)
            if total_eps >= 4 and 1 <= watched_eps < total_eps:
                pct = round(watched_eps / total_eps * 100.0, 1)
                if 5.0 <= pct <= 90.0:
                    unfinished.append({
                        "title": sr["title"],
                        "item_id": iid,
                        "episodes_watched": watched_eps,
                        "total_episodes": total_eps,
                        "remaining": total_eps - watched_eps,
                        "progress_pct": pct,
                        "last_date": sr.get("last_date") or "",
                        "rating": sr.get("rating"),
                    })
        unfinished.sort(key=lambda x: (-x["episodes_watched"], x["remaining"]))

        played_cur = {str(s["resolved"].get("item_id") or "") for s in self._sessions_cur}
        fav_picks = []
        for f in self._user_favorites_scoped:
            iid = str(f.get("id") or "")
            if iid and iid not in played_cur:
                cat = self._items_by_id.get(iid) or {}
                fav_picks.append({
                    "title": f.get("name") or "",
                    "item_id": iid,
                    "kind": "剧集" if f.get("type") == "Series" else "电影",
                    "year": cat.get("year"),
                    "rating": cat.get("rating"),
                })

        return {
            "kind": "main",
            "has_data": bool(unfinished or fav_picks),
            "unfinished_series": unfinished[:4],
            "favorite_backlog": fav_picks[:3],
        }

    def _prescription_emby18(self) -> dict[str, Any]:
        deep_ids = {
            str(s["resolved"].get("item_id") or "")
            for s in (self._sessions_cur + self._sessions_prev)
            if s.get("is_deep") and s["resolved"].get("item_id")
        }
        deep_codes = {
            s["resolved"].get("code")
            for s in (self._sessions_cur + self._sessions_prev)
            if s.get("is_deep") and s["resolved"].get("code")
        }
        preset_boxsets = {"镇库神作", "剧情封神榜", "实用度天花板", "每日精选"}
        available_bsets = set(self._boxsets_raw.keys())
        priority_boxsets = (preset_boxsets & available_bsets) or available_bsets

        preview_gems: list[dict[str, Any]] = []
        seen_gem: set[str] = set()
        for s in sorted(self._sessions_cur, key=lambda x: x["duration_sec"], reverse=True):
            if s.get("is_deep"):
                continue
            res = s["resolved"]
            iid = str(res.get("item_id") or "")
            code = res.get("code") or ""
            if not code or iid in deep_ids or code in deep_codes or code in seen_gem:
                continue
            bsets = [b for b in (res.get("boxsets") or self._boxset_by_item.get(iid) or []) if b in priority_boxsets]
            if bsets:
                seen_gem.add(code)
                preview_gems.append({
                    "code": code,
                    "item_id": iid,
                    "title": (res.get("clean_title") or "")[:40],
                    "actresses": (res.get("actresses") or [])[:2],
                    "boxset": bsets[0],
                    "preview_date": s["date_str"],
                    "reason": f"曾试看未深看 · 入选《{bsets[0]}》",
                })
            if len(preview_gems) >= 4:
                break

        # Unwatched top-actress picks from library catalog
        top_acts = [a["name"] for a in (self._scope_data.get("top_actresses") or [])[:3]]
        unwatched_picks: list[dict[str, Any]] = []
        seen_pick: set[str] = set(seen_gem)
        for act in top_acts:
            cands = []
            for iid, m in self._items_by_id.items():
                if iid in deep_ids:
                    continue
                if act not in (m.get("actresses") or []):
                    continue
                code = extract_code(m.get("name") or "") or extract_code(m.get("path") or "")
                if not code or code in deep_codes or code in seen_pick:
                    continue
                bsets = self._boxset_by_item.get(iid) or []
                score = (
                    2 if any(b in priority_boxsets for b in bsets) else 0,
                    1 if m.get("has_thumb") else 0,
                    int(m.get("year") or 0),
                )
                cands.append((score, code, iid, m, bsets))
            cands.sort(key=lambda x: x[0], reverse=True)
            if cands:
                _, code, iid, m, bsets = cands[0]
                seen_pick.add(code)
                unwatched_picks.append({
                    "code": code,
                    "item_id": iid,
                    "title": clean_display_title(m.get("name") or "", code)[:40],
                    "actress": act,
                    "studio": (m.get("studios") or [""])[0],
                    "year": m.get("year"),
                    "boxset": bsets[0] if bsets else "",
                    "reason": f"本命 {act} 在库未拆封" + (f" · 《{bsets[0]}》" if bsets else ""),
                })
            if len(unwatched_picks) >= 4:
                break

        return {
            "kind": "emby18",
            "has_data": bool(preview_gems or unwatched_picks),
            "previewed_boxset_gems": preview_gems,
            "unwatched_actress_picks": unwatched_picks,
        }

    def get_concurrent_moments(self) -> dict[str, Any]:
        """Tool #12 (Admin Global ONLY, Main Emby): Multi-hall peak concurrent night Gantt + longest NAS relay."""
        assert self.scope == "global" and self.kind == "main"
        if not self._sessions_cur:
            return {"has_data": False}

        # Sweep line for max simultaneous distinct users using capped effective end time
        events: list[tuple[datetime, int, str, dict[str, Any]]] = []
        eff_ends: dict[int, datetime] = {}
        for idx_s, s in enumerate(self._sessions_cur):
            ee = s["start"] + timedelta(seconds=s["duration_sec"])
            eff_ends[idx_s] = ee
            events.append((s["start"], 1, s["user"], s))
            events.append((ee, -1, s["user"], s))
        events.sort(key=lambda x: (x[0], x[1]))  # end (-1) before start (+1) at exact same instant

        active_user_cnt: Counter = Counter()
        best_count = 0
        best_ts: datetime | None = None
        for ts, delta, uname, _s in events:
            if delta == 1:
                active_user_cnt[uname] += 1
            else:
                active_user_cnt[uname] -= 1
                if active_user_cnt[uname] <= 0:
                    active_user_cnt.pop(uname, None)
            if len(active_user_cnt) > best_count:
                best_count = len(active_user_cnt)
                best_ts = ts

        peak_schedule: dict[str, Any] | None = None
        if best_ts and best_count >= 2:
            win_start = best_ts - timedelta(minutes=75)
            win_end = best_ts + timedelta(minutes=75)
            win_span = (win_end - win_start).total_seconds()
            overlapping: list[tuple[bool, dict[str, Any], datetime]] = []
            for idx_s, s in enumerate(self._sessions_cur):
                ee = eff_ends[idx_s]
                if ee > win_start and s["start"] < win_end:
                    covers_peak = s["start"] <= best_ts < ee
                    overlapping.append((covers_peak, s, ee))
            # Prioritize sessions active at peak_ts so every peak-concurrent user is guaranteed a lane
            overlapping.sort(key=lambda x: (0 if x[0] else 1, x[1]["start"]))
            selected: list[tuple[dict[str, Any], datetime]] = []
            per_user_cap: Counter = Counter()
            for covers_peak, s, ee in overlapping:
                if not covers_peak and per_user_cap[s["user"]] >= 3:
                    continue
                selected.append((s, ee))
                per_user_cap[s["user"]] += 1
                if len(selected) >= 14:
                    break
            selected.sort(key=lambda x: (x[0]["user"], x[0]["start"]))
            tracks = []
            for s, ee in selected:
                cs = max(s["start"], win_start)
                ce = min(ee, win_end)
                left_pct = round((cs - win_start).total_seconds() / win_span * 100.0, 2)
                width_pct = round(max(3.0, (ce - cs).total_seconds() / win_span * 100.0), 2)
                if left_pct + width_pct > 100.0:
                    width_pct = round(100.0 - left_pct, 2)
                tracks.append({
                    "user": s["user"],
                    "title": s["resolved"].get("title") or "",
                    "episode": (s["resolved"].get("episode_label") or "")[:20],
                    "start_time": s["start"].strftime("%H:%M"),
                    "end_time": ee.strftime("%H:%M"),
                    "left_pct": left_pct,
                    "width_pct": width_pct,
                    "minutes": round(s["duration_sec"] / 60.0, 1),
                    "device": s["device"],
                })
            peak_schedule = {
                "date": best_ts.strftime("%Y-%m-%d"),
                "peak_time": best_ts.strftime("%H:%M"),
                "peak_users": best_count,
                "window_start": win_start.strftime("%H:%M"),
                "window_end": win_end.strftime("%H:%M"),
                "tracks": tracks,
            }

        # Longest continuous NAS relay across >= 2 distinct users (gap <= 30 min, using capped eff_end)
        sorted_pairs = sorted(
            [(s, eff_ends[i]) for i, s in enumerate(self._sessions_cur)],
            key=lambda x: x[0]["start"],
        )
        best_relay: dict[str, Any] | None = None
        cur_relay: list[dict[str, Any]] = []
        relay_end: datetime | None = None
        for s, ee in sorted_pairs:
            if not cur_relay:
                cur_relay = [s]
                relay_end = ee
            elif relay_end and (s["start"] - relay_end).total_seconds() <= 1800.0:
                cur_relay.append(s)
                if ee > relay_end:
                    relay_end = ee
            else:
                users_in = list(dict.fromkeys(x["user"] for x in cur_relay))
                if len(users_in) >= 2 and relay_end:
                    dur_h = round((relay_end - cur_relay[0]["start"]).total_seconds() / 3600.0, 1)
                    if best_relay is None or dur_h > best_relay["duration_hours"]:
                        best_relay = {
                            "duration_hours": dur_h,
                            "start": cur_relay[0]["start"].strftime("%Y-%m-%d %H:%M"),
                            "end": relay_end.strftime("%Y-%m-%d %H:%M"),
                            "user_count": len(users_in),
                            "users": users_in,
                            "session_count": len(cur_relay),
                        }
                cur_relay = [s]
                relay_end = ee
        if cur_relay and relay_end:
            users_in = list(dict.fromkeys(x["user"] for x in cur_relay))
            if len(users_in) >= 2:
                dur_h = round((relay_end - cur_relay[0]["start"]).total_seconds() / 3600.0, 1)
                if best_relay is None or dur_h > best_relay["duration_hours"]:
                    best_relay = {
                        "duration_hours": dur_h,
                        "start": cur_relay[0]["start"].strftime("%Y-%m-%d %H:%M"),
                        "end": relay_end.strftime("%Y-%m-%d %H:%M"),
                        "user_count": len(users_in),
                        "users": users_in,
                        "session_count": len(cur_relay),
                    }

        return {
            "has_data": bool(peak_schedule or best_relay),
            "peak_concurrency": best_count,
            "peak_night_schedule": peak_schedule,
            "longest_relay": best_relay,
        }

    def compare_users(self, sort_by: str = "") -> dict[str, Any]:
        assert self.scope == "global" and self._global_data is not None
        lb = list(self._global_data.get("leaderboard") or [])
        if sort_by and lb and sort_by in lb[0]:
            numeric_vals = [x.get(sort_by) for x in lb if isinstance(x.get(sort_by), (int, float))]
            if numeric_vals:
                lb.sort(key=lambda x: float(x.get(sort_by) or 0), reverse=True)
            else:
                lb.sort(key=lambda x: str(x.get(sort_by) or ""))

        user_works: dict[str, set[str]] = defaultdict(set)
        user_hours: Counter = Counter()
        for s in self._sessions_cur:
            if self.kind == "emby18" and not s.get("is_deep"):
                continue
            user_works[s["user"]].add(self._session_label(s))
            user_hours[s["user"]] += s["duration_sec"] / 3600.0

        eligible = [u for u, h in user_hours.items() if h >= 5.0 and len(user_works[u]) >= 3]
        pairs = []
        for i in range(len(eligible)):
            for j in range(i + 1, len(eligible)):
                u1, u2 = eligible[i], eligible[j]
                inter = sorted(user_works[u1] & user_works[u2])
                union = user_works[u1] | user_works[u2]
                sim = round(len(inter) / max(len(union), 1) * 100.0, 1)
                pairs.append({
                    "users": [u1, u2],
                    "overlap_count": len(inter),
                    "similarity_pct": sim,
                    "shared_sample": inter[:5],
                })
        pairs.sort(key=lambda x: (x["overlap_count"], x["similarity_pct"]), reverse=True)
        taste_twins = pairs[:2] if pairs else []
        taste_opposites = sorted(pairs, key=lambda x: (x["overlap_count"], x["similarity_pct"]))[:1] if len(pairs) >= 2 else []

        return {
            "leaderboard": lb,
            "awards": self._global_data.get("awards") or [],
            "shared_works": self._global_data.get("shared_works") or [],
            "shared_actresses": self._global_data.get("shared_actresses") or [],
            "taste_twins": taste_twins,
            "taste_opposites": taste_opposites,
        }

    def get_library_health(self) -> dict[str, Any]:
        assert self.scope == "global" and self._global_data is not None
        return {
            "library": self._global_data.get("library"),
            "categories": self._global_data.get("categories") or [],
            "top_studios": self._global_data.get("top_studios") or [],
            "version_prefs": self._global_data.get("version_prefs") or [],
            "boxset_hits": self._global_data.get("boxset_hits") or [],
        }

    def get_user_mp_profile(self) -> dict[str, Any]:
        """Tool #16 (User Scope ONLY): Personal MoviePilot request-to-watch closure & supply footprint."""
        if self.scope != "user":
            return {"has_data": False}
        mp_prof = self._scope_data.get("mp_profile")
        if not isinstance(mp_prof, dict) or not mp_prof.get("has_data"):
            return {"has_data": False}
        return dict(mp_prof)

    def get_mp_pipeline_insights(self) -> dict[str, Any]:
        """Tool #15 (Admin Global ONLY): MoviePilot annual transfer/download/subscribe, PT growth & supply-demand impact."""
        assert self.scope == "global" and self._global_data is not None
        mp_ops = self._global_data.get("mp_ops")
        if not isinstance(mp_ops, dict) or not mp_ops.get("has_data"):
            return {"has_data": False}
        return dict(mp_ops)

    # --- Deterministic Ground-Truth Resolvers & Interactive Widget Builders ---

    def resolve_diary_for_render(self, date_str: str) -> dict[str, Any] | None:
        diary = self.get_day_diary(date_str)
        if not diary.get("found"):
            return None
        return diary

    def resolve_work_for_gallery(self, ref: str) -> dict[str, Any] | None:
        r = (ref or "").strip()
        if not r:
            return None
        hit = self._work_lookup.get(r) or self._work_lookup.get(r.lower())
        if hit is not None:
            return dict(hit)
        rl = r.lower()
        if len(rl) >= 2:
            for k, w in self._work_lookup.items():
                kl = k.lower()
                if len(kl) >= 2 and (rl in kl or kl in rl):
                    return dict(w)
        return None

    def build_self_quiz(self) -> list[dict[str, Any]]:
        """Deterministic 3-question personal trivia quiz strictly from this scope's verified facts."""
        d = self._scope_data
        seed_str = f"{self.kind}:{self.scope}:{self.scope_user or 'global'}:{self.year}"
        rng = random.Random(int(hashlib.sha256(seed_str.encode("utf-8")).hexdigest()[:8], 16))
        questions: list[dict[str, Any]] = []

        def _make_q(qid: str, prompt: str, answer: str, distractors: list[str], explain: str) -> None:
            opts = [answer] + [x for x in distractors if x and x != answer][:3]
            if len(opts) < 3:
                return
            rng.shuffle(opts)
            questions.append({
                "id": qid,
                "question": prompt,
                "options": opts,
                "answer_index": opts.index(answer),
                "explanation": explain,
            })

        if self.kind == "main":
            # Q1: Top watched work
            sig = d.get("signature_work")
            if sig and sig.get("title"):
                pool = [w["title"] for w in (d.get("top_series") or []) + (d.get("top_movies") or []) if w.get("title") != sig["title"]]
                fallback_pool = ["长安三万里", "漫长的季节", "星际穿越", "黑神话纪录片"]
                _make_q(
                    "q1",
                    f"先盲猜一题：{self.year} 年哪部作品吃掉了你最多的观看时间？",
                    sig["title"],
                    list(dict.fromkeys(pool + fallback_pool)),
                    f"答案是《{sig['title']}》，全年累计投入 {sig['hours']} 小时、跨越 {sig['days_watched']} 天。",
                )
            # Q2: Peak hour
            pk = int(d.get("peak_hour", 21))
            cand_hours = [(pk + off) % 24 for off in (3, 7, 11, 15)]
            _make_q(
                "q2",
                "你的个人观影生物钟里，火力最猛的黄金开播时段是几点？",
                f"{pk:02d}:00 档",
                [f"{h:02d}:00 档" for h in cand_hours],
                f"你最爱在 {pk:02d}:00 档按下播放键，深夜档（23点至次日5点）占比 {d.get('night_share_pct', 0)}%。",
            )
            # Q3: Peak month or busiest day month
            pm = d.get("peak_month")
            if pm and pm.get("month"):
                pm_m = int(pm["month"])
                other_m = [m["month"] for m in sorted(d.get("monthly") or [], key=lambda x: x.get("hours", 0), reverse=True) if m["month"] != pm_m]
                for m in range(1, 13):
                    if m != pm_m and m not in other_m:
                        other_m.append(m)
                _make_q(
                    "q3",
                    f"哪一个月你泡在 {self._server_name} 里的时间最长？",
                    f"{pm_m} 月",
                    [f"{m} 月" for m in other_m[:3]],
                    f"{pm_m} 月是你的年度峰值月，单月累计观看了 {pm['hours']} 小时。",
                )
        else:
            # Emby18 Q1: Top actress
            sa = d.get("signature_actress")
            if sa and sa.get("name"):
                pool = [a["name"] for a in (d.get("top_actresses") or []) if a.get("name") != sa["name"]]
                fallback_a = ["河北彩花", "三上悠亜", "橋本ありな", "石川澪"]
                _make_q(
                    "q1",
                    f"先盲猜一题：{self.year} 年陪你深看最久的年度头号女优是谁？",
                    sa["name"],
                    list(dict.fromkeys(pool + fallback_a)),
                    f"答案是 {sa['name']}，累计陪伴 {sa['hours'] if sa['hours'] >= 1 else sa['minutes']} {'小时' if sa['hours'] >= 1 else '分钟'}，覆盖 {sa['works_count']} 部作品。",
                )
            # Q2: Most common duration bucket
            buckets = d.get("duration_buckets") or []
            if len(buckets) >= 3:
                top_b = max(buckets, key=lambda x: x.get("count", 0))
                other_b = [b["label"] for b in buckets if b["label"] != top_b["label"]]
                _make_q(
                    "q2",
                    "你单次深看最常停留在哪个时长区间？",
                    top_b["label"],
                    other_b[:3],
                    f"你的主力深看区间是 {top_b['label']}（{top_b['count']} 次），全年深看中位数为 {d.get('median_deep_minutes', 0)} 分钟。",
                )
            # Q3: Peak hour
            pk = int(d.get("peak_hour", 23))
            cand_hours = [(pk + off) % 24 for off in (3, 6, 10, 14)]
            fhr = (d.get("bursts") or {}).get("first_hit_rate_pct", 0)
            _make_q(
                "q3",
                "你最容易打开 Emby18 的深夜黄金档落在几点？",
                f"{pk:02d}:00 档",
                [f"{h:02d}:00 档" for h in cand_hours],
                f"你的最高频开播时段是 {pk:02d}:00 档，挑片一击命中率 {fhr}%。",
            )

        return questions[:3]

    def build_share_card_data(self, storyboard: dict[str, Any]) -> dict[str, Any]:
        """Build 3:4 shareable memorial card payload (full vs redacted pure-CSS toggle)."""
        d = self._scope_data
        hourly_raw = d.get("hourly_hours") or []
        hourly_vals = [float(v) for v in hourly_raw[:24]]
        while len(hourly_vals) < 24:
            hourly_vals.append(0.0)
        max_h = max(hourly_vals, default=1.0) or 1.0
        bars = [
            {
                "hour": i,
                "pct": max(8, int(round((val / max_h) * 100))) if val > 0 else 4,
            }
            for i, val in enumerate(hourly_vals)
        ]
        card_hash = hashlib.sha1(
            f"{self.kind}:{self.scope}:{self.scope_user or ''}".encode("utf-8")
        ).hexdigest()[:10]
        card_id = f"sr-{self.kind}-{self.scope}-{card_hash}"

        if self.kind == "main":
            total_hours = d.get("total_hours", 0)
            eq_flights = max(1, int(round(total_hours / 12.0)))
            sig = d.get("signature_work") or {}
            sensitive_headline = sig.get("title") or "年度精选片单"
            sensitive_sub = f"{sig.get('hours', 0)} 小时 · 跨越 {sig.get('days_watched', 0)} 天" if sig else ""
            stats = [
                {"v": f"{total_hours}h", "k": "全年沉浸"},
                {"v": f"{d.get('active_days', 0)} 天", "k": "活跃天数"},
                {"v": f"{d.get('peak_hour', 21):02d}:00", "k": "黄金档"},
            ]
            traits = [
                f"深夜档 {d.get('night_share_pct', 0)}%",
                f"周末占比 {d.get('weekend_share_pct', 0)}%",
                f"约合 {eq_flights} 趟跨洋航班",
            ]
        else:
            total_hours = d.get("deep_hours", 0)
            fhr = (d.get("bursts") or {}).get("first_hit_rate_pct", 0)
            sa = d.get("signature_actress") or {}
            sensitive_headline = sa.get("name") or "年度保留节目"
            sensitive_sub = f"{sa.get('works_count', 0)} 部作品 · {sa.get('sessions', 0)} 次锁定" if sa else ""
            stats = [
                {"v": f"{total_hours}h", "k": "深看时长"},
                {"v": f"{fhr}%", "k": "一击命中"},
                {"v": f"{d.get('peak_hour', 23):02d}:00", "k": "高频时段"},
            ]
            traits = [
                f"深看中位 {d.get('median_deep_minutes', 0)} 分钟",
                f"深夜档 {d.get('night_share_pct', 0)}%",
                f"覆盖 {d.get('unique_works_count', 0)} 部作品",
            ]

        return {
            "card_id": card_id,
            "year": self.year,
            "server_label": self._server_name if self.kind == "main" else "深夜私人影院",
            "owner_label": self.scope_user or "全服年鉴",
            "persona_title": storyboard.get("persona_title") or d.get("persona", {}).get("title") or "年度观影人",
            "headline": storyboard.get("hero_headline") or f"{self.year} 私人放映年鉴",
            "closing_quote": storyboard.get("closing_letter") or "",
            "sensitive_label": "年度头号心头好" if self.kind == "main" else "年度头号本命",
            "sensitive_value": sensitive_headline,
            "sensitive_sub": sensitive_sub,
            "stats": stats,
            "traits": traits,
            "hourly_bars": bars,
        }
