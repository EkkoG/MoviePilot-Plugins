"""AnnualReport MoviePilot v3 插件单元测试。

覆盖：
- Emby REST URL 标准化、密钥脱敏、trust_env=False
- 主库与 18+ 分析器（含中英文 Emby ActivityLog 混合解析）
- 15 个只读调研工具（含 MP 管线转化率、并发多厅、隐私严格隔离、3 题自测与 24h 纪念卡）
- 运行时工具调用两阶段编排（LangChain bind_tools + 降级单轮 + 熔断兜底 + 原子缓存）
- Jinja2 DictLoader 双套离线渲染（0 外链、0 重复 ID、0 跨用户泄露、有效 JS）
- 插件生命周期、Vuetify UI/表单、路径穿越阻断与 ZIP 打包
"""

from __future__ import annotations

from collections import Counter
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import types
from types import SimpleNamespace
import zipfile

import pytest

_PLUGIN_DIR = Path(__file__).resolve().parents[1] / "plugins.v3" / "annualreport"


def _load_mod(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


# 1) 纯 Python 模块独立加载（零宿主依赖）
_pkg = types.ModuleType("annualreport_testpkg")
_pkg.__path__ = [str(_PLUGIN_DIR)]  # type: ignore[attr-defined]
sys.modules["annualreport_testpkg"] = _pkg

collector = _load_mod("annualreport_testpkg.collector", _PLUGIN_DIR / "collector.py")
analyzer_main = _load_mod("annualreport_testpkg.analyzer_main", _PLUGIN_DIR / "analyzer_main.py")
analyzer_18 = _load_mod("annualreport_testpkg.analyzer_18", _PLUGIN_DIR / "analyzer_18.py")
report_tools = _load_mod("annualreport_testpkg.report_tools", _PLUGIN_DIR / "report_tools.py")
templates_main = _load_mod("annualreport_testpkg.templates_main", _PLUGIN_DIR / "templates_main.py")
templates_18 = _load_mod("annualreport_testpkg.templates_18", _PLUGIN_DIR / "templates_18.py")
renderer = _load_mod("annualreport_testpkg.renderer", _PLUGIN_DIR / "renderer.py")
composer = _load_mod("annualreport_testpkg.composer", _PLUGIN_DIR / "composer.py")


def _sample_main_snapshot() -> dict:
    return {
        "collected_at": "2026-12-20T08:00:00+00:00",
        "server": {"name": "涌的Emby", "version": "4.8.11.0"},
        "users": [
            {"id": "u1", "name": "alice", "is_admin": True, "last_activity": "2026-12-20T01:00:00Z"},
            {"id": "u2", "name": "bob", "is_admin": False, "last_activity": "2026-12-19T14:00:00Z"},
        ],
        "movies": [
            {
                "id": "m1", "name": "星际穿越", "original_title": "Interstellar", "type": "Movie",
                "year": 2014, "rating": 8.7, "runtime_ticks": 101400000000,
                "genres": ["科幻", "剧情"],
                "people": [{"name": "诺兰", "type": "Director"}, {"name": "马修", "type": "Actor"}],
                "studios": ["Paramount"], "locations": ["United States of America"],
                "date_created": "2026-01-10T10:00:00Z", "path": "/media/movies/other/星际穿越 (2014)/a.strm",
                "has_poster": True, "has_backdrop": True,
            },
            {
                "id": "m2", "name": "盗梦空间", "original_title": "Inception", "type": "Movie",
                "year": 2010, "rating": 8.8, "runtime_ticks": 88800000000,
                "genres": ["科幻", "动作"],
                "people": [{"name": "诺兰", "type": "Director"}, {"name": "小李", "type": "Actor"}],
                "studios": ["WB"], "locations": ["United States of America"],
                "date_created": "2025-12-01T10:00:00Z", "path": "/media/movies/other/盗梦空间 (2010)/a.strm",
                "has_poster": True, "has_backdrop": True,
            },
        ],
        "series": [
            {
                "id": "s1", "name": "凡人修仙传", "original_title": "", "type": "Series",
                "year": 2020, "rating": 8.9, "runtime_ticks": 0,
                "genres": ["动画", "奇幻"],
                "people": [{"name": "杨默", "type": "Actor"}],
                "studios": ["Bilibili"], "locations": ["China"],
                "date_created": "2025-12-01T00:00:00Z", "path": "/media/serials/chinese-cartoon/凡人修仙传",
                "has_poster": True, "has_backdrop": True,
            }
        ],
        "episodes": [
            {"id": f"e{i}", "name": f"第 {i} 集", "series_id": "s1", "series_name": "凡人修仙传", "season_num": 1, "episode_num": i, "runtime_ticks": 12000000000}
            for i in range(1, 21)
        ],
        "activity_logs": [
            # Chinese Emby playback events for alice (TV + mobile handoff + concurrent with bob)
            {"id": 1, "type": "VideoPlayback", "name": "alice 在 SHIELD 上开始播放 星际穿越", "date": "2026-01-10T12:00:00Z"},
            {"id": 2, "type": "VideoPlaybackStopped", "name": "alice 在 SHIELD 上停止播放 星际穿越", "date": "2026-01-10T14:00:00Z"},
            {"id": 3, "type": "VideoPlayback", "name": "alice 在 iPhone 上开始播放 星际穿越", "date": "2026-01-10T15:00:00Z"},
            {"id": 4, "type": "VideoPlaybackStopped", "name": "alice 在 iPhone 上停止播放 星际穿越", "date": "2026-01-10T15:40:00Z"},
            {"id": 5, "type": "VideoPlayback", "name": "alice 在 iPad 上开始播放 凡人修仙传 - 第 1 集", "date": "2026-05-17T13:00:00Z"},
            {"id": 6, "type": "VideoPlaybackStopped", "name": "alice 在 iPad 上停止播放 凡人修仙传 - 第 1 集", "date": "2026-05-17T13:20:00Z"},
            {"id": 7, "type": "VideoPlayback", "name": "alice 在 iPad 上开始播放 凡人修仙传 - 第 2 集", "date": "2026-05-17T13:21:00Z"},
            {"id": 8, "type": "VideoPlaybackStopped", "name": "alice 在 iPad 上停止播放 凡人修仙传 - 第 2 集", "date": "2026-05-17T13:41:00Z"},
            {"id": 9, "type": "VideoPlayback", "name": "alice 在 SHIELD 上开始播放 盗梦空间", "date": "2026-06-15T13:00:00Z"},
            {"id": 10, "type": "VideoPlaybackStopped", "name": "alice 在 SHIELD 上停止播放 盗梦空间", "date": "2026-06-15T15:00:00Z"},
            # English Emby playback events for bob (concurrent at 2026-05-17 21:00 UTC+8!)
            {"id": 11, "type": "VideoPlayback", "name": "bob is playing 星际穿越 on Apple TV", "date": "2026-05-17T12:50:00Z"},
            {"id": 12, "type": "VideoPlaybackStopped", "name": "bob has finished playing 星际穿越 on Apple TV", "date": "2026-05-17T14:20:00Z"},
        ],
        "user_played": {
            "alice": [{"id": "m_manual", "type": "Movie", "name": "2001太空漫游", "series_id": "", "series_name": ""}],
            "bob": [],
        },
        "user_favorites": {
            "alice": [{"id": "m_fav", "type": "Movie", "name": "蝙蝠侠：黑暗骑士"}],
            "bob": [],
        },
    }


def _sample_18_snapshot() -> dict:
    return {
        "collected_at": "2026-12-20T08:00:00+00:00",
        "server": {"name": "Emby18", "version": "4.8.11.0"},
        "users": [{"id": "u1", "name": "alice", "is_admin": True, "last_activity": "2026-12-20T01:00:00Z"}],
        "boxsets": {"镇库神作": ["v1", "v2"]},
        "movies": [
            {
                "id": "v1", "name": "IPX-580 经典剧情 中文字幕", "original_title": "", "year": 2021,
                "rating": 8.5, "critic_rating": None, "runtime_ticks": 72000000000,
                "genres": ["剧情", "无码破解", "中文字幕"], "tags": [],
                "studios": ["IDEA POCKET"], "actresses": ["楓カレン"],
                "date_created": "2026-01-05T10:00:00Z", "path": "/jav/IPX-580-UC.strm",
                "has_thumb": True, "has_primary": True,
            },
            {
                "id": "v2", "name": "SSIS-816 梦幻共演", "original_title": "", "year": 2023,
                "rating": 8.2, "critic_rating": None, "runtime_ticks": 72000000000,
                "genres": ["剧情", "中文字幕"], "tags": [],
                "studios": ["S1"], "actresses": ["楓カレン", "miru"],
                "date_created": "2026-01-01T10:00:00Z", "path": "/jav/SSIS-816-C.strm",
                "has_thumb": True, "has_primary": True,
            },
        ],
        "activity_logs": [
            {"id": 1, "type": "VideoPlayback", "name": "alice 在 iPhone 上开始播放 IPX-580", "date": "2026-01-05T16:00:00Z"},
            {"id": 2, "type": "VideoPlaybackStopped", "name": "alice 在 iPhone 上停止播放 IPX-580", "date": "2026-01-05T16:12:00Z"},
            {"id": 3, "type": "VideoPlayback", "name": "alice 在 iPhone 上开始播放 SSIS-816", "date": "2026-02-02T17:00:00Z"},
            {"id": 4, "type": "VideoPlaybackStopped", "name": "alice 在 iPhone 上停止播放 SSIS-816", "date": "2026-02-02T17:00:40Z"},
            {"id": 5, "type": "VideoPlayback", "name": "alice 在 iPhone 上开始播放 IPX-580", "date": "2026-02-02T17:02:00Z"},
            {"id": 6, "type": "VideoPlaybackStopped", "name": "alice 在 iPhone 上停止播放 IPX-580", "date": "2026-02-02T17:15:00Z"},
        ],
        "user_played": {},
        "user_favorites": {},
    }


def test_url_normalization_and_secret_redaction():
    assert collector.normalize_emby_base_url("192.168.1.10:8096/") == "http://192.168.1.10:8096"
    assert collector.normalize_emby_base_url("https://emby.demo/emby/") == "https://emby.demo"
    assert collector.sanitize_secret_text("failed token=secret123456!", ["secret123456"]) == "failed token=***!"
    client = collector.EmbyReportClient("192.168.1.10:8096", "secret123456")
    assert client._session.trust_env is False
    client.close()


def test_analyzers_cn_en_and_15_tools_privacy_isolation():
    snap = _sample_main_snapshot()
    report = analyzer_main.analyze_snapshot(snap, year=2026, min_user_minutes=5.0)
    assert set(report["users"].keys()) == {"alice", "bob"}
    # English ActivityLog for bob was parsed cleanly
    assert report["users"]["bob"]["total_hours"] == 1.5

    all_s, _ = analyzer_main.extract_sessions(snap, analyzer_main.CatalogIndex(snap))
    s_cur = [s for s in all_s if s["year"] == 2026]
    report["global"]["mp_ops"] = {
        "has_data": True, "year": 2026, "transfer_total": 120, "transfer_success": 118,
        "transfer_success_pct": 98.3, "volume_label": "1.5 TB", "download_total": 80,
        "sub_completed_total": 12, "ingested_unique_titles": 30, "watched_ingested_count": 18,
        "conversion_pct": 60.0, "untouched_pct": 40.0, "untouched_samples": ["冷门片"],
        "sub_conversion_pct": 75.0, "top_sites": [{"name": "MTeam", "count": 50}],
        "top_categories": [{"name": "电影", "count": 40}], "peak_ingest_month": {"month": 5, "count": 20},
    }

    # Global toolbox has all admin tools including mp_pipeline + concurrent_moments
    tb_g = report_tools.ReportToolbox(
        kind="main", scope="global", scope_user=None, year=2026,
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap,
    )
    g_names = {t["name"] for t in tb_g.tool_schemas()}
    assert {"get_concurrent_moments", "get_mp_pipeline_insights", "compare_users", "get_library_health"} <= g_names
    cm = tb_g.call_tool("get_concurrent_moments", {})
    assert cm["has_data"] is True and cm["peak_concurrency"] == 2
    assert tb_g.call_tool("get_mp_pipeline_insights", {})["transfer_total"] == 120

    # User toolbox MUST NOT register or allow admin tools, and MUST NOT see bob's data
    tb_u = report_tools.ReportToolbox(
        kind="main", scope="user", scope_user="alice", year=2026,
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap,
    )
    u_names = {t["name"] for t in tb_u.tool_schemas()}
    assert "get_concurrent_moments" not in u_names
    assert "get_mp_pipeline_insights" not in u_names
    assert "compare_users" not in u_names
    assert "error" in tb_u.call_tool("get_concurrent_moments", {})
    assert "error" in tb_u.call_tool("get_mp_pipeline_insights", {})
    assert tb_u.call_tool("search_sessions", {"month": "五月"})["matched_count"] >= 0  # malformed arg safe

    sc = tb_u.build_share_card_data({"persona_title": "测试", "hero_headline": "测试", "closing_letter": "寄语"})
    assert len(sc["hourly_bars"]) == 24
    assert re.fullmatch(r"sr-main-user-[0-9a-f]{10}", sc["card_id"])


def test_emby18_share_card_hit_rate_and_render(tmp_path: Path):
    snap = _sample_18_snapshot()
    report = analyzer_18.analyze_emby18_snapshot(snap, year=2026, min_user_minutes=2.0)
    all_s, _ = analyzer_18.extract_sessions18(snap, analyzer_18.Catalog18Index(snap))
    s_cur = [s for s in all_s if s["year"] == 2026]
    tb = report_tools.ReportToolbox(
        kind="emby18", scope="user", scope_user="alice", year=2026,
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap,
    )
    sc = tb.build_share_card_data({"persona_title": "暗夜测试", "hero_headline": "测试", "closing_letter": "寄语"})
    assert len(sc["hourly_bars"]) == 24
    hit_stat = [x for x in sc["stats"] if x["k"] == "一击命中"][0]
    assert hit_stat["v"] == "50.0%"  # 1 of 2 bursts hit on first open

    fb = composer._build_fact_bundle(tb)
    raw_sb = {
        "theme_mood": "noir_rose", "persona_title": "暗夜试映官", "hero_headline": "凌晨档案",
        "hero_deck": "测试导语。",
        "sections": [{"kicker": "第一章", "title": "光谱与取证", "lead": "段落。", "blocks": [
            {"widget": "trait_spectrum"},
            {"widget": "behavior_forensics"},
            {"widget": "next_prescription"},
            {"widget": "share_card"},
        ]}],
        "closing_letter": "明年见。",
    }
    report["users"]["alice"]["storyboard"] = composer.hydrate_storyboard(raw_sb, tb, fb, kind="emby18", scope="user")
    written = renderer.write_all_emby18_reports(report, {}, tmp_path)
    idx_html = (tmp_path / "index.html").read_text(encoding="utf-8")
    assert 'href="admin18_2026.html"' in idx_html
    user_html = (tmp_path / written["users"][0]["rel_path"]).read_text(encoding="utf-8")
    assert "无码/破解占 100%" in user_html
    assert len(re.findall(r'class="sp-wave-bar"', user_html)) == 24
    assert 'id="privacy-toggle" class="privacy-checkbox" checked' in user_html


def test_composer_runtime_tool_calling_and_cache(tmp_path: Path):
    snap = _sample_main_snapshot()
    report = analyzer_main.analyze_snapshot(snap, year=2026, min_user_minutes=5.0)
    all_s, _ = analyzer_main.extract_sessions(snap, analyzer_main.CatalogIndex(snap))
    s_cur = [s for s in all_s if s["year"] == 2026]
    report["global"]["mp_ops"] = {
        "has_data": True, "year": 2026, "transfer_total": 50, "transfer_success": 50,
        "transfer_success_pct": 100.0, "volume_label": "800 GB", "download_total": 30,
        "sub_completed_total": 5, "ingested_unique_titles": 10, "watched_ingested_count": 6,
        "conversion_pct": 60.0, "untouched_pct": 40.0, "untouched_samples": ["冷宫样本"],
        "sub_conversion_pct": 80.0, "top_sites": [{"name": "HDHome", "count": 18}],
        "top_categories": [], "peak_ingest_month": {"month": 5, "count": 12},
    }

    # Fake LangChain LLM supporting bind_tools -> invokes get_day_diary once, then returns JSON
    class FakeLLM:
        def __init__(self):
            self.calls = 0

        def bind_tools(self, tools):
            assert any(t.name == "get_day_diary" for t in tools)
            return self

        async def ainvoke(self, messages):
            self.calls += 1
            has_tool_msg = any(getattr(m, "type", "") == "tool" for m in messages)
            sys_txt = str(getattr(messages[0], "content", ""))
            if "第一阶段" in sys_txt and not has_tool_msg:
                return SimpleNamespace(
                    content="",
                    tool_calls=[{"id": "tc1", "name": "get_day_diary", "args": {"date_str": "2026-05-17"}}],
                )
            if "第一阶段" in sys_txt:
                return SimpleNamespace(
                    content=json.dumps({
                        "theme_mood": "midnight_gold",
                        "persona_title": "双厅放映官",
                        "editorial_angle": "跨屏与多厅并行的私人影院。",
                        "discovered_stories": ["5 月 17 日双人同时在线观看星际穿越与凡人修仙传。"],
                        "featured_dates": ["2026-05-17"],
                        "featured_works": ["星际穿越"],
                        "chapter_plan": [{"kicker": "第一章", "focus": "并发夜", "widgets": ["diary_timeline"]}],
                    }, ensure_ascii=False),
                    tool_calls=[],
                )
            return SimpleNamespace(
                content=json.dumps({
                    "theme_mood": "cinema_amber",
                    "persona_title": f"影院策展人{self.calls}",
                    "hero_headline": "二零二六私人影院年鉴",
                    "hero_deck": "这一年从星际穿越一路看到凡人修仙传，客厅与移动屏幕轮流亮灯。",
                    "sections": [{
                        "kicker": "第一章 · 高光夜",
                        "title": "五月十七日同时开场",
                        "lead": "真实播放记录还原了五月十七日的并发时刻。",
                        "blocks": [
                            {"widget": "cinema_ticket", "hall": "SHIELD 巨幕厅", "seat": "05月17日", "featured": "星际穿越", "tagline": "好片值得反复开灯"},
                            {"widget": "diary_timeline", "date": "2026-05-17", "title": "并发夜日记"},
                            {"widget": "curated_gallery", "title": "年度精选", "items": [{"ref": "星际穿越", "note": "年度代表作"}]},
                            {"widget": "mp_ops_pipeline", "title": "MoviePilot 搬运战绩"},
                            {"widget": "concurrent_gantt", "title": "双厅并发排片"},
                        ],
                    }],
                    "closing_kicker": "2027 观影签",
                    "closing_letter": "明年继续看更多好片。",
                }, ensure_ascii=False),
                tool_calls=[],
            )

    fake_llm = FakeLLM()

    async def _factory():
        async def _close(_):
            return None
        return fake_llm, lambda c: str(c or ""), _close

    runner = composer.HostLLMRunner(llm_factory=_factory)
    stats1 = composer.compose_report_with_host_llm(
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap,
        kind="main", cache_dir=tmp_path, force_refresh=False, llm_runner=runner,
    )
    assert stats1["generated"] == 3 and stats1["fallback"] == 0
    assert stats1["tool_calls"] >= 1  # Global ran Stage 1 runtime tool calling!

    # Render & verify HTML quality, zero external links, zero dup IDs, zero cross-user leaks, valid JS
    out_dir = tmp_path / "html_out"
    written = renderer.write_all_main_reports(report, {}, out_dir)
    idx_html = (out_dir / "index.html").read_text(encoding="utf-8")
    assert 'href="admin_2026.html"' in idx_html
    admin_html = (out_dir / written["admin_rel"]).read_text(encoding="utf-8")
    assert "MoviePilot 搬运战绩" in admin_html and "800 GB" in admin_html and "HDHome" in admin_html
    assert "gantt-wrap" in admin_html

    for f in out_dir.rglob("*.html"):
        txt = f.read_text(encoding="utf-8")
        ext = [u for u in re.findall(r'https?://[^\s"\'<>]+', txt) if "w3.org" not in u]
        assert not ext, f"External URL in {f}: {ext}"
        body = re.sub(r"<style[^>]*>.*?</style>|<script[^>]*>.*?</script>", "", txt, flags=re.S)
        ids = re.findall(r'(?<![a-zA-Z0-9_-])id="([^"]+)"', body)
        dups = {k: v for k, v in Counter(ids).items() if v > 1}
        assert not dups, f"Duplicate IDs in {f}: {dups}"
        for m in re.finditer(r"<script[^>]*>(.*?)</script>", txt, re.S):
            code = m.group(1).strip()
            if not code:
                continue
            with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False) as tf:
                tf.write(code)
                tpath = tf.name
            proc = subprocess.run(["node", "--check", tpath], capture_output=True, text=True)
            Path(tpath).unlink(missing_ok=True)
            assert proc.returncode == 0, proc.stderr

    # Strict cross-user isolation + regression check for dict-shaped contrast_facts never rendering Python repr
    alice_html = (out_dir / "users" / "alice_2026.html").read_text(encoding="utf-8")
    assert "bob" not in alice_html.lower()
    assert 'class="gantt-wrap"' not in alice_html
    assert composer._clean_str_list([
        {"label": "2025年同期", "value": "99.3小时"},
        {"label": "文件转移量", "value": "19.4 TB", "detail": "年度总整理体积。"},
        {"label": "年度首次开场", "value": "23:47", "note": "6月13日首播"},
    ]) == [
        "2025年同期：99.3小时",
        "文件转移量：19.4 TB（年度总整理体积）",
        "年度首次开场：23:47（6月13日首播）",
    ]

    # Second run hits cache with 0 new LLM generations
    stats2 = composer.compose_report_with_host_llm(
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap,
        kind="main", cache_dir=tmp_path, force_refresh=False, llm_runner=runner,
    )
    assert stats2["cache_hits"] == 3 and stats2["generated"] == 0


def test_plugin_lifecycle_security_and_zip(tmp_path: Path):
    # Minimal MoviePilot SDK stubs for importing __init__.py cleanly offline
    saved_modules = {}
    def _stub(name: str, attrs: dict):
        saved_modules[name] = sys.modules.get(name)
        mod = types.ModuleType(name)
        for k, v in attrs.items():
            setattr(mod, k, v)
        sys.modules[name] = mod

    class _DummyPluginBase:
        def __init__(self):
            self._store = {}
            self._data_path = tmp_path / "plugindata"
            self._data_path.mkdir(parents=True, exist_ok=True)
            self.messages = []

        def get_data_path(self):
            return self._data_path

        def get_data(self, key):
            return self._store.get(key)

        def save_data(self, key, value):
            self._store[key] = value

        def post_message(self, **kwargs):
            self.messages.append(kwargs)

    class _DummyHelper:
        def get_services(self):
            return {}

    _stub("app", {})
    _stub("app.schemas", {})
    _stub("app.schemas.types", {"MessageType": SimpleNamespace(Plugin="Plugin")})
    _stub("app.sdk", {})
    _stub("app.sdk.config", {"settings": SimpleNamespace(TZ="Asia/Shanghai", PROJECT_NAME="MoviePilot")})
    _stub("app.sdk.logging", {"logger": SimpleNamespace(info=lambda *a, **k: None, warning=lambda *a, **k: None, error=lambda *a, **k: None)})
    _stub("app.sdk.plugin", {"_PluginBase": _DummyPluginBase})
    _stub("app.sdk.services", {"MediaServerHelper": _DummyHelper})

    try:
        plugin_mod = _load_mod("annualreport_testpkg.__init__", _PLUGIN_DIR / "__init__.py")
        plug = plugin_mod.AnnualReport()
        plug.init_plugin({"enabled": True, "year": 2026, "enable_llm": False, "notify": True})

        form, defaults = plug.get_form()
        assert form and defaults["enable_llm"] is True
        apis = plug.get_api()
        paths = {a["path"] for a in apis}
        assert "/generate" in paths and "/download_zip/{server_slug}/{year}" in paths

        # Mock EmbyReportClient for end-to-end plugin run
        snap = _sample_main_snapshot()
        class FakeClient:
            def collect_main_snapshot(self, **kwargs):
                return snap
            def fetch_posters_base64(self, *a, **k):
                return {}

        res = plug.generate_reports(
            refresh_data=True,
            refresh_llm=False,
            emby_client=FakeClient(),
            mp_ops_override={
                "has_data": True, "year": 2026, "transfer_total": 100, "transfer_success": 99,
                "transfer_success_pct": 99.0, "volume_label": "1.2 TB", "download_total": 60,
                "sub_completed_total": 8, "ingested_unique_titles": 20, "watched_ingested_count": 12,
                "conversion_pct": 60.0, "untouched_pct": 40.0, "untouched_samples": ["冷宫片"],
                "median_ingest_to_watch_days": 2.5,
                "source_channels": [{"source": "智能淘片", "downloads": 10, "unique_titles": 8, "watched_count": 6, "conversion_pct": 75.0}],
                "quality_profile": [{"label": "4K / 2160p", "count": 40, "pct": 66.7}],
                "top_heavy_works": [{"title": "星际穿越", "gb": 88.5, "files": 1, "category": "外语电影"}],
                "top_sites": [{"name": "憨憨", "count": 20}],
            },
        )
        assert res["code"] == 0
        manifest = res["manifest"]
        assert manifest["users_count"] == 2
        assert len(plug.messages) == 1

        # Static fallback (enable_llm=False) MUST still render mp_ops metrics
        resp_html = plug.api_view_report(manifest["server_slug"], 2026, manifest["admin_rel"])
        assert resp_html.status_code == 200
        body_txt = resp_html.body.decode("utf-8")
        assert "智能淘片" in body_txt and "88.5 GB" in body_txt and "4K / 2160p" in body_txt and "憨憨" in body_txt
        assert "X-Content-Type-Options" in resp_html.headers
        assert "Content-Security-Policy" in resp_html.headers

        # Verify excluded_users filters BEFORE analysis AND prunes stale bob_2026.html
        plug.init_plugin({"enabled": True, "year": 2026, "enable_llm": False, "notify": False, "excluded_users": "bob"})
        res2 = plug.generate_reports(
            refresh_data=True,
            refresh_llm=False,
            emby_client=FakeClient(),
            mp_ops_override={"has_data": False},
        )
        assert res2["code"] == 0
        assert res2["manifest"]["users_count"] == 1
        assert [u["username"] for u in res2["manifest"]["users"]] == ["alice"]
        rep_dir = plug._reports_root() / res2["manifest"]["server_slug"] / "2026"
        assert not (rep_dir / "users" / "bob_2026.html").exists()
        assert 'href="admin_2026.html"' in (rep_dir / "index.html").read_text(encoding="utf-8")

        # Word-boundary auto mode detection (FavEmby/David must NOT trigger emby18)
        assert plug._detect_report_mode("FavEmby", "auto") == "main"
        assert plug._detect_report_mode("David", "auto") == "main"
        assert plug._detect_report_mode("私人库", "auto", "Emby18") == "emby18"

        # Verify get_page renders 4 stat cards + member grid
        page = plug.get_page()
        assert page[0]["component"] == "VRow" and len(page[0]["content"]) == 4
        assert any(n.get("component") == "div" and "grid-info-card" in str((n.get("props") or {}).get("class", "")) for n in page)

        # Auth dependency tests: admin passes, non-admin -> 403, missing creds -> 401
        from fastapi import HTTPException
        _stub("app.sdk.security", {
            "verify_resource_token": lambda tok: SimpleNamespace(super_user=(tok == "admin_cookie")) if tok in ("admin_cookie", "user_cookie") else (_ for _ in ()).throw(HTTPException(401, "bad")),
            "verify_token": lambda **kw: SimpleNamespace(super_user=(kw.get("api_key") == "admin_key")) if kw.get("api_key") in ("admin_key", "user_key") else (_ for _ in ()).throw(HTTPException(401, "no cred")),
        })
        def _fake_req(cookies=None, headers=None):
            return SimpleNamespace(cookies=cookies or {}, headers=headers or {}, query_params={})

        assert plugin_mod._require_admin_report_access(_fake_req(cookies={"MoviePilot": "admin_cookie"}), SimpleNamespace()).super_user is True
        with pytest.raises(HTTPException) as ei:
            plugin_mod._require_admin_report_access(_fake_req(cookies={"MoviePilot": "user_cookie"}), SimpleNamespace())
        assert ei.value.status_code == 403
        # POST write guard rejects bare cookie (CSRF protection) and rejects non-admin key
        with pytest.raises(HTTPException) as ei2:
            plugin_mod._require_admin_api_access(_fake_req(cookies={"MoviePilot": "admin_cookie"}), SimpleNamespace())
        assert ei2.value.status_code == 401
        with pytest.raises(HTTPException) as ei3:
            plugin_mod._require_admin_api_access(_fake_req(headers={"x-api-key": "user_key"}), SimpleNamespace())
        assert ei3.value.status_code == 403
        assert plugin_mod._require_admin_api_access(_fake_req(headers={"x-api-key": "admin_key"}), SimpleNamespace()).super_user is True

        # Path traversal & extension safety checks
        with pytest.raises(HTTPException):
            plug._resolve_safe_report_file("../etc", 2026, "admin_2026.html")
        with pytest.raises(HTTPException):
            plug._resolve_safe_report_file(manifest["server_slug"], 2026, "../../etc/passwd")
        with pytest.raises(HTTPException):
            plug._resolve_safe_report_file(manifest["server_slug"], 2026, "secret.json")

        resp_zip = plug.api_download_zip(res2["manifest"]["server_slug"], 2026)
        assert resp_zip.media_type == "application/zip"
    finally:
        for k, prev in saved_modules.items():
            if prev is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = prev


def test_mp_user_closure_identity_graph_pt_growth_and_self_service(tmp_path: Path):
    """Verify v1.1 Emby<->MP user identity graph, per-user MP closure, PT growth, and /my_report isolation."""
    # 1. Identity graph: manual mapping + auto-match + MP channel ID inheritance
    mp_users = [
        {"id": 1, "name": "admin", "is_superuser": True, "identities": {"telegram_userid": "89110715"}},
        {"id": 2, "name": "alice", "is_superuser": False, "identities": {"wechat_userid": "wx_alice"}},
    ]
    aliases, a2e, mp2e, contacts = collector._build_identity_graph(
        ["alice", "bob"],
        mp_users,
        "bob = admin, 豆瓣[BobWish]想看",
    )
    assert mp2e["alice"] == "alice"
    assert mp2e["admin"] == "bob"
    assert a2e["wx_alice"] == "alice"
    assert a2e["89110715"] == "bob"
    assert a2e["豆瓣[bobwish]想看"] == "bob"
    assert contacts["alice"]["wechat_userid"] == "wx_alice"
    assert contacts["bob"]["telegram_userid"] == "89110715"

    # 2. PT growth calculation (filters err_msg & all-zero glitch rows!)
    pt = collector._compute_pt_growth([
        {"domain": "audiences.me", "name": "观众", "upload": 0.0, "download": 0.0, "ratio": 0.0, "seeding": 0, "seeding_size": 0.0, "updated_day": "2026-01-01", "err_msg": "timeout"},
        {"domain": "audiences.me", "name": "观众", "upload": 1 * 1024**4, "download": 0.5 * 1024**4, "ratio": 2.0, "seeding": 100, "seeding_size": 2 * 1024**4, "updated_day": "2026-01-02"},
        {"domain": "audiences.me", "name": "观众", "upload": 3.5 * 1024**4, "download": 1.5 * 1024**4, "ratio": 2.33, "seeding": 150, "seeding_size": 4.2 * 1024**4, "updated_day": "2026-12-20"},
        {"domain": "audiences.me", "name": "观众", "upload": 0.0, "download": 0.0, "ratio": 0.0, "seeding": 0, "seeding_size": 0.0, "updated_day": "2026-12-21"},
    ])
    assert pt is not None and pt["has_data"] is True
    assert pt["upload_delta_tb"] == 2.5
    assert pt["seeding_count"] == 150 and pt["seeding_tb"] == 4.2

    # 2b. Pass 2 MUST NOT hijack manually-bound Emby user, and duplicate alias claim is exclusive
    mp_users_extra = mp_users + [{"id": 3, "name": "bob", "is_superuser": False, "identities": {"telegram_userid": "99999"}}]
    _, _, mp2e_2, contacts_2 = collector._build_identity_graph(
        ["alice", "bob"],
        mp_users_extra,
        {"bob": ["admin"], "alice": ["admin"]},
        channel_auths=[{"channel": "微信", "sender_id": "wx_standalone", "display_name": "wx_standalone", "aliases": []}],
    )
    # `bob` explicitly mapped to `admin` -> `mp_user` `bob` MUST NOT hijack Emby `bob`
    assert mp2e_2.get("bob") is None
    # `alice` claimed `admin` first -> `bob` does NOT get duplicate `admin` telegram contact
    assert mp2e_2["admin"] == "alice"
    assert contacts_2["alice"]["telegram_userid"] == "89110715"
    assert not contacts_2.get("bob", {}).get("telegram_userid")

    # Standalone ChannelAuthorization (not linked to local MP User) still populates push contact when manually mapped
    _, _, _, contacts_3 = collector._build_identity_graph(
        ["bob"],
        [],
        {"bob": ["wx_standalone"]},
        channel_auths=[{"channel": "微信", "sender_id": "wx_standalone", "display_name": "wx_standalone", "aliases": []}],
    )
    assert contacts_3["bob"]["wechat_userid"] == "wx_standalone"

    # EmbyReportClient.get_users() exists and filters disabled users
    cli_u = collector.EmbyReportClient("192.168.1.10:8096", "tok")
    cli_u._get_json = lambda path, params=None: [
        {"Id": "1", "Name": "alice", "Policy": {"IsAdministrator": True, "IsDisabled": False}},
        {"Id": "2", "Name": "disabled_u", "Policy": {"IsDisabled": True}},
    ]
    assert [u["name"] for u in cli_u.get_users()] == ["alice"]
    cli_u.close()

    # 3. End-to-end collect_mp_ops_stats with stubbed app.sdk.queries + aux_data_override
    saved_modules = {}
    def _stub(name: str, attrs: dict):
        saved_modules[name] = sys.modules.get(name)
        mod = types.ModuleType(name)
        for k, v in attrs.items():
            setattr(mod, k, v)
        sys.modules[name] = mod

    def _mk_page(items):
        return SimpleNamespace(items=items, has_next=False)

    transfers = [
        SimpleNamespace(status=True, src_storage="local", dest_storage="u115", downloader="qb", errmsg=None, src_fileitem={"size": 20 * 1024**3}, dest_fileitem=None, title="星际穿越", category="外语电影", type="电影", date="2026-01-08 10:00:00"),
        SimpleNamespace(status=True, src_storage="local", dest_storage="u115", downloader="qb", errmsg=None, src_fileitem={"size": 10 * 1024**3}, dest_fileitem=None, title="盗梦空间", category="外语电影", type="电影", date="2026-06-10 10:00:00"),
        SimpleNamespace(status=True, src_storage="local", dest_storage="storage-abcdef1234567890", downloader="qb", errmsg=None, src_fileitem={"size": 15 * 1024**3}, dest_fileitem=None, title="沙丘", category="外语电影", type="电影", date="2026-03-01 10:00:00"),
        SimpleNamespace(status=False, src_storage="local", dest_storage=None, downloader="qb", errmsg="无法确认目标文件状态：/vol1/secret/movie.mkv", src_fileitem=None, dest_fileitem=None, title="", category="", type="电影", date="2026-04-02 10:00:00"),
    ]
    downloads = [
        SimpleNamespace(torrent_site="观众", downloader="qb", title="星际穿越", username="alice", userid="wx_alice", date="2026-01-08 09:00:00", torrent_name="Interstellar.2160p.HDR"),
        SimpleNamespace(torrent_site="观众", downloader="qb", title="沙丘", username="alice", userid="wx_alice", date="2026-03-01 09:00:00", torrent_name="Dune.2160p.DV"),
        SimpleNamespace(torrent_site="憨憨", downloader="tr", title="盗梦空间", username="猫眼订阅", userid="", date="2026-06-10 09:00:00", torrent_name="Inception.1080p"),
        # Wash-upgrade downloads (pure wash source 订阅助手 + alice best_version=True) MUST be excluded from new-title stats!
        SimpleNamespace(torrent_site="观众", downloader="qb", title="老片洗版4K", username="订阅助手", userid="", date="2026-07-01 09:00:00", torrent_name="Old.2160p.DV"),
        SimpleNamespace(torrent_site="观众", downloader="qb", title="阿凡达洗版", username="alice", userid="wx_alice", date="2026-07-05 09:00:00", torrent_name="Avatar.2160p.DV"),
    ]
    sub_hist = [
        SimpleNamespace(name="沙丘", username="alice", best_version=False, date="2026-03-01 08:00:00"),
        SimpleNamespace(name="老片洗版4K", username="订阅助手", best_version=True, date="2026-07-01 08:00:00"),
        SimpleNamespace(name="阿凡达洗版", username="alice", best_version=True, date="2026-07-05 08:00:00"),
    ]
    active_subs = [
        SimpleNamespace(name="凡人修仙传", username="alice", best_version=False),
        SimpleNamespace(name="在播洗版剧", username="订阅助手", best_version=True),
    ]
    _stub("app", {})
    _stub("app.sdk", {})
    _stub("app.sdk.queries", {
        "DownloadHistoryFilter": lambda: None,
        "MAX_QUERY_PAGE_SIZE": 100,
        "QueryPageRequest": lambda page=1, count=100: (page, count),
        "SubscriptionFilter": lambda: None,
        "SubscriptionHistoryFilter": lambda: None,
        "TransferHistoryFilter": lambda: None,
        "list_download_history": lambda f, r: _mk_page(downloads),
        "list_subscription_history": lambda f, r: _mk_page(sub_hist),
        "list_subscriptions": lambda f, r: _mk_page(active_subs),
        "list_transfer_history": lambda f, r: _mk_page(transfers),
    })
    try:
        mp_ops = collector.collect_mp_ops_stats(
            2026,
            watched_titles={"星际穿越", "盗梦空间"},
            watched_first_dates={"星际穿越": "2026-01-10", "盗梦空间": "2026-06-15"},
            emby_users=["alice", "bob"],
            per_user_watched={
                "alice": {
                    "titles": {"星际穿越", "盗梦空间"},
                    "first_dates": {"星际穿越": "2026-01-10", "盗梦空间": "2026-06-15"},
                    "hours_by_title": {"星际穿越": 2.7, "盗梦空间": 2.0},
                },
                "bob": {
                    "titles": {"星际穿越"},
                    "first_dates": {"星际穿越": "2026-05-17"},
                    "hours_by_title": {"星际穿越": 1.5},
                },
            },
            user_identity_map="bob = admin",
            aux_data_override={
                "mp_users": mp_users,
                "site_userdata_rows": [
                    {"domain": "audiences.me", "name": "观众", "upload": 1 * 1024**4, "download": 0.0, "ratio": 3.0, "seeding": 50, "seeding_size": 1 * 1024**4, "updated_day": "2026-01-01"},
                    {"domain": "audiences.me", "name": "观众", "upload": 3 * 1024**4, "download": 0.5 * 1024**4, "ratio": 3.2, "seeding": 80, "seeding_size": 2 * 1024**4, "updated_day": "2026-12-20"},
                ],
                "inbound_messages": [{"userid": "wx_alice", "channel": "微信", "reg_time": "2026-01-08 22:15:00"}],
                "outbound_message_count": 42,
                "agent_chats": [{"username": "89110715", "channel": "Telegram", "created_at": "2026-02-01 21:00:00"}],
                "site_counts": {"active": 2, "total": 2},
                "site_stats": [
                    {"domain": "audiences.me", "name": "观众", "success": 1000, "fail": 5, "seconds": 1, "lst_state": 0},
                    {"domain": "ourbits.club", "name": "我堡", "success": 800, "fail": 200, "seconds": 5, "lst_state": 1},
                ],
                "download_failures": [{"site_name": "AGSVPT", "error_message": "种子数据有误 https://secret.example/dl?id=1", "retry_count": 1}],
                "pending_queues": {"transfer": 3, "download": 0},
                "plugins_summary": {"enabled": 12, "total": 14},
                "agent_invocations": {"total": 100, "succeeded": 98, "failed": 2},
            },
        )
        assert mp_ops is not None and mp_ops["has_data"] is True
        assert mp_ops["pt_growth"]["upload_delta_tb"] == 2.0
        assert mp_ops["bot_ops"]["inbound_total"] == 1 and mp_ops["bot_ops"]["agent_chat_total"] == 1
        # Verify v1.2 MoviePilot ops health + path/URL/IP/cred redaction + non-overlapping watch/best sites
        oh = mp_ops["ops_health"]
        assert oh["has_data"] is True and oh["transfer_fail_count"] == 1
        assert "/vol1/secret" not in json.dumps(oh, ensure_ascii=False)
        assert "https://secret.example" not in json.dumps(oh, ensure_ascii=False)
        assert oh["site_health"]["watch_sites"][0]["name"] == "我堡"
        assert oh["site_health"]["best_sites"][0]["name"] == "观众"
        assert oh["plugins_enabled"] == 12 and oh["agent_invocations"]["success_pct"] == 98.0
        san = collector._sanitize_ops_reason("连接 192.168.33.120:8080 失败 smb://u:p@10.0.0.1/s passkey=abc123\n第二行隐私")
        assert "192.168.33.120" not in san and "smb://" not in san and "abc123" not in san and "第二行隐私" not in san
        # Privacy: raw channel IDs are masked / resolved to Emby username in bot_ops, and system sources excluded from detected_aliases
        assert mp_ops["bot_ops"]["top_bot_requesters"][0]["actor"] == "alice"
        assert "猫眼订阅" not in mp_ops["detected_aliases"]
        # Wash-upgrade (best_version=True) subscriptions & pure wash sources (订阅助手) excluded from new-title conversion & requests
        assert mp_ops["wash_summary"]["completed_subs"] == 2 and mp_ops["wash_summary"]["active_subs"] == 1
        assert all(sc["source"] != "订阅助手" for sc in mp_ops["source_channels"])
        assert all(ri["label"] != "订阅助手" for ri in mp_ops["requester_impact"])
        assert "老片洗版4K" not in mp_ops["untouched_samples"]
        assert "阿凡达洗版" not in mp_ops["per_user_mp"]["alice"]["abandoned_requests"]
        assert mp_ops["active_subscribe_total"] == 1

        alice_mp = mp_ops["per_user_mp"]["alice"]
        assert alice_mp["linked"] is True and alice_mp["mp_user"] == "alice"
        assert alice_mp["requested_titles_count"] == 2
        assert alice_mp["fulfillment_pct"] == 50.0
        assert "沙丘" in alice_mp["abandoned_requests"]
        assert alice_mp["fastest_watch"] == {"title": "星际穿越", "days": 2}
        # Community impact (bob watched alice's pick 星际穿越) without leaking bob's username!
        assert alice_mp["shared_impact"]["other_viewers_count"] == 1
        assert alice_mp["shared_impact"]["other_viewers_hours"] == 1.5
        assert "bob" not in json.dumps(alice_mp, ensure_ascii=False).lower()

        bob_mp = mp_ops["per_user_mp"]["bob"]
        assert bob_mp["bot_stats"]["agent_chat_sessions"] == 1
        assert bob_mp["hitchhike"]["hitchhike_pct"] == 100.0
        assert "alice" not in json.dumps(bob_mp, ensure_ascii=False).lower()

        # Verify Tool #16 get_user_mp_profile and HTML rendering
        snap = _sample_main_snapshot()
        report = analyzer_main.analyze_snapshot(snap, year=2026, min_user_minutes=5.0)
        all_s, _ = analyzer_main.extract_sessions(snap, analyzer_main.CatalogIndex(snap))
        s_cur = [s for s in all_s if s["year"] == 2026]
        report["global"]["mp_ops"] = {k: v for k, v in mp_ops.items() if k not in {"per_user_mp", "mp_user_to_emby", "emby_to_mp_contact"}}
        report["users"]["alice"]["mp_profile"] = alice_mp

        tb_a = report_tools.ReportToolbox(
            kind="main", scope="user", scope_user="alice", year=2026,
            report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap,
        )
        assert "get_user_mp_profile" in {t["name"] for t in tb_a.tool_schemas()}
        assert tb_a.call_tool("get_user_mp_profile", {})["fulfillment_pct"] == 50.0

        out_dir = tmp_path / "render_v11"
        renderer.write_all_main_reports(report, {}, out_dir)
        alice_html = (out_dir / "users" / "alice_2026.html").read_text(encoding="utf-8")
        assert "MoviePilot 点片与观影档案" in alice_html and "沙丘" in alice_html and "50.0" in alice_html
        assert "bob" not in alice_html.lower()
        admin_html = (out_dir / "admin_2026.html").read_text(encoding="utf-8")
        assert "PT 站点年度上传与保种统计" in admin_html and "+2.0 TB" in admin_html and "全服点片贡献榜" in admin_html
        assert "MoviePilot 系统运维概况" in admin_html and "PT 站点连通健康度" in admin_html and "月度整理入库节奏" in admin_html
        for bad_w in ("账单", "订单", "下单", "采买", "主理人", "下钻", "冷宫", "带货"):
            assert bad_w not in alice_html and bad_w not in admin_html

        # 4. /my_report strict isolation test via plugin instance
        class _DummyPluginBase:
            def __init__(self):
                self._store = {}
                self._data_path = tmp_path / "mp_self"
                self._data_path.mkdir(parents=True, exist_ok=True)
                self.messages = []
            def get_data_path(self):
                return self._data_path
            def get_data(self, key):
                return self._store.get(key)
            def save_data(self, key, value):
                self._store[key] = value
            def post_message(self, **kwargs):
                self.messages.append(kwargs)

        _stub("app.schemas", {})
        _stub("app.schemas.types", {"MessageType": SimpleNamespace(Plugin="Plugin"), "NotificationChannel": SimpleNamespace(Telegram="Telegram", Wechat="Wechat")})
        _stub("app.sdk.config", {"settings": SimpleNamespace(TZ="Asia/Shanghai", PROJECT_NAME="MoviePilot")})
        _stub("app.sdk.logging", {"logger": SimpleNamespace(info=lambda *a, **k: None, warning=lambda *a, **k: None, error=lambda *a, **k: None)})
        _stub("app.sdk.plugin", {"_PluginBase": _DummyPluginBase})
        _notif_confs = [
            SimpleNamespace(id="tg-uuid-1", name="tg", type="telegram", enabled=True),
            SimpleNamespace(id="wx-uuid-1", name="微信", type="wechat", enabled=True),
        ]
        _stub("app.sdk.services", {
            "MediaServerHelper": lambda: SimpleNamespace(get_services=lambda: {}),
            "ServiceConfigHelper": SimpleNamespace(get_notification_configs=lambda: list(_notif_confs)),
        })

        plugin_mod = _load_mod("annualreport_testpkg.__init__", _PLUGIN_DIR / "__init__.py")
        plug = plugin_mod.AnnualReport()
        plug.init_plugin({"enabled": True, "year": 2026, "enable_llm": False, "notify": False})

        class FakeClient:
            def collect_main_snapshot(self, **kwargs):
                return snap
            def fetch_posters_base64(self, *a, **k):
                return {}

        res = plug.generate_reports(refresh_data=True, refresh_llm=False, emby_client=FakeClient(), mp_ops_override=mp_ops)
        assert res["code"] == 0
        # Regular MP user `alice` gets ONLY alice_2026.html
        r_alice = plug.api_my_report(payload=SimpleNamespace(username="alice", super_user=False))
        assert r_alice.status_code == 200
        assert "alice" in r_alice.body.decode("utf-8") and "bob" not in r_alice.body.decode("utf-8").lower()
        # Mapped superuser `admin` -> mapped to `bob` gets bob_2026.html
        r_admin = plug.api_my_report(payload=SimpleNamespace(username="admin", super_user=True))
        assert r_admin.status_code == 200 and "bob" in r_admin.body.decode("utf-8")
        # Unmapped regular MP user `stranger` MUST get 404 (never admin or another user!)
        from fastapi import HTTPException
        with pytest.raises(HTTPException) as ei:
            plug.api_my_report(payload=SimpleNamespace(username="stranger", super_user=False))
        assert ei.value.status_code == 404
        # Same-name MP user `bob` MUST NOT hijack Emby `bob` since Emby `bob` is explicitly claimed by `admin`
        with pytest.raises(HTTPException) as ei_hijack:
            plug.api_my_report(payload=SimpleNamespace(username="bob", super_user=False))
        assert ei_hijack.value.status_code == 404

        def _assert_v3_envelope(resp: dict, expected_success: bool) -> dict:
            assert set(resp.keys()) == {"success", "message", "data"}
            assert isinstance(resp["success"], bool) and resp["success"] is expected_success
            assert isinstance(resp["message"], str)
            return resp

        # Admin batch push sends offline HTML file attachments ONLY to bound users (private_delivery=True, source, str file_path)
        push_res = _assert_v3_envelope(plug.api_push_users(), True)
        assert len(plug.messages) == 2
        by_uid = {m["userid"]: m for m in plug.messages}
        assert by_uid["wx_alice"]["channel"] == "Wechat" and by_uid["wx_alice"]["source"] == "微信"
        assert by_uid["89110715"]["channel"] == "Telegram" and by_uid["89110715"]["source"] == "tg"
        assert by_uid["wx_alice"]["private_delivery"] is True and by_uid["89110715"]["private_delivery"] is True
        assert isinstance(by_uid["wx_alice"]["file_path"], str) and Path(by_uid["wx_alice"]["file_path"]).is_file()
        assert by_uid["wx_alice"]["file_name"] == "alice_2026年度观影报告.html"
        assert isinstance(by_uid["89110715"]["file_path"], str) and Path(by_uid["89110715"]["file_path"]).is_file()
        assert by_uid["89110715"]["file_name"] == "bob_2026年度观影报告.html"

        # Single-user push sends ONLY that member's file, respects preferred channel, rejects invalid channel
        plug.messages.clear()
        single_res = _assert_v3_envelope(plug.api_push_single_user("alice", channel="wechat"), True)
        assert single_res["data"]["username"] == "alice" and len(plug.messages) == 1
        assert plug.messages[0]["userid"] == "wx_alice" and plug.messages[0]["source"] == "微信"
        assert plug.messages[0]["file_name"] == "alice_2026年度观影报告.html"
        _assert_v3_envelope(plug.api_push_single_user("alice", channel="telegram"), False)
        _assert_v3_envelope(plug.api_push_single_user("alice", channel="invalid_ch"), False)
        _assert_v3_envelope(plug.api_push_single_user("nobody"), False)

        # Clear cache & background trigger APIs also return strict v3 3-key envelope
        from unittest.mock import patch

        _assert_v3_envelope(plug.api_clear_cache(), True)
        with patch.object(plug, "_start_background_generation", return_value={"code": 0, "msg": "已启动后台生成"}):
            _assert_v3_envelope(plug.api_generate(), True)
            _assert_v3_envelope(plug.api_rerender(), True)

        # Multi-instance preference & fail-closed when no enabled notification instance exists
        _notif_confs.append(SimpleNamespace(id="wx-uuid-2", name="企微备用", type="wechat", enabled=True))
        assert plug._resolve_notification_source("wechat", {"wechat_notification_id": "wx-uuid-2"}) == "企微备用"
        assert plug._resolve_notification_source("wechat", {"wechat_source": "企微备用"}) == "企微备用"
        saved_confs = list(_notif_confs)
        _notif_confs.clear()
        _assert_v3_envelope(plug.api_push_single_user("alice", channel="wechat"), False)
        _notif_confs.extend(saved_confs)

        # Explicitly mapped inbound WeChat sender populates push contact; unmapped & ClawBot excluded!
        _, _, _, c_inb = collector._build_identity_graph(
            ["liya", "claw", "stranger"],
            [],
            {"liya": ["tassel"], "claw": ["cb_id"]},
            inbound_channel_index={
                "tassel": ("微信", "tassel"),
                "cb_id": ("微信clawbot", "cb_id"),
                "stranger": ("微信", "stranger"),
            },
        )
        assert c_inb["liya"]["wechat_userid"] == "tassel"
        assert "claw" not in c_inb and "stranger" not in c_inb

        # Verify per-card push buttons appear in get_page()
        page_json = json.dumps(plug.get_page(), ensure_ascii=False)
        assert "推送微信" in page_json and "推送 TG" in page_json and "批量推送 (2人)" in page_json

        # 5. VExpansionPanels + per-Emby-user VCombobox dropdown form & merging test
        opts = collector.discover_mp_identity_options(
            2026,
            aux_override={
                "mp_users": mp_users,
                "channel_auths": [{"channel": "微信", "sender_id": "GuoXiYong", "display_name": "GuoXiYong", "aliases": []}],
                "inbound_messages": [{"userid": "ShiZhong", "channel": "微信", "reg_time": "2026-03-01 21:00:00"}],
            },
            extra_requesters=[("豆瓣[tassel]想看", 50), ("猫眼订阅", 99)],
        )
        opt_vals = [o["value"] for o in opts]
        assert "admin" in opt_vals and "alice" in opt_vals
        assert "GuoXiYong" in opt_vals and "豆瓣[tassel]想看" in opt_vals and "ShiZhong" in opt_vals
        assert "猫眼订阅" not in opt_vals  # system sources filtered out of human identity dropdown!

        form_tree, form_defaults = plug.get_form()
        form_json = json.dumps(form_tree, ensure_ascii=False)
        assert "VExpansionPanels" in form_json and "VCombobox" in form_json
        assert "Emby：alice" in form_json and "Emby：bob" in form_json
        assert "猫眼订阅" not in form_json

        # Verify merge_identity_mappings returns structured dict preserving commas inside custom aliases
        fkey_alice = collector.emby_identity_field_key("alice")
        fkey_bob = collector.emby_identity_field_key("bob")
        merged_dict = collector.merge_identity_mappings(
            ["alice", "bob"],
            idmap_fields={
                fkey_alice: [{"title": "alice（MP 账号）", "value": "alice"}, "豆瓣[tassel]想看"],
                fkey_bob: ["admin", "GuoXiYong"],
            },
            raw_text_map="bob = 豆瓣[JackeyXia]想看",
        )
        assert merged_dict["alice"] == ["alice", "豆瓣[tassel]想看"]
        assert merged_dict["bob"] == ["admin", "GuoXiYong", "豆瓣[JackeyXia]想看"]
    finally:
        for k, prev in saved_modules.items():
            if prev is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = prev


def test_emby_49_410_411_playback_activity_compat():
    """Verify Emby 4.9/4.10/4.11+ playback.start/playback.stop, reversed zh-CN stop order, zh-HK/TW/EN, and ItemId resolution."""
    # 1. Parser unit checks across all Emby versions & locales
    cases = [
        # Emby 4.8 zh-CN / zh-TW
        ({"type": "VideoPlayback", "name": "ciel 在 Smart TV Pro 上开始播放 诛仙 - 第 26 集"}, ("ciel", "Smart TV Pro", "开始", "诛仙 - 第 26 集")),
        ({"type": "VideoPlayback", "name": "ciel 在 Smart TV Pro 上開始播放 誅仙 - 第 26 集"}, ("ciel", "Smart TV Pro", "开始", "誅仙 - 第 26 集")),
        ({"type": "VideoPlaybackStopped", "name": "ciel 在 Smart TV Pro 上停止播放 诛仙 - 第 26 集"}, ("ciel", "Smart TV Pro", "停止", "诛仙 - 第 26 集")),
        # Emby 4.9/4.10/4.11 zh-CN (stop order flipped!)
        ({"type": "playback.start", "name": "compat_tester 在 CompatTestTV 上开始播放 “骗骗”喜欢你"}, ("compat_tester", "CompatTestTV", "开始", "“骗骗”喜欢你")),
        ({"type": "playback.stop", "name": "CompatTestTV 上 compat_tester 已停止播放 “骗骗”喜欢你"}, ("compat_tester", "CompatTestTV", "停止", "“骗骗”喜欢你")),
        ({"type": "playback.stop", "name": "Smart TV Pro 上 John Doe 已停止播放 命运石之门 - S0, Ep1 - 横行跋扈的漫游廦"}, ("John Doe", "Smart TV Pro", "停止", "命运石之门 - S0, Ep1 - 横行跋扈的漫游廦")),
        ({"type": "playback.stop", "name": "Apple TV 上 Alice 上 Bob 已停止播放 沙丘"}, ("Alice 上 Bob", "Apple TV", "停止", "沙丘")),
        # Emby 4.9/4.10 zh-HK
        ({"type": "playback.start", "name": "alice 正在 Apple TV 上播放 沙丘"}, ("alice", "Apple TV", "开始", "沙丘")),
        ({"type": "playback.stop", "name": "alice 已在 Apple TV 上完成播放 沙丘"}, ("alice", "Apple TV", "停止", "沙丘")),
        # Emby 4.9/4.10 zh-TW
        ({"type": "playback.start", "name": "bob 正在 Infuse 播放 奧本海默"}, ("bob", "Infuse", "开始", "奧本海默")),
        ({"type": "playback.stop", "name": "bob 已經在 Infuse 停止播放 奧本海默"}, ("bob", "Infuse", "停止", "奧本海默")),
        # Emby 4.8/4.10 en-US
        ({"type": "playback.start", "name": "charlie is playing A Film on Mars on Apple TV"}, ("charlie", "Apple TV", "开始", "A Film on Mars")),
        ({"type": "playback.stop", "name": "charlie has finished playing A Film on Mars on Apple TV"}, ("charlie", "Apple TV", "停止", "A Film on Mars")),
    ]
    for entry, expected in cases:
        assert collector.parse_playback_activity_entry(entry) == expected
    # Non-playback events ignored; ReDoS stress input completes instantly; start event never hits reversed stop regex
    assert collector.parse_playback_activity_entry({"type": "playback.pause", "name": "alice paused"}) is None
    assert collector.parse_playback_activity_entry({"type": "user.authenticated", "name": "alice 已在 Emby 上被验证"}) is None
    assert collector.parse_playback_activity_entry({"type": "playback.start", "name": "Apple TV 上 alice 已停止播放 沙丘"}) is None
    import time as _t
    _t0 = _t.monotonic()
    assert collector.parse_playback_activity_entry({"type": "playback.start", "name": "a" + " " * 2000 + "在" + " " * 2000 + "b"}) is None
    assert _t.monotonic() - _t0 < 0.2

    # Asymmetric item_id & sentinel "0" pairing + Audio/LiveTV non-video filtering
    assert collector.clean_emby_item_id("0") == ""
    assert collector.clean_emby_item_id("46478") == "46478"
    cli_nv = collector.EmbyReportClient("192.168.1.10:8096", "tok")
    cli_nv._get_json = lambda path, params=None: {
        "Items": [
            {"Id": "aud1", "Type": "Audio", "MediaType": "Audio"},
            {"Id": "tv1", "Type": "TvChannel", "MediaType": "Video"},
            {"Id": "vid1", "Type": "Video", "MediaType": "Video"},
        ]
    }
    nv_ids = cli_nv._find_non_video_item_ids(
        [
            {"Type": "playback.start", "ItemId": "aud1"},
            {"Type": "playback.start", "ItemId": "tv1"},
            {"Type": "playback.start", "ItemId": "vid1"},
            {"Type": "playback.start", "ItemId": "deleted_vid"},
            {"Type": "playback.start", "ItemId": "0"},
        ],
        known_video_ids={"46478"},
    )
    assert nv_ids == {"aud1", "tv1"}

    # 2. Mixed 4.8 (2025) + 4.10 (2026) upgrade DB end-to-end session pairing & ItemId resolution
    snap = {
        "server": {"name": "Emby-410", "version": "4.10.3.0"},
        "users": [{"id": "u1", "name": "dong", "is_admin": True}],
        "movies": [
            {"id": "46478", "name": "“骗骗”喜欢你", "type": "Movie", "year": 2024, "rating": 7.2,
             "runtime_ticks": 6000 * 10_000_000, "genres": ["喜剧"], "people": [], "studios": [],
             "locations": ["中国大陆"], "date_created": "2026-01-01T00:00:00Z", "path": "/movies/chinese/a.mkv", "has_poster": True},
        ],
        "series": [
            {"id": "100", "name": "命运石之门", "type": "Series", "year": 2011, "rating": 9.1,
             "runtime_ticks": 1500 * 10_000_000, "genres": ["科幻"], "people": [], "studios": [],
             "locations": ["日本"], "date_created": "2026-01-01T00:00:00Z", "path": "/serials/japanese-cartoon/sg", "has_poster": True},
        ],
        "episodes": [
            {"id": "29426", "name": "横行跋扈的漫游廦", "series_id": "100", "series_name": "命运石之门",
             "season_num": 0, "episode_num": 1, "runtime_ticks": 1440 * 10_000_000},
        ],
        "activity_logs": [
            # 2025 legacy Emby 4.8 logs
            {"type": "VideoPlayback", "name": "dong 在 SHIELD 上开始播放 “骗骗”喜欢你", "date": "2025-05-01T12:00:00Z", "user_id": "1", "item_id": ""},
            {"type": "VideoPlaybackStopped", "name": "dong 在 SHIELD 上停止播放 “骗骗”喜欢你", "date": "2025-05-01T13:00:00Z", "user_id": "1", "item_id": ""},
            # 2026 Emby 4.10.3.0 logs (playback.start / playback.stop + reversed zh-CN stop + S0, Ep1 + ItemId)
            {"type": "playback.start", "name": "dong 在 Apple TV 上开始播放 “骗骗”喜欢你", "date": "2026-03-10T12:00:00Z", "user_id": "1", "item_id": "46478"},
            {"type": "playback.stop", "name": "Apple TV 上 dong 已停止播放 “骗骗”喜欢你", "date": "2026-03-10T13:30:00Z", "user_id": "1", "item_id": "46478"},
            {"type": "playback.start", "name": "dong 在 Apple TV 上开始播放 命运石之门 - S0, Ep1 - 横行跋扈的漫游廦", "date": "2026-03-11T14:00:00Z", "user_id": "1", "item_id": "29426"},
            {"type": "playback.stop", "name": "Apple TV 上 dong 已停止播放 命运石之门 - S0, Ep1 - 横行跋扈的漫游廦", "date": "2026-03-11T14:24:00Z", "user_id": "1", "item_id": "29426"},
        ],
        "user_played": {},
        "user_favorites": {},
    }
    report = analyzer_main.analyze_snapshot(snap, year=2026, min_user_minutes=5.0)
    assert report["global"]["total_hours"] == 1.9  # 1.5h + 0.4h
    assert "dong" in report["users"]
    u_movies = {w["title"]: w for w in report["users"]["dong"]["top_movies"]}
    u_series = {w["title"]: w for w in report["users"]["dong"]["top_series"]}
    assert "“骗骗”喜欢你" in u_movies and u_movies["“骗骗”喜欢你"]["item_id"] == "46478"
    assert "命运石之门" in u_series and u_series["命运石之门"]["item_id"] == "100"
    # Confirm 2025 (4.8) & 2026 (4.10) sessions both paired cleanly in raw extract_sessions
    # Also verify asymmetric item_id (start has id, stop has "0") still pairs cleanly!
    snap_asym = dict(snap)
    snap_asym["activity_logs"] = list(snap["activity_logs"]) + [
        {"type": "playback.start", "name": "dong 在 Apple TV 上开始播放 “骗骗”喜欢你", "date": "2026-03-12T10:00:00Z", "user_id": "1", "item_id": "46478"},
        {"type": "playback.stop", "name": "Apple TV 上 dong 已停止播放 “骗骗”喜欢你", "date": "2026-03-12T10:30:00Z", "user_id": "1", "item_id": "0"},
    ]
    cat = analyzer_main.CatalogIndex(snap_asym)
    all_s, _ = analyzer_main.extract_sessions(snap_asym, cat)
    assert sum(1 for s in all_s if s["year"] == 2025) == 1
    assert sum(1 for s in all_s if s["year"] == 2026) == 3

    # 3. Emby18 analyzer also supports 4.10 playback.start / playback.stop + ItemId
    snap18 = {
        "server": {"name": "Emby18", "version": "4.10.3.0"},
        "users": [{"id": "u1", "name": "dong"}],
        "boxsets": {},
        "movies": [
            {"id": "m99", "name": "SSIS-888 标题", "year": 2025, "rating": 8.5, "runtime_ticks": 7200 * 10_000_000,
             "genres": ["剧情"], "tags": ["中字"], "actresses": ["三上悠亚"], "studios": ["S1"], "path": "/av/SSIS-888.mp4", "has_thumb": True},
        ],
        "activity_logs": [
            {"type": "playback.start", "name": "dong 在 iPhone 上开始播放 SSIS-888 标题", "date": "2026-04-01T15:00:00Z", "user_id": "1", "item_id": "m99"},
            {"type": "playback.stop", "name": "iPhone 上 dong 已停止播放 SSIS-888 标题", "date": "2026-04-01T15:20:00Z", "user_id": "1", "item_id": "m99"},
        ],
        "user_played": {},
        "user_favorites": {},
    }
    rep18 = analyzer_18.analyze_emby18_snapshot(snap18, year=2026, min_user_minutes=5.0)
    assert "dong" in rep18["users"] and rep18["global"]["deep_hours"] >= 0.3


def test_v140_visual_first_contrast_cards_rings_and_history_strip(tmp_path: Path):
    """Verify v1.4.0 visual-first UI upgrades across Main and 18+ renderers & composer."""
    # 1. Structured contrast_facts parsing (compare bar, metric tile, string auto-promotion, note fallback)
    parsed = composer._clean_contrast_facts([
        {"label": "屏端占比", "left_label": "大屏", "left_val": "72%", "right_label": "移动", "right_val": "28%", "left_pct": 120},
        {"label": "2025 同期", "value": "99.3h", "delta": "-45.6%", "detail": "同比波动"},
        "入库观看率：64.2%（高于全服均值）",
        "深夜观影集中在周五和周六",
    ])
    assert len(parsed) == 4
    assert parsed[0]["mode"] == "compare" and parsed[0]["left_pct"] == 92
    assert parsed[1] == {"mode": "metric", "label": "2025 同期", "value": "99.3h", "detail": "同比波动", "delta": "-45.6%"}
    assert parsed[2] == {"mode": "metric", "label": "入库观看率", "value": "64.2%", "detail": "高于全服均值", "delta": ""}
    assert parsed[3]["mode"] == "note"

    # 2. Findings with metric badge + tightened prose limits
    cleaned_f = composer._clean_findings([
        {"title": "新片转化偏低", "metric": "38.2%", "body": "a" * 90},
    ])
    assert cleaned_f[0]["metric"] == "38.2%"
    assert len(cleaned_f[0]["body"]) <= 64

    # 3. Render Main global + user with visual widgets & verify zero notice-box prose
    snap = _sample_main_snapshot()
    report = analyzer_main.analyze_snapshot(snap, year=2026, min_user_minutes=5.0)
    all_s, _ = analyzer_main.extract_sessions(snap, analyzer_main.CatalogIndex(snap))
    s_cur = [s for s in all_s if s["year"] == 2026]

    tb_u = report_tools.ReportToolbox(
        kind="main", scope="user", scope_user="alice", year=2026,
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap,
    )
    fb_u = composer._build_fact_bundle(tb_u)
    raw_u = {
        "theme_mood": "midnight_gold",
        "persona_title": "深夜影迷",
        "hero_headline": "全年银幕清单",
        "hero_deck": "超长导语" * 30,
        "sections": [{
            "kicker": "第一章",
            "title": "视觉对比",
            "lead": "超长段落" * 30,
            "blocks": [
                {"widget": "contrast_facts", "items": [
                    {"label": "电影 vs 剧集", "left_label": "电影", "left_val": "65%", "right_label": "剧集", "right_val": "35%", "left_pct": 65},
                    {"label": "2025 同期", "value": "99.3h", "delta": "-45.6%"},
                    "旧版纯文本提示",
                ]},
                {"widget": "monthly_chart"},
                {"widget": "hourly_clock"},
                {"widget": "behavior_forensics"},
            ],
        }],
        "closing_letter": "来年继续看。" * 25,
    }
    sb_u = composer.hydrate_storyboard(raw_u, tb_u, fb_u, kind="main", scope="user")
    assert len(sb_u["hero_deck"]) <= 68
    assert len(sb_u["sections"][0]["lead"]) <= 56
    assert len(sb_u["closing_letter"]) <= 72
    report["users"]["alice"]["storyboard"] = sb_u

    tb_g = report_tools.ReportToolbox(
        kind="main", scope="global", scope_user=None, year=2026,
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap,
    )
    fb_g = composer._build_fact_bundle(tb_g)
    raw_g = {
        "theme_mood": "midnight_gold",
        "persona_title": "全服总览",
        "hero_headline": "年度影院看板",
        "hero_deck": "全年片库视觉总览。",
        "sections": [{
            "kicker": "第一章",
            "title": "片库覆盖与发现",
            "lead": "",
            "blocks": [
                {"widget": "library_health"},
                {"widget": "findings_ops", "findings": [
                    {"title": "科幻领跑", "metric": "72%", "body": "高分科幻影片占绝对主力。"},
                ], "suggestions": ["补充年度高分纪录片"]},
            ],
        }],
        "closing_letter": "明年见。",
    }
    report["global"]["storyboard"] = composer.hydrate_storyboard(raw_g, tb_g, fb_g, kind="main", scope="global")

    out_main = tmp_path / "main"
    written_m = renderer.write_all_main_reports(report, {}, out_main)
    alice_html = (out_main / [u["rel_path"] for u in written_m["users"] if u["username"] == "alice"][0]).read_text(encoding="utf-8")
    admin_html = (out_main / written_m["admin_rel"]).read_text(encoding="utf-8")

    assert 'class="fact-compare-card"' in alice_html
    assert 'class="fact-metric-card"' in alice_html
    assert 'class="fact-delta num"' in alice_html
    assert 'class="history-strip"' in alice_html
    assert 'class="notice-box"' not in alice_html
    assert "{'label'" not in alice_html
    assert 'class="ring-tile"' in admin_html
    assert 'class="ring-svg"' in admin_html
    assert 'class="finding-metric num"' in admin_html
    assert 'class="ops-grid"' in admin_html

    # 4. Render 18+ global + user with visual rings & history-strip
    snap18 = _sample_18_snapshot()
    rep18 = analyzer_18.analyze_emby18_snapshot(snap18, year=2026, min_user_minutes=2.0)
    s18_all, _ = analyzer_18.extract_sessions18(snap18, analyzer_18.Catalog18Index(snap18))
    s18_cur = [s for s in s18_all if s["year"] == 2026]
    tb18_g = report_tools.ReportToolbox(
        kind="emby18", scope="global", scope_user=None, year=2026,
        report=rep18, sessions_cur=s18_cur, sessions_prev=[], snapshot=snap18,
    )
    fb18_g = composer._build_fact_bundle(tb18_g)
    raw18_g = {
        "theme_mood": "noir_rose",
        "persona_title": "暗夜总览",
        "hero_headline": "年度私密看板",
        "hero_deck": "精炼视觉总览。",
        "sections": [{
            "kicker": "第一章",
            "title": "馆藏覆盖",
            "lead": "",
            "blocks": [
                {"widget": "library_health"},
                {"widget": "contrast_facts", "items": ["平均时长：12.5m（同比+8%）"]},
            ],
        }],
        "closing_letter": "来年再会。",
    }
    rep18["global"]["storyboard"] = composer.hydrate_storyboard(raw18_g, tb18_g, fb18_g, kind="emby18", scope="global")
    out_18 = tmp_path / "emby18"
    written_18 = renderer.write_all_emby18_reports(rep18, {}, out_18)
    admin18_html = (out_18 / written_18["admin_rel"]).read_text(encoding="utf-8")
    assert 'class="ring-tile"' in admin18_html
    assert 'class="fact-metric-card"' in admin18_html
    assert 'class="notice-box"' not in admin18_html

    # 5. Edge-case regressions from cold audit:
    # 5a. Malformed left_pct (inf/-inf/nan/bool/"72%"/-50/"abc") never throws OverflowError
    edge_facts = composer._clean_contrast_facts([
        {"label": "Inf", "left_label": "A", "left_val": 0, "right_label": "B", "right_val": 10, "left_pct": float("inf")},
        {"label": "NegInf", "left_label": "A", "left_val": "1", "right_label": "B", "right_val": "2", "left_pct": "-inf"},
        {"label": "NaN", "left_label": "A", "left_val": "1", "right_label": "B", "right_val": "2", "left_pct": float("nan")},
        {"label": "PctStr", "left_label": "A", "left_val": "72%", "right_label": "B", "right_val": "28%", "left_pct": "72%"},
        {"label": "BoolVal", "left_label": "A", "left_val": "1", "right_label": "B", "right_val": "2", "left_pct": True},
        {"label": "NegClamp", "left_label": "A", "left_val": "1", "right_label": "B", "right_val": "2", "left_pct": -50},
        {"label": "BadStr", "left_label": "A", "left_val": "1", "right_label": "B", "right_val": "2", "left_pct": "abc"},
    ], limit=10)
    assert edge_facts[0]["left_pct"] == 50 and edge_facts[0]["left_val"] == "0"
    assert edge_facts[1]["left_pct"] == 50
    assert edge_facts[2]["left_pct"] == 50
    assert edge_facts[3]["left_pct"] == 72
    assert edge_facts[4]["left_pct"] == 50
    assert edge_facts[5]["left_pct"] == 8
    assert edge_facts[6]["left_pct"] == 50

    # 5b. Falsy 0 values preserved in metric cards & findings; timestamps/ratios not split by _METRIC_LINE_RE
    zero_and_time = composer._clean_contrast_facts([
        {"label": "失败次数", "value": 0, "delta": 0},
        "最晚观影时间 03:45",
        "电影剧集比 3:2",
        "文件转移量：19.4 TB（全年）",
    ], limit=10)
    assert zero_and_time[0] == {"mode": "metric", "label": "失败次数", "value": "0", "detail": "", "delta": "0"}
    assert zero_and_time[1] == {"mode": "note", "text": "最晚观影时间 03:45"}
    assert zero_and_time[2] == {"mode": "note", "text": "电影剧集比 3:2"}
    assert zero_and_time[3] == {"mode": "metric", "label": "文件转移量", "value": "19.4 TB", "detail": "全年", "delta": ""}

    zero_finding = composer._clean_findings([{"title": "失败数", "metric": 0, "body": "零失败"}])
    assert zero_finding[0]["metric"] == "0"

    # 5c. XSS escaping in contrast_facts & findings_ops + 0% ring_gauge omits stray arc
    xss_rep = analyzer_main.analyze_snapshot(snap, year=2026, min_user_minutes=5.0)
    xss_rep["global"]["storyboard"] = {
        "theme_mood": "midnight_gold", "persona_title": "安全", "hero_headline": "测试", "hero_deck": "测试",
        "sections": [{"kicker": "1", "title": "XSS", "lead": "", "blocks": [
            {"widget": "contrast_facts", "items": [
                {"mode": "metric", "label": "<script>x</script>", "value": "1", "delta": "", "detail": "<img onerror=1>"},
                {"mode": "compare", "label": "C", "left_label": "L", "left_val": "1", "right_label": "R", "right_val": "2", "left_pct": 50},
            ]},
            {"widget": "findings_ops", "findings": [{"title": "<b>T</b>", "metric": "<svg/onload=1>", "body": "ok"}], "suggestions": []},
            {"widget": "library_health"},
        ]}],
        "closing_kicker": "签", "closing_letter": "好",
    }
    xss_rep["global"]["library"]["added_movies"] = 10
    xss_rep["global"]["library"]["added_movies_watched"] = 0
    out_xss = tmp_path / "xss"
    w_xss = renderer.write_all_main_reports(xss_rep, {}, out_xss)
    xss_html = (out_xss / w_xss["admin_rel"]).read_text(encoding="utf-8")
    assert "<script>x</script>" not in xss_html and "&lt;script&gt;x&lt;/script&gt;" in xss_html
    assert "<svg/onload=1>" not in xss_html
    # 0% ring omits ring-arc (so 3 of 4 rings have arcs, not 4)
    assert 'stroke-dasharray="0.0 163.36"' not in xss_html

    # 5d. 18+ library_health without `bursts` (or bursts=None) does not raise UndefinedError; 18+ user history-strip & mini-meter render
    from jinja2 import DictLoader, Environment, select_autoescape
    env18 = Environment(loader=DictLoader(templates_18.TEMPLATES_18), autoescape=select_autoescape(["html", "xml"]))
    render_18_block = env18.get_template("macros.html").module.render_18_block
    lib_only_scope = {"year": 2026, "library": {"movies_total": 100, "browsed_unique": 40, "deep_watched_unique": 25, "deep_coverage_pct": 25.0, "added_cur": 20, "added_watched": 10}}
    html_no_bursts = str(render_18_block({"widget": "library_health"}, lib_only_scope, {}, {}, True, None))
    assert html_no_bursts.count('class="ring-tile"') == 3
    html_none_bursts = str(render_18_block({"widget": "library_health"}, {**lib_only_scope, "bursts": None}, {}, {}, True, None))
    assert html_none_bursts.count('class="ring-tile"') == 3

    rep18_nb = analyzer_18.analyze_emby18_snapshot(snap18, year=2026, min_user_minutes=2.0)
    rep18_nb["global"]["storyboard"] = {
        "theme_mood": "noir_rose", "persona_title": "全览", "hero_headline": "全览", "hero_deck": "全览",
        "sections": [{"kicker": "1", "title": "覆盖", "lead": "", "blocks": [{"widget": "library_health"}]}],
        "closing_kicker": "签", "closing_letter": "好",
    }
    rep18_nb["users"]["alice"]["userdata_summary"] = {"all_time_played": 12, "favorites_count": 3}
    rep18_nb["users"]["alice"]["storyboard"] = {
        "theme_mood": "noir_rose", "persona_title": "个人", "hero_headline": "个人", "hero_deck": "个人",
        "sections": [{"kicker": "1", "title": "习惯", "lead": "", "blocks": [
            {"widget": "behavior_forensics", "data": {
                "has_data": True,
                "mouth_tags": [{"tag": "剧情", "previews": 4, "deeps": 1, "drop_pct": 80.0}],
                "body_tags": [{"tag": "经典", "previews": 1, "deeps": 5, "retention_pct": 83.3}],
            }},
        ]}],
        "closing_kicker": "签", "closing_letter": "好",
    }
    out_18_nb = tmp_path / "emby18_nb"
    w18_nb = renderer.write_all_emby18_reports(rep18_nb, {}, out_18_nb)
    u18_html = (out_18_nb / w18_nb["users"][0]["rel_path"]).read_text(encoding="utf-8")
    assert 'class="history-strip"' in u18_html
    assert 'class="mini-meter-fill"' in u18_html and "4试/1深" in u18_html and "5深/1试" in u18_html

    # 5e. SVG peak label boundary alignment (h=0 -> start, h=23 -> end; empty/zero draws no peak label)
    svg_h0 = renderer._svg_hourly_main([5.0] + [0.0] * 23)
    svg_h23 = renderer._svg_hourly_main([0.0] * 23 + [125.4])
    svg_h_zero = renderer._svg_hourly_main([0.0] * 24)
    assert 'text-anchor="start">00:00 · 5.0h</text>' in svg_h0
    assert 'text-anchor="end">23:00 · 125.4h</text>' in svg_h23
    assert "· 0.0h</text>" not in svg_h_zero
    svg_h23_18 = renderer._svg_hourly18([0.0] * 23 + [42.0])
    assert 'text-anchor="end">23:00 · 42.0h</text>' in svg_h23_18
    assert ">12.5h</text>" in renderer._svg_monthly_main(
        [{"month": m, "hours": 12.5 if m == 12 else 0.0, "prev_hours": 0.0, "sessions": 1, "prev_sessions": 0} for m in range(1, 13)],
        2026, 2025, "g1",
    )

    # 5f. Version parity
    pkg_json = json.loads((_PLUGIN_DIR.parents[1] / "package.v3.json").read_text(encoding="utf-8"))
    init_src = (_PLUGIN_DIR / "__init__.py").read_text(encoding="utf-8")
    assert pkg_json["AnnualReport"]["version"] == "1.6.0"
    assert 'plugin_version = "1.6.0"' in init_src
    assert composer.STAGE2_PROMPT_VERSION == "mp_stage2_v3"


def test_v150_custom_llm_model_thinking_level_and_cache_invalidation(tmp_path: Path):
    import asyncio
    from unittest.mock import patch

    # 1. HostLLMRunner forwards custom model & thinking_level to LLMHelper.get_llm
    recorded_kwargs = []

    class _FakeLLM:
        model = "claude-opus-4-6"

    class _FakeLLMHelper:
        @classmethod
        async def get_llm(cls, **kwargs):
            recorded_kwargs.append(kwargs)
            return _FakeLLM()

        @staticmethod
        def extract_text_content(c):
            return str(c or "")

        @staticmethod
        async def close_llm(_llm):
            return True

    fake_helper_mod = types.ModuleType("app.agent.llm.helper")
    fake_helper_mod.LLMHelper = _FakeLLMHelper
    saved = {k: sys.modules.get(k) for k in ("app.agent", "app.agent.llm", "app.agent.llm.helper")}
    sys.modules["app.agent"] = types.ModuleType("app.agent")
    sys.modules["app.agent.llm"] = types.ModuleType("app.agent.llm")
    sys.modules["app.agent.llm.helper"] = fake_helper_mod
    try:
        r_custom = composer.HostLLMRunner(llm_model={"title": "claude-opus-4-6", "value": "claude-opus-4-6"}, llm_thinking_level="high")
        asyncio.run(r_custom._acquire_host_llm())
        r_default = composer.HostLLMRunner(llm_model="", llm_thinking_level="bad_level")
        asyncio.run(r_default._acquire_host_llm())
    finally:
        for k, prev in saved.items():
            if prev is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = prev

    assert recorded_kwargs[0] == {"streaming": False, "thinking_level": "high", "model": "claude-opus-4-6"}
    assert recorded_kwargs[1] == {"streaming": False, "thinking_level": "auto"}

    # 2. Switching llm_model invalidates stage1/stage2 cache automatically
    snap = _sample_main_snapshot()
    report = analyzer_main.analyze_snapshot(snap, year=2026, min_user_minutes=5.0)
    all_s, _ = analyzer_main.extract_sessions(snap, analyzer_main.CatalogIndex(snap))
    s_cur = [s for s in all_s if s["year"] == 2026]

    calls = {"n": 0}

    class _FakeSBLLM:
        async def ainvoke(self, messages):
            calls["n"] += 1
            sys_txt = str(getattr(messages[0], "content", ""))
            if "第一阶段" in sys_txt:
                return SimpleNamespace(content=json.dumps({
                    "theme_mood": "midnight_gold", "persona_title": "观影官", "editorial_angle": "主线",
                    "discovered_stories": ["故事1"], "featured_dates": ["2026-05-17"],
                    "featured_works": ["星际穿越"], "chapter_plan": [{"kicker": "一", "focus": "夜", "widgets": []}],
                }, ensure_ascii=False), tool_calls=[])
            return SimpleNamespace(content=json.dumps({
                "theme_mood": "cinema_amber", "persona_title": f"影院策展人{calls['n']}",
                "hero_headline": "年鉴", "hero_deck": "摘要",
                "sections": [{"kicker": "一", "title": "高光", "lead": "引语", "blocks": []}],
                "closing_kicker": "签", "closing_letter": "好",
            }, ensure_ascii=False), tool_calls=[])

    async def _factory():
        async def _close(_m):
            return None
        return _FakeSBLLM(), (lambda c: str(c or "")), _close

    cache_dir = tmp_path / "llm_cache"
    cache_dir.mkdir()
    st1 = composer.compose_report_with_host_llm(
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap, kind="main",
        cache_dir=cache_dir, llm_runner=composer.HostLLMRunner(llm_factory=_factory),
        llm_model="model-a", llm_thinking_level="auto",
    )
    assert st1["generated"] > 0 and st1["cache_hits"] == 0
    # Same model hits cache
    st2 = composer.compose_report_with_host_llm(
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap, kind="main",
        cache_dir=cache_dir, llm_runner=composer.HostLLMRunner(llm_factory=_factory),
        llm_model="model-a", llm_thinking_level="auto",
    )
    assert st2["cache_hits"] == st1["generated"] and st2["generated"] == 0
    # Different model misses cache and regenerates
    st3 = composer.compose_report_with_host_llm(
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap, kind="main",
        cache_dir=cache_dir, llm_runner=composer.HostLLMRunner(llm_factory=_factory),
        llm_model="model-b", llm_thinking_level="high",
    )
    assert st3["generated"] > 0 and st3["cache_hits"] == 0

    # 3. AnnualReport.get_form() exposes VCombobox llm_model & VSelect llm_thinking_level with expected defaults
    saved_modules: dict = {}

    def _stub(name: str, attrs: dict):
        saved_modules[name] = sys.modules.get(name)
        m = types.ModuleType(name)
        for k, v in attrs.items():
            setattr(m, k, v)
        sys.modules[name] = m

    class _DummyPluginBase:
        def __init__(self):
            self._store = {}
            self._data_path = tmp_path / "ar_form"
            self._data_path.mkdir(parents=True, exist_ok=True)
        def get_data_path(self):
            return self._data_path
        def get_data(self, key):
            return self._store.get(key)
        def save_data(self, key, value):
            self._store[key] = value

    try:
        _stub("app.schemas", {})
        _stub("app.schemas.types", {"MessageType": SimpleNamespace(Plugin="Plugin"), "NotificationChannel": SimpleNamespace(Telegram="Telegram", Wechat="Wechat")})
        _stub("app.sdk.config", {"settings": SimpleNamespace(TZ="Asia/Shanghai", PROJECT_NAME="MoviePilot")})
        _stub("app.sdk.logging", {"logger": SimpleNamespace(info=lambda *a, **k: None, warning=lambda *a, **k: None, error=lambda *a, **k: None)})
        _stub("app.sdk.plugin", {"_PluginBase": _DummyPluginBase})
        _stub("app.sdk.services", {"MediaServerHelper": lambda: SimpleNamespace(get_services=lambda: {})})
        plugin_mod = _load_mod("annualreport_testpkg.__init__", _PLUGIN_DIR / "__init__.py")
        ar = plugin_mod.AnnualReport()
        ar.init_plugin({"enabled": True, "llm_model": {"title": "claude-opus-4-6", "value": "claude-opus-4-6"}, "llm_thinking_level": "high"})
        assert ar._llm_model == "claude-opus-4-6" and ar._llm_thinking_level == "high"
        with patch.object(plugin_mod, "_discover_host_llm_models", return_value=(["gpt-5", "claude-opus-4-6"], "gpt-5")):
            form, defaults = ar.get_form()
        form_json = json.dumps(form, ensure_ascii=False)
        assert '"component": "VCombobox"' in form_json
        assert '"model": "llm_model"' in form_json
        assert '"model": "llm_thinking_level"' in form_json
        assert "claude-opus-4-6" in form_json
        assert defaults["llm_model"] == ""
        assert defaults["llm_thinking_level"] == "auto"
    finally:
        for k, prev in saved_modules.items():
            if prev is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = prev


def test_v160_all_tiers_stage1_and_stage3_editorial_self_repair(tmp_path: Path):
    snap = _sample_main_snapshot()
    report = analyzer_main.analyze_snapshot(snap, year=2026, min_user_minutes=5.0)
    all_s, _ = analyzer_main.extract_sessions(snap, analyzer_main.CatalogIndex(snap))
    s_cur = [s for s in all_s if s["year"] == 2026]

    # 确认样本用户属于轻量档位（ticket/postcard，过去会跳过第一阶段工具调研）
    for uname, udata in report["users"].items():
        assert composer._classify_tier("main", "user", udata) in ("ticket", "postcard")

    stage1_targets = []
    stage3_called = []

    class _Fake3StageLLM:
        def bind_tools(self, _tools):
            return self

        async def ainvoke(self, messages):
            sys_txt = str(getattr(messages[0], "content", ""))
            user_txt = str(getattr(messages[1], "content", ""))
            if "第一阶段" in sys_txt:
                stage1_targets.append(user_txt[:60])
                return SimpleNamespace(content=json.dumps({
                    "theme_mood": "midnight_gold",
                    "persona_title": "深夜独行客",
                    "editorial_angle": "聚焦五月高光夜。",
                    "discovered_stories": ["五月十七日一口气刷完星际穿越。"],
                    "featured_dates": ["2026-05-17"],
                    "featured_works": ["星际穿越"],
                    "chapter_plan": [{"kicker": "一", "focus": "夜", "widgets": ["diary_timeline"]}],
                }, ensure_ascii=False), tool_calls=[])
            if "第三阶段" in sys_txt:
                stage3_called.append(True)
                return SimpleNamespace(content=json.dumps({
                    "theme_mood": "cinema_amber",
                    "persona_title": f"深夜观影人{len(stage3_called)}",
                    "hero_headline": "二零二六观影记录",
                    "hero_deck": "真实记录全年最沉浸的夜晚。",
                    "sections": [{
                        "kicker": "第一章",
                        "title": "五月十七日高光夜",
                        "lead": "",
                        "blocks": [
                            {"widget": "diary_timeline", "date": "2026-05-17", "title": "高光夜实录"},
                            {"widget": "curated_gallery", "title": "年度片单", "items": [{"ref": "星际穿越", "note": "科幻经典"}]},
                            {"widget": "leaderboard", "caption": "成员概览", "user_notes": {"alice": "重度影迷"}},
                        ],
                    }],
                    "closing_kicker": "2027 观影签",
                    "closing_letter": "来年继续看真正想看的好片。",
                }, ensure_ascii=False), tool_calls=[])
            # 第二阶段故意输出违禁套话 + 幻觉日期 + 幻觉作品，触发第三阶段自动返修
            return SimpleNamespace(content=json.dumps({
                "theme_mood": "cinema_amber",
                "persona_title": "光影之旅主理人",
                "hero_headline": "视觉盛宴大盘点",
                "hero_deck": "这是一场不容错过的光影之旅。",
                "sections": [{
                    "kicker": "第一章",
                    "title": "搬运与消化",
                    "lead": "",
                    "blocks": [
                        {"widget": "diary_timeline", "date": "2026-01-02", "title": "编造的日期"},
                        {"widget": "curated_gallery", "title": "片单", "items": [{"ref": "不存在的电影XYZ", "note": "瞎编"}]},
                    ],
                }],
                "closing_kicker": "签",
                "closing_letter": "继续下单好片。",
            }, ensure_ascii=False), tool_calls=[])

    async def _factory():
        async def _close(_m):
            return None
        return _Fake3StageLLM(), (lambda c: str(c or "")), _close

    cache_dir = tmp_path / "llm_v160"
    cache_dir.mkdir()
    st = composer.compose_report_with_host_llm(
        report=report,
        sessions_cur=s_cur,
        sessions_prev=[],
        snapshot=snap,
        kind="main",
        cache_dir=cache_dir,
        llm_runner=composer.HostLLMRunner(llm_factory=_factory),
    )

    # 1. 所有轻量用户 + 全局均执行了第一阶段深挖
    assert st["stage1_generated"] == len(report["users"]) + 1
    assert len(stage1_targets) == len(report["users"]) + 1
    # 2. 第三阶段大模型质量审校成功触发并修复全部问题（清除了套话与幻觉日期/作品）
    assert st["stage3_repaired"] == len(report["users"]) + 1
    assert len(stage3_called) == len(report["users"]) + 1
    g_sb = report["global"]["storyboard"]
    assert "光影之旅" not in g_sb["hero_deck"]
    assert "视觉盛宴" not in g_sb["hero_headline"]
    assert any(b.get("widget") == "diary_timeline" and b["diary"]["date"] == "2026-05-17" for s in g_sb["sections"] for b in s["blocks"])

    # 3. 冷审回归：畸形 blocks/items 不崩溃、Stage 3 异常绝不销毁已通过的 Stage 1/2 且不触发熔断器、
    #    绝不接受引入新幻觉日期的返修、单字符用户名不误判、ticket 档位不误报缺 mp_user_closure
    tb_alice = composer.ReportToolbox(
        kind="main", scope="user", scope_user="alice", year=2026,
        report=report, sessions_cur=s_cur, sessions_prev=[], snapshot=snap,
    )
    malformed_sb = {
        "theme_mood": "midnight_gold",
        "persona_title": "深夜独行",
        "hero_headline": "测试",
        "hero_deck": "测试摘要",
        "sections": [
            {"kicker": "一", "title": "畸形块", "lead": "", "blocks": "not_a_list"},
            {"kicker": "二", "title": "畸形项", "lead": "", "blocks": [{"widget": "curated_gallery", "items": {"ref": "星际穿越"}}]},
        ],
        "closing_kicker": "签",
        "closing_letter": "好",
    }
    issues_mal, counts_mal = composer._audit_storyboard_issues(
        malformed_sb, tb_alice, {"mp_profile": {"has_data": True, "linked": False}}, "main", "user", tier="ticket"
    )
    assert issues_mal == [] and sum(counts_mal.values()) == 0
    # hydrate_storyboard 也能安全消化畸形 blocks/items
    hyd_mal = composer.hydrate_storyboard(malformed_sb, tb_alice, {}, kind="main", scope="user")
    assert hyd_mal["hero_headline"] == "测试"

    # Stage 3 返修异常时不计入 runner._consecutive_errors 且保留 Stage 2 蓝图
    class _FakeS3CrashLLM:
        def bind_tools(self, _tools):
            return self

        async def ainvoke(self, messages):
            sys_txt = str(getattr(messages[0], "content", ""))
            if "第一阶段" in sys_txt:
                return SimpleNamespace(content=json.dumps({
                    "theme_mood": "midnight_gold", "persona_title": "夜行者", "editorial_angle": "主线",
                    "discovered_stories": ["故事"], "featured_dates": ["2026-05-17"],
                    "featured_works": ["星际穿越"], "chapter_plan": [],
                }, ensure_ascii=False), tool_calls=[])
            if "第三阶段" in sys_txt:
                raise RuntimeError("Stage 3 transient timeout")
            return SimpleNamespace(content=json.dumps({
                "theme_mood": "midnight_gold", "persona_title": "光影之旅行者",
                "hero_headline": "测试年鉴", "hero_deck": "保留第二阶段成果。",
                "sections": [{"kicker": "一", "title": "章", "lead": "", "blocks": []}],
                "closing_kicker": "签", "closing_letter": "好",
            }, ensure_ascii=False), tool_calls=[])

    async def _factory_crash():
        async def _close(_m):
            return None
        return _FakeS3CrashLLM(), (lambda c: str(c or "")), _close

    runner_c = composer.HostLLMRunner(llm_factory=_factory_crash)
    cache_c = tmp_path / "llm_s3_crash"
    cache_c.mkdir()
    st_c = composer.compose_report_with_host_llm(
        report=analyzer_main.analyze_snapshot(snap, year=2026, min_user_minutes=5.0),
        sessions_cur=s_cur, sessions_prev=[], snapshot=snap, kind="main",
        cache_dir=cache_c, llm_runner=runner_c,
    )
    assert runner_c.aborted is False
    assert st_c["generated"] == len(report["users"]) + 1 and st_c["fallback"] == 0






