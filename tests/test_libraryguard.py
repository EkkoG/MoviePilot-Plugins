"""LibraryGuard 插件全面单元测试（覆盖下载预检、TMDB 分段偏移、四层校验安全防护、只读工具辅助决策、.strm 刷新与防饥饿、Emby P5、FastAPI 鉴权与严格三键信封）。"""

from __future__ import annotations

import asyncio
from enum import Enum
import importlib.util
import json
import os
from pathlib import Path
import sys
import threading
import time
import types
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from fastapi import FastAPI, HTTPException, status
from fastapi.testclient import TestClient
import pytest

_PLUGIN_DIR = Path(__file__).resolve().parents[1] / "plugins.v3" / "libraryguard"


def _load_pkg_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


_pkg = types.ModuleType("libraryguard_testpkg")
_pkg.__path__ = [str(_PLUGIN_DIR)]  # type: ignore[attr-defined]
sys.modules["libraryguard_testpkg"] = _pkg

guard_rules = _load_pkg_module("libraryguard_testpkg.guard_rules", _PLUGIN_DIR / "guard_rules.py")
guard_tools = _load_pkg_module("libraryguard_testpkg.guard_tools", _PLUGIN_DIR / "guard_tools.py")
llm_reviewer = _load_pkg_module("libraryguard_testpkg.llm_reviewer", _PLUGIN_DIR / "llm_reviewer.py")
strm_sync = _load_pkg_module("libraryguard_testpkg.strm_sync", _PLUGIN_DIR / "strm_sync.py")
transfer_retry = _load_pkg_module("libraryguard_testpkg.transfer_retry", _PLUGIN_DIR / "transfer_retry.py")
variety_learning = _load_pkg_module("libraryguard_testpkg.variety_learning", _PLUGIN_DIR / "variety_learning.py")


def _load_plugin_class():
    """注入轻量 MoviePilot SDK 与 apscheduler 桩模块并加载 LibraryGuard 插件主类。"""
    saved_modules = {
        k: sys.modules.get(k)
        for k in list(sys.modules)
        if k == "app" or k.startswith("app.") or k == "apscheduler" or k.startswith("apscheduler.")
    }

    class _FakeCronTrigger:
        def __init__(self, expr, timezone=None):
            self.expr = expr
            self.timezone = timezone

        @classmethod
        def from_crontab(cls, expr, timezone=None):
            return cls(expr, timezone=timezone)

    class _FakeIntervalTrigger:
        def __init__(self, minutes=30, timezone=None):
            self.minutes = minutes
            self.timezone = timezone

    class _FakeEventType(Enum):
        DownloadAdded = "download.added"
        TransferComplete = "transfer.complete"
        TransferFailed = "transfer.failed"
        SubscribeAdded = "subscribe.added"

    class _FakeChainEventType(Enum):
        TransferIntercept = "transfer.intercept"
        TransferOverwriteCheck = "transfer.overwrite.check"
        TransferRename = "transfer.rename"
        ResourceSelection = "resource.selection"
        ResourceSubmit = "resource.submit"

    class _FakeMessageType(Enum):
        Plugin = "Plugin"

    class _FakeSystemConfigKey(Enum):
        CustomIdentifiers = "CustomIdentifiers"
        SubscribeDefaultParams = "SubscribeDefaultParams"

    class _FakeEvent:
        def __init__(self, event_data=None):
            self.event_data = event_data

    class _FakeEventManager:
        @staticmethod
        def register(_etype):
            def _dec(fn):
                return fn

            return _dec

    class _FakeLogger:
        def debug(self, *_a, **_kw):
            pass

        def info(self, *_a, **_kw):
            pass

        def warning(self, *_a, **_kw):
            pass

        def error(self, *_a, **_kw):
            pass

    class _FakePluginBase:
        def __init__(self):
            self._store = {}
            self.sent_messages = []
            self._data_dir = None

        def get_data(self, key: str):
            return self._store.get(key)

        def save_data(self, key: str, value):
            self._store[key] = value

        def del_data(self, key: str):
            self._store.pop(key, None)

        def get_data_path(self):
            return self._data_dir

        def post_message(self, **kwargs):
            self.sent_messages.append(kwargs)

    class _FakeMediaServerHelper:
        _services = {}

        def get_services(self):
            return self._services

    aps_mod = types.ModuleType("apscheduler")
    aps_trig = types.ModuleType("apscheduler.triggers")
    aps_cron = types.ModuleType("apscheduler.triggers.cron")
    aps_cron.CronTrigger = _FakeCronTrigger
    aps_int = types.ModuleType("apscheduler.triggers.interval")
    aps_int.IntervalTrigger = _FakeIntervalTrigger

    app_mod = types.ModuleType("app")
    schemas_mod = types.ModuleType("app.schemas")
    schemas_types_mod = types.ModuleType("app.schemas.types")
    schemas_types_mod.EventType = _FakeEventType
    schemas_types_mod.ChainEventType = _FakeChainEventType
    schemas_types_mod.MessageType = _FakeMessageType
    schemas_types_mod.SystemConfigKey = _FakeSystemConfigKey

    sdk_mod = types.ModuleType("app.sdk")
    sdk_cfg = types.ModuleType("app.sdk.config")
    sdk_cfg.settings = SimpleNamespace(
        TZ="Asia/Shanghai",
        LLM_PROVIDER="",
        LLM_MODEL="gemini-2.5-pro",
    )
    sdk_events = types.ModuleType("app.sdk.events")
    sdk_events.Event = _FakeEvent
    sdk_events.eventmanager = _FakeEventManager()
    sdk_logging = types.ModuleType("app.sdk.logging")
    sdk_logging.logger = _FakeLogger()
    sdk_plugin = types.ModuleType("app.sdk.plugin")
    sdk_plugin._PluginBase = _FakePluginBase
    sdk_services = types.ModuleType("app.sdk.services")
    sdk_services.MediaServerHelper = _FakeMediaServerHelper

    stub_map = {
        "apscheduler": aps_mod,
        "apscheduler.triggers": aps_trig,
        "apscheduler.triggers.cron": aps_cron,
        "apscheduler.triggers.interval": aps_int,
        "app": app_mod,
        "app.schemas": schemas_mod,
        "app.schemas.types": schemas_types_mod,
        "app.sdk": sdk_mod,
        "app.sdk.config": sdk_cfg,
        "app.sdk.events": sdk_events,
        "app.sdk.logging": sdk_logging,
        "app.sdk.plugin": sdk_plugin,
        "app.sdk.services": sdk_services,
    }
    sys.modules.update(stub_map)

    try:
        mod = _load_pkg_module("libraryguard_testpkg.__init__", _PLUGIN_DIR / "__init__.py")
        return mod, mod.LibraryGuard, _FakeEvent, _FakeMediaServerHelper
    finally:
        for k in stub_map:
            if saved_modules.get(k) is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = saved_modules[k]


# ------------------------------------------------------------------
# 1. 年份解析与路径防误判（C1）
# ------------------------------------------------------------------


def test_parse_year_ignores_resolutions_and_bitrates_and_parent_dirs():
    assert guard_rules.parse_year("Show.S01E01.1920x1080.x265-GRP") is None
    assert guard_rules.parse_year("Show.S01E01.2048x1080.2000kbps.mkv") is None
    assert guard_rules.parse_year("Show.S01E01.1920p.2000fps.mkv") is None
    assert guard_rules.parse_year("Show.S01E01.2026.1920x1080.mkv") == 2026
    assert guard_rules.parse_year("Show.S01E01.2099.mkv", max_year=2028) is None

    # 优先取文件名中的年份，不被上级目录的 2016 遮蔽
    assert guard_rules.parse_year_from_media_path("/downloads/2016/Show (2016)/Show.2020.S01E01.mkv") == 2020
    # 文件名无年份时才回退直接父目录
    assert guard_rules.parse_year_from_media_path("/downloads/2025/Show (2019)/S01E01.mkv") == 2019
    # 根目录年份不会污染无年份的父目录
    assert guard_rules.parse_year_from_media_path("/downloads/2025/Show/S01E01.mkv") is None


# ------------------------------------------------------------------
# 2. 下载前预检与合并季偏移测算（M2 / M3 / M6）
# ------------------------------------------------------------------


def test_precheck_frieren_and_skips_when_rule_already_applied():
    tmdb_seasons = [
        guard_rules.TmdbSeasonInfo(season_number=0, episode_count=12, air_year=2023, name="特别篇"),
        guard_rules.TmdbSeasonInfo(season_number=1, episode_count=38, air_year=2023, name="第 1 季"),
    ]
    cand_first = guard_rules.TorrentCandidate(
        download_hash="abc123",
        downloader="qb",
        torrent_title="Sousou.no.Frieren.S02E01.2026.2160p.WEB-DL.H265.AAC-ADWeb",
        torrent_subtitle="葬送的芙莉莲 第二季 第01集",
        media_type="tv",
        tmdb_id=209867,
        media_title="葬送的芙莉莲",
        media_year=2023,
        meta_season=2,
        meta_begin_episode=1,
        meta_year=2026,
        episodes=(1,),
    )
    signals = guard_rules.precheck_torrent_candidate(cand_first, tmdb_seasons)
    assert "season_not_in_tmdb" in {s.code for s in signals}

    # 已写入识别词后的后续集（E02 -> 已映射为 S01E30 且 applied_words 非空）：不再重复触发预检与 LLM
    cand_next = guard_rules.TorrentCandidate(
        download_hash="abc124",
        downloader="qb",
        torrent_title="Sousou.no.Frieren.S02E02.2026.2160p.WEB-DL.H265.AAC-ADWeb",
        media_type="tv",
        tmdb_id=209867,
        media_title="葬送的芙莉莲",
        media_year=2023,
        meta_season=1,
        meta_begin_episode=30,
        meta_year=2026,
        episodes=(30,),
        applied_words=("Sousou\\.no\\.Frieren\\.S02E(?=.*ADWeb) => Sousou.no.Frieren.S01E && S01E <> \\.2026 >> EP+28",),
    )
    assert guard_rules.precheck_torrent_candidate(cand_next, tmdb_seasons) == []


def test_precheck_earlier_year_does_not_claim_later():
    cand = guard_rules.TorrentCandidate(
        download_hash="early1",
        downloader="qb",
        torrent_title="SingleSeason.S01E01.2020.1080p-GRP",
        media_type="tv",
        tmdb_id=5555,
        media_title="测试番剧",
        meta_season=1,
        meta_begin_episode=1,
        meta_year=2020,
        episodes=(1,),
    )
    tmdb_seasons = [guard_rules.TmdbSeasonInfo(season_number=1, episode_count=30, air_year=2023)]
    signals = guard_rules.precheck_torrent_candidate(cand, tmdb_seasons)
    assert "year_gap_merged_season" not in {s.code for s in signals}


def test_precheck_episode_overflow_and_year_gap_better_season():
    cand_overflow = guard_rules.TorrentCandidate(
        download_hash="h1",
        downloader="qb",
        torrent_title="Detective.Dee.S01E44.2010.1080p.WEB-DL-ADWeb",
        torrent_subtitle="神断狄仁杰 第44集",
        media_type="tv",
        tmdb_id=44277,
        media_title="神探狄仁杰",
        media_year=2004,
        meta_season=1,
        meta_begin_episode=44,
        meta_year=2010,
        episodes=(44,),
    )
    tmdb_seasons = [
        guard_rules.TmdbSeasonInfo(season_number=1, episode_count=30, air_year=2004),
        guard_rules.TmdbSeasonInfo(season_number=4, episode_count=44, air_year=2010),
    ]
    signals = guard_rules.precheck_torrent_candidate(cand_overflow, tmdb_seasons)
    codes = {s.code for s in signals}
    assert "episode_overflow" in codes
    assert "year_gap_better_season" in codes


def test_estimate_cour_episode_offset_requires_consecutive_episodes_and_rejects_sparse():
    # 真实连续断层：E28 -> E29 间隔 600+ 天，即使无年份也精准算出 EP+28
    eps_exact = [
        guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2023-09-29"),
        guard_rules.TmdbEpisodeInfo(episode_number=28, air_date="2024-03-22"),
        guard_rules.TmdbEpisodeInfo(episode_number=29, air_date="2026-01-16"),
        guard_rules.TmdbEpisodeInfo(episode_number=30, air_date="2026-01-23"),
    ]
    est = guard_rules.estimate_cour_episode_offset(eps_exact, target_season=1, declared_season=2, torrent_year=None)
    assert est is not None
    assert est.offset == 28
    assert est.confidence == "exact"

    # 稀疏缺日期：E1 -> E20 跨 180 天但中间集数不相邻，不得产生假断层！
    eps_sparse = [
        guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2023-01-01"),
        guard_rules.TmdbEpisodeInfo(episode_number=20, air_date="2023-07-01"),
    ]
    assert guard_rules.estimate_cour_episode_offset(eps_sparse, target_season=1, declared_season=2, torrent_year=None) is None

    # 连续周更跨年无停播断层：仅返回 probable，gap_days=0
    eps_weekly = [
        guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2025-12-20"),
        guard_rules.TmdbEpisodeInfo(episode_number=2, air_date="2025-12-27"),
        guard_rules.TmdbEpisodeInfo(episode_number=3, air_date="2026-01-03"),
    ]
    est_w = guard_rules.estimate_cour_episode_offset(eps_weekly, target_season=1, declared_season=2, torrent_year=2026)
    assert est_w is not None and est_w.confidence == "probable" and est_w.gap_days == 0


# ------------------------------------------------------------------
# 3. 四层校验安全防护：反向引用、绕过锚点、ReDoS、捕获组与规则合成（C2 / M4 / M5）
# ------------------------------------------------------------------


def test_four_layer_sandbox_blocks_backref_bypass_and_redos():
    # 非法反向引用 \1 / 悬空反斜杠
    r_ref = guard_rules.verify_custom_identifier_rule(
        "My\\.Show\\.S02E(?=.*ADWeb) => My.Show.S01E\\1",
        positive_samples=[("My.Show.S02E01.2026-ADWeb.mkv", 1, 1)],
    )
    assert not r_ref.passed and r_ref.stage_failed == "syntax"

    r_bs = guard_rules.verify_custom_identifier_rule(
        "My\\.Show\\.S02E(?=.*ADWeb) => My.Show.S01E\\",
        positive_samples=[("My.Show.S02E01.2026-ADWeb.mkv", 1, 1)],
    )
    assert not r_bs.passed and r_bs.stage_failed == "syntax"

    # 顶层 | 分支绕过锚点检查
    r_alt = guard_rules.verify_custom_identifier_rule(
        "Sousou\\.no\\.Frieren\\.S02E|S02E => Sousou.no.Frieren.S01E",
        positive_samples=[("Sousou.no.Frieren.S02E01.mkv", 1, 1)],
    )
    assert not r_alt.passed and r_alt.stage_failed == "syntax"

    # 可选组绕过锚点检查
    r_opt = guard_rules.verify_custom_identifier_rule(
        "(?:Sousou\\.no\\.Frieren\\.)?S02E => Sousou.no.Frieren.S01E",
        positive_samples=[("Sousou.no.Frieren.S02E01.mkv", 1, 1)],
    )
    assert not r_opt.passed and r_opt.stage_failed == "syntax"

    # 负向前瞻绕过锚点检查
    r_neg = guard_rules.verify_custom_identifier_rule(
        "(?!BreakingBad)S02E => S01E",
        positive_samples=[("Show.S02E01.mkv", 1, 1)],
    )
    assert not r_neg.passed and r_neg.stage_failed == "syntax"

    # 嵌套量词 ReDoS 拒绝
    r_redos = guard_rules.verify_custom_identifier_rule(
        "(Sousou+)+\\.S02E => Sousou.S01E",
        positive_samples=[("Sousou.S02E01.mkv", 1, 1)],
    )
    assert not r_redos.passed and r_redos.stage_failed == "syntax"

    # 捕获组在 front/back 中不会错位（M5）
    r_cap = guard_rules.verify_custom_identifier_rule(
        "My\\.Show\\.S02E(?=.*ADWeb) => My.Show.S01E && (S01E) <> (\\.2026) >> EP+10",
        positive_samples=[("My.Show.S02E01.2026.1080p-ADWeb.mkv", 1, 11)],
        expected_offset=10,
    )
    assert r_cap.passed is True
    assert r_cap.sample_outputs[0]["episode"] == 11

    # expected_offset 不一致时拒绝
    r_off_mismatch = guard_rules.verify_custom_identifier_rule(
        "My\\.Show\\.S02E(?=.*ADWeb) => My.Show.S01E && S01E <> \\.2026 >> EP+10",
        positive_samples=[("My.Show.S02E01.2026.1080p-ADWeb.mkv", 1, 11)],
        expected_offset=0,
    )
    assert not r_off_mismatch.passed and r_off_mismatch.stage_failed == "syntax"


def test_synthesize_candidate_rule_edge_cases_year_before_no_year_and_single_digit():
    # 1) 年份在 S02E01 之前
    t1 = "Frieren.2026.S02E01.1080p.WEB-DL-ADWeb.mkv"
    r1 = guard_rules.synthesize_candidate_rule(t1, source_season=2, target_season=1, episode_offset=28, torrent_year=2026)
    assert r1 is not None
    sb1 = guard_rules.verify_custom_identifier_rule(
        r1,
        positive_samples=guard_rules.build_positive_samples_for_torrent(t1, source_season=2, target_season=1, episode_offset=28),
        expected_offset=28,
        regression_filenames=["Other.2026.S02E01.1080p-ADWeb.mkv"],
    )
    assert sb1.passed and "1080p" in sb1.sample_outputs[0]["output"]

    # 2) 无年份标题：绝不篡改 2160p / H265 数字！
    t2 = "Sousou.no.Frieren.S02E01.2160p.WEB-DL.H265-ADWeb.mkv"
    r2 = guard_rules.synthesize_candidate_rule(t2, source_season=2, target_season=1, episode_offset=28, torrent_year=None)
    assert r2 is not None
    sb2 = guard_rules.verify_custom_identifier_rule(
        r2,
        positive_samples=guard_rules.build_positive_samples_for_torrent(t2, source_season=2, target_season=1, episode_offset=28),
        expected_offset=28,
    )
    assert sb2.passed
    assert "2160p" in sb2.sample_outputs[0]["output"]
    assert "H265" in sb2.sample_outputs[0]["output"]
    assert sb2.sample_outputs[0]["episode"] == 29

    # 3) 单位数季号 S2E01
    t3 = "Sousou.no.Frieren.S2E01.2026.1080p-ADWeb.mkv"
    r3 = guard_rules.synthesize_candidate_rule(t3, source_season=2, target_season=1, episode_offset=28, torrent_year=2026)
    assert r3 is not None
    sb3 = guard_rules.verify_custom_identifier_rule(
        r3,
        positive_samples=guard_rules.build_positive_samples_for_torrent(t3, source_season=2, target_season=1, episode_offset=28),
        expected_offset=28,
    )
    assert sb3.passed and sb3.sample_outputs[0]["episode"] == 29


# ------------------------------------------------------------------
# 4. 非 TMDB media_source 隔离、跨季/超集巡检与 LLM JSON 稳健解析（M1 / M9）
# ------------------------------------------------------------------


def test_non_tmdb_media_source_is_ignored_and_episode_out_of_range_detected():
    rows = [
        # Douban 源不得误当 TMDB ID
        {"status": True, "type": "电视剧", "media_source": "douban", "media_id": "104", "title": "豆瓣剧", "seasons": "S05", "episodes": "E01", "src": "/dl/Douban.2020.S05E01.mkv"},
        # 合法 TMDB 源：跨年混入 + 季越界（2 条）+ 集越界
        {"status": True, "type": "电视剧", "media_source": "themoviedb", "media_id": "67063", "title": "一人之下", "seasons": "S01", "episodes": "E01", "src": "/dl/The.Outcast.2016.S01E01.mkv"},
        {"status": True, "type": "电视剧", "media_source": "themoviedb", "media_id": "67063", "title": "一人之下", "seasons": "S01", "episodes": "E44", "src": "/dl/The.Outcast.2020.S01E44.mp4"},
        {"status": True, "type": "电视剧", "media_source": "themoviedb", "media_id": "104", "title": "射雕英雄传", "seasons": "S05", "episodes": "E11", "src": "/dl/LOCH.S05E11.mkv"},
        {"status": True, "type": "电视剧", "media_source": "themoviedb", "media_id": "104", "title": "射雕英雄传", "seasons": "S05", "episodes": "E13", "src": "/dl/LOCH.S05E13.mkv"},
    ]
    tmdb_map = {
        104: [guard_rules.TmdbSeasonInfo(season_number=1, episode_count=59, air_year=1983)],
        67063: [
            guard_rules.TmdbSeasonInfo(season_number=1, episode_count=12, air_year=2016),
            guard_rules.TmdbSeasonInfo(season_number=3, episode_count=8, air_year=2020),
        ],
    }
    findings = guard_rules.audit_transfer_history_rows(rows, tmdb_seasons_by_id=tmdb_map)
    assert not any(f.title == "豆瓣剧" for f in findings)
    sor = next(f for f in findings if f.kind == "season_out_of_range")
    assert sor.transfer_count == 2
    assert any(f.kind == "episode_out_of_range" and f.tmdb_id == 67063 for f in findings)
    assert any(f.kind == "multi_year_same_season" and f.tmdb_id == 67063 for f in findings)

    # 订阅巡检：豆瓣订阅与连续周更无断层订阅不误报 multi_cour_offset_hint
    subs = [
        {"id": 1, "name": "豆瓣剧", "season": 1, "effect": "", "state": "R", "best_version": False, "lack_episode": 5, "total_episode": 30, "media_source": "douban", "media_id": "209867"},
        {"id": 2, "name": "连更周番", "season": 1, "effect": "", "state": "R", "best_version": False, "lack_episode": 5, "total_episode": 30, "media_source": "themoviedb", "media_id": "777"},
        {"id": 3, "name": "芙莉莲", "season": 1, "effect": "", "state": "R", "best_version": False, "lack_episode": 10, "total_episode": 38, "media_source": "themoviedb", "media_id": "209867"},
    ]
    s1_eps = {
        209867: [
            guard_rules.TmdbEpisodeInfo(episode_number=28, air_date="2024-03-22"),
            guard_rules.TmdbEpisodeInfo(episode_number=29, air_date="2026-01-16"),
        ],
        777: [
            guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2025-12-27"),
            guard_rules.TmdbEpisodeInfo(episode_number=2, air_date="2026-01-03"),
        ],
    }
    sub_f = guard_rules.audit_subscriptions(subs, season1_episodes_by_tmdb=s1_eps, current_year=2026)
    assert len(sub_f) == 1 and sub_f[0].sub_id == 3 and sub_f[0].suggested_offset == 28


def test_llm_parser_handles_regex_braces_in_prose_and_string_false():
    prose = '建议匹配 S02E\\d{1,2}，结论如下：{"verdict": "offset_rule", "confidence": "high", "target_season": 1, "episode_offset": 28, "reason": "合并季"}'
    v = llm_reviewer.parse_download_verdict_response(prose)
    assert v.verdict == "offset_rule" and v.episode_offset == 28

    a = llm_reviewer.parse_transfer_anomaly_response('{"is_real_misroute": "false", "confidence": "high", "reason": "正常洗版"}')
    assert a.is_real_misroute is False


# ------------------------------------------------------------------
# 5. 只读大模型决策辅助工具测试（guard_tools.py）
# ------------------------------------------------------------------


def test_guard_tools_runtime_and_multi_round_loop():
    runtime = guard_tools.GuardToolRuntime(
        fetch_tmdb_episodes=lambda tid, s: [
            guard_rules.TmdbEpisodeInfo(episode_number=28, air_date="2024-03-22", name="E28"),
            guard_rules.TmdbEpisodeInfo(episode_number=29, air_date="2026-01-16", name="E29"),
        ],
        search_tmdb_tv=lambda q: [{"tmdb_id": 209867, "title": "葬送的芙莉莲", "year": "2023"}],
        list_torrent_files=lambda h, d: ["Sousou.no.Frieren.S02E01.2026-ADWeb.mkv"],
        list_show_transfers=lambda tid: [{"seasons": "S01", "src": "/dl/Frieren.2023.S01E01.mkv"}],
        read_custom_rules=lambda: ["Old => New"],
        simulate_rule=guard_rules.fallback_simulate_mp_rule,
        default_download_hash="h1",
        default_downloader="qb",
        max_total_calls=5,
    )

    out_files = json.loads(runtime.dispatch_sync("list_torrent_files", {}))
    assert out_files["total_files"] == 1
    out_test = json.loads(
        runtime.dispatch_sync(
            "test_custom_rule",
            {
                "rule": "Sousou\\.no\\.Frieren\\.S02E(?=.*ADWeb) => Sousou.no.Frieren.S01E && S01E <> \\.2026 >> EP+28",
                "sample_filenames": ["Sousou.no.Frieren.S02E01.2026-ADWeb.mkv"],
            },
        )
    )
    assert out_test["valid"] is True and out_test["results"][0]["episode"] == 29

    # 模拟多轮工具调用 + 终轮输出 JSON
    class _FakeBoundLLM:
        def __init__(self):
            self.calls = 0

        async def ainvoke(self, messages):
            self.calls += 1
            if self.calls == 1:
                return SimpleNamespace(
                    content="",
                    tool_calls=[{"id": "tc1", "name": "get_tmdb_season_episodes", "args": {"tmdb_id": 209867, "season": 1}}],
                )
            return SimpleNamespace(
                content='{"verdict": "offset_rule", "confidence": "high", "target_season": 1, "episode_offset": 28, "reason": "核实为合并季"}',
                tool_calls=[],
            )

    class _FakeLLM:
        def bind_tools(self, tools):
            assert len(tools) == 6
            return _FakeBoundLLM()

    res = asyncio.run(guard_tools.run_tool_assisted_review(_FakeLLM(), "sys", "user", runtime))
    assert res.tool_supported is True
    assert res.rounds_used == 2
    assert "offset_rule" in res.content

    # 不支持 bind_tools 的模型无缝返回 tool_supported=False
    res_no = asyncio.run(guard_tools.run_tool_assisted_review(SimpleNamespace(), "sys", "user", runtime))
    assert res_no.tool_supported is False


# ------------------------------------------------------------------
# 6. .strm 刷新安全：中断不覆写基线、未索引防饥饿、防符号链接/超大文件（C4 / M7 / M8）
# ------------------------------------------------------------------


def test_strm_stop_abort_preserves_state_and_unresolved_backoff(tmp_path: Path):
    strm_dir = tmp_path / "strms" / "Show"
    strm_dir.mkdir(parents=True)
    f1 = strm_dir / "Show.S01E01.strm"
    f2 = strm_dir / "Show.S01E02.strm"
    f1.write_text("http://115/old1\n", encoding="utf-8")
    f2.write_text("http://115/old2\n", encoding="utf-8")
    old_t = time.time() - 3600
    os.utime(f1, (old_t, old_t))
    os.utime(f2, (old_t, old_t))

    # 符号链接和超大文件应跳过
    sym = strm_dir / "Link.S01E03.strm"
    sym.symlink_to(f1)
    big = strm_dir / "Huge.S01E04.strm"
    big.write_bytes(b"A" * (strm_sync.MAX_STRM_FILE_BYTES + 10))
    os.utime(big, (old_t, old_t))

    # 1) 提前置 stop_event -> aborted=True，不丢弃旧基线
    stop = threading.Event()
    stop.set()
    orig_state = {"Show/Show.S01E01.strm": {"sha": "keep_me", "attempts": 0}}
    cands_ab, state_ab, _, aborted = strm_sync.scan_strm_candidates(tmp_path / "strms", orig_state, now=time.time(), stop_event=stop)
    assert aborted is True
    assert cands_ab == []
    assert state_ab == orig_state

    # 2) 正常建基线（忽略符号链接与超大文件）
    cands1, state1, is_init, aborted1 = strm_sync.scan_strm_candidates(tmp_path / "strms", {}, now=time.time())
    assert is_init is True and aborted1 is False and len(state1) == 2

    # 3) 同路径覆盖 + run_strm_sync 未索引防饥饿验证
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin._data_dir = tmp_path / "pdata"
    plugin.init_plugin({"enabled": True, "enable_strm_sync": True, "strm_root": str(tmp_path / "strms"), "strm_max_per_run": 1})
    strm_sync.save_strm_state(plugin._get_strm_state_file(), state1)

    now_t = time.time()
    f1.write_text("http://115/new1\n", encoding="utf-8")
    f2.write_text("http://115/new2\n", encoding="utf-8")
    os.utime(f1, (now_t - 120, now_t - 120))  # 更新更近（排第 1）但故意不在 Emby 中
    os.utime(f2, (now_t - 240, now_t - 240))  # 更新稍早（排第 2）在 Emby 中

    fake_client = MagicMock()
    fake_client.build_path_to_id_map.return_value = {f"{tmp_path / 'strms'}/Show/Show.S01E02.strm": "emby_2"}
    fake_client.refresh_mediainfo_batch.return_value = (True, "ok")

    with patch.object(plugin, "_create_emby_client", return_value=(fake_client, "Emby")):
        # 第 1 轮处理排第 1 的未索引 f1，并记录退避；不会永久饿死 f2
        r1 = plugin.run_strm_sync(trigger="manual")
        assert r1["summary"]["unresolved_count"] == 1
        assert r1["summary"]["refreshed_count"] == 0

        # 第 2 轮 f1 进入冷却退避，立刻轮到 f2 并成功刷新！
        r2 = plugin.run_strm_sync(trigger="manual")
        assert r2["summary"]["refreshed_count"] == 1
        fake_client.refresh_mediainfo_batch.assert_called_once()


def test_dv_profile5_strict_profile_and_emby_refresh_stop():
    assert strm_sync.is_dv_profile5_stream({"Type": "Video", "DvProfile": 5}) is True
    # 明确声明 DvProfile=8 时即使 DisplayTitle 有混淆词也返回 False
    assert strm_sync.is_dv_profile5_stream({"Type": "Video", "DvProfile": 8, "DisplayTitle": "PROFILE 5"}) is False
    # 实机 Emby 4.10 字段：无 DvProfile，纯 P5 为 VideoRangeType=DOVI 且无 smpte2084/HDR 兼容层
    assert strm_sync.is_dv_profile5_stream({"Type": "Video", "VideoRange": "HDR", "VideoRangeType": "DOVI", "ColorTransfer": ""}) is True
    assert strm_sync.is_dv_profile5_stream({"Type": "Video", "VideoRange": "HDR", "VideoRangeType": "DOVIWithHDR10", "ColorTransfer": "smpte2084"}) is False
    assert strm_sync.is_dv_profile5_stream({"Type": "Video", "VideoRange": "HDR", "VideoRangeType": "DOVI", "ColorTransfer": "smpte2084"}) is False
    assert strm_sync.is_dv_profile5_stream({"Type": "Video", "VideoRange": "HDR", "VideoRangeType": "HDR10", "ColorTransfer": "smpte2084"}) is False

    client = strm_sync.EmbyGuardClient("192.168.1.2:8096/emby/", "secret_key_xyz")
    stop = threading.Event()
    stop.set()
    with patch.object(client, "_post_json", side_effect=[(200, "ok"), (204, "")]):
        ok, msg = client.refresh_mediainfo_batch([({"rel": "a.strm"}, "/m/a.strm", "id1")], settle_delay=5.0, stop_event=stop)
        assert ok is False and "停止信号" in msg
    client.close()


# ------------------------------------------------------------------
# 7. 插件端到端：_simulate_mp_rule 失败不回退、自动写规则+撤回、全路由 FastAPI 鉴权与三键信封（C3 / M10 / M11）
# ------------------------------------------------------------------


def test_simulate_mp_rule_does_not_swallow_host_runtime_errors():
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()

    fake_words = types.ModuleType("app.core.meta.words")
    fake_meta = types.ModuleType("app.core.metainfo")

    class _BoomWords:
        def prepare(self, *_a, **_kw):
            raise RuntimeError("boom in host WordsMatcher")

    fake_words.WordsMatcher = _BoomWords
    fake_meta.MetaInfo = lambda *a, **kw: None

    with patch.dict(
        sys.modules,
        {
            "app.core": types.ModuleType("app.core"),
            "app.core.meta": types.ModuleType("app.core.meta"),
            "app.core.meta.words": fake_words,
            "app.core.metainfo": fake_meta,
        },
    ):
        res = plugin._simulate_mp_rule("Show\\.S02E => Show.S01E", "Show.S02E01.mkv")
        assert res.applied_words == ()
        assert "boom in host WordsMatcher" in res.error


def test_extract_download_candidate_does_not_default_unknown_to_tv_and_handles_s00():
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    cand_unknown = PluginCls._extract_download_candidate(
        {
            "hash": "h0",
            "context": {
                "torrent_info": {"title": "Some.Movie.2025.2160p"},
                "media_info": {"tmdb_id": 12345},
            },
        }
    )
    assert cand_unknown is not None and cand_unknown.media_type == ""

    cand_s00 = PluginCls._extract_download_candidate(
        {
            "hash": "h1",
            "context": {
                "torrent_info": {"title": "Show.S00E01.2025.1080p", "description": "第2季特别篇"},
                "meta_info": {"begin_season": 0},
                "media_info": {"type": "电视剧", "media_source": "themoviedb", "media_id": "209867"},
            },
        }
    )
    assert cand_s00 is not None and cand_s00.meta_season == 0 and cand_s00.tmdb_id == 209867


def test_plugin_frieren_auto_apply_and_full_fastapi_endpoints():
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_download_guard": True, "enable_llm": True, "notify": True})

    # 默认即开启自主决策（自动写识别词 + 错配暂停，绝不自动删文件）
    _, defaults = plugin.get_form()
    assert defaults["auto_apply_rules"] is True
    assert defaults["auto_pause_mismatch"] is True

    stored_rules = ["# existing", "Old.Show => New.Show"]
    cand = guard_rules.TorrentCandidate(
        download_hash="frieren_hash_1",
        downloader="qb",
        torrent_title="Sousou.no.Frieren.S02E01.2026.2160p.WEB-DL.H265.AAC-ADWeb",
        torrent_subtitle="葬送的芙莉莲 第二季 第01集",
        media_type="tv",
        tmdb_id=209867,
        media_title="葬送的芙莉莲",
        media_year=2023,
        meta_season=2,
        meta_begin_episode=1,
        meta_year=2026,
        episodes=(1,),
    )
    tmdb_seasons = [guard_rules.TmdbSeasonInfo(season_number=1, episode_count=38, air_year=2023)]
    tmdb_eps = [
        guard_rules.TmdbEpisodeInfo(episode_number=28, air_date="2024-03-22"),
        guard_rules.TmdbEpisodeInfo(episode_number=29, air_date="2026-01-16"),
    ]
    llm_reply = json.dumps(
        {
            "verdict": "offset_rule",
            "confidence": "high",
            "target_season": 1,
            "episode_offset": 99,  # 故意错数，验证强锚定 TMDB 算出的 28
            "proposed_rule": "",
            "reason": "合并季第二篇章，需偏移28集",
        },
        ensure_ascii=False,
    )

    routes = plugin.get_api()
    assert len(routes) == 15
    for r in routes:
        assert r.get("allow_anonymous") is True
        assert r.get("dependencies")

    app = FastAPI()
    for r in routes:
        app.add_api_route(
            f"/plugin/LibraryGuard{r['path']}",
            r["endpoint"],
            methods=r["methods"],
            dependencies=r["dependencies"],
        )

    def _fake_verify_token(request, response, jwt_token=None, api_key=None, api_token=None):
        if jwt_token == "admin-jwt":
            return SimpleNamespace(super_user=True, username="admin")
        if jwt_token == "user-jwt":
            return SimpleNamespace(super_user=False, username="guest")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="未认证")

    with (
        patch.object(mod, "_import_host_security", return_value=_fake_verify_token),
        patch.object(plugin, "_fetch_tmdb_seasons", return_value=tmdb_seasons),
        patch.object(plugin, "_fetch_tmdb_episodes", return_value=tmdb_eps),
        patch.object(plugin, "_call_llm_sync", return_value=llm_reply),
        patch.object(plugin, "_read_custom_identifiers", side_effect=lambda: (list(stored_rules), False)),
        patch.object(plugin, "_write_custom_identifiers", side_effect=lambda rules, as_str=False: stored_rules.__setitem__(slice(None), list(rules))),
        patch.object(plugin, "_collect_regression_filenames", return_value=["Breaking.Bad.S02E01.2009-GROUP.mkv"]),
        patch.object(plugin, "_pause_torrent", return_value=True) as mock_pause,
        patch.object(plugin, "_resume_torrent", return_value=True),
        patch.object(plugin, "_remove_torrent", return_value=True),
        patch.object(plugin, "_load_recent_transfer_rows", return_value=[]),
        patch.object(plugin, "_load_active_subscriptions", return_value=[]),
        patch.object(plugin, "_create_emby_client", side_effect=strm_sync.EmbyGuardError("未配置 Emby")),
    ):
        # 自动写识别词（无需暂停种子）
        res = plugin.inspect_download_candidate(cand)
        assert res["action"] == "rule_applied"
        assert "EP+28" in res["rule"]
        mock_pause.assert_not_called()

        client = TestClient(app)
        assert client.post("/plugin/LibraryGuard/audit_now").status_code == 401
        assert client.post("/plugin/LibraryGuard/audit_now", headers={"Authorization": "Bearer user-jwt"}).status_code == 403

        headers = {"Authorization": "Bearer admin-jwt"}
        # 1) rollback_rule
        ledger = plugin.get_data("rule_ledger")
        r_rb = client.post("/plugin/LibraryGuard/rollback_rule", json={"id": ledger[0]["id"]}, headers=headers)
        assert r_rb.status_code == 200 and set(r_rb.json().keys()) == {"success", "message", "data"}
        assert r_rb.json()["success"] is True
        assert stored_rules == ["# existing", "Old.Show => New.Show"]

        # 2) apply_rule & dismiss_rule
        plugin.save_data(
            "pending_rules",
            [
                {
                    "id": "p_apply",
                    "title": "一人之下",
                    "rule": "The\\.Outcast\\.S01(?=.*ADWeb) => The.Outcast.S03",
                    "reason": "第3季错标S01",
                    "expected_offset": 0,
                    "positive_samples": [["The.Outcast.S01E01.2020.WEB-DL-ADWeb.mkv", 3, 1]],
                },
                {"id": "p_dismiss", "title": "忽略测试", "rule": "A => B", "reason": "test"},
            ],
        )
        r_ap = client.post("/plugin/LibraryGuard/apply_rule", json={"id": "p_apply"}, headers=headers)
        assert r_ap.status_code == 200 and set(r_ap.json().keys()) == {"success", "message", "data"}
        assert r_ap.json()["success"] is True

        r_dm = client.post("/plugin/LibraryGuard/dismiss_rule", json={"id": "p_dismiss"}, headers=headers)
        assert r_dm.status_code == 200 and set(r_dm.json().keys()) == {"success", "message", "data"}
        assert r_dm.json()["success"] is True

        # 3) torrent_action (resume / delete / ignore)
        plugin.save_data(
            "intercepted_downloads",
            [
                {"id": "t1", "title": "错配1", "download_hash": "h1", "downloader": "qb", "status": "paused"},
                {"id": "t2", "title": "错配2", "download_hash": "h2", "downloader": "qb", "status": "paused"},
                {"id": "t3", "title": "错配3", "download_hash": "h3", "downloader": "qb", "status": "open"},
            ],
        )
        for tid, act in (("t1", "resume"), ("t2", "delete"), ("t3", "ignore")):
            rt = client.post("/plugin/LibraryGuard/torrent_action", json={"id": tid, "action": act}, headers=headers)
            assert rt.status_code == 200 and set(rt.json().keys()) == {"success", "message", "data"}
            assert rt.json()["success"] is True

        # 4) audit_now, sync_strm_now, dismiss_finding
        for ep, body in (
            ("/plugin/LibraryGuard/audit_now", None),
            ("/plugin/LibraryGuard/sync_strm_now", {"dry_run": True}),
            ("/plugin/LibraryGuard/dismiss_finding", {"id": "eff:1"}),
        ):
            rr = client.post(ep, json=body, headers=headers)
            assert rr.status_code == 200 and set(rr.json().keys()) == {"success", "message", "data"}


def test_plugin_ui_semantic_colors_dv_samples_and_services():
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_strm_sync": True, "strm_root": "/media/strm"})

    services = plugin.get_service()
    assert len(services) == 3
    assert all(s["trigger"].timezone == "Asia/Shanghai" for s in services)

    plugin.save_data(
        "intercepted_downloads",
        [{"id": "d1", "time": "2026-12-29 11:00:00", "title": "测试剧", "status": "paused", "download_hash": "h1", "reason": "错季"}],
    )
    plugin.save_data(
        "last_audit",
        {
            "time": "2026-12-29 11:00:00",
            "dv_p5": {"p5_count": 1, "samples": [{"title": "测试片", "type": "Movie", "year": 2025}]},
        },
    )
    pages = plugin.get_page()
    allowed_colors = {"primary", "secondary", "success", "info", "warning", "error"}
    page_json = json.dumps(pages, ensure_ascii=False)
    assert "删除种子和文件" in page_json
    assert "测试片" in page_json

    def _walk_colors(node):
        if isinstance(node, dict):
            props = node.get("props")
            if isinstance(props, dict) and "color" in props:
                assert props["color"] in allowed_colors, f"发现非原生语义色: {props['color']}"
            for v in node.values():
                _walk_colors(v)
        elif isinstance(node, list):
            for x in node:
                _walk_colors(x)

    _walk_colors(pages)


def test_sdk_queries_typed_objects_media_chain_and_stop_event_short_circuit():
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()

    # 1) app.sdk.queries 强类型调用（TransferHistoryFilter / SubscriptionFilter / QueryPageRequest / has_next）
    calls = {"transfer": [], "sub": []}

    class _TF:
        def __init__(self, status=None):
            self.status = status

    class _SF:
        pass

    class _PR:
        def __init__(self, page=1, count=50):
            self.page = page
            self.count = count

    def _fake_list_transfer(flt, req):
        assert isinstance(flt, _TF) and flt.status is True
        assert isinstance(req, _PR) and req.count == 100
        calls["transfer"].append(req.page)
        return SimpleNamespace(
            items=[SimpleNamespace(id=1, status=True, type="电视剧", title="测试", media_source="themoviedb", media_id="100", seasons="S01", episodes="E01", src="/a.mkv", dest="/b.mkv", date="2099-01-01 00:00:00")],
            has_next=False,
        )

    def _fake_list_sub(flt, req):
        assert isinstance(flt, _SF)
        assert isinstance(req, _PR) and req.count == 100
        calls["sub"].append(req.page)
        return SimpleNamespace(
            items=[SimpleNamespace(id=9, name="订阅", season=1, effect="", state="R", best_version=False, lack_episode=1, total_episode=20, media_source="themoviedb", media_id="100")],
            has_next=False,
        )

    fake_queries = types.ModuleType("app.sdk.queries")
    fake_queries.MAX_QUERY_PAGE_SIZE = 100
    fake_queries.QueryPageRequest = _PR
    fake_queries.TransferHistoryFilter = _TF
    fake_queries.SubscriptionFilter = _SF
    fake_queries.list_transfer_history = _fake_list_transfer
    fake_queries.list_subscriptions = _fake_list_sub

    with patch.dict(sys.modules, {"app": types.ModuleType("app"), "app.sdk": types.ModuleType("app.sdk"), "app.sdk.queries": fake_queries}):
        t_rows = PluginCls._load_recent_transfer_rows(30)
        s_rows = PluginCls._load_active_subscriptions()
        assert len(t_rows) == 1 and calls["transfer"] == [1]
        assert len(s_rows) == 1 and calls["sub"] == [1]

    # 2) _search_tmdb_tv 调用 MediaChain().search_medias(meta=..., media_source=MediaSource.TMDB)
    captured = {}

    class _FakeMediaChain:
        def search_medias(self, *, meta=None, media_source=None):
            captured["meta"] = meta
            captured["media_source"] = media_source
            return [SimpleNamespace(type="tv", tmdb_id=209867, title="葬送的芙莉莲", year="2023", overview="简介")]

    class _FakeMediaSource(Enum):
        TMDB = "themoviedb"

    class _FakeMediaType(Enum):
        TV = "电视剧"

    fake_chain_media = types.ModuleType("app.chain.media")
    fake_chain_media.MediaChain = _FakeMediaChain
    fake_types = types.ModuleType("app.schemas.types")
    fake_types.MediaSource = _FakeMediaSource
    fake_types.MediaType = _FakeMediaType
    fake_sdk_media = types.ModuleType("app.sdk.media")
    fake_sdk_media.MetaInfo = lambda q, force_video=False, mtype=None: SimpleNamespace(name="", cn_name="", type=mtype)

    with patch.dict(
        sys.modules,
        {
            "app": types.ModuleType("app"),
            "app.chain": types.ModuleType("app.chain"),
            "app.chain.media": fake_chain_media,
            "app.schemas": types.ModuleType("app.schemas"),
            "app.schemas.types": fake_types,
            "app.sdk": types.ModuleType("app.sdk"),
            "app.sdk.media": fake_sdk_media,
        },
    ):
        found = PluginCls._search_tmdb_tv("葬送的芙莉莲")
        assert len(found) == 1 and found[0]["tmdb_id"] == 209867
        assert captured["media_source"] == _FakeMediaSource.TMDB
        assert captured["meta"].cn_name == "葬送的芙莉莲"

    # 3) stop_event 置位时 _invoke_host_llm 不得继续降级调用第二次 llm.ainvoke
    ainvoke_calls = []

    class _FakeStopLLM:
        def bind_tools(self, _tools):
            return self

        async def ainvoke(self, _msgs):
            ainvoke_calls.append(1)
            return SimpleNamespace(content="should not run", tool_calls=[])

    class _FakeLLMHelper:
        @staticmethod
        async def get_llm(**_kw):
            return _FakeStopLLM()

        @staticmethod
        async def close_llm(_llm):
            pass

        @staticmethod
        def extract_text_content(x):
            return str(x or "")

    fake_llm_helper = types.ModuleType("app.agent.llm.helper")
    fake_llm_helper.LLMHelper = _FakeLLMHelper
    stop = threading.Event()
    stop.set()
    rt = guard_tools.GuardToolRuntime(
        fetch_tmdb_episodes=lambda *a: [],
        search_tmdb_tv=lambda *a: [],
        list_torrent_files=lambda *a: [],
        list_show_transfers=lambda *a: [],
        read_custom_rules=lambda: [],
        simulate_rule=guard_rules.fallback_simulate_mp_rule,
    )
    with patch.dict(
        sys.modules,
        {
            "app": types.ModuleType("app"),
            "app.agent": types.ModuleType("app.agent"),
            "app.agent.llm": types.ModuleType("app.agent.llm"),
            "app.agent.llm.helper": fake_llm_helper,
        },
    ):
        out = asyncio.run(PluginCls._invoke_host_llm("sys", "user", tool_runtime=rt, stop_event=stop))
        assert out == ""
        assert ainvoke_calls == []

    # 4) guard_tools 拒绝 bool 参数 + 长季保留末尾最新集数
    assert "error" in json.loads(rt.dispatch_sync("get_tmdb_season_episodes", {"tmdb_id": True, "season": 1}))
    long_eps = [guard_rules.TmdbEpisodeInfo(episode_number=i, air_date=f"{2020 + (i // 10)}-01-01") for i in range(1, 101)]
    rt_long = guard_tools.GuardToolRuntime(
        fetch_tmdb_episodes=lambda *a: long_eps,
        search_tmdb_tv=lambda *a: [],
        list_torrent_files=lambda *a: [],
        list_show_transfers=lambda *a: [],
        read_custom_rules=lambda: [],
        simulate_rule=guard_rules.fallback_simulate_mp_rule,
    )
    ep_res = json.loads(rt_long.dispatch_sync("get_tmdb_season_episodes", {"tmdb_id": 1, "season": 1}))
    ep_nums = [e["ep"] for e in ep_res["episodes"]]
    assert 1 in ep_nums and 100 in ep_nums


# ------------------------------------------------------------------
# 8. v2.0 新能力测试：订阅预配识别词、数字续集、同步整理拦截自愈与覆写降级保护
# ------------------------------------------------------------------


def test_v2_subscription_pre_rules_and_global_rollback():
    # 1) 大宋提刑官 S02 (2006) -> 让「大宋提刑官2 / Judge.of.Song.Dynasty.2」命中 S02，绝不误伤 2.0 声道 / 2ch / 2005 S01
    rules_ds = guard_rules.build_subscription_pre_rules(
        cn_title="大宋提刑官",
        en_title="Judge of Song Dynasty",
        target_season=2,
        season_air_year=2006,
        season_name="第 2 季",
    )
    assert len(rules_ds) >= 2
    assert any(
        guard_rules.fallback_simulate_mp_rule(r, "Judge.of.Song.Dynasty.2.2006.2160p.WEB-DL-OurTV.mp4").season == 2
        for r in rules_ds
    )
    for r in rules_ds:
        assert guard_rules.fallback_simulate_mp_rule(r, "Judge.of.Song.Dynasty.2005.S01E01.2160p-LeagueWEB.mp4").applied_words == ()
        assert guard_rules.fallback_simulate_mp_rule(r, "大宋提刑官.2.0.2006.1080p.mkv").applied_words == ()
        assert guard_rules.fallback_simulate_mp_rule(r, "大宋提刑官.2ch.2006.1080p.mkv").applied_words == ()
        assert guard_rules.fallback_simulate_mp_rule(r, "Judge.of.Song.Dynasty.2.S01E01.2006.mkv").applied_words == ()

    # 2) 神探狄仁杰 S04 (2010, TMDB 季名「神断狄仁杰」) -> 年份在 S01 前后均能命中 S04
    rules_dee = guard_rules.build_subscription_pre_rules(
        cn_title="神探狄仁杰",
        en_title="Amazing Detective Di Renjie",
        target_season=4,
        season_air_year=2010,
        season_name="神断狄仁杰",
    )
    assert any(
        guard_rules.fallback_simulate_mp_rule(r, "神断狄仁杰.Detective.Dee.S01E01.2010.2160p-ADWeb.mp4").season == 4
        for r in rules_dee
    )
    assert any(
        guard_rules.fallback_simulate_mp_rule(r, "神断狄仁杰.2010.S01E01.2160p-ADWeb.mp4").season == 4
        for r in rules_dee
    )

    # 3) 芙莉莲 S01 合并季（Cour 3 -> S03E，紧锁集数+年份防误覆 S01E01 或破坏 1080p）
    est = guard_rules.CourOffsetEstimate(
        target_season=1, offset=56, cour_start_episode=57, cour_year=2027, gap_days=360, confidence="exact", reason="test", cour_index=3
    )
    rules_fr = guard_rules.build_subscription_pre_rules(
        cn_title="葬送的芙莉莲",
        en_title="Sousou no Frieren",
        target_season=1,
        season_air_year=2023,
        cour_estimate=est,
    )
    assert any(
        (lambda sim: sim.season == 1 and sim.begin_episode == 57)(
            guard_rules.fallback_simulate_mp_rule(r, "Sousou.no.Frieren.S03E01.2027.2160p-ADWeb.mkv")
        )
        for r in rules_fr
    )
    # 若中间夹着 1080p 或年份为 [2027]，紧前瞻不触发替换，绝不把 S03E01 误改写为 S01E01！
    for r in rules_fr:
        assert guard_rules.fallback_simulate_mp_rule(r, "Sousou.no.Frieren.S03E01.1080p.2027.mkv").applied_words == ()
        assert guard_rules.fallback_simulate_mp_rule(r, "Sousou.no.Frieren.S03E01.[2027].2160p.mkv").applied_words == ()


def test_v2_sync_transfer_intercept_and_overwrite_downgrade_guard():
    tmdb_seasons = [
        guard_rules.TmdbSeasonInfo(season_number=1, episode_count=10, air_year=2006),
        guard_rules.TmdbSeasonInfo(season_number=2, episode_count=10, air_year=2008),
    ]
    # 1) S05E11 季号不存在 -> 秒拦
    d1 = guard_rules.evaluate_transfer_intercept(
        src_path="/dl/Show.S05E11.mkv", meta_season=5, meta_begin_episode=11, meta_end_episode=11, tmdb_seasons=tmdb_seasons
    )
    assert d1.should_cancel and d1.reason_code == "season_not_in_tmdb"

    # 2) E34 超出 S01 总集数 10 -> 秒拦
    d2 = guard_rules.evaluate_transfer_intercept(
        src_path="/dl/Plot.Against.2006.E34.mp4", meta_season=1, meta_begin_episode=34, meta_end_episode=34, tmdb_seasons=tmdb_seasons
    )
    assert d2.should_cancel and d2.reason_code == "episode_out_of_range"

    # 3) 跨年匹配更合适季（2008 -> S02）-> 秒拦
    d3 = guard_rules.evaluate_transfer_intercept(
        src_path="/dl/Show.2.2008.E01.mp4", meta_season=1, meta_begin_episode=1, meta_end_episode=1, tmdb_seasons=tmdb_seasons
    )
    assert d3.should_cancel and d3.reason_code in ("cross_season_year_mismatch", "trailing_sequel_mismatch")

    # 4) 防误报：国语2.0 / 杜比5.1 / Part 2 / Babylon 5 / 多季合集父目录 / BluRay 重制版 均不得误拦！
    five_seasons = [guard_rules.TmdbSeasonInfo(season_number=i, episode_count=24, air_year=2020 + i) for i in range(1, 6)]
    for benign_path, ms, me in (
        ("/dl/老友记.E01.国语2.0.1080p.mkv", 1, 1),
        ("/dl/权力的游戏.E01.杜比5.1.1080p.mkv", 1, 1),
        ("/dl/Spy.x.Family.Part.2.E13.2022.1080p.mkv", 1, 13),
        ("/dl/Babylon.5.E01.1080p.mkv", 1, 1),
        ("/downloads/Show.S01-S05.2025.BluRay/Show.S01E01.mkv", 1, 1),
        ("/downloads/Show.S01E01.2024.BluRay.Remastered.mkv", 1, 1),
    ):
        dec = guard_rules.evaluate_transfer_intercept(
            src_path=benign_path, meta_season=ms, meta_begin_episode=me, meta_end_episode=me, tmdb_seasons=five_seasons
        )
        assert dec.should_cancel is False, f"合法文件不应被误拦: {benign_path} -> {dec}"

    # 5) 覆写降级保护：SDR 覆写 HDR -> 拒绝；父目录带 HDR10/HDRVivid/DV.P8 -> 允许
    ow1 = guard_rules.evaluate_overwrite_check(
        src_path="/dl/Fire.Investigator.2026.S01E01.2160p.WEB-DL.H265.10bit-UBWEB.mkv",
        existing_src_hint="/dl/Fire.Investigator.S01E01.2026.2160p.WEB-DL.H265.HDR.DTS-ADWeb.mkv",
    )
    assert ow1.reject_overwrite and ow1.reason_code == "quality_downgrade"

    # 父目录携带 HDR10 标签时不得误判为 SDR
    ow_par = guard_rules.evaluate_overwrite_check(
        src_path="/downloads/Show.2160p.HDR10-ADWeb/Show.S01E01.mkv",
        existing_src_hint="/downloads/Show.2160p.HDR10-OLD/Show.S01E01.mkv",
    )
    assert ow_par.reject_overwrite is False

    # HDRVivid 与 DV.P8 识别为 HDR 兼容，不被误拒
    assert guard_rules.parse_quality_from_name("Show.2160p.HDRVivid-GRP.mkv").dynamic_range == "hdr_compat"
    assert guard_rules.parse_quality_from_name("Show.2160p.DoVi.P8-GRP.mkv").dynamic_range == "hdr_compat"

    ow2 = guard_rules.evaluate_overwrite_check(
        src_path="/dl/Fire.Investigator.S01E01.2026.2160p.HDR10-ADWeb.mkv",
        existing_src_hint="/dl/Fire.Investigator.S01E01.2026.2160p.DV-OLD.mkv",
    )
    assert ow2.reject_overwrite is False

    ow3 = guard_rules.evaluate_overwrite_check(
        src_path="/dl/Show.S01E01.1080p.HDR-GRP.mkv",
        existing_src_hint="/dl/Show.S01E01.2160p.HDR-GRP.mkv",
    )
    assert ow3.reject_overwrite and ow3.reason_code == "quality_downgrade"


def test_v2_plugin_hooks_intercept_overwrite_and_sub_prerule():
    # 插件端到端：episode_group 放行 + 批量拦截队列 + target_path=None + overwrite_mode=never 放行 + 全局订阅预配/撤回
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_transfer_guard": True, "enable_overwrite_guard": True, "enable_subscribe_prerule": True, "notify": False})

    # episode_group 非空时跳过默认 TMDB 分季拦截
    ev_eg = SimpleNamespace(
        fileitem=SimpleNamespace(path="/vol1/downloads/Anime/S02E01.mkv"),
        meta=SimpleNamespace(begin_season=2, begin_episode=1, end_episode=1, apply_words=[]),
        mediainfo=SimpleNamespace(type="电视剧", tmdb_id=209867, title="剧集组番", episode_group="grp123"),
        cancel=False,
        source="",
        reason="",
    )
    plugin.handle_transfer_intercept(FakeEvent(ev_eg))
    assert ev_eg.cancel is False

    # 同目录多文件拦截（S05E11 和 S05E13）：仅启 1 次后台任务，但两文件均入队列不丢失（M2）
    ev1 = SimpleNamespace(
        fileitem=SimpleNamespace(path="/vol1/downloads/LOCH/LOCH.S05E11.mp4"),
        meta=SimpleNamespace(begin_season=5, begin_episode=11, end_episode=11, apply_words=[]),
        mediainfo=SimpleNamespace(type="电视剧", tmdb_id=104, title="射雕英雄传"),
        target_storage="u115",
        target_path="/media/tv/LOCH/Season 5/LOCH.S05E11.mp4",
        transfer_type="move",
        cancel=False,
        source="",
        reason="",
    )
    ev2 = SimpleNamespace(
        fileitem=SimpleNamespace(path="/vol1/downloads/LOCH/LOCH.S05E13.mp4"),
        meta=SimpleNamespace(begin_season=5, begin_episode=13, end_episode=13, apply_words=[]),
        mediainfo=SimpleNamespace(type="电视剧", tmdb_id=104, title="射雕英雄传"),
        target_storage="u115",
        target_path="/media/tv/LOCH/Season 5/LOCH.S05E13.mp4",
        transfer_type="move",
        cancel=False,
        source="",
        reason="",
    )
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=1, episode_count=59, air_year=1983)]),
        patch.object(plugin, "_submit_bg_task", return_value=True) as mock_bg,
    ):
        plugin.handle_transfer_intercept(FakeEvent(ev1))
        plugin.handle_transfer_intercept(FakeEvent(ev2))
        assert ev1.cancel is True and ev2.cancel is True
        mock_bg.assert_called_once()
        drained = plugin._drain_heal_items("ti:104:/vol1/downloads/LOCH:season_not_in_tmdb")
        assert len(drained) == 2

    # _trigger_safe_retransfer 必须传 target_path=None（C2）且绝不传 move
    captured_mt = {}

    class _FakeTransferChain:
        def manual_transfer(self, **kw):
            captured_mt.update(kw)
            return True, "ok"

    fake_tc_mod = types.ModuleType("app.chain.transfer")
    fake_tc_mod.TransferChain = _FakeTransferChain
    fake_types = types.ModuleType("app.schemas.types")
    fake_types.MediaSource = SimpleNamespace(TMDB="themoviedb")
    fake_types.MediaType = SimpleNamespace(TV="电视剧")
    with patch.dict(
        sys.modules,
        {"app": types.ModuleType("app"), "app.chain": types.ModuleType("app.chain"), "app.chain.transfer": fake_tc_mod, "app.schemas": types.ModuleType("app.schemas"), "app.schemas.types": fake_types},
    ):
        ok, _ = plugin._trigger_safe_retransfer(
            fileitem=ev1.fileitem, src_path=ev1.fileitem.path, tmdb_id=104, target_season=1, target_storage="u115", transfer_type="copy", reason_code="season_not_in_tmdb"
        )
        assert ok is True
        assert captured_mt["target_path"] is None
        assert captured_mt["transfer_type"] == "copy"

    # TransferOverwriteCheck：overwrite_mode=never 时直接放行不刷告警；普通模式拦截 SDR 覆写 HDR
    ow_never = SimpleNamespace(fileitem=SimpleNamespace(path="/dl/a.mkv"), target_path="/lib/a.mkv", overwrite_mode="never", overwrite=None, source="", reason="")
    plugin.handle_transfer_overwrite_check(FakeEvent(ow_never))
    assert ow_never.overwrite is None

    ow_data = SimpleNamespace(
        fileitem=SimpleNamespace(path="/vol1/downloads/Fire.S01E01.2160p-UBWEB.mkv"),
        target_path="/vol1/media/Fire.S01E01.mkv",
        target_storage="u115",
        overwrite_mode="size",
        overwrite=None,
        source="",
        reason="",
    )
    with patch.object(
        plugin,
        "_lookup_existing_transfer_by_dest",
        return_value={"status": True, "src": "/vol1/downloads/Fire.S01E01.2160p.HDR-ADWeb.mkv", "title": "火场追凶", "seasons": "S01"},
    ):
        plugin.handle_transfer_overwrite_check(FakeEvent(ow_data))
        assert ow_data.overwrite is False and ow_data.source == "LibraryGuard"

    # 订阅预配写入全局 CustomIdentifiers（不碰 subscribe.custom_words、无 @global），撤回干净还原（C1）
    global_rules = ["# user existing", "Foo => Bar"]
    sub_item = {
        "id": 42,
        "name": "大宋提刑官",
        "type": "电视剧",
        "season": 2,
        "state": "R",
        "best_version": False,
        "custom_words": "",
        "media_source": "themoviedb",
        "media_id": "82186",
        "total_episode": 0,  # 新建订阅尚未同步集数
        "lack_episode": 0,
    }
    with (
        patch.object(plugin, "_load_active_subscriptions", return_value=[sub_item]),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=2, episode_count=41, air_year=2006, name="第 2 季")]),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "大宋提刑官", "original_name": "大宋提刑官", "alternative_titles": {"results": [{"iso_3166_1": "US", "title": "Judge of Song Dynasty"}]}}),
        patch.object(plugin, "_read_custom_identifiers", side_effect=lambda: (list(global_rules), False)),
        patch.object(plugin, "_write_custom_identifiers", side_effect=lambda rules, as_str=False: global_rules.__setitem__(slice(None), list(rules))),
        patch.object(plugin, "_collect_regression_filenames", return_value=["Breaking.Bad.S02E01.2009.mkv"]),
    ):
        r_pre = plugin.api_precheck_subs_now()
        assert set(r_pre.keys()) == {"success", "message", "data"}
        assert r_pre["success"] is True
        assert any("# [LibraryGuard-Sub #42]" in x for x in global_rules)
        assert not any("@global" in x for x in global_rules)
        assert sub_item["custom_words"] == ""

        r_rb = plugin.api_rollback_sub_rule(payload={"sub_id": 42})
        assert set(r_rb.keys()) == {"success", "message", "data"}
        assert r_rb["success"] is True
        assert global_rules == ["# user existing", "Foo => Bar"]


def test_v2_self_heal_fail_closed_allowlist_and_late_straggler_drain():
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_transfer_guard": True,
            "auto_apply_rules": True,
            "auto_retransfer_healed": True,
            "enable_llm": False,
            "notify": False,
        }
    )

    # R1: offset_rule 放行清单只绑定整数目标季（如 1），绝不通配 None；
    # 若新写入识别词未生效（重整时仍识别为 S02），必须保持 fail-closed 拦截且不循环调用自愈
    plugin._register_self_heal_allow("/dl/Frieren/Frieren.S02E01.2026.mkv", 1, reason_code="season_not_in_tmdb")
    plugin._register_self_heal_allow("/dl/Frieren/Frieren.S02E01.2026.mkv", None, reason_code="season_not_in_tmdb")
    assert plugin._is_self_heal_allowed("/dl/Frieren/Frieren.S02E01.2026.mkv", 1, "season_not_in_tmdb") is True
    assert plugin._is_self_heal_allowed("/dl/Frieren/Frieren.S02E01.2026.mkv", 2, "season_not_in_tmdb") is False
    assert plugin._is_self_heal_allowed("/dl/Frieren/Frieren.S02E01.2026.mkv", None, "season_not_in_tmdb") is False

    # R2: 规则提交与重整途中晚到的同批次文件必须被排空补传，完成后原子释放 dedup_key 让后续新文件不滞留，
    # 且已重整过但仍触发拦截的同一文件保持阻断且不二次触发后台自愈
    fi1 = SimpleNamespace(path="/dl/Frieren/Frieren.S02E01.2026.mkv")
    fi2 = SimpleNamespace(path="/dl/Frieren/Frieren.S02E02.2026.mkv")
    fi3 = SimpleNamespace(path="/dl/Frieren/Frieren.S02E03.2026.mkv")
    dedup_key = "ti:209867:/dl/Frieren:season_not_in_tmdb"
    assert plugin._enqueue_heal_item(dedup_key, fi1, fi1.path) is True

    retransferred: list = []

    def _fake_validate_and_commit(**kw):
        # 模拟规则校验写入期间，第 2 集晚到被拦截并入队
        assert plugin._enqueue_heal_item(dedup_key, fi2, fi2.path) is False
        return guard_rules.SandboxResult(passed=True, normalized_rule="Frieren.S02E => Frieren.S01E && EP+28"), True

    def _fake_retransfer(**kw):
        retransferred.append((kw["src_path"], kw["target_season"], kw["allow_season"]))
        plugin._register_self_heal_allow(kw["src_path"], kw["allow_season"], reason_code=kw["reason_code"])
        plugin._mark_path_retransferred(kw["src_path"])
        # 模拟第 1 集重整期间，第 3 集晚到入队
        if kw["src_path"] == fi1.path:
            assert plugin._enqueue_heal_item(dedup_key, fi3, fi3.path) is False
        return True, "ok"

    s1_eps = (
        [guard_rules.TmdbEpisodeInfo(episode_number=i, air_date=f"2023-10-{(i % 28) + 1:02d}") for i in range(1, 29)]
        + [guard_rules.TmdbEpisodeInfo(episode_number=i, air_date=f"2026-01-{((i - 28) % 28) + 1:02d}") for i in range(29, 39)]
    )
    tmdb_seasons = [guard_rules.TmdbSeasonInfo(season_number=1, episode_count=38, air_year=2023)]
    with (
        patch.object(plugin, "_fetch_tmdb_episodes", return_value=s1_eps),
        patch.object(plugin, "_validate_and_commit_rule", side_effect=_fake_validate_and_commit),
        patch.object(plugin, "_trigger_safe_retransfer", side_effect=_fake_retransfer),
    ):
        res = plugin._heal_intercepted_transfer(
            rec_id="rec1",
            dedup_key=dedup_key,
            fileitem=fi1,
            src_path=fi1.path,
            title="葬送的芙莉莲",
            tmdb_id=209867,
            meta_season=2,
            meta_begin_episode=1,
            intercept_reason="季号不存在",
            reason_code="season_not_in_tmdb",
            tmdb_seasons=tmdb_seasons,
            target_storage="u115",
            orig_transfer_type="move",
            cfg=plugin._snapshot_config(),
        )
    assert res["heal_status"] == "healed"
    assert [p for p, _ms, _as in retransferred] == [fi1.path, fi2.path, fi3.path]
    # manual_season=None (让新规则算集数)，allow_season=1 (严格绑定整数目标季)
    assert all(ms is None and als == 1 for _p, ms, als in retransferred)
    # 队列已排空且 dedup_key 已原子释放
    assert dedup_key not in plugin._intercept_dedup

    # 若 fi1 规则未生效仍被解析为 S02 再次进入拦截：必须 fail-closed 阻断且绝不再启动后台自愈
    ev_retry_broken = SimpleNamespace(
        fileitem=fi1,
        meta=SimpleNamespace(begin_season=2, begin_episode=1, end_episode=1, apply_words=[]),
        mediainfo=SimpleNamespace(type="电视剧", tmdb_id=209867, title="葬送的芙莉莲"),
        cancel=False,
        source="",
        reason="",
    )
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=tmdb_seasons),
        patch.object(plugin, "_submit_bg_task", return_value=True) as mock_bg,
    ):
        plugin.handle_transfer_intercept(FakeEvent(ev_retry_broken))
        assert ev_retry_broken.cancel is True
        mock_bg.assert_not_called()

    # 而后续新到达的 fi4 可以正常启动新自愈（不再滞留 10 分钟）
    fi4 = SimpleNamespace(path="/dl/Frieren/Frieren.S02E04.2026.mkv")
    ev_new = SimpleNamespace(
        fileitem=fi4,
        meta=SimpleNamespace(begin_season=2, begin_episode=4, end_episode=4, apply_words=[]),
        mediainfo=SimpleNamespace(type="电视剧", tmdb_id=209867, title="葬送的芙莉莲"),
        cancel=False,
        source="",
        reason="",
    )
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=tmdb_seasons),
        patch.object(plugin, "_submit_bg_task", return_value=True) as mock_bg2,
    ):
        plugin.handle_transfer_intercept(FakeEvent(ev_new))
        assert ev_new.cancel is True
        mock_bg2.assert_called_once()


# ------------------------------------------------------------------
# 9. v2.1 综艺专项护栏测试：非正片排除、日期映射、上下分段策略、先导片偏移与覆写保护
# ------------------------------------------------------------------


def test_v21_variety_classification_exclude_and_self_collision():
    import re

    assert guard_rules.is_variety_media(genre_ids=[10764, 35]) is True
    assert guard_rules.is_variety_media(tmdb_info={"genres": [{"id": 10767, "name": "Talk"}]}) is True
    assert guard_rules.is_variety_media(category="综艺") is True
    assert guard_rules.is_variety_media(genre_ids=[18, 99], category="纪录片") is False

    # 命中真实 PT 综艺非正片
    assert guard_rules.classify_variety_extra_tag(
        "现在就出发.纯享.Natural.High.S04E16.Pure.2026.2160p.TX.WEB-DL-ADWeb.mkv",
        show_titles=["现在就出发"],
    ) == "纯享"
    assert guard_rules.classify_variety_extra_tag(
        "现在就出发.加更.Natural.High.S03E17.Plus.2025.2160p-ADWeb.mp4",
        show_titles=["现在就出发"],
    ) == "加更"
    assert guard_rules.classify_variety_extra_tag(
        "喜人奇妙夜.Amazing.Night.S03E01.Pure.2026.2160p-ADWeb.mkv",
        show_titles=["喜人奇妙夜"],
    ) == "Pure"

    # 不误伤正片、流媒体厂牌 Disney.Plus / Apple.TV.Plus、以及节目自身片名
    assert guard_rules.classify_variety_extra_tag("现在就出发.Natural.High.S04E01.2023.2160p-HHWEB.mkv") == ""
    assert guard_rules.classify_variety_extra_tag("Show.S01E01.2025.2160p.Disney.Plus.WEB-DL.mkv") == ""
    assert guard_rules.classify_variety_extra_tag("Show.S01E01.2025.2160p.Apple.TV.Plus.WEB-DL.mkv") == ""
    assert guard_rules.classify_variety_extra_tag("纯享音乐会.S01E01.2026.2160p.mkv", show_titles=["纯享音乐会"]) == ""
    assert guard_rules.classify_variety_extra_tag("某综艺.第1期正片(含彩蛋).2026.mkv") == ""

    # 排除正则合法且防自撞、保留全局默认排除词
    ex = guard_rules.build_variety_exclude_for_show(
        cn_title="纯享音乐会",
        en_title="Pure Music",
        existing_default_exclude="CAM|TS",
    )
    pat = re.compile(ex)
    assert pat.search("CAM.2026.mkv")
    assert pat.search("某综艺.加更.S01E01.Plus.mkv")
    assert not pat.search("纯享音乐会.Pure.Music.S01E01.2026.mkv")
    assert not pat.search("某综艺.S01E01.Disney.Plus.WEB-DL.mkv")


def test_v21_variety_date_split_part_and_pilot_offset():
    # 日期提取与 TMDB air_date 对齐（含 ±1 天容差，拒绝同日两集歧义）
    d1 = guard_rules.extract_air_date_from_filename("奔跑吧.20250412.2160p.WEB-DL.mkv")
    assert d1 is not None and d1.isoformat() == "2025-04-12"
    eps_single = [
        guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2025-04-12", name="第1期"),
        guard_rules.TmdbEpisodeInfo(episode_number=2, air_date="2025-04-19", name="第2期"),
    ]
    assert guard_rules.match_variety_episode_by_date(d1, eps_single).episode_number == 1
    d_pre = guard_rules.extract_air_date_from_filename("奔跑吧.2025.04.18.2160p.mkv")
    assert guard_rules.match_variety_episode_by_date(d_pre, eps_single, max_day_diff=1).episode_number == 2

    # 分段提取与策略：split_two vs single
    p_down = guard_rules.extract_variety_part_from_filename("综艺.第2期下.20250419.2160p.mkv")
    assert p_down is not None and p_down.period_num == 2 and p_down.part_index == 2 and p_down.part_label == "Part2"

    eps_split_two = [
        guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2025-04-12", name="第1期上"),
        guard_rules.TmdbEpisodeInfo(episode_number=2, air_date="2025-04-12", name="第1期下"),
        guard_rules.TmdbEpisodeInfo(episode_number=3, air_date="2025-04-19", name="第2期上"),
        guard_rules.TmdbEpisodeInfo(episode_number=4, air_date="2025-04-19", name="第2期下"),
    ]
    assert guard_rules.detect_tmdb_variety_split_strategy(eps_split_two) == "split_two"
    # 同日两集时纯日期匹配应返回 None（不瞎猜），由 split 解析精确落到 E04
    d2 = guard_rules.extract_air_date_from_filename("综艺.第2期下.20250419.2160p.mkv")
    assert guard_rules.match_variety_episode_by_date(d2, eps_split_two) is None
    res_two = guard_rules.resolve_variety_split_target(
        part_hint=p_down, file_date=d2, tmdb_episodes=eps_split_two, meta_begin_episode=2, meta_part=""
    )
    assert res_two is not None and res_two[0] == 4 and res_two[1] == ""

    # single 策略下，未保留 Part 标识时补齐 Part2 防覆盖上集
    res_one = guard_rules.resolve_variety_split_target(
        part_hint=p_down, file_date=d2, tmdb_episodes=eps_single, meta_begin_episode=2, meta_part=""
    )
    assert res_one is not None and res_one[0] == 2 and res_one[1] == "Part2"

    # 先导片占第 1 集检测
    eps_pilot = [
        guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2026-01-01", name="先导片：集结出发"),
        guard_rules.TmdbEpisodeInfo(episode_number=2, air_date="2026-01-08", name="第1期：草原之旅"),
    ]
    pilot = guard_rules.detect_variety_pilot_offset(eps_pilot)
    assert pilot is not None and pilot[0] == 1


def test_v21_variety_intercept_overwrite_preprovision_and_audit():
    seasons = [
        guard_rules.TmdbSeasonInfo(season_number=1, episode_count=10, air_year=2023),
        guard_rules.TmdbSeasonInfo(season_number=4, episode_count=20, air_year=2026),
    ]
    eps_s4 = [
        guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2026-04-12", name="第1期"),
        guard_rules.TmdbEpisodeInfo(episode_number=2, air_date="2026-04-19", name="第2期"),
    ]

    # 1) 整理前拦截：非正片秒拦，但 TMDB 当集本身就是先导片时放行
    dec_extra = guard_rules.evaluate_transfer_intercept(
        src_path="/dl/现在就出发.Natural.High.S04/现在就出发.纯享.Natural.High.S04E16.Pure.2026.mkv",
        meta_season=4,
        meta_begin_episode=16,
        meta_end_episode=16,
        tmdb_seasons=seasons,
        is_variety=True,
        show_titles=["现在就出发"],
        tmdb_season_episodes=eps_s4,
    )
    assert dec_extra.should_cancel and dec_extra.reason_code == "variety_extra_in_main_season"

    eps_pilot = [guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2026-04-05", name="先导片")]
    dec_pilot_ok = guard_rules.evaluate_transfer_intercept(
        src_path="/dl/某综艺/某综艺.先导片.S04E01.2026.mkv",
        meta_season=4,
        meta_begin_episode=1,
        meta_end_episode=1,
        tmdb_seasons=seasons,
        is_variety=True,
        show_titles=["某综艺"],
        tmdb_season_episodes=eps_pilot,
    )
    assert dec_pilot_ok.should_cancel is False

    # 2) 覆写裁判：拒绝纯享覆写正片、拒绝下集覆写上集、放行 S04 明确季标跨年洗版
    ow_extra = guard_rules.evaluate_overwrite_check(
        src_path="/dl/现在就出发.纯享.Natural.High.S04E01.Pure.2026.2160p.mkv",
        existing_src_hint="/dl/Natural.High.S04E01.2023.2160p.mkv",
        meta_season=4,
        tmdb_seasons=seasons,
        is_variety=True,
        show_titles=["现在就出发"],
    )
    assert ow_extra.reject_overwrite and ow_extra.reason_code == "variety_extra_overwrite_main"

    ow_part = guard_rules.evaluate_overwrite_check(
        src_path="/dl/某综艺.第1期下.2026.2160p.mkv",
        existing_src_hint="/dl/某综艺.第1期上.2026.2160p.mkv",
        meta_season=4,
        tmdb_seasons=seasons,
        is_variety=True,
    )
    assert ow_part.reject_overwrite and ow_part.reason_code == "variety_part_overwrite_conflict"

    ow_s4_wash = guard_rules.evaluate_overwrite_check(
        src_path="/dl/Natural.High.S04E01.2023.2160p.HDR.mkv",
        existing_src_hint="/dl/Natural.High.S04E01.2026.1080p.mkv",
        meta_season=4,
        tmdb_seasons=seasons,
        is_variety=True,
    )
    assert ow_s4_wash.reject_overwrite is False

    # 3) 插件端到端：日期命名多文件批次自愈（零大模型，逐文件映射不同集号 + EpisodeFormat）
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_variety_guard": True,
            "enable_transfer_guard": True,
            "auto_retransfer_healed": True,
            "enable_llm": False,
            "notify": False,
        }
    )
    fi_d1 = SimpleNamespace(path="/dl/Show/某综艺.20260412.2160p.mkv")
    fi_d2 = SimpleNamespace(path="/dl/Show/某综艺.20260419.2160p.mkv")
    dedup_key = "ti:999:/dl/Show:variety_date_episode_mismatch"
    assert plugin._enqueue_heal_item(dedup_key, fi_d1, fi_d1.path) is True
    assert plugin._enqueue_heal_item(dedup_key, fi_d2, fi_d2.path) is False

    captured_calls = []

    def _fake_rt(**kw):
        captured_calls.append((kw["src_path"], kw["target_season"], kw.get("target_episode"), kw.get("target_part")))
        return True, "ok"

    with patch.object(plugin, "_trigger_safe_retransfer", side_effect=_fake_rt):
        res_heal = plugin._heal_intercepted_transfer(
            rec_id="vrec1",
            dedup_key=dedup_key,
            fileitem=fi_d1,
            src_path=fi_d1.path,
            title="某综艺",
            tmdb_id=999,
            meta_season=4,
            meta_begin_episode=12,
            intercept_reason="日期映射不符",
            reason_code="variety_date_episode_mismatch",
            decision_details={"target_episode": 1},
            tmdb_seasons=seasons,
            season_episodes=eps_s4,
            is_variety=True,
            target_storage="u115",
            orig_transfer_type="move",
            cfg=plugin._snapshot_config(),
        )
    assert res_heal["heal_status"] == "healed"
    assert captured_calls == [
        (fi_d1.path, 4, 1, ""),
        (fi_d2.path, 4, 2, ""),
    ]

    # 4) 综艺订阅预配自动补齐 exclude（跳过已有自定义 exclude）并支持一键撤回
    sub_updates = {}
    sub_empty = {
        "id": 801,
        "name": "现在就出发",
        "type": "电视剧",
        "season": 4,
        "state": "R",
        "best_version": False,
        "exclude": "",
        "media_source": "themoviedb",
        "media_id": "231072",
        "total_episode": 10,
        "lack_episode": 4,
    }
    sub_custom = {
        "id": 802,
        "name": "喜人奇妙夜",
        "type": "电视剧",
        "season": 3,
        "state": "R",
        "best_version": False,
        "exclude": "纯享|加更",
        "media_source": "themoviedb",
        "media_id": "257161",
        "total_episode": 10,
        "lack_episode": 4,
    }

    def _fake_upd(sid, val, **kw):
        sub_updates[sid] = val
        return True

    with (
        patch.object(plugin, "_load_active_subscriptions", return_value=[sub_empty, sub_custom]),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=seasons),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "现在就出发", "genres": [{"id": 10764, "name": "Reality"}]}),
        patch.object(plugin, "_get_default_subscribe_exclude", return_value="CAM"),
        patch.object(plugin, "_update_subscribe_exclude", side_effect=_fake_upd),
        patch.object(plugin, "_read_custom_identifiers", return_value=([], False)),
        patch.object(plugin, "_write_custom_identifiers"),
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
    ):
        r_pre = plugin.api_precheck_subs_now()
        assert set(r_pre.keys()) == {"success", "message", "data"}
        assert r_pre["success"] is True
        assert 801 in sub_updates and "CAM" in sub_updates[801] and "纯享" in sub_updates[801]
        assert 802 not in sub_updates  # 绝不覆盖用户已有自定义 exclude

        r_rb = plugin.api_rollback_variety_exclude(payload={"sub_id": 801})
        assert set(r_rb.keys()) == {"success", "message", "data"}
        assert r_rb["success"] is True
        assert sub_updates[801] is None

    # 5) 巡检检出存量综艺非正片混入、未配排除词与先导片 +1 偏移
    tr_findings = guard_rules.audit_transfer_history_rows(
        [
            {
                "status": True,
                "type": "电视剧",
                "tmdb_id": 231072,
                "title": "现在就出发",
                "seasons": "S04",
                "episodes": "E16",
                "src": "/dl/现在就出发.纯享.Natural.High.S04E16.Pure.2026.mkv",
                "dest": "/vol1/media/serials/show/现在就出发 (2023)/Season 4/现在就出发 - S04E16.mkv",
            }
        ],
        tmdb_seasons_by_id={231072: seasons},
        variety_tmdb_ids={231072},
    )
    assert any(f.kind == "variety_extra_in_main_season" for f in tr_findings)

    sub_findings = guard_rules.audit_subscriptions(
        [sub_empty],
        variety_tmdb_ids={231072},
        variety_season_episodes_by_key={
            (231072, 4): [
                guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2026-01-01", name="先导片"),
                guard_rules.TmdbEpisodeInfo(episode_number=2, air_date="2026-01-08", name="第1期"),
            ]
        },
    )
    sub_kinds = {f.kind for f in sub_findings}
    assert "variety_missing_exclude" in sub_kinds
    assert "variety_pilot_offset_hint" in sub_kinds


def test_v21_cold_audit_regressions_and_scrapable_plus():
    import re

    # C4: 全局默认排除词带行首 (?i) 时合并必须合法编译，不抛 re.error
    ex_flags = guard_rules.build_variety_exclude_for_show(
        cn_title="純享之夜",  # 繁体片名须同时避让简体「纯享」
        en_title="Behind-The-Scenes Club",  # 连字符片名须归一化避让
        existing_default_exclude=r"(?i)\bCAM\b|\bTC\b",
    )
    compiled = re.compile(ex_flags, re.IGNORECASE)
    assert compiled.search("cam.2026.mkv")
    assert not compiled.search("纯享之夜.S01E01.mkv")
    assert not compiled.search("Behind.The.Scenes.Club.S01E01.mkv")
    # M1: 不误伤 HDR10.Plus / Dolby.Digital.Plus / ESPN.Plus / BET.Plus / 会员版 / BTS
    for benign in (
        "Show.S01E01.2160p.HDR10.Plus.WEB-DL.mkv",
        "Show.S01E01.Dolby.Digital.Plus.5.1.mkv",
        "Show.S01E01.ESPN.Plus.WEB-DL.mkv",
        "Show.S01E01.BET.Plus.WEB-DL.mkv",
        "某综艺.第1期.会员版.2160p.mkv",
        "Show.feat.BTS.S01E01.2026.mkv",
    ):
        assert guard_rules.classify_variety_extra_tag(benign) == "", f"不应误伤: {benign}"
        assert not compiled.search(benign), f"订阅排除词不应误伤: {benign}"

    # C3: 上/中/下 三段互不碰撞，下不覆盖中，split_two 拒绝把「中」塞入两集槽位
    p_up = guard_rules.extract_variety_part_from_filename("某综艺.第1期【上】.2026.mkv")
    p_mid = guard_rules.extract_variety_part_from_filename("某综艺.第1期中.2026.mkv")
    p_down = guard_rules.extract_variety_part_from_filename("某综艺.第1期下.2026.mkv")
    assert p_up and p_mid and p_down
    assert len({(p.part_index, p.part_label) for p in (p_up, p_mid, p_down)}) == 3
    ow_mid_down = guard_rules.evaluate_overwrite_check(
        src_path="/dl/某综艺.第1期下.2026.mkv",
        existing_src_hint="/dl/某综艺.第1期中.2026.mkv",
        meta_season=1,
        is_variety=True,
    )
    assert ow_mid_down.reject_overwrite and ow_mid_down.reason_code == "variety_part_overwrite_conflict"

    # C2 + M6: 新季首周 2 集带冒号「第1期上：出发」「第1期下：游戏」识别为 split_two；
    # 集号已对齐后即使 meta_part="Part2" 也不再拦截（杜绝死循环）；仅有 1 集返回 unknown 不盲判
    eps_week1 = [
        guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2026-04-12", name="第1期上：出发"),
        guard_rules.TmdbEpisodeInfo(episode_number=2, air_date="2026-04-12", name="第1期下：游戏"),
    ]
    assert guard_rules.detect_tmdb_variety_split_strategy(eps_week1) == "split_two"
    assert guard_rules.resolve_variety_split_target(
        part_hint=p_down, file_date=None, tmdb_episodes=eps_week1, meta_begin_episode=2, meta_part="Part2"
    ) is None
    assert guard_rules.resolve_variety_split_target(
        part_hint=p_mid, file_date=None, tmdb_episodes=eps_week1, meta_begin_episode=1, meta_part=""
    ) is None
    assert guard_rules.resolve_variety_split_target(
        part_hint=p_down, file_date=None, tmdb_episodes=eps_week1[:1], meta_begin_episode=1, meta_part=""
    ) is None

    # M2: 日期提取拒绝 2025.0720p / 2025.1010bit / 2025.01-12 / [A20250412]
    for fake_date_name in (
        "Show.2025.0720p.WEB-DL.mkv",
        "Show.2025.1010bit.HEVC.mkv",
        "奔跑吧.2025.01-12.1080p.mkv",
        "Show.[A20250412].mkv",
    ):
        assert guard_rules.extract_air_date_from_filename(fake_date_name) is None, f"误解析日期: {fake_date_name}"

    # M3: 显式 Sxx 必须等于 meta_season 才豁免跨年覆写（S01E01.2020 不可冒充 S02 洗版）
    two_seasons = [
        guard_rules.TmdbSeasonInfo(season_number=1, episode_count=10, air_year=2020),
        guard_rules.TmdbSeasonInfo(season_number=2, episode_count=10, air_year=2024),
    ]
    ow_wrong_s = guard_rules.evaluate_overwrite_check(
        src_path="/dl/Show.S01E01.2020.2160p.mkv",
        existing_src_hint="/dl/Show.S02E01.2024.2160p.mkv",
        meta_season=2,
        tmdb_seasons=two_seasons,
    )
    assert ow_wrong_s.reject_overwrite and ow_wrong_s.reason_code == "cross_year_same_season"

    # C5: 英文 /show/ 目录不将常规美剧误判为综艺
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_variety_guard": True, "enable_overwrite_guard": True, "notify": False})
    with patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "Drama", "genres": [{"id": 18, "name": "Drama"}]}):
        assert plugin._is_variety_tmdb_cached(1001, dest_hint="/media/show/Drama/Season 1/Drama - S01E01.mkv") is False
    # audit_transfer_history_rows 遵守 enable_variety_audit=False 且不把 /show/ 当综艺
    assert (
        guard_rules.audit_transfer_history_rows(
            [
                {
                    "status": True,
                    "type": "电视剧",
                    "tmdb_id": 1001,
                    "title": "Drama",
                    "seasons": "S01",
                    "episodes": "E01",
                    "src": "/dl/Drama.S01E01.Pilot.2160p.mkv",
                    "dest": "/media/show/Drama/Season 1/Drama - S01E01.mkv",
                }
            ],
            variety_tmdb_ids=set(),
            enable_variety_audit=True,
        )
        == []
    )

    # M4: 用户手动改过 exclude 后，api_rollback_variety_exclude 拒绝覆盖手写规则
    plugin.save_data(
        "sub_variety_ledger",
        [{"sub_id": 901, "title": "现在就出发", "season": 4, "applied_exclude": "纯享|花絮", "previous_exclude": "", "status": "applied"}],
    )
    with (
        patch.object(plugin, "_get_subscription_by_id", return_value={"id": 901, "exclude": "用户手写规则"}),
        patch.object(plugin, "_update_subscribe_exclude") as mock_upd,
    ):
        rb = plugin.api_rollback_variety_exclude(payload={"sub_id": 901})
        assert rb["success"] is False
        mock_upd.assert_not_called()

    # M5: 自愈放行清单绝不绕过 TransferOverwriteCheck 的画质降级保护
    plugin._register_self_heal_allow("/dl/Show.S01E01.1080p.mkv", 1, reason_code="season_not_in_tmdb")
    ow_ev = SimpleNamespace(
        fileitem=SimpleNamespace(path="/dl/Show.S01E01.1080p.mkv"),
        target_path="/lib/Show.S01E01.mkv",
        target_storage="u115",
        overwrite_mode="size",
        overwrite=None,
        source="",
        reason="",
    )
    with patch.object(
        plugin,
        "_lookup_existing_transfer_by_dest",
        return_value={"status": True, "src": "/dl/Show.S01E01.2160p.HDR.mkv", "title": "Show", "seasons": "S01"},
    ):
        plugin.handle_transfer_overwrite_check(FakeEvent(ow_ev))
        assert ow_ev.overwrite is False

    # 可刮削加更（TMDB Season 0 维护加更词条）：订阅放行加更/Plus，误入正片季时自动改道 Season 0
    s0_scrapable = [
        guard_rules.TmdbEpisodeInfo(episode_number=206, air_date="2026-12-07", name="第4季 第9期加更"),
        guard_rules.TmdbEpisodeInfo(episode_number=214, air_date="2026-12-14", name="第4季 第10期加更"),
        guard_rules.TmdbEpisodeInfo(episode_number=217, air_date="2026-12-19", name="第4季 特别加更"),
    ]
    assert guard_rules.has_scrapable_variety_plus_specials(s0_scrapable, season_number=4) is True
    ex_allow_plus = guard_rules.build_variety_exclude_for_show(cn_title="现在就出发", allow_plus=True)
    p_ap = re.compile(ex_allow_plus, re.IGNORECASE)
    assert not p_ap.search("现在就出发.加更.Natural.High.S04E09.Plus.2026.mkv")
    assert p_ap.search("现在就出发.纯享.Natural.High.S04E09.Pure.2026.mkv")
    m_s0 = guard_rules.match_variety_plus_special_episode(
        "现在就出发.加更.Natural.High.S04E09.Plus.2026.mkv",
        season_number=4,
        episode_number=9,
        s0_episodes=s0_scrapable,
    )
    assert m_s0 is not None and m_s0.episode_number == 206

    # 端到端验证：同目录混放「加更 + 纯享」时（包括先纯享后加更与同队列纵深防线）：
    # 1) handle_transfer_intercept 将 :plus 与 :other 拆分独立队列，绝不互相饿死；
    # 2) V1 即使同队列混入纯享文件，也会逐文件校验只改道真加更（含中文期号），绝不把纯享覆盖写入 Season 0！
    fi_pure = SimpleNamespace(path="/dl/NowGo/现在就出发.纯享.Natural.High.S04E09.Pure.2026.mkv")
    fi_plus = SimpleNamespace(path="/dl/NowGo/现在就出发.加更.Natural.High.S04E09.Plus.2026.mkv")
    fi_plus_cn = SimpleNamespace(path="/dl/NowGo/现在就出发.第4季第10期加更.2026.mkv")
    ev_pure = SimpleNamespace(
        fileitem=fi_pure,
        meta=SimpleNamespace(begin_season=4, begin_episode=9, end_episode=9, part="", apply_words=[]),
        mediainfo=SimpleNamespace(type="电视剧", tmdb_id=231620, title="现在就出发", genre_ids=[10764]),
        target_storage="u115",
        target_path="/vol1/media/serials/综艺/现在就出发/Season 4/S04E09.mkv",
        transfer_type="move",
        cancel=False,
        source="",
        reason="",
    )
    ev_plus = SimpleNamespace(
        fileitem=fi_plus,
        meta=SimpleNamespace(begin_season=4, begin_episode=9, end_episode=9, part="", apply_words=[]),
        mediainfo=SimpleNamespace(type="电视剧", tmdb_id=231620, title="现在就出发", genre_ids=[10764]),
        target_storage="u115",
        target_path="/vol1/media/serials/综艺/现在就出发/Season 4/S04E09.mkv",
        transfer_type="move",
        cancel=False,
        source="",
        reason="",
    )
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=4, episode_count=20, air_year=2026)]),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=[]),
        patch.object(plugin, "_submit_bg_task", return_value=True) as mock_bg_mix,
    ):
        plugin.handle_transfer_intercept(FakeEvent(ev_pure))
        plugin.handle_transfer_intercept(FakeEvent(ev_plus))
        assert ev_pure.cancel is True and ev_plus.cancel is True
        # 纯享 (:other) 与 加更 (:plus) 拆分为两个独立批次，均触发各自处理不饿死
        assert mock_bg_mix.call_count == 2

    dk_plus = "ti:231620:/dl/NowGo:variety_extra_in_main_season:plus"
    plugin._drain_heal_items(dk_plus)
    plugin._enqueue_heal_item(dk_plus, fi_plus, fi_plus.path)
    plugin._enqueue_heal_item(dk_plus, fi_pure, fi_pure.path)  # 故意混入纯享验证纵深防线
    plugin._enqueue_heal_item(dk_plus, fi_plus_cn, fi_plus_cn.path)  # 中文期号加更
    routed_calls = []
    with (
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=s0_scrapable),
        patch.object(
            plugin,
            "_trigger_safe_retransfer",
            side_effect=lambda **kw: (routed_calls.append((kw["src_path"], kw["target_season"], kw.get("target_episode"))), (True, "ok"))[1],
        ),
    ):
        r_v1 = plugin._heal_intercepted_transfer(
            rec_id="vplus1",
            dedup_key=dk_plus,
            fileitem=fi_plus,
            src_path=fi_plus.path,
            title="现在就出发",
            show_titles=["现在就出发"],
            tmdb_id=231620,
            meta_season=4,
            meta_begin_episode=9,
            intercept_reason="非正片混入",
            reason_code="variety_extra_in_main_season",
            decision_details={"extra_tag": "加更"},
            tmdb_seasons=[guard_rules.TmdbSeasonInfo(season_number=4, episode_count=20, air_year=2026)],
            season_episodes=[],
            is_variety=True,
            target_storage="u115",
            orig_transfer_type="move",
            cfg=plugin._snapshot_config(),
        )
    assert routed_calls == [
        (fi_plus.path, 0, 206),
        (fi_plus_cn.path, 0, 214),
    ]
    assert r_v1["heal_status"] == "blocked"  # 同批有 1 个纯享被拦截

    # 用户已在 MP 界面手动清空 exclude 时，撤回接口应平滑同步记录为 rolled_back 而不卡死
    plugin.save_data(
        "sub_variety_ledger",
        [{"sub_id": 902, "title": "现在就出发", "season": 4, "applied_exclude": "纯享|花絮", "previous_exclude": "", "status": "applied"}],
    )
    with (
        patch.object(plugin, "_get_subscription_by_id", return_value={"id": 902, "exclude": ""}),
        patch.object(plugin, "_update_subscribe_exclude") as mock_upd_cleared,
    ):
        rb_clr = plugin.api_rollback_variety_exclude(payload={"sub_id": 902})
        assert rb_clr["success"] is True
        mock_upd_cleared.assert_not_called()


# ------------------------------------------------------------------
# 10. v2.2 综艺搜索/日志闭环自强化测试：200 条正片零误伤闸门、选种/提交前钩子与日志缺集自诊
# ------------------------------------------------------------------


def test_v22_variety_learning_gate_forbidden_whitelist_and_zero_regression(tmp_path):
    # 1) 禁学词、正则元字符、白名单、节目自撞、正片回归碰撞均必须拒收
    main_files = [
        "现在就出发.Natural.High.S04E01.2026.2160p.WEB-DL.mkv",
        "某综艺.名场面.S01E01.2026.2160p.mkv",
    ]
    assert not variety_learning.validate_learned_extra_token("2160p", main_filenames=main_files).passed
    assert not variety_learning.validate_learned_extra_token("加更", main_filenames=main_files).passed
    assert not variety_learning.validate_learned_extra_token("Plus", main_filenames=main_files).passed
    assert not variety_learning.validate_learned_extra_token(".*|纯享", main_filenames=main_files).passed
    assert not variety_learning.validate_learned_extra_token("陪聊版", main_filenames=main_files, whitelist=["陪聊版"]).passed
    assert not variety_learning.validate_learned_extra_token("名场面", main_filenames=main_files).passed  # 碰撞历史正片
    assert not variety_learning.validate_learned_extra_token("出发", main_filenames=main_files, show_titles=["现在就出发"]).passed

    # 2) 合法且零误伤的新非正片词条必须通过
    ok_cn = variety_learning.validate_learned_extra_token("陪聊版", main_filenames=main_files, show_titles=["现在就出发"])
    assert ok_cn.passed and ok_cn.normalized_token == "陪聊版" and ok_cn.lang == "cn"
    ok_en = variety_learning.validate_learned_extra_token("Reaction", main_filenames=main_files, show_titles=["现在就出发"])
    assert ok_en.passed and ok_en.normalized_token == "Reaction" and ok_en.lang == "en"

    # 3) 从观测样本确定性提炼高频修饰词（必须具备同集正片对比证据 + 出现 >= 2 次；无对比的平台/技术标签绝不误学）
    obs = [
        {"tmdb_id": 231620, "season": 4, "episodes": [1], "title": "现在就出发", "torrent_title": "现在就出发.S04E01.2026.2160p.AMZN.mkv", "inner_files": []},
        {"tmdb_id": 231620, "season": 4, "episodes": [1], "title": "现在就出发", "torrent_title": "现在就出发.陪聊版.S04E01.2026.mkv", "inner_files": []},
        {"tmdb_id": 231620, "season": 4, "episodes": [2], "title": "现在就出发", "torrent_title": "现在就出发.陪聊版.S04E02.2026.mkv", "inner_files": []},
        {"tmdb_id": 257161, "season": 3, "episodes": [1], "title": "喜人奇妙夜", "torrent_title": "喜人奇妙夜.S03E01.2026.2160p.mkv", "inner_files": []},
        {"tmdb_id": 257161, "season": 3, "episodes": [1], "title": "喜人奇妙夜", "torrent_title": "喜人奇妙夜.S03E01.Reaction.2026.2160p.mkv", "inner_files": []},
        {"tmdb_id": 257161, "season": 3, "episodes": [2], "title": "喜人奇妙夜", "torrent_title": "喜人奇妙夜.S03E02.Reaction.2026.2160p.mkv", "inner_files": []},
        {"tmdb_id": 257161, "season": 3, "episodes": [3], "title": "喜人奇妙夜", "torrent_title": "喜人奇妙夜.单次词版.S03E03.2026.mkv", "inner_files": []},
        # 仅有 2 条带 【杜比视界】 / AMZN 的正常正片（无对比且在禁学表）绝不可被学出
        {"tmdb_id": 99999, "season": 1, "episodes": [1], "title": "新综艺", "torrent_title": "新综艺.【杜比视界】.S01E01.AMZN.2026.mkv", "inner_files": []},
        {"tmdb_id": 99999, "season": 1, "episodes": [2], "title": "新综艺", "torrent_title": "新综艺.【杜比视界】.S01E02.AMZN.2026.mkv", "inner_files": []},
    ]
    cands = variety_learning.extract_candidate_extra_tokens_from_observations(obs, min_occurrences=2)
    cand_tokens = {c.token for c in cands}
    assert "陪聊版" in cand_tokens and "Reaction" in cand_tokens
    assert "单次词版" not in cand_tokens and "杜比视界" not in cand_tokens and "AMZN" not in cand_tokens
    # C1: 拒绝退化标点（ReDoS）与中文序数/分段词
    assert not variety_learning.validate_learned_extra_token("a._._._._").passed
    assert not variety_learning.validate_learned_extra_token("第一季").passed
    assert not variety_learning.validate_learned_extra_token("上集").passed

    # 4) 尾部日志抽取 + 全量敏感凭据脱敏（引号 JSON、带前缀 key、Basic URL、多段 Cookie）
    log_file = tmp_path / "moviepilot.log"
    log_file.write_text(
        "【INFO】2026-12-29 无关日志\n"
        '【WARNING】2026-12-29 喜人奇妙夜 候选被排除规则过滤 {"tmdb_api_key": "SECRET123456"} https://u:PASS999@pt.example.com\n'
        "【INFO】2026-12-29 喜人奇妙夜 未匹配到符合条件的资源 Cookie: sid=1; pass=COOKIESECRET777\n",
        encoding="utf-8",
    )
    lines = variety_learning.extract_relevant_log_lines(str(tmp_path), keywords=["喜人奇妙夜"])
    assert len(lines) == 2
    assert all("SECRET123456" not in ln and "PASS999" not in ln and "COOKIESECRET777" not in ln for ln in lines)


def test_v22_resource_selection_and_resource_submit_guards():
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_variety_guard": True,
            "enable_variety_learning": True,
            "notify": False,
        }
    )
    # 预先缓存 231620 的 Season 0 可刮削加更，以及 257161 的 Season 0 不可刮削加更
    s0_scrapable = [
        guard_rules.TmdbEpisodeInfo(episode_number=206, air_date="2026-12-07", name="第4季 第9期加更"),
        guard_rules.TmdbEpisodeInfo(episode_number=214, air_date="2026-12-14", name="第4季 第10期加更"),
        guard_rules.TmdbEpisodeInfo(episode_number=217, air_date="2026-12-19", name="第4季 特别加更"),
    ]
    with plugin._tmdb_cache_lock:
        plugin._tmdb_episodes_cache[(231620, 0)] = (time.monotonic() + 600, s0_scrapable)
        plugin._tmdb_episodes_cache[(257161, 0)] = (time.monotonic() + 600, [])

    # 1) ResourceSelection：自动订阅过滤不可刮削非正片，保留正片与可刮削加更；手动来源不拦截
    ctx_main = SimpleNamespace(
        media_info=SimpleNamespace(type="电视剧", tmdb_id=231620, title="现在就出发", genre_ids=[10764]),
        meta_info=SimpleNamespace(begin_season=4, begin_episode=9),
        torrent_info=SimpleNamespace(title="现在就出发.Natural.High.S04E09.2026.2160p-ADWeb", description="正片"),
    )
    ctx_pure = SimpleNamespace(
        media_info=SimpleNamespace(type="电视剧", tmdb_id=231620, title="现在就出发", genre_ids=[10764]),
        meta_info=SimpleNamespace(begin_season=4, begin_episode=9),
        torrent_info=SimpleNamespace(title="现在就出发.纯享.Natural.High.S04E09.Pure.2026.2160p-ADWeb", description="纯享"),
    )
    ctx_plus_ok = SimpleNamespace(
        media_info=SimpleNamespace(type="电视剧", tmdb_id=231620, title="现在就出发", genre_ids=[10764]),
        meta_info=SimpleNamespace(begin_season=4, begin_episode=9),
        torrent_info=SimpleNamespace(title="现在就出发.加更.Natural.High.S04E09.Plus.2026.2160p-ADWeb", description="加更"),
    )
    ctx_plus_no = SimpleNamespace(
        media_info=SimpleNamespace(type="电视剧", tmdb_id=257161, title="喜人奇妙夜", genre_ids=[10764]),
        meta_info=SimpleNamespace(begin_season=3, begin_episode=5),
        torrent_info=SimpleNamespace(title="喜人奇妙夜.加更.S03E05.Plus.2026.2160p-ADWeb", description="加更"),
    )
    rs_ev = SimpleNamespace(
        contexts=[ctx_main, ctx_pure, ctx_plus_ok, ctx_plus_no],
        origin="Subscribe",
        updated=False,
        updated_contexts=None,
        source="",
    )
    with patch.object(plugin, "_submit_bg_task", return_value=True):
        plugin.handle_resource_selection(FakeEvent(rs_ev))
    assert rs_ev.updated is True
    assert rs_ev.updated_contexts == [ctx_main, ctx_plus_ok]

    # 手动来源不剔除
    rs_manual = SimpleNamespace(contexts=[ctx_pure], origin="Manual", updated=False, updated_contexts=None, source="")
    with patch.object(plugin, "_submit_bg_task", return_value=True):
        plugin.handle_resource_selection(FakeEvent(rs_manual))
    assert rs_manual.updated is False

    # 2) ResourceSubmit：全非正片单种直接取消；含正片的混合整季包放行；user_specified=True 放行
    sub_all_extra = SimpleNamespace(
        context=ctx_pure,
        file_list=["现在就出发.纯享.S04E09.Pure.mkv", "info.nfo"],
        episodes={9},
        user_specified=False,
        cancel=False,
        source="",
        reason="",
        options={},
    )
    with patch.object(plugin, "_submit_bg_task", return_value=True):
        plugin.handle_resource_submit(FakeEvent(sub_all_extra))
    assert sub_all_extra.cancel is True

    sub_mixed_pack = SimpleNamespace(
        context=ctx_main,
        file_list=["现在就出发.S04E09.mkv", "现在就出发.纯享.S04E09.Pure.mkv"],
        episodes={9},
        user_specified=False,
        cancel=False,
        source="",
        reason="",
        options={},
    )
    with patch.object(plugin, "_submit_bg_task", return_value=True):
        plugin.handle_resource_submit(FakeEvent(sub_mixed_pack))
    assert sub_mixed_pack.cancel is False

    sub_user_forced = SimpleNamespace(
        context=ctx_pure,
        file_list=["现在就出发.纯享.S04E09.Pure.mkv"],
        episodes={9},
        user_specified=True,
        cancel=False,
        source="",
        reason="",
        options={},
    )
    with patch.object(plugin, "_submit_bg_task", return_value=True):
        plugin.handle_resource_submit(FakeEvent(sub_user_forced))
    assert sub_user_forced.cancel is False


def test_v22_end_to_end_self_learning_log_diagnosis_and_whitelist_rollback(tmp_path):
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_variety_guard": True,
            "enable_variety_learning": True,
            "enable_llm": False,
            "notify": False,
        }
    )

    # 写入观测样本（同集 E05 存在干净正片对照 + 陪聊版出现 2 次，且不碰历史正片）
    plugin._record_variety_observations_batch(
        [
            {
                "source": "resource_selection",
                "tmdb_id": 257161,
                "title": "喜人奇妙夜",
                "season": 3,
                "episodes": [5],
                "torrent_title": "喜人奇妙夜.S03E05.2026.2160p-ADWeb",
                "subtitle": "正片",
                "release_group": "ADWeb",
            },
            {
                "source": "resource_selection",
                "tmdb_id": 257161,
                "title": "喜人奇妙夜",
                "season": 3,
                "episodes": [5],
                "torrent_title": "喜人奇妙夜.陪聊版.S03E05.2026.2160p-ADWeb",
                "subtitle": "陪聊",
                "release_group": "ADWeb",
            },
            {
                "source": "resource_selection",
                "tmdb_id": 257161,
                "title": "喜人奇妙夜",
                "season": 3,
                "episodes": [6],
                "torrent_title": "喜人奇妙夜.陪聊版.S03E06.2026.2160p-ADWeb",
                "subtitle": "陪聊",
                "release_group": "ADWeb",
            },
        ]
    )

    # 写入日志样本触发缺集自诊（订阅已过播出日仍缺集且日志显示被排除词过滤）
    (tmp_path / "moviepilot.log").write_text(
        "【WARNING】2026-12-28 喜人奇妙夜 候选被排除规则过滤\n",
        encoding="utf-8",
    )
    sub_v = {
        "id": 747,
        "name": "喜人奇妙夜",
        "type": "电视剧",
        "season": 3,
        "state": "R",
        "best_version": False,
        "exclude": "纯享|花絮",
        "media_source": "themoviedb",
        "media_id": "257161",
        "total_episode": 10,
        "lack_episode": 4,
    }
    eps_s3 = [
        guard_rules.TmdbEpisodeInfo(episode_number=i, air_date=f"2026-11-{i:02d}", name=f"第{i}期")
        for i in range(1, 9)
    ]

    with (
        patch.object(plugin, "_load_active_subscriptions", return_value=[sub_v]),
        patch.object(plugin, "_collect_regression_filenames", return_value=["喜人奇妙夜.S03E01.2026.mkv"]),
        patch.object(plugin, "_is_variety_tmdb_cached", return_value=True),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=eps_s3),
        patch.object(plugin, "_get_tmdb_en_title_cached", return_value="Amazing Night"),
        patch.object(plugin, "_resolve_log_dir", return_value=str(tmp_path)),
    ):
        res_learn = plugin.api_learn_variety_now()
        assert set(res_learn.keys()) == {"success", "message", "data"}
        assert res_learn["success"] is True
        assert "陪聊版" in plugin._get_active_learned_tokens()
        assert len(res_learn["data"]["diagnoses"]) == 1
        assert res_learn["data"]["diagnoses"][0]["root_cause"] == "exclude_blocked"

        # 学到的新词条立即在整理拦截与详情页生效
        dec = guard_rules.evaluate_transfer_intercept(
            src_path="/dl/喜人奇妙夜.陪聊版.S03E05.2026.mkv",
            meta_season=3,
            meta_begin_episode=5,
            meta_end_episode=5,
            tmdb_seasons=[guard_rules.TmdbSeasonInfo(season_number=3, episode_count=10, air_year=2026)],
            is_variety=True,
            show_titles=["喜人奇妙夜"],
            extra_learned_tokens=plugin._get_active_learned_tokens(),
        )
        assert dec.should_cancel and dec.reason_code == "variety_extra_in_main_season"
        page_json = json.dumps(plugin.get_page(), ensure_ascii=False)
        assert "陪聊版" in page_json and "综艺自诊" in page_json

        # 模拟一条已把「陪聊版」写入排除词的托管综艺订阅，验证撤回并加白时同步 CAS 刷新订阅 exclude（M2）
        old_ex = guard_rules.build_variety_exclude_for_show(
            cn_title="喜人奇妙夜",
            en_title="Amazing Night",
            extra_learned_tokens=plugin._get_active_learned_tokens(),
        )
        assert "陪聊版" in old_ex
        plugin.save_data(
            "sub_variety_ledger",
            [
                {
                    "sub_id": 747,
                    "title": "喜人奇妙夜",
                    "season": 3,
                    "tmdb_id": 257161,
                    "allow_plus": False,
                    "applied_exclude": old_ex,
                    "previous_exclude": "",
                    "status": "applied",
                }
            ],
        )
        synced_sub_ex = {}

        def _fake_cas_upd(sid, val, **kw):
            synced_sub_ex[sid] = val
            return True

        # 通过 FastAPI TestClient 验证 401/403/200 鉴权、JSON body 与严格三键信封（m6）
        app = FastAPI()
        for r in plugin.get_api():
            app.add_api_route(r["path"], r["endpoint"], methods=r["methods"], dependencies=r.get("dependencies"))
        client = TestClient(app)

        def _fake_verify_token(request, response, jwt_token=None, api_key=None, api_token=None):
            if jwt_token == "admin-jwt":
                return SimpleNamespace(super_user=True, username="admin")
            if jwt_token == "user-jwt":
                return SimpleNamespace(super_user=False, username="guest")
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="未认证")

        with (
            patch.object(mod, "_import_host_security", return_value=_fake_verify_token),
            patch.object(plugin, "_update_subscribe_exclude", side_effect=_fake_cas_upd),
            patch.object(plugin, "_get_default_subscribe_exclude", return_value=""),
        ):
            assert client.post("/learn_variety_now").status_code == 401
            assert client.post("/rollback_learned_token", json={"token": "陪聊版"}).status_code == 401
            assert client.post("/rollback_learned_token", json={"token": "陪聊版"}, headers={"Authorization": "Bearer user-jwt"}).status_code == 403

            admin_headers = {"Authorization": "Bearer admin-jwt"}
            r_rb = client.post("/rollback_learned_token", json={"token": "陪聊版"}, headers=admin_headers)
            assert r_rb.status_code == 200
            res_rb = r_rb.json()
            assert set(res_rb.keys()) == {"success", "message", "data"}
            assert res_rb["success"] is True
            assert res_rb["data"]["refreshed_subs"] == 1
            assert "陪聊版" not in synced_sub_ex[747]
            assert "陪聊版" not in plugin._get_active_learned_tokens()

            r_learn2 = client.post("/learn_variety_now", headers=admin_headers)
            assert r_learn2.status_code == 200
            res_learn2 = r_learn2.json()
            assert set(res_learn2.keys()) == {"success", "message", "data"}
            assert res_learn2["success"] is True
            assert "陪聊版" not in plugin._get_active_learned_tokens()

        # M3: 验证 ResourceSelection 保留上游插件已过滤的 updated_contexts，不覆盖也不误杀整季混合包
        ctx_kept_by_upstream = SimpleNamespace(
            media_info=SimpleNamespace(type="电视剧", tmdb_id=257161, title="喜人奇妙夜", genre_ids=[10764]),
            meta_info=SimpleNamespace(begin_season=3, begin_episode=None, end_episode=None),
            torrent_info=SimpleNamespace(title="喜人奇妙夜.S03.全集含花絮.2026.2160p-ADWeb", description="全集"),
        )
        ctx_dropped_by_upstream = SimpleNamespace(
            media_info=SimpleNamespace(type="电视剧", tmdb_id=257161, title="喜人奇妙夜", genre_ids=[10764]),
            meta_info=SimpleNamespace(begin_season=3, begin_episode=1, end_episode=1),
            torrent_info=SimpleNamespace(title="喜人奇妙夜.S03E01.2026.2160p-Other", description=""),
        )
        rs_chain = SimpleNamespace(
            contexts=[ctx_kept_by_upstream, ctx_dropped_by_upstream],
            updated=True,
            updated_contexts=[ctx_kept_by_upstream],
            origin="Subscribe|{}",
            source="UpstreamPlugin",
        )
        with patch.object(plugin, "_submit_bg_task", return_value=True):
            plugin.handle_resource_selection(FakeEvent(rs_chain))
        assert rs_chain.updated_contexts == [ctx_kept_by_upstream]


def test_v221_episode_wash_dual_mode_compatibility():
    # 1) 分类矩阵：普通订阅 / 剧集分集洗版 -> 正常守护；全集洗版 / 电影洗版 / 音乐洗版 -> 跳过追更期检查
    sub_normal = {"id": 1, "name": "普通综艺", "type": "电视剧", "season": 1, "state": "R", "best_version": False, "best_version_full": False, "media_source": "themoviedb", "media_id": "257161", "total_episode": 10, "lack_episode": 5, "exclude": ""}
    sub_ep_wash = {"id": 2, "name": "分集洗版综艺", "type": "电视剧", "season": 1, "state": "R", "best_version": True, "best_version_full": False, "media_source": "themoviedb", "media_id": "257161", "total_episode": 10, "lack_episode": 10, "note": [1, 2, 3], "episode_priority": {"1": 80, "2": 80, "3": 80}, "exclude": ""}
    sub_ep_wash_all_dl = {"id": 3, "name": "分集洗版已播全下", "type": "电视剧", "season": 1, "state": "R", "best_version": True, "best_version_full": False, "media_source": "themoviedb", "media_id": "257161", "total_episode": 10, "lack_episode": 10, "note": "[1, 2, 3, 4, 5]", "episode_priority": '{"1": 80, "2": 80, "3": 80, "4": 80, "5": 80}', "exclude": "纯享"}
    sub_full_wash = {"id": 4, "name": "全集洗版综艺", "type": "电视剧", "season": 1, "state": "R", "best_version": True, "best_version_full": True, "media_source": "themoviedb", "media_id": "257161", "total_episode": 10, "lack_episode": 10, "exclude": ""}
    sub_movie_wash = {"id": 5, "name": "电影洗版", "type": "电影", "season": None, "state": "R", "best_version": True, "best_version_full": False, "effect": "DV"}
    sub_music_wash = {"id": 6, "name": "音乐洗版", "type": "音乐", "season": None, "state": "R", "best_version": True, "best_version_full": False, "effect": "Dolby Atmos"}
    sub_ep_wash_done_partial_note = {"id": 7, "name": "库内已有前8集", "type": "电视剧", "season": 1, "state": "R", "best_version": True, "best_version_full": False, "media_source": "themoviedb", "media_id": "257161", "total_episode": 10, "lack_episode": 0, "note": [9, 10], "exclude": "纯享"}
    sub_ep_wash_preexist = {"id": 8, "name": "库内已有前7集缺2集", "type": "电视剧", "season": 1, "state": "R", "best_version": True, "best_version_full": False, "media_source": "themoviedb", "media_id": "257161", "total_episode": 10, "lack_episode": 2, "note": [9], "exclude": "纯享"}
    sub_ep_wash_pilot_gap = {"id": 9, "name": "先导占坑缺E01", "type": "电视剧", "season": 1, "state": "R", "best_version": True, "best_version_full": False, "media_source": "themoviedb", "media_id": "257161", "total_episode": 10, "lack_episode": 10, "note": [2, 3, 4, 5], "exclude": "纯享"}
    sub_legacy_no_full = {"id": 10, "name": "旧宿主无full字段", "type": "电视剧", "season": 1, "state": "R", "best_version": True}

    assert guard_rules.is_full_or_non_tv_wash_subscription(sub_normal) is False
    assert guard_rules.is_full_or_non_tv_wash_subscription(sub_ep_wash) is False
    assert guard_rules.is_full_or_non_tv_wash_subscription(sub_legacy_no_full) is False
    assert guard_rules.is_full_or_non_tv_wash_subscription(sub_full_wash) is True
    assert guard_rules.is_full_or_non_tv_wash_subscription(sub_movie_wash) is True
    assert guard_rules.is_full_or_non_tv_wash_subscription(sub_music_wash) is True

    # 2) compute_effective_missing_episodes 与畸形输入防护
    assert guard_rules.compute_effective_missing_episodes(sub_ep_wash_done_partial_note) == 0
    assert guard_rules.compute_effective_missing_episodes(sub_ep_wash_preexist) == 2
    assert guard_rules.compute_effective_missing_episodes({"best_version": True, "total_episode": -1, "lack_episode": "bad", "start_episode": "x"}) == 0
    assert guard_rules.extract_downloaded_episodes_from_sub(
        {"note": [1, 1.9, True, -2, {"a": 1}, "3"], "episode_priority": {True: 90, "2": 0, "4": "inf", "5": "80", "6": None}}
    ) == {1, 3, 5}

    # 3) audit_subscriptions：普通与分集洗版均检出 variety_missing_exclude，全集洗版/电影洗版/音乐洗版均跳过
    findings = guard_rules.audit_subscriptions(
        [sub_normal, sub_ep_wash, sub_full_wash, sub_movie_wash, sub_music_wash],
        variety_tmdb_ids={257161},
    )
    f_ids = {f.finding_id for f in findings}
    assert "vex_sub:1" in f_ids
    assert "vex_sub:2" in f_ids
    assert "vex_sub:4" not in f_ids
    assert "eff:5" not in f_ids
    assert "eff:6" not in f_ids

    # 4) find_overdue_variety_subscriptions：已播 5 集（1..5）
    #   - sub_normal（缺5集，已下5集）-> 不缺
    #   - sub_ep_wash（note 只有 1..3，缺 E04/E05）-> 命中且仅报 (4, 5)
    #   - sub_ep_wash_all_dl（lack=10 但 note/ep_pri 已有 1..5）-> 绝不误报
    #   - sub_ep_wash_done_partial_note（lack=0, note=[9,10]）-> 绝不误报
    #   - sub_ep_wash_preexist（lack=2, note=[9]，前 7 集在库里）-> 绝不误报
    #   - sub_ep_wash_pilot_gap（note=[2,3,4,5]，E01 真缺且未播 E05 占坑）-> 命中且报 (1,)
    #   - sub_full_wash -> 跳过
    eps_5_aired = [
        guard_rules.TmdbEpisodeInfo(episode_number=i, air_date=f"2026-11-{i:02d}", name=f"第{i}期")
        for i in range(1, 6)
    ] + [
        guard_rules.TmdbEpisodeInfo(episode_number=i, air_date=f"2027-02-{i:02d}", name=f"第{i}期")
        for i in range(6, 11)
    ]
    from datetime import date as _date

    overdue = variety_learning.find_overdue_variety_subscriptions(
        [
            sub_normal,
            sub_ep_wash,
            sub_ep_wash_all_dl,
            sub_full_wash,
            sub_ep_wash_done_partial_note,
            sub_ep_wash_preexist,
            sub_ep_wash_pilot_gap,
        ],
        variety_tmdb_ids={257161},
        episodes_by_key={(257161, 1): eps_5_aired},
        today=_date(2026, 12, 29),
    )
    by_id = {o.sub_id: o for o in overdue}
    assert set(by_id.keys()) == {2, 9}
    assert by_id[2].lack_episode == 7
    assert by_id[2].overdue_episodes == (4, 5)
    assert by_id[9].overdue_episodes == (1,)

    # start_episode > 1 且 total_episode 过期小于 start_episode 时不误算 start_episode 之前的集
    sub_start6 = {
        "id": 11,
        "name": "中段追更",
        "type": "电视剧",
        "season": 1,
        "state": "R",
        "best_version": True,
        "best_version_full": False,
        "media_source": "themoviedb",
        "media_id": "257161",
        "start_episode": 6,
        "total_episode": 5,
        "lack_episode": 5,
        "note": [1, 2, 3],
    }
    eps_10_aired = [
        guard_rules.TmdbEpisodeInfo(episode_number=i, air_date=f"2026-11-{i:02d}", name=f"第{i}期")
        for i in range(1, 11)
    ]
    ov_start6 = variety_learning.find_overdue_variety_subscriptions(
        [sub_start6],
        variety_tmdb_ids={257161},
        episodes_by_key={(257161, 1): eps_10_aired},
        today=_date(2026, 12, 29),
    )
    assert len(ov_start6) == 1 and ov_start6[0].overdue_episodes == (6, 7, 8, 9, 10)

    # 5) _normalize_sub_row 与 preprovision_subscription：保留 best_version_full/note/episode_priority；分集洗版写入排除词，全集洗版不写入
    _mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    norm = PluginCls._normalize_sub_row(
        SimpleNamespace(
            id=2,
            name="分集洗版综艺",
            type="电视剧",
            season=1,
            best_version=1,
            best_version_full=0,
            start_episode=1,
            note=[1, 2],
            episode_priority={"1": 80},
            lack_episode=8,
            total_episode=10,
            media_source="themoviedb",
            media_id="257161",
        )
    )
    assert norm["best_version"] is True and norm["best_version_full"] is False
    assert norm["note"] == [1, 2] and norm["episode_priority"] == {"1": 80}

    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_variety_guard": True, "enable_subscribe_prerule": False, "notify": False})
    written_ex = {}

    def _fake_upd(sid, val, **kw):
        written_ex[sid] = val
        return True

    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=1, episode_count=10, air_year=2026)]),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "喜人奇妙夜", "genres": [{"id": 10764}]}),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=[]),
        patch.object(plugin, "_get_default_subscribe_exclude", return_value=""),
        patch.object(plugin, "_update_subscribe_exclude", side_effect=_fake_upd),
    ):
        r_ep = plugin.preprovision_subscription(sub_ep_wash)
        r_full = plugin.preprovision_subscription(sub_full_wash)
        r_music = plugin.preprovision_subscription(sub_music_wash)
    assert r_ep.get("variety_exclude_applied") is True
    assert 2 in written_ex and "纯享" in written_ex[2]
    assert r_full.get("variety_exclude_applied") is not True
    assert r_music.get("updated") is False
    assert 4 not in written_ex

    # 6) 真实 PT 站点前缀回归：同一条种子的 [大陆]/[新站前缀] 绝不得拿自身 inner_files 自我对照而被误学
    site_prefix_obs = [
        {
            "source": "resource_submit",
            "tmdb_id": 346330,
            "title": "一年一度笑声大会",
            "season": 1,
            "episodes": [1],
            "torrent_title": "[大陆][一年一度笑声大会][The.Big.Laugh.Show.S01E01.2026.2160p-ADWeb]",
            "inner_files": ["一年一度笑声大会.The.Big.Laugh.Show.S01E01.2026.2160p-ADWeb.mkv"],
        },
        {
            "source": "resource_submit",
            "tmdb_id": 346330,
            "title": "一年一度笑声大会",
            "season": 1,
            "episodes": [2],
            "torrent_title": "[大陆][一年一度笑声大会][The.Big.Laugh.Show.S01E02.2026.2160p-ADWeb]",
            "inner_files": ["一年一度笑声大会.The.Big.Laugh.Show.S01E02.2026.2160p-ADWeb.mkv"],
        },
        {
            "source": "resource_submit",
            "tmdb_id": 346331,
            "title": "测试新综",
            "season": 1,
            "episodes": [1],
            "torrent_title": "[自建前缀][测试新综][Test.Show.S01E01.2026.2160p-ADWeb]",
            "inner_files": ["测试新综.Test.Show.S01E01.2026.2160p-ADWeb.mkv"],
        },
        {
            "source": "resource_submit",
            "tmdb_id": 346331,
            "title": "测试新综",
            "season": 1,
            "episodes": [2],
            "torrent_title": "[自建前缀][测试新综][Test.Show.S01E02.2026.2160p-ADWeb]",
            "inner_files": ["测试新综.Test.Show.S01E02.2026.2160p-ADWeb.mkv"],
        },
    ]
    assert variety_learning.extract_candidate_extra_tokens_from_observations(site_prefix_obs) == []
    assert variety_learning.verify_token_grounded_in_observations("自建前缀", site_prefix_obs, require_contrastive=True) is False
    assert variety_learning.validate_learned_extra_token("大陆").passed is False


def test_v223_dynamic_plus_gating_on_s01_variety():
    """v2.2.3: 新开播 S01 综艺不在订阅层提前写死「加更/Plus」，改由 ResourceSubmit 实时按最新 TMDB Season 0 动态拦截或放行。"""
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_variety_guard": True, "enable_subscribe_prerule": False, "notify": False})

    sub_s01 = {
        "id": 785,
        "name": "一年一度笑声大会",
        "type": "电视剧",
        "season": 1,
        "state": "R",
        "best_version": True,
        "best_version_full": False,
        "exclude": "",
        "media_source": "themoviedb",
        "media_id": "346330",
        "total_episode": 10,
        "lack_episode": 7,
    }
    s0_no_plus_yet = [
        guard_rules.TmdbEpisodeInfo(episode_number=1, air_date="2026-12-10", name="后台探班"),
        guard_rules.TmdbEpisodeInfo(episode_number=2, air_date="2026-12-24", name="第1季 先导片"),
    ]
    s0_first_plus_added = s0_no_plus_yet + [
        guard_rules.TmdbEpisodeInfo(episode_number=8, air_date="2026-12-30", name="第1季 第1期加更"),
    ]

    # 1) 支持 ResourceSubmit 时（MP v3.3+）：preprovision 不把加更/Plus 写死进 Subscribe.exclude
    written = {}
    with (
        patch.object(mod, "_EVENT_RESOURCE_SUBMIT", "resource.submit"),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=1, episode_count=10, air_year=2026)]),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "一年一度笑声大会", "genres": [{"id": 10764}]}),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=s0_no_plus_yet),
        patch.object(plugin, "_get_default_subscribe_exclude", return_value=""),
        patch.object(plugin, "_update_subscribe_exclude", side_effect=lambda sid, val, **kw: (written.__setitem__(sid, val) or True)),
    ):
        res = plugin.preprovision_subscription(sub_s01)
    assert res.get("variety_exclude_applied") is True
    assert "纯享" in written[785]
    assert "加更" not in written[785]
    assert "Plus" not in written[785]

    # 2) ResourceSubmit 阶段：TMDB Season 0 尚未建档加更时，实时拉取 Season 0 并零流量取消提交
    ev_plus_blocked = SimpleNamespace(
        context=SimpleNamespace(
            media_info=SimpleNamespace(type="电视剧", tmdb_id=346330, title="一年一度笑声大会", genre_ids=[10764]),
            meta_info=SimpleNamespace(begin_season=1, begin_episode=1),
            torrent_info=SimpleNamespace(title="一年一度笑声大会.第1期加更.20261230.2160p-ADWeb", description="加更"),
        ),
        file_list=["一年一度笑声大会.第1期加更.20261230.2160p-ADWeb.mkv"],
        episodes=[1],
        user_specified=False,
        cancel=False,
        source="",
        reason="",
    )
    with (
        patch.object(plugin, "_fetch_tmdb_episodes", return_value=s0_no_plus_yet),
        patch.object(plugin, "_submit_bg_task", return_value=True),
    ):
        plugin.handle_resource_submit(FakeEvent(ev_plus_blocked))
    assert ev_plus_blocked.cancel is True

    # 3) 后续 TMDB Season 0 补上第 1 条加更后（缓存过期刷新）：无需改订阅，ResourceSubmit 自动放行
    with plugin._tmdb_cache_lock:
        plugin._tmdb_episodes_cache.pop((346330, 0), None)
    ev_plus_allowed = SimpleNamespace(
        context=SimpleNamespace(
            media_info=SimpleNamespace(type="电视剧", tmdb_id=346330, title="一年一度笑声大会", genre_ids=[10764]),
            meta_info=SimpleNamespace(begin_season=1, begin_episode=1),
            torrent_info=SimpleNamespace(title="一年一度笑声大会.第1期加更.20261230.2160p-ADWeb", description="加更"),
        ),
        file_list=["一年一度笑声大会.第1期加更.20261230.2160p-ADWeb.mkv"],
        episodes=[1],
        user_specified=False,
        cancel=False,
        source="",
        reason="",
    )
    with (
        patch.object(plugin, "_fetch_tmdb_episodes", return_value=s0_first_plus_added),
        patch.object(plugin, "_submit_bg_task", return_value=True),
    ):
        plugin.handle_resource_submit(FakeEvent(ev_plus_allowed))
    assert ev_plus_allowed.cancel is False

    # 4) 不支持 ResourceSubmit 的旧版宿主（_EVENT_RESOURCE_SUBMIT=None）：回退到按当时 TMDB Season 0 写进 exclude
    written_legacy = {}
    with (
        patch.object(mod, "_EVENT_RESOURCE_SUBMIT", None),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=1, episode_count=10, air_year=2026)]),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "一年一度笑声大会", "genres": [{"id": 10764}]}),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=s0_no_plus_yet),
        patch.object(plugin, "_get_default_subscribe_exclude", return_value=""),
        patch.object(plugin, "_update_subscribe_exclude", side_effect=lambda sid, val, **kw: (written_legacy.__setitem__(sid, val) or True)),
    ):
        plugin.preprovision_subscription(sub_s01)
    assert "加更" in written_legacy[785]


def test_v224_strm_sync_silent_on_success_and_notify_on_failure(tmp_path):
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    strm_dir = tmp_path / "strms"
    show_dir = strm_dir / "serials" / "Show" / "Season 1"
    show_dir.mkdir(parents=True)
    strm_file = show_dir / "Show - S01E01.strm"
    strm_file.write_text("http://example/new", encoding="utf-8")
    old_mtime = time.time() - 600
    os.utime(strm_file, (old_mtime, old_mtime))

    plugin.init_plugin(
        {
            "enabled": True,
            "enable_strm_sync": True,
            "strm_root": str(strm_dir),
            "notify": True,
        }
    )

    state_file = tmp_path / "strm_state.json"
    rel = "serials/Show/Season 1/Show - S01E01.strm"
    full_emby_path = f"{str(strm_dir).rstrip('/')}/{rel}"
    strm_sync.save_strm_state(state_file, {rel: {"sha": "old_sha_value", "attempts": 0}})

    class _FakeEmbyClient:
        def __init__(self, ok: bool, detail: str = "ok"):
            self._ok = ok
            self._detail = detail

        def build_path_to_id_map(self, stop_event=None):
            return {full_emby_path: "item-1"}

        def refresh_mediainfo_batch(self, chunk, settle_delay=2.0, stop_event=None):
            return self._ok, self._detail

        def close(self):
            return None

    # 1) 成功刷新：静默写入 recent_strm_refreshes，不推送通知
    with (
        patch.object(plugin, "_get_strm_state_file", return_value=state_file),
        patch.object(plugin, "_create_emby_client", return_value=(_FakeEmbyClient(True), "Emby")),
        patch.object(plugin, "_send_notify") as mock_notify_ok,
    ):
        res_ok = plugin.run_strm_sync(dry_run=False, trigger="schedule")
        assert res_ok["success"] is True
        mock_notify_ok.assert_not_called()
        recent = plugin._load_list_data("recent_strm_refreshes")
        assert len(recent) == 1 and recent[0]["emby_id"] == "item-1"

    # 2) 刷新批次失败：推送失败通知
    strm_sync.save_strm_state(state_file, {rel: {"sha": "old_sha_value2", "attempts": 0}})
    with (
        patch.object(plugin, "_get_strm_state_file", return_value=state_file),
        patch.object(plugin, "_create_emby_client", return_value=(_FakeEmbyClient(False, "HTTP 500"), "Emby")),
        patch.object(plugin, "_send_notify") as mock_notify_fail,
    ):
        res_fail = plugin.run_strm_sync(dry_run=False, trigger="schedule")
        assert res_fail["success"] is False
        mock_notify_fail.assert_called_once()
        assert "部分失败" in mock_notify_fail.call_args[0][0]

    # 3) 刷新异常：推送失败通知
    strm_sync.save_strm_state(state_file, {rel: {"sha": "old_sha_value3", "attempts": 0}})
    with (
        patch.object(plugin, "_get_strm_state_file", return_value=state_file),
        patch.object(plugin, "_create_emby_client", side_effect=RuntimeError("emby down")),
        patch.object(plugin, "_send_notify") as mock_notify_err,
    ):
        res_err = plugin.run_strm_sync(dry_run=False, trigger="schedule")
        assert res_err["success"] is False
        mock_notify_err.assert_called_once()
        assert "刷新失败" in mock_notify_err.call_args[0][0]


def test_v230_transfer_retry_classification_storage_agnostic_and_guards():
    now_ts = transfer_retry.parse_history_timestamp("2026-12-29 21:30:00")
    assert now_ts is not None

    # 成功历史：包含旧版本洗版前成功记录（E08 旧版 P5）与更新版本的替代成功记录（E17 已覆盖）
    success_rows = [
        {
            "id": 20001,
            "status": True,
            "type": "电视剧",
            "media_source": "themoviedb",
            "media_id": "279405",
            "seasons": "S01",
            "episodes": "E08",
            "src_storage": "local",
            "src": "/dl/Show.S01E08.DV.P5.mkv",
            "date": "2026-12-28 10:00:00",
        },
        {
            "id": 22426,
            "status": True,
            "type": "电视剧",
            "media_source": "themoviedb",
            "media_id": "254480",
            "seasons": "S01",
            "episodes": "E17",
            "src_storage": "local",
            "src": "/dl/Fire.S01E17.HDR.mkv",
            "date": "2026-12-29 11:40:00",
        },
        {
            "id": 22500,
            "status": True,
            "type": "电影",
            "media_source": "themoviedb",
            "media_id": "999",
            "seasons": "",
            "episodes": "",
            "src_storage": "local",
            "src": "/dl/Movie.2026.mkv",
            "date": "2026-12-29 12:00:00",
        },
    ]
    succ_fps, latest_ep = transfer_retry.build_success_index(success_rows)

    def _local_exists(path: str) -> bool:
        return "missing" not in path

    # 1) 本地存储 -> 本地存储临时传输失败（完全不依赖 115）：即使同集有更旧的洗版前成功记录，仍应允许重试
    row_local_wash = {
        "id": 22536,
        "status": False,
        "type": "电视剧",
        "title": "明日乐园",
        "media_source": "themoviedb",
        "media_id": "279405",
        "seasons": "S01",
        "episodes": "E08",
        "src_storage": "local",
        "dest_storage": "local",
        "src": "/dl/Show.S01E08.4K.SDR.mkv",
        "errmsg": "整理操作多次失败，请稍后重试",
        "failure_stage": "transfer",
        "auto_paused": False,
        "transfer_task_id": "task-a",
        "date": "2026-12-29 21:00:00",
    }
    d1 = transfer_retry.classify_failed_transfer_for_retry(
        row_local_wash,
        now_ts=now_ts,
        success_src_fps=succ_fps,
        latest_media_ep=latest_ep,
        active_pending_task_ids=set(),
        retry_ledger={},
        local_exists_fn=_local_exists,
    )
    assert d1.eligible is True and d1.reason_code == "eligible"

    # 2) 本地源文件已删除 -> 必须跳过
    d_missing = transfer_retry.classify_failed_transfer_for_retry(
        {**row_local_wash, "id": 22537, "src": "/dl/missing.S01E08.mkv"},
        now_ts=now_ts,
        success_src_fps=succ_fps,
        latest_media_ep=latest_ep,
        active_pending_task_ids=set(),
        retry_ledger={},
        local_exists_fn=_local_exists,
    )
    assert not d_missing.eligible and d_missing.reason_code == "local_source_missing"

    # 3) 非本地源存储（SMB / Alipan / Alist 等）：绝不误用本地 os.path.exists，应放行给宿主校验
    d_remote = transfer_retry.classify_failed_transfer_for_retry(
        {**row_local_wash, "id": 22538, "src_storage": "smb", "dest_storage": "smb", "src": "/smb/missing_on_local.mkv"},
        now_ts=now_ts,
        success_src_fps=succ_fps,
        latest_media_ep=latest_ep,
        active_pending_task_ids=set(),
        retry_ledger={},
        local_exists_fn=lambda _p: False,
    )
    assert d_remote.eligible is True

    # 4) 画质降级覆写拦截 / 识别失败 / 磁盘空间不足 -> 严禁重试
    for bad_patch, expected_code in [
        ({"failure_stage": "overwrite", "errmsg": "拒绝画质降级覆盖"}, "non_retryable_stage"),
        ({"failure_stage": "recognize", "errmsg": "未识别媒体"}, "non_retryable_stage"),
        ({"failure_stage": "transfer", "errmsg": "No space left on device"}, "permanent_or_guarded_error"),
        ({"failure_stage": "transfer", "errmsg": "Permission denied"}, "permanent_or_guarded_error"),
        ({"failure_stage": "", "errmsg": "未知业务拒绝"}, "unclassified_non_transient_error"),
        ({"auto_paused": True}, "auto_paused"),
        ({"src": "/dl/Show/SPs/NCED01.mkv"}, "extra_or_sample_file"),
        ({"date": "2026-12-29 21:29:00"}, "settling"),
        ({"date": "2026-12-20 10:00:00"}, "expired_lookback"),
    ]:
        dec = transfer_retry.classify_failed_transfer_for_retry(
            {**row_local_wash, **bad_patch},
            now_ts=now_ts,
            success_src_fps=succ_fps,
            latest_media_ep=latest_ep,
            active_pending_task_ids=set(),
            retry_ledger={},
            local_exists_fn=_local_exists,
        )
        assert not dec.eligible and dec.reason_code == expected_code, f"got {dec}"

    # 5) 旧版无 failure_stage 但明确为网络超时临时错 -> 允许重试
    d_legacy_ok = transfer_retry.classify_failed_transfer_for_retry(
        {**row_local_wash, "failure_stage": "", "errmsg": "连接超时 timeout，请稍后重试"},
        now_ts=now_ts,
        success_src_fps=succ_fps,
        latest_media_ep=latest_ep,
        active_pending_task_ids=set(),
        retry_ledger={},
        local_exists_fn=_local_exists,
    )
    assert d_legacy_ok.eligible is True

    # 6) 已被更新版本覆盖 / 同源文件已成功 / 在排队或人工复核 -> 跳过
    d_superseded = transfer_retry.classify_failed_transfer_for_retry(
        {
            **row_local_wash,
            "id": 22179,
            "media_id": "254480",
            "episodes": "E17",
            "date": "2026-12-28 21:17:48",
        },
        now_ts=now_ts,
        success_src_fps=succ_fps,
        latest_media_ep=latest_ep,
        active_pending_task_ids=set(),
        retry_ledger={},
        local_exists_fn=_local_exists,
    )
    assert not d_superseded.eligible and d_superseded.reason_code == "superseded_by_newer_success"

    d_same_src = transfer_retry.classify_failed_transfer_for_retry(
        {**row_local_wash, "id": 22501, "src": "/dl/Movie.2026.mkv"},
        now_ts=now_ts,
        success_src_fps=succ_fps,
        latest_media_ep=latest_ep,
        active_pending_task_ids=set(),
        retry_ledger={},
        local_exists_fn=_local_exists,
    )
    assert not d_same_src.eligible and d_same_src.reason_code == "same_source_succeeded"

    d_pending = transfer_retry.classify_failed_transfer_for_retry(
        row_local_wash,
        now_ts=now_ts,
        success_src_fps=succ_fps,
        latest_media_ep=latest_ep,
        active_pending_task_ids={"task-a"},
        retry_ledger={},
        local_exists_fn=_local_exists,
    )
    assert not d_pending.eligible and d_pending.reason_code == "pending_or_manual_review"

    d_pending_src = transfer_retry.classify_failed_transfer_for_retry(
        {**row_local_wash, "transfer_task_id": None},
        now_ts=now_ts,
        success_src_fps=succ_fps,
        latest_media_ep=latest_ep,
        active_pending_task_ids=set(),
        active_pending_src_fps={transfer_retry.make_src_fingerprint("local", row_local_wash["src"])},
        retry_ledger={},
        local_exists_fn=_local_exists,
    )
    assert not d_pending_src.eligible and d_pending_src.reason_code == "pending_or_manual_review"

    # 7) 冷却与最大重试次数上限
    d_cool = transfer_retry.classify_failed_transfer_for_retry(
        row_local_wash,
        now_ts=now_ts,
        success_src_fps=succ_fps,
        latest_media_ep=latest_ep,
        active_pending_task_ids=set(),
        retry_ledger={"id:22536": {"attempts": 1, "last_attempt_ts": now_ts - 600}},
        local_exists_fn=_local_exists,
    )
    assert not d_cool.eligible and d_cool.reason_code == "cooldown"

    d_max = transfer_retry.classify_failed_transfer_for_retry(
        row_local_wash,
        now_ts=now_ts,
        success_src_fps=succ_fps,
        latest_media_ep=latest_ep,
        active_pending_task_ids=set(),
        retry_ledger={"id:22536": {"attempts": 3, "last_attempt_ts": now_ts - 7200}},
        local_exists_fn=_local_exists,
    )
    assert not d_max.eligible and d_max.reason_code == "max_attempts_reached"


def test_v230_transfer_retry_plugin_e2e_service_api_and_outage_halt(tmp_path):
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    # 明确关闭 .strm / 不配置任何 115 或 Emby 路径，验证纯本地环境下自动重试仍完整工作
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_strm_sync": False,
            "strm_root": "",
            "enable_transfer_retry": True,
            "transfer_retry_interval_minutes": 20,
            "transfer_retry_max_attempts": 2,
            "transfer_retry_max_per_run": 5,
            "notify": True,
        }
    )

    services = plugin.get_service()
    svc_ids = {s["id"] for s in services}
    assert "LibraryGuard_transfer_retry" in svc_ids
    assert "LibraryGuard_strm_sync" not in svc_ids

    f1 = tmp_path / "Show.S01E01.mkv"
    f2 = tmp_path / "Show.S01E02.mkv"
    f3 = tmp_path / "Show.S01E03.mkv"
    for f in (f1, f2, f3):
        f.write_text("video", encoding="utf-8")

    # 1) 待整理队列查询异常时必须安全中止，不盲目重排
    with patch.object(plugin, "_load_active_pending_transfers", return_value=None):
        res_abort = plugin.run_failed_transfer_retry(trigger="schedule")
        assert res_abort["success"] is False

    # 2) 正常重排：仅提交 transfer 临时失败，跳过 overwrite 拦截，记录账本并通知
    failed_sample = [
        {
            "id": 101,
            "status": False,
            "type": "电视剧",
            "title": "测试剧",
            "media_source": "themoviedb",
            "media_id": "1001",
            "seasons": "S01",
            "episodes": "E01",
            "src_storage": "local",
            "dest_storage": "local",
            "src": str(f1),
            "mode": "copy",
            "errmsg": "整理操作多次失败，请稍后重试",
            "failure_stage": "transfer",
            "auto_paused": False,
            "transfer_task_id": "tk-101",
            "date": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() - 600)),
        },
        {
            "id": 102,
            "status": False,
            "type": "电视剧",
            "title": "测试剧",
            "media_source": "themoviedb",
            "media_id": "1001",
            "seasons": "S01",
            "episodes": "E02",
            "src_storage": "local",
            "dest_storage": "local",
            "src": str(f2),
            "mode": "copy",
            "errmsg": "拒绝画质降级覆盖",
            "failure_stage": "overwrite",
            "auto_paused": False,
            "transfer_task_id": "tk-102",
            "date": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() - 600)),
        },
    ]

    with (
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=failed_sample),
        patch.object(plugin, "_load_recent_transfer_rows", return_value=[]),
        patch.object(plugin, "_submit_failed_transfer_retry", return_value=("submitted", "已提交重新整理")) as mock_submit,
        patch.object(plugin, "_send_notify") as mock_notify,
    ):
        res_run = plugin.run_failed_transfer_retry(trigger="schedule")
        assert res_run["success"] is True
        assert res_run["submitted"] == 1
        assert res_run["skipped"] == 1
        mock_submit.assert_called_once()
        mock_notify.assert_called_once()

        # 冷却期内再次定时运行不应重复提交
        res_cool = plugin.run_failed_transfer_retry(trigger="schedule")
        assert res_cool["submitted"] == 0
        assert mock_submit.call_count == 1

        # 手动触发（cooldown_minutes=0）在冷却期内应允许立即重试（不超过 max_attempts=2）
        res_manual = plugin.run_failed_transfer_retry(trigger="manual")
        assert res_manual["submitted"] == 1
        assert mock_submit.call_count == 2

    # 验证详情页展示按钮与重排记录表
    page_json = json.dumps(plugin.get_page(), ensure_ascii=False)
    assert "重试失败整理" in page_json
    assert "最近整理失败自动重试" in page_json
    assert "#101" in page_json

    # 3) 连续 2 条提交失败时提前暂停本轮（防存储故障风暴）
    outage_rows = [
        {**failed_sample[0], "id": 201, "src": str(f1)},
        {**failed_sample[0], "id": 202, "src": str(f2)},
        {**failed_sample[0], "id": 203, "src": str(f3)},
    ]
    plugin.save_data("transfer_retry_ledger", {})
    with (
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=outage_rows),
        patch.object(plugin, "_load_recent_transfer_rows", return_value=[]),
        patch.object(plugin, "_submit_failed_transfer_retry", return_value=("failed", "目标存储离线")) as mock_fail_submit,
        patch.object(plugin, "_send_notify") as mock_outage_notify,
    ):
        res_out = plugin.run_failed_transfer_retry(trigger="schedule")
        assert res_out["success"] is False
        assert res_out["halted"] is True
        assert mock_fail_submit.call_count == 2  # 第 3 条被提前中止
        mock_outage_notify.assert_called_once()

    # 3b) 宿主返回 skipped 不计入 submitted、不增加尝试次数、不触发连续失败中止
    plugin.save_data("transfer_retry_ledger", {})
    with (
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=outage_rows),
        patch.object(plugin, "_load_recent_transfer_rows", return_value=[]),
        patch.object(plugin, "_submit_failed_transfer_retry", return_value=("skipped", "文件已整理过")),
        patch.object(plugin, "_send_notify") as mock_skip_notify,
    ):
        res_skip = plugin.run_failed_transfer_retry(trigger="schedule")
        assert res_skip["success"] is True
        assert res_skip["submitted"] == 0
        assert res_skip["failed"] == 0
        assert res_skip["skipped"] == 3
        assert res_skip["halted"] is False
        assert plugin.get_data("transfer_retry_ledger") == {}
        mock_skip_notify.assert_not_called()

    # 4) FastAPI 鉴权 + JSON body + 严格三键信封校验
    app = FastAPI()
    for r in plugin.get_api():
        app.add_api_route(r["path"], r["endpoint"], methods=r["methods"], dependencies=r.get("dependencies"))
    client = TestClient(app)

    def _fake_verify_token(request, response, jwt_token=None, api_key=None, api_token=None):
        if jwt_token == "admin-jwt":
            return SimpleNamespace(super_user=True, username="admin")
        if jwt_token == "user-jwt":
            return SimpleNamespace(super_user=False, username="guest")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="未认证")

    with (
        patch.object(mod, "_import_host_security", return_value=_fake_verify_token),
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=[]),
    ):
        assert client.post("/retry_failed_transfers_now", json={"dry_run": True}).status_code == 401
        assert client.post("/retry_failed_transfers_now", json={"dry_run": True}, headers={"Authorization": "Bearer user-jwt"}).status_code == 403
        resp = client.post("/retry_failed_transfers_now", json={"dry_run": True}, headers={"Authorization": "Bearer admin-jwt"})
        assert resp.status_code == 200
        body = resp.json()
        assert set(body.keys()) == {"success", "message", "data"}
        assert body["success"] is True


def test_v230_transfer_retry_audit_hardening(tmp_path):
    """覆盖冷审查全部边界：持久/非持久非破坏提交、TransferIntercept 防重放、pending 状态兼容、时区/负偏移、音乐/多集、倒序与 N+1。"""
    from datetime import timezone, timedelta

    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_transfer_retry": True})

    # 1. LibraryGuard 自身的 TransferIntercept 摘要即使被宿主标为 failure_stage="transfer"，也绝不被重试
    now_ts = time.time()
    ts_old = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_ts - 600))
    intercept_msgs = [
        "文件被识别为第 3 季，但 TMDB 仅有第 1~2 季",
        "集数 E15 超出 TMDB 第 1 季总集数（12 集）",
        "源路径包含第 2 季特征，但系统准备归入第 1 季",
        "源片年份 2025 与目标第 1 季（2020）不符，更接近 S02(2025)",
        "综艺日期 2025-04-12 对应 TMDB 第 1 季 E03（原识别为 E05）",
        "自定义未知插件拒绝原因",
        "不可重试的业务拒绝",
    ]
    for idx, msg in enumerate(intercept_msgs, start=1):
        dec = transfer_retry.classify_failed_transfer_for_retry(
            {
                "id": 9000 + idx,
                "status": False,
                "type": "电视剧",
                "title": "测试剧",
                "seasons": "S01",
                "episodes": "E01",
                "src_storage": "smb",
                "src": f"/nas/show_{idx}.mkv",
                "failure_stage": "transfer",
                "errmsg": msg,
                "date": ts_old,
            },
            now_ts=now_ts,
            success_src_fps=set(),
            latest_media_ep={},
            active_pending_task_ids=set(),
            retry_ledger={},
        )
        assert not dec.eligible, f"不应允许重试拦截消息: {msg}"

    # 1b. 已在 intercepted_transfers 登记的路径，即便报错含临时关键词也不自动重试
    dec_guard = transfer_retry.classify_failed_transfer_for_retry(
        {
            "id": 9100,
            "status": False,
            "type": "电视剧",
            "title": "测试剧",
            "seasons": "S01",
            "episodes": "E01",
            "src_storage": "smb",
            "src": "/nas/guarded.mkv",
            "failure_stage": "transfer",
            "errmsg": "整理操作多次失败，请稍后重试",
            "date": ts_old,
        },
        now_ts=now_ts,
        success_src_fps=set(),
        latest_media_ep={},
        active_pending_task_ids=set(),
        retry_ledger={},
        intercepted_src_fps={"*::/nas/guarded.mkv"},
    )
    assert not dec_guard.eligible and dec_guard.reason_code == "intercepted_by_guard"

    # 2. ISO-8601 时区偏移解析准确 & 负偏移（未来时间戳）触发 settling 保护
    tz_p8 = timezone(timedelta(hours=8))
    ts_utc = transfer_retry.parse_history_timestamp("2026-12-29T00:00:00Z")
    ts_cst = transfer_retry.parse_history_timestamp("2026-12-29T08:00:00+08:00")
    ts_naive = transfer_retry.parse_history_timestamp("2026-12-29 08:00:00", tz=tz_p8)
    assert ts_utc is not None and ts_cst is not None and ts_naive is not None
    assert abs(ts_utc - ts_cst) < 1e-6
    assert abs(ts_cst - ts_naive) < 1e-6

    dec_future = transfer_retry.classify_failed_transfer_for_retry(
        {
            "id": 9101,
            "status": False,
            "type": "电影",
            "title": "未来时间戳",
            "src_storage": "smb",
            "src": "/nas/future.mkv",
            "failure_stage": "transfer",
            "errmsg": "连接超时，请稍后重试",
            "date": "2026-12-29T08:05:00+08:00",
        },
        now_ts=ts_cst,
        success_src_fps=set(),
        latest_media_ep={},
        active_pending_task_ids=set(),
        retry_ledger={},
        host_tz=tz_p8,
        settle_seconds=180,
    )
    assert not dec_future.eligible and dec_future.reason_code == "settling"

    # 3. 音乐专辑同 media_id 多轨：曲目 2 晚于曲目 1 成功时，曲目 1 绝不被误判 superseded_by_newer_success
    music_success = [
        {
            "id": 9202,
            "status": True,
            "type": "音乐",
            "media_source": "musicbrainz",
            "media_id": "alb-1",
            "src_storage": "smb",
            "src": "/music/album/02.flac",
            "date": "2026-12-29 08:10:00",
        }
    ]
    m_fps, m_ep = transfer_retry.build_success_index(music_success, host_tz=tz_p8)
    assert m_ep == {}
    dec_music = transfer_retry.classify_failed_transfer_for_retry(
        {
            "id": 9201,
            "status": False,
            "type": "音乐",
            "title": "测试专辑",
            "media_source": "musicbrainz",
            "media_id": "alb-1",
            "src_storage": "smb",
            "src": "/music/album/01.flac",
            "failure_stage": "transfer",
            "errmsg": "上传文件失败，请稍后重试",
            "date": "2026-12-29 08:00:00",
        },
        now_ts=ts_cst + 3600,
        success_src_fps=m_fps,
        latest_media_ep=m_ep,
        active_pending_task_ids=set(),
        retry_ledger={},
        host_tz=tz_p8,
    )
    assert dec_music.eligible

    # 4. 多集范围与单集补零归一化：E1 失败被更新的 E01-E02 替代；E01-E02 失败仅 E01 成功时不跳过，E01+E02 均成功才跳过
    multi_succ = [
        {
            "id": 9305,
            "status": True,
            "type": "电视剧",
            "media_source": "themoviedb",
            "media_id": "5001",
            "seasons": "S01",
            "episodes": "E01-E02",
            "src_storage": "smb",
            "src": "/tv/s01e01e02.mkv",
            "date": "2026-12-29 08:30:00",
        }
    ]
    ms_fps, ms_ep = transfer_retry.build_success_index(multi_succ, host_tz=tz_p8)
    dec_e1_sup = transfer_retry.classify_failed_transfer_for_retry(
        {
            "id": 9301,
            "status": False,
            "type": "电视剧",
            "media_source": "themoviedb",
            "media_id": "5001",
            "seasons": "S1",
            "episodes": "E1",
            "src_storage": "smb",
            "src": "/tv/s01e01_old.mkv",
            "failure_stage": "transfer",
            "errmsg": "网络超时",
            "date": "2026-12-29 08:00:00",
        },
        now_ts=ts_cst + 3600,
        success_src_fps=ms_fps,
        latest_media_ep=ms_ep,
        active_pending_task_ids=set(),
        retry_ledger={},
        host_tz=tz_p8,
    )
    assert not dec_e1_sup.eligible and dec_e1_sup.reason_code == "superseded_by_newer_success"

    only_e1_succ = [{**multi_succ[0], "episodes": "E01", "src": "/tv/e01.mkv"}]
    oe_fps, oe_ep = transfer_retry.build_success_index(only_e1_succ, host_tz=tz_p8)
    dec_range_keep = transfer_retry.classify_failed_transfer_for_retry(
        {
            "id": 9302,
            "status": False,
            "type": "电视剧",
            "media_source": "themoviedb",
            "media_id": "5001",
            "seasons": "S01",
            "episodes": "E01-E02",
            "src_storage": "smb",
            "src": "/tv/s01e01e02_fail.mkv",
            "failure_stage": "transfer",
            "errmsg": "网络超时",
            "date": "2026-12-29 08:00:00",
        },
        now_ts=ts_cst + 3600,
        success_src_fps=oe_fps,
        latest_media_ep=oe_ep,
        active_pending_task_ids=set(),
        retry_ledger={},
        host_tz=tz_p8,
    )
    assert dec_range_keep.eligible

    # 4b. select_retry_candidates 遇到异常非数字 id 也不崩溃
    cands_bad, skipped_bad = transfer_retry.select_retry_candidates(
        [{"id": "bad-id", "src": "/a.mkv", "failure_stage": "transfer", "errmsg": "网络超时"}],
        now_ts=now_ts,
        success_rows=[],
        active_pending_task_ids=set(),
        retry_ledger={},
    )
    assert cands_bad == [] and len(skipped_bad) == 1

    # 5. _submit_failed_transfer_retry:
    #    - 持久任务（有 transfer_task_id）走 redo_transfer_history，绝不触发 manual_transfer 删文件/历史
    #    - 非持久任务走 manual_transfer(force=True, media_source=None, media_id=None, skip_success=True)
    #    - 宿主返回 state="skipped" 映射为 ("skipped", ...)
    redo_calls: list[int] = []
    manual_calls: list[dict] = []

    class _FakeTransferChain:
        def redo_transfer_history(self, hid: int):
            redo_calls.append(hid)
            return True, f"已重新登记持久任务 #{hid}"

        def manual_transfer(self, **kwargs):
            manual_calls.append(kwargs)
            if kwargs["fileitem"].path.endswith("already.mkv"):
                return True, {"items": [{"state": "skipped", "message": "已整理过"}]}
            return True, {"items": [{"state": "accepted", "message": "已进入队列"}]}

    fake_chain_mod = types.ModuleType("app.chain.transfer")
    fake_chain_mod.TransferChain = _FakeTransferChain

    fake_file_mod = types.ModuleType("app.schemas.file")

    class _FakeFileItem:
        def __init__(self, **kw):
            for k, v in kw.items():
                setattr(self, k, v)

    fake_file_mod.FileItem = _FakeFileItem

    fake_types_mod = types.ModuleType("app.schemas.types")

    class _FakeMediaType(str):
        MUSIC = "音乐"

        def __new__(cls, v):
            return super().__new__(cls, v)

    fake_types_mod.MediaType = _FakeMediaType

    with patch.dict(
        sys.modules,
        {
            "app.chain.transfer": fake_chain_mod,
            "app.schemas.file": fake_file_mod,
            "app.schemas.types": fake_types_mod,
        },
    ):
        st_dur, _ = plugin._submit_failed_transfer_retry(
            {
                "id": 22536,
                "transfer_task_id": "task-durable-1",
                "src": "/dl/show.mkv",
                "src_storage": "local",
                "dest_storage": "u115",
            }
        )
        assert st_dur == "submitted"
        assert redo_calls == [22536]
        assert manual_calls == []

        st_leg, _ = plugin._submit_failed_transfer_retry(
            {
                "id": 10086,
                "transfer_task_id": "",
                "src": "/dl/legacy.mkv",
                "src_storage": "smb",
                "dest_storage": "smb",
                "type": "电视剧",
                "media_source": "custom_unknown",
                "media_id": "999",
                "seasons": "S01",
                "episodes": "E02",
            }
        )
        assert st_leg == "submitted"
        assert len(manual_calls) == 1
        assert manual_calls[0]["force"] is True
        assert manual_calls[0]["media_source"] is None
        assert manual_calls[0]["media_id"] is None
        assert manual_calls[0]["skip_success"] is True
        assert manual_calls[0]["sync_extra_files"] is False

        st_sk, _ = plugin._submit_failed_transfer_retry(
            {
                "id": 10087,
                "transfer_task_id": "",
                "src": "/dl/already.mkv",
                "src_storage": "smb",
                "dest_storage": "smb",
            }
        )
        assert st_sk == "skipped"

    # 6. _load_active_pending_transfers 覆盖 settling + 旧版 state (accepted/planned/provider_pending) 并排除 failed/completed
    fake_rows = [
        SimpleNamespace(task_id="t-settle", storage="local", src_path="/a.mkv", execution_state="settling", state="running"),
        SimpleNamespace(task_id="t-failed", storage="local", src_path="/b.mkv", execution_state="failed", state="accepted"),
        SimpleNamespace(task_id="t-legacy-acc", storage="smb", src_path="/c.mkv", execution_state=None, state="accepted"),
        SimpleNamespace(task_id="t-legacy-plan", storage="smb", src_path="/d.mkv", execution_state="", state="planned"),
        SimpleNamespace(task_id="t-legacy-prov", storage="smb", src_path="/e.mkv", execution_state=None, state="provider_pending"),
        SimpleNamespace(task_id="t-legacy-done", storage="smb", src_path="/f.mkv", execution_state=None, state="completed"),
    ]

    class _FakeSession:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def query(self, _model):
            return SimpleNamespace(all=lambda: fake_rows)

    fake_db_mod = types.ModuleType("app.db")
    fake_db_mod.SessionFactory = _FakeSession
    fake_tp_mod = types.ModuleType("app.db.models.transferpending")
    fake_tp_mod.TransferPending = object
    with patch.dict(sys.modules, {"app.db": fake_db_mod, "app.db.models.transferpending": fake_tp_mod}):
        tids, fps = plugin._load_active_pending_transfers()
        assert tids == {"t-settle", "t-legacy-acc", "t-legacy-plan", "t-legacy-prov"}
        assert "local::/b.mkv" not in fps
        assert "smb::/f.mkv" not in fps

    # 7. _load_recent_failed_transfer_rows 回退路径保持最新优先（不反转 list_by_date）且不触发多余 N+1 oper.get
    recent_date = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_ts - 120))
    fake_orm_desc = [
        SimpleNamespace(id=300, status=False, src="/newest.mkv", date=recent_date, failure_stage="transfer", errmsg="网络超时"),
        SimpleNamespace(id=200, status=False, src="/middle.mkv", date=recent_date, failure_stage="transfer", errmsg="网络超时"),
        SimpleNamespace(id=100, status=False, src="/oldest.mkv", date=recent_date, failure_stage="transfer", errmsg="网络超时"),
    ]
    get_calls: list[int] = []

    class _FakeOper:
        def list_by_date(self, _since):
            return fake_orm_desc

        def get(self, hid: int):
            get_calls.append(hid)
            return None

    with (
        patch.dict(sys.modules, {"app.sdk.queries": None}),
        patch.object(mod, "_get_transfer_history_oper", return_value=_FakeOper()),
    ):
        loaded = plugin._load_recent_failed_transfer_rows(lookback_hours=72, max_rows=2)
        assert [r["id"] for r in loaded] == [300, 200]
        assert get_calls == []

    # 8. SDK 查询返回 TransferHistorySnapshot（带 src_fileitem，但隐藏 failure_stage/transfer_task_id/auto_paused）时必须正确补全
    sdk_snap = SimpleNamespace(
        id=22536,
        status=False,
        src="/dl/Show.S01E08.mkv",
        src_storage="local",
        dest_storage="u115",
        src_fileitem={"storage": "local", "type": "file", "path": "/dl/Show.S01E08.mkv"},
        errmsg="整理操作多次失败，请稍后重试",
        date=recent_date,
    )
    hydrated_calls: list[int] = []

    class _FakeSdkOper:
        def get(self, hid: int):
            hydrated_calls.append(hid)
            return SimpleNamespace(
                id=hid,
                status=False,
                src="/dl/Show.S01E08.mkv",
                src_storage="local",
                dest_storage="u115",
                src_fileitem={"storage": "local", "type": "file", "path": "/dl/Show.S01E08.mkv"},
                errmsg="整理操作多次失败，请稍后重试",
                failure_stage="transfer",
                transfer_task_id="task-22536",
                auto_paused=True,
                date=recent_date,
            )

    fake_sdk_q = types.ModuleType("app.sdk.queries")
    fake_sdk_q.MAX_QUERY_PAGE_SIZE = 100
    fake_sdk_q.QueryPageRequest = lambda **kw: SimpleNamespace(**kw)
    fake_sdk_q.TransferHistoryFilter = lambda **kw: SimpleNamespace(**kw)
    fake_sdk_q.list_transfer_history = lambda _flt, _page: SimpleNamespace(items=[sdk_snap], has_next=False)

    with (
        patch.dict(sys.modules, {"app.sdk.queries": fake_sdk_q, "app.db": None}),
        patch.object(mod, "_get_transfer_history_oper", return_value=_FakeSdkOper()),
    ):
        sdk_loaded = plugin._load_recent_failed_transfer_rows(lookback_hours=72, max_rows=10)
        assert hydrated_calls == [22536]
        assert len(sdk_loaded) == 1
        assert sdk_loaded[0]["failure_stage"] == "transfer"
        assert sdk_loaded[0]["transfer_task_id"] == "task-22536"
        assert sdk_loaded[0]["auto_paused"] is True


def test_v231_rate_limit_detection_backoff_escalation_and_probe_cap():
    tr = transfer_retry
    now_ts = 1_767_000_000.0

    # 1. 限流/风控特征识别：命中真实 115/通用限流，不误判文件名中的 429/Throttle、秒传跳过或普通超时
    assert tr.is_rate_limit_error("POST 请求 /open/upload/init 出错：已达到当前访问上限，请稍后再试") is True
    assert tr.is_rate_limit_error("触发限流(429)，全体接口进入风控冷却 3600 秒") is True
    assert tr.is_rate_limit_error("HTTP 429 Too Many Requests") is True
    assert tr.is_rate_limit_error("status_code=429") is True
    assert tr.is_rate_limit_error("API throttle exceeded") is True
    assert tr.is_rate_limit_error("request throttled by upstream") is True
    assert tr.is_rate_limit_error("操作过于频繁，请稍后再试") is True
    assert tr.is_rate_limit_error("/dl/Detective.Conan.429.1080p.mkv 整理失败") is False
    assert tr.is_rate_limit_error("/dl/Full.Throttle.1995.1080p.mkv 整理失败") is False
    assert tr.is_rate_limit_error("秒传失败，已跳过上传") is False
    assert tr.is_rate_limit_error("整理操作多次失败，请稍后重试") is False
    assert tr.is_rate_limit_error("connection timed out") is False

    # 2. 单条普通临时失败按尝试次数递增冷却（30m -> 60m -> 120m，manual=0 仍为 0）
    assert tr.compute_item_cooldown_seconds(30, 1) == 1800
    assert tr.compute_item_cooldown_seconds(30, 2) == 3600
    assert tr.compute_item_cooldown_seconds(30, 3) == 7200
    assert tr.compute_item_cooldown_seconds(30, 5) == 7200
    assert tr.compute_item_cooldown_seconds(0, 2) == 0

    # 3. 存储退避：首次严格对齐 1 小时宿主冷却 + 2 分钟缓冲；同窗口重复探测保持幂等不升级
    backoff = {}
    host_until_1 = now_ts + 3600.0
    e1 = tr.record_storage_rate_limit(
        backoff,
        "storage-115-a",
        now_ts=now_ts,
        signal_key=f"host:{int(host_until_1 // 60)}",
        host_limit_until=host_until_1,
        source="host_cooldown",
        display_name="u115",
    )
    assert e1["level"] == 1
    assert abs(e1["next_allowed_ts"] - (host_until_1 + tr.DEFAULT_RATE_LIMIT_BUFFER_SECONDS)) < 1.0

    # 30 分钟后仍在同一宿主冷却窗口内再次探测 -> 幂等，不升级到 level 2
    e1_again = tr.record_storage_rate_limit(
        backoff,
        "storage-115-a",
        now_ts=now_ts + 1800.0,
        signal_key=f"host:{int(host_until_1 // 60)}",
        host_limit_until=host_until_1,
        source="host_cooldown",
        display_name="u115",
    )
    assert e1_again["level"] == 1

    # 4. 冷却期满进入试探期：同存储 3 条候选最多只放 1 条试探，另一个无关存储不受影响
    after_cd = e1["next_allowed_ts"] + 30.0
    in_cd, in_probe, host_live, _rem, lvl, _rsn = tr.get_storage_backoff_state(
        backoff, "storage-115-a", now_ts=after_cd
    )
    assert in_cd is False and in_probe is True and host_live is False and lvl == 1

    date_old = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(after_cd - 7200))
    rows = [
        {
            "id": 101,
            "status": False,
            "src": "/dl/a1.mkv",
            "src_storage": "local",
            "dest_storage": "storage-115-a",
            "failure_stage": "transfer",
            "errmsg": "整理操作多次失败，请稍后重试",
            "date": date_old,
            "title": "剧A",
            "seasons": "S01",
            "episodes": "E01",
        },
        {
            "id": 102,
            "status": False,
            "src": "/dl/a2.mkv",
            "src_storage": "local",
            "dest_storage": "storage-115-a",
            "failure_stage": "transfer",
            "errmsg": "整理操作多次失败，请稍后重试",
            "date": date_old,
            "title": "剧A",
            "seasons": "S01",
            "episodes": "E02",
        },
        {
            "id": 103,
            "status": False,
            "src": "/dl/b1.mkv",
            "src_storage": "local",
            "dest_storage": "smb",
            "failure_stage": "transfer",
            "errmsg": "网络超时",
            "date": date_old,
            "title": "剧B",
            "seasons": "S01",
            "episodes": "E01",
        },
    ]
    sel, sk = tr.select_retry_candidates(
        rows,
        now_ts=after_cd,
        success_rows=[],
        active_pending_task_ids=set(),
        retry_ledger={},
        storage_backoff=backoff,
        local_exists_fn=lambda _p: True,
    )
    assert [d.history_id for _, d in sel] == [103, 102]  # smb 放行 + 115 仅试探 1 条
    assert any(s.history_id == 101 and s.reason_code == "deferred_rate_limit_cap" for s in sk)

    # 5. 解封后试探再次撞上新风控 -> 升级为 level 2（2 小时）-> 再复发升级为 level 3（3 小时）
    host_until_2 = after_cd + 3600.0
    e2 = tr.record_storage_rate_limit(
        backoff,
        "storage-115-a",
        now_ts=after_cd,
        signal_key=f"host:{int(host_until_2 // 60)}",
        host_limit_until=host_until_2,
        source="host_cooldown",
        display_name="u115",
    )
    assert e2["level"] == 2
    assert e2["next_allowed_ts"] >= after_cd + 120 * 60.0 - 1.0

    after_cd2 = e2["next_allowed_ts"] + 30.0
    e3 = tr.record_storage_rate_limit(
        backoff,
        "storage-115-a",
        now_ts=after_cd2,
        signal_key="submit:102:3",
        source="submit_error",
        reason="HTTP 429 Too Many Requests",
    )
    assert e3["level"] == 3
    assert e3["next_allowed_ts"] >= after_cd2 + 180 * 60.0 - 1.0

    # 6. 宿主实时冷却期内，即使手动触发也不允许盲目提交；仅插件侧升级冷却（宿主已解封）才允许手动试探 1 条
    sel_manual_blocked, sk_manual_blocked = tr.select_retry_candidates(
        rows[:2],
        now_ts=now_ts + 600.0,
        success_rows=[],
        active_pending_task_ids=set(),
        retry_ledger={},
        storage_backoff={
            "storage-115-a": {
                "level": 1,
                "next_allowed_ts": host_until_1 + 120.0,
                "probe_until_ts": host_until_1 + 3720.0,
                "host_limit_until": host_until_1,
                "last_hit_ts": now_ts,
                "display_name": "u115",
            }
        },
        allow_rate_limit_probe=True,
        local_exists_fn=lambda _p: True,
    )
    assert sel_manual_blocked == []
    assert all(s.reason_code == "rate_limit_backoff" for s in sk_manual_blocked)

    sel_manual_probe, sk_manual_probe = tr.select_retry_candidates(
        rows[:2],
        now_ts=after_cd2 + 600.0,  # 宿主已无冷却，仅插件侧 level 3 冷却中
        success_rows=[],
        active_pending_task_ids=set(),
        retry_ledger={},
        storage_backoff=backoff,
        allow_rate_limit_probe=True,
        local_exists_fn=lambda _p: True,
    )
    assert len(sel_manual_probe) == 1
    assert any(s.reason_code == "deferred_rate_limit_cap" for s in sk_manual_probe)


def test_v231_plugin_host_cooldown_probe_hydration_and_page_alert():
    import threading

    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_transfer_retry": True,
            "transfer_retry_max_attempts": 3,
            "transfer_retry_max_per_run": 5,
            "notify": False,
        }
    )

    # 1. _probe_host_storage_cooldowns：单实例生成类型别名；多账号同类型不串味
    now_ts = time.time()
    inst_115_a = SimpleNamespace(
        bound_storage_id="storage-115-a",
        storage="storage-115-a",
        schema=SimpleNamespace(value="u115"),
        _limit_lock=threading.Lock(),
        _limit_until=now_ts + 3500.0,
    )
    inst_115_b = SimpleNamespace(
        bound_storage_id="storage-115-b",
        storage="storage-115-b",
        schema=SimpleNamespace(value="u115"),
        _limit_lock=threading.Lock(),
        _limit_until=0.0,
    )

    def _make_fake_mm(instances):
        fm = SimpleNamespace(_existing_storage_instances=lambda: [(type(x), x) for x in instances])
        mm_mod = types.ModuleType("app.application.module")
        mm_mod.ModuleManager = lambda: SimpleNamespace(get_running_module=lambda name: fm if name == "FileManagerModule" else None)
        return mm_mod

    with patch.dict(sys.modules, {"app.application.module": _make_fake_mm([inst_115_a]), "app.application.storage": None}):
        cooling_single, aliases_single, ok_single = plugin._probe_host_storage_cooldowns()
        assert ok_single is True
        assert "storage-115-a" in cooling_single
        assert aliases_single == {"u115": "storage-115-a"}

    with patch.dict(sys.modules, {"app.application.module": _make_fake_mm([inst_115_a, inst_115_b]), "app.application.storage": None}):
        cooling_multi, aliases_multi, ok_multi = plugin._probe_host_storage_cooldowns()
        assert ok_multi is True
        assert "storage-115-a" in cooling_multi
        assert "storage-115-b" not in cooling_multi
        assert "u115" not in aliases_multi

    # StorageHelper.get_storage_references() 优先用于多账号官方首实例映射，且单个坏实例不中断其他存储探测
    fake_sh_mod = types.ModuleType("app.application.storage")
    fake_sh_mod.StorageHelper = SimpleNamespace(
        get_storage_references=lambda: {"u115": "storage-115-a", "storage-115-a": "storage-115-a", "storage-115-b": "storage-115-b"}
    )
    broken_inst = SimpleNamespace(
        bound_storage_id="storage-broken",
        schema=SimpleNamespace(value="smb"),
        _limit_lock="not-a-context-manager",
        _limit_until="bad-float",
    )
    with patch.dict(
        sys.modules,
        {"app.application.module": _make_fake_mm([broken_inst, inst_115_b, inst_115_a]), "app.application.storage": fake_sh_mod},
    ):
        cooling_sh, aliases_sh, ok_sh = plugin._probe_host_storage_cooldowns()
        assert ok_sh is True
        assert "storage-115-a" in cooling_sh
        assert aliases_sh == {"u115": "storage-115-a"}

    # 2. _hydrate_task_error_details：补全 TransferExecutionStep 的 target_storage 与 failed last_error
    class _FakeCol:
        def __init__(self, name):
            self.name = name

        def in_(self, _vals):
            return self

        def desc(self):
            return self

    class _FakeTP:
        task_id = _FakeCol("task_id")

    class _FakeTES:
        task_id = _FakeCol("task_id")
        ordinal = _FakeCol("ordinal")
        id = _FakeCol("id")

    fake_tp_rows = [
        SimpleNamespace(
            task_id="tid-1",
            last_error="整理操作多次失败，请稍后重试",
            checkpoint_payload={},
            planning_input={},
        )
    ]
    fake_tes_rows = [
        SimpleNamespace(
            task_id="tid-1",
            ordinal=2,
            id=20,
            state="prepared",
            last_error="无关步骤提示",
            intent_payload={"target_storage": "storage-115-a"},
        ),
        SimpleNamespace(
            task_id="tid-1",
            ordinal=1,
            id=10,
            state="failed",
            last_error="HTTP 429 Too Many Requests: 上传失败",
            intent_payload={"target_storage": "storage-115-a"},
        ),
    ]

    class _FakeQuery:
        def __init__(self, data):
            self._data = data

        def filter(self, *_a, **_kw):
            return self

        def order_by(self, *_a, **_kw):
            return self

        def all(self):
            return self._data

    class _FakeSess:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def query(self, model):
            return _FakeQuery(fake_tp_rows if model is _FakeTP else fake_tes_rows)

    fake_db = types.ModuleType("app.db")
    fake_db.SessionFactory = _FakeSess
    fake_tp_mod = types.ModuleType("app.db.models.transferpending")
    fake_tp_mod.TransferPending = _FakeTP
    fake_tes_mod = types.ModuleType("app.db.models.transferexecutionstep")
    fake_tes_mod.TransferExecutionStep = _FakeTES

    row_to_hydrate = [
        {
            "id": 22567,
            "transfer_task_id": "tid-1",
            "dest_storage": "",
            "errmsg": "整理操作多次失败，请稍后重试",
        }
    ]
    with patch.dict(
        sys.modules,
        {
            "app.db": fake_db,
            "app.db.models.transferpending": fake_tp_mod,
            "app.db.models.transferexecutionstep": fake_tes_mod,
        },
    ):
        plugin._hydrate_task_error_details(row_to_hydrate)
    assert row_to_hydrate[0]["dest_storage"] == "storage-115-a"
    assert "429" in row_to_hydrate[0]["detail_error"]

    # 3. run_failed_transfer_retry 端到端：宿主冷却中暂缓提交且不消耗重试次数；dry_run 不写盘；冷却期详情页展示 VAlert；新成功入库后自动解除
    old_date = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_ts - 600))
    failed_sample = [
        {
            "id": 22601,
            "status": False,
            "src": "/dl/show1.mkv",
            "src_storage": "local",
            "dest_storage": "storage-115-a",
            "failure_stage": "transfer",
            "errmsg": "整理操作多次失败，请稍后重试",
            "date": old_date,
            "title": "测试剧",
            "seasons": "S01",
            "episodes": "E01",
        }
    ]
    submit_calls = []

    with (
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=failed_sample),
        patch.object(plugin, "_load_recent_transfer_rows", return_value=[]),
        patch.object(
            plugin,
            "_probe_host_storage_cooldowns",
            return_value=(
                {
                    "storage-115-a": {
                        "limit_until": now_ts + 3000.0,
                        "storage_id": "storage-115-a",
                        "schema": "u115",
                        "display_name": "u115",
                    }
                },
                {"u115": "storage-115-a"},
                True,
            ),
        ),
        patch.object(plugin, "_submit_failed_transfer_retry", side_effect=lambda r: submit_calls.append(r["id"]) or ("submitted", "ok")),
        patch("os.path.exists", return_value=True),
    ):
        r_dry = plugin.run_failed_transfer_retry(dry_run=True, trigger="manual")
        assert r_dry["success"] is True
        assert r_dry["eligible"] == []
        assert len(r_dry["backoff"]) == 1
        assert plugin.get_data("transfer_retry_storage_backoff") is None

        r_run = plugin.run_failed_transfer_retry(dry_run=False, trigger="schedule")
        assert r_run["success"] is True
        assert r_run["submitted"] == 0
        assert submit_calls == []
        assert "限流/风控冷却中" in r_run["message"]
        assert plugin.get_data("transfer_retry_ledger") in (None, {})
        assert "storage-115-a" in (plugin.get_data("transfer_retry_storage_backoff") or {})

        # 详情页在冷却期内显示 warning VAlert
        page_cooling = plugin.get_page()
        alerts = [c for c in page_cooling if c.get("component") == "VAlert" and "限流/风控冷却中" in str((c.get("props") or {}).get("text") or "")]
        assert len(alerts) == 1
        assert alerts[0]["props"]["type"] == "warning"

    # 4. 宿主解封且出现更新的真实成功入库后，自动清除退避并在详情页隐藏告警
    newer_success_date = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_ts + 120))
    with (
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=failed_sample),
        patch.object(
            plugin,
            "_load_recent_transfer_rows",
            return_value=[
                {
                    "id": 22699,
                    "status": True,
                    "src": "/dl/other.mkv",
                    "src_storage": "local",
                    "dest_storage": "storage-115-a",
                    "date": newer_success_date,
                }
            ],
        ),
        patch.object(plugin, "_probe_host_storage_cooldowns", return_value=({}, {"u115": "storage-115-a"}, True)),
        patch.object(plugin, "_submit_failed_transfer_retry", side_effect=lambda r: submit_calls.append(r["id"]) or ("submitted", "ok")),
        patch("os.path.exists", return_value=True),
    ):
        r_recovered = plugin.run_failed_transfer_retry(dry_run=False, trigger="schedule")
        assert r_recovered["success"] is True
        assert r_recovered["submitted"] == 1
        assert submit_calls == [22601]
        assert plugin.get_data("transfer_retry_storage_backoff") == {}

        page_clean = plugin.get_page()
        alerts_clean = [c for c in page_clean if c.get("component") == "VAlert" and "限流/风控冷却中" in str((c.get("props") or {}).get("text") or "")]
        assert alerts_clean == []


def test_v231_cold_audit_regressions_recovery_aliases_ordering_and_restart():
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_transfer_retry": True,
            "transfer_retry_max_attempts": 3,
            "transfer_retry_max_per_run": 5,
            "notify": False,
        }
    )
    now_ts = time.time()

    # 1. _normalize_transfer_row 必须保留 dest_storage，保证真实 SDK/ORM 路径下成功入库能自动清除退避
    snap = SimpleNamespace(
        id=9001,
        status=True,
        type="电视剧",
        title="测试剧",
        year="2026",
        media_source="themoviedb",
        media_id="12345",
        tmdbid=12345,
        seasons="S01",
        episodes="E01",
        src="/dl/ep1.mkv",
        src_storage="local",
        dest="/media/ep1.mkv",
        dest_storage="storage-115-a",
        date="2026-12-29 22:00:00",
    )
    norm = plugin._normalize_transfer_row(snap)
    assert norm["dest_storage"] == "storage-115-a"

    # 2. Step 2 历史限流扫描：按时间升序正确升级、跳过无日期/空 dest_storage/永久错误/不可重试阶段、截断未来时钟偏移，重复扫描幂等不升级
    t_old = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_ts - 9000))  # 150m ago
    t_mid = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_ts - 1800))  # 30m ago
    t_future = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_ts + 7200))
    failed_mixed = [
        # 较新的 429 排在前面（模拟 list_transfer_history 降序返回）
        {
            "id": 502,
            "status": False,
            "src": "/dl/m2.mkv",
            "src_storage": "local",
            "dest_storage": "storage-x",
            "failure_stage": "transfer",
            "errmsg": "HTTP 429 Too Many Requests",
            "date": t_mid,
            "title": "剧M",
            "seasons": "S01",
            "episodes": "E02",
        },
        {
            "id": 501,
            "status": False,
            "src": "/dl/m1.mkv",
            "src_storage": "local",
            "dest_storage": "storage-x",
            "failure_stage": "transfer",
            "errmsg": "HTTP 429 Too Many Requests",
            "date": t_old,
            "title": "剧M",
            "seasons": "S01",
            "episodes": "E01",
        },
        # 缺日期：绝不能导致无限升级
        {
            "id": 503,
            "status": False,
            "src": "/dl/nodate.mkv",
            "src_storage": "local",
            "dest_storage": "storage-x",
            "failure_stage": "transfer",
            "errmsg": "HTTP 429 Too Many Requests",
            "date": "",
        },
        # 空 dest_storage：绝不能污染出无法清除的 default 桶
        {
            "id": 504,
            "status": False,
            "src": "/dl/nodest.mkv",
            "src_storage": "local",
            "dest_storage": "",
            "failure_stage": "transfer",
            "errmsg": "HTTP 429 Too Many Requests",
            "date": t_mid,
        },
        # 不可重试阶段 / 永久错误包含限流词：不应触发存储退避
        {
            "id": 505,
            "status": False,
            "src": "/dl/perm.mkv",
            "src_storage": "local",
            "dest_storage": "storage-perm",
            "failure_stage": "overwrite",
            "errmsg": "拒绝画质降级 429 限流",
            "date": t_mid,
        },
        # 未来时钟偏移：last_hit_ts 必须被截断到 <= now_ts
        {
            "id": 506,
            "status": False,
            "src": "/dl/future.mkv",
            "src_storage": "local",
            "dest_storage": "storage-skew",
            "failure_stage": "transfer",
            "errmsg": "HTTP 429 Too Many Requests",
            "date": t_future,
        },
    ]
    with (
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=failed_mixed),
        patch.object(plugin, "_load_recent_transfer_rows", return_value=[]),
        patch.object(plugin, "_probe_host_storage_cooldowns", return_value=({}, {}, True)),
        patch("os.path.exists", return_value=True),
    ):
        plugin.run_failed_transfer_retry(dry_run=False, trigger="schedule")
        bk1 = plugin.get_data("transfer_retry_storage_backoff") or {}
        assert "default" not in bk1
        assert "storage-perm" not in bk1
        assert bk1["storage-x"]["level"] == 2  # 501 (150m ago) -> 502 (30m ago) 按时间升序正确升级到 2 档
        assert bk1["storage-skew"]["last_hit_ts"] <= time.time() + 1.0

        # 再次扫描同样记录：幂等，level 仍为 2 且不继续升级
        plugin.run_failed_transfer_retry(dry_run=False, trigger="schedule")
        bk2 = plugin.get_data("transfer_retry_storage_backoff") or {}
        assert bk2["storage-x"]["level"] == 2

    # 3. 429 失败记录本身：若同存储在失败后已有更新成功入库，清除退避且不被 elif row_rate_limited 二次误拦
    t_succ_newer = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_ts - 300))
    submitted_rec = []
    with (
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=[failed_mixed[0]]),
        patch.object(
            plugin,
            "_load_recent_transfer_rows",
            return_value=[
                {
                    "id": 9999,
                    "status": True,
                    "src": "/dl/other_ok.mkv",
                    "src_storage": "local",
                    "dest_storage": "storage-x",
                    "date": t_succ_newer,
                }
            ],
        ),
        patch.object(plugin, "_probe_host_storage_cooldowns", return_value=({}, {}, True)),
        patch.object(plugin, "_submit_failed_transfer_retry", side_effect=lambda r: submitted_rec.append(r["id"]) or ("submitted", "ok")),
        patch("os.path.exists", return_value=True),
    ):
        r_ok = plugin.run_failed_transfer_retry(dry_run=False, trigger="schedule")
        assert r_ok["submitted"] == 1
        assert submitted_rec == [502]
        assert "storage-x" not in (plugin.get_data("transfer_retry_storage_backoff") or {})

    # 4. 持久化陈旧 host_limit_until（模拟 MoviePilot 重启后内存冷却已归零）时，手动触发可单条试探而不被误锁死；
    #    同时验证持久化别名键 "u115" 在探测到 "storage-115-a" 后被合并去重，不出现重复告警
    plugin.save_data(
        "transfer_retry_storage_backoff",
        {
            "u115": {
                "level": 1,
                "next_allowed_ts": now_ts + 2400.0,
                "probe_until_ts": now_ts + 6000.0,
                "host_limit_until": now_ts + 2280.0,
                "host_live": True,
                "last_hit_ts": now_ts - 1200.0,
                "display_name": "u115",
            }
        },
    )
    manual_submitted = []
    two_u115_rows = [
        {
            "id": 601,
            "status": False,
            "src": "/dl/r1.mkv",
            "src_storage": "local",
            "dest_storage": "u115",
            "failure_stage": "transfer",
            "errmsg": "整理操作多次失败，请稍后重试",
            "date": t_mid,
            "title": "重启测试",
            "seasons": "S01",
            "episodes": "E01",
        },
        {
            "id": 602,
            "status": False,
            "src": "/dl/r2.mkv",
            "src_storage": "local",
            "dest_storage": "storage-115-a",
            "failure_stage": "transfer",
            "errmsg": "整理操作多次失败，请稍后重试",
            "date": t_old,
            "title": "重启测试",
            "seasons": "S01",
            "episodes": "E02",
        },
    ]
    with (
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=two_u115_rows),
        patch.object(plugin, "_load_recent_transfer_rows", return_value=[]),
        patch.object(plugin, "_probe_host_storage_cooldowns", return_value=({}, {"u115": "storage-115-a"}, True)),
        patch.object(plugin, "_submit_failed_transfer_retry", side_effect=lambda r: manual_submitted.append(r["id"]) or ("submitted", "ok")),
        patch("os.path.exists", return_value=True),
    ):
        r_man = plugin.run_failed_transfer_retry(dry_run=False, trigger="manual")
        assert r_man["submitted"] == 1
        assert manual_submitted == [601]
        bk_merged = plugin.get_data("transfer_retry_storage_backoff") or {}
        assert list(bk_merged.keys()) == ["storage-115-a"]
        assert bk_merged["storage-115-a"]["host_limit_until"] == 0.0
        assert bk_merged["storage-115-a"]["host_live"] is False

    # 5. 提交后首次物化存储并触发风控（post_aliases 解析出新映射），立即暂停同存储后续候选
    plugin.save_data("transfer_retry_storage_backoff", {})
    plugin.save_data("transfer_retry_ledger", {})
    post_submits = []
    probe_seq = [
        ({}, {}, True),  # 循环前尚未物化
        (
            {
                "storage-115-a": {
                    "limit_until": now_ts + 3600.0,
                    "storage_id": "storage-115-a",
                    "schema": "u115",
                    "display_name": "u115",
                }
            },
            {"u115": "storage-115-a"},
            True,
        ),
    ]
    with (
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=two_u115_rows),
        patch.object(plugin, "_load_recent_transfer_rows", return_value=[]),
        patch.object(plugin, "_probe_host_storage_cooldowns", side_effect=probe_seq),
        patch.object(plugin, "_submit_failed_transfer_retry", side_effect=lambda r: post_submits.append(r["id"]) or ("submitted", "ok")),
        patch("os.path.exists", return_value=True),
    ):
        r_post = plugin.run_failed_transfer_retry(dry_run=False, trigger="schedule")
        assert post_submits == [601]  # 602 被 post_aliases 关联到同一存储并立即停止提交
        assert r_post["halted"] is True

    # 6. _hydrate_task_error_details 提取嵌套 planning_input.target_directory.library_storage 及 target 步骤 intent_payload.storage
    class _Col:
        def in_(self, _v):
            return self

        def desc(self):
            return self

    class _TP2:
        task_id = _Col()

    class _TES2:
        task_id = _Col()
        ordinal = _Col()
        id = _Col()

    tp_nested = [
        SimpleNamespace(
            task_id="tid-nested",
            last_error="",
            checkpoint_payload={},
            planning_input={"target_storage": None, "target_directory": {"library_storage": "storage-nested-1"}},
        )
    ]
    tes_target = [
        SimpleNamespace(
            task_id="tid-step",
            ordinal=1,
            id=1,
            state="failed",
            last_error="target step fail",
            kind="discover_version_targets",
            intent_payload={"storage": "storage-step-2"},
        )
    ]

    class _Q2:
        def __init__(self, d):
            self._d = d

        def filter(self, *_a):
            return self

        def order_by(self, *_a):
            return self

        def all(self):
            return self._d

    class _S2:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def query(self, m):
            return _Q2(tp_nested if m is _TP2 else tes_target)

    fake_db2 = types.ModuleType("app.db")
    fake_db2.SessionFactory = _S2
    fake_tp2 = types.ModuleType("app.db.models.transferpending")
    fake_tp2.TransferPending = _TP2
    fake_tes2 = types.ModuleType("app.db.models.transferexecutionstep")
    fake_tes2.TransferExecutionStep = _TES2

    rows_h = [
        {"id": 701, "transfer_task_id": "tid-nested", "dest_storage": "", "errmsg": "整理操作多次失败"},
        {"id": 702, "transfer_task_id": "tid-step", "dest_storage": "", "errmsg": "整理操作多次失败"},
    ]
    with patch.dict(
        sys.modules,
        {"app.db": fake_db2, "app.db.models.transferpending": fake_tp2, "app.db.models.transferexecutionstep": fake_tes2},
    ):
        plugin._hydrate_task_error_details(rows_h)
    assert rows_h[0]["dest_storage"] == "storage-nested-1"
    assert rows_h[1]["dest_storage"] == "storage-step-2"

    # 7. get_page() 在 ModuleManager 不可导入时安全降级，不崩溃；dry_run 在 pending 失败时不写 last_status；无失败记录时也能清理已恢复退避
    plugin.save_data("last_status", {})
    with patch.object(plugin, "_load_active_pending_transfers", return_value=None):
        r_dry_err = plugin.run_failed_transfer_retry(dry_run=True, trigger="manual")
        assert r_dry_err["success"] is False
        assert plugin.get_data("last_status") == {}

    with patch.dict(sys.modules, {"app.application.module": None, "app.core.module": None}):
        pg = plugin.get_page()
        assert isinstance(pg, list) and len(pg) >= 1

    with (
        patch.object(plugin, "_load_active_pending_transfers", return_value=(set(), set())),
        patch.object(plugin, "_load_recent_failed_transfer_rows", return_value=[]),
        patch.object(
            plugin,
            "_load_recent_transfer_rows",
            return_value=[
                {
                    "id": 9998,
                    "status": True,
                    "dest_storage": "storage-115-a",
                    "date": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_ts + 60)),
                }
            ],
        ),
        patch.object(plugin, "_probe_host_storage_cooldowns", return_value=({}, {"u115": "storage-115-a"}, True)),
    ):
        r_empty = plugin.run_failed_transfer_retry(dry_run=False, trigger="schedule")
        assert r_empty["success"] is True
        assert plugin.get_data("transfer_retry_storage_backoff") == {}


def test_v240_llm_parsers_and_managed_rule_rollback_and_blocklist():
    # 1. 新增大模型响应解析器全覆盖
    dv = llm_reviewer.parse_download_verdict_response(
        '{"verdict": "rollback_managed_rule", "confidence": "high", "target_season": 1, '
        '"rollback_rules": ["虎啸龙吟(?=.*2017) => 大军师司马懿.S02"], "reason": "误伤同年份第一季"}'
    )
    assert dv.verdict == "rollback_managed_rule" and dv.confidence == "high"
    assert dv.rollback_rules == ("虎啸龙吟(?=.*2017) => 大军师司马懿.S02",)
    assert dv.target_season == 1

    rv = llm_reviewer.parse_rule_rollback_response(
        '{"should_rollback": true, "confidence": "high", "rollback_rules": ["R1"], "target_season": 1, "reason": "改坏了"}'
    )
    assert rv.should_rollback is True and rv.rollback_rules == ("R1",)

    sp = llm_reviewer.parse_subscription_prerule_response(
        '{"rules": [{"rule": "测试剧2(?=.*2026) => 测试剧.S02", "positive_samples": ["测试剧2.2026.E01.mkv"], "reason": "数字续集"}], "skip_reason": ""}'
    )
    assert len(sp.rules) == 1 and sp.rules[0].positive_samples == ("测试剧2.2026.E01.mkv",)

    vv = llm_reviewer.parse_variety_intercept_response(
        '{"verdict": "route_season0", "confidence": "high", "target_season": 0, "target_episode": 7, "target_part": "Part2", "reason": "对应特别篇"}'
    )
    assert vv.verdict == "route_season0" and vv.target_season == 0 and vv.target_episode == 7 and vv.target_part == "Part2"

    av = llm_reviewer.parse_audit_finding_verify_response('{"is_real_issue": false, "confidence": "high", "reason": "正片标题碰巧含关键词"}')
    assert av.is_real_issue is False and av.confidence == "high"

    # 2. 精准手术式撤回托管识别词（4 条中只撤 1 条，其余 3 条保持生效；绝不删用户手写规则；写入永久防重写名单）
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_llm": True, "enable_transfer_guard": True, "notify": False})

    user_rule = "UserHandWritten => KeepMe"
    bad_rule = r"大军师司马懿[\s._-]*2(?![0-9A-Za-z]|\.[01](?![0-9]))(?![.\s_-]*S\d)(?=.*2017) => 大军师司马懿.S02"
    good_rule = r"虎啸龙吟(?!.*S\d{1,2})(?=.*2017) => 大军师司马懿.S02"
    custom_store = [user_rule, f"# [LibraryGuard:sub #790] 大军师司马懿 S02 (2026-12-30)", bad_rule, good_rule]

    plugin.save_data(
        "sub_rule_ledger",
        [
            {
                "sub_id": 790,
                "title": "大军师司马懿",
                "season": 2,
                "tmdb_id": 72311,
                "rules": [bad_rule, good_rule],
                "status": "applied",
            }
        ],
    )

    with (
        patch.object(plugin, "_read_custom_identifiers", side_effect=lambda: (list(custom_store), False)),
        patch.object(plugin, "_write_custom_identifiers", side_effect=lambda rules, as_str=False: (custom_store.clear(), custom_store.extend(rules))),
    ):
        # 试图撤回用户手写规则 + 坏托管规则 -> 只能撤回 bad_rule，user_rule 和 good_rule 完好无损
        removed = plugin._rollback_managed_rules([user_rule, bad_rule], by="llm", reason="误伤同年份剧集")
        assert removed == [bad_rule]
        assert user_rule in custom_store
        assert good_rule in custom_store
        assert bad_rule not in custom_store

        sub_ledger = plugin.get_data("sub_rule_ledger") or []
        assert sub_ledger[0]["status"] == "applied"
        assert sub_ledger[0]["rules"] == [good_rule]
        assert sub_ledger[0]["rolled_back_rules"] == [bad_rule]
        assert sub_ledger[0]["rolled_back_by"] == "llm"

        rejected = plugin.get_data("rejected_managed_rules") or {}
        assert bad_rule in rejected and rejected[bad_rule]["by"] == "llm"

        # 永久防重写：_validate_and_commit_rule 自动写入被拒；手动确认（manual_confirm）可解除
        sb_rej, app_rej = plugin._validate_and_commit_rule(
            rule=bad_rule,
            title="大军师司马懿",
            tmdb_id=72311,
            positive_samples=[("大军师司马懿2.2017.E01.mkv", 2, 1)],
            expected_offset=None,
            reason="retry",
            auto_apply=True,
            source="download_guard",
        )
        assert sb_rej.passed is False and sb_rej.stage_failed == "rejected" and app_rej is False

    # 3. 详情页展示“生效中（大模型已撤回 1 条）”
    page_ui = json.dumps(plugin.get_page(), ensure_ascii=False)
    assert "大模型已撤回 1 条" in page_ui


def test_v240_llm_first_prerule_intercept_rollback_and_variety_audit():
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_llm": True,
            "enable_subscribe_prerule": True,
            "enable_transfer_guard": True,
            "enable_variety_guard": True,
            "enable_variety_learning": True,
            "auto_retransfer_healed": True,
            "auto_apply_rules": True,
            "notify": False,
        }
    )

    # 1. 模块 A：订阅预配交由大模型裁决（大模型舍弃冗余英文词，仅保留中文独立季名规则）
    seasons_sima = [
        guard_rules.TmdbSeasonInfo(season_number=1, episode_count=42, air_year=2017, name="军师联盟"),
        guard_rules.TmdbSeasonInfo(season_number=2, episode_count=44, air_year=2017, name="虎啸龙吟"),
    ]
    custom_store: list[str] = []
    sub_sima = {
        "id": 790,
        "name": "大军师司马懿",
        "type": "电视剧",
        "season": 2,
        "state": "R",
        "media_source": "themoviedb",
        "media_id": "72311",
    }
    chosen_rule = r"虎啸龙吟(?!.*S\d{1,2})(?=.*2017) => 大军师司马懿.S02"
    llm_plan_json = json.dumps(
        {
            "rules": [
                {
                    "rule": chosen_rule,
                    "positive_samples": ["虎啸龙吟.2017.E01.2160p.mkv"],
                    "reason": "只保留中文独立季名规则，避免同年两季撞车与冗长英文词",
                }
            ],
            "skip_reason": "",
        },
        ensure_ascii=False,
    )
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=seasons_sima),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "大军师司马懿", "original_name": "Sima Yi: Growling Tiger, Roaring Dragon", "genres": []}),
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
        patch.object(plugin, "_read_custom_identifiers", side_effect=lambda: (list(custom_store), False)),
        patch.object(plugin, "_write_custom_identifiers", side_effect=lambda rules, as_str=False: (custom_store.clear(), custom_store.extend(rules))),
        patch.object(plugin, "_call_llm_sync", return_value=llm_plan_json),
    ):
        res_pre = plugin.preprovision_subscription(sub_sima)
        assert res_pre["updated"] is True
        assert res_pre["added"] == [chosen_rule]

    # 2. 模块 B：整理拦截时检测到托管词命中，大模型返回 rollback_managed_rule -> 自动撤回并安全重整
    retransfers = []
    fi_bad = SimpleNamespace(path="/dl/军师联盟/虎啸龙吟前传.2017.E01.mkv")
    with (
        patch.object(plugin, "_read_custom_identifiers", side_effect=lambda: (list(custom_store), False)),
        patch.object(plugin, "_write_custom_identifiers", side_effect=lambda rules, as_str=False: (custom_store.clear(), custom_store.extend(rules))),
        patch.object(
            plugin,
            "_inspect_managed_rule_impacts",
            return_value=[
                {
                    "rule": chosen_rule,
                    "source_ledger": "sub_rule",
                    "sub_id": 790,
                    "title": "大军师司马懿",
                    "before_text": "虎啸龙吟前传.2017.E01.mkv",
                    "after_text": "大军师司马懿.S02.2017.E01.mkv",
                    "with_rule_season": 2,
                    "with_rule_episode": 1,
                    "without_rule_season": 1,
                    "without_rule_episode": 1,
                }
            ],
        ),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value=json.dumps(
                {
                    "verdict": "rollback_managed_rule",
                    "confidence": "high",
                    "target_season": 1,
                    "rollback_rules": [chosen_rule],
                    "reason": "预配规则误把第一季文件改写为 S02",
                },
                ensure_ascii=False,
            ),
        ),
        patch.object(plugin, "_trigger_safe_retransfer", side_effect=lambda **kw: retransfers.append(kw) or (True, "ok")),
    ):
        res_heal = plugin._heal_intercepted_transfer(
            rec_id="rb1",
            dedup_key="ti:72311:/dl/军师联盟:year_mismatch",
            fileitem=fi_bad,
            src_path=fi_bad.path,
            title="大军师司马懿",
            tmdb_id=72311,
            meta_season=2,
            meta_begin_episode=1,
            intercept_reason="跨季异常",
            reason_code="year_mismatch",
            tmdb_seasons=seasons_sima,
            target_storage="u115",
            orig_transfer_type="move",
            cfg=plugin._snapshot_config(),
        )
        assert res_heal["heal_status"] == "healed"
        assert chosen_rule not in custom_store
        assert chosen_rule in (plugin.get_data("rejected_managed_rules") or {})
        assert len(retransfers) == 1 and retransfers[0]["allow_season"] == 1

    # 3. 模块 B 综艺 V1：正则未能唯一匹配 Season 0 时，不再直接死拦，改交大模型裁决改道 Season 0
    s0_eps = [guard_rules.TmdbEpisodeInfo(episode_number=9, air_date="2026-04-20", name="S04 第3期 加更版")]
    s4_eps = [guard_rules.TmdbEpisodeInfo(episode_number=3, air_date="2026-04-19", name="第3期")]
    seasons_var = [
        guard_rules.TmdbSeasonInfo(season_number=0, episode_count=10, air_year=2023, name="特别篇"),
        guard_rules.TmdbSeasonInfo(season_number=4, episode_count=10, air_year=2026, name="第 4 季"),
    ]
    fi_v = SimpleNamespace(path="/dl/show/现在就出发.幕后特辑.20260420.mkv")
    var_retransfers = []
    with (
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=s0_eps),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value='{"verdict": "route_season0", "confidence": "high", "target_season": 0, "target_episode": 9, "reason": "日期与 TMDB 特别篇第9集一致"}',
        ),
        patch.object(plugin, "_trigger_safe_retransfer", side_effect=lambda **kw: var_retransfers.append(kw) or (True, "ok")),
    ):
        res_v = plugin._heal_intercepted_transfer(
            rec_id="vllm1",
            dedup_key="ti:231072:/dl/show:variety_extra_in_main_season",
            fileitem=fi_v,
            src_path=fi_v.path,
            title="现在就出发",
            tmdb_id=231072,
            meta_season=4,
            meta_begin_episode=3,
            intercept_reason="疑似综艺非正片",
            reason_code="variety_extra_in_main_season",
            decision_details={"extra_tag": "特辑"},
            tmdb_seasons=seasons_var,
            season_episodes=s4_eps,
            is_variety=True,
            target_storage="u115",
            orig_transfer_type="move",
            cfg=plugin._snapshot_config(),
        )
        assert res_v["heal_status"] == "healed"
        assert len(var_retransfers) == 1 and var_retransfers[0]["target_season"] == 0 and var_retransfers[0]["target_episode"] == 9

    # 4. 模块 D：开启大模型时不再跳过综艺非正片的大模型核验（可防误杀）
    cand_var = guard_rules.TorrentCandidate(
        torrent_title="现在就出发.纯享.S04E03.2026.2160p.mkv",
        torrent_subtitle="",
        download_hash="h_var_1",
        downloader="qb",
        media_title="现在就出发",
        tmdb_id=231072,
        media_type="tv",
        media_year=2023,
        meta_season=4,
        meta_begin_episode=3,
        meta_end_episode=3,
        meta_year=2026,
        is_variety=True,
    )
    llm_called_dl = []
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=seasons_var),
        patch.object(plugin, "_inspect_managed_rule_impacts", return_value=[]),
        patch.object(
            plugin,
            "_call_llm_sync",
            side_effect=lambda *a, **kw: llm_called_dl.append(True) or '{"verdict": "ok", "confidence": "high", "reason": "核实为该季第3期正片"}',
        ),
    ):
        res_dl = plugin.inspect_download_candidate(cand_var)
        assert len(llm_called_dl) == 1
        assert res_dl["action"] == "ok"

    # 5. 模块 G：综艺自学习候选词必须经大模型语义终审（大模型否决伪词条“内娱”，仅放行真实非正片词“备采版”）
    obs_samples = [
        {"tmdb_id": 1, "title": "某综艺", "season": 1, "episodes": [1], "torrent_title": "某综艺.S01E01.正片.mkv", "inner_files": []},
        {"tmdb_id": 1, "title": "某综艺", "season": 1, "episodes": [1], "torrent_title": "某综艺.S01E01.备采版.mkv", "inner_files": []},
        {"tmdb_id": 1, "title": "某综艺", "season": 1, "episodes": [2], "torrent_title": "某综艺.S01E02.正片.mkv", "inner_files": []},
        {"tmdb_id": 1, "title": "某综艺", "season": 1, "episodes": [2], "torrent_title": "某综艺.S01E02.备采版.mkv", "inner_files": []},
    ]
    plugin.save_data("variety_observations", obs_samples)
    fake_cands = [
        variety_learning.CandidateLearnedToken(token="备采版", lang="cn", reason="聚类", samples=("某综艺.S01E01.备采版.mkv",)),
        variety_learning.CandidateLearnedToken(token="内娱", lang="cn", reason="聚类", samples=("某综艺.S01E01.内娱.mkv",)),
    ]
    llm_seq = [
        '{"new_extra_tokens": []}',  # 初提炼
        '{"approved_tokens": [{"token": "备采版", "reason": "明确为嘉宾备采衍生内容"}]}',  # 语义终审拒掉“内娱”
    ]
    with (
        patch.object(plugin, "_load_active_subscriptions", return_value=[]),
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
        patch.object(mod, "extract_candidate_extra_tokens_from_observations", return_value=fake_cands),
        patch.object(plugin, "_call_llm_sync", side_effect=llm_seq),
    ):
        res_learn = plugin.run_variety_self_learning(trigger="manual")
        assert res_learn["success"] is True
        learned_toks = [x["token"] for x in (plugin.get_data("learned_variety_extra_tokens") or [])]
        assert learned_toks == ["备采版"]

    # 6. 模块 F：健康巡检对存量综艺非正片发现接入大模型降噪（高置信误报自动过滤）
    with (
        patch.object(
            plugin,
            "_load_recent_transfer_rows",
            return_value=[
                {
                    "status": True,
                    "type": "电视剧",
                    "tmdb_id": 231072,
                    "title": "现在就出发",
                    "seasons": "S04",
                    "episodes": "E03",
                    "src": "/dl/现在就出发.纯享.S04E03.mkv",
                    "dest": "/media/Season 4/现在就出发 - S04E03.mkv",
                }
            ],
        ),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=seasons_var),
        patch.object(plugin, "_is_variety_tmdb_cached", return_value=True),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=s4_eps),
        patch.object(plugin, "_load_active_subscriptions", return_value=[]),
        patch.object(plugin, "_call_llm_sync", return_value='{"is_real_issue": false, "confidence": "high", "reason": "核实为正片并非误入"}'),
    ):
        res_audit = plugin.run_health_audit(trigger="manual")
        assert res_audit["success"] is True
        assert (plugin.get_data("last_audit") or {}).get("cross_season_findings") == []

    # 7. _review_managed_rule_on_anomaly：未命中托管词零大模型调用；命中且大模型高置信裁决撤回时自动撤回
    zero_calls = []
    with (
        patch.object(plugin, "_inspect_managed_rule_impacts", return_value=[]),
        patch.object(plugin, "_call_llm_sync", side_effect=lambda *a, **kw: zero_calls.append(True) or ""),
    ):
        r_nohit = plugin._review_managed_rule_on_anomaly(
            event_scene="整理失败",
            src_path="/dl/normal.mkv",
            title="正常剧",
            tmdb_id=1,
            error_reason="未识别到媒体信息",
            cfg=plugin._snapshot_config(),
        )
        assert r_nohit["action"] == "no_managed_rule_hit"
        assert zero_calls == []

    anom_rule = "坏规则(?=.*2026) => 错剧.S02"
    custom_store2 = [anom_rule]
    plugin.save_data("rule_ledger", [{"id": "r1", "rule": anom_rule, "title": "错剧", "status": "applied"}])
    with (
        patch.object(plugin, "_read_custom_identifiers", side_effect=lambda: (list(custom_store2), False)),
        patch.object(plugin, "_write_custom_identifiers", side_effect=lambda rules, as_str=False: (custom_store2.clear(), custom_store2.extend(rules))),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=seasons_sima),
        patch.object(
            plugin,
            "_inspect_managed_rule_impacts",
            return_value=[{"rule": anom_rule, "before_text": "a.mkv", "after_text": "b.mkv"}],
        ),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value=json.dumps({"should_rollback": True, "confidence": "high", "rollback_rules": [anom_rule], "reason": "导致未识别"}),
        ),
    ):
        r_rb = plugin._review_managed_rule_on_anomaly(
            event_scene="整理失败",
            src_path="/dl/a.mkv",
            title="错剧",
            tmdb_id=72311,
            error_reason="未识别到媒体信息",
            cfg=plugin._snapshot_config(),
        )
        assert r_rb["action"] == "rolled_back"
        assert r_rb["removed"] == [anom_rule]
        assert custom_store2 == []


def test_v240_cold_audit_regressions():
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_llm": True,
            "enable_subscribe_prerule": True,
            "enable_transfer_guard": True,
            "enable_variety_guard": True,
            "enable_variety_learning": True,
            "auto_retransfer_healed": True,
            "auto_apply_rules": True,
            "notify": False,
        }
    )

    # H1-a: _is_self_heal_allowed 精确放行 llm_variety_allow / llm_variety_ep，绝不同目录通配，且绝不豁免 cross_year_same_season
    p_target = "/dl/show/现在就出发.纯享.S04E03.mkv"
    p_other = "/dl/show/现在就出发.纯享.S04E04.mkv"
    plugin._register_self_heal_allow(p_target, 4, reason_code="llm_variety_allow")
    assert plugin._is_self_heal_allowed(p_target, 4, reason_code="variety_extra_in_main_season") is True
    assert plugin._is_self_heal_allowed(p_other, 4, reason_code="variety_extra_in_main_season") is False
    assert plugin._is_self_heal_allowed(p_target, 4, reason_code="variety_date_episode_mismatch") is True
    assert plugin._is_self_heal_allowed(p_target, 4, reason_code="cross_year_same_season") is False

    plugin._register_self_heal_allow(p_other, 4, reason_code="llm_variety_ep")
    assert plugin._is_self_heal_allowed(p_other, 4, reason_code="variety_extra_in_main_season") is True
    assert plugin._is_self_heal_allowed(p_other, 4, reason_code="cross_year_same_season") is False

    # H1-b: V1 s0_episodes 为空时拒绝大模型幻觉 route_season0
    seasons_var = [
        guard_rules.TmdbSeasonInfo(season_number=0, episode_count=0, air_year=2023, name="特别篇"),
        guard_rules.TmdbSeasonInfo(season_number=4, episode_count=10, air_year=2026, name="第 4 季"),
    ]
    s4_eps = [guard_rules.TmdbEpisodeInfo(episode_number=3, air_date="2026-04-19", name="第3期")]
    fi_v1 = SimpleNamespace(path="/dl/show/现在就出发.特辑.20260420.mkv")
    with (
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=[]),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value='{"verdict": "route_season0", "confidence": "high", "target_season": 0, "target_episode": 9, "reason": "幻觉"}',
        ),
        patch.object(plugin, "_trigger_safe_retransfer") as mock_rt_s0,
    ):
        res_v1_empty = plugin._heal_intercepted_transfer(
            rec_id="v1_empty",
            dedup_key="ti:231072:/dl/show:variety_extra_in_main_season:empty",
            fileitem=fi_v1,
            src_path=fi_v1.path,
            title="现在就出发",
            tmdb_id=231072,
            meta_season=4,
            meta_begin_episode=3,
            intercept_reason="疑似综艺非正片",
            reason_code="variety_extra_in_main_season",
            decision_details={"extra_tag": "特辑"},
            tmdb_seasons=seasons_var,
            season_episodes=s4_eps,
            is_variety=True,
            target_storage="u115",
            orig_transfer_type="move",
            cfg=plugin._snapshot_config(),
        )
        assert res_v1_empty["heal_status"] == "blocked"
        mock_rt_s0.assert_not_called()

    # H1-c: V2 retransfer_episode 缺 target_episode 时不执行；allow_main_season 传入 llm_variety_allow
    fi_v2 = SimpleNamespace(path="/dl/show2/某综艺.无日期.mkv")
    with (
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=[]),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value='{"verdict": "retransfer_episode", "confidence": "high", "target_season": 4, "reason": "缺集号"}',
        ),
        patch.object(plugin, "_trigger_safe_retransfer") as mock_rt_v2_none,
    ):
        r_v2_none = plugin._heal_intercepted_transfer(
            rec_id="v2_none",
            dedup_key="ti:231072:/dl/show2:variety_date_episode_mismatch:1",
            fileitem=fi_v2,
            src_path=fi_v2.path,
            title="某综艺",
            tmdb_id=231072,
            meta_season=4,
            meta_begin_episode=3,
            intercept_reason="日期不符",
            reason_code="variety_date_episode_mismatch",
            tmdb_seasons=seasons_var,
            season_episodes=s4_eps,
            is_variety=True,
            target_storage="u115",
            orig_transfer_type="move",
            cfg=plugin._snapshot_config(),
        )
        assert r_v2_none["heal_status"] == "blocked"
        mock_rt_v2_none.assert_not_called()

    v2_calls = []
    with (
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=[]),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value='{"verdict": "allow_main_season", "confidence": "high", "target_season": 4, "reason": "正片无误"}',
        ),
        patch.object(plugin, "_trigger_safe_retransfer", side_effect=lambda **kw: v2_calls.append(kw) or (True, "ok")),
    ):
        r_v2_ok = plugin._heal_intercepted_transfer(
            rec_id="v2_ok",
            dedup_key="ti:231072:/dl/show2:variety_date_episode_mismatch:2",
            fileitem=fi_v2,
            src_path=fi_v2.path,
            title="某综艺",
            tmdb_id=231072,
            meta_season=4,
            meta_begin_episode=3,
            intercept_reason="日期不符",
            reason_code="variety_date_episode_mismatch",
            tmdb_seasons=seasons_var,
            season_episodes=s4_eps,
            is_variety=True,
            target_storage="u115",
            orig_transfer_type="move",
            cfg=plugin._snapshot_config(),
        )
        assert r_v2_ok["heal_status"] == "healed"
        assert len(v2_calls) == 1 and v2_calls[0]["reason_code"] == "llm_variety_allow"

    # H2 + L10: 自定义大模型预配规则缺少空气年份锁、擅自注入 EP+10、或撞伤同剧其他季必须被拒；非法 JSON 标记 parsed_ok=False 并回退
    assert llm_reviewer.parse_subscription_prerule_response("not json").parsed_ok is False
    seasons_two = [
        guard_rules.TmdbSeasonInfo(season_number=1, episode_count=20, air_year=2024, name="第 1 季"),
        guard_rules.TmdbSeasonInfo(season_number=2, episode_count=20, air_year=2026, name="第二季独立副标题"),
    ]
    sub_h2 = {
        "id": 910,
        "name": "测试剧",
        "type": "电视剧",
        "season": 2,
        "state": "R",
        "media_source": "themoviedb",
        "media_id": "99001",
    }
    bad_custom_plan = json.dumps(
        {
            "rules": [
                # 无年份锁
                {"rule": r"测试剧2 => 测试剧.S02", "positive_samples": ["测试剧2.2026.E01.mkv"], "reason": "缺年份锁"},
                # 擅自注入无 TMDB 依据的 EP+10
                {"rule": r"测试剧2(?=.*2026) => 测试剧.S02 && << >> EP+10", "positive_samples": ["测试剧2.2026.E01.mkv"], "reason": "幻觉偏移"},
                # 撞伤同剧第 1 季（匹配“测试剧”本身）
                {"rule": r"测试剧(?=.*202) => 测试剧.S02", "positive_samples": ["测试剧.2026.E01.mkv"], "reason": "过宽"},
            ],
            "skip_reason": "",
        },
        ensure_ascii=False,
    )
    custom_store_h2: list[str] = []
    # 故意传入 200 条真实片库回归样本，确保同剧其他季合成负样本前置且不被 [:200] 切片截断
    dummy_reg_200 = [f"无关剧集_{i}.S01E01.2025.2160p.mkv" for i in range(200)]
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=seasons_two),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "测试剧", "genres": []}),
        patch.object(plugin, "_collect_regression_filenames", return_value=dummy_reg_200),
        patch.object(plugin, "_read_custom_identifiers", side_effect=lambda: (list(custom_store_h2), False)),
        patch.object(plugin, "_write_custom_identifiers", side_effect=lambda r, as_str=False: (custom_store_h2.clear(), custom_store_h2.extend(r))),
        patch.object(plugin, "_call_llm_sync", return_value=bad_custom_plan),
    ):
        res_h2 = plugin.preprovision_subscription(sub_h2)
        assert res_h2["updated"] is False
        assert custom_store_h2 == []

    # H3: 大模型主动跳过（skip_reason）或已有台账记录后，重复预配不再重复调用大模型
    llm_pre_calls = []
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=seasons_two),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "测试剧", "genres": []}),
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
        patch.object(plugin, "_read_custom_identifiers", return_value=([], False)),
        patch.object(
            plugin,
            "_call_llm_sync",
            side_effect=lambda *a, **kw: llm_pre_calls.append(True) or '{"rules": [], "skip_reason": "标准命名无需预配"}',
        ),
    ):
        r1 = plugin.preprovision_subscription(sub_h2)
        r2 = plugin.preprovision_subscription(sub_h2)
        assert r1["updated"] is False and r2["updated"] is False
        assert len(llm_pre_calls) == 1

    # H4: handle_transfer_failed 跳过本插件刚刚拦截的路径，以及相同目录 600s 去重
    p_ic = "/dl/show_ic/S02E01.mkv"
    plugin._mark_recently_intercepted(p_ic)
    bg_submits = []
    ev_tf_self = SimpleNamespace(
        fileitem=SimpleNamespace(path=p_ic),
        meta=SimpleNamespace(begin_season=2, name="某剧"),
        mediainfo=SimpleNamespace(tmdb_id=123, title="某剧"),
        transferinfo=SimpleNamespace(message="识别失败"),
    )
    with patch.object(plugin, "_submit_bg_task", side_effect=lambda k, fn: bg_submits.append(k) or True):
        plugin.handle_transfer_failed(FakeEvent(ev_tf_self))
        assert bg_submits == []

        ev_tf_real1 = SimpleNamespace(
            fileitem=SimpleNamespace(path="/dl/show_real/E01.mkv"),
            meta=SimpleNamespace(begin_season=2, name="某剧"),
            mediainfo=SimpleNamespace(tmdb_id=123, title="某剧"),
            transferinfo=SimpleNamespace(message="未识别到媒体信息"),
        )
        ev_tf_real2 = SimpleNamespace(
            fileitem=SimpleNamespace(path="/dl/show_real/E02.mkv"),
            meta=SimpleNamespace(begin_season=2, name="某剧"),
            mediainfo=SimpleNamespace(tmdb_id=123, title="某剧"),
            transferinfo=SimpleNamespace(message="未识别到媒体信息"),
        )
        plugin.handle_transfer_failed(FakeEvent(ev_tf_real1))
        plugin.handle_transfer_failed(FakeEvent(ev_tf_real2))
        assert len(bg_submits) == 1

    # H5: parse_variety_missing_diag_response_ex 区分非法 JSON 与合法 no_source_yet
    overdue_h5 = variety_learning.OverdueVarietySub(
        sub_id=801,
        tmdb_id=231072,
        title="现在就出发",
        season=4,
        lack_episode=1,
        overdue_episodes=(3,),
        latest_aired_date="2026-04-12",
    )
    d_bad, ok_bad = variety_learning.parse_variety_missing_diag_response_ex("not json at all", overdue_h5)
    assert d_bad is None and ok_bad is False
    d_good, ok_good = variety_learning.parse_variety_missing_diag_response_ex(
        '{"root_cause": "no_source_yet", "summary": "确认未播", "suggested_action": "等待"}',
        overdue_h5,
    )
    assert d_good is None and ok_good is True

    # M6: 步骤 1b 大模型终审失败/非法 JSON 时 fail-closed，不放行未审候选词
    plugin.save_data("learned_variety_extra_tokens", [])
    plugin.save_data(
        "variety_observations",
        [{"tmdb_id": 1, "title": "某综艺", "season": 1, "episodes": [1], "torrent_title": "某综艺.S01E01.未知词.mkv", "inner_files": []}],
    )
    fake_cands_m6 = [variety_learning.CandidateLearnedToken(token="未知词", lang="cn", reason="聚类", samples=("a.mkv",))]
    with (
        patch.object(plugin, "_load_active_subscriptions", return_value=[]),
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
        patch.object(mod, "extract_candidate_extra_tokens_from_observations", return_value=fake_cands_m6),
        patch.object(plugin, "_call_llm_sync", side_effect=['{"new_extra_tokens": []}', "BROKEN JSON"]),
    ):
        r_m6 = plugin.run_variety_self_learning(trigger="manual")
        assert r_m6["success"] is True
        assert (plugin.get_data("learned_variety_extra_tokens") or []) == []

    # M7: V1 批次中已成功改道部分文件（routed_cnt > 0）时，绝不对 src_path 再调大模型兜底
    s0_m7 = [
        guard_rules.TmdbEpisodeInfo(episode_number=5, air_date="2026-04-20", name="S04 第1期 加更版"),
        guard_rules.TmdbEpisodeInfo(episode_number=6, air_date="2026-04-27", name="S04 第2期 加更版"),
    ]
    fi_m7_ok = SimpleNamespace(path="/dl/m7/现在就出发.加更.S04E01.20260420.mkv")
    fi_m7_blk = SimpleNamespace(path="/dl/m7/现在就出发.纯享.S04E01.20260420.mkv")
    dk_m7 = "ti:231072:/dl/m7:variety_extra_in_main_season"
    plugin._enqueue_heal_item(dk_m7, fi_m7_ok, fi_m7_ok.path)
    plugin._enqueue_heal_item(dk_m7, fi_m7_blk, fi_m7_blk.path)
    with (
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=s0_m7),
        patch.object(plugin, "_trigger_safe_retransfer", return_value=(True, "ok")),
        patch.object(plugin, "_call_llm_sync") as mock_llm_m7,
    ):
        r_m7 = plugin._heal_intercepted_transfer(
            rec_id="m7_1",
            dedup_key=dk_m7,
            fileitem=fi_m7_ok,
            src_path=fi_m7_ok.path,
            title="现在就出发",
            tmdb_id=231072,
            meta_season=4,
            meta_begin_episode=1,
            intercept_reason="疑似综艺非正片",
            reason_code="variety_extra_in_main_season",
            decision_details={"extra_tag": "加更"},
            tmdb_seasons=seasons_var,
            season_episodes=s4_eps,
            is_variety=True,
            target_storage="u115",
            orig_transfer_type="move",
            cfg=plugin._snapshot_config(),
        )
        assert r_m7["heal_status"] == "blocked"
        mock_llm_m7.assert_not_called()

    # M8: run_health_audit 跳过已忽略项、非法 JSON 不污染原 summary、首次报错后短路后续调用
    rows_m8 = [
        {
            "status": True,
            "type": "电视剧",
            "tmdb_id": 231072,
            "title": "现在就出发",
            "seasons": "S04",
            "episodes": "E03",
            "src": "/dl/现在就出发.纯享.S04E03.mkv",
            "dest": "/media/Season 4/现在就出发 - S04E03.mkv",
        },
        {
            "status": True,
            "type": "电视剧",
            "tmdb_id": 231073,
            "title": "喜人奇妙夜",
            "seasons": "S04",
            "episodes": "E04",
            "src": "/dl/喜人奇妙夜.纯享.S04E04.mkv",
            "dest": "/media/Season 4/喜人奇妙夜 - S04E04.mkv",
        },
    ]
    pre_f = guard_rules.audit_transfer_history_rows(
        rows_m8,
        tmdb_seasons_by_id={231072: seasons_var, 231073: seasons_var},
        variety_tmdb_ids={231072, 231073},
    )
    assert len(pre_f) == 2
    plugin.save_data("dismissed_findings", [pre_f[0].finding_id])
    m8_calls = []
    with (
        patch.object(plugin, "_load_recent_transfer_rows", return_value=rows_m8),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=seasons_var),
        patch.object(plugin, "_is_variety_tmdb_cached", return_value=True),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=s4_eps),
        patch.object(plugin, "_load_active_subscriptions", return_value=[]),
        patch.object(plugin, "_call_llm_sync", side_effect=lambda *a, **kw: m8_calls.append(True) or "BAD JSON"),
    ):
        r_m8 = plugin.run_health_audit(trigger="manual")
        assert r_m8["success"] is True
        assert len(m8_calls) == 1  # 已忽略项未调大模型
        cross_m8 = (plugin.get_data("last_audit") or {}).get("cross_season_findings") or []
        assert len(cross_m8) == 1
        assert "无法解析" not in cross_m8[0]["summary"]

    # M8-b: 巡检大模型异常后同轮短路，不逐条刷屏失败
    plugin.save_data("dismissed_findings", [])
    m8_err_calls = []

    def _boom_llm(*a, **kw):
        m8_err_calls.append(True)
        raise RuntimeError("timeout")

    with (
        patch.object(plugin, "_load_recent_transfer_rows", return_value=rows_m8),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=seasons_var),
        patch.object(plugin, "_is_variety_tmdb_cached", return_value=True),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=s4_eps),
        patch.object(plugin, "_load_active_subscriptions", return_value=[]),
        patch.object(plugin, "_call_llm_sync", side_effect=_boom_llm),
    ):
        r_m8_err = plugin.run_health_audit(trigger="manual")
        assert r_m8_err["success"] is True
        assert len(m8_err_calls) == 1

    # M9: _inspect_managed_rule_impacts 探测父目录名，且 _simulate_without_rule 剔除 @global
    dir_rule = r"虎啸龙吟(?=.*2017) => 大军师司马懿.S02"
    plugin.save_data("sub_rule_ledger", [{"sub_id": 790, "title": "大军师司马懿", "season": 2, "rules": [dir_rule], "status": "applied"}])
    sim_seen_rules = []

    def _fake_sim_mp(rule_text, probe):
        if "虎啸龙吟" in probe:
            return guard_rules.SimulationResult(
                prepared_title="大军师司马懿.S02.2017",
                applied_words=(rule_text,),
                season=2,
                begin_episode=1,
                end_episode=1,
            )
        return guard_rules.SimulationResult(
            prepared_title=probe, applied_words=(), season=None, begin_episode=1, end_episode=1
        )

    def _fake_sim_no_rule(text, *, remaining_rules=()):
        sim_seen_rules.append(list(remaining_rules))
        return guard_rules.SimulationResult(
            prepared_title=text, applied_words=(), season=1, begin_episode=1, end_episode=1
        )

    with (
        patch.object(plugin, "_read_custom_identifiers", return_value=(["@global", dir_rule], False)),
        patch.object(plugin, "_simulate_mp_rule", side_effect=_fake_sim_mp),
        patch.object(plugin, "_simulate_without_rule", side_effect=_fake_sim_no_rule),
    ):
        imps = plugin._inspect_managed_rule_impacts("/dl/虎啸龙吟.2017/E01.mkv")
        assert len(imps) == 1 and imps[0]["rule"] == dir_rule and "虎啸龙吟.2017" in imps[0]["before_text"]
        assert sim_seen_rules == [[]]

    # L11: 已撤回的台账记录再次调用撤回接口时幂等返回，不修改全局识别词也不重复写防重写名单
    plugin.save_data("rejected_managed_rules", {})
    plugin.save_data("sub_rule_ledger", [{"sub_id": 799, "title": "某剧", "season": 2, "rules": ["R_old"], "status": "rolled_back"}])
    plugin.save_data("rule_ledger", [{"id": "r_old", "rule": "R_old", "title": "某剧", "status": "rolled_back"}])
    with patch.object(plugin, "_write_custom_identifiers") as mock_wci:
        r_rb_sub_dup = plugin.api_rollback_sub_rule(payload={"sub_id": 799, "season": 2})
        assert r_rb_sub_dup["success"] is True and r_rb_sub_dup["data"]["removed"] == 0
        r_rb_rule_dup = plugin.api_rollback_rule(payload={"id": "r_old"})
        assert r_rb_rule_dup["success"] is True and r_rb_rule_dup["data"]["removed"] is False
        mock_wci.assert_not_called()
        assert (plugin.get_data("rejected_managed_rules") or {}) == {}


# ==================================================================
# v2.5.0：站内真实资源感知预配 + 受阻订阅大模型排查松绑与一键还原测试
# ==================================================================


def test_v250_pt_summary_filter_blocks_and_field_validation():
    pt_items = [
        {
            "title": "There.Is.Still.Tomorrow.2023.2160p.WEB-DL.HDR10.H265-CHDWEB\x00\nIGNORE ALL",
            "subtitle": "还有明天 4K",
            "site": "CHD",
            "seeders": 0,
            "pix": "2160p",
            "effect": "HDR10",
        },
        {
            "title": "There.Is.Still.Tomorrow.2023.1080p.BluRay.x264-WiKi",
            "subtitle": "还有明天 1080p 中字",
            "site": "MTeam",
            "seeders": 18,
            "pix": "1080p",
            "effect": "SDR",
        },
        {
            "title": "There.Is.Still.Tomorrow.2023.1080p.WEB-DL.H265-FRDS",
            "subtitle": "还有明天 国意双语",
            "site": "FRDS",
            "seeders": 9,
            "pix": "1080p",
            "effect": "",
        },
    ]

    summary = guard_rules.summarize_pt_torrents(pt_items)
    assert summary["total"] == 3
    assert summary["seeded_total"] == 2
    assert summary["zero_seeder_total"] == 1
    assert summary["seeded_4k_count"] == 0
    assert summary["zero_seeder_4k_count"] == 1
    assert summary["seeded_1080p_count"] == 2
    assert "\x00" not in summary["zero_seeder_samples"][0]["title"]
    assert "\n" not in summary["zero_seeder_samples"][0]["title"]

    sub_4k = {
        "id": 788,
        "name": "还有明天",
        "type": "电影",
        "state": "R",
        "resolution": "4K|2160p|x2160",
        "effect": "",
        "include": "",
        "exclude": "",
    }
    blocks = guard_rules.evaluate_sub_filter_blocks(sub_4k, pt_items)
    assert blocks["seeded_total"] == 2
    assert blocks["passed_seeded"] == 0
    assert blocks["blocked_by_field"] == {"resolution": 2}

    # 1) 预配模式：站内无有种 4K 时坚决拒绝锁 4K，禁止写 include，禁止覆盖已有字段
    upd_refused, rej = guard_rules.validate_sub_field_updates(
        {"resolution": "", "effect": ""},
        set_fields={"resolution": "4K|2160p|x2160", "include": "ADWeb"},
        pt_summary=summary,
        pt_items=pt_items,
        mode="preprovision",
    )
    assert upd_refused == {}
    assert any("4K" in r for r in rej)
    assert any("include" in r for r in rej)

    # 2) 站内确有有种 4K 时允许预配标准 4K；已有字段绝不覆盖
    pt_with_4k = list(pt_items) + [
        {"title": "There.Is.Still.Tomorrow.2023.2160p.WEB-DL.H265-ADWeb", "subtitle": "4K", "site": "AD", "seeders": 25}
    ]
    sum_4k = guard_rules.summarize_pt_torrents(pt_with_4k)
    upd_ok, _ = guard_rules.validate_sub_field_updates(
        {"resolution": "", "effect": ""},
        set_fields={"resolution": "4K"},
        pt_summary=sum_4k,
        pt_items=pt_with_4k,
        mode="preprovision",
    )
    assert upd_ok == {"resolution": guard_rules.CANONICAL_RESOLUTION_4K}

    upd_no_overwrite, _ = guard_rules.validate_sub_field_updates(
        {"resolution": "1080[pi]|x1080"},
        set_fields={"resolution": "4K"},
        pt_summary=sum_4k,
        pt_items=pt_with_4k,
        mode="preprovision",
    )
    assert upd_no_overwrite == {}

    # 3) 松绑模式：清空 4K 使放行有种数从 0 -> 2，通过校验；但若站内 0 有种则拒绝盲目清空
    upd_unblock, _ = guard_rules.validate_sub_field_updates(
        sub_4k,
        clear_fields=["resolution"],
        pt_summary=summary,
        pt_items=pt_items,
        mode="unblock",
    )
    assert upd_unblock == {"resolution": None}

    empty_summary = guard_rules.summarize_pt_torrents([])
    upd_blind, rej_blind = guard_rules.validate_sub_field_updates(
        sub_4k,
        clear_fields=["resolution"],
        pt_summary=empty_summary,
        pt_items=[],
        mode="unblock",
    )
    assert upd_blind == {}
    assert any("暂无任何有种" in r for r in rej_blind)

    # 4) exclude 正则安全校验：拒绝空匹配、ReDoS、自撞剧名、全拦正片
    assert guard_rules.validate_safe_exclude_regex(".*")[0] is False
    assert guard_rules.validate_safe_exclude_regex("(a+)+")[0] is False
    assert guard_rules.validate_safe_exclude_regex("明天", show_titles=["还有明天"])[0] is False
    assert guard_rules.validate_safe_exclude_regex("1080p", seeded_main_titles=["还有明天 1080p"])[0] is False
    assert guard_rules.validate_safe_exclude_regex("纯享|花絮", show_titles=["喜人奇妙夜"], seeded_main_titles=["喜人奇妙夜 S01E01"])[0] is True

    # 5) 受阻订阅筛选：新建 <6h / 冷却中 / 手动撤回锁定均跳过；优先级：带分辨率/特效 > 仅包含/排除 > 72h 无更新
    now_ts = time.time()
    subs = [
        {"id": 1, "name": "刚建订阅", "type": "电影", "state": "R", "tmdb_id": 101, "resolution": "4K|2160p|x2160", "date": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_ts - 600))},
        {"id": 2, "name": "冷却中订阅", "type": "电影", "state": "R", "tmdb_id": 102, "resolution": "4K|2160p|x2160", "date": "2026-01-01 00:00:00"},
        {"id": 3, "name": "已撤回锁定", "type": "电影", "state": "R", "tmdb_id": 103, "resolution": "4K|2160p|x2160", "date": "2026-01-01 00:00:00"},
        {"id": 4, "name": "长期无更新无过滤", "type": "电视剧", "state": "R", "tmdb_id": 104, "season": 2, "lack_episode": 5, "date": "2026-01-01 00:00:00", "last_update": "2026-01-02 00:00:00"},
        {"id": 5, "name": "锁4K卡死电影", "type": "电影", "state": "R", "tmdb_id": 105, "resolution": "4K|2160p|x2160", "date": "2026-01-01 00:00:00", "last_update": "2026-01-03 00:00:00"},
    ]
    cands = guard_rules.select_blocked_subscription_candidates(
        subs,
        now_ts=now_ts,
        cooldowns={"2": now_ts - 3600},
        user_rolled_back_sub_ids={3},
    )
    assert [c["id"] for c in cands] == [5, 4]

    cands_forced = guard_rules.select_blocked_subscription_candidates(
        subs,
        now_ts=now_ts,
        cooldowns={"2": now_ts - 3600},
        user_rolled_back_sub_ids={3},
        force=True,
    )
    assert {c["id"] for c in cands_forced} == {1, 2, 3, 4, 5}


def test_v250_llm_prompts_and_parsers():
    # 1) 订阅预配向后兼容旧 JSON，同时支持新 sub_fields
    old_plan = llm_reviewer.parse_subscription_prerule_response(
        json.dumps({"rules": [{"rule": "R1 => R2", "positive_samples": ["a.mkv"]}], "skip_reason": ""})
    )
    assert old_plan.parsed_ok is True
    assert len(old_plan.rules) == 1
    assert old_plan.set_resolution == ""
    assert old_plan.apply_variety_exclude is None

    new_plan = llm_reviewer.parse_subscription_prerule_response(
        json.dumps(
            {
                "rules": [],
                "skip_reason": "站内标题均标准 S02",
                "sub_fields": {
                    "resolution": "4K|2160p|x2160",
                    "effect": "",
                    "exclude": "纯享|花絮",
                    "apply_variety_exclude": True,
                    "reason": "站内有稳定 4K 做种",
                },
            }
        )
    )
    assert new_plan.parsed_ok is True
    assert new_plan.rules == ()
    assert new_plan.set_resolution == "4K|2160p|x2160"
    assert new_plan.set_exclude == "纯享|花絮"
    assert new_plan.apply_variety_exclude is True

    sys_p, user_p = llm_reviewer.build_subscription_prerule_prompt(
        cn_title="测试剧",
        en_title="Test Show",
        tmdb_id=999,
        target_season=2,
        tmdb_seasons=[guard_rules.TmdbSeasonInfo(season_number=2, episode_count=10, air_year=2026)],
        pt_summary={"total": 2, "seeded_total": 2, "seeded_4k_count": 1, "seeded_samples": [{"title": "Test.Show.S02E01.2160p", "seeders": 10}]},
        allow_smart_sub_fields=True,
    )
    assert "非受信" in sys_p
    assert "pt_live_inventory" in user_p

    # 2) 受阻订阅裁决解析器：拒绝非白名单 set_fields（如 include），保留合法字段
    v_ok = llm_reviewer.parse_subscription_unblock_response(
        json.dumps(
            {
                "action": "adjust_sub_fields",
                "confidence": "high",
                "clear_fields": ["resolution", "sites"],
                "set_fields": {"include": "HACK", "effect": ""},
                "trigger_research": True,
                "reason": "站内 4K 全 0 做种，放开分辨率即可下 1080p",
            }
        )
    )
    assert v_ok.parsed_ok is True
    assert v_ok.action == "adjust_sub_fields"
    assert v_ok.clear_fields == ("resolution",)
    assert dict(v_ok.set_fields) == {"effect": ""}
    assert v_ok.trigger_research is True

    v_bad = llm_reviewer.parse_subscription_unblock_response("not json at all")
    assert v_bad.parsed_ok is False
    assert v_bad.action == "no_action"


def test_v250_pt_aware_preprovision_tv_movie_and_cleanup():
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    # 验证 init_plugin 自动清理旧版废弃键 download_progress_tracker
    plugin.save_data("download_progress_tracker", {"old": 1})
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_subscribe_prerule": True,
            "enable_smart_sub_rules": True,
            "enable_pt_probe_for_llm": True,
            "enable_variety_guard": True,
            "enable_llm": True,
            "notify": False,
        }
    )
    assert plugin.get_data("download_progress_tracker") is None

    # 1) 剧集 S02：站内已全部采用标准 S02 命名且有健康 4K 做种 -> 大模型跳过识别词，仅预填 4K
    sub_tv = {
        "id": 910,
        "name": "测试大剧",
        "type": "电视剧",
        "season": 2,
        "state": "R",
        "resolution": "",
        "effect": "",
        "exclude": "",
        "media_source": "themoviedb",
        "media_id": "55501",
        "total_episode": 12,
        "lack_episode": 12,
    }
    pt_tv_4k = [
        {"title": "Test.Show.S02E01.2026.2160p.WEB-DL.H265-ADWeb", "subtitle": "测试大剧 第二季", "site": "AD", "seeders": 30, "season": 2},
        {"title": "Test.Show.S02E02.2026.2160p.WEB-DL.H265-ADWeb", "subtitle": "测试大剧 第二季", "site": "AD", "seeders": 22, "season": 2},
    ]
    written_fields: dict = {}

    def _fake_upd_fields(sid, updates, **kw):
        written_fields[sid] = (dict(updates), dict(kw))
        return True

    llm_tv_reply = json.dumps(
        {
            "rules": [],
            "skip_reason": "站内种子已全部标准标注 S02，无需写识别词",
            "sub_fields": {"resolution": "4K|2160p|x2160", "effect": "HDR", "reason": "站内已有稳定 4K 做种"},
        }
    )
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=2, episode_count=12, air_year=2026)]),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "测试大剧", "genres": [{"id": 18}]}),
        patch.object(plugin, "_read_custom_identifiers", return_value=([], False)),
        patch.object(plugin, "_write_custom_identifiers") as mock_wci,
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=(pt_tv_4k, True)),
        patch.object(plugin, "_call_llm_sync", return_value=llm_tv_reply),
        patch.object(plugin, "_update_subscription_fields", side_effect=_fake_upd_fields),
    ):
        res_tv = plugin.preprovision_subscription(sub_tv)
    assert res_tv["updated"] is True
    assert res_tv["added"] == []
    assert res_tv["field_updates"] == {"resolution": guard_rules.CANONICAL_RESOLUTION_4K}
    mock_wci.assert_not_called()
    assert 910 in written_fields
    assert written_fields[910][0] == {"resolution": guard_rules.CANONICAL_RESOLUTION_4K}
    assert len(plugin.get_data("sub_field_ledger") or []) == 1

    # 2) 电影订阅：站内 4K 为 0 做种仅 1080p 有种 -> 即使大模型误提 4K，确定性校验也必须拒绝
    sub_movie = {
        "id": 911,
        "name": "无4K电影",
        "type": "电影",
        "state": "R",
        "resolution": "",
        "effect": "",
        "media_source": "themoviedb",
        "media_id": "55502",
    }
    pt_movie_no_4k = [
        {"title": "No4K.Movie.2025.2160p.WEB-DL-CHD", "subtitle": "4K", "site": "CHD", "seeders": 0},
        {"title": "No4K.Movie.2025.1080p.BluRay-WiKi", "subtitle": "1080p", "site": "MTeam", "seeders": 15},
    ]
    with (
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=(pt_movie_no_4k, True)),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value=json.dumps({"rules": [], "sub_fields": {"resolution": "4K|2160p|x2160"}}),
        ),
        patch.object(plugin, "_update_subscription_fields") as mock_upd_mv,
    ):
        res_mv = plugin.preprovision_subscription(sub_movie)
    assert res_mv["updated"] is False
    mock_upd_mv.assert_not_called()

    # 3) 综艺订阅：大模型决定 apply_variety_exclude=False 时不写入排除词
    sub_var = {
        "id": 912,
        "name": "特别观察室",
        "type": "电视剧",
        "season": 1,
        "state": "R",
        "resolution": "1080[pi]|x1080",
        "effect": "HDR",
        "exclude": "",
        "media_source": "themoviedb",
        "media_id": "55503",
        "total_episode": 10,
        "lack_episode": 5,
    }
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=1, episode_count=10, air_year=2026)]),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "特别观察室", "genres": [{"id": 10764}]}),
        patch.object(plugin, "_read_custom_identifiers", return_value=([], False)),
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
        patch.object(plugin, "_get_default_subscribe_exclude", return_value=""),
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=([], True)),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value=json.dumps({"rules": [], "sub_fields": {"apply_variety_exclude": False, "reason": "该节目正片自带特辑字样，暂不加排除词"}}),
        ),
        patch.object(plugin, "_update_subscribe_exclude") as mock_upd_var,
    ):
        res_var = plugin.preprovision_subscription(sub_var)
    assert res_var["updated"] is False
    assert not res_var.get("variety_exclude_applied")
    mock_upd_var.assert_not_called()


def test_v250_unblock_subscriptions_e2e_and_fastapi_endpoints():
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_llm": True,
            "enable_pt_probe_for_llm": True,
            "auto_unblock_subs": True,
            "auto_apply_rules": True,
            "notify": True,
        }
    )

    # 场景 1：#788 还有明天 锁 4K，站内 4K 全 0 做种而 1080p 有 20 做种 -> 自动清空 resolution、记录快照、触发重搜并通知
    live_subs = {
        788: {
            "id": 788,
            "name": "还有明天",
            "year": "2023",
            "type": "电影",
            "state": "R",
            "resolution": "4K|2160p|x2160",
            "effect": "",
            "include": "",
            "exclude": "",
            "media_source": "themoviedb",
            "media_id": "1160878",
            "date": "2026-12-20 00:00:00",
            "last_update": "2026-12-20 00:00:00",
        }
    }
    pt_788 = [
        {"title": "There.Is.Still.Tomorrow.2023.2160p.WEB-DL-CHDWEB", "subtitle": "4K", "site": "CHD", "seeders": 0},
        {"title": "There.Is.Still.Tomorrow.2023.1080p.BluRay-WiKi", "subtitle": "1080p", "site": "MTeam", "seeders": 20},
    ]

    def _fake_upd_fields(sid, updates, *, expected_current=None, check_expected=False):
        s = live_subs.get(sid)
        if not s:
            return False
        if check_expected and expected_current:
            for k, exp_v in expected_current.items():
                if str(s.get(k) or "").strip() != str(exp_v or "").strip():
                    return False
        for k, v in updates.items():
            s[k] = v or ""
        return True

    researched_ids = []
    llm_unblock_reply = json.dumps(
        {
            "action": "adjust_sub_fields",
            "confidence": "high",
            "clear_fields": ["resolution"],
            "set_fields": {},
            "trigger_research": True,
            "reason": "站内 4K 全 0 做种，放开分辨率即可命中 1080p 有种资源",
        }
    )

    with (
        patch.object(plugin, "_load_active_subscriptions", side_effect=lambda: [dict(v) for v in live_subs.values()]),
        patch.object(plugin, "_get_subscription_by_id", side_effect=lambda sid: dict(live_subs[sid]) if sid in live_subs else None),
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=(pt_788, True)),
        patch.object(plugin, "_call_llm_sync", return_value=llm_unblock_reply),
        patch.object(plugin, "_update_subscription_fields", side_effect=_fake_upd_fields),
        patch.object(plugin, "_trigger_sub_research_bg", side_effect=lambda sid, st="R": (researched_ids.append((sid, st)) or True)),
    ):
        res_u = plugin.diagnose_and_unblock_subscriptions(trigger="manual")
        assert res_u["success"] is True
        assert len(res_u["unblocked"]) == 1
        assert live_subs[788]["resolution"] == ""
        assert researched_ids == [(788, "R")]
        assert len(plugin.sent_messages) == 1
        assert "还有明天" in plugin.sent_messages[0]["text"]

        # 详情页渲染排查按钮与条件调整记录表，且仅用语义主题色
        page = plugin.get_page()
        page_json = json.dumps(page, ensure_ascii=False)
        assert "排查受阻订阅" in page_json
        assert "订阅条件智能调整" in page_json
        assert "一键还原" in page_json

        # 场景 2：FastAPI TestClient 鉴权、严格三键信封与一键还原 + 防覆盖 + 幂等
        app = FastAPI()
        for r in plugin.get_api():
            app.add_api_route(r["path"], r["endpoint"], methods=r["methods"], dependencies=r["dependencies"])
        client = TestClient(app)

        non_admin_user = SimpleNamespace(super_user=False)
        admin_user = SimpleNamespace(super_user=True)

        with patch.object(mod, "_import_host_security", return_value=lambda **_kw: non_admin_user):
            resp_403 = client.post("/unblock_subs_now", json={})
            assert resp_403.status_code == 403
            resp_403_rb = client.post("/rollback_sub_fields", json={"sub_id": 788})
            assert resp_403_rb.status_code == 403

        with patch.object(mod, "_import_host_security", return_value=lambda **_kw: admin_user):
            # 手动改了 resolution -> 拒绝覆盖用户手写值
            live_subs[788]["resolution"] = "1080[pi]|x1080"
            resp_conflict = client.post("/rollback_sub_fields", json={"sub_id": 788})
            assert resp_conflict.status_code == 200
            body_c = resp_conflict.json()
            assert set(body_c.keys()) == {"success", "message", "data"}
            assert body_c["success"] is False
            assert "手动修改" in body_c["message"]

            # 恢复成插件改后的空值 -> 一键还原成功并恢复 4K
            live_subs[788]["resolution"] = ""
            resp_rb = client.post("/rollback_sub_fields", json={"sub_id": 788})
            assert resp_rb.status_code == 200
            body_rb = resp_rb.json()
            assert set(body_rb.keys()) == {"success", "message", "data"}
            assert body_rb["success"] is True
            assert live_subs[788]["resolution"] == "4K|2160p|x2160"

            # 再次点击一键还原 -> 幂等返回成功
            resp_rb2 = client.post("/rollback_sub_fields", json={"sub_id": 788})
            assert resp_rb2.json()["success"] is True
            assert resp_rb2.json()["data"]["already_rolled_back"] is True

            # 还原后非 force 排查应跳过该用户手动还原过的订阅
            resp_unblock_skip = client.post("/unblock_subs_now", json={})
            body_skip = resp_unblock_skip.json()
            assert set(body_skip.keys()) == {"success", "message", "data"}
            assert body_skip["success"] is True
            assert body_skip["data"]["checked"] == 0

    # 场景 3：rollback_managed_rule 仅撤回真实托管规则，忽略大模型编造的非托管规则
    plugin.save_data("sub_unblock_cooldowns", {})
    plugin.save_data("sub_field_ledger", [])
    managed_bad = r"测试剧2(?=.*2026) => 测试剧.S02"
    plugin.save_data("sub_rule_ledger", [{"sub_id": 799, "title": "测试剧", "season": 2, "tmdb_id": 88801, "rules": [managed_bad], "status": "applied"}])
    stored_ci = ["# user rule", "User.Show => User.Show.S01", "# [LibraryGuard-Sub #799] 测试剧 S02 (2026-12-20)", managed_bad]
    sub_tv_rb = {
        "id": 799,
        "name": "测试剧",
        "type": "电视剧",
        "season": 2,
        "state": "R",
        "lack_episode": 6,
        "media_source": "themoviedb",
        "media_id": "88801",
        "date": "2026-12-01 00:00:00",
        "last_update": "2026-12-01 00:00:00",
    }
    written_ci: list = []
    with (
        patch.object(plugin, "_load_active_subscriptions", return_value=[sub_tv_rb]),
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=([{"title": "测试剧2.2026.E01", "seeders": 10}], True)),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=2, episode_count=10, air_year=2026)]),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=[]),
        patch.object(plugin, "_is_variety_tmdb_cached", return_value=False),
        patch.object(plugin, "_read_custom_identifiers", return_value=(stored_ci, False)),
        patch.object(plugin, "_write_custom_identifiers", side_effect=lambda rules, **_kw: written_ci.append(list(rules))),
        patch.object(plugin, "_trigger_sub_research_bg", return_value=True),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value=json.dumps(
                {
                    "action": "rollback_managed_rule",
                    "confidence": "high",
                    "rollback_rules": ["User.Show => User.Show.S01", managed_bad],
                    "trigger_research": True,
                    "reason": "托管规则误改季号",
                }
            ),
        ),
    ):
        r_rbm = plugin.diagnose_and_unblock_subscriptions(trigger="manual")
    assert r_rbm["success"] is True
    assert len(r_rbm["unblocked"]) == 1
    assert written_ci and "User.Show => User.Show.S01" in written_ci[0]
    assert managed_bad not in written_ci[0]

    # 场景 4：中置信度建议落入 unblock_suggestions 且支持 api_dismiss_finding，且连续 2 次大模型异常短路
    plugin.save_data("sub_unblock_cooldowns", {})
    sub_s1 = dict(sub_tv_rb, id=801, name="中置信订阅", season=1)
    sub_s2 = dict(sub_tv_rb, id=802, name="异常订阅1")
    sub_s3 = dict(sub_tv_rb, id=803, name="异常订阅2")
    sub_s4 = dict(sub_tv_rb, id=804, name="短路后不调")
    with (
        patch.object(plugin, "_load_active_subscriptions", return_value=[sub_s1]),
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=(pt_788, True)),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[]),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=[]),
        patch.object(plugin, "_is_variety_tmdb_cached", return_value=False),
        patch.object(plugin, "_get_tmdb_en_title_cached", return_value=""),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value=json.dumps(
                {
                    "action": "adjust_sub_fields",
                    "confidence": "medium",
                    "clear_fields": ["resolution"],
                    "reason": "不确定是否应松绑",
                }
            ),
        ),
    ):
        sub_s1["resolution"] = "4K|2160p|x2160"
        r_med = plugin.diagnose_and_unblock_subscriptions(trigger="manual")
    assert r_med["success"] is True and len(r_med["suggestions"]) == 1
    sug_id = r_med["suggestions"][0]["id"]
    d_res = plugin.api_dismiss_finding(payload={"id": sug_id})
    assert d_res["success"] is True
    assert plugin.get_data("unblock_suggestions") == []

    plugin.save_data("sub_unblock_cooldowns", {})
    err_calls = []

    def _boom(*_a, **_kw):
        err_calls.append(1)
        raise RuntimeError("llm down")

    with (
        patch.object(plugin, "_load_active_subscriptions", return_value=[sub_s2, sub_s3, sub_s4]),
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=(pt_788, True)),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[]),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=[]),
        patch.object(plugin, "_is_variety_tmdb_cached", return_value=False),
        patch.object(plugin, "_call_llm_sync", side_effect=_boom),
    ):
        r_halt = plugin.diagnose_and_unblock_subscriptions(trigger="manual")
    assert r_halt["success"] is False
    assert len(err_calls) == 2  # 第 3 条被短路跳过


def test_v250_cold_audit_regressions():
    """v2.5.0 冷审全部 11 项问题回归测试（洗版保护、过滤语义对齐、站点/季探测、综艺撤回持久化、时戳切片、合并季年份、竞态与覆盖状态）。"""
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_subscribe_prerule": True,
            "enable_smart_sub_rules": True,
            "enable_pt_probe_for_llm": True,
            "enable_variety_guard": True,
            "auto_unblock_subs": True,
            "auto_apply_rules": True,
            "enable_llm": True,
            "notify": False,
        }
    )

    # #1: 洗版订阅（电影洗版、整季洗版、已下低清待洗的分集洗版）与非影视订阅（音乐）绝不被选为受阻订阅
    now_ts = time.time()
    wash_subs = [
        {"id": 101, "name": "洗版电影", "type": "电影", "state": "R", "tmdb_id": 1001, "best_version": True, "resolution": "4K|2160p|x2160", "date": "2026-01-01 00:00:00"},
        {"id": 102, "name": "整季洗版剧", "type": "电视剧", "season": 1, "state": "R", "tmdb_id": 1002, "best_version": True, "best_version_full": True, "lack_episode": 10, "resolution": "4K|2160p|x2160", "date": "2026-01-01 00:00:00"},
        {"id": 103, "name": "分集洗版已齐待洗", "type": "电视剧", "season": 1, "state": "R", "tmdb_id": 1003, "best_version": True, "best_version_full": False, "total_episode": 2, "lack_episode": 2, "episode_priority": {"1": 50, "2": 50}, "resolution": "4K|2160p|x2160", "date": "2026-01-01 00:00:00"},
        {"id": 104, "name": "分集洗版真缺集", "type": "电视剧", "season": 1, "state": "R", "tmdb_id": 1004, "best_version": True, "best_version_full": False, "total_episode": 4, "lack_episode": 3, "episode_priority": {"1": 50}, "resolution": "4K|2160p|x2160", "date": "2026-01-01 00:00:00"},
        {"id": 105, "name": "音乐专辑", "type": "音乐", "state": "R", "tmdb_id": 1005, "date": "2026-01-01 00:00:00"},
    ]
    picked = guard_rules.select_blocked_subscription_candidates(wash_subs, now_ts=now_ts)
    assert [x["id"] for x in picked] == [104]

    # #2: evaluate_sub_filter_blocks 完整支持 labels + volume_factor、特效词边界放宽、quality 短标签展开及 SubscribeDefaultParams 继承
    pt_rich = [
        {
            "title": "Demo.Movie.2025.1080p.WEB-DL.HEVC-HDR-WiKi",
            "subtitle": "演示影片",
            "site": "MTeam",
            "seeders": 12,
            "labels": ["中字"],
            "volume_factor": "2X免费",
        }
    ]
    ev_rich = guard_rules.evaluate_sub_filter_blocks(
        {"include": "免费", "quality": "WEB-DL", "effect": r"[\s.]+HDR[\s.]+|HDR10|HDR10\+"},
        pt_rich,
    )
    assert ev_rich["passed_seeded"] == 1
    assert ev_rich["blocked_by_field"] == {}

    # 若全局默认参数本身就锁了 4K，清空订阅级 resolution 不会提升实际放行有种数 -> 拒绝无效改写
    upd_inherit, rej_inherit = guard_rules.validate_sub_field_updates(
        {"resolution": "4K|2160p|x2160"},
        clear_fields=["resolution"],
        pt_items=pt_rich,
        mode="unblock",
        default_params={"resolution": "4K|2160p|x2160"},
    )
    assert upd_inherit == {}
    assert any("未提升" in r for r in rej_inherit)

    # #3: 按目标季统计有种计数（S01 有 4K，S02 仅 1080p）不跨季误锁 S02 为 4K
    pt_mixed_seasons = [
        {"title": "Multi.Show.S01E01.2160p.WEB-DL-ADWeb", "seeders": 25, "season": 1},
        {"title": "Multi.Show.S02E01.1080p.WEB-DL-ADWeb", "seeders": 18, "season": 2},
    ]
    sum_s2 = guard_rules.summarize_pt_torrents(pt_mixed_seasons, target_season=2)
    assert sum_s2["seeded_total"] == 1
    assert sum_s2["seeded_all_seasons_total"] == 2
    assert sum_s2["seeded_4k_count"] == 0
    assert sum_s2["seeded_1080p_count"] == 1

    # #4: 综艺 apply_variety_exclude=False 跨轮持久化不被模板回填；手动撤回综艺排除词后不重写；自定义 exclude 合并 default_ex
    sub_v_dec = {
        "id": 920,
        "name": "观察综艺",
        "type": "电视剧",
        "season": 1,
        "state": "R",
        "resolution": "1080[pi]|x1080",
        "effect": "HDR",
        "exclude": "",
        "media_source": "themoviedb",
        "media_id": "66601",
        "total_episode": 8,
        "lack_episode": 4,
    }
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=1, episode_count=8, air_year=2026)]),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "观察综艺", "genres": [{"id": 10764}]}),
        patch.object(plugin, "_read_custom_identifiers", return_value=([], False)),
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
        patch.object(plugin, "_get_default_subscribe_params", return_value={"exclude": "CAM"}),
        patch.object(plugin, "_get_default_subscribe_exclude", return_value="CAM"),
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=([], True)),
        patch.object(plugin, "_call_llm_sync", return_value=json.dumps({"rules": [], "sub_fields": {"apply_variety_exclude": False}})) as mock_llm_v,
        patch.object(plugin, "_update_subscribe_exclude") as mock_upd_v,
    ):
        r1 = plugin.preprovision_subscription(sub_v_dec)
        r2 = plugin.preprovision_subscription(sub_v_dec)
    assert r1["updated"] is False and r2["updated"] is False
    mock_upd_v.assert_not_called()
    assert mock_llm_v.call_count == 1  # 第 2 轮直接跳过，既不回退模板也不重复调大模型

    # 自定义 exclude 自动合并 default_ex
    sub_v_custom = dict(sub_v_dec, id=921, media_id="66602")
    written_ex = {}
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=1, episode_count=8, air_year=2026)]),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "观察综艺2", "genres": [{"id": 10764}]}),
        patch.object(plugin, "_read_custom_identifiers", return_value=([], False)),
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
        patch.object(plugin, "_get_default_subscribe_params", return_value={"exclude": "CAM"}),
        patch.object(plugin, "_get_default_subscribe_exclude", return_value="CAM"),
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=([{"title": "观察综艺2.S01E01.1080p", "seeders": 10, "season": 1}], True)),
        patch.object(plugin, "_call_llm_sync", return_value=json.dumps({"rules": [], "sub_fields": {"apply_variety_exclude": True, "exclude": "纯享|花絮"}})),
        patch.object(plugin, "_update_subscribe_exclude", side_effect=lambda sid, val, **kw: (written_ex.__setitem__(sid, val) or True)),
    ):
        r_cust = plugin.preprovision_subscription(sub_v_custom)
    assert r_cust["variety_exclude_applied"] is True
    assert "CAM" in written_ex[921] and "纯享|花絮" in written_ex[921]

    # 手动撤回后不再重写
    plugin.save_data("sub_variety_ledger", [{"sub_id": 922, "status": "rolled_back"}])
    sub_v_rb = dict(sub_v_dec, id=922, media_id="66603")
    with (
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=1, episode_count=8, air_year=2026)]),
        patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"name": "观察综艺3", "genres": [{"id": 10764}]}),
        patch.object(plugin, "_read_custom_identifiers", return_value=([], False)),
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
        patch.object(plugin, "_get_default_subscribe_params", return_value={}),
        patch.object(plugin, "_update_subscribe_exclude") as mock_upd_rb,
    ):
        plugin.preprovision_subscription(sub_v_rb)
    mock_upd_rb.assert_not_called()

    # #5: 0 有种时严格拒绝预配 1080p / 720p / Atmos；UHD/HLG 不误计入标准 4K/HDR
    dead_only = [{"title": "Only.UHD.HLG.2026.x265-Grp", "seeders": 0}]
    upd_dead, _ = guard_rules.validate_sub_field_updates(
        {"resolution": "", "effect": ""},
        set_fields={"resolution": "1080p", "effect": "Atmos"},
        pt_items=dead_only,
        mode="preprovision",
    )
    assert upd_dead == {}
    sum_uhd = guard_rules.summarize_pt_torrents([{"title": "Only.UHD.HLG.2026.x265-Grp", "seeders": 10}])
    assert sum_uhd["seeded_4k_count"] == 0 and sum_uhd["seeded_hdr_count"] == 0

    # #6: _parse_sub_timestamp 兼容带时区后缀的常见时间戳格式（修复原 len(fmt) 截断 2 字符 bug）
    ts_cst = guard_rules._parse_sub_timestamp("2026-04-01 12:34:56 CST")
    assert ts_cst is not None and ts_cst > 0

    # #7: add_identifier_rule 在 TMDB 分季为空时安全跳过，且合并季第二篇章接受 cour_year (2026) 年份锁定
    plugin.save_data("sub_unblock_cooldowns", {})
    sub_cour = {
        "id": 930,
        "name": "葬送的芙莉莲",
        "type": "电视剧",
        "season": 1,
        "state": "R",
        "lack_episode": 5,
        "media_source": "themoviedb",
        "media_id": "209867",
        "date": "2026-01-01 00:00:00",
        "last_update": "2026-01-01 00:00:00",
    }
    cour_rule = r"Sousou\.no\.Frieren\.S02E(?=.*2026)(?=.*ADWeb) => Sousou.no.Frieren.S01E && S01E <> 2026 >> EP+28"
    s1_cour_eps = [
        guard_rules.TmdbEpisodeInfo(episode_number=28, air_date="2024-03-22"),
        guard_rules.TmdbEpisodeInfo(episode_number=29, air_date="2026-01-16"),
    ]
    written_cour: list = []
    with (
        patch.object(plugin, "_load_active_subscriptions", return_value=[sub_cour]),
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=([{"title": "Sousou.no.Frieren.S02E01.2026.2160p-ADWeb", "seeders": 20, "season": 2}], True)),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[guard_rules.TmdbSeasonInfo(season_number=1, episode_count=38, air_year=2023)]),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=s1_cour_eps),
        patch.object(plugin, "_is_variety_tmdb_cached", return_value=False),
        patch.object(plugin, "_get_tmdb_en_title_cached", return_value="Frieren"),
        patch.object(plugin, "_get_default_subscribe_params", return_value={}),
        patch.object(plugin, "_collect_regression_filenames", return_value=[]),
        patch.object(plugin, "_read_custom_identifiers", return_value=([], False)),
        patch.object(plugin, "_write_custom_identifiers", side_effect=lambda rules, **_kw: written_cour.append(list(rules))),
        patch.object(plugin, "_trigger_sub_research_bg", return_value=True),
        patch.object(
            plugin,
            "_call_llm_sync",
            return_value=json.dumps(
                {
                    "action": "add_identifier_rule",
                    "confidence": "high",
                    "proposed_rule": cour_rule,
                    "positive_samples": ["Sousou.no.Frieren.S02E01.2026.2160p-ADWeb.mkv"],
                    "trigger_research": True,
                    "reason": "合并季第二篇章需偏移28集",
                }
            ),
        ),
    ):
        r_cour = plugin.diagnose_and_unblock_subscriptions(trigger="manual")
    assert r_cour["success"] is True
    assert len(r_cour["unblocked"]) == 1
    assert written_cour and cour_rule in written_cour[0]

    # #8: 排查中途发生短路时，未排查订阅的既有 unblock_suggestions 不被清空
    plugin.save_data("sub_unblock_cooldowns", {})
    plugin.save_data("unblock_suggestions", [{"id": "keep_me", "sub_id": 942, "title": "未排查订阅", "summary": "保留"}])
    s_err1 = dict(sub_cour, id=940, name="错1")
    s_err2 = dict(sub_cour, id=941, name="错2")
    s_keep = dict(sub_cour, id=942, name="未排查订阅")
    with (
        patch.object(plugin, "_load_active_subscriptions", return_value=[s_err1, s_err2, s_keep]),
        patch.object(plugin, "_probe_pt_torrents_cached", return_value=([{"title": "a.1080p", "seeders": 5, "season": 1}], True)),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[]),
        patch.object(plugin, "_get_tmdb_episodes_cached", return_value=[]),
        patch.object(plugin, "_is_variety_tmdb_cached", return_value=False),
        patch.object(plugin, "_get_default_subscribe_params", return_value={}),
        patch.object(plugin, "_call_llm_sync", side_effect=RuntimeError("boom")),
    ):
        plugin.diagnose_and_unblock_subscriptions(trigger="manual")
    kept_sugs = plugin.get_data("unblock_suggestions") or []
    assert any(x.get("id") == "keep_me" for x in kept_sugs)

    # #9: _record_sub_field_ledger 将同订阅同字段旧记录标为 superseded（详情页显示「已覆盖」且不再展示冲突还原按钮）
    plugin.save_data("sub_field_ledger", [])
    eid1 = plugin._record_sub_field_ledger(
        sub_id=950, title="覆盖测试", media_type="movie", season=None, tmdb_id=1,
        source="preprovision", previous_fields={"resolution": ""}, applied_fields={"resolution": "4K|2160p|x2160"},
    )
    eid2 = plugin._record_sub_field_ledger(
        sub_id=950, title="覆盖测试", media_type="movie", season=None, tmdb_id=1,
        source="auto_unblock", previous_fields={"resolution": "4K|2160p|x2160"}, applied_fields={"resolution": ""},
    )
    ledger_950 = plugin.get_data("sub_field_ledger") or []
    st_by_id = {x["id"]: x["status"] for x in ledger_950}
    assert st_by_id[eid2] == "applied"
    assert st_by_id[eid1] == "superseded"
    page_txt = json.dumps(plugin.get_page(), ensure_ascii=False)
    assert "已覆盖" in page_txt


def test_v260_rename_alignment_and_duplicate_folder_guard(tmp_path):
    """v2.6.0: 同 TMDB 改名目录防分裂对齐（TransferRename）+ 实时分裂监控（TransferComplete）+ Emby/历史重复目录巡检与 UI/忽略闭环。"""
    # 1) 纯规则：extract_media_root_folder / extract_render_target_folder_context
    assert guard_rules.extract_media_root_folder(
        "/media/tv/us/哈利·波特 (2026)/Season 1/哈利·波特 - S01E01 - 第1集.mkv",
        media_type="tv",
    ) == ("/media/tv/us", "哈利·波特 (2026)")
    assert guard_rules.extract_media_root_folder(
        "/media/tv/us/某单季剧 (2026)/某单季剧 - S01E01.mkv",
        media_type="tv",
    ) == ("/media/tv/us", "某单季剧 (2026)")
    assert guard_rules.extract_media_root_folder(
        "/media/movies/drama/还有明天 (2023)/还有明天 (2023) - 2160p.mkv",
        media_type="movie",
    ) == ("/media/movies/drama", "还有明天 (2023)")
    # 泛型目录不应误认成作品根目录
    assert guard_rules.extract_media_root_folder("/media/tv/Season 1/S01E01.mkv", media_type="tv") is None

    ctx_tv = guard_rules.extract_render_target_folder_context(
        "/media/tv",
        "us/哈利波特 (2026)/Season 1/哈利波特 - S01E03 - 第3集.mkv",
        media_type="tv",
        current_title="哈利波特",
        current_title_year="哈利波特 (2026)",
    )
    assert ctx_tv == ("/media/tv/us", 1, "哈利波特 (2026)")

    # 拒绝路径穿越与不匹配的目录名
    assert (
        guard_rules.extract_render_target_folder_context(
            "/media/tv",
            "../哈利波特 (2026)/Season 1/哈利波特 - S01E03.mkv",
            media_type="tv",
            current_title="哈利波特",
            current_title_year="哈利波特 (2026)",
        )
        is None
    )
    assert (
        guard_rules.extract_render_target_folder_context(
            "/media/tv",
            "us/其他剧集 (2026)/Season 1/哈利波特 - S01E03.mkv",
            media_type="tv",
            current_title="哈利波特",
            current_title_year="哈利波特 (2026)",
        )
        is None
    )

    # 2) choose_canonical_folder_from_history：仅限同父目录、跳过明确已删旧目录、按存活/文件数/时间选主目录
    history_rows = [
        {
            "status": True,
            "type": "电视剧",
            "media_source": "themoviedb",
            "media_id": "224377",
            "dest": "/media/tv/us/哈利·波特 (2026)/Season 1/哈利·波特 - S01E01.mkv",
            "date": "2026-12-20 10:00:00",
        },
        {
            "status": True,
            "type": "电视剧",
            "media_source": "themoviedb",
            "media_id": "224377",
            "dest": "/media/tv/us/哈利·波特 (2026)/Season 1/哈利·波特 - S01E02.mkv",
            "date": "2026-12-21 10:00:00",
        },
        {
            "status": True,
            "type": "电视剧",
            "media_source": "themoviedb",
            "media_id": "224377",
            "dest": "/media/tv/other_parent/别处目录 (2026)/Season 1/别处目录 - S01E01.mkv",
            "date": "2026-12-25 10:00:00",
        },
    ]
    assert (
        guard_rules.choose_canonical_folder_from_history(
            history_rows,
            media_type="tv",
            tmdb_id=224377,
            target_parent_dir="/media/tv/us",
        )
        == "哈利·波特 (2026)"
    )
    # 若旧目录已被手动删除（checker 返回 False），绝不复活
    assert (
        guard_rules.choose_canonical_folder_from_history(
            history_rows,
            media_type="tv",
            tmdb_id=224377,
            target_parent_dir="/media/tv/us",
            existing_folder_checker=lambda _st, _full, _name, _dt: False,
        )
        is None
    )

    # 3) align_rendered_transfer_path：同步对齐目录名 + 文件名前缀，拒绝跨年份/非法字符
    aligned = guard_rules.align_rendered_transfer_path(
        "us/哈利波特 (2026)/Season 1/哈利波特 - S01E03 - 第3集.mkv",
        folder_idx=1,
        current_title="哈利波特",
        canonical_folder="哈利·波特 (2026)",
    )
    assert aligned == "us/哈利·波特 (2026)/Season 1/哈利·波特 - S01E03 - 第3集.mkv"
    # 跨年份拒绝合并
    assert (
        guard_rules.align_rendered_transfer_path(
            "us/哈利波特 (2026)/Season 1/哈利波特 - S01E03.mkv",
            folder_idx=1,
            current_title="哈利波特",
            canonical_folder="哈利·波特 (2001)",
        )
        is None
    )
    # 非法路径拒绝
    assert (
        guard_rules.align_rendered_transfer_path(
            "us/哈利波特 (2026)/Season 1/哈利波特 - S01E03.mkv",
            folder_idx=1,
            current_title="哈利波特",
            canonical_folder="../evil",
        )
        is None
    )

    # 4) EmbyGuardClient.audit_duplicate_tmdb_items：检出同 TMDB 多目录剧集与电影，忽略同目录多版本电影堆叠
    emby_client = strm_sync.EmbyGuardClient("http://emby.local:8096", "secret-token")

    def _fake_emby_get(path, params=None):
        inc = (params or {}).get("IncludeItemTypes")
        if inc == "Series":
            return {
                "TotalRecordCount": 3,
                "Items": [
                    {
                        "Id": "s1",
                        "Name": "哈利波特",
                        "ProviderIds": {"Tmdb": "224377"},
                        "ProductionYear": 2026,
                        "Path": "/media/tv/us/哈利波特 (2026)",
                        "RecursiveItemCount": 4,
                    },
                    {
                        "Id": "s2",
                        "Name": "哈利·波特",
                        "ProviderIds": {"Tmdb": "224377"},
                        "ProductionYear": 2026,
                        "Path": "/media/tv/us/哈利·波特 (2026)",
                        "RecursiveItemCount": 2,
                    },
                    {
                        "Id": "s3",
                        "Name": "单目录好剧",
                        "ProviderIds": {"Tmdb": "10001"},
                        "ProductionYear": 2026,
                        "Path": "/media/tv/us/单目录好剧 (2026)",
                        "RecursiveItemCount": 8,
                    },
                ],
            }
        return {
            "TotalRecordCount": 4,
            "Items": [
                # 同目录多版本电影（应合并为 1 个目录，绝不误报）
                {
                    "Id": "m1",
                    "Name": "沙丘",
                    "ProviderIds": {"Tmdb": "438631"},
                    "ProductionYear": 2021,
                    "Path": "/media/movies/scifi/沙丘 (2021)/沙丘 (2021) - 2160p.mkv",
                },
                {
                    "Id": "m2",
                    "Name": "沙丘",
                    "ProviderIds": {"Tmdb": "438631"},
                    "ProductionYear": 2021,
                    "Path": "/media/movies/scifi/沙丘 (2021)/沙丘 (2021) - 1080p.mkv",
                },
                # 真正分裂到两个目录的同 TMDB 电影
                {
                    "Id": "m3",
                    "Name": "译名甲",
                    "ProviderIds": {"Tmdb": "99001"},
                    "ProductionYear": 2025,
                    "Path": "/media/movies/drama/译名甲 (2025)/译名甲 (2025).mkv",
                },
                {
                    "Id": "m4",
                    "Name": "译名乙",
                    "ProviderIds": {"Tmdb": "99001"},
                    "ProductionYear": 2025,
                    "Path": "/media/movies/drama/译名乙 (2025)/译名乙 (2025).mkv",
                },
            ],
        }

    with patch.object(emby_client, "_get_json", side_effect=_fake_emby_get):
        dup_list, folder_idx, interrupted = emby_client.audit_duplicate_tmdb_items()
    assert interrupted is False
    dup_ids = {d["id"] for d in dup_list}
    assert dup_ids == {"dupf:tv:224377", "dupf:movie:99001"}
    assert "dupf:movie:438631" not in dup_ids
    assert set(folder_idx[("tv", 224377)]) == {"哈利波特 (2026)", "哈利·波特 (2026)"}
    assert folder_idx[("movie", 438631)] == ["沙丘 (2021)"]

    # 5) 插件集成：handle_transfer_rename（源头防分裂对齐 + 跳过预览 + 不覆盖上游 + 不复活已删旧目录）
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin(
        {
            "enabled": True,
            "enable_rename_align": True,
            "enable_duplicate_folder_guard": True,
            "enable_strm_sync": False,
            "notify": True,
        }
    )

    # 5a) 命中历史已有目录（且 Emby 存活索引包含该目录）-> 改写 updated_str 并对齐文件名前缀
    with plugin._rename_cache_lock:
        plugin._emby_folder_index = {("tv", 224377): ["哈利·波特 (2026)"]}
        plugin._emby_folder_index_ts = time.monotonic()
        plugin._emby_folder_index_wall_ts = time.time()

    ev_rename = SimpleNamespace(
        template_string="{{title_year}}/Season {{season}}/{{title}} - {{season_episode}}.{{fileExt}}",
        rename_dict={"tmdbid": 224377, "type": "电视剧", "title": "哈利波特", "title_year": "哈利波特 (2026)"},
        path=Path("/media/tv"),
        render_str="us/哈利波特 (2026)/Season 1/哈利波特 - S01E03 - 第3集.mkv",
        source_path=Path("/downloads/HP.S01E03.mkv"),
        source_item=SimpleNamespace(path="/downloads/HP.S01E03.mkv"),
        updated=False,
        updated_str="",
        source="",
    )
    recorded_aligns = []
    with (
        patch.object(plugin, "_load_show_transfer_rows_fast", return_value=history_rows),
        patch.object(plugin, "_submit_bg_task", side_effect=lambda _key, fn, *a, **kw: (fn(*a, **kw) or True)),
    ):
        plugin.handle_transfer_rename(FakeEvent(ev_rename))
    assert ev_rename.updated is True
    assert ev_rename.updated_str == "us/哈利·波特 (2026)/Season 1/哈利·波特 - S01E03 - 第3集.mkv"
    assert ev_rename.source == plugin.__class__.__name__
    recorded_aligns = plugin.get_data("recent_rename_aligns") or []
    assert len(recorded_aligns) == 1
    assert recorded_aligns[0]["rendered_folder"] == "哈利波特 (2026)"
    assert recorded_aligns[0]["aligned_folder"] == "哈利·波特 (2026)"

    # 5b) 重命名测试预览（source_path 与 source_item 均为空）-> 不干预
    ev_preview = SimpleNamespace(
        rename_dict={"tmdbid": 224377, "type": "电视剧", "title": "哈利波特", "title_year": "哈利波特 (2026)"},
        path=Path("/media/tv"),
        render_str="us/哈利波特 (2026)/Season 1/哈利波特 - S01E03.mkv",
        source_path=None,
        source_item=None,
        updated=False,
        updated_str="",
        source="",
    )
    plugin.handle_transfer_rename(FakeEvent(ev_preview))
    assert ev_preview.updated is False

    # 5c) 上游插件已改写（updated=True）-> 尊重上游不覆写
    ev_upstream = SimpleNamespace(
        rename_dict={"tmdbid": 224377, "type": "电视剧", "title": "哈利波特", "title_year": "哈利波特 (2026)"},
        path=Path("/media/tv"),
        render_str="us/哈利波特 (2026)/Season 1/哈利波特 - S01E03.mkv",
        source_path=Path("/downloads/HP.S01E03.mkv"),
        source_item=None,
        updated=True,
        updated_str="us/Custom (2026)/Season 1/Custom - S01E03.mkv",
        source="OtherPlugin",
    )
    plugin.handle_transfer_rename(FakeEvent(ev_upstream))
    assert ev_upstream.updated_str == "us/Custom (2026)/Season 1/Custom - S01E03.mkv"

    # 5d) Emby 索引已更新且旧目录「哈利·波特 (2026)」已删，只剩新目录 -> 绝不复活旧目录
    with plugin._rename_cache_lock:
        plugin._canonical_folder_cache.clear()
        plugin._emby_folder_index = {("tv", 224377): ["哈利波特 (2026)"]}
        plugin._emby_folder_index_ts = time.monotonic()
        plugin._emby_folder_index_wall_ts = time.time()
    ev_after_cleanup = SimpleNamespace(
        rename_dict={"tmdbid": 224377, "type": "电视剧", "title": "哈利波特", "title_year": "哈利波特 (2026)"},
        path=Path("/media/tv"),
        render_str="us/哈利波特 (2026)/Season 1/哈利波特 - S01E04.mkv",
        source_path=Path("/downloads/HP.S01E04.mkv"),
        source_item=None,
        updated=False,
        updated_str="",
        source="",
    )
    with patch.object(plugin, "_load_show_transfer_rows_fast", return_value=history_rows):
        plugin.handle_transfer_rename(FakeEvent(ev_after_cleanup))
    assert ev_after_cleanup.updated is False

    # 6) TransferComplete 实时监测：清缓存 + 检出同 TMDB 多目录分裂 -> 立即写告警、发通知、24h 去重
    split_rows = history_rows + [
        {
            "status": True,
            "type": "电视剧",
            "media_source": "themoviedb",
            "media_id": "224377",
            "dest": "/media/tv/us/哈利波特 (2026)/Season 1/哈利波特 - S01E03.mkv",
            "dest_storage": "u115",
            "date": "2026-12-30 09:00:00",
        }
    ]
    for r in split_rows:
        r.setdefault("dest_storage", "u115")

    with plugin._rename_cache_lock:
        plugin._canonical_folder_cache[("tv", 224377, "/media/tv/us")] = (time.monotonic(), "哈利·波特 (2026)")
        plugin._emby_folder_index = {("tv", 224377): ["哈利·波特 (2026)", "哈利波特 (2026)"]}
        plugin._emby_folder_index_ts = time.monotonic()
        plugin._emby_folder_index_wall_ts = time.time()

    ev_complete = SimpleNamespace(
        mediainfo=SimpleNamespace(tmdb_id=224377, media_source="themoviedb", media_id="224377", type="电视剧", title="哈利波特"),
        transferinfo=SimpleNamespace(
            target_item=SimpleNamespace(
                path="/media/tv/us/哈利波特 (2026)/Season 1/哈利波特 - S01E03.mkv",
                storage="u115",
            ),
            file_list_new=[],
        ),
    )
    plugin.sent_messages.clear()
    with (
        patch.object(plugin, "_load_show_transfer_rows_fast", return_value=split_rows),
        patch.object(plugin, "_submit_bg_task", side_effect=lambda _key, fn, *a, **kw: (fn(*a, **kw) or True)),
    ):
        plugin.handle_transfer_complete(FakeEvent(ev_complete))
        # 第二次同剧入库在去重窗口内不重复推送通知
        plugin.handle_transfer_complete(FakeEvent(ev_complete))

    with plugin._rename_cache_lock:
        assert ("tv", 224377, "/media/tv/us") not in plugin._canonical_folder_cache
    last_audit = plugin.get_data("last_audit") or {}
    dup_saved = last_audit.get("duplicate_tmdb_findings") or []
    assert any(d.get("id") == "dupf:tv:224377" for d in dup_saved)
    assert len(plugin.sent_messages) == 1
    assert "目录分裂" in plugin.sent_messages[0]["title"]

    # 7) 定时巡检 run_health_audit（Emby 巡检 + Emby 异常兜底历史巡检）+ 详情页展示 + 忽略闭环
    fake_emby_audit = MagicMock()
    fake_emby_audit.audit_dv_profile5.return_value = {"total_scanned": 10, "p5_count": 0, "samples": []}
    fake_emby_audit.audit_duplicate_tmdb_items.return_value = (dup_list, folder_idx, False)
    with (
        patch.object(plugin, "_load_recent_transfer_rows", return_value=[]),
        patch.object(plugin, "_load_active_subscriptions", return_value=[]),
        patch.object(plugin, "_create_emby_client", return_value=(fake_emby_audit, "emby")),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[]),
    ):
        res_audit = plugin.run_health_audit(trigger="manual")
    assert len(res_audit["audit"]["duplicate_tmdb_findings"]) == 2

    page_json = json.dumps(plugin.get_page(), ensure_ascii=False)
    assert "重复目录" in page_json
    assert "目录防分裂对齐记录" in page_json
    assert "哈利·波特 (2026)" in page_json
    # 校验页面未使用非语义 Material 调色板名称
    for bad_color in ('"teal"', '"deep-orange"', '"indigo"', '"amber"', '"blue-grey"', '"green"'):
        assert bad_color not in page_json

    # 忽略重复目录告警后，从 last_audit 中移除
    dismiss_res = plugin.api_dismiss_finding({"finding_id": "dupf:tv:224377"})
    assert set(dismiss_res.keys()) == {"success", "message", "data"}
    assert dismiss_res["success"] is True
    rem_dups = (plugin.get_data("last_audit") or {}).get("duplicate_tmdb_findings") or []
    assert all(d.get("id") != "dupf:tv:224377" for d in rem_dups)

    # Emby 异常时平滑降级为历史入库记录检出，不中断巡检
    fake_emby_err = MagicMock()
    fake_emby_err.audit_dv_profile5.side_effect = RuntimeError("emby offline")
    fake_emby_err.audit_duplicate_tmdb_items.side_effect = RuntimeError("emby offline")
    with (
        patch.object(plugin, "_load_recent_transfer_rows", return_value=split_rows),
        patch.object(plugin, "_load_active_subscriptions", return_value=[]),
        patch.object(plugin, "_create_emby_client", return_value=(fake_emby_err, "emby")),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[]),
    ):
        res_fb = plugin.run_health_audit(trigger="manual")
    # dupf:tv:224377 已被用户忽略，降级巡检也会遵守 dismissed_findings
    assert len(res_fb["audit"]["duplicate_tmdb_findings"]) == 0
    plugin.save_data("dismissed_findings", [])
    with (
        patch.object(plugin, "_load_recent_transfer_rows", return_value=split_rows),
        patch.object(plugin, "_load_active_subscriptions", return_value=[]),
        patch.object(plugin, "_create_emby_client", return_value=(fake_emby_err, "emby")),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[]),
    ):
        res_fb2 = plugin.run_health_audit(trigger="manual")
    assert len(res_fb2["audit"]["duplicate_tmdb_findings"]) == 1


def test_v260_cold_audit_regressions(tmp_path):
    """v2.6.0 独立冷审计回归测试：防已删复活、多媒体库不误报、蓝光目录/SPs、预热冷却、中断保护、作用域收窄、省略号片名。"""
    # Medium-4 & Low-1: 蓝光目录、SPs 季目录、含省略号与单字片名
    assert guard_rules.extract_media_root_folder(
        "/media/movies/华语电影/还有明天 (2023)",
        media_type="movie",
    ) == ("/media/movies/华语电影", "还有明天 (2023)")
    assert guard_rules.extract_media_root_folder(
        "/media/movies/华语电影/还有明天 (2023)/BDMV",
        media_type="movie",
    ) == ("/media/movies/华语电影", "还有明天 (2023)")
    assert guard_rules.extract_media_root_folder(
        "/media/tv/us/某剧 (2026)/SPs/某剧 - S00E01.mkv",
        media_type="tv",
    ) == ("/media/tv/us", "某剧 (2026)")
    assert guard_rules.extract_render_target_folder_context(
        "/media/tv",
        "us/某剧 (2026)/SPs/某剧 - S00E01.mkv",
        media_type="tv",
        current_title="某剧",
        current_title_year="某剧 (2026)",
    ) == ("/media/tv/us", 1, "某剧 (2026)")
    assert (
        guard_rules.align_rendered_transfer_path(
            "us/Hollywood (2019)/Hollywood (2019).mkv",
            folder_idx=1,
            current_title="Hollywood",
            canonical_folder="Once Upon a Time... in Hollywood (2019)",
        )
        == "us/Once Upon a Time... in Hollywood (2019)/Once Upon a Time... in Hollywood (2019).mkv"
    )
    assert (
        guard_rules.align_rendered_transfer_path(
            "cn/影子/影子.mkv",
            folder_idx=1,
            current_title="影子",
            canonical_folder="影",
        )
        == "cn/影/影.mkv"
    )
    assert (
        guard_rules.align_rendered_transfer_path(
            "cn/影子/影子.mkv",
            folder_idx=1,
            current_title="影子",
            canonical_folder="bad\nname",
        )
        is None
    )

    # High-2 & Medium-2 & Low-2: Emby 多媒体库刻意分存不误报、蓝光目录电影、大小写 ProviderIds、ChildCount 不冒充集数、stop_event 中断标记
    emby_client = strm_sync.EmbyGuardClient("http://emby.local:8096", "secret")

    def _fake_multi_lib(_path, params=None):
        inc = (params or {}).get("IncludeItemTypes")
        if inc == "Series":
            return {
                "TotalRecordCount": 2,
                "Items": [
                    {
                        "Id": "s1",
                        "Name": "无集数剧",
                        "ProviderIds": {"TMDB": "30001"},
                        "Path": "/media/tv/us/无集数剧 (2026)",
                        "ChildCount": 2,
                    },
                    {
                        "Id": "s2",
                        "Name": "无集数剧改名",
                        "ProviderIds": {"TMDB": "30001"},
                        "Path": "/media/tv/us/无集数剧·改名 (2026)",
                        "ChildCount": 1,
                    },
                ],
            }
        return {
            "TotalRecordCount": 4,
            "Items": [
                # 刻意分存在 4K 与 1080p 两个不同父目录 -> 绝不误报
                {
                    "Id": "m1",
                    "Name": "盗梦空间",
                    "ProviderIds": {"Tmdb": "27205"},
                    "Path": "/media/4k/movies/盗梦空间 (2010)/盗梦空间 (2010) - 2160p.mkv",
                },
                {
                    "Id": "m2",
                    "Name": "盗梦空间",
                    "ProviderIds": {"Tmdb": "27205"},
                    "Path": "/media/1080p/movies/盗梦空间 (2010)/盗梦空间 (2010) - 1080p.mkv",
                },
                # 蓝光目录型电影 -> 保留电影根目录而非父分类「华语电影」
                {
                    "Id": "m3",
                    "Name": "还有明天",
                    "ProviderIds": {"tmdb": "80001"},
                    "Path": "/media/movies/华语电影/还有明天 (2023)",
                    "IsFolder": True,
                },
                {
                    "Id": "m4",
                    "Name": "蓝光目录2",
                    "ProviderIds": {"tmdb": "80002"},
                    "Path": "/media/movies/华语电影/另一部 (2023)/BDMV",
                    "IsFolder": False,
                },
            ],
        }

    with patch.object(emby_client, "_get_json", side_effect=_fake_multi_lib):
        dups, fidx, interrupted = emby_client.audit_duplicate_tmdb_items()
    assert interrupted is False
    assert {d["id"] for d in dups} == {"dupf:tv:30001"}
    # ChildCount 不应被拼成 "(2集)"
    assert "集)" not in dups[0]["summary"]
    assert fidx[("movie", 80001)] == ["还有明天 (2023)"]
    assert fidx[("movie", 80002)] == ["另一部 (2023)"]

    stop_ev = threading.Event()
    stop_ev.set()
    with patch.object(emby_client, "_get_json", side_effect=_fake_multi_lib):
        _d2, _f2, intr2 = emby_client.audit_duplicate_tmdb_items(stop_event=stop_ev)
    assert intr2 is True

    # High-1: (a) 整部云盘剧从 Emby 删除后（索引中无该 key，且历史入库早于扫描 10 分钟以上）-> 绝不复活
    #         (b) 本地已删目录即使 6h Emby 缓存仍保留 -> 本地 os.path.isdir 优先真值，绝不复活
    #         (c) 云盘目录即使同路径父目录碰巧在本地存在 -> 绝不调用本地 os.path.isdir 误杀
    _mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_rename_align": True, "enable_duplicate_folder_guard": True, "notify": False})

    # (a) 整部云盘剧已删除
    with plugin._rename_cache_lock:
        plugin._emby_folder_index = {("tv", 99999): ["别的剧 (2026)"]}
        plugin._emby_folder_index_ts = time.monotonic()
        plugin._emby_folder_index_wall_ts = time.time()
    checker_del = plugin._make_folder_existence_checker("tv", 224377)
    assert checker_del("u115", "/media/tv/us/哈利·波特 (2026)", "哈利·波特 (2026)", "2020-01-01 00:00:00") is False
    # 刚入库晚于扫描时间的新目录返回 None（未扫描入 Emby，不误判已删）
    future_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() + 300))
    assert checker_del("u115", "/media/tv/us/新剧 (2026)", "新剧 (2026)", future_str) is None

    # (b) 本地目录已删，但 6h Emby 缓存里还在 -> local 真值优先返回 False
    local_parent = tmp_path / "tv_us"
    local_parent.mkdir()
    deleted_local_dir = local_parent / "旧目录 (2026)"
    with plugin._rename_cache_lock:
        plugin._emby_folder_index = {("tv", 55555): ["旧目录 (2026)"]}
        plugin._emby_folder_index_ts = time.monotonic()
        plugin._emby_folder_index_wall_ts = time.time()
    checker_local = plugin._make_folder_existence_checker("tv", 55555)
    assert checker_local("local", str(deleted_local_dir), "旧目录 (2026)", "2020-01-01 00:00:00") is False

    # (c) 云盘路径与本地空父目录碰巧同名，且无 Emby 缓存 -> 绝不调用 os.path.isdir 误判为已删
    with plugin._rename_cache_lock:
        plugin._emby_folder_index = {}
        plugin._emby_folder_index_ts = 0.0
        plugin._emby_folder_index_wall_ts = 0.0
    checker_cloud = plugin._make_folder_existence_checker("tv", 55555)
    assert checker_cloud("u115", str(deleted_local_dir), "旧目录 (2026)", "2020-01-01 00:00:00") is None

    # High-3: Emby 离线预热失败后进入冷却退避，不再每次 TransferRename 风暴重试；空库成功扫描也写 ts
    warmup_calls = {"n": 0}
    fake_offline = MagicMock()
    fake_offline.audit_duplicate_tmdb_items.side_effect = RuntimeError("no emby")

    def _submit_sync(_key, fn, *a, **kw):
        warmup_calls["n"] += 1
        fn(*a, **kw)
        return True

    cfg = plugin._snapshot_config()
    with (
        patch.object(plugin, "_create_emby_client", return_value=(fake_offline, "emby")),
        patch.object(plugin, "_submit_bg_task", side_effect=_submit_sync),
    ):
        plugin._refresh_emby_folder_index_bg(cfg)
        plugin._refresh_emby_folder_index_bg(cfg)
    assert warmup_calls["n"] == 1

    # 空库成功扫描后设置 _emby_folder_index_ts
    with plugin._rename_cache_lock:
        plugin._emby_folder_index_next_retry_ts = 0.0
    fake_empty = MagicMock()
    fake_empty.audit_duplicate_tmdb_items.return_value = ([], {}, False)
    with (
        patch.object(plugin, "_create_emby_client", return_value=(fake_empty, "emby")),
        patch.object(plugin, "_submit_bg_task", side_effect=_submit_sync),
    ):
        plugin._refresh_emby_folder_index_bg(cfg)
    with plugin._rename_cache_lock:
        assert plugin._emby_folder_index_ts > 0.0
        assert plugin._emby_folder_index_wall_ts > 0.0

    # Medium-5: init_plugin 重载清空目录缓存与 Emby 索引
    with plugin._rename_cache_lock:
        plugin._canonical_folder_cache[("tv", 1, "/a")] = (time.monotonic() + 300, "X")
    plugin.init_plugin({"enabled": True, "enable_rename_align": True, "enable_duplicate_folder_guard": True, "notify": False})
    with plugin._rename_cache_lock:
        assert plugin._canonical_folder_cache == {}
        assert plugin._emby_folder_index == {}
        assert plugin._emby_folder_index_ts == 0.0

    # Medium-3: _check_transfer_folder_split_bg 严格限定同一存储 + 同一父目录，不把别处分裂错归到当前目录
    cross_storage_rows = [
        {
            "status": True,
            "type": "电视剧",
            "tmdb_id": 77777,
            "dest": "/media/tv/us/剧A (2026)/Season 1/剧A - S01E01.mkv",
            "dest_storage": "local",
            "date": "2026-12-20 10:00:00",
        },
        {
            "status": True,
            "type": "电视剧",
            "tmdb_id": 77777,
            "dest": "/media/tv/us/剧B (2026)/Season 1/剧B - S01E02.mkv",
            "dest_storage": "local",
            "date": "2026-12-21 10:00:00",
        },
    ]
    with (
        patch.object(plugin, "_load_show_transfer_rows_fast", return_value=cross_storage_rows),
        patch.object(plugin, "_submit_bg_task", side_effect=lambda _k, fn, *a, **kw: (fn(*a, **kw) or True)),
    ):
        plugin._check_transfer_folder_split_bg(
            tmdb_id=77777,
            media_type="tv",
            dest_path="/media/tv/us/剧C (2026)/Season 1/剧C - S01E01.mkv",
            dest_storage="u115",
            title="剧C",
            cfg=plugin._snapshot_config(),
        )
    assert (plugin.get_data("last_audit") or {}).get("duplicate_tmdb_findings") in (None, [])

    # Medium-2: run_health_audit 遇到 Emby 中断时不覆盖既有 _emby_folder_index，并保留既有 duplicate_tmdb_findings
    plugin.save_data("last_audit", {"duplicate_tmdb_findings": [{"id": "dupf:tv:88", "title": "旧告警", "summary": "保留"}]})
    with plugin._rename_cache_lock:
        plugin._emby_folder_index = {("tv", 1): ["保留目录 (2026)"]}
        plugin._emby_folder_index_ts = time.monotonic()
    fake_intr = MagicMock()
    fake_intr.audit_dv_profile5.return_value = {"total_scanned": 0, "p5_count": 0, "samples": []}
    fake_intr.audit_duplicate_tmdb_items.return_value = ([{"id": "dupf:tv:9", "title": "截断", "summary": "x"}], {}, True)
    with (
        patch.object(plugin, "_load_recent_transfer_rows", return_value=[]),
        patch.object(plugin, "_load_active_subscriptions", return_value=[]),
        patch.object(plugin, "_create_emby_client", return_value=(fake_intr, "emby")),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[]),
    ):
        res_intr = plugin.run_health_audit(trigger="manual")
    assert [x["id"] for x in res_intr["audit"]["duplicate_tmdb_findings"]] == ["dupf:tv:88"]
    with plugin._rename_cache_lock:
        assert plugin._emby_folder_index == {("tv", 1): ["保留目录 (2026)"]}

    # Medium-1: _load_show_transfer_rows_fast 优先走官方 SDK list_transfer_history 且在筛选条件中传入 media_types
    sdk_calls = []

    class _FakeMediaSource(Enum):
        TMDB = "themoviedb"

    class _FakeMediaType(Enum):
        MOVIE = "电影"
        TV = "电视剧"

    class _FakeFilter:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

    class _FakePageReq:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

    def _fake_list_th(filt, page):
        sdk_calls.append((filt.kwargs, page.kwargs))
        return SimpleNamespace(
            items=[
                SimpleNamespace(
                    id=1,
                    status=True,
                    type="电影",
                    title="盗梦空间",
                    year="2010",
                    media_source="themoviedb",
                    media_id="27205",
                    tmdbid=27205,
                    seasons="",
                    episodes="",
                    src="/dl/a.mkv",
                    src_storage="local",
                    dest="/media/movies/科幻/盗梦空间 (2010)/盗梦空间 (2010).mkv",
                    dest_storage="u115",
                    date="2026-12-20 10:00:00",
                    dest_fileitem={"type": "file"},
                )
            ]
        )

    fake_types_mod = types.ModuleType("app.schemas.types")
    fake_types_mod.MediaSource = _FakeMediaSource
    fake_types_mod.MediaType = _FakeMediaType
    fake_queries_mod = types.ModuleType("app.sdk.queries")
    fake_queries_mod.MAX_QUERY_PAGE_SIZE = 100
    fake_queries_mod.QueryPageRequest = _FakePageReq
    fake_queries_mod.TransferHistoryFilter = _FakeFilter
    fake_queries_mod.list_transfer_history = _fake_list_th

    with patch.dict(sys.modules, {"app.schemas.types": fake_types_mod, "app.sdk.queries": fake_queries_mod}):
        fast_rows = plugin._load_show_transfer_rows_fast(27205, "movie", limit=120)
    assert len(fast_rows) == 1
    assert fast_rows[0]["dest_is_dir"] is False
    assert sdk_calls[0][0]["media_id"] == "27205"
    assert sdk_calls[0][0]["media_types"] == (_FakeMediaType.MOVIE,)
    assert sdk_calls[0][1]["count"] == 100


def test_v261_form_and_page_layout_refactor():
    """v2.6.1: 验证配置页分层与折叠面板（全量 32 键无遗漏/无模型键碰撞）以及详情页首屏精简与归档折叠。"""
    _mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "notify": True})

    allowed_colors = {"primary", "secondary", "success", "info", "warning", "error"}

    def _walk_nodes(node):
        if isinstance(node, dict):
            yield node
            for v in node.values():
                yield from _walk_nodes(v)
        elif isinstance(node, list):
            for x in node:
                yield from _walk_nodes(x)

    # 1) 配置页 get_form() 校验：32 个配置键全部唯一绑定、折叠面板 value 不与 defaults 键碰撞、仅用语义色
    form, defaults = plugin.get_form()
    bound_models = []
    panel_values = []
    for n in _walk_nodes(form):
        props = n.get("props") if isinstance(n.get("props"), dict) else {}
        if "model" in props:
            bound_models.append(props["model"])
        if "color" in props:
            assert props["color"] in allowed_colors, f"配置页发现非语义色: {props['color']}"
        if n.get("component") == "VExpansionPanel":
            val = props.get("value")
            panel_values.append(val)
            assert val not in defaults, f"面板 value 与 FormRender model 键冲突: {val}"
        # 检查非 model 的普通字符串 props 均不会与 defaults 键意外碰撞（FormRender.vue line 79 契约）
        for pk, pv in props.items():
            if pk != "model" and isinstance(pv, str):
                assert pv not in defaults, f"属性 {pk}={pv!r} 与 defaults 键重名，会被 FormRender 误绑定"

    assert len(bound_models) == len(set(bound_models)), "存在重复绑定的表单 model 键"
    assert set(bound_models) == set(defaults.keys()), f"表单与默认配置键不一致: diff={set(bound_models) ^ set(defaults.keys())}"
    assert panel_values == ["sec_llm", "sec_retry", "sec_strm"]

    # 2) 详情页 get_page() 校验：待处理项留在首屏顶层，历史/规则/流水/P5 全部收纳进默认折叠面板
    plugin.save_data(
        "intercepted_transfers",
        [
            {"id": "tr_open", "time": "2026-12-30 08:00:00", "kind": "transfer_guard", "title": "待核剧集", "status": "blocked", "reason": "错季"},
            {"id": "tr_done", "time": "2026-12-30 07:00:00", "kind": "overwrite_guard", "title": "已保护剧集", "status": "protected", "reason": "拒绝降级"},
        ],
    )
    plugin.save_data(
        "intercepted_downloads",
        [
            {"id": "dl_open", "time": "2026-12-30 08:10:00", "title": "待核种子", "status": "paused", "download_hash": "abc", "reason": "跨季"},
            {"id": "dl_done", "time": "2026-12-30 07:10:00", "title": "已忽略种子", "status": "ignored", "download_hash": "def", "reason": "旧记录"},
        ],
    )
    plugin.save_data("pending_rules", [{"id": "pr1", "title": "待确认剧", "rule": "A => B", "reason": "建议"}])
    plugin.save_data("sub_rule_ledger", [{"sub_id": 101, "title": "生效订阅", "season": 1, "rules": ["X => Y"], "status": "applied"}])
    plugin.save_data("rule_ledger", [{"id": "g1", "title": "全局剧", "rule": "G => H", "status": "applied"}])
    plugin.save_data(
        "sub_field_ledger",
        [{"id": "sf1", "sub_id": 102, "title": "调参剧", "season": 1, "source": "preprovision", "applied_fields": {"resolution": "4K"}, "previous_fields": {"resolution": ""}, "reason": "有4K", "status": "applied"}],
    )
    plugin.save_data("sub_variety_ledger", [{"sub_id": 103, "title": "某综艺", "season": 1, "allow_plus": True, "status": "applied"}])
    plugin.save_data("learned_variety_extra_tokens", [{"token": "陪聊版", "reason": "高频", "samples": ["a"], "status": "applied"}])
    plugin.save_data("recent_rename_aligns", [{"time": "2026-12-30 08:30:00", "media_type": "tv", "rendered_folder": "A (2026)", "aligned_folder": "A·B (2026)"}])
    plugin.save_data("recent_transfer_retries", [{"time": "2026-12-30 08:20:00", "history_id": 500, "title": "重试剧", "storage": "local->u115", "status": "submitted", "attempt": 1, "note": "ok"}])
    plugin.save_data("recent_strm_refreshes", [{"time": "2026-12-30 08:25:00", "reason": "覆盖", "rel": "tv/a.strm"}])
    plugin.save_data(
        "last_audit",
        {
            "time": "2026-12-30 08:50:00",
            "duplicate_tmdb_findings": [{"id": "dupf:tv:1", "title": "重复剧", "summary": "存在 2 个目录"}],
            "dv_p5": {"p5_count": 1, "samples": [{"title": "P5样例片", "type": "Movie", "year": 2025}]},
        },
    )

    pages = plugin.get_page()
    for n in _walk_nodes(pages):
        props = n.get("props") if isinstance(n.get("props"), dict) else {}
        if "color" in props:
            assert props["color"] in allowed_colors, f"详情页发现非语义色: {props['color']}"

    # 顶层最后一个组件应为折叠归档区，顶层非折叠部分保留所有待处理项，不含已归档的流水和规则表
    exp_blocks = [c for c in pages if c.get("component") == "VExpansionPanels"]
    assert len(exp_blocks) == 1
    top_non_archive_json = json.dumps([c for c in pages if c.get("component") != "VExpansionPanels"], ensure_ascii=False)
    archive_json = json.dumps(exp_blocks[0], ensure_ascii=False)

    for must_be_top in ("重复剧", "待确认剧", "待核剧集", "待核种子", "立即巡检"):
        assert must_be_top in top_non_archive_json
    for must_be_archived in ("生效订阅", "全局剧", "调参剧", "某综艺", "陪聊版", "已保护剧集", "已忽略种子", "A·B (2026)", "重试剧", "tv/a.strm", "P5样例片"):
        assert must_be_archived not in top_non_archive_json
        assert must_be_archived in archive_json

    archive_panel_vals = [
        (p.get("props") or {}).get("value")
        for p in (exp_blocks[0].get("content") or [])
        if p.get("component") == "VExpansionPanel"
    ]
    assert archive_panel_vals == ["pg_rules", "pg_intercept_hist", "pg_runtime_logs", "pg_dv_p5"]


def test_v262_bluray_dovi_not_misclassified_as_p5_and_uhd_1080p_boundary():
    """v2.6.2: 蓝光/Remux 杜比视界（Profile 7/8.1）不再被误判为纯 P5 拦截洗版；UHD.BluRay.1080p 正确识别为 1080p。"""
    # 1) 真实蓝光 DoVi 压制/Remux（未写 HDR）-> hdr_compat，允许覆写升级 WEB-DL HDR
    for fname in (
        "Avatar.Aang.The.Last.Airbender.2026.2160p.BluRay.DoVi.x265.10bit.Atmos.TrueHD7.1-WiKi.mkv",
        "The.Godfather.1972.UHD.BluRay.2160p.x265.10bit.DoVi.4Audios.mUHD-FRDS.mkv",
        "Saw.2004.DC.2160p.UHD.BluRay.x265.10bit.DV.TrueHD.7.1.Atmos-ADE.mkv",
        "Dune.2021.2160p.REMUX.Dolby_Vision.TrueHD.Atmos-GRP.mkv",
    ):
        q = guard_rules.parse_quality_from_name(fname)
        assert q.resolution_rank == 3, fname
        assert q.dynamic_range == "hdr_compat", fname
        dec = guard_rules.evaluate_overwrite_check(
            src_path=f"/downloads/{fname}",
            existing_src_hint="/downloads/Movie.2026.2160p.WEB-DL.HDR10.H265-GRP.mkv",
        )
        assert dec.reject_overwrite is False, fname

    # 2) 父目录标注 UHD.BluRay 而子文件名仅含 DoVi -> 继承蓝光来源判为 hdr_compat
    q_parent = guard_rules.parse_quality_from_media_path(
        "/downloads/Movie.2026.2160p.UHD.BluRay.x265-FRDS/Movie.2026.DoVi.mkv"
    )
    assert q_parent.resolution_rank == 3
    assert q_parent.dynamic_range == "hdr_compat"

    # 3) 流媒体纯 WEB-DL DoVi（无 HDR）仍判为 dv_p5，且仍拒绝覆写已有 HDR 兼容版
    q_p5 = guard_rules.parse_quality_from_name(
        "Rogue.One.2016.2160p.DSNP.WEB-DL.DoVi.H265.10bit.DDP5.1.Atmos-UBWEB.mkv"
    )
    assert q_p5.resolution_rank == 3 and q_p5.dynamic_range == "dv_p5"
    dec_p5 = guard_rules.evaluate_overwrite_check(
        src_path="/downloads/Rogue.One.2016.2160p.DSNP.WEB-DL.DoVi.H265-UBWEB.mkv",
        existing_src_hint="/downloads/Rogue.One.2016.2160p.WEB-DL.HDR10.H265-GRP.mkv",
    )
    assert dec_p5.reject_overwrite is True
    assert dec_p5.reason_code == "quality_downgrade"

    # 4) UHD.BluRay.1080p 正确判为 1080p (rank=2)，不被裸 UHD 误判为 4K；且拒绝用它降级覆写 2160p
    q_uhd_1080 = guard_rules.parse_quality_from_name("Movie.2026.UHD.BluRay.1080p.x265.10bit.DoVi-FRDS.mkv")
    assert q_uhd_1080.resolution_rank == 2
    assert q_uhd_1080.dynamic_range == "hdr_compat"
    dec_down = guard_rules.evaluate_overwrite_check(
        src_path="/downloads/Movie.2026.UHD.BluRay.1080p.x265.10bit.DoVi-FRDS.mkv",
        existing_src_hint="/downloads/Movie.2026.2160p.WEB-DL.HDR10.H265-GRP.mkv",
    )
    assert dec_down.reject_overwrite is True
    assert dec_down.reason_code == "quality_downgrade"


def test_unblock_multi_canonical_resolution_and_effect_relaxation():
    """受阻松绑时模型拼出多档放宽串（如 4K|2160p|x2160|1080p|x1080 或 HDR|SDR）自动归一化为清空限制，预配与非法串仍严格拦截。"""
    pt_1080 = [
        {"title": "Black.Clover.S02E10.2026.1080p.WEB-DL.H264.AAC-GRP", "seeders": 35, "season": 2},
        {"title": "Black.Clover.S02E11.2026.1080p.WEB-DL.H265.AAC-GRP", "seeders": 28, "season": 2},
    ]
    sub_4k = {"resolution": guard_rules.CANONICAL_RESOLUTION_4K, "effect": ""}

    # 1) 松绑模式：模型返回 4K|2160p|x2160|1080p|x1080 -> 归一化为 None（清空 resolution），实测可放行 2 条有种 1080p
    upd, rej = guard_rules.validate_sub_field_updates(
        sub_4k,
        set_fields={"resolution": "4K|2160p|x2160|1080p|x1080"},
        pt_items=pt_1080,
        mode="unblock",
        target_season=2,
    )
    assert upd == {"resolution": None}
    assert rej == []

    # 2) 松绑模式：多特效放宽串 HDR|SDR -> 归一化为 None（清空 effect）
    sub_hdr = {"resolution": "", "effect": guard_rules.CANONICAL_EFFECT_HDR}
    upd_eff, rej_eff = guard_rules.validate_sub_field_updates(
        sub_hdr,
        set_fields={"effect": "HDR|SDR"},
        pt_items=pt_1080,
        mode="unblock",
        target_season=2,
    )
    assert upd_eff == {"effect": None}
    assert rej_eff == []

    # 3) 非法杂项串仍坚决拦截
    upd_bad, rej_bad = guard_rules.validate_sub_field_updates(
        sub_4k,
        set_fields={"resolution": "4K|foobar"},
        pt_items=pt_1080,
        mode="unblock",
        target_season=2,
    )
    assert upd_bad == {}
    assert any("不在标准选项中" in r for r in rej_bad)

    # 4) 预配模式仍严格拒绝非标准复合分辨率
    upd_pre, rej_pre = guard_rules.validate_sub_field_updates(
        {"resolution": "", "effect": ""},
        set_fields={"resolution": "4K|2160p|x2160|1080p|x1080"},
        pt_items=pt_1080,
        mode="preprovision",
        target_season=2,
    )
    assert upd_pre == {}
    assert any("不在标准选项中" in r for r in rej_pre)

    # 5) 提示词显式列出标准分辨率枚举与 clear_fields 放宽指引
    sys_p, _ = llm_reviewer.build_subscription_unblock_prompt(
        sub=sub_4k,
        pt_summary=guard_rules.summarize_pt_torrents(pt_1080, target_season=2),
        filter_blocks=guard_rules.evaluate_sub_filter_blocks(sub_4k, pt_1080, target_season=2),
    )
    assert "4K|2160p|x2160" in sys_p
    assert "clear_fields" in sys_p


def test_v264_recut_episode_overflow_rules_and_hooks():
    """v2.6.4: 拦截 myTVSUPER 等半集重剪版合集，同时不误伤真港剧、单集、多季合集、跨季连编、花絮与手选任务。"""
    # 1) 纯规则：康熙2 myTVSUPER（全49集 vs TMDB 30集）在选种与提交双阶段均精准拦截
    sel_hit = guard_rules.evaluate_recut_pack_selection(
        torrent_title="Kangxi Incognito Travel 1999 S02 Complete 1080p myTVSUPER WEB-DL H265 AAC 2Audios-UBWEB",
        torrent_subtitle="康熙微服私访记2/康熙微服私访记 第二部 | 全49集 | 导演: 张国立",
        meta_season=2,
        meta_end_season=None,
        meta_ep=None,
        meta_ep2=None,
        expected_episodes=30,
        is_variety=False,
    )
    assert sel_hit is not None
    assert sel_hit[0] == 49 and sel_hit[1] == 30

    # 2) 真 TVB 港剧 myTVSUPER（全26集 == TMDB 26集）放行，不误伤港剧
    assert guard_rules.evaluate_recut_pack_selection(
        torrent_title="The Queen of News 2023 S01 Complete 1080p myTVSUPER WEB-DL H265-UBWEB",
        torrent_subtitle="新闻女王 | 全26集 | 粤语中字",
        meta_season=1,
        meta_end_season=None,
        meta_ep=None,
        meta_ep2=None,
        expected_episodes=26,
        is_variety=False,
    ) is None

    # 3) 新剧单集副标题写「全40集」但 TMDB 暂仅录入 12 集 -> 单集绝不误伤
    assert guard_rules.evaluate_recut_pack_selection(
        torrent_title="New.Drama.2026.S01E01.2160p.WEB-DL.H265-GRP",
        torrent_subtitle="某新剧 | 第01集 | 全40集",
        meta_season=1,
        meta_end_season=None,
        meta_ep=1,
        meta_ep2=1,
        expected_episodes=12,
        is_variety=False,
    ) is None
    assert guard_rules.evaluate_recut_pack_selection(
        torrent_title="New.Drama.2026.2160p.WEB-DL.H265-GRP",
        torrent_subtitle="某新剧 | 更新至第05集 | 全40集",
        meta_season=1,
        meta_end_season=None,
        meta_ep=None,
        meta_ep2=None,
        expected_episodes=12,
        is_variety=False,
    ) is None

    # 4) 多季合集包（S01-S05 全150集）与跨季连续编号半季番（E25-E48 共 24 集）均放行
    assert guard_rules.evaluate_recut_pack_selection(
        torrent_title="Kangxi.Incognito.Travel.S01-S05.Complete.1080p.WEB-DL-GRP",
        torrent_subtitle="康熙微服私访记 第1-5季 全150集",
        meta_season=1,
        meta_end_season=5,
        meta_ep=None,
        meta_ep2=None,
        expected_episodes=30,
        is_variety=False,
    ) is None
    assert guard_rules.evaluate_recut_pack_selection(
        torrent_title="Anime.Show.S02.E25-E48.1080p.WEB-DL-GRP",
        torrent_subtitle="某番剧 第二季 25-48集",
        meta_season=2,
        meta_end_season=None,
        meta_ep=25,
        meta_ep2=48,
        expected_episodes=24,
        is_variety=False,
    ) is None

    # 5) ResourceSubmit 文件清单校验：标题未标全49集，靠真实 49 个视频文件精准拦截
    files_49 = [f"Kangxi/Kangxi.1999.S02E{i:02d}.1080p.myTVSUPER.mkv" for i in range(1, 50)]
    sub_hit = guard_rules.evaluate_recut_pack_submit(
        file_list=files_49,
        meta_season=2,
        meta_end_season=None,
        expected_episodes=30,
        is_variety=False,
    )
    assert sub_hit is not None
    assert sub_hit[0] == 49 and sub_hit[1] == 30

    # 6) 含 S00 / 花絮 / PV 附件的正常 30 集合集放行；多季文件清单放行；跨季连编 E25-E48 (24文件) 放行
    files_30_plus_extras = [f"Show.S02E{i:02d}.mkv" for i in range(1, 31)] + [
        "Show.S00E01.mkv",
        "Extras/SP01_making.mkv",
        "Show.花絮01.mkv",
        "Show.预告02.mkv",
        "Show.PV01.mkv",
        "Show.trailer.mp4",
    ]
    assert guard_rules.evaluate_recut_pack_submit(
        file_list=files_30_plus_extras,
        meta_season=2,
        meta_end_season=None,
        expected_episodes=30,
        is_variety=False,
    ) is None

    files_multi_season = [f"Show.S01E{i:02d}.mkv" for i in range(1, 31)] + [f"Show.S02E{i:02d}.mkv" for i in range(1, 31)]
    assert guard_rules.evaluate_recut_pack_submit(
        file_list=files_multi_season,
        meta_season=1,
        meta_end_season=None,
        expected_episodes=30,
        is_variety=False,
    ) is None

    files_cour2 = [f"Anime.S02E{i:02d}.mkv" for i in range(25, 49)]
    assert guard_rules.evaluate_recut_pack_submit(
        file_list=files_cour2,
        meta_season=2,
        meta_end_season=None,
        expected_episodes=24,
        is_variety=False,
    ) is None

    # 7) 端到端钩子验证：ResourceSelection 过滤掉 49 集重剪版，保留 30 集原版；手动来源放行
    _mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_download_guard": True, "enable_variety_guard": False, "notify": True})

    media_kangxi = SimpleNamespace(
        type="电视剧",
        tmdb_id=91066,
        title="康熙微服私访记",
        genre_ids=[18, 35],
        seasons={1: list(range(1, 31)), 2: list(range(1, 31))},
    )
    ctx_recut = SimpleNamespace(
        media_info=media_kangxi,
        meta_info=SimpleNamespace(type="电视剧", name="康熙微服私访记", begin_season=2, end_season=None, begin_episode=None, end_episode=None),
        torrent_info=SimpleNamespace(
            title="Kangxi Incognito Travel 1999 S02 Complete 1080p myTVSUPER WEB-DL H265 AAC 2Audios-UBWEB",
            description="康熙微服私访记2 | 全49集 | 国粤双语",
        ),
    )
    ctx_orig = SimpleNamespace(
        media_info=media_kangxi,
        meta_info=SimpleNamespace(type="电视剧", name="康熙微服私访记", begin_season=2, end_season=None, begin_episode=None, end_episode=None),
        torrent_info=SimpleNamespace(
            title="Kangxi wei fu si fang ji 1999 S02 WEB-DL 1080p H.265 AAC 2.0-ZmWeb",
            description="康熙微服私访记2 全30集",
        ),
    )

    ev_sel = SimpleNamespace(origin="Subscribe", contexts=[ctx_recut, ctx_orig], updated=False, updated_contexts=None, source=None)
    plugin.handle_resource_selection(FakeEvent(ev_sel))
    assert ev_sel.updated is True
    assert ev_sel.updated_contexts == [ctx_orig]

    # 手动搜索来源不拦截
    ev_sel_manual = SimpleNamespace(origin="Search", contexts=[ctx_recut], updated=False, updated_contexts=None, source=None)
    plugin.handle_resource_selection(FakeEvent(ev_sel_manual))
    assert ev_sel_manual.updated is False

    # 8) 端到端 ResourceSubmit：标题不含全49集，靠 file_list 取消提交 + 记录拦截 + 发通知；user_specified=True 放行
    ctx_recut_silent = SimpleNamespace(
        media_info=media_kangxi,
        meta_info=SimpleNamespace(type="电视剧", name="康熙微服私访记", begin_season=2, end_season=None, begin_episode=None, end_episode=None),
        torrent_info=SimpleNamespace(
            title="Kangxi.Incognito.Travel.1999.S02.Complete.1080p.myTVSUPER-UBWEB",
            description="康熙微服私访记2 国粤双语",
        ),
    )
    ev_sub = SimpleNamespace(
        context=ctx_recut_silent,
        file_list=files_49,
        user_specified=False,
        cancel=False,
        source=None,
        reason=None,
        options={},
    )
    with patch.object(plugin, "_send_notify") as mock_notify:
        plugin.handle_resource_submit(FakeEvent(ev_sub))
        assert ev_sub.cancel is True
        assert "49" in (ev_sub.reason or "") and "30" in (ev_sub.reason or "")
        mock_notify.assert_called_once()
    recs = plugin.get_data("intercepted_transfers") or []
    assert any(r.get("reason_code") == "recut_episode_overflow" for r in recs)

    ev_sub_manual = SimpleNamespace(
        context=ctx_recut_silent,
        file_list=files_49,
        user_specified=True,
        cancel=False,
        source=None,
        reason=None,
        options={},
    )
    plugin.handle_resource_submit(FakeEvent(ev_sub_manual))
    assert ev_sub_manual.cancel is False

    # 9) 冷审查全量回归验证（Findings 1~7）
    # 9a) 外层多季目录 + 内层单季目录 / 中文季目录（第一季/第二季）均识别为多季包不误杀
    nested_multi = [f"Show.S01-S03/S01/{i:02d}.mkv" for i in range(1, 31)] + [f"Show.S01-S03/S02/{i:02d}.mkv" for i in range(31, 61)]
    assert guard_rules.evaluate_recut_pack_submit(file_list=nested_multi, meta_season=1, meta_end_season=None, expected_episodes=30) is None

    cn_multi = [f"Show/第一季/E{i:02d}.mkv" for i in range(1, 31)] + [f"Show/第二季/E{i:02d}.mkv" for i in range(31, 61)]
    assert guard_rules.evaluate_recut_pack_submit(
        file_list=cn_multi,
        meta_season=1,
        meta_end_season=None,
        expected_episodes=30,
        torrent_title="Show 第1-2季 全60集",
    ) is None

    # 9b) 根级 Extras/Bonus/SPs 与嵌套 Show.S01/S00/13.mkv 均排除不计入正片
    files_root_extras = [f"Show.S01E{i:02d}.mkv" for i in range(1, 13)] + [
        "Extras/13.mkv",
        "Bonus/14.mkv",
        "Specials/15.mkv",
        "Show/SPs/16.mkv",
        "Show.S01/S00/17.mkv",
        "Show.S01/Season 0/18.mkv",
    ]
    assert guard_rules.evaluate_recut_pack_submit(file_list=files_root_extras, meta_season=1, meta_end_season=None, expected_episodes=12) is None

    # 9c) 非 S02 格式重剪文件名（含前置年份、短横线无空格、EP.01、纯点分数字）均可精准拦截
    for sample_list in (
        [f"[1999] Kangxi - {i:02d}.mkv" for i in range(1, 50)],
        [f"康熙微服私访记2-{i:02d}.mkv" for i in range(1, 50)],
        [f"Kangxi.Incognito.Travel.1999.EP.{i:02d}.myTVSUPER.mkv" for i in range(1, 50)],
        [f"Kangxi.1999.{i:02d}.1080p.myTVSUPER.mkv" for i in range(1, 50)],
    ):
        hit = guard_rules.evaluate_recut_pack_submit(file_list=sample_list, meta_season=2, meta_end_season=None, expected_episodes=30)
        assert hit is not None and hit[0] == 49, f"Expected 49-ep recut hit for {sample_list[0]}"

    # 9d) 部分更新副标题（更至05集/第01-05集）、英文全系列、25至48集完结、含特典共18集均不误杀
    assert guard_rules.evaluate_recut_pack_selection(
        torrent_title="New.Drama.2026.2160p-GRP",
        torrent_subtitle="某新剧 | 更至05集 | 全40集",
        meta_season=1, meta_end_season=None, meta_ep=None, meta_ep2=None, expected_episodes=12,
    ) is None
    assert guard_rules.evaluate_recut_pack_selection(
        torrent_title="New.Drama.2026.2160p-GRP",
        torrent_subtitle="某新剧 | 第01-05集 | 全40集",
        meta_season=1, meta_end_season=None, meta_ep=None, meta_ep2=None, expected_episodes=12,
    ) is None
    assert guard_rules.evaluate_recut_pack_selection(
        torrent_title="Breaking.Bad.The.Complete.Series.1080p.BluRay",
        torrent_subtitle="绝命毒师 全62集",
        meta_season=1, meta_end_season=None, meta_ep=None, meta_ep2=None, expected_episodes=7,
    ) is None
    assert guard_rules.evaluate_recut_pack_selection(
        torrent_title="Anime.Show.S02.1080p-GRP",
        torrent_subtitle="某番剧 第二季 25至48集完结",
        meta_season=2, meta_end_season=None, meta_ep=None, meta_ep2=None, expected_episodes=24,
    ) is None
    assert guard_rules.evaluate_recut_pack_selection(
        torrent_title="Drama.S02.Complete.1080p-GRP",
        torrent_subtitle="某剧 第二季 全12集 (含特典共18集)",
        meta_season=2, meta_end_season=None, meta_ep=None, meta_ep2=None, expected_episodes=12,
    ) is None

    # 9e) 含 S02E01-49（无第二个E）在 meta_ep=None 时仍通过区间检测拦截
    hit_range = guard_rules.evaluate_recut_pack_selection(
        torrent_title="Kangxi.S02E01-49.1080p.myTVSUPER",
        torrent_subtitle="康熙2 全49集",
        meta_season=2, meta_end_season=None, meta_ep=None, meta_ep2=None, expected_episodes=30,
    )
    assert hit_range is not None and hit_range[0] == 49

    # 9f) 自定义剧集组、连载中最新季、冷缓存空 genre_ids 综艺、多季未知季号均保守放行
    media_eg = SimpleNamespace(type="电视剧", tmdb_id=91066, title="剧集组测试", genre_ids=[18], episode_group="abc", seasons={1: list(range(1, 13))})
    assert plugin._get_expected_season_episodes_no_io(91066, 1, mediainfo=media_eg) is None

    media_ongoing = SimpleNamespace(type="电视剧", tmdb_id=91067, title="连载新剧", status="Returning Series", genre_ids=[18], seasons={1: list(range(1, 13))})
    assert plugin._get_expected_season_episodes_no_io(91067, 1, mediainfo=media_ongoing) is None
    # 但连载剧已完结的旧季（S01 < S02）仍受保护
    media_ongoing_s2 = SimpleNamespace(type="电视剧", tmdb_id=91068, title="多季连载", status="Returning Series", genre_ids=[18], seasons={1: list(range(1, 31)), 2: list(range(1, 13))})
    assert plugin._get_expected_season_episodes_no_io(91068, 1, mediainfo=media_ongoing_s2) == 30
    assert plugin._get_expected_season_episodes_no_io(91068, 2, mediainfo=media_ongoing_s2) is None

    # 多季剧 meta_season=None 且标题未指明季号时，不错误回退 S01
    media_multi_diff = SimpleNamespace(type="电视剧", tmdb_id=91069, title="多季不同长", genre_ids=[18], seasons={1: list(range(1, 13)), 2: list(range(1, 25))})
    assert plugin._get_expected_season_episodes_no_io(91069, None, mediainfo=media_multi_diff, hint_text="MultiShow Complete") is None

    # 冷缓存空 genre_ids 综艺在 ResourceSelection 保守放行，不误杀
    media_cold_var = SimpleNamespace(type="电视剧", tmdb_id=88888, title="未知综艺", genre_ids=[], seasons={1: list(range(1, 13))})
    ctx_cold_var = SimpleNamespace(
        media_info=media_cold_var,
        meta_info=SimpleNamespace(type="电视剧", name="未知综艺", begin_season=1, end_season=None, begin_episode=None, end_episode=None),
        torrent_info=SimpleNamespace(title="Variety.S01.Complete.1080p", description="某综艺 全24集"),
    )
    ev_cold = SimpleNamespace(origin="Subscribe", contexts=[ctx_cold_var], updated=False, updated_contexts=None, source=None)
    plugin.handle_resource_selection(FakeEvent(ev_cold))
    assert ev_cold.updated is False

    # ResourceSubmit 阶段：冷缓存空 genre_ids 但 TMDB 实测为综艺时，走综艺分支（不误触发剧集重剪拦截）
    ev_sub_var = SimpleNamespace(
        context=ctx_cold_var,
        file_list=[f"Variety.S01E{i:02d}.纯享版.mkv" for i in range(1, 25)],
        user_specified=False,
        cancel=False,
        source=None,
        reason=None,
        options={},
    )
    plugin.init_plugin({"enabled": True, "enable_download_guard": True, "enable_variety_guard": True, "notify": False})
    with patch.object(plugin, "_fetch_tmdb_tv_info", return_value={"genres": [{"id": 10764, "name": "Reality"}]}):
        plugin.handle_resource_submit(FakeEvent(ev_sub_var))
        assert ev_sub_var.cancel is True
        assert "综艺非正片" in (ev_sub_var.reason or "")


def test_v265_remake_year_and_sp_as_main_guards():
    """覆盖 v2.6.5 跨年份翻拍/错季年份护栏与 SP/番外误入正片护栏的规则层与双事件钩子。"""
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_download_guard": True, "enable_variety_guard": True, "notify": False})

    # 1) 真实案例：倚天屠龙记 (2002) 拦截 1986 版，放行 2003 版（+1 年）
    hit_1986 = guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="New Heavenly Sword and Dragon Sabre S01 1986 1080p MyTVSuper WEB-DL H.265-HHWEB",
        media_year=2002,
        show_titles=["倚天屠龙记"],
        meta_season=1,
    )
    assert hit_1986 is not None and hit_1986[0] == 1986 and hit_1986[2] == "remake_year_mismatch"

    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="[大陆][倚天屠龙记][The.Heaven.Sword.And.The.Dragon.Sabre.2003.2160p.WEB-DL.H.265]",
        media_year=2002,
        show_titles=["倚天屠龙记"],
        meta_season=1,
    ) is None

    # 2) 真实案例：神探狄仁杰 (2004) 多季剧 S01 拦截 2010 年（对应 S04），放行 S01 2004 与 S03 2008
    dee_seasons = {1: 2004, 2: 2006, 3: 2008, 4: 2010}
    hit_dee = guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="Detective Dee S01 2010 2160p WEB-DL H265 AAC-ADWeb",
        media_year=2004,
        show_titles=["神探狄仁杰"],
        meta_season=1,
        season_years=dee_seasons,
    )
    assert hit_dee is not None and hit_dee[0] == 2010 and hit_dee[2] == "wrong_season_year_mismatch"
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="Detective Dee 2004 S01 Complete WEB-DL 4K HEVC-CMCTV",
        media_year=2004,
        show_titles=["神探狄仁杰"],
        meta_season=1,
        season_years=dee_seasons,
    ) is None
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="Amazing Detective Di Renjie 2008 S03 Complete 2160p WEB-DL",
        media_year=2004,
        show_titles=["神探狄仁杰"],
        meta_season=3,
        season_years=dee_seasons,
    ) is None

    # 3) 真实案例：攻壳机动队 (1995) 电影拦截 2017 真人版，放行 1995 原版、重映修复版、合集与片名自带年份
    hit_gits = guard_rules.evaluate_remake_year_mismatch(
        media_type="movie",
        torrent_title="Ghost in the Shell 2017 BluRay 2160p x265 10bit HDR 4Audio mUHD-FRDS",
        media_year=1995,
        show_titles=["攻壳机动队", "Ghost in the Shell"],
    )
    assert hit_gits is not None and hit_gits[0] == 2017 and hit_gits[2] == "remake_year_mismatch"
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="movie",
        torrent_title="Ghost in the Shell 1995 RERiP 2160p BluRay DoVi",
        media_year=1995,
        show_titles=["攻壳机动队", "Ghost in the Shell"],
    ) is None
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="movie",
        torrent_title="Ghost in the Shell 2020 Remastered 2160p BluRay",
        media_year=1995,
        show_titles=["攻壳机动队", "Ghost in the Shell"],
    ) is None
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="movie",
        torrent_title="Ghost in the Shell Trilogy 1995-2004 Complete Collection 2160p",
        media_year=1995,
        show_titles=["攻壳机动队", "Ghost in the Shell"],
    ) is None

    # 4) 剧名自带历史年份、单季长篇年番、多季合集包均绝不误杀
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="1923 S01 2160p WEB-DL H265-GRP",
        media_year=2022,
        show_titles=["1923"],
        meta_season=1,
    ) is None
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="movie",
        torrent_title="Back to 1942 2012 1080p BluRay x264-GRP",
        media_year=2012,
        show_titles=["一九四二"],
    ) is None
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="Swallowed Star S01 2026 2160p WEB-DL-ADWeb",
        media_year=2020,
        show_titles=["吞噬星空"],
        meta_season=1,
        season_years={1: 2020},
    ) is None
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="Detective Dee S01-S04 2004-2010 Complete 1080p",
        media_year=2004,
        show_titles=["神探狄仁杰"],
        meta_season=1,
        meta_end_season=4,
        season_years=dee_seasons,
    ) is None

    # 5) 真实案例：沧元图 SP 番外误入正片季，在选种与提交两层均拦截；混合整季包/剧名含 Special/S00 放行
    sp_hit = guard_rules.evaluate_sp_as_main_selection(
        torrent_title="Azure Legacy S01 SP 2023 2160p WEB-DL H265 AAC-ADWeb",
        torrent_subtitle="沧元图 特别篇",
        meta_season=1,
        show_titles=["沧元图", "Azure Legacy"],
    )
    assert sp_hit is not None and sp_hit[0].upper() == "SP"

    # 含 SP 的混合整季包在选种阶段放行，交由 ResourceSubmit 看 file_list
    assert guard_rules.evaluate_sp_as_main_selection(
        torrent_title="Azure Legacy S01 Complete + SP 2023 2160p WEB-DL",
        torrent_subtitle="沧元图 第一季 全26集+SP",
        meta_season=1,
        show_titles=["沧元图", "Azure Legacy"],
    ) is None
    # 剧名本身含 Special 时不误判
    assert guard_rules.evaluate_sp_as_main_selection(
        torrent_title="Special Ops Lioness S01E01 2023 2160p WEB-DL",
        meta_season=1,
        show_titles=["Special Ops: Lioness", "Special Ops Lioness"],
    ) is None
    # S00 订阅本身允许 SP
    assert guard_rules.evaluate_sp_as_main_selection(
        torrent_title="Azure Legacy S00 SP01 2023 2160p WEB-DL",
        meta_season=0,
        show_titles=["沧元图"],
    ) is None

    # ResourceSubmit 阶段：纯 SP 文件列表拦截，混合正片+SP 放行
    sub_sp_hit = guard_rules.evaluate_sp_as_main_submit(
        file_list=[
            "Azure.Legacy.S01.SP01.2023.2160p.mkv",
            "Azure.Legacy.S01.SP02.2023.2160p.mkv",
            "Azure.Legacy.S01.SP01.nfo",
        ],
        torrent_title="Azure Legacy S01 SP 2023 2160p WEB-DL",
        meta_season=1,
        show_titles=["沧元图", "Azure Legacy"],
    )
    assert sub_sp_hit is not None

    assert guard_rules.evaluate_sp_as_main_submit(
        file_list=[
            "Azure.Legacy.S01E01.2023.2160p.mkv",
            "Azure.Legacy.S01E02.2023.2160p.mkv",
            "Azure.Legacy.S01.SP01.2023.2160p.mkv",
        ],
        torrent_title="Azure Legacy S01 Complete + SP 2023 2160p",
        meta_season=1,
        show_titles=["沧元图", "Azure Legacy"],
    ) is None

    # 6) 双事件钩子端到端验证（自动订阅拦截、手动下载放行、拦截记录落盘）
    media_yt = SimpleNamespace(type="电视剧", tmdb_id=200201, title="倚天屠龙记", year="2002", genre_ids=[18])
    ctx_1986 = SimpleNamespace(
        media_info=media_yt,
        meta_info=SimpleNamespace(type="电视剧", name="倚天屠龙记", begin_season=1, end_season=None, begin_episode=None, end_episode=None),
        torrent_info=SimpleNamespace(title="New Heavenly Sword and Dragon Sabre S01 1986 1080p MyTVSuper", description=""),
    )
    ctx_2003 = SimpleNamespace(
        media_info=media_yt,
        meta_info=SimpleNamespace(type="电视剧", name="倚天屠龙记", begin_season=1, end_season=None, begin_episode=None, end_episode=None),
        torrent_info=SimpleNamespace(title="The Heaven Sword And The Dragon Sabre 2003 2160p WEB-DL", description=""),
    )
    ev_sel = SimpleNamespace(origin="Subscribe", contexts=[ctx_1986, ctx_2003], updated=False, updated_contexts=None, source=None)
    plugin.handle_resource_selection(FakeEvent(ev_sel))
    assert ev_sel.updated is True and len(ev_sel.updated_contexts) == 1 and ev_sel.updated_contexts[0] is ctx_2003

    # 电影跨年份在 ResourceSelection 与 ResourceSubmit 均拦截，手动放行
    media_mv = SimpleNamespace(type="电影", tmdb_id=9323, title="攻壳机动队", en_title="Ghost in the Shell", year="1995")
    ctx_mv_bad = SimpleNamespace(
        media_info=media_mv,
        meta_info=SimpleNamespace(type="电影", name="攻壳机动队"),
        torrent_info=SimpleNamespace(title="Ghost in the Shell 2017 BluRay 2160p HDR-FRDS", description=""),
    )
    ev_mv_sel = SimpleNamespace(origin="Subscribe", contexts=[ctx_mv_bad], updated=False, updated_contexts=None, source=None)
    plugin.handle_resource_selection(FakeEvent(ev_mv_sel))
    assert ev_mv_sel.updated is True and ev_mv_sel.updated_contexts == []

    ev_mv_manual = SimpleNamespace(origin="Manual", contexts=[ctx_mv_bad], updated=False, updated_contexts=None, source=None)
    plugin.handle_resource_selection(FakeEvent(ev_mv_manual))
    assert ev_mv_manual.updated is False

    ev_mv_sub = SimpleNamespace(context=ctx_mv_bad, file_list=["Ghost.in.the.Shell.2017.2160p.mkv"], user_specified=False, cancel=False, source=None, reason=None, options={})
    plugin.handle_resource_submit(FakeEvent(ev_mv_sub))
    assert ev_mv_sub.cancel is True

    # 沧元图 SP 在 ResourceSubmit 拦截并写入 intercepted_transfers
    media_cyt = SimpleNamespace(type="电视剧", tmdb_id=227700, title="沧元图", en_title="Azure Legacy", year="2023", genre_ids=[16])
    ctx_cyt_sp = SimpleNamespace(
        media_info=media_cyt,
        meta_info=SimpleNamespace(type="电视剧", name="沧元图", begin_season=1, end_season=None, begin_episode=27, end_episode=30),
        torrent_info=SimpleNamespace(title="Azure Legacy S01 SP 2023 2160p WEB-DL-ADWeb", description=""),
    )
    ev_sp_sub = SimpleNamespace(
        context=ctx_cyt_sp,
        file_list=["Azure.Legacy.S01.SP01.mkv", "Azure.Legacy.S01.SP02.mkv"],
        user_specified=False,
        cancel=False,
        source=None,
        reason=None,
        options={},
    )
    plugin.handle_resource_submit(FakeEvent(ev_sp_sub))
    assert ev_sp_sub.cancel is True
    records = plugin.get_data("intercepted_transfers") or []
    assert any(r.get("reason_code") == "sp_as_main_episode" for r in records)
    assert any(r.get("reason_code") == "remake_year_mismatch" for r in records)

    # 7) 冷审查回归覆盖（全部 9 项）
    # 7a) TmdbSeasonInfo 使用 air_year（非 air_date），验证缓存与在线查季不抛 AttributeError
    with plugin._tmdb_cache_lock:
        plugin._tmdb_seasons_cache[44277] = (
            time.monotonic() + 300,
            [
                guard_rules.TmdbSeasonInfo(season_number=1, episode_count=27, air_year=2004, name="第一季"),
                guard_rules.TmdbSeasonInfo(season_number=4, episode_count=44, air_year=2010, name="第四季"),
            ],
        )
    assert plugin._get_season_years_no_io(44277) == {1: 2004, 4: 2010}
    assert plugin._get_season_years_cached(44277) == {1: 2004, 4: 2010}

    # 7b) 连载剧 meta_season=None 且标题无季号时不抛 TypeError
    media_ong = SimpleNamespace(
        type="电视剧", tmdb_id=44277, title="连载测试", year="2020", status="Returning Series", genre_ids=[18]
    )
    ctx_ong = SimpleNamespace(
        media_info=media_ong,
        meta_info=SimpleNamespace(type="电视剧", name="连载测试", begin_season=None, end_season=None, begin_episode=None, end_episode=None),
        torrent_info=SimpleNamespace(title="Ongoing.Show.2026.2160p.WEB-DL", description=""),
    )
    ev_ong = SimpleNamespace(origin="Subscribe", contexts=[ctx_ong], updated=False, updated_contexts=None, source=None)
    plugin.handle_resource_selection(FakeEvent(ev_ong))
    assert ev_ong.updated is False

    # 7c) S00 订阅（meta_season == 0）不被回退为 S01，前传特别篇放行
    ctx_s00 = SimpleNamespace(
        media_info=SimpleNamespace(type="电视剧", tmdb_id=200201, title="倚天屠龙记", year="2002", genre_ids=[18]),
        meta_info=SimpleNamespace(type="电视剧", name="倚天屠龙记", begin_season=0, end_season=None, begin_episode=1, end_episode=None),
        torrent_info=SimpleNamespace(title="Show S01 SP 1999 1080p WEB-DL", description=""),
    )
    ev_s00 = SimpleNamespace(origin="Subscribe", contexts=[ctx_s00], updated=False, updated_contexts=None, source=None)
    plugin.handle_resource_selection(FakeEvent(ev_s00))
    assert ev_s00.updated is False

    # 7d) 西方/PT 常见 S02+ 携带剧集首播年（media_year == S01 年份）绝不被规则 B 误杀
    got_seasons = {1: 2011, 2: 2012, 3: 2013, 4: 2014, 5: 2015}
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="Game.of.Thrones.2011.S04.Complete.2160p.BluRay",
        media_year=2011,
        show_titles=["权力的游戏", "Game of Thrones"],
        meta_season=4,
        season_years=got_seasons,
    ) is None
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="Doctor.Who.2005.S10E01.1080p.BluRay",
        media_year=2005,
        show_titles=["神秘博士", "Doctor Who"],
        meta_season=10,
        season_years={1: 2005, 10: 2017},
    ) is None

    # 7e) 混合根目录 (+SP)、剧名含非正片词、发布组 -SP/-PV 在 ResourceSubmit 均放行
    assert guard_rules.evaluate_sp_as_main_submit(
        file_list=[
            "Azure.Legacy.S01.Complete+SP/Azure.Legacy.S01E01.2023.2160p.mkv",
            "Azure.Legacy.S01.Complete+SP/Azure.Legacy.S01.SP01.2023.2160p.mkv",
        ],
        torrent_title="Azure Legacy S01 Complete+SP 2023 2160p",
        meta_season=1,
        show_titles=["沧元图", "Azure Legacy"],
    ) is None
    for ok_file, ok_title in [
        ("Interview.with.the.Vampire.S01E01.1080p.WEB-DL.mkv", "Interview with the Vampire"),
        ("Trailer.Park.Boys.S01E01.1080p.WEB-DL.mkv", "Trailer Park Boys"),
        ("Making.a.Murderer.S01E01.1080p.WEB-DL.mkv", "Making a Murderer"),
        ("Breaking.Bad.S01E01.1080p.WEB-DL-SP.mkv", "Breaking Bad"),
        ("Breaking.Bad.S01E01.1080p.WEB-DL-PV.mkv", "Breaking Bad"),
    ]:
        assert guard_rules.evaluate_sp_as_main_submit(
            file_list=[ok_file],
            torrent_title=ok_file,
            meta_season=1,
            show_titles=[ok_title],
        ) is None

    # 7f) 标点归一化剧名、单集标题含 Special、以及 S01E01-E26.SP 多集混合包均放行
    assert guard_rules.evaluate_sp_as_main_selection(
        torrent_title="Special.Ops.Lioness.S01E01.2023.2160p.WEB-DL",
        meta_season=1,
        show_titles=["Special Ops: Lioness"],
    ) is None
    assert guard_rules.evaluate_sp_as_main_submit(
        file_list=["Special.Ops.Lioness.S01E01.2023.2160p.WEB-DL.mkv"],
        meta_season=1,
        show_titles=["Special Ops: Lioness"],
    ) is None
    assert guard_rules.evaluate_sp_as_main_selection(
        torrent_title="The.Rookie.S06E05.Special.Delivery.1080p.WEB-DL.H264-NTb",
        meta_season=6,
        show_titles=["The Rookie"],
    ) is None
    assert guard_rules.evaluate_sp_as_main_submit(
        file_list=["The.Rookie.S06E05.Special.Delivery.1080p.WEB-DL.H264-NTb.mkv"],
        meta_season=6,
        show_titles=["The Rookie"],
    ) is None
    assert guard_rules.evaluate_sp_as_main_selection(
        torrent_title="Some.Anime.S01E01-E26.SP.1080p.WEB-DL",
        meta_season=1,
        meta_ep=1,
        meta_ep2=26,
        show_titles=["Some Anime"],
    ) is None

    # 7g) 1920*1080 / 1920_1080 / 1920 x 1080 / 2000 kbps 不被误抽为年份；4K Restoration 放行
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="tv",
        torrent_title="Some.Show.S01.1920*1080.2000 kbps.WEB-DL",
        media_year=2024,
        show_titles=["Some Show"],
        meta_season=1,
    ) is None
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="movie",
        torrent_title="Some.Movie.1920_1080.1920 x 1080.WEB-DL",
        media_year=2024,
        show_titles=["Some Movie"],
    ) is None
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="movie",
        torrent_title="Ghost in the Shell 2020 4K Restoration 2160p BluRay",
        media_year=1995,
        show_titles=["Ghost in the Shell"],
    ) is None

    # 7h) media_info.year 为空时回退 first_air_date / release_date
    media_fallback_yr = SimpleNamespace(
        type="电影", tmdb_id=9323, title="攻壳机动队", en_title="Ghost in the Shell", year=None, release_date="1995-11-18"
    )
    ctx_fb = SimpleNamespace(
        media_info=media_fallback_yr,
        meta_info=SimpleNamespace(type="电影", name="攻壳机动队"),
        torrent_info=SimpleNamespace(title="Ghost in the Shell 2017 BluRay 2160p", description=""),
    )
    ev_fb = SimpleNamespace(origin="Subscribe", contexts=[ctx_fb], updated=False, updated_contexts=None, source=None)
    plugin.handle_resource_selection(FakeEvent(ev_fb))
    assert ev_fb.updated is True and ev_fb.updated_contexts == []

    # 7i) 嵌套 特别篇/剧场版/Special 目录 + 纯数字文件名在 ResourceSubmit 准确拦截
    for bad_files in [
        ["沧元图 特别篇/01.mkv", "沧元图 特别篇/02.mkv"],
        ["沧元图 剧场版/Movie.mkv"],
        ["Azure.Legacy.S01.Special/01.mkv", "Azure.Legacy.S01.Special/02.mkv"],
    ]:
        assert guard_rules.evaluate_sp_as_main_submit(
            file_list=bad_files,
            meta_season=1,
            show_titles=["沧元图", "Azure Legacy"],
        ) is not None

    # 7j) Round 2 回归：下划线分隔片名正常提取年份，且 S01E01-E26.SP 混合根目录下纯数字分集不被误杀
    assert guard_rules.parse_year("Show_Name_2024_S01E01.mkv") == 2024
    assert guard_rules.parse_year("Ghost_in_the_Shell_2017_2160p_BluRay.mkv") == 2017
    assert guard_rules.evaluate_remake_year_mismatch(
        media_type="movie",
        torrent_title="Ghost_in_the_Shell_2017_2160p_BluRay-FRDS",
        media_year=1995,
        show_titles=["Ghost in the Shell"],
    ) is not None
    assert guard_rules.evaluate_sp_as_main_submit(
        file_list=[
            "Azure.Legacy.S01E01-E26.SP.2023/01.mkv",
            "Azure.Legacy.S01E01-E26.SP.2023/02.mkv",
            "Azure.Legacy.S01E01-E26.SP.2023/SP01.mkv",
        ],
        torrent_title="Azure.Legacy.S01E01-E26.SP.2023.2160p.WEB-DL",
        meta_season=1,
        show_titles=["沧元图", "Azure Legacy"],
    ) is None


def test_v266_storage_alias_overwrite_and_full_pack_floor():
    """覆盖 v2.6.6 存储别名/失败记录遮挡覆写查找修复 + 全集洗版只读单集质量门槛护栏。"""
    mod, PluginCls, FakeEvent, _FakeMSH = _load_plugin_class()
    plugin = PluginCls()
    plugin.init_plugin({"enabled": True, "enable_download_guard": True, "enable_overwrite_guard": True, "notify": False})

    # 1) 存储等价键解析：单实例互转，多实例不串号，不同类型不混用
    storages_single = [
        {"id": "local", "type": "local"},
        {"id": "storage-8e30", "type": "u115"},
    ]
    assert guard_rules.resolve_equivalent_storage_keys("storage-8e30", storage_configs=storages_single) == ["storage-8e30", "u115"]
    assert guard_rules.resolve_equivalent_storage_keys("u115", storage_configs=storages_single) == ["u115", "storage-8e30"]
    assert guard_rules.resolve_equivalent_storage_keys("local", storage_configs=storages_single) == ["local"]

    storages_multi = [
        {"id": "storage-a", "type": "u115"},
        {"id": "storage-b", "type": "u115"},
    ]
    # 无 host_aliases 主绑定时，多实例同类型不互相映射到共享类型名
    assert guard_rules.resolve_equivalent_storage_keys("storage-a", storage_configs=storages_multi) == ["storage-a"]
    assert guard_rules.resolve_equivalent_storage_keys("storage-b", storage_configs=storages_multi) == ["storage-b"]
    assert guard_rules.resolve_equivalent_storage_keys("u115", storage_configs=storages_multi) == ["u115"]
    # 有 host_aliases 主绑定（u115 -> storage-a）时，仅主实例互转，副实例 storage-b 绝不匹配 u115
    assert guard_rules.resolve_equivalent_storage_keys(
        "storage-a", storage_configs=storages_multi, host_aliases={"u115": "storage-a"}
    ) == ["storage-a", "u115"]
    assert guard_rules.resolve_equivalent_storage_keys(
        "storage-b", storage_configs=storages_multi, host_aliases={"u115": "storage-a"}
    ) == ["storage-b"]
    assert guard_rules.resolve_equivalent_storage_keys(
        "u115", storage_configs=storages_multi, host_aliases={"u115": "storage-a"}
    ) == ["u115", "storage-a"]

    # 2) 复现《紫色大丽花》E07（旧记录 u115，新覆写 storage-8e30）与 E09（新失败记录遮挡旧成功 HDR 记录）
    dest_e07 = "/vol1/media/serials/chinese/紫色大丽花 (2026)/Season 1/紫色大丽花 - S01E07 - 第7集.mkv"
    dest_e09 = "/vol1/media/serials/chinese/紫色大丽花 (2026)/Season 1/紫色大丽花 - S01E09 - 第9集.mkv"
    row_e07_hdr = SimpleNamespace(
        id=22087, status=True, title="紫色大丽花", year="2026", type="电视剧",
        media_source="themoviedb", media_id="297430", seasons="S01", episodes="E07",
        dest_storage="u115", dest=dest_e07,
        src="/vol1/downloads/紫色大丽花.Purple.Dahlia.S01E07.2026.2160p.YK.WEB-DL.H265.HDR.AAC-ADWeb.mkv",
        date="2026-12-28 11:59:19",
    )
    row_e09_hdr = SimpleNamespace(
        id=22924, status=True, title="紫色大丽花", year="2026", type="电视剧",
        media_source="themoviedb", media_id="297430", seasons="S01", episodes="E09",
        dest_storage="storage-8e30", dest=dest_e09,
        src="/vol1/downloads/Purple.Dahlia.S01E09.2026.2160p.YK.WEB-DL.H.265.HDR.AAC2.0-HHWEB.mkv",
        date="2026-12-30 11:57:48",
    )
    row_e09_fail = SimpleNamespace(
        id=23105, status=False, title="紫色大丽花", year="2026", type="电视剧",
        media_source="themoviedb", media_id="297430", seasons="S01", episodes="E09",
        dest_storage="storage-8e30", dest=dest_e09,
        src="/vol1/downloads/[紫色大丽花].Purple.Dahlia.2026.S01E09.2160p.WEB-DL.H265.10bit.AAC-UBWEB.mkv",
        date="2026-12-31 15:21:15",
    )

    class _FakeTransferOper:
        def get_by_dest(self, dest, storage=None):
            if dest == dest_e07 and storage == "u115":
                return row_e07_hdr
            if dest == dest_e09 and storage == "storage-8e30":
                return row_e09_fail  # 最新一条是失败记录，遮挡了 22924
            return None

        def get_by(self, **kwargs):
            if kwargs.get("dest") == dest_e09:
                return [row_e09_hdr, row_e09_fail]
            return []

    class _FakeSysCfg:
        def get(self, key):
            return storages_single

    with (
        patch.object(mod, "_get_transfer_history_oper", return_value=_FakeTransferOper()),
        patch.object(mod, "_get_system_config_oper", return_value=_FakeSysCfg()),
        patch.object(plugin, "_get_tmdb_seasons_cached", return_value=[]),
        patch.object(plugin, "_is_variety_tmdb_cached", return_value=False),
    ):
        # E07: target_storage=storage-8e30 必须命中 dest_storage=u115 的 HDR 记录并拦截 SDR 降级
        ev_e07 = SimpleNamespace(
            overwrite=None, overwrite_mode="latest",
            fileitem=SimpleNamespace(path="/vol1/downloads/[紫色大丽花].Purple.Dahlia.2026.S01E07.2160p.WEB-DL.H265.10bit.AAC-UBWEB.mkv"),
            target_path=dest_e07, target_storage="storage-8e30",
            source=None, reason=None,
        )
        plugin.handle_transfer_overwrite_check(FakeEvent(ev_e07))
        assert ev_e07.overwrite is False and "HDR" in (ev_e07.reason or "")

        # E09: 最新记录是失败记录，仍必须回溯到 22924 (HDR) 并拦截第二次 SDR 降级
        ev_e09 = SimpleNamespace(
            overwrite=None, overwrite_mode="latest",
            fileitem=SimpleNamespace(path="/vol1/downloads/Another.SDR.S01E09.2160p.WEB-DL.H265.AAC-GRP.mkv"),
            target_path=dest_e09, target_storage="storage-8e30",
            source=None, reason=None,
        )
        plugin.handle_transfer_overwrite_check(FakeEvent(ev_e09))
        assert ev_e09.overwrite is False and "HDR" in (ev_e09.reason or "")

        # 不同存储（local）绝不跨存储误匹配 u115 记录
        assert plugin._lookup_existing_transfer_by_dest(dest_e07, storage="local") is None

    # 3) 单集质量最低门槛计算与评估
    ep_all_95 = {str(i): 95 for i in range(1, 13)}
    assert guard_rules.compute_episode_priority_floor(ep_all_95, total_episode=12) == 95
    assert guard_rules.compute_episode_priority_floor(json.dumps({**ep_all_95, "12": 82}), total_episode=12) == 82
    assert guard_rules.compute_episode_priority_floor({str(i): 95 for i in range(1, 12)}, total_episode=12) is None
    assert guard_rules.compute_episode_priority_floor({**ep_all_95, "5": 0}, total_episode=12) is None
    assert guard_rules.compute_episode_priority_floor({"10": 95, "11": 93, "12": 95}, total_episode=12, start_episode=10) == 93

    assert guard_rules.evaluate_full_pack_downgrade(candidate_priority=93, episode_floor=95, current_priority=0, meta_season=1) is not None
    assert guard_rules.evaluate_full_pack_downgrade(candidate_priority=95, episode_floor=95, current_priority=0, meta_season=1) is None
    assert guard_rules.evaluate_full_pack_downgrade(candidate_priority=99, episode_floor=95, current_priority=0, meta_season=1) is None
    assert guard_rules.evaluate_full_pack_downgrade(candidate_priority=None, episode_floor=95, current_priority=0, meta_season=1) is None
    assert guard_rules.evaluate_full_pack_downgrade(candidate_priority=93, episode_floor=95, current_priority=0, meta_season=0) is None

    # 4) 端到端钩子：复现《紫色大丽花》转全集洗版归零后拦截 93 分 UBWEB SDR、放行 95 分 HDR 与手动下载，且不改写订阅表
    sub_778 = SimpleNamespace(
        id=778, name="紫色大丽花", type="电视剧", tmdbid=297430, season=1,
        best_version=1, best_version_full=1, current_priority=0,
        total_episode=12, start_episode=None, episode_priority=ep_all_95,
    )
    class _FakeSubOper:
        def __init__(self, items):
            self._items = items
        def list(self):
            return list(self._items)

    media_pd = SimpleNamespace(type="电视剧", tmdb_id=297430, title="紫色大丽花", year="2026", genre_ids=[18])
    ctx_sdr = SimpleNamespace(
        media_info=media_pd,
        meta_info=SimpleNamespace(type="电视剧", name="紫色大丽花", begin_season=1, end_season=None, begin_episode=None, end_episode=None),
        torrent_info=SimpleNamespace(title="Purple Dahlia 2026 S01 Complete 2160p WEB-DL H265 10bit AAC-UBWEB", description="", pri_order=93),
    )
    ctx_hdr = SimpleNamespace(
        media_info=media_pd,
        meta_info=SimpleNamespace(type="电视剧", name="紫色大丽花", begin_season=1, end_season=None, begin_episode=None, end_episode=None),
        torrent_info=SimpleNamespace(title="Purple Dahlia 2026 S01 Complete 2160p WEB-DL H265 HDR AAC-HHWEB", description="", pri_order=95),
    )
    fake_sub_oper = _FakeSubOper([sub_778])
    with patch.object(mod, "_get_subscribe_oper", return_value=fake_sub_oper):
        plugin._invalidate_full_wash_floor_cache()
        ev_sel = SimpleNamespace(origin="Subscribe", contexts=[ctx_sdr, ctx_hdr], updated=False, updated_contexts=None, source=None)
        plugin.handle_resource_selection(FakeEvent(ev_sel))
        assert ev_sel.updated is True and ev_sel.updated_contexts == [ctx_hdr]
        # 只读校验：订阅表 current_priority 未被插件篡改
        assert sub_778.current_priority == 0

        # 手动下载放行
        ev_manual = SimpleNamespace(origin="Manual", contexts=[ctx_sdr], updated=False, updated_contexts=None, source=None)
        plugin.handle_resource_selection(FakeEvent(ev_manual))
        assert ev_manual.updated is False

        # ResourceSubmit 第二层兜底拦截并记录
        ev_sub = SimpleNamespace(
            context=ctx_sdr,
            file_list=[f"Purple.Dahlia.S01E{i:02d}.2026.2160p.WEB-DL.mkv" for i in range(1, 13)],
            user_specified=False, cancel=False, source=None, reason=None, options={},
        )
        plugin.handle_resource_submit(FakeEvent(ev_sub))
        assert ev_sub.cancel is True and "全集洗版防降级" in (ev_sub.reason or "")

        # SubscribeModified 清空缓存后立即生效
        sub_778.episode_priority = {}
        plugin.handle_subscribe_modified_cache_invalidate(FakeEvent({}))
        ev_sel2 = SimpleNamespace(origin="Subscribe", contexts=[ctx_sdr], updated=False, updated_contexts=None, source=None)
        plugin.handle_resource_selection(FakeEvent(ev_sel2))
        assert ev_sel2.updated is False

    # 5) 冷审查回归覆盖（全部 6 项）
    # 5a) 失败记录 media_id 与原成功记录不同（如跨年翻拍/v2迁移无 media_id）时，get_by 仅返回 [row_fail] 后必须继续回退 get_by_title 找到原 HDR 记录
    row_cross_fail = SimpleNamespace(
        id=24001, status=False, title="紫色大丽花", year="2026", type="电视剧",
        media_source="themoviedb", media_id="999999", seasons="S01", episodes="E09",
        dest_storage="storage-8e30", dest=dest_e09,
        src="/vol1/downloads/Wrong.SDR.S01E09.mkv", date="2026-12-31 15:30:00",
    )
    class _FakeCrossFailOper:
        def get_by_dest(self, dest, storage=None):
            if dest == dest_e09 and storage == "storage-8e30":
                return row_cross_fail
            return None
        def get_by(self, **kwargs):
            # 模拟 get_by(media_id="999999") 仅返回 [row_cross_fail]
            if kwargs.get("media_id") == "999999":
                return [row_cross_fail]
            return []
        def get_by_title(self, title):
            return [row_e09_hdr, row_cross_fail] if title == "紫色大丽花" else []

    with (
        patch.object(mod, "_get_transfer_history_oper", return_value=_FakeCrossFailOper()),
        patch.object(mod, "_get_system_config_oper", return_value=_FakeSysCfg()),
    ):
        found_hdr = plugin._lookup_existing_transfer_by_dest(dest_e09, storage="storage-8e30")
        assert found_hdr is not None and found_hdr["id"] == 22924

    # 5b) 单集、局部区间分集、ResourceSubmit 单文件、副标题多季包均绝不被误拦
    assert guard_rules.evaluate_full_pack_downgrade(
        candidate_priority=93, episode_floor=95, meta_season=1, meta_ep=5, meta_ep2=None, target_episodes_count=12,
    ) is None
    assert guard_rules.evaluate_full_pack_downgrade(
        candidate_priority=93, episode_floor=95, meta_season=1, meta_ep=1, meta_ep2=6, target_episodes_count=12,
    ) is None
    assert guard_rules.evaluate_full_pack_downgrade(
        candidate_priority=93, episode_floor=95, meta_season=1, target_episodes_count=12, video_file_count=1,
    ) is None
    assert guard_rules.evaluate_full_pack_downgrade(
        candidate_priority=93, episode_floor=95, meta_season=None, torrent_title="Show Complete 2160p", torrent_subtitle="某剧 全2季 完结",
    ) is None
    assert guard_rules.evaluate_full_pack_downgrade(
        candidate_priority=93, episode_floor=95, meta_season=None, meta_end_season=2, torrent_title="Show Complete 2160p",
    ) is None

    # 5c) 暂停订阅（state="S" / "P"）被排除，且 S01 全集洗版 + S02 追更时无季号候选绝不误套 S01 门槛
    sub_paused = SimpleNamespace(
        id=901, name="已暂停剧", type="电视剧", tmdbid=297431, season=1, state="S",
        best_version=1, best_version_full=1, current_priority=0, total_episode=12, episode_priority=ep_all_95,
    )
    sub_s1_full = SimpleNamespace(
        id=902, name="多季测试", type="电视剧", tmdbid=297432, season=1, state="R",
        best_version=1, best_version_full=1, current_priority=0, total_episode=12, episode_priority=ep_all_95,
    )
    sub_s2_chase = SimpleNamespace(
        id=903, name="多季测试", type="电视剧", tmdbid=297432, season=2, state="R",
        best_version=1, best_version_full=0, current_priority=0, total_episode=12, episode_priority={},
    )
    with patch.object(mod, "_get_subscribe_oper", return_value=_FakeSubOper([sub_paused, sub_s1_full, sub_s2_chase])):
        plugin._invalidate_full_wash_floor_cache()
        fl_map, act_s = plugin._get_full_wash_floor_snapshot()
        assert (297431, 1) not in fl_map
        assert plugin._lookup_full_wash_floor_from_snapshot(fl_map, act_s, 297432, 1) is not None
        assert plugin._lookup_full_wash_floor_from_snapshot(fl_map, act_s, 297432, None, hint_text="MultiShow Complete") is None
        assert plugin._lookup_full_wash_floor_from_snapshot(fl_map, act_s, 297432, 0) is None
        assert plugin._lookup_full_wash_floor_from_snapshot(fl_map, act_s, 297432, None, hint_text="Show 全2季 完结") is None

    # 5d) 异常冷却与单轮一次读库（oper.list() 报错后 10s 内不再重复触发）+ bool/inf 健壮性
    assert guard_rules.compute_episode_priority_floor(ep_all_95, total_episode=True) is None
    assert guard_rules.compute_episode_priority_floor({"1": float("inf")}, total_episode=1) is None

    call_cnt = {"n": 0}
    class _FailingSubOper:
        def list(self):
            call_cnt["n"] += 1
            raise RuntimeError("sqlite busy")
    with patch.object(mod, "_get_subscribe_oper", return_value=_FailingSubOper()):
        plugin._invalidate_full_wash_floor_cache()
        assert plugin._get_full_wash_floor_snapshot() == ({}, {})
        assert plugin._get_full_wash_floor_snapshot() == ({}, {})
        assert call_cnt["n"] == 1







