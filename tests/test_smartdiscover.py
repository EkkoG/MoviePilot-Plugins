"""SmartDiscover 插件单元测试（覆盖核心算法、Emby 适配器、可插拔注册与主流程编排）。"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timezone
from enum import Enum
import importlib.util
from pathlib import Path
import sys
import types
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest


_PLUGIN_DIR = Path(__file__).resolve().parents[1] / "plugins.v3" / "smartdiscover"


def _load_pkg_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


# 1) 加载纯 Python 核心与 providers（不依赖 MoviePilot 宿主）
_pkg = types.ModuleType("smartdiscover_testpkg")
_pkg.__path__ = [str(_PLUGIN_DIR)]  # type: ignore[attr-defined]
sys.modules["smartdiscover_testpkg"] = _pkg

_prov_pkg = types.ModuleType("smartdiscover_testpkg.providers")
_prov_pkg.__path__ = [str(_PLUGIN_DIR / "providers")]  # type: ignore[attr-defined]
sys.modules["smartdiscover_testpkg.providers"] = _prov_pkg

discovery = _load_pkg_module("smartdiscover_testpkg.discovery", _PLUGIN_DIR / "discovery.py")
prov_base = _load_pkg_module("smartdiscover_testpkg.providers.base", _PLUGIN_DIR / "providers" / "base.py")
prov_emby = _load_pkg_module("smartdiscover_testpkg.providers.emby", _PLUGIN_DIR / "providers" / "emby.py")
providers = _load_pkg_module("smartdiscover_testpkg.providers", _PLUGIN_DIR / "providers" / "__init__.py")


# ------------------------------------------------------------------
# 1. 媒体库画像、Episode 弃剧检测、排除库保留去重
# ------------------------------------------------------------------


def test_build_library_snapshot_episode_resumable_and_excluded_library_dedup():
    now = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)
    library_items = [
        {
            "Id": "m1",
            "Type": "Movie",
            "Name": "沙丘",
            "OriginalTitle": "Dune",
            "ProductionYear": 2021,
            "ParentId": "sub_movies",
            "_LibraryId": "lib_movies",
            "ProviderIds": {"Tmdb": "438631", "Imdb": "tt1160419"},
            "Genres": ["科幻", "冒险"],
        },
        # 被排除统计的纪录片库：必须保留在全库去重 movie_tmdb_ids 里，但绝不进入 watched_movies 种子
        {
            "Id": "m_doc",
            "Type": "Movie",
            "Name": "地球脉动",
            "ProductionYear": 2023,
            "ParentId": "sub_doc",
            "_LibraryId": "lib_doc",
            "ProviderIds": {"Tmdb": "555555"},
            "Genres": ["纪录"],
        },
        # 成人刮削条目：彻底忽略
        {
            "Id": "m_av",
            "Type": "Movie",
            "Name": "SSIS-001",
            "ProductionYear": 2024,
            "ParentId": "sub_movies",
            "_LibraryId": "lib_movies",
            "ProviderIds": {"MetaTube": "SSIS-001", "Tmdb": "999999"},
            "Genres": ["剧情"],
        },
        # 正常剧集（2 季）
        {
            "Id": "s1",
            "Type": "Series",
            "Name": "人生切割术",
            "ProductionYear": 2022,
            "ParentId": "sub_tv",
            "_LibraryId": "lib_tv",
            "ProviderIds": {"Tmdb": "95396", "Imdb": "tt11280740"},
            "Genres": ["科幻", "悬疑"],
        },
        {"Id": "s1_sea0", "Type": "Season", "SeriesId": "s1", "IndexNumber": 0},
        {"Id": "s1_sea1", "Type": "Season", "SeriesId": "s1", "IndexNumber": 1},
        {"Id": "s1_sea2", "Type": "Season", "ParentId": "s1", "IndexNumber": 2},
        # 弃坑剧集（真实 Emby 的 IsResumable 挂在 Episode 上，通过 SeriesId 归并到 s3）
        {
            "Id": "s3",
            "Type": "Series",
            "Name": "弃坑恐怖剧",
            "ProductionYear": 2020,
            "ParentId": "sub_tv",
            "_LibraryId": "lib_tv",
            "ProviderIds": {"Tmdb": "77777"},
            "Genres": ["恐怖"],
        },
        # 无 Season 记录的剧集 -> series_max_season 必须为 0
        {
            "Id": "s2",
            "Type": "Series",
            "Name": "未扫季剧",
            "ProductionYear": 2023,
            "ParentId": "sub_tv",
            "_LibraryId": "lib_tv",
            "ProviderIds": {"Tmdb": "88888"},
            "Genres": ["剧情"],
        },
    ]

    user_signals = {
        "u1": {
            "played": [library_items[0], library_items[1], library_items[3]],
            "favorite": [library_items[0]],
            "resumable": [
                # Episode 归属 s3，上次播放距今 > 30 天 -> 识别为 s3 弃坑
                {
                    "Id": "ep_s3_1",
                    "Type": "Episode",
                    "SeriesId": "s3",
                    "UserData": {
                        "Played": False,
                        "PlaybackPositionTicks": 5000000,
                        "LastPlayedDate": "2026-04-01T10:00:00.0000000Z",
                    },
                },
                # 同剧第 2 个残留 Episode 不应重复扣分
                {
                    "Id": "ep_s3_2",
                    "Type": "Episode",
                    "SeriesId": "s3",
                    "UserData": {
                        "Played": False,
                        "PlaybackPositionTicks": 3000000,
                        "LastPlayedDate": "2026-04-02T10:00:00.0000000Z",
                    },
                },
            ],
        },
        "u2": {
            "played": [library_items[0], library_items[2]],
            "favorite": [library_items[3]],
            "resumable": [
                # < 30 天仍在追，不算弃坑
                {
                    "Id": "ep_s2_1",
                    "Type": "Episode",
                    "SeriesId": "s2",
                    "UserData": {
                        "Played": False,
                        "PlaybackPositionTicks": 5000000,
                        "LastPlayedDate": "2026-05-25T10:00:00.0000000Z",
                    },
                }
            ],
        },
    }

    snap = discovery.build_library_snapshot(
        library_items,
        user_signals,
        server_type="emby",
        server_name="EmbyMain",
        seed_excluded_library_ids={"lib_doc"},
        restrict_signals_to_library=True,
        now_utc=now,
    )

    # 被排除统计的 lib_doc 仍在全库去重集合中，但绝不在种子列表或类型权重里
    assert 555555 in snap.movie_tmdb_ids
    assert 438631 in snap.movie_tmdb_ids
    assert 999999 not in snap.movie_tmdb_ids
    assert ("movie", "dune", "2021") in snap.title_keys
    assert [s.tmdb_id for s in snap.watched_movies] == [438631]
    assert "纪录" not in snap.genre_positive_weights

    # 季号聚合正确；无 Season 记录的剧必须为 0
    assert snap.series_max_season[95396] == 2
    assert snap.series_max_season.get(88888, 0) == 0

    # Episode 弃坑成功归并到 s3 并扣恐怖权重，且每用户每剧只计一次 0.6
    assert snap.genre_abandoned_weights.get("恐怖") == pytest.approx(0.6)
    assert snap.genre_abandoned_weights.get("剧情", 0.0) == 0.0


# ------------------------------------------------------------------
# 2. 豆瓣想看信号融合、年份感知去重、僵尸订阅与手动删订负反馈
# ------------------------------------------------------------------


def test_merge_mp_wanted_seeds_and_bot_filtering():
    now = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)
    snap = discovery.MediaLibrarySnapshot(
        watched_movies=[
            discovery.MediaSeed(
                media_type="movie", tmdb_id=100, title="已看片", year="2023", watched_users={"u1"}
            )
        ]
    )
    subs = [
        SimpleNamespace(
            type="电影",
            media_source="themoviedb",
            media_id="200",
            name="豆瓣想看片",
            year="2025",
            username="豆瓣[JackeyXia]想看",
            date="2026-05-20 10:00:00",
        ),
        SimpleNamespace(
            type="电影",
            media_source="themoviedb",
            media_id="201",
            name="机器人榜单片",
            year="2025",
            username="猫眼订阅",
            date="2026-05-20 10:00:00",
        ),
        SimpleNamespace(
            type="电影",
            media_source="themoviedb",
            media_id="202",
            name="插件自订片",
            year="2025",
            username="智能淘片",
            date="2026-05-20 10:00:00",
        ),
    ]
    dl_hist = [
        SimpleNamespace(
            type="电影",
            media_source="themoviedb",
            media_id="200",
            title="豆瓣想看片",
            year="2025",
            username="豆瓣[tassel]想看",
            date="2026-05-21 10:00:00",
        ),
        # 超过 180 天的陈旧历史不再作为近期想看种子
        SimpleNamespace(
            type="电影",
            media_source="themoviedb",
            media_id="203",
            title="两年前旧片",
            year="2023",
            username="豆瓣[tassel]想看",
            date="2024-01-01 10:00:00",
        ),
    ]

    merged = discovery.merge_mp_wanted_seeds(
        snap, subs, [], dl_hist, plugin_username="智能淘片", now_utc=now
    )
    assert merged == 1
    by_id = {s.tmdb_id: s for s in snap.watched_movies}
    assert 200 in by_id
    assert by_id[200].wanted_users == {"douban:JackeyXia", "douban:tassel"}
    assert by_id[200].watched_users == set()  # 不写入 watched_users，防未看前作误推续集
    assert 201 not in by_id
    assert 202 not in by_id
    assert 203 not in by_id


def test_mp_dedup_does_not_block_different_year_remakes():
    snap = discovery.MediaLibrarySnapshot()
    # 老版沙丘(1984) 有 TMDB ID=841，新版沙丘(2021) TMDB ID=438631 不应被老版标题误杀
    sub_hist = [
        SimpleNamespace(type="电影", media_source="themoviedb", media_id="841", name="沙丘", year="1984", season=None),
        # 无 TMDB ID 的老片(1984) 也应带年份兜底，不误杀 2021 版
        SimpleNamespace(type="电影", media_source=None, media_id=None, name="老男孩", year="2003", season=None),
    ]
    mp_index = discovery.build_mp_dedup_index([], sub_hist, [], [], ignored_keys=["movie:777"])

    assert not discovery.is_already_known(
        discovery.DiscoveryCandidate(media_type="movie", tmdb_id=438631, title="沙丘", year="2021"),
        snap,
        mp_index,
    )
    assert discovery.is_already_known(
        discovery.DiscoveryCandidate(media_type="movie", tmdb_id=999, title="老男孩", year="2003"),
        snap,
        mp_index,
    )
    assert not discovery.is_already_known(
        discovery.DiscoveryCandidate(media_type="movie", tmdb_id=87516, title="老男孩", year="2013"),
        snap,
        mp_index,
    )
    # 长期忽略名单必须拦截
    assert discovery.is_already_known(
        discovery.DiscoveryCandidate(media_type="movie", tmdb_id=777, title="被删过的片", year="2024"),
        snap,
        mp_index,
    )


def test_detect_manual_deletion_and_find_stale_subscriptions():
    now = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
    plugin_history = [
        {
            "time": "2026-06-01 02:00:00",
            "media_type": "movie",
            "tmdb_id": 501,
            "title": "被手动删了",
            "status": "subscribed",
            "subscribe_id": 10,
        },
        {
            "time": "2026-06-01 02:00:00",
            "media_type": "movie",
            "tmdb_id": 502,
            "title": "已完成入库",
            "status": "subscribed",
            "subscribe_id": 11,
        },
        {
            "time": "2026-06-01 02:00:00",
            "media_type": "movie",
            "tmdb_id": 503,
            "title": "仍在订阅中",
            "status": "subscribed",
            "subscribe_id": 12,
        },
    ]
    active_subs = [
        # 超过 7 天且无下载记录的电影订阅 -> 僵尸订阅
        SimpleNamespace(id=12, type="电影", media_source="themoviedb", media_id="503", name="仍在订阅中", username="智能淘片", date="2026-06-01 02:00:00", state="R"),
        # 超过 7 天但已在 download_history 开始下载 -> 绝不误删
        SimpleNamespace(id=15, type="电影", media_source="themoviedb", media_id="504", name="慢速下载中", username="智能淘片", date="2026-06-01 02:00:00", state="R"),
        # 超过 7 天但用户手动暂停 (state=S) -> 绝不误删
        SimpleNamespace(id=16, type="电影", media_source="themoviedb", media_id="505", name="暂停中", username="智能淘片", date="2026-06-01 02:00:00", state="S"),
        # 超过 7 天但已经下载了部分集的剧集 -> 有进展，不应清理
        SimpleNamespace(id=13, type="电视剧", media_source="themoviedb", media_id="601", name="有进展剧", username="智能淘片", date="2026-06-01 02:00:00", total_episode=8, lack_episode=3, state="R"),
        # 超过 7 天但是真人用户自己的订阅 -> 绝不清理
        SimpleNamespace(id=14, type="电影", media_source="themoviedb", media_id="602", name="用户自订", username="豆瓣[JackeyXia]想看", date="2026-05-01 02:00:00", state="R"),
    ]
    dl_hist = [
        SimpleNamespace(type="电影", media_source="themoviedb", media_id="504", title="慢速下载中", year="2024", seasons=None),
    ]
    snap = discovery.MediaLibrarySnapshot(movie_tmdb_ids={502})

    rejected = discovery.detect_manually_deleted_keys(plugin_history, active_subs, [], dl_hist, snap)
    assert rejected == ["movie:501"]

    # 重置忽略名单后（ignored_reset_at 晚于旧记录），旧记录不应再次被写回忽略名单，也不应被 history 拦住
    assert discovery.detect_manually_deleted_keys(
        plugin_history, active_subs, [], dl_hist, snap, ignored_reset_at="2026-06-10 00:00:00"
    ) == []
    mp_after_reset = discovery.build_mp_dedup_index(
        [], [], [], plugin_history, ignored_keys=[], ignored_reset_at="2026-06-10 00:00:00"
    )
    assert not discovery.is_already_known(
        discovery.DiscoveryCandidate(media_type="movie", tmdb_id=501, title="被手动删了", year="2024"),
        snap,
        mp_after_reset,
    )

    stale = discovery.find_stale_plugin_subscriptions(
        active_subs,
        plugin_history,
        download_history=dl_hist,
        plugin_username="智能淘片",
        stale_days=7,
        now_utc=now,
    )
    assert [s.id for s in stale] == [12]


def test_duplicate_item_id_across_main_and_excluded_virtual_library():
    # 同一 item_id 同时出现在主库与被排除的虚拟库（今日推荐）时，不得重复计数且保留种子资格
    library_items = [
        {
            "Id": "m_shared",
            "Type": "Movie",
            "Name": "沙丘",
            "ProductionYear": 2021,
            "_LibraryId": "lib_main",
            "ProviderIds": {"Tmdb": "438631"},
            "Genres": ["科幻"],
        },
        {
            "Id": "m_shared",
            "Type": "Movie",
            "Name": "沙丘",
            "ProductionYear": 2021,
            "_LibraryId": "lib_virtual_daily",
            "ProviderIds": {"Tmdb": "438631"},
            "Genres": ["科幻"],
        },
    ]
    snap = discovery.build_library_snapshot(
        library_items,
        {"u1": {"played": [library_items[0]], "favorite": [], "resumable": []}},
        seed_excluded_library_ids={"lib_virtual_daily"},
        restrict_signals_to_library=True,
    )
    assert snap.total_movies == 1
    assert [s.tmdb_id for s in snap.watched_movies] == [438631]


# ------------------------------------------------------------------
# 3. 完结单季短剧、豆瓣门槛、AI 解析回退与评分
# ------------------------------------------------------------------


def test_ended_short_series_douban_gate_and_llm_parse():
    ok, eps, imdb = discovery.validate_ended_short_series(
        {
            "status": "Ended",
            "number_of_seasons": 1,
            "number_of_episodes": 12,
            "external_ids": {"imdb_id": None},
            "imdb_id": "TT7654321",
        },
        max_short_episodes=16,
    )
    assert ok is True and eps == 12 and imdb == "tt7654321"
    assert discovery.validate_ended_short_series({"status": "Ended", "number_of_seasons": True, "number_of_episodes": 8}, 16)[0] is False

    cfg = discovery.DiscoveryConfig(min_rating=7.5, min_votes=150)
    today = date(2026, 6, 1)
    # 豆瓣高分华语片（TMDB 仅 40 人打分）应放行
    douban_cand = discovery.DiscoveryCandidate(
        media_type="movie",
        tmdb_id=301,
        title="高分华语片",
        year="2024",
        channel="douban",
        vote_average=7.3,
        vote_count=40,
        douban_rating=8.4,
        release_date="2024-10-01",
    )
    assert discovery.validate_release_and_quality(douban_cand, cfg, today=today) is True

    # matched_users 去重集合计数，不会被重复种子吹大
    c1 = discovery.DiscoveryCandidate(media_type="movie", tmdb_id=10, title="A", year="2024", matched_users={"u1", "u2"}, score=9.0)
    c2 = discovery.DiscoveryCandidate(media_type="movie", tmdb_id=10, title="A", year="2024", matched_users={"u2", "u3"}, score=8.5)
    c3 = discovery.DiscoveryCandidate(media_type="movie", tmdb_id=11, title="B", year="2024", matched_users={"u1"}, score=8.8)
    shortlist = discovery.select_diverse_shortlist([c1, c2, c3], limit=5)
    assert shortlist[0].matched_user_count == 3

    picked = discovery.parse_llm_selection(
        '{"picks": [{"key": "movie:999", "reason": "幻觉"}, {"key": "movie:11", "reason": "口碑扎实"}]}',
        shortlist,
        daily_limit=2,
    )
    assert [p.candidate_key for p in picked] == ["movie:11", "movie:10"]
    assert picked[0].reason == "口碑扎实"


# ------------------------------------------------------------------
# 4. Emby 适配器（URL 规范化、禁代理、all 同步库、Fail-Closed、扩展注册）
# ------------------------------------------------------------------


def test_emby_provider_url_norm_all_sync_and_fail_closed():
    assert prov_emby.normalize_emby_base_url("192.168.33.120:8090") == "http://192.168.33.120:8090"
    assert prov_emby.normalize_emby_base_url("https://emby.example.com/emby/") == "https://emby.example.com"

    client = prov_emby.EmbyInventoryClient("192.168.33.120:8090/", "secret-emby-key")
    assert client._session.trust_env is False

    # 无 TotalRecordCount 时触达 max_pages 必须 Fail-Closed 抛错
    class _PageResp:
        status_code = 200

        @staticmethod
        def json():
            return {"Items": [{"Id": "1"}]}

    with patch.object(client._session, "get", return_value=_PageResp()):
        with pytest.raises(prov_base.ProviderScanError, match="分页上限"):
            client._get_paginated_items("/emby/Items", {}, page_size=1, max_pages=2)

    # sync_libraries 含 "all" 时不截断其他库；所有库被排除时必须 Fail-Closed 抛错
    seen_user_filters = []

    def _fake_get_json(path, params=None):
        if path == "/emby/Library/MediaFolders":
            return {"Items": [{"Id": "lib1", "Name": "电影"}, {"Id": "lib2", "Name": "剧集"}]}
        if path == "/emby/Users":
            return [
                {"Id": "u1", "Name": "Alice", "Policy": {"IsDisabled": False}},
                {"Id": "u2", "Name": "kids", "Policy": {"IsDisabled": False}},
            ]
        if path == "/emby/Items":
            lib_id = (params or {}).get("ParentId")
            if lib_id == "lib1":
                return {"Items": [{"Id": "m1", "Type": "Movie", "Name": "电影A", "ProductionYear": 2024, "ProviderIds": {"Tmdb": "1001"}}], "TotalRecordCount": 1}
            return {"Items": [{"Id": "s1", "Type": "Series", "Name": "剧A", "ProductionYear": 2024, "ProviderIds": {"Tmdb": "2001"}}], "TotalRecordCount": 1}
        if "/Users/" in path:
            p = params or {}
            assert "IsResumable" not in p  # Emby 4.8 会忽略裸 IsResumable=true，必须走 Filters=IsResumable
            seen_user_filters.append(p.get("Filters"))
        return {"Items": [], "TotalRecordCount": 0}

    with patch.object(client, "_get_json", side_effect=_fake_get_json):
        snap = client.scan_snapshot(
            server_name="Emby",
            options=prov_base.ProviderScanOptions(
                sync_libraries=("all", "lib1"),
                excluded_users=("kids",),
            ),
        )
        assert snap.movie_tmdb_ids == {1001}
        assert snap.tv_tmdb_ids == {2001}
        assert snap.user_count == 1  # kids 被排除
        assert set(seen_user_filters) == {"IsPlayed", "IsFavorite", "IsResumable"}

        with pytest.raises(prov_base.ProviderScanError, match="没有可用"):
            client.scan_snapshot(
                server_name="Emby",
                options=prov_base.ProviderScanOptions(excluded_libraries=("电影", "剧集")),
            )

    # 可插拔适配器注册验证
    assert "emby" in providers.list_supported_server_types()

    @providers.register_provider("jellyfin_test")
    class _DummyJellyfin(prov_base.MediaLibraryProvider):
        server_type = "jellyfin_test"
        display_name = "Jellyfin"

        def scan(self, *, server_name, service_info, options):
            return discovery.MediaLibrarySnapshot(server_type="jellyfin_test", server_name=server_name)

    try:
        assert isinstance(providers.get_provider("jellyfin_test"), _DummyJellyfin)
    finally:
        providers._PROVIDER_REGISTRY.pop("jellyfin_test", None)


# ------------------------------------------------------------------
# 5. SmartDiscover 主插件编排端到端测试（Stub MoviePilot v3 SDK）
# ------------------------------------------------------------------


def _load_smartdiscover_plugin_module():
    """构造最小 MoviePilot v3 SDK Stub 以便在无宿主环境下完整测试 SmartDiscover 编排逻辑。"""

    class MediaType(Enum):
        MOVIE = "电影"
        TV = "电视剧"

    class MediaSource(Enum):
        TMDB = "themoviedb"
        Douban = "douban"

    class MessageType(Enum):
        Subscribe = "订阅"

    class NotificationChannel(Enum):
        Telegram = "Telegram"

    class EventType(Enum):
        PluginAction = "plugin.action"
        TransferComplete = "transfer.complete"

    class _BasePlugin:
        def __init__(self):
            self._store = {}
            self.chain = MagicMock()
            self.posted_messages = []

        def get_data(self, key=None, plugin_id=None):
            return self._store.get(key)

        def save_data(self, key, value, plugin_id=None):
            self._store[key] = value

        def post_message(self, **kwargs):
            self.posted_messages.append(kwargs)

    class _EventManager:
        @staticmethod
        def register(_etype):
            def _dec(fn):
                return fn
            return _dec

    stub_modules = {}

    def _add_mod(name: str, **attrs):
        m = types.ModuleType(name)
        for k, v in attrs.items():
            setattr(m, k, v)
        stub_modules[name] = m
        return m

    _add_mod("apscheduler")
    _add_mod("apscheduler.triggers")
    _add_mod("apscheduler.triggers.cron", CronTrigger=MagicMock())
    _add_mod("apscheduler.triggers.interval", IntervalTrigger=MagicMock())
    _add_mod("app")
    _add_mod("app.application")
    _add_mod("app.application.subscription")
    _add_mod("app.application.subscription.delete", SubscribeDeletionActor=lambda **kw: SimpleNamespace(**kw))
    _add_mod("app.chain")
    _add_mod("app.chain.douban", DoubanChain=MagicMock())
    _add_mod("app.chain.media", MediaChain=MagicMock())
    _add_mod("app.chain.subscribe", SubscribeChain=MagicMock())
    _add_mod("app.chain.tmdb", TmdbChain=MagicMock())
    _add_mod("app.schemas")
    _add_mod(
        "app.schemas.types",
        EventType=EventType,
        MediaSource=MediaSource,
        MediaType=MediaType,
        MessageType=MessageType,
        NotificationChannel=NotificationChannel,
    )
    _add_mod("app.sdk")
    _add_mod("app.sdk.config", settings=SimpleNamespace(TZ="Asia/Shanghai"))
    _add_mod("app.sdk.events", Event=SimpleNamespace, eventmanager=_EventManager())
    _add_mod("app.sdk.logging", logger=MagicMock())
    _add_mod("app.sdk.plugin", _PluginBase=_BasePlugin)
    _add_mod(
        "app.sdk.queries",
        DownloadHistoryFilter=lambda **kw: kw,
        MAX_QUERY_PAGE_SIZE=200,
        QueryPageRequest=lambda **kw: SimpleNamespace(**kw),
        SubscriptionFilter=lambda **kw: kw,
        SubscriptionHistoryFilter=lambda **kw: kw,
        list_download_history=MagicMock(),
        list_subscription_history=MagicMock(),
        list_subscriptions=MagicMock(),
    )
    _add_mod("app.sdk.services", MediaServerHelper=MagicMock())

    # 加载 SmartDiscover 包
    pkg_name = "smartdiscover_e2e_pkg"
    with patch.dict(sys.modules, stub_modules):
        root_pkg = types.ModuleType(pkg_name)
        root_pkg.__path__ = [str(_PLUGIN_DIR)]  # type: ignore[attr-defined]
        sys.modules[pkg_name] = root_pkg

        prov_sub = types.ModuleType(f"{pkg_name}.providers")
        prov_sub.__path__ = [str(_PLUGIN_DIR / "providers")]  # type: ignore[attr-defined]
        sys.modules[f"{pkg_name}.providers"] = prov_sub

        disc_mod = _load_pkg_module(f"{pkg_name}.discovery", _PLUGIN_DIR / "discovery.py")
        _load_pkg_module(f"{pkg_name}.providers.base", _PLUGIN_DIR / "providers" / "base.py")
        _load_pkg_module(f"{pkg_name}.providers.emby", _PLUGIN_DIR / "providers" / "emby.py")
        _load_pkg_module(f"{pkg_name}.providers", _PLUGIN_DIR / "providers" / "__init__.py")
        plugin_mod = _load_pkg_module(f"{pkg_name}.__init__", _PLUGIN_DIR / "__init__.py")
        return plugin_mod, disc_mod, stub_modules


def test_smartdiscover_e2e_dry_run_subscribe_backfill_stale_cleanup_and_clone_ui():
    plugin_mod, disc_mod, _stubs = _load_smartdiscover_plugin_module()
    plugin = plugin_mod.SmartDiscover()
    plugin.init_plugin(
        {
            "enabled": True,
            "daily_limit": 2,
            "stale_days": 7,
            "include_douban": False,
            "include_trending": False,
            "include_next_seasons": True,
            "include_sequels": False,
            "include_movies": True,
            "include_short_series": False,
            "llm_enabled": False,
        }
    )

    # 1. 验证 init_plugin(None) 重置默认值，且不清除 stop_event
    plugin.stop_service()
    assert plugin._stop_event.is_set()
    plugin.init_plugin(None)
    assert plugin._enabled is False
    assert plugin._stop_event.is_set()

    # 重新启用配置
    plugin.init_plugin(
        {
            "enabled": True,
            "daily_limit": 2,
            "stale_days": 7,
            "include_douban": False,
            "include_trending": False,
            "include_next_seasons": True,
            "include_sequels": False,
            "include_movies": True,
            "include_short_series": False,
            "min_rating": 7.5,
            "min_votes": 100,
        }
    )

    # 构造媒体库快照：有 1 部已看电影 + 1 部仅收藏未看剧集（绝不能触发 next_season）
    snap = plugin_mod.MediaLibrarySnapshot(
        server_type="emby",
        server_name="EmbyMain",
        movie_tmdb_ids={100},
        tv_tmdb_ids={200},
        series_max_season={200: 1},
        watched_movies=[
            disc_mod.MediaSeed(
                media_type="movie", tmdb_id=100, title="种子片", year="2022", watched_users={"u1", "u2"}
            )
        ],
        watched_series=[
            disc_mod.MediaSeed(
                media_type="tv", tmdb_id=200, title="未看只收藏剧", year="2023", favorited_users={"u1"}
            )
        ],
        total_movies=1,
        total_series=1,
        user_count=2,
    )

    fake_provider = MagicMock()
    fake_provider.scan.return_value = snap
    fake_svc = SimpleNamespace(type="emby", config=SimpleNamespace(sync_libraries=[]))

    # 僵尸订阅 + 正常返回
    stale_sub = SimpleNamespace(
        id=99,
        type="电影",
        media_source="themoviedb",
        media_id="888",
        name="老僵尸订阅",
        year="2020",
        username="智能淘片",
        date="2026-01-01 02:00:00",
        vote=7.8,
        season=None,
    )

    empty_page = SimpleNamespace(items=[], has_next=False)
    subs_page = SimpleNamespace(items=[stale_sub], has_next=False)

    # TMDB 推荐返回 3 部电影：第 1 部在 add 时返回「已存在」，第 2、3 部成功 -> 顺位补齐到 daily_limit=2！
    rec_movies = [
        {
            "id": 301,
            "media_type": "movie",
            "title": "候选一",
            "release_date": "2024-01-01",
            "vote_average": 8.6,
            "vote_count": 2000,
            "poster_path": "/p301.jpg",
        },
        {
            "id": 302,
            "media_type": "movie",
            "title": "候选二",
            "release_date": "2024-02-01",
            "vote_average": 8.4,
            "vote_count": 1800,
            "poster_path": "/p302.jpg",
        },
        {
            "id": 303,
            "media_type": "movie",
            "title": "候选三",
            "release_date": "2024-03-01",
            "vote_average": 8.2,
            "vote_count": 1500,
            "poster_path": "/p303.jpg",
        },
    ]

    tmdb_inst = MagicMock()
    tmdb_inst.movie_recommend.return_value = rec_movies
    tmdb_inst.tmdb_seasons.return_value = [
        SimpleNamespace(season_number=2, episode_count=10, air_date="2025-01-01", vote_average=8.0, overview="")
    ]

    sub_chain_inst = MagicMock()
    sub_chain_inst.add.side_effect = [
        (0, "订阅已存在"),
        (1002, "新增订阅成功"),
        (1003, "新增订阅成功"),
    ]

    delete_cmd = MagicMock()
    delete_cmd.execute.return_value = True

    @contextmanager
    def _delete_scope():
        yield delete_cmd

    plugin.chain.tmdb_info.return_value = {"adult": False, "external_ids": {"imdb_id": "tt0000001"}}
    plugin.chain.sync_subscription_delete_scope = _delete_scope

    with (
        patch.object(plugin, "_resolve_media_server", return_value=("EmbyMain", fake_svc, fake_provider, ())),
        patch.object(plugin_mod, "list_subscriptions", return_value=subs_page),
        patch.object(plugin_mod, "list_subscription_history", return_value=empty_page),
        patch.object(plugin_mod, "list_download_history", return_value=empty_page),
        patch.object(plugin_mod, "TmdbChain", return_value=tmdb_inst),
        patch.object(plugin_mod, "SubscribeChain", return_value=sub_chain_inst),
    ):
        # 2. 先试跑预览：不下单、不删僵尸订阅、不触发未看剧集的 tmdb_seasons
        dry_res = plugin.api_dry_run()
        assert dry_res["code"] == 0
        assert dry_res["dry_run"] is True
        assert len(dry_res["items"]) == 3
        assert sub_chain_inst.add.call_count == 0
        assert delete_cmd.execute.call_count == 0
        assert tmdb_inst.tmdb_seasons.call_count == 0  # 未看收藏剧被正确跳过！

        # 3. 正式运行：清理 1 条僵尸订阅 + 第 1 部已存在不占额度，顺位补齐 302、303 共新增 2 部 + 带海报发通知
        live_res = plugin.api_run_now()
        assert live_res["code"] == 0
        assert live_res["added"] == 2
        assert live_res["cleaned_stale"] == 1
        assert delete_cmd.execute.call_count == 1
        assert "movie:888" in (plugin.get_data("ignored_keys") or [])
        assert len(plugin.posted_messages) == 1
        assert plugin.posted_messages[0]["image"] == "https://image.tmdb.org/t/p/w500/p302.jpg"

        # 4. 同日再次运行应命中每日上限，写入 last_status 提示
        second_res = plugin.api_run_now()
        assert second_res["code"] == 0
        assert second_res["added"] == 0
        assert "达到每日上限" in (plugin.get_data("last_status") or {}).get("message", "")

    # 5. 验证 get_page() 展示状态 VAlert 且使用动态 plugin_id（兼容克隆实例）
    class SmartDiscoverClone(plugin_mod.SmartDiscover):
        pass

    clone = SmartDiscoverClone()
    clone._store = dict(plugin._store)
    page_nodes = clone.get_page()
    assert page_nodes[0]["component"] == "VAlert"
    btn_card = page_nodes[1]["content"][0]["content"]
    assert btn_card[0]["events"]["click"]["api"] == "plugin/SmartDiscoverClone/dry_run"


def test_tag_sync_transfer_complete_emby_tagging_and_ttl_expiry():
    # 1. 测试 EmbyInventoryClient.find_item_by_tmdb + add_tag / remove_tag
    client = prov_emby.EmbyInventoryClient("http://127.0.0.1:8090", "secret-key")
    posts = []

    def _fake_get(path, params=None):
        assert path == "/emby/Items"
        assert (params or {}).get("AnyProviderIdEquals") == "tmdb.438631"
        return {"Items": [{"Id": "emby_42", "ProviderIds": {"Tmdb": "438631"}, "Tags": ["科幻"]}]}

    def _fake_post(path, body, **_kw):
        posts.append((path, body))
        return 204

    with (
        patch.object(client, "_get_json", side_effect=_fake_get),
        patch.object(client, "_post_json", side_effect=_fake_post),
    ):
        item = client.find_item_by_tmdb("movie", 438631)
        assert item is not None and item["Id"] == "emby_42"
        assert client.add_tag("emby_42", "智能淘片") is True
        assert client.remove_tag("emby_42", "智能淘片") is True
        assert posts == [
            ("/emby/Items/emby_42/Tags/Add", {"Tags": [{"Name": "智能淘片"}]}),
            ("/emby/Items/emby_42/Tags/Delete", {"Tags": [{"Name": "智能淘片"}]}),
        ]

    # 1b. 删除已不存在的 Emby 条目 (HTTP 404) 应返回 True，防止 tag_ledger 永久卡死重试
    class _Resp404:
        status_code = 404

    with patch.object(client._session, "post", return_value=_Resp404()):
        assert client.remove_tag("deleted_item_99", "智能淘片") is True

    # 2. 测试 plan_tag_sync_actions（新入库补打 + 8~14天老订阅不误丢 + next_season 必须等目标季到达 + 超过 14 天过期摘除）
    now = datetime(2026, 6, 20, 12, 0, tzinfo=timezone.utc)
    history = [
        {"time": "2026-06-10 02:00:00", "media_type": "movie", "tmdb_id": 501, "title": "十天前订阅刚入库", "status": "subscribed"},
        {"time": "2026-06-01 02:00:00", "media_type": "movie", "tmdb_id": 502, "title": "老淘片", "status": "subscribed"},
        {"time": "2026-06-19 02:00:00", "media_type": "tv", "tmdb_id": 701, "season": 2, "title": "追更第二季未到", "status": "subscribed"},
        {"time": "2026-06-19 02:00:00", "media_type": "tv", "tmdb_id": 702, "season": 2, "title": "追更第二季已到", "status": "subscribed"},
    ]
    tag_ledger = [
        {"server": "Emby", "item_id": "emby_old", "media_type": "movie", "tmdb_id": 502, "title": "老淘片", "tag": "智能淘片", "tagged_at": "2026-06-02 02:00:00"},
    ]
    lib_snap = discovery.MediaLibrarySnapshot(
        movie_tmdb_ids={501, 502},
        tv_tmdb_ids={701, 702},
        series_seasons={701: {1}, 702: {1, 2}},
        series_max_season={701: 1, 702: 2},
    )
    to_tag, to_untag, _kept = discovery.plan_tag_sync_actions(
        history, [], tag_ledger, library_snap=lib_snap, discovery_tag="智能淘片", tag_ttl_days=14, now_utc=now
    )
    assert sorted(x["tmdb_id"] for x in to_tag) == [501, 702]  # 701 只有第1季绝不提前打标；501 10天前订阅用当前时间入队
    assert all(x["queued_at"].startswith("2026-06-20") for x in to_tag)
    assert [x["item_id"] for x in to_untag] == ["emby_old"]

    # 3. 端到端测试 handle_transfer_complete -> 拒绝非 TMDB ID 撞车、拒绝过期记录、去重 12 集风暴
    plugin_mod, _disc_mod, _stubs = _load_smartdiscover_plugin_module()
    plugin = plugin_mod.SmartDiscover()
    plugin.init_plugin({"enabled": True, "discovery_tag": "智能淘片", "tag_ttl_days": 14})
    now_local_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    assert discovery.format_discovery_tag("智能淘片", "5人常看《仙逆》关联高分") == "智能淘片：5人常看《仙逆》关联高分"
    assert discovery.format_discovery_tag("智能淘片", "") == "智能淘片"
    assert len(discovery.format_discovery_tag("智能淘片", "一" * 60, max_reason_len=20)) <= len("智能淘片：") + 20

    plugin.save_data(
        "history",
        [
            {
                "time": now_local_str,
                "media_type": "movie",
                "tmdb_id": 601,
                "title": "新到影片",
                "reason": "喜欢《仙逆》的观众常看（8.2分）",
                "status": "subscribed",
            },
            {"time": "2025-01-01 02:00:00", "media_type": "movie", "tmdb_id": 602, "title": "很久前淘片", "status": "subscribed"},
        ],
    )
    plugin.save_data(
        "tag_ledger",
        [{"server": "Emby", "item_id": "emby_exp", "media_type": "movie", "tmdb_id": 600, "title": "过期影片", "tag": "智能淘片：旧依据", "tagged_at": "2026-01-01 02:00:00"}],
    )

    fake_provider = MagicMock()
    fake_provider.supports_tagging = True
    fake_provider.tag_item.return_value = "emby_601"
    fake_provider.untag_item.return_value = True
    fake_svc = SimpleNamespace(type="emby", config=SimpleNamespace(sync_libraries=[]))

    ev_douban_collision = SimpleNamespace(
        event_data=SimpleNamespace(
            mediainfo=SimpleNamespace(type="电影", tmdb_id=None, media_source="douban", media_id="601", title="豆瓣撞号片")
        )
    )
    ev_expired = SimpleNamespace(
        event_data=SimpleNamespace(
            mediainfo=SimpleNamespace(type="电影", tmdb_id=602, title="很久前淘片洗版")
        )
    )
    ev_ok = SimpleNamespace(
        event_data=SimpleNamespace(
            mediainfo=SimpleNamespace(type="电影", tmdb_id=601, title="新到影片")
        )
    )
    with patch.object(plugin, "_resolve_media_server", return_value=("Emby", fake_svc, fake_provider, ())):
        plugin.handle_transfer_complete(ev_douban_collision)
        plugin.handle_transfer_complete(ev_expired)
        assert fake_provider.tag_item.call_count == 0

        plugin.handle_transfer_complete(ev_ok)
        # 重复触发（例如多集或重整理）应直接命中 tag_ledger 短路，不再重复请求 Emby
        plugin.handle_transfer_complete(ev_ok)

    fake_provider.tag_item.assert_called_once_with(
        server_name="Emby",
        service_info=fake_svc,
        media_type="movie",
        tmdb_id=601,
        tag="智能淘片：喜欢《仙逆》的观众常看（8.2分）",
    )
    fake_provider.untag_item.assert_called_once_with(
        server_name="Emby", service_info=fake_svc, item_id="emby_exp", tag="智能淘片：旧依据"
    )
    ledger_after = plugin.get_data("tag_ledger") or []
    assert [e["item_id"] for e in ledger_after] == ["emby_601"]
    assert ledger_after[0]["tag"] == "智能淘片：喜欢《仙逆》的观众常看（8.2分）"
    assert (plugin.get_data("pending_tags") or []) == []
