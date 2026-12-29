"""MatureTagGuard 插件单元测试（覆盖纯逻辑分类、Emby 防竞态写入、FastAPI 鉴权与 Body 绑定、队列与并发）。"""

from __future__ import annotations

from enum import Enum
import importlib.util
import json
from pathlib import Path
import sys
import types
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

_PLUGIN_DIR = Path(__file__).resolve().parents[1] / "plugins.v3" / "maturetagguard"


def _load_pkg_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


_pkg = types.ModuleType("maturetagguard_testpkg")
_pkg.__path__ = [str(_PLUGIN_DIR)]  # type: ignore[attr-defined]
sys.modules["maturetagguard_testpkg"] = _pkg

classifier = _load_pkg_module("maturetagguard_testpkg.classifier", _PLUGIN_DIR / "classifier.py")
emby_tagger = _load_pkg_module("maturetagguard_testpkg.emby_tagger", _PLUGIN_DIR / "emby_tagger.py")


def _load_plugin_class():
    """注入轻量 MoviePilot SDK 与 apscheduler 桩模块并加载 MatureTagGuard 插件主类。"""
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
        def __init__(self, minutes=5, timezone=None):
            self.minutes = minutes
            self.timezone = timezone

    class _FakeEventType(Enum):
        TransferComplete = "transfer.complete"

    class _FakeMessageType(Enum):
        Plugin = "Plugin"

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

        def get_data(self, key: str):
            return self._store.get(key)

        def save_data(self, key: str, value):
            self._store[key] = value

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
    schemas_types_mod.MessageType = _FakeMessageType

    sdk_mod = types.ModuleType("app.sdk")
    sdk_cfg = types.ModuleType("app.sdk.config")
    sdk_cfg.settings = SimpleNamespace(
        TZ="Asia/Shanghai",
        TMDB_API_KEY="fake_tmdb_key_123456",
        TMDB_API_DOMAIN="api.themoviedb.org",
        PROXY=None,
        PROXY_HOST="",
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
        mod = _load_pkg_module("maturetagguard_testpkg.__init__", _PLUGIN_DIR / "__init__.py")
        return mod, mod.MatureTagGuard, _FakeEvent, _FakeMediaServerHelper
    finally:
        for k in stub_map:
            if saved_modules.get(k) is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = saved_modules[k]


# ------------------------------------------------------------------
# 1. classifier 纯逻辑测试
# ------------------------------------------------------------------


def test_make_and_parse_item_key_and_secret_sanitization():
    assert classifier.make_item_key("Movie", 1399, "101") == "movie:1399"
    assert classifier.make_item_key("Series", "1399", "102") == "tv:1399"
    assert classifier.make_item_key("Movie", None, "999") == "emby:999"
    assert classifier.make_item_key("Movie", True, "999") == "emby:999"
    assert classifier.make_item_key("Unknown", None, "") == ""

    assert classifier.parse_item_key("tv:1399") == ("tv", 1399, "")
    assert classifier.parse_item_key("movie:597") == ("movie", 597, "")
    assert classifier.parse_item_key("emby:41741") == ("", None, "41741")
    assert classifier.parse_item_key("invalid") == ("", None, "")

    raw = "Request failed for https://api.themoviedb.org/3/tv/1399?api_key=SECRET_ABC_999&token=XYZ_TOKEN"
    cleaned = classifier.sanitize_secret_text(raw, ["SECRET_ABC_999"])
    assert "SECRET_ABC_999" not in cleaned
    assert "XYZ_TOKEN" not in cleaned
    assert "api_key=***" in cleaned


def test_extract_tmdb_certs_movie_and_tv():
    movie_data = {
        "release_dates": {
            "results": [
                {"iso_3166_1": "US", "release_dates": [{"certification": "R"}, {"certification": "R"}]},
                {"iso_3166_1": "HK", "release_dates": [{"certification": "III"}]},
                {"iso_3166_1": "ZZ", "release_dates": [{"certification": "X"}]},
            ]
        }
    }
    assert classifier.extract_tmdb_certs("movie", movie_data) == {"US": ["R"], "HK": ["III"]}

    tv_data = {
        "content_ratings": {
            "results": [
                {"iso_3166_1": "US", "rating": "TV-MA"},
                {"iso_3166_1": "KR", "rating": "19"},
            ]
        }
    }
    assert classifier.extract_tmdb_certs("tv", tv_data) == {"US": ["TV-MA"], "KR": ["19"]}


def test_compact_prompt_prioritizes_maturity_keywords():
    brief = classifier.MediaItemBrief(
        emby_id="10",
        media_type="tv",
        title="权力的游戏",
        original_title="Game of Thrones",
        year=2011,
        tmdb_id=1399,
        official_rating="TV-MA",
        genres=["剧情", "奇幻"],
        overview="a" * 400,
    )
    enrich = classifier.TmdbEnrichment(
        keywords=[f"benign_{i}" for i in range(40)] + ["female nudity", "gore", "torture"],
        certs={"US": ["TV-MA"]},
        origin_country=["US"],
        original_language="en",
    )
    compact = classifier.build_compact_prompt_item(brief, enrich)
    assert compact["key"] == "tv:1399"
    assert compact["keywords"][:3] == ["female nudity", "gore", "torture"]
    assert len(compact["keywords"]) == 30
    assert compact["overview"].endswith("…") and len(compact["overview"]) == 321

    deep = classifier.build_compact_prompt_item(brief, enrich, deep=True)
    assert len(deep["keywords"]) == 43
    assert len(deep["overview"]) == 400 and not deep["overview"].endswith("…")


def test_parse_classification_response_strict_and_fail_closed():
    raw = """```json
    {
      "flagged": [
        {"key": "tv:1399", "tags": ["限制级-情色", "限制级-血腥", "非法标签"], "confidence": "confirmed", "reason": "多处正面露点与血腥断肢"},
        {"key": "tv:1399", "tags": ["限制级-情色"], "confidence": "confirmed", "reason": "重复项应忽略"},
        {"key": "movie:999999", "tags": ["限制级-情色"], "confidence": "confirmed", "reason": "未知 key 应忽略"},
        {"key": "movie:597", "tags": ["限制级-情色"], "confidence": "weird", "reason": "短暂素描露点"}
      ]
    }
    ```"""
    res = classifier.parse_classification_response(raw, valid_keys=["tv:1399", "movie:597"])
    assert len(res) == 2
    assert res[0].item_key == "tv:1399"
    assert res[0].tags == ["限制级-情色", "限制级-血腥"]
    assert res[0].confidence == "confirmed"
    assert res[1].item_key == "movie:597"
    assert res[1].confidence == "borderline"

    # 显式空数组允许
    assert classifier.parse_classification_response('{"flagged": []}', valid_keys=["tv:1399"]) == []

    # P1-3: 缺少 flagged 字段必须 fail-closed 报错，不能静默视为全部干净
    with pytest.raises(ValueError, match="flagged"):
        classifier.parse_classification_response('{"results": []}', valid_keys=["tv:1399"])
    with pytest.raises(ValueError, match="flagged"):
        classifier.parse_classification_response('{"error": "rate_limit"}', valid_keys=["tv:1399"])


def test_normalize_import_ledger_entry_rejects_malformed():
    good = classifier.normalize_import_ledger_entry("tv:1399", {"title": "权力的游戏", "status": "tagged", "tags": ["限制级-情色"]})
    assert good is not None
    assert good["key"] == "tv:1399"
    assert good["media_type"] == "tv"
    assert good["tmdb_id"] == 1399
    assert good["source"] == "seed"

    # 非法 status / 裸字符串 tags 必须拒绝
    assert classifier.normalize_import_ledger_entry("tv:1399", {"status": "unknown"}) is None
    assert classifier.normalize_import_ledger_entry("tv:1399", {"status": "tagged", "tags": "限制级-情色"}) is None


def test_filter_unreviewed_items_handles_whitelist_blacklist_and_lost_tags():
    items = [
        classifier.MediaItemBrief(emby_id="1", media_type="tv", title="权力的游戏", tmdb_id=1399, existing_tags=[]),
        classifier.MediaItemBrief(emby_id="2", media_type="tv", title="鬼灭之刃", tmdb_id=85937, existing_tags=[]),
        classifier.MediaItemBrief(emby_id="3", media_type="movie", title="新片A", tmdb_id=1001, existing_tags=[]),
        classifier.MediaItemBrief(emby_id="4", media_type="movie", title="新片A多版本", tmdb_id=1001, existing_tags=[]),
        classifier.MediaItemBrief(emby_id="5", media_type="movie", title="安全老片", tmdb_id=2002, existing_tags=[]),
        classifier.MediaItemBrief(emby_id="6", media_type="movie", title="黑名单片", tmdb_id=3003, existing_tags=[]),
    ]
    ledger = {
        "tv:1399": {"status": "tagged", "tags": ["限制级-情色", "限制级-血腥"]},
        "movie:2002": {"status": "clean", "tags": []},
    }
    whitelist = {"tv:85937"}
    blacklist = {"movie:3003": {"tags": ["限制级-情色"]}}
    unreviewed, sync_needed = classifier.filter_unreviewed_items(
        items,
        ledger=ledger,
        whitelist=whitelist,
        blacklist=blacklist,
        managed_tags={"限制级-情色", "限制级-血腥"},
    )
    assert [x.item_key for x in unreviewed] == ["movie:1001"]
    assert [(x.item_key, tags) for x, tags in sync_needed] == [
        ("tv:1399", ["限制级-情色", "限制级-血腥"]),
        ("movie:3003", ["限制级-情色"]),
    ]


# ------------------------------------------------------------------
# 2. EmbyTagClient 防竞态写入、撤标复验与文件夹缓存测试
# ------------------------------------------------------------------


def test_normalize_emby_base_url():
    assert emby_tagger.normalize_emby_base_url("192.168.33.120:8090") == "http://192.168.33.120:8090"
    assert emby_tagger.normalize_emby_base_url("http://192.168.33.120:8090/emby/") == "http://192.168.33.120:8090"
    assert emby_tagger.normalize_emby_base_url("https://emby.example.com/") == "https://emby.example.com"


def test_apply_tags_and_lock_preserves_existing_and_retries_on_race():
    client = emby_tagger.EmbyTagClient("192.168.33.120:8090", "secret_key_123456")
    assert client._session.trust_env is False
    client._admin_user_id = "admin1"

    state = {
        "Id": "28118",
        "Name": "权力的游戏",
        "TagItems": [{"Name": "智能淘片", "Id": 1}],
        "Tags": ["智能淘片"],
        "LockedFields": ["Genres"],
        "LockData": False,
    }
    post_calls = []
    get_count = {"n": 0}

    def fake_get(path, params=None):
        get_count["n"] += 1
        if get_count["n"] == 2:
            return {
                "Id": "28118",
                "Name": "权力的游戏",
                "TagItems": [{"Name": "智能淘片", "Id": 1}],
                "Tags": ["智能淘片"],
                "LockedFields": ["Genres"],
                "LockData": False,
            }
        return json.loads(json.dumps(state))

    def fake_post(path, payload):
        post_calls.append(json.loads(json.dumps(payload)))
        state.clear()
        state.update(payload)
        return 204

    with patch.object(client, "_get_json", side_effect=fake_get), patch.object(
        client, "_post_json", side_effect=fake_post
    ), patch("time.sleep", return_value=None):
        tags, locked = client.apply_tags_and_lock(
            "28118",
            ["限制级-情色", "限制级-血腥"],
            lock_tags_field=True,
            verify_delay=0.1,
            max_retries=2,
        )

    assert len(post_calls) == 2
    assert "智能淘片" in tags and "限制级-情色" in tags and "限制级-血腥" in tags
    assert locked == ["Genres", "Tags"]
    assert state["LockData"] is False
    client.close()


def test_remove_tags_retries_on_race_and_keeps_other_tags():
    client = emby_tagger.EmbyTagClient("http://192.168.33.120:8090", "secret_key_123456")
    client._admin_user_id = "admin1"
    state = {
        "Id": "28118",
        "TagItems": [{"Name": "智能淘片"}, {"Name": "限制级-情色"}, {"Name": "限制级-血腥"}],
        "Tags": ["智能淘片", "限制级-情色", "限制级-血腥"],
        "LockedFields": ["Genres", "Tags"],
        "LockData": False,
    }
    get_count = {"n": 0}
    post_calls = []

    def fake_get(path, params=None):
        get_count["n"] += 1
        # 第 1 次撤标后复验（第 2 次 GET）模拟 MediaInfoKeeper 把限制级标签写回
        if get_count["n"] == 2:
            return {
                "Id": "28118",
                "TagItems": [{"Name": "智能淘片"}, {"Name": "限制级-情色"}],
                "Tags": ["智能淘片", "限制级-情色"],
                "LockedFields": ["Genres", "Tags"],
                "LockData": False,
            }
        return json.loads(json.dumps(state))

    def fake_post(path, payload):
        post_calls.append(json.loads(json.dumps(payload)))
        state.clear()
        state.update(payload)
        return 204

    with patch.object(client, "_get_json", side_effect=fake_get), patch.object(
        client, "_post_json", side_effect=fake_post
    ), patch("time.sleep", return_value=None):
        after_tags = client.remove_tags("28118", ["限制级-情色", "限制级-血腥"], verify_delay=0.1, max_retries=2)

    assert len(post_calls) == 2
    assert after_tags == ["智能淘片"]
    assert state["LockedFields"] == ["Genres", "Tags"]
    client.close()


# ------------------------------------------------------------------
# 3. MatureTagGuard 主插件流程、FastAPI 鉴权/Body 绑定与并发安全测试
# ------------------------------------------------------------------


def test_fastapi_admin_auth_and_json_body_binding():
    """P0-1 & P1-1 实测：验证 PageRender.vue 的 POST JSON Body 绑定以及非管理员 403 拦截。"""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    mod, PluginCls, _FakeEvent, _ = _load_plugin_class()
    p = PluginCls()
    p.init_plugin({"enabled": True})
    p.save_data("ledger", {"tv:1399": {"key": "tv:1399", "title": "权力的游戏", "status": "tagged", "tags": ["限制级-情色"]}})

    app = FastAPI()
    for route in p.get_api():
        app.add_api_route(
            route["path"],
            route["endpoint"],
            methods=route["methods"],
            dependencies=route.get("dependencies"),
        )

    fake_client = MagicMock()
    fake_client.find_items_by_tmdb.return_value = [
        classifier.MediaItemBrief(emby_id="28118", media_type="tv", title="权力的游戏", tmdb_id=1399)
    ]
    fake_client.remove_tags.return_value = []

    def fake_verify_token(request, response, jwt_token=None, api_key=None, api_token=None):
        if jwt_token == "admin-jwt" or api_key == "admin-key":
            return SimpleNamespace(super_user=True, username="admin")
        if jwt_token == "kid-jwt":
            return SimpleNamespace(super_user=False, username="yuanwenqi")
        from fastapi import HTTPException

        raise HTTPException(status_code=401, detail="Unauthorized")

    tc = TestClient(app)
    with patch.object(mod, "_import_host_security", return_value=fake_verify_token), patch.object(
        p, "_create_emby_client", return_value=(fake_client, "Emby主库")
    ):
        # 1) 未认证 -> 401
        r_unauth = tc.post("/mark_item", json={"key": "tv:1399", "action": "whitelist"})
        assert r_unauth.status_code == 401

        # 2) 普通非管理员用户 -> 403 拒绝越权撤标
        r_kid = tc.post(
            "/mark_item",
            headers={"Authorization": "Bearer kid-jwt"},
            json={"key": "tv:1399", "action": "whitelist"},
        )
        assert r_kid.status_code == 403
        fake_client.remove_tags.assert_not_called()

        def _assert_v3_envelope(resp_body: dict, expected_success: bool) -> dict:
            assert set(resp_body.keys()) == {"success", "message", "data"}
            assert isinstance(resp_body["success"], bool) and resp_body["success"] is expected_success
            assert isinstance(resp_body["message"], str)
            return resp_body

        # 3) 管理员通过 PageRender.vue 风格的 POST JSON Body 调用 -> 200 成功撤标
        r_admin = tc.post(
            "/mark_item",
            headers={"Authorization": "Bearer admin-jwt"},
            json={"key": "tv:1399", "action": "whitelist"},
        )
        assert r_admin.status_code == 200
        _assert_v3_envelope(r_admin.json(), True)
        fake_client.remove_tags.assert_called_once()
        assert "tv:1399" in p.get_data("whitelist")

        # 4) 管理员通过 Query 参数调用 unwhitelist（不访问 Emby）-> 200 成功
        r_unwl = tc.post("/mark_item?key=tv:1399&action=unwhitelist", headers={"X-API-KEY": "admin-key"})
        assert r_unwl.status_code == 200
        _assert_v3_envelope(r_unwl.json(), True)
        assert "tv:1399" not in p.get_data("whitelist")

        # 4b) 参数无效返回严格 3 键失败信封
        r_bad = tc.post("/mark_item", headers={"X-API-KEY": "admin-key"}, json={"key": "", "action": "bad"})
        assert r_bad.status_code == 200
        _assert_v3_envelope(r_bad.json(), False)

        # 5) 管理员通过 import_ledger 导入（包含非法记录）-> 校验并过滤非法记录，返回严格 3 键信封
        r_imp = tc.post(
            "/import_ledger",
            headers={"X-API-KEY": "admin-key"},
            json={
                "ledger": {
                    "tv:1399": {"title": "权力的游戏", "status": "tagged", "tags": ["限制级-情色"]},
                    "movie:bad": {"status": "invalid_status", "tags": "not-a-list"},
                },
                "whitelist": ["tv:85937"],
            },
        )
        assert r_imp.status_code == 200
        body = _assert_v3_envelope(r_imp.json(), True)
        assert body["data"]["added_ledger"] == 1
        assert body["data"]["skipped_invalid"] == 1

        # 6) 试跑与正式巡检接口同样返回严格 3 键信封
        fake_client.list_library_items.return_value = []
        r_dry = tc.post("/dry_run", headers={"X-API-KEY": "admin-key"})
        assert r_dry.status_code == 200
        _assert_v3_envelope(r_dry.json(), True)
        r_scan = tc.post("/scan_now", headers={"X-API-KEY": "admin-key"})
        assert r_scan.status_code == 200
        _assert_v3_envelope(r_scan.json(), True)


def test_mark_item_handles_unindexed_key_and_stale_404():
    """P1-2: 导入/未建档 key 也能通过 key 解析查 Emby；旧 emby_id 404 不阻塞白名单放行。"""
    _mod, PluginCls, _FakeEvent, _ = _load_plugin_class()
    p = PluginCls()
    p.init_plugin({"enabled": True})
    p.save_data("ledger", {"movie:41741": {"key": "movie:41741", "emby_id": "stale_999", "status": "tagged"}})

    fake_client = MagicMock()
    # find_items_by_tmdb 查不到时回退到 stale_999 并抛 404 -> whitelist 仍应成功
    fake_client.find_items_by_tmdb.return_value = []
    fake_client.remove_tags.side_effect = emby_tagger.EmbyItemNotFoundError("404")

    with patch.object(p, "_create_emby_client", return_value=(fake_client, "Emby主库")):
        res = p.api_mark_item(payload={"key": "movie:41741", "action": "whitelist"})
    assert set(res.keys()) == {"success", "message", "data"}
    assert res["success"] is True and isinstance(res["message"], str)
    assert "movie:41741" in p.get_data("whitelist")

    # unwhitelist 根本不连 Emby
    with patch.object(p, "_create_emby_client", side_effect=AssertionError("unwhitelist 不应连接 Emby")):
        res2 = p.api_mark_item(payload={"key": "movie:41741", "action": "unwhitelist"})
    assert set(res2.keys()) == {"success", "message", "data"}
    assert res2["success"] is True and isinstance(res2["message"], str)


def test_transfer_complete_enqueue_and_dedup():
    _mod, PluginCls, FakeEvent, _ = _load_plugin_class()
    p = PluginCls()
    p.init_plugin({"enabled": True, "transfer_delay_seconds": 60})
    p.save_data("ledger", {"movie:100": {"status": "clean"}})
    p.save_data("whitelist", ["tv:200"])

    p.handle_transfer_complete(FakeEvent({"mediainfo": SimpleNamespace(type="电影", tmdb_id=100, title="老片")}))
    p.handle_transfer_complete(FakeEvent({"mediainfo": SimpleNamespace(type="电视剧", tmdb_id=200, title="白名单剧")}))
    p.handle_transfer_complete(FakeEvent({"mediainfo": SimpleNamespace(type="电视剧", tmdb_id=300, title="新剧")}))
    p.handle_transfer_complete(FakeEvent({"mediainfo": SimpleNamespace(type="电视剧", tmdb_id=300, title="新剧")}))

    queue = p.get_data("pending_queue") or []
    assert len(queue) == 1
    assert queue[0]["key"] == "tv:300"


def test_pending_queue_empty_poll_preserves_error_alert_and_keeps_failed_writes():
    """P1-4: Emby 尚未扫到时不覆盖 last_status 告警；Emby 写失败或 LLM 失败时队列条目不丢失。"""
    mod, PluginCls, _FakeEvent, _ = _load_plugin_class()
    p = PluginCls()
    p.init_plugin({"enabled": True, "transfer_delay_seconds": 60})
    p.save_data("last_status", {"time": "2026-12-23 04:00:00", "level": "error", "message": "旧告警"})
    now = mod._now_ts()
    p.save_data(
        "pending_queue",
        [{"key": "movie:550", "media_type": "movie", "tmdb_id": 550, "title": "搏击俱乐部", "queued_at_ts": now - 200, "attempts": 0}],
    )

    fake_client = MagicMock()
    fake_client.find_items_by_tmdb.return_value = []
    with patch.object(p, "_create_emby_client", return_value=(fake_client, "Emby主库")):
        r_empty = p.process_pending_queue()
    assert r_empty["processed"] == 0
    assert p.get_data("last_status")["level"] == "error"  # 告警未被空轮询冲掉
    assert p.get_data("pending_queue")[0]["attempts"] == 1

    # 扫到了但写入 Emby 失败 -> 不应移出队列
    fake_client.find_items_by_tmdb.return_value = [
        classifier.MediaItemBrief(emby_id="55", media_type="movie", title="搏击俱乐部", year=1999, tmdb_id=550)
    ]
    fake_client.apply_tags_and_lock.side_effect = emby_tagger.EmbyGuardError("Emby 写入超时")
    with patch.object(p, "_create_emby_client", return_value=(fake_client, "Emby主库")), patch.object(
        p, "_classify_batch", return_value=[classifier.ClassifyResult("movie:550", ["限制级-情色"], "confirmed", "大尺度")]
    ):
        p.process_pending_queue()
    assert len(p.get_data("pending_queue")) == 1  # 未落账所以保留在队列中重试


def test_concurrent_manual_whitelist_not_clobbered_by_inflight_scan():
    """P2-1: 扫描等待大模型期间管理员手动加入白名单，批次返回后不得回写覆盖或再打标。"""
    _mod, PluginCls, _FakeEvent, _ = _load_plugin_class()
    p = PluginCls()
    p.init_plugin({"enabled": True, "notify": False})

    brief = classifier.MediaItemBrief(emby_id="11", media_type="tv", title="权力的游戏", year=2011, tmdb_id=1399)
    fake_client = MagicMock()
    fake_client.list_library_items.return_value = [brief]

    def fake_classify(batch, cfg):
        # 模拟等待大模型期间管理员手动加入白名单
        p.save_data("whitelist", ["tv:1399"])
        p.save_data("ledger", {"tv:1399": {"key": "tv:1399", "status": "whitelisted", "source": "manual", "tags": []}})
        return [classifier.ClassifyResult("tv:1399", ["限制级-情色"], "confirmed", "露点")]

    with patch.object(p, "_create_emby_client", return_value=(fake_client, "Emby主库")), patch.object(
        p, "_classify_batch", side_effect=fake_classify
    ):
        res = p.execute_scan(dry_run=False)

    assert res["success"] is True
    fake_client.apply_tags_and_lock.assert_not_called()
    assert p.get_data("ledger")["tv:1399"]["status"] == "whitelisted"
    assert p.get_data("ledger")["tv:1399"]["source"] == "manual"


def test_dry_run_preview_renders_table_and_no_wipe_button():
    _mod, PluginCls, _FakeEvent, _ = _load_plugin_class()
    p = PluginCls()
    p.init_plugin({"enabled": True, "cron": "0 4 * * *"})

    fake_items = [
        classifier.MediaItemBrief(emby_id="11", media_type="tv", title="权力的游戏", year=2011, tmdb_id=1399),
        classifier.MediaItemBrief(emby_id="12", media_type="movie", title="泰坦尼克号", year=1997, tmdb_id=597),
    ]
    fake_client = MagicMock()
    fake_client.list_library_items.return_value = fake_items
    fake_results = [
        classifier.ClassifyResult("tv:1399", ["限制级-情色", "限制级-血腥"], "confirmed", "正面露点与血腥断肢"),
        classifier.ClassifyResult("movie:597", ["限制级-情色"], "borderline", "短暂素描露点"),
    ]
    with patch.object(p, "_create_emby_client", return_value=(fake_client, "Emby主库")), patch.object(
        p, "_classify_batch", return_value=fake_results
    ):
        dry = p.execute_scan(dry_run=True)
    assert dry["success"] is True and dry["tagged_count"] == 1 and dry["borderline_count"] == 1
    assert not p.get_data("ledger")

    page = p.get_page()
    assert page[0]["component"] == "VRow" and len(page[0]["content"]) == 4
    page_json = json.dumps(page, ensure_ascii=False)
    assert "权力的游戏" in page_json
    assert "泰坦尼克号" in page_json
    assert "清空台账" not in page_json
    assert "reset_ledger" not in page_json


def test_v110_custom_llm_model_and_thinking_level():
    import asyncio
    mod, PluginCls, _FakeEvent, _ = _load_plugin_class()
    p = PluginCls()

    # 1. Config normalization: VCombobox dict + invalid thinking_level fallback to "auto"
    p.init_plugin({
        "enabled": True,
        "llm_model": {"title": "gemini-2.5-flash", "value": "gemini-2.5-flash"},
        "llm_thinking_level": "invalid_level",
    })
    cfg = p._snapshot_config()
    assert cfg.llm_model == "gemini-2.5-flash"
    assert cfg.llm_thinking_level == "auto"

    p.init_plugin({"enabled": True, "llm_model": "gpt-5-mini", "llm_thinking_level": "low"})
    cfg2 = p._snapshot_config()
    assert cfg2.llm_model == "gpt-5-mini"
    assert cfg2.llm_thinking_level == "low"

    # 2. _invoke_host_llm forwards model & thinking_level to LLMHelper.get_llm (and omits model when blank)
    recorded_kwargs = []

    class _FakeLLM:
        async def ainvoke(self, messages):
            return SimpleNamespace(content="OK")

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
        asyncio.run(PluginCls._invoke_host_llm("sys", "user", model="gpt-5-mini", thinking_level="low"))
        asyncio.run(PluginCls._invoke_host_llm("sys", "user", model="", thinking_level="auto"))
    finally:
        for k, prev in saved.items():
            if prev is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = prev

    assert recorded_kwargs[0] == {"streaming": False, "thinking_level": "low", "model": "gpt-5-mini"}
    assert recorded_kwargs[1] == {"streaming": False, "thinking_level": "auto"}

    # 3. get_form includes VCombobox llm_model & VSelect llm_thinking_level with discovered models
    with patch.object(mod, "_discover_host_llm_models", return_value=(["gpt-5", "gpt-5-mini"], "gpt-5")):
        form, defaults = p.get_form()
    form_json = json.dumps(form, ensure_ascii=False)
    assert '"model": "llm_model"' in form_json
    assert '"model": "llm_thinking_level"' in form_json
    assert "gpt-5-mini" in form_json
    assert defaults["llm_model"] == ""
    assert defaults["llm_thinking_level"] == "auto"

    # 4. Direct test of _discover_host_llm_models(): runtime-setting miss falls back to settings,
    #    non-list/bool items are ignored, and failures are negatively cached without retrying immediately
    mod._HOST_LLM_MODELS_CACHE.clear()
    calls = {"n": 0}
    responses = [
        [{"id": "gpt-5"}, {"id": True}, True, "claude-4", None],
        "not-a-list-string",
    ]

    class _FakeModelDiscoveryHelper:
        async def get_models(self, **kwargs):
            calls["n"] += 1
            resp = responses.pop(0) if responses else RuntimeError("offline")
            if isinstance(resp, Exception):
                raise resp
            return resp

    fake_rt_settings = types.ModuleType("app.runtime.settings")
    # Simulate runtime override missing -> returns passed default sentinel!
    fake_rt_settings.get_runtime_setting = lambda key, default=None: default
    fake_helper_mod2 = types.ModuleType("app.agent.llm.helper")
    fake_helper_mod2.LLMHelper = _FakeModelDiscoveryHelper
    saved2 = {
        k: sys.modules.get(k)
        for k in ("app.runtime", "app.runtime.settings", "app.agent", "app.agent.llm", "app.agent.llm.helper")
    }
    sys.modules["app.runtime"] = types.ModuleType("app.runtime")
    sys.modules["app.runtime.settings"] = fake_rt_settings
    sys.modules["app.agent"] = types.ModuleType("app.agent")
    sys.modules["app.agent.llm"] = types.ModuleType("app.agent.llm")
    sys.modules["app.agent.llm.helper"] = fake_helper_mod2
    try:
        with patch.object(mod, "settings", SimpleNamespace(LLM_PROVIDER="openai", LLM_MODEL="default-m", LLM_BASE_URL="https://gw.example/v1")):
            items1, def_m = mod._discover_host_llm_models(extra_model="custom-m")
            assert def_m == "default-m"
            assert items1 == ["default-m", "custom-m", "gpt-5", "claude-4"]
            assert "True" not in items1
            assert calls["n"] == 1
            # Second call hits positive cache
            items2, _ = mod._discover_host_llm_models()
            assert items2 == ["default-m", "gpt-5", "claude-4"]
            assert calls["n"] == 1

            # Non-list response is safely ignored and negatively cached
            mod._HOST_LLM_MODELS_CACHE.clear()
            items3, _ = mod._discover_host_llm_models()
            assert items3 == ["default-m"]
            assert calls["n"] == 2
            items4, _ = mod._discover_host_llm_models()
            assert items4 == ["default-m"]
            assert calls["n"] == 2  # negative cache hit!

            # Exception response is also negatively cached
            mod._HOST_LLM_MODELS_CACHE.clear()
            items5, _ = mod._discover_host_llm_models()
            assert items5 == ["default-m"]
            assert calls["n"] == 3
            items6, _ = mod._discover_host_llm_models()
            assert items6 == ["default-m"]
            assert calls["n"] == 3
    finally:
        mod._HOST_LLM_MODELS_CACHE.clear()
        for k, prev in saved2.items():
            if prev is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = prev


def test_v120_deep_verify_borderline_and_high_risk_recall():
    # 1. has_mature_risk_signals 精准识别高风险信号，不误触发合家欢 PG 片
    safe_family = classifier.MediaItemBrief(
        emby_id="1", media_type="movie", title="寻梦环游记", year=2017, tmdb_id=354912,
        official_rating="PG", genres=["动画", "家庭"],
    )
    assert classifier.has_mature_risk_signals(safe_family, classifier.TmdbEnrichment(keywords=["music", "family"])) is False

    r_rated = classifier.MediaItemBrief(
        emby_id="2", media_type="movie", title="某R级片", year=2022, tmdb_id=1002,
        official_rating="R", genres=["剧情"],
    )
    assert classifier.has_mature_risk_signals(r_rated, None) is True

    unrated_horror = classifier.MediaItemBrief(
        emby_id="3", media_type="movie", title="某港台恐怖片", year=1998, tmdb_id=1003,
        official_rating="", genres=["恐怖"],
    )
    assert classifier.has_mature_risk_signals(unrated_horror, None) is True

    kw_risk = classifier.MediaItemBrief(
        emby_id="4", media_type="movie", title="老片", year=1985, tmdb_id=1004,
        official_rating="PG-13", genres=["爱情"],
    )
    assert classifier.has_mature_risk_signals(kw_risk, classifier.TmdbEnrichment(keywords=["female nudity"])) is True

    # 2. parse_deep_verify_response 区分 clean / confirmed / borderline / 解析失败
    res_c, ok_c = classifier.parse_deep_verify_response('{"verdict": "clean", "tags": [], "reason": "仅粗口无露点"}', item_key="movie:1")
    assert res_c is None and ok_c is True
    res_ok, ok_ok = classifier.parse_deep_verify_response(
        '{"verdict": "confirmed", "tags": ["限制级-情色"], "reason": "明确正面露点"}', item_key="movie:1"
    )
    assert ok_ok is True and res_ok is not None and res_ok.confidence == "confirmed" and res_ok.tags == ["限制级-情色"]
    res_bad, ok_bad = classifier.parse_deep_verify_response("NOT JSON", item_key="movie:1")
    assert res_bad is None and ok_bad is False

    # 3. _classify_batch 二次深审：
    #    - borderline 片经二次深审升级为 confirmed
    #    - 批量漏检的高风险 R 级片经二次深审兜底抓回 confirmed
    #    - 普通 PG 合家欢片不触发多余二次深审
    mod, PluginCls, _FakeEvent, _FakeMSH = _load_plugin_class()
    p = PluginCls()
    p.init_plugin({"enabled": True, "enable_deep_verify": True, "enable_web_search": True})
    cfg = p._snapshot_config()
    assert cfg.batch_size == 8 and cfg.enable_deep_verify is True and cfg.enable_web_search is True

    it_safe = classifier.MediaItemBrief(emby_id="1", media_type="movie", title="寻梦环游记", year=2017, tmdb_id=354912, official_rating="PG", genres=["动画"])
    it_border = classifier.MediaItemBrief(emby_id="2", media_type="movie", title="寄生虫", year=2019, tmdb_id=496243, official_rating="R", genres=["剧情"])
    it_missed = classifier.MediaItemBrief(emby_id="3", media_type="movie", title="奥本海默", original_title="Oppenheimer", year=2023, tmdb_id=872585, official_rating="R", genres=["剧情"])

    llm_replies = [
        # Pass 1 批量初审：把寄生虫判 borderline，漏掉了奥本海默
        json.dumps({"flagged": [{"key": "movie:496243", "tags": ["限制级-情色"], "confidence": "borderline", "reason": "沙发床戏"}]}, ensure_ascii=False),
        # Pass 2 针对寄生虫：确认属于边界无需升级，判 clean（仅穿衣亲密）
        json.dumps({"verdict": "clean", "tags": [], "reason": "无明确露点，属边界以下"}, ensure_ascii=False),
        # Pass 2 针对漏检的奥本海默：抓回 confirmed 露点！
        json.dumps({"verdict": "confirmed", "tags": ["限制级-情色"], "reason": "正片包含多处明确正面露点"}, ensure_ascii=False),
    ]
    web_called = []

    async def _fake_invoke(sys_p, user_p, **_kw):
        return llm_replies.pop(0)

    with (
        patch.object(mod, "fetch_tmdb_enrichment", return_value=classifier.TmdbEnrichment()),
        patch.object(p, "_search_parents_guide_web", side_effect=lambda it: web_called.append(it.title) or [{"title": "IMDb", "snippet": "nudity"}]),
        patch.object(p, "_invoke_host_llm", side_effect=_fake_invoke),
    ):
        final = p._classify_batch([it_safe, it_border, it_missed], cfg)

    assert web_called == ["寄生虫", "奥本海默"]  # 寻梦环游记未触发二次深审
    assert len(final) == 1
    assert final[0].item_key == "movie:872585" and final[0].confidence == "confirmed" and final[0].tags == ["限制级-情色"]

    # 4. 冷审回归：国家前缀分级、非美分级、情色伦理类型识别；词边界不误伤 comic strip/bloodline/murder；
    #    contradictory clean+tags 判 parsed_ok=False；Bearer/URL 脱敏；
    #    Pass 2 失败/解析错/连续报错跳过的高风险片绝不落账为 clean！
    for cert_val in ("US-R", "HK-III", "TW-18+", "TW-限制級", "JP-R18+", "KR-18", "AU-MA15+", "FSK-18", "청소년관람불가", "R15+"):
        assert classifier.has_mature_risk_signals(
            classifier.MediaItemBrief(emby_id="x", media_type="movie", title="T", official_rating=cert_val)
        ) is True, f"应识别高风险分级: {cert_val}"

    assert classifier.has_mature_risk_signals(
        classifier.MediaItemBrief(emby_id="x", media_type="movie", title="T", genres=["伦理"])
    ) is True

    benign_kw_item = classifier.MediaItemBrief(emby_id="b", media_type="movie", title="史努比", official_rating="US-PG", genres=["喜剧"])
    assert classifier.has_mature_risk_signals(
        benign_kw_item,
        classifier.TmdbEnrichment(keywords=["comic strip", "bloodline", "drugstore", "murder", "love affair", "sexism"]),
    ) is False

    bad_clean, bad_clean_ok = classifier.parse_deep_verify_response(
        '{"verdict": "clean", "tags": ["限制级-情色"], "reason": "矛盾"}', item_key="movie:9"
    )
    assert bad_clean is None and bad_clean_ok is False

    red = classifier.sanitize_secret_text("http://u:pwd@1.2.3.4:7890 Authorization: Bearer sk-secret999")
    assert "pwd" not in red and "sk-secret999" not in red

    # H3: Pass 2 连续异常后，被跳过的第 3 部高风险片不得永久落账为 clean，而普通 PG 片正常落账 clean
    p2 = PluginCls()
    p2.init_plugin({"enabled": True, "enable_deep_verify": True, "enable_web_search": False, "notify": False})
    r1 = classifier.MediaItemBrief(emby_id="11", media_type="movie", title="R片1", year=2024, tmdb_id=2001, official_rating="US-R")
    r2 = classifier.MediaItemBrief(emby_id="12", media_type="movie", title="R片2", year=2024, tmdb_id=2002, official_rating="HK-III")
    r3 = classifier.MediaItemBrief(emby_id="13", media_type="movie", title="R片3", year=2024, tmdb_id=2003, official_rating="JP-R18+")
    safe1 = classifier.MediaItemBrief(emby_id="14", media_type="movie", title="合家欢", year=2024, tmdb_id=2004, official_rating="US-PG")

    call_n = {"n": 0}

    async def _pass1_ok_pass2_bad(sys_p, user_p, **_kw):
        call_n["n"] += 1
        if call_n["n"] == 1:
            return '{"flagged": []}'
        if call_n["n"] == 2:
            return "BROKEN JSON"  # parsed_ok=False 必须计入 deep_errors
        raise RuntimeError("http://a:topsecret@proxy:8080 429")

    fake_client = MagicMock()
    with (
        patch.object(mod, "fetch_tmdb_enrichment", return_value=classifier.TmdbEnrichment()),
        patch.object(p2, "_invoke_host_llm", side_effect=_pass1_ok_pass2_bad),
    ):
        summary = p2._review_and_apply_items(fake_client, [r1, r2, r3, safe1], p2._snapshot_config(), dry_run=False, trigger="manual")
    assert call_n["n"] == 3  # Pass 1 + 2 次 Pass 2 失败后短路，不再调第 3 次 Pass 2
    ledger2 = p2.get_data("ledger") or {}
    assert "movie:2004" in ledger2 and ledger2["movie:2004"]["status"] == "clean"
    assert "movie:2001" not in ledger2
    assert "movie:2002" not in ledger2
    assert "movie:2003" not in ledger2
    assert summary["clean_count"] == 1




