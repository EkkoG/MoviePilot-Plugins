"""SeedEvictor 插件单元测试（覆盖跨客户端物理文件组归并、硬门槛保护、价值评分、水位线熔断、原子删除与 FastAPI 鉴权/三键信封）。"""

from __future__ import annotations

from enum import Enum
import importlib.util
from pathlib import Path
import sys
import types
from types import SimpleNamespace
from unittest.mock import MagicMock

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

_PLUGIN_DIR = Path(__file__).resolve().parents[1] / "plugins.v3" / "seedevictor"


def _load_pkg_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


_pkg = types.ModuleType("seedevictor_testpkg")
_pkg.__path__ = [str(_PLUGIN_DIR)]  # type: ignore[attr-defined]
sys.modules["seedevictor_testpkg"] = _pkg

engine = _load_pkg_module("seedevictor_testpkg.engine", _PLUGIN_DIR / "engine.py")
adapter_mod = _load_pkg_module("seedevictor_testpkg.downloader_adapter", _PLUGIN_DIR / "downloader_adapter.py")


def _load_plugin_class():
    """注入轻量 MoviePilot v3 SDK 桩模块并加载 SeedEvictor 主类。"""
    saved = {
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

    class _FakeMessageType(Enum):
        Plugin = "Plugin"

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

    class _FakeDownloaderHelper:
        _services = {}

        def get_services(self):
            return self._services

    aps_mod = types.ModuleType("apscheduler")
    aps_trig = types.ModuleType("apscheduler.triggers")
    aps_cron = types.ModuleType("apscheduler.triggers.cron")
    aps_cron.CronTrigger = _FakeCronTrigger

    app_mod = types.ModuleType("app")
    schemas_mod = types.ModuleType("app.schemas")
    schemas_types_mod = types.ModuleType("app.schemas.types")
    schemas_types_mod.MessageType = _FakeMessageType

    sdk_mod = types.ModuleType("app.sdk")
    sdk_cfg = types.ModuleType("app.sdk.config")
    sdk_cfg.settings = SimpleNamespace(TZ="Asia/Shanghai")
    sdk_log = types.ModuleType("app.sdk.logging")
    sdk_log.logger = _FakeLogger()
    sdk_plugin = types.ModuleType("app.sdk.plugin")
    sdk_plugin._PluginBase = _FakePluginBase
    sdk_services = types.ModuleType("app.sdk.services")
    sdk_services.DownloaderHelper = _FakeDownloaderHelper
    sdk_security = types.ModuleType("app.sdk.security")

    def _default_verify_token(request=None, response=None, jwt_token=None, api_key=None, api_token=None):
        if api_key == "ADMIN_KEY":
            return SimpleNamespace(super_user=True, username="admin")
        if api_key == "USER_KEY":
            return SimpleNamespace(super_user=False, username="guest")
        from fastapi import HTTPException
        raise HTTPException(status_code=401, detail="Unauthorized")

    sdk_security.verify_token = _default_verify_token

    stub_map = {
        "apscheduler": aps_mod,
        "apscheduler.triggers": aps_trig,
        "apscheduler.triggers.cron": aps_cron,
        "app": app_mod,
        "app.schemas": schemas_mod,
        "app.schemas.types": schemas_types_mod,
        "app.sdk": sdk_mod,
        "app.sdk.config": sdk_cfg,
        "app.sdk.logging": sdk_log,
        "app.sdk.plugin": sdk_plugin,
        "app.sdk.services": sdk_services,
        "app.sdk.security": sdk_security,
    }
    sys.modules.update(stub_map)

    try:
        mod = _load_pkg_module("seedevictor_testpkg.__init__", _PLUGIN_DIR / "__init__.py")
        return mod, mod.SeedEvictor, _FakeDownloaderHelper
    finally:
        for k in stub_map:
            if saved.get(k) is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = saved[k]


def _make_torrent(**kwargs):
    defaults = dict(
        downloader_name="qb",
        client_type="qbittorrent",
        torrent_id="h1",
        name="Movie.2024.2160p.mkv",
        save_path="/vol1/downloads",
        content_path="/vol1/downloads/Movie.2024.2160p.mkv",
        size_bytes=50 * engine.GIB,
        progress=1.0,
        state="stalledUP",
        tracker_host="t.audiences.me",
        site_name="观众",
        tags=("MOVIEPILOT", "已整理"),
        seeding_days=60.0,
        added_days=60.0,
        idle_days=30.0,
        ratio=0.5,
        uploaded_bytes=25 * engine.GIB,
        seeder_count=20,
        is_dead_tracker=False,
        dead_reason="",
        is_missing_data=False,
        files=(),
    )
    defaults.update(kwargs)
    return engine.TorrentRecord(**defaults)


# ------------------------------------------------------------------
# 1. 引擎核心逻辑测试：归组、硬门槛、评分、单站规则、双水位线与熔断
# ------------------------------------------------------------------


def test_parse_site_rules_and_matching():
    raw = """
    # 注释行
    观众: min_days=45, weight=1.8
    猫站：protect
    tjupt.org: days=60, w=2.0
    无效行没有冒号
    """
    rules, warnings = engine.parse_site_rules(raw)
    assert len(rules) == 3
    assert len(warnings) == 1

    r1 = engine.match_site_rule("观众", "t.audiences.me", rules)
    assert r1 is not None and r1.min_seed_days == 45.0 and r1.weight == 1.8 and not r1.protected

    r2 = engine.match_site_rule("猫站", "tracker.pterclub.net", rules)
    assert r2 is not None and r2.protected is True

    r3 = engine.match_site_rule("北洋园", "tracker-public.tjupt.org", rules)
    assert r3 is not None and r3.min_seed_days == 60.0 and r3.weight == 2.0


def test_grouping_merges_cross_seed_and_parent_child_but_keeps_sibling_episodes_separate():
    cfg = engine.EvictionConfig(min_seed_days=30.0, min_idle_days=15.0)
    torrents = [
        # 跨客户端同文件辅种（qB + TR） -> 必须合并为 1 组
        _make_torrent(
            downloader_name="qb", torrent_id="cross1", site_name="观众",
            content_path="/vol1/downloads/CrossShow", size_bytes=40 * engine.GIB, seeding_days=40.0,
        ),
        _make_torrent(
            downloader_name="tr", client_type="transmission", torrent_id="cross2", site_name="猫站",
            content_path="/vol1/downloads/CrossShow", size_bytes=40 * engine.GIB, seeding_days=10.0,
            tags=(),  # TR 辅种无已整理标签，但同组 qB 有，且 TR 做种仅 10 天 -> 全组被 H&R 保护！
        ),
        # 同一剧集目录下的两个独立单集 -> 必须保持 2 个独立组！
        _make_torrent(
            torrent_id="ep1", name="E01.mp4",
            content_path="/vol1/downloads/AnimeDir/E01.mp4", size_bytes=2 * engine.GIB,
        ),
        _make_torrent(
            torrent_id="ep2", name="E02.mp4",
            content_path="/vol1/downloads/AnimeDir/E02.mp4", size_bytes=2 * engine.GIB,
        ),
        # 父目录整季包 + 子文件单集 -> 严格父子包含必须合并为 1 组，防止删父目录波及子种子！
        _make_torrent(
            torrent_id="pack", name="SeasonDir",
            content_path="/vol1/downloads/SeasonDir", size_bytes=100 * engine.GIB,
        ),
        _make_torrent(
            torrent_id="pack_ep", name="S01E01.mkv",
            content_path="/vol1/downloads/SeasonDir/S01E01.mkv", size_bytes=5 * engine.GIB,
            tags=("保种",),  # 子种子有保种标签 -> 合并后的整组也必须被保护！
        ),
        # 缺少本地数据的旧盘失效种 -> 应被忽略计数，不参与归组
        _make_torrent(
            downloader_name="tr", client_type="transmission", torrent_id="ghost1",
            content_path="/vol1/downloads/CrossShow", is_missing_data=True,
        ),
    ]

    groups, ignored = engine.group_torrents(torrents, cfg)
    assert ignored == 1
    assert len(groups) == 4  # CrossShow, ep1, ep2, SeasonDir

    by_key = {g.group_key: g for g in groups}
    assert "/vol1/downloads/CrossShow" in by_key
    cross = by_key["/vol1/downloads/CrossShow"]
    assert cross.clients == ("qb", "tr")
    assert set(cross.sites) == {"观众", "猫站"}
    assert cross.phys_bytes == 40 * engine.GIB
    assert cross.has_organized is True
    assert cross.eligible is False  # TR 侧仅做种 10 天 < 30 天
    assert "做种未满" in cross.block_reason

    assert "/vol1/downloads/AnimeDir/E01.mp4" in by_key
    assert "/vol1/downloads/AnimeDir/E02.mp4" in by_key
    assert by_key["/vol1/downloads/AnimeDir/E01.mp4"].eligible is True
    assert by_key["/vol1/downloads/AnimeDir/E02.mp4"].eligible is True

    season = by_key["/vol1/downloads/SeasonDir"]
    assert len(season.torrents) == 2
    assert season.phys_bytes == 100 * engine.GIB
    assert season.eligible is False
    assert "保护标签" in season.block_reason


def test_scoring_order_and_dead_tracker_tier0():
    cfg = engine.EvictionConfig(min_seed_days=30.0, min_idle_days=15.0)
    torrents = [
        # 1. 死种（应排第 1，score=-1.0，即便体积很小且做种不满 30 天）
        _make_torrent(
            torrent_id="dead", content_path="/vol1/downloads/Dead.mkv",
            size_bytes=2 * engine.GIB, seeding_days=5.0, idle_days=2.0,
            is_dead_tracker=True, dead_reason="torrent not registered",
        ),
        # 2. 单站超大长期僵尸包（应排第 2）
        _make_torrent(
            torrent_id="huge_cold", content_path="/vol1/downloads/HugeCold",
            size_bytes=200 * engine.GIB, seeding_days=180.0, idle_days=150.0, uploaded_bytes=0,
        ),
        # 3. 同体积多站辅种（3 站 -> 得分应远高于单站同体积包）
        _make_torrent(
            torrent_id="multi1", content_path="/vol1/downloads/Multi",
            site_name="观众", size_bytes=200 * engine.GIB, seeding_days=180.0, idle_days=150.0, uploaded_bytes=0,
        ),
        _make_torrent(
            torrent_id="multi2", content_path="/vol1/downloads/Multi",
            site_name="猫站", size_bytes=200 * engine.GIB, seeding_days=180.0, idle_days=150.0, uploaded_bytes=0,
        ),
        _make_torrent(
            torrent_id="multi3", content_path="/vol1/downloads/Multi",
            site_name="憨憨", size_bytes=200 * engine.GIB, seeding_days=180.0, idle_days=150.0, uploaded_bytes=0,
        ),
        # 4. 小体积稀缺孤种（seeder_count=2，得分最高，排最后）
        _make_torrent(
            torrent_id="scarce", content_path="/vol1/downloads/Scarce.mkv",
            size_bytes=10 * engine.GIB, seeding_days=90.0, idle_days=20.0, seeder_count=2, uploaded_bytes=20 * engine.GIB,
        ),
    ]

    plan = engine.plan_eviction(torrents, cfg, current_free_gb=1000.0)
    names = [g.display_name for g in plan.eligible_groups]
    assert names == ["Dead.mkv", "HugeCold", "Multi", "Scarce.mkv"]
    assert plan.eligible_groups[0].score == -1.0


def test_watermark_hysteresis_and_circuit_breakers():
    cfg = engine.EvictionConfig(
        trigger_free_gb=1500.0,
        target_free_gb=3000.0,
        max_evict_gb_per_run=500.0,
        max_evict_groups_per_run=2,
        min_seed_days=30.0,
        min_idle_days=15.0,
    )
    torrents = [
        _make_torrent(torrent_id=f"t{i}", content_path=f"/vol1/downloads/Item{i}", size_bytes=200 * engine.GIB)
        for i in range(5)
    ]

    # 高于触发水位 -> 不触发淘汰，但仍完整产出 eligible_groups 供预览
    plan_ok = engine.plan_eviction(torrents, cfg, current_free_gb=1800.0)
    assert plan_ok.triggered is False
    assert len(plan_ok.selected_groups) == 0
    assert len(plan_ok.eligible_groups) == 5

    # 低于触发水位 -> 触发，但受 max_evict_groups_per_run=2 & max_evict_gb_per_run=500 熔断限制（仅选 2 组 = 400 GiB）
    plan_trig = engine.plan_eviction(torrents, cfg, current_free_gb=1200.0)
    assert plan_trig.triggered is True
    assert len(plan_trig.selected_groups) == 2
    assert plan_trig.planned_free_gb == pytest.approx(400.0, abs=0.1)

    # 无法获取剩余空间 -> 绝不触发
    plan_none = engine.plan_eviction(torrents, cfg, current_free_gb=None)
    assert plan_none.triggered is False
    assert len(plan_none.selected_groups) == 0


def test_unready_content_path_equal_save_path_is_isolated():
    """content_path == save_path 的未就绪任务绝不可合并同 save_path 下其他正常任务，且不可被淘汰。"""
    cfg = engine.EvictionConfig(min_seed_days=0.0, min_idle_days=0.0)
    torrents = [
        _make_torrent(
            torrent_id="unready", content_path="/vol1/downloads", save_path="/vol1/downloads",
            progress=1.0, state="stalledUP",
        ),
        _make_torrent(
            torrent_id="normal", content_path="/vol1/downloads/Normal.mkv", save_path="/vol1/downloads",
        ),
    ]
    groups, _ = engine.group_torrents(torrents, cfg)
    assert len(groups) == 2
    unready_g = next(g for g in groups if g.torrents[0].torrent_id == "unready")
    assert unready_g.eligible is False


# ------------------------------------------------------------------
# 2. 下载器适配器原子删除与防竞态测试
# ------------------------------------------------------------------


def test_adapter_atomic_evict_deletes_non_last_without_files_then_last_with_files():
    qb_inst = MagicMock()
    tr_inst = MagicMock()
    qb_inst.get_torrents.return_value = ([{"hash": "h_qb", "state": "stalledUP", "tags": "已整理", "progress": 1.0}], False)
    tr_inst.get_torrents.return_value = (
        [SimpleNamespace(fields={"status": 6, "rateUpload": 0, "labels": ["已整理"], "percentDone": 1.0})],
        False,
    )
    qb_inst.delete_torrents.return_value = True
    tr_inst.delete_torrents.return_value = True

    selected = [("qb", "qbittorrent", qb_inst), ("tr", "transmission", tr_inst)]
    adapter = adapter_mod.UnifiedDownloaderAdapter(services={})

    t_qb = _make_torrent(downloader_name="qb", torrent_id="h_qb", content_path="/vol1/downloads/SharedShow")
    t_tr = _make_torrent(downloader_name="tr", client_type="transmission", torrent_id="h_tr", content_path="/vol1/downloads/SharedShow")
    cfg = engine.EvictionConfig()
    groups, _ = engine.group_torrents([t_qb, t_tr], cfg)
    assert len(groups) == 1

    ok, msg = adapter.evict_group(groups[0], selected, cfg)
    assert ok is True
    assert "2 个任务" in msg
    # 按排序 qb 在前 (delete_file=False), tr 在后 (delete_file=True)
    qb_inst.delete_torrents.assert_called_once_with(delete_file=False, ids="h_qb")
    tr_inst.delete_torrents.assert_called_once_with(delete_file=True, ids="h_tr")


def test_adapter_aborts_before_deleting_files_when_toctou_detects_protect_tag():
    qb_inst = MagicMock()
    qb_inst.get_torrents.return_value = ([{"hash": "h1", "state": "stalledUP", "tags": "已整理,保种", "progress": 1.0}], False)
    selected = [("qb", "qbittorrent", qb_inst)]
    adapter = adapter_mod.UnifiedDownloaderAdapter(services={})

    t1 = _make_torrent(torrent_id="h1", tags=("已整理",))
    cfg = engine.EvictionConfig()
    groups, _ = engine.group_torrents([t1], cfg)

    ok, msg = adapter.evict_group(groups[0], selected, cfg)
    assert ok is False
    assert "保护标签" in msg
    qb_inst.delete_torrents.assert_not_called()


def test_adapter_fail_closed_when_any_downloader_errors():
    qb_inst = MagicMock()
    qb_inst.get_torrents.return_value = ([], False)
    tr_inst = MagicMock()
    tr_inst.trc = None
    tr_inst.get_torrents.return_value = (None, True)

    services = {
        "qb": SimpleNamespace(type="qbittorrent", instance=qb_inst),
        "tr": SimpleNamespace(type="transmission", instance=tr_inst),
    }
    adapter = adapter_mod.UnifiedDownloaderAdapter(services=services, host_site_map={})
    with pytest.raises(adapter_mod.DownloaderAdapterError):
        adapter.fetch_all_torrents()

    # 若 trc 存在但 RPC 抛异常，同样必须 fail-closed
    tr_inst2 = MagicMock()
    tr_inst2.trc.get_torrents.side_effect = RuntimeError("rpc timeout")
    adapter2 = adapter_mod.UnifiedDownloaderAdapter(
        services={"qb": SimpleNamespace(type="qbittorrent", instance=qb_inst), "tr": SimpleNamespace(type="transmission", instance=tr_inst2)},
        host_site_map={},
    )
    with pytest.raises(adapter_mod.DownloaderAdapterError):
        adapter2.fetch_all_torrents()


# ------------------------------------------------------------------
# 3. FastAPI 路由鉴权、严格三键信封、安全开关与台账保护测试
# ------------------------------------------------------------------


def _build_test_client(mod, plugin_cls, dl_helper_cls, dry_run_only=True):
    def _fake_verify_token(request=None, response=None, jwt_token=None, api_key=None, api_token=None):
        if api_key == "ADMIN_KEY":
            return SimpleNamespace(super_user=True, username="admin")
        if api_key == "USER_KEY":
            return SimpleNamespace(super_user=False, username="guest")
        from fastapi import HTTPException
        raise HTTPException(status_code=401, detail="Unauthorized")

    mod._import_host_security = lambda: _fake_verify_token
    qb_inst = MagicMock()
    qb_inst.get_torrents.return_value = (
        [
            {
                "hash": "abc123",
                "name": "ColdShow.S01.2160p",
                "save_path": "/vol1/downloads",
                "content_path": "/vol1/downloads/ColdShow.S01.2160p",
                "size": 120 * engine.GIB,
                "progress": 1.0,
                "state": "stalledUP",
                "tracker": "https://t.audiences.me/announce?passkey=SECRET_PASSKEY_123",
                "tags": "MOVIEPILOT, 已整理",
                "seeding_time": 90 * 86400,
                "added_on": 1700000000,
                "last_activity": 1700000000,
                "ratio": 0.2,
                "uploaded": 24 * engine.GIB,
                "num_complete": 15,
            }
        ],
        False,
    )
    qb_inst.qbc = MagicMock()
    qb_inst.qbc.sync_maindata.return_value = {"server_state": {"free_space_on_disk": 1000 * engine.GIB}}
    qb_inst.delete_torrents.return_value = True

    dl_helper_cls._services = {"qb": SimpleNamespace(type="qbittorrent", instance=qb_inst)}

    plugin = plugin_cls()
    plugin.init_plugin(
        {
            "enabled": True,
            "dry_run_only": dry_run_only,
            "trigger_free_gb": 1500,
            "target_free_gb": 3000,
            "min_seed_days": 30,
            "min_idle_days": 15,
        }
    )

    app = FastAPI()
    for route in plugin.get_api():
        app.add_api_route(
            route["path"],
            route["endpoint"],
            methods=route["methods"],
            dependencies=route.get("dependencies"),
        )
    return TestClient(app), plugin, qb_inst


def test_fastapi_auth_and_strict_3_key_envelope_and_dry_run_safety():
    mod, plugin_cls, dl_helper_cls = _load_plugin_class()
    client, plugin, qb_inst = _build_test_client(mod, plugin_cls, dl_helper_cls, dry_run_only=True)

    # 非管理员/未认证拒绝
    assert client.post("/preview").status_code == 401
    assert client.post("/preview", headers={"X-API-KEY": "USER_KEY"}).status_code == 403

    # 管理员只读预演：严格三键信封 + 绝不泄露 passkey
    r = client.post("/preview", headers={"X-API-KEY": "ADMIN_KEY"})
    assert r.status_code == 200
    body = r.json()
    assert set(body.keys()) == {"success", "message", "data"}
    assert body["success"] is True
    assert "SECRET_PASSKEY_123" not in r.text
    assert body["data"]["preview"]["eligible_count"] == 1
    assert body["data"]["preview"]["planned_count"] == 1

    # dry_run_only=True 时点按水位执行绝不真删
    r_exec = client.post("/execute", headers={"X-API-KEY": "ADMIN_KEY"})
    assert r_exec.status_code == 200
    b_exec = r_exec.json()
    assert set(b_exec.keys()) == {"success", "message", "data"}
    assert b_exec["data"]["executed"] is False
    qb_inst.delete_torrents.assert_not_called()

    # dry_run_only=True 时单组淘汰同样被安全锁拦截
    r_one = client.post(
        "/evict_one",
        headers={"X-API-KEY": "ADMIN_KEY"},
        json={"group_key": "/vol1/downloads/ColdShow.S01.2160p"},
    )
    assert r_one.status_code == 200
    assert set(r_one.json().keys()) == {"success", "message", "data"}
    assert r_one.json()["success"] is False
    qb_inst.delete_torrents.assert_not_called()

    # 渲染 Vuetify 页面无异常，按钮使用 plugin_id
    page = plugin.get_page()
    assert isinstance(page, list) and len(page) >= 3


def test_fastapi_execute_protect_and_clear_preview_preserves_ledger():
    mod, plugin_cls, dl_helper_cls = _load_plugin_class()
    client, plugin, qb_inst = _build_test_client(mod, plugin_cls, dl_helper_cls, dry_run_only=False)

    # 1. 加入永久保护白名单后，execute 不得删除该组
    r_prot = client.post(
        "/toggle_protect",
        headers={"X-API-KEY": "ADMIN_KEY"},
        json={"group_key": "/vol1/downloads/ColdShow.S01.2160p", "name": "ColdShow.S01.2160p", "action": "protect"},
    )
    assert r_prot.status_code == 200
    assert set(r_prot.json().keys()) == {"success", "message", "data"}
    assert r_prot.json()["success"] is True

    r_exec1 = client.post("/execute", headers={"X-API-KEY": "ADMIN_KEY"})
    assert r_exec1.status_code == 200
    assert r_exec1.json()["data"]["executed"] is False
    qb_inst.delete_torrents.assert_not_called()

    # 2. 移出保护白名单后再执行 -> 成功删除并写入持久化台账
    r_unprot = client.post(
        "/toggle_protect",
        headers={"X-API-KEY": "ADMIN_KEY"},
        json={"group_key": "/vol1/downloads/ColdShow.S01.2160p", "action": "unprotect"},
    )
    assert r_unprot.json()["success"] is True

    r_exec2 = client.post("/execute", headers={"X-API-KEY": "ADMIN_KEY"})
    assert r_exec2.status_code == 200
    b2 = r_exec2.json()
    assert set(b2.keys()) == {"success", "message", "data"}
    assert b2["success"] is True
    assert b2["data"]["executed"] is True
    assert b2["data"]["evicted_count"] == 1
    qb_inst.delete_torrents.assert_called_once_with(delete_file=True, ids="abc123")
    assert len(plugin.get_data("eviction_history")) == 1

    # 3. 清空临时预演绝不影响淘汰历史台账与白名单
    plugin.save_data("protected_groups", {"/vol1/downloads/KeepMe": {"name": "KeepMe"}})
    r_clr = client.post("/clear_preview", headers={"X-API-KEY": "ADMIN_KEY"})
    assert r_clr.status_code == 200
    assert set(r_clr.json().keys()) == {"success", "message", "data"}
    assert plugin.get_data("last_preview") == {}
    assert len(plugin.get_data("eviction_history")) == 1
    assert "/vol1/downloads/KeepMe" in plugin.get_data("protected_groups")


# ------------------------------------------------------------------
# 4. 独立冷审回归测试（覆盖 P0/P1/P2/P3 全部边界场景）
# ------------------------------------------------------------------


def test_parent_child_containment_immune_to_dot_dash_space_siblings():
    """同级文件名含 '.'/'-'/空格（ASCII 排在 '/' 之前）不得打断父子目录归并。"""
    cfg = engine.EvictionConfig(min_seed_days=30.0, min_idle_days=15.0)
    torrents = [
        _make_torrent(torrent_id="a", content_path="/vol1/downloads/Dune", size_bytes=80 * engine.GIB),
        _make_torrent(torrent_id="b", content_path="/vol1/downloads/Dune.2021.mkv", size_bytes=20 * engine.GIB),
        _make_torrent(torrent_id="b2", content_path="/vol1/downloads/Dune-Special", size_bytes=10 * engine.GIB),
        _make_torrent(torrent_id="b3", content_path="/vol1/downloads/Dune Part2.mkv", size_bytes=15 * engine.GIB),
        _make_torrent(
            torrent_id="c",
            content_path="/vol1/downloads/Dune/S01E01.mkv",
            size_bytes=5 * engine.GIB,
            tags=("保种",),
        ),
    ]
    groups, _ = engine.group_torrents(torrents, cfg)
    assert len(groups) == 4  # {a, c}, {b}, {b2}, {b3}
    by_key = {g.group_key: g for g in groups}
    dune_grp = by_key["/vol1/downloads/Dune"]
    assert {m.torrent_id for m in dune_grp.torrents} == {"a", "c"}
    assert dune_grp.eligible is False
    assert "保护标签" in dune_grp.block_reason
    assert by_key["/vol1/downloads/Dune.2021.mkv"].eligible is True

    # 即使子种子的 save_path 直接指向父种子的 content_path（或更深子目录），仍必须安全合并
    nested_torrents = [
        _make_torrent(
            torrent_id="pack",
            save_path="/vol1/downloads",
            content_path="/vol1/downloads/Show.S01",
            size_bytes=100 * engine.GIB,
        ),
        _make_torrent(
            torrent_id="ep_in_pack_sp",
            save_path="/vol1/downloads/Show.S01",
            content_path="/vol1/downloads/Show.S01/E01.mkv",
            size_bytes=5 * engine.GIB,
            tags=("保种",),
        ),
        _make_torrent(
            torrent_id="ep_in_sub_sp",
            save_path="/vol1/downloads/Show.S01/Extras",
            content_path="/vol1/downloads/Show.S01/Extras/SP01.mkv",
            size_bytes=2 * engine.GIB,
        ),
    ]
    nested_groups, _ = engine.group_torrents(nested_torrents, cfg)
    assert len(nested_groups) == 1
    assert {m.torrent_id for m in nested_groups[0].torrents} == {"pack", "ep_in_pack_sp", "ep_in_sub_sp"}
    assert nested_groups[0].eligible is False
    assert "保护标签" in nested_groups[0].block_reason


def test_flat_multifile_tr_merges_and_protects_overlapping_qb_single_file():
    """TR 平铺多文件种子（content_path==save_path）通过 files 仍能与 qB 同名单文件合并保护。"""
    cfg = engine.EvictionConfig(min_seed_days=30.0, min_idle_days=15.0)
    torrents = [
        _make_torrent(
            downloader_name="tr",
            client_type="transmission",
            torrent_id="tr_flat",
            content_path="/vol1/downloads",
            save_path="/vol1/downloads",
            files=("A.mkv", "B.mkv"),
            size_bytes=30 * engine.GIB,
        ),
        _make_torrent(
            downloader_name="qb",
            torrent_id="qb_single",
            content_path="/vol1/downloads/B.mkv",
            save_path="/vol1/downloads",
            size_bytes=15 * engine.GIB,
        ),
    ]
    groups, _ = engine.group_torrents(torrents, cfg)
    assert len(groups) == 1
    assert {m.torrent_id for m in groups[0].torrents} == {"tr_flat", "qb_single"}
    # 因 tr_flat 属于无明确子目录的平铺任务，all_done 为 False，全组被安全保护
    assert groups[0].eligible is False


def test_transmission_adapter_fetches_seconds_seeding_and_files_and_handles_missing_keyerror():
    """验证适配器优先调用 trc.get_torrents(arguments=...) 且防御 transmission_rpc property 抛 KeyError。"""
    class _StrictTrTorrent:
        def __init__(self, fields):
            self.fields = fields

        @property
        def seconds_seeding(self):
            return self.fields["secondsSeeding"]  # 模拟真实 transmission_rpc 缺失键抛 KeyError

    trc = MagicMock()
    trc.get_torrents.return_value = [
        _StrictTrTorrent(
            {
                "id": 7,
                "hashString": "tr_hash_1",
                "name": "FlatPack",
                "downloadDir": "/vol1/downloads",
                "totalSize": 40 * engine.GIB,
                "percentDone": 1.0,
                "status": 6,
                "labels": ["已整理"],
                "addedDate": 1700000000,
                "doneDate": 1700000000,
                "activityDate": 1700000000,
                "secondsSeeding": 45 * 86400,
                "uploadRatio": 1.2,
                "uploadedEver": 48 * engine.GIB,
                "rateUpload": 0,
                "trackers": [{"announce": "https://tracker.pterclub.net/announce"}],
                "trackerStats": [{"lastAnnounceSucceeded": True, "lastAnnounceResult": "Success", "seederCount": 12}],
                "error": 0,
                "errorString": "",
                "files": [{"name": "A.mkv"}, {"name": "B.mkv"}],
            }
        ),
        # 模拟旧版 daemon 未返回 secondsSeeding -> 绝不抛 KeyError
        _StrictTrTorrent(
            {
                "id": 8,
                "hashString": "tr_hash_2",
                "name": "SubDirPack",
                "downloadDir": "/vol1/downloads",
                "totalSize": 20 * engine.GIB,
                "percentDone": 1.0,
                "status": 6,
                "labels": ["已整理"],
                "addedDate": 1700000000,
                "doneDate": 1700000000,
                "activityDate": 1700000000,
                "uploadRatio": 0.5,
                "uploadedEver": 10 * engine.GIB,
                "rateUpload": 0,
                "trackers": [{"announce": "https://t.audiences.me/announce"}],
                "trackerStats": [{"lastAnnounceSucceeded": True, "lastAnnounceResult": "Success", "seederCount": 5}],
                "error": 0,
                "errorString": "",
                "files": [{"name": "SubDir/ep1.mkv"}, {"name": "SubDir/ep2.mkv"}],
            }
        ),
    ]
    tr_inst = SimpleNamespace(trc=trc)
    adapter = adapter_mod.UnifiedDownloaderAdapter(
        services={"tr": SimpleNamespace(type="transmission", instance=tr_inst)},
        host_site_map={},
    )
    recs, _ = adapter.fetch_all_torrents(now_ts=1700000000 + 60 * 86400)
    called_args = trc.get_torrents.call_args.kwargs.get("arguments")
    assert "secondsSeeding" in called_args and "files" in called_args
    assert len(recs) == 2
    # 平铺多文件 -> content_path 保持 save_path，files 完整保留
    assert recs[0].content_path == "/vol1/downloads"
    assert recs[0].files == ("A.mkv", "B.mkv")
    assert recs[0].seeding_days == pytest.approx(45.0)
    # 共享子目录多文件 -> content_path 派生为 /vol1/downloads/SubDir，且未因缺失 secondsSeeding 崩溃
    assert recs[1].content_path == "/vol1/downloads/SubDir"
    assert recs[1].seeding_days == pytest.approx(60.0)


def test_partial_downloader_selection_protects_cross_client_and_missing_fails_closed():
    qb_inst = MagicMock()
    qb_inst.get_torrents.return_value = (
        [
            {
                "hash": "h_qb",
                "name": "CrossMovie",
                "save_path": "/vol1/downloads",
                "content_path": "/vol1/downloads/CrossMovie",
                "size": 30 * engine.GIB,
                "progress": 1.0,
                "state": "stalledUP",
                "tracker": "https://t.audiences.me/announce",
                "tags": "已整理",
                "seeding_time": 90 * 86400,
                "added_on": 1700000000,
                "last_activity": 1700000000,
                "ratio": 0.5,
                "uploaded": 0,
                "num_complete": 10,
            }
        ],
        False,
    )
    qb_inst.qbc = None
    tr_inst = MagicMock()
    tr_inst.trc = None
    tr_inst.get_torrents.return_value = (
        [
            SimpleNamespace(
                fields={
                    "id": 1,
                    "hashString": "h_tr",
                    "name": "CrossMovie",
                    "downloadDir": "/vol1/downloads",
                    "totalSize": 30 * engine.GIB,
                    "percentDone": 1.0,
                    "status": 6,
                    "labels": [],
                    "addedDate": 1700000000,
                    "doneDate": 1700000000,
                    "activityDate": 1700000000,
                    "secondsSeeding": 90 * 86400,
                    "uploadRatio": 0.5,
                    "uploadedEver": 0,
                    "rateUpload": 0,
                    "trackers": [{"announce": "https://tracker.pterclub.net/announce"}],
                    "trackerStats": [],
                    "error": 0,
                    "errorString": "",
                    "files": [{"name": "CrossMovie/video.mkv"}],
                }
            )
        ],
        False,
    )

    services = {
        "qb": SimpleNamespace(type="qbittorrent", instance=qb_inst),
        "tr": SimpleNamespace(type="transmission", instance=tr_inst),
    }
    adapter = adapter_mod.UnifiedDownloaderAdapter(services=services, host_site_map={})

    # 指定不存在的下载器名 -> fail-closed 报错
    with pytest.raises(adapter_mod.DownloaderAdapterError):
        adapter.fetch_all_torrents(allowed_names=("qb", "missing_dl"))

    # 仅选择 qb -> 仍会扫描 tr，含 tr 辅种的组被标记为不可淘汰
    recs, _ = adapter.fetch_all_torrents(allowed_names=("qb",))
    cfg = engine.EvictionConfig(downloaders=("qb",), min_seed_days=30.0, min_idle_days=15.0)
    groups, _ = engine.group_torrents(recs, cfg)
    assert len(groups) == 1
    assert groups[0].eligible is False
    assert "未监控下载器" in groups[0].block_reason


def test_dead_tracker_strictness_empty_tracker_recovery_and_strict_domain_match():
    # 误判词不得触发死种
    assert engine.is_dead_tracker_message("Client is banned") is False
    assert engine.is_dead_tracker_message("Response truncated") is False
    assert engine.is_dead_tracker_message("Passkey does not exist") is False
    assert engine.is_dead_tracker_message("torrent not registered with this tracker") is True
    assert engine.is_dead_tracker_message("种子已被删除") is True

    # 域名规则严格后缀匹配，不得被短串误匹配
    rules, _ = engine.parse_site_rules("hd: protect\naudiences.me: min_days=60")
    assert engine.match_site_rule("天空", "tracker.hdsky.me", rules) is None
    assert engine.match_site_rule("观众", "t.audiences.me", rules) is not None

    # qB 空 tracker 通过 torrents_trackers 恢复 + 多 tracker 有一条正常就不判死种
    qb_inst = MagicMock()
    qb_inst.get_torrents.return_value = (
        [
            {
                "hash": "h_paused",
                "name": "PausedProtected",
                "save_path": "/vol1/downloads",
                "content_path": "/vol1/downloads/PausedProtected",
                "size": 20 * engine.GIB,
                "progress": 1.0,
                "state": "pausedUP",
                "tracker": "",
                "tags": "已整理",
                "seeding_time": 90 * 86400,
                "added_on": 1700000000,
                "last_activity": 1700000000,
                "ratio": 0.5,
                "uploaded": 0,
                "num_complete": 0,
            }
        ],
        False,
    )
    qb_inst.qbc = MagicMock()
    qb_inst.qbc.torrents_trackers.return_value = [
        {"tier": -1, "url": "** [DHT] **", "status": 0, "msg": ""},
        {"tier": 0, "url": "https://tracker.pterclub.net/announce?passkey=abc", "status": 2, "msg": "OK"},
        {"tier": 1, "url": "https://backup.pterclub.net/announce", "status": 4, "msg": "torrent not registered"},
    ]
    adapter = adapter_mod.UnifiedDownloaderAdapter(
        services={"qb": SimpleNamespace(type="qbittorrent", instance=qb_inst)},
        host_site_map={},
    )
    recs, _ = adapter.fetch_all_torrents()
    assert recs[0].site_name == "猫站"
    assert recs[0].tracker_host == "tracker.pterclub.net"
    assert recs[0].is_dead_tracker is False  # tier 0 处于 status=2 Working

    # 若有保护型站点规则且 tracker 未解析到，保守跳过
    cfg_prot = engine.EvictionConfig(site_rules=(engine.SiteRule("猫站", protected=True),))
    unresolved = _make_torrent(tracker_host="", site_name="未知站点", is_dead_tracker=False)
    groups, _ = engine.group_torrents([unresolved], cfg_prot)
    assert groups[0].eligible is False
    assert "未识别" in groups[0].block_reason

    # URL 凭据与路径 32 位 hex passkey 脱敏
    s = engine.sanitize_text("http://user:mysecret@1.2.3.4/0123456789abcdef0123456789abcdef/announce")
    assert "mysecret" not in s and "0123456789abcdef0123456789abcdef" not in s


def test_evict_group_picks_largest_deleter_and_blocks_uploading_even_if_dead():
    qb_inst = MagicMock()
    qb_inst.get_torrents.return_value = ([{"hash": "h_small", "state": "stalledUP", "tags": "已整理", "progress": 1.0}], False)
    qb_inst.delete_torrents.return_value = True
    tr_inst = MagicMock()
    tr_inst.get_torrents.return_value = (
        [SimpleNamespace(fields={"status": 6, "rateUpload": 0, "labels": ["已整理"], "percentDone": 1.0})],
        False,
    )
    tr_inst.delete_torrents.return_value = True

    selected = [("qb", "qbittorrent", qb_inst), ("tr", "transmission", tr_inst)]
    adapter = adapter_mod.UnifiedDownloaderAdapter(services={})

    # 故意让小种子在字典序上排后面（tr > qb），验证仍选体积更大的 qb 承担 delete_file=True
    t_big = _make_torrent(downloader_name="qb", torrent_id="a_big", content_path="/vol1/downloads/Pack", size_bytes=80 * engine.GIB)
    t_small = _make_torrent(downloader_name="tr", client_type="transmission", torrent_id="z_small", content_path="/vol1/downloads/Pack", size_bytes=5 * engine.GIB)
    cfg = engine.EvictionConfig()
    groups, _ = engine.group_torrents([t_big, t_small], cfg)

    ok, _ = adapter.evict_group(groups[0], selected, cfg)
    assert ok is True
    tr_inst.delete_torrents.assert_called_once_with(delete_file=False, ids="z_small")
    qb_inst.delete_torrents.assert_called_once_with(delete_file=True, ids="a_big")

    # 正在上传时即使标记为死种也禁止删除
    qb_up = MagicMock()
    qb_up.get_torrents.return_value = ([{"hash": "h_dead_up", "state": "uploading", "tags": "已整理", "progress": 1.0}], False)
    t_dead = _make_torrent(torrent_id="h_dead_up", is_dead_tracker=True, state="stalledUP")
    g_dead, _ = engine.group_torrents([t_dead], cfg)
    ok_up, msg_up = adapter.evict_group(g_dead[0], [("qb", "qbittorrent", qb_up)], cfg)
    assert ok_up is False and "正在上传" in msg_up
    qb_up.delete_torrents.assert_not_called()


def test_explicit_monitor_path_fails_closed_when_inaccessible():
    qb_inst = MagicMock()
    qb_inst.qbc = MagicMock()
    qb_inst.qbc.sync_maindata.return_value = {"server_state": {"free_space_on_disk": 500 * engine.GIB}}
    adapter = adapter_mod.UnifiedDownloaderAdapter(services={})
    free_gb, total_gb, src = adapter.detect_disk_space(
        selected_services=[("qb", "qbittorrent", qb_inst)],
        torrents=[],
        monitor_path="/nonexistent/path/for/seedevictor_test",
    )
    assert free_gb is None and total_gb is None
    assert "不可访问" in src
    qb_inst.qbc.sync_maindata.assert_not_called()


def test_fastapi_allow_anonymous_bearer_jwt_and_rule_warnings_fail_closed():
    mod, plugin_cls, dl_helper_cls = _load_plugin_class()
    client, plugin, qb_inst = _build_test_client(mod, plugin_cls, dl_helper_cls, dry_run_only=False)

    # 所有路由均需声明 allow_anonymous=True 以放行 Web UI Bearer JWT 到插件自定义管理员鉴权
    for route in plugin.get_api():
        assert route.get("allow_anonymous") is True

    # 验证 Bearer JWT 管理员认证路径正常通过
    def _bearer_verify(request=None, response=None, jwt_token=None, api_key=None, api_token=None):
        if jwt_token == "ADMIN_JWT":
            return SimpleNamespace(super_user=True, username="admin")
        from fastapi import HTTPException
        raise HTTPException(status_code=401, detail="Unauthorized")

    mod._import_host_security = lambda: _bearer_verify
    r_jwt = client.post("/preview", headers={"Authorization": "Bearer ADMIN_JWT"})
    assert r_jwt.status_code == 200 and r_jwt.json()["success"] is True

    # 规则语法错误时 fail-closed 禁止真实清理并在页面渲染警告
    plugin.init_plugin(
        {
            "enabled": True,
            "dry_run_only": False,
            "trigger_free_gb": 1500,
            "target_free_gb": 3000,
            "site_rules_text": "猫站 protect",  # 缺少冒号
        }
    )
    r_bad = client.post("/execute", headers={"Authorization": "Bearer ADMIN_JWT"})
    assert r_bad.status_code == 200
    assert r_bad.json()["success"] is False
    assert "语法错误" in r_bad.json()["message"]
    qb_inst.delete_torrents.assert_not_called()
    page_text = str(plugin.get_page())
    assert "单站点规则存在语法提示" in page_text


def test_host_site_vselect_protected_and_priority_sites():
    mod, plugin_cls, dl_helper_cls = _load_plugin_class()
    mod._load_host_sites = lambda: [
        {"name": "观众", "domain": "audiences.me"},
        {"name": "猫站", "domain": "pterclub.net"},
    ]
    client, plugin, qb_inst = _build_test_client(mod, plugin_cls, dl_helper_cls, dry_run_only=False)

    # 1. get_form 应自动从宿主站点填充多选下拉，且不再出现手填文本框
    form, defaults = plugin.get_form()
    form_text = str(form)
    assert "audiences.me" in form_text and "pterclub.net" in form_text
    assert "protected_sites" in defaults and "priority_sites" in defaults
    assert "site_rules_text" not in defaults

    # 2. 下拉选择「观众」为永久保种站点 -> 观众种子不得被淘汰
    plugin.init_plugin(
        {
            "enabled": True,
            "dry_run_only": False,
            "trigger_free_gb": 1500,
            "target_free_gb": 3000,
            "protected_sites": ["观众"],
        }
    )
    r_exec = client.post("/execute", headers={"X-API-KEY": "ADMIN_KEY"})
    assert r_exec.status_code == 200
    assert r_exec.json()["data"]["executed"] is False
    qb_inst.delete_torrents.assert_not_called()

    # 3. 改为重点加权站点（最小做种 120 天） -> 做种 90 天的观众种子被天数门槛保护
    plugin.init_plugin(
        {
            "enabled": True,
            "dry_run_only": False,
            "trigger_free_gb": 1500,
            "target_free_gb": 3000,
            "min_seed_days": 30,
            "protected_sites": [],
            "priority_sites": ["观众"],
            "priority_site_min_days": 120,
            "priority_site_weight": 2.5,
        }
    )
    r_exec2 = client.post("/execute", headers={"X-API-KEY": "ADMIN_KEY"})
    assert r_exec2.status_code == 200
    assert r_exec2.json()["data"]["executed"] is False
    qb_inst.delete_torrents.assert_not_called()

