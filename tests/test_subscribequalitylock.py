import importlib.util
import re
import sys
import threading
import types
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Optional


REPO_ROOT = Path(__file__).resolve().parents[1]
PLUGIN_PATH = REPO_ROOT / "plugins.v3" / "subscribequalitylock" / "__init__.py"


def _load_plugin_module():
    """在无 MoviePilot 宿主环境下加载 SubscribeQualityLock 模块并返回可控桩。"""
    state: Dict[str, Any] = {
        "download_history": {},
        "subscriptions": [],
        "mutations": [],
        "commit_ok": True,
    }

    app_mod = types.ModuleType("app")
    sdk_mod = types.ModuleType("app.sdk")
    events_mod = types.ModuleType("app.sdk.events")
    logging_mod = types.ModuleType("app.sdk.logging")
    plugin_mod = types.ModuleType("app.sdk.plugin")
    queries_mod = types.ModuleType("app.sdk.queries")
    schemas_mod = types.ModuleType("app.schemas")
    types_mod = types.ModuleType("app.schemas.types")

    @dataclass
    class DownloadAddedContractData:
        hash: str
        context: Any
        username: Optional[str] = None
        downloader: Optional[str] = None
        episodes: List[int] = None
        source: Optional[str] = None
        task_action: Optional[str] = None

    class LegacyDownloadAddedContractData(DownloadAddedContractData):
        """模拟低版本宿主缺少 source 属性的契约对象。"""

        def __getattribute__(self, name: str):
            if name == "source":
                raise AttributeError("source")
            return super().__getattribute__(name)

    class Event:
        def __init__(self, payload: Any, errors: Optional[List[str]] = None):
            self.event_data = payload
            self._errors = errors or []

        def snapshot(self):
            return SimpleNamespace(payload=self.event_data, errors=self._errors)

    class _EventManager:
        @staticmethod
        def register(_event_type):
            def _dec(fn):
                return fn

            return _dec

    events_mod.DownloadAddedContractData = DownloadAddedContractData
    events_mod.LegacyDownloadAddedContractData = LegacyDownloadAddedContractData
    events_mod.Event = Event
    events_mod.eventmanager = _EventManager()

    class _Logger:
        def info(self, *args, **kwargs):
            pass

        def debug(self, *args, **kwargs):
            pass

        def warning(self, *args, **kwargs):
            pass

        def error(self, *args, **kwargs):
            pass

    logging_mod.logger = _Logger()

    class _Mutation:
        def update(self, sub_id, update_dict, actor, scene=""):
            state["mutations"].append((sub_id, dict(update_dict), getattr(actor, "name", ""), scene))
            if not state["commit_ok"]:
                return SimpleNamespace(business_committed=False)
            for s in state["subscriptions"]:
                if s.id == sub_id:
                    for k, v in update_dict.items():
                        setattr(s, k, v)
            return SimpleNamespace(business_committed=True)

    class PluginChain:
        @contextmanager
        def sync_subscription_mutation_scope(self):
            yield _Mutation()

    class _PluginBase:
        def __init__(self):
            self._store: Dict[str, Any] = {}
            self._saved_config: Dict[str, Any] = {}

        def get_data(self, key: str):
            return self._store.get(key)

        def save_data(self, key: str, value: Any):
            self._store[key] = value

        def del_data(self, key: str):
            self._store.pop(key, None)

        def update_config(self, cfg: dict):
            self._saved_config = dict(cfg)

    plugin_mod.PluginChain = PluginChain
    plugin_mod._PluginBase = _PluginBase

    class DownloadHistoryFilter:
        def __init__(self, download_hash: Optional[str] = None):
            self.download_hash = download_hash

    class QueryPageRequest:
        def __init__(self, page: int = 1, count: int = 200):
            self.page = page
            self.count = count

    class SubscriptionFilter:
        def __init__(
            self,
            ids=(),
            media_source=None,
            media_id=None,
            media_types=(),
            season=None,
        ):
            self.ids = tuple(ids or ())
            self.media_source = media_source
            self.media_id = media_id
            self.media_types = tuple(media_types or ())
            self.season = season

    def list_download_history(flt: DownloadHistoryFilter, _req: QueryPageRequest):
        if not flt.download_hash:
            # 模拟宿主空 hash 忽略过滤条件而返回最近一条记录的危险行为
            items = list(state["download_history"].values())[:1]
            return SimpleNamespace(items=items, has_next=False)
        item = state["download_history"].get(flt.download_hash)
        return SimpleNamespace(items=[item] if item else [], has_next=False)

    def list_subscriptions(flt: SubscriptionFilter, _req: QueryPageRequest):
        out = []
        allowed_types = {getattr(t, "value", t) for t in flt.media_types}
        for s in state["subscriptions"]:
            if flt.ids and s.id not in flt.ids:
                continue
            if flt.media_source and getattr(s.media_source, "value", s.media_source) != getattr(
                flt.media_source, "value", flt.media_source
            ):
                continue
            if flt.media_id and str(s.media_id) != str(flt.media_id):
                continue
            if allowed_types and getattr(s, "type", "电视剧") not in allowed_types:
                continue
            if flt.season is not None and s.season != flt.season:
                continue
            out.append(s)
        return SimpleNamespace(items=out, has_next=False)

    queries_mod.DownloadHistoryFilter = DownloadHistoryFilter
    queries_mod.QueryPageRequest = QueryPageRequest
    queries_mod.SubscriptionFilter = SubscriptionFilter
    queries_mod.list_download_history = list_download_history
    queries_mod.list_subscriptions = list_subscriptions

    class EventType:
        DownloadAdded = "download.added"

    class MediaType:
        TV = SimpleNamespace(value="电视剧")
        MOVIE = SimpleNamespace(value="电影")

    types_mod.EventType = EventType
    types_mod.MediaType = MediaType

    stubs = {
        "app": app_mod,
        "app.sdk": sdk_mod,
        "app.sdk.events": events_mod,
        "app.sdk.logging": logging_mod,
        "app.sdk.plugin": plugin_mod,
        "app.sdk.queries": queries_mod,
        "app.schemas": schemas_mod,
        "app.schemas.types": types_mod,
    }
    saved = {k: sys.modules.get(k) for k in stubs}
    sys.modules.update(stubs)
    try:
        spec = importlib.util.spec_from_file_location("test_sub_quality_lock_mod", PLUGIN_PATH)
        mod = importlib.util.module_from_spec(spec)
        assert spec and spec.loader
        spec.loader.exec_module(mod)
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v

    return mod, state, events_mod


def _make_event(
    events_mod,
    *,
    dl_hash: str,
    pix: str = "2160p",
    effect: str = "",
    title: str = "",
    source: Optional[str] = "",
    begin_season: Optional[int] = None,
    end_season: Optional[int] = None,
    legacy_no_source: bool = False,
):
    ctx = SimpleNamespace(
        meta_info=SimpleNamespace(
            resource_pix=pix,
            resource_effect=effect,
            org_string=title,
            begin_season=begin_season,
            end_season=end_season,
        ),
        torrent_info=SimpleNamespace(title=title),
    )
    cls = events_mod.LegacyDownloadAddedContractData if legacy_no_source else events_mod.DownloadAddedContractData
    payload = cls(
        hash=dl_hash,
        context=ctx,
        source=source,
    )
    return events_mod.Event(payload)


def test_effect_patterns_precision_and_no_false_positives():
    mod, _, _ = _load_plugin_module()
    hdr_family = re.compile(mod.EFFECT_PATTERN_HDR_FAMILY, re.IGNORECASE)
    dv_pat = re.compile(mod.EFFECT_PATTERN_DV, re.IGNORECASE)
    hdr10p_pat = re.compile(mod.EFFECT_PATTERN_HDR10PLUS, re.IGNORECASE)
    hdr10_pat = re.compile(mod.EFFECT_PATTERN_HDR10, re.IGNORECASE)

    # 必须命中的 HDR / DV 写法
    for title in (
        "Liao Zhai 2026 S01E01 2160p WEB-DL 60Fps MAXPLUS HDRVivid H265-UBWEB",
        "Show S01E01 2160p WEB-DL HDR.Vivid H265-Group",
        "Purple Dahlia S01E11 2160p YK WEB-DL H265 HDR AAC-ADWeb",
        "Show.S01E01.2160p.WEB-DL.[DV].H265-Group",
        "Show.S01E01.2160p.WEB-DL.H265-DV",
        "Show.S01E01.2160p.UHD.BluRay.DoVi.HDR10.HEVC-Group",
        "Show.S01E01.2160p.WEB-DL.HDR10+.H265-Group",
        "Show.S01E01.2160p.WEB-DL.HDR10.Plus.H265-Group",
        "Show.S01E01.2160p.WEB-DL.HDR10 Plus.H265-Group",
        "Show.S01E01.2160p.WEB-DL.Dolby.Vision.H265-Group",
        "Show.S01E01.2160p.WEB-DL.Dolby-Vision.H265-Group",
        "Show.S01E01.2160p.WEB-DL.Dolby_Vision.H265-Group",
    ):
        assert hdr_family.search(title), f"HDR family should match: {title}"

    assert dv_pat.search("Show.S01E01.2160p.[DV].H265-Group")
    assert dv_pat.search("Show.S01E01.2160p.Dolby-Vision.H265-Group")
    assert dv_pat.search("Show.S01E01.2160p.DoVi-Group")
    # 防止普通片名中的 dovi 子串误判 DV
    assert not dv_pat.search("Ludovic.S01E01.2160p.WEB-DL.H265-Group")
    assert not dv_pat.search("Moldovia.S01E01.2160p.WEB-DL.H265-Group")
    assert not dv_pat.search("Show.S01E01.2160p.DVDRip.H265-Group")
    assert not dv_pat.search("Show.S01E01.2160p.Dolby.Atmos.H265-Group")

    # HDR10.Plus / HDR10 Plus 归入 HDR10+，不得误入 HDR10；HDR100 不得误入 HDR10
    assert hdr10p_pat.search("Show.S01E01.2160p.HDR10.Plus.H265-Group")
    assert hdr10p_pat.search("Show.S01E01.2160p.HDR10 Plus.H265-Group")
    assert not hdr10_pat.search("Show.S01E01.2160p.HDR10.Plus.H265-Group")
    assert not hdr10_pat.search("Show.S01E01.2160p.HDR10 Plus.H265-Group")
    assert not hdr10_pat.search("Show.S01E01.2160p.HDR100.H265-Group")
    assert hdr10_pat.search("Show.S01E01.2160p.HDR10.H265-Group")

    # 不应误伤 SDR / HDRip / DVD / Atmos / 含 dovi 片名
    for title in (
        "Show.S01E01.2160p.WEB-DL.H265.AAC-UBWEB",
        "Show.S01E01.1080p.HDRip.x264-Group",
        "Show.S01E01.480p.DVD.x264-Group",
        "Show.S01E01.2160p.WEB-DL.Dolby.Atmos.H265-Group",
        "Ludovic.S01E01.2160p.WEB-DL.H265-Group",
        "Moldovia.S01E01.2160p.WEB-DL.H265-Group",
    ):
        assert not hdr_family.search(title), f"HDR family must not match: {title}"


def test_classify_legacy_v300_patterns_and_reject_corrupted_custom_fragments():
    mod, state, events_mod = _load_plugin_module()
    classify = mod.SubscribeQualityLock._SubscribeQualityLock__classify_existing_effect

    v300_full_hdr = (
        r"Dolby[\s.]+Vision|DOVI|[\s.]+DV[\s.]+|"
        r"HDR10\+|HDR10Plus|HDR[\s.]*10[\s.]*\+|"
        r"HDR10(?!\s*\+)(?!Plus)|"
        r"[\s.]+HDR[\s.]+|\bHDR\b"
    )
    assert classify(v300_full_hdr) == ("managed", 3)
    assert classify(r"[\s.]+HDR[\s.]+|HDR10|HDR10\+") == ("managed", 3)
    assert classify(r"Dolby[\s.]+Vision|DOVI|[\s.]+DV[\s.]+") == ("managed", 0)
    assert classify(mod.EFFECT_PATTERN_HDR_FAMILY) == ("managed", 3)
    # 夹带自定义片段绝不被短词替换吞掉
    assert classify(mod.EFFECT_PATTERN_HDR10PLUS + "|hdvdr") == ("custom", -1)
    assert classify(mod.EFFECT_PATTERN_HDR10 + "|Atmos") == ("custom", -1)

    # 开启 narrow_to_dv=True 时，v3.0.0 存量全量 HDR 组合正则下载 HDR10 后能正确收窄到 level 2
    sub = SimpleNamespace(
        id=200,
        name="旧版剧",
        type="电视剧",
        season=1,
        media_source="themoviedb",
        media_id="200",
        resolution="4K|2160p|x2160",
        effect=v300_full_hdr,
    )
    state["subscriptions"] = [sub]
    state["download_history"]["h_leg"] = SimpleNamespace(
        type="电视剧", title="旧版剧", seasons="S01", media_source="themoviedb", media_id="200", torrent_name=""
    )
    plugin = mod.SubscribeQualityLock()
    plugin.init_plugin({"enabled": True, "narrow_to_dv": True})
    plugin.on_download_added(_make_event(events_mod, dl_hash="h_leg", effect="HDR10", source='Subscribe|{"id": 200}'))
    assert sub.effect == mod.SubscribeQualityLock._SubscribeQualityLock__build_inclusive_effect(mod.EFFECT_PATTERN_HDR10)


def test_default_safe_mode_and_dual_source_higher_priority_detection():
    mod, state, events_mod = _load_plugin_module()
    detect = mod.SubscribeQualityLock._SubscribeQualityLock__effect_pattern_from_meta

    # meta.resource_effect 为低档 'Dolby HDR' / 'HDR'，标题含更高档 Dolby.Vision / HDR10.Plus 时取高档
    assert detect("Dolby HDR", "Show.S01E01.2160p.Dolby.Vision.HDR.H265-Group") == mod.EFFECT_PATTERN_DV
    assert detect("HDR", "Show.S01E01.2160p.HDR10.Plus.H265-Group") == mod.EFFECT_PATTERN_HDR10PLUS
    assert detect("Dolby", "Show.S01E01.2160p.Dolby.Atmos.H265-Group") is None

    sub = SimpleNamespace(
        id=778,
        name="紫色大丽花",
        type="电视剧",
        season=1,
        media_source="themoviedb",
        media_id="297430",
        resolution="",
        effect="",
    )
    state["subscriptions"] = [sub]
    state["download_history"]["h1"] = SimpleNamespace(
        type="电视剧",
        title="紫色大丽花",
        seasons="S01",
        media_source="themoviedb",
        media_id="297430",
        torrent_name="Show.S01E01.2160p.WEB-DL.Dolby.Vision.H265-Group",
    )
    plugin = mod.SubscribeQualityLock()
    # 模拟旧版 v3.0.0 配置（缺新键、部分键为 None）
    plugin.init_plugin({"enabled": True, "lock_resolution": None, "lock_effect": None})
    plugin.on_download_added(
        _make_event(
            events_mod,
            dl_hash="h1",
            pix="2160p",
            effect="Dolby",
            title="Show.S01E01.2160p.WEB-DL.Dolby.Vision.H265-Group",
            source='Subscribe|{"id": 778, "season": 1}',
        )
    )
    assert sub.resolution == mod.RESOLUTION_4K_PATTERN
    assert sub.effect == mod.EFFECT_PATTERN_HDR_FAMILY


def test_respect_manual_clear_and_loosening_for_both_resolution_and_effect():
    mod, state, events_mod = _load_plugin_module()
    sub = SimpleNamespace(
        id=766,
        name="突然的喜欢",
        type="电视剧",
        season=1,
        media_source="themoviedb",
        media_id="280000",
        resolution="",
        effect="",
    )
    state["subscriptions"] = [sub]
    plugin = mod.SubscribeQualityLock()
    plugin.init_plugin({"enabled": True, "narrow_to_dv": True})  # respect_manual_clear=True

    # 1. 初次锁成 4K + HDR 家族（level=3）
    state["download_history"]["h1"] = SimpleNamespace(
        type="电视剧", title="突然的喜欢", seasons="S01", media_source="themoviedb", media_id="280000", torrent_name=""
    )
    plugin.on_download_added(_make_event(events_mod, dl_hash="h1", effect="HDR", source='Subscribe|{"id": 766}'))
    assert sub.resolution == mod.RESOLUTION_4K_PATTERN
    assert sub.effect == mod.EFFECT_PATTERN_HDR_FAMILY

    # 2. 正常渐进升级（未松绑，当前 level=3 == prior_level=3）：下载 DV 允许收窄到 DV（level=0）
    state["download_history"]["h2"] = SimpleNamespace(
        type="电视剧", title="突然的喜欢", seasons="S01", media_source="themoviedb", media_id="280000", torrent_name=""
    )
    plugin.on_download_added(_make_event(events_mod, dl_hash="h2", effect="DoVi", source='Subscribe|{"id": 766}'))
    assert sub.effect == mod.EFFECT_PATTERN_DV

    # 3. 管理员/LibraryGuard 松绑：分辨率降为 1080p，特效放宽回 HDR
    sub.resolution = "1080[pi]|x1080"
    sub.effect = r"[\s.]+HDR[\s.]+|HDR10|HDR10\+"

    # 4. 再次下载 4K DV：respect_manual_clear=True 应尊重松绑，均不覆写回 4K / DV
    state["download_history"]["h3"] = SimpleNamespace(
        type="电视剧", title="突然的喜欢", seasons="S01", media_source="themoviedb", media_id="280000", torrent_name=""
    )
    plugin.on_download_added(_make_event(events_mod, dl_hash="h3", effect="DoVi", source='Subscribe|{"id": 766}'))
    assert sub.resolution == "1080[pi]|x1080"
    assert sub.effect == r"[\s.]+HDR[\s.]+|HDR10|HDR10\+"

    # 5. 关闭 respect_manual_clear 后允许重新锁定
    plugin.init_plugin({"enabled": True, "narrow_to_dv": True, "respect_manual_clear": False})
    state["download_history"]["h4"] = SimpleNamespace(
        type="电视剧", title="突然的喜欢", seasons="S01", media_source="themoviedb", media_id="280000", torrent_name=""
    )
    plugin.on_download_added(_make_event(events_mod, dl_hash="h4", effect="DoVi", source='Subscribe|{"id": 766}'))
    assert sub.resolution == mod.RESOLUTION_4K_PATTERN
    assert sub.effect == mod.EFFECT_PATTERN_DV

    # 6. clear_handle 同时清空 history_handle 与 locked_subs
    plugin.init_plugin({"enabled": True, "clear_handle": True})
    assert plugin.get_data("history_handle") is None
    assert plugin.get_data("locked_subs") is None


def test_parse_seasons_edge_cases_and_seasonless_fallback():
    mod, state, events_mod = _load_plugin_module()
    parse_seasons = mod.SubscribeQualityLock._SubscribeQualityLock__parse_seasons

    assert parse_seasons("S01 - S02") == {1, 2}
    assert parse_seasons("S01, S03") == {1, 3}
    assert parse_seasons(0) == {0}
    assert parse_seasons("S00") == {0}
    # 不可解析文本应回退到 meta.begin_season / end_season
    assert parse_seasons("第1季", meta=SimpleNamespace(begin_season=1, end_season=None)) == {1}
    assert parse_seasons("S01-S30", meta=SimpleNamespace(begin_season=2, end_season=3)) == {2, 3}
    assert parse_seasons("S01-S30", meta=None) is None

    # 订阅 season=None 时（单季默认第一季），无 source_sub_id 回退路径且 target_seasons={1} 应能匹配
    sub_none = SimpleNamespace(
        id=50,
        name="单季剧",
        type="电视剧",
        season=None,
        media_source=SimpleNamespace(value="themoviedb"),
        media_id="5000",
        resolution="",
        effect="",
    )
    state["subscriptions"] = [sub_none]
    state["download_history"]["h_s1"] = SimpleNamespace(
        type="电视剧",
        title="单季剧",
        seasons="S01",
        media_source="themoviedb",
        media_id="5000",
        torrent_name="",
    )
    plugin = mod.SubscribeQualityLock()
    plugin.init_plugin({"enabled": True})  # source="Subscribe" 无 JSON，走回退路径
    plugin.on_download_added(_make_event(events_mod, dl_hash="h_s1", effect="HDR", source="Subscribe"))
    assert sub_none.resolution == mod.RESOLUTION_4K_PATTERN
    assert sub_none.effect == mod.EFFECT_PATTERN_HDR_FAMILY


def test_source_identity_guard_empty_hash_legacy_host_and_uncommitted_mutation():
    mod, state, events_mod = _load_plugin_module()
    sub = SimpleNamespace(
        id=88,
        name="剧A",
        type="电视剧",
        season=1,
        media_source=SimpleNamespace(value="themoviedb"),
        media_id="8800",
        resolution="",
        effect="",
    )
    state["subscriptions"] = [sub]
    state["download_history"]["h_real"] = SimpleNamespace(
        type="电视剧",
        title="剧A",
        seasons="S01",
        media_source="themoviedb",
        media_id="8800",
        torrent_name="",
    )
    plugin = mod.SubscribeQualityLock()
    plugin.init_plugin({"enabled": True})

    # 1. 空 hash 必须直接跳过（不得触发 list_download_history 返回无关记录）
    plugin.on_download_added(_make_event(events_mod, dl_hash="", effect="HDR", source='Subscribe|{"id": 88}'))
    assert sub.resolution == ""

    # 2. source_sub_id 媒体身份不匹配时不得误改
    state["download_history"]["h_mismatch"] = SimpleNamespace(
        type="电视剧",
        title="剧B",
        seasons="S01",
        media_source="themoviedb",
        media_id="9999",
        torrent_name="",
    )
    plugin.on_download_added(_make_event(events_mod, dl_hash="h_mismatch", effect="HDR", source='Subscribe|{"id": 88}'))
    assert sub.resolution == ""

    # 3. business_committed=False 时不得污染 locked_subs / history / history_handle
    state["commit_ok"] = False
    plugin.on_download_added(_make_event(events_mod, dl_hash="h_real", effect="HDR", source='Subscribe|{"id": 88}'))
    assert plugin.get_data("locked_subs") is None
    assert plugin.get_data("history") is None
    assert plugin.get_data("history_handle") is None

    # 4. 低版本宿主事件缺少 source 属性时降级走媒体身份+季号匹配（不静默吞事件）
    state["commit_ok"] = True
    plugin.on_download_added(_make_event(events_mod, dl_hash="h_real", effect="HDR", legacy_no_source=True))
    assert sub.resolution == mod.RESOLUTION_4K_PATTERN
    assert sub.effect == mod.EFFECT_PATTERN_HDR_FAMILY


def test_only_when_empty_and_independent_switches_and_concurrency_caps():
    mod, state, events_mod = _load_plugin_module()
    sub = SimpleNamespace(
        id=301,
        name="分项测试",
        type="电视剧",
        season=1,
        media_source="themoviedb",
        media_id="301",
        resolution="1080[pi]|x1080",
        effect="",
    )
    state["subscriptions"] = [sub]
    state["download_history"]["h_owe"] = SimpleNamespace(
        type="电视剧", title="分项测试", seasons="S01", media_source="themoviedb", media_id="301", torrent_name=""
    )
    plugin = mod.SubscribeQualityLock()
    plugin.init_plugin({"enabled": True, "only_when_empty": True})
    plugin.on_download_added(_make_event(events_mod, dl_hash="h_owe", effect="HDR", source='Subscribe|{"id": 301}'))
    assert sub.resolution == "1080[pi]|x1080"  # 已有值跳过
    assert sub.effect == mod.EFFECT_PATTERN_HDR_FAMILY  # 空缺项写入

    # 独立开关：关闭 lock_effect，仅锁分辨率
    sub2 = SimpleNamespace(
        id=302, name="仅锁4K", type="电视剧", season=1, media_source="themoviedb", media_id="302", resolution="", effect=""
    )
    state["subscriptions"].append(sub2)
    state["download_history"]["h_res"] = SimpleNamespace(
        type="电视剧", title="仅锁4K", seasons="S01", media_source="themoviedb", media_id="302", torrent_name=""
    )
    plugin.init_plugin({"enabled": True, "lock_resolution": True, "lock_effect": False})
    plugin.on_download_added(_make_event(events_mod, dl_hash="h_res", effect="DoVi", source='Subscribe|{"id": 302}'))
    assert sub2.resolution == mod.RESOLUTION_4K_PATTERN
    assert sub2.effect == ""

    # 并发派发多条 DownloadAdded + _MAX_LOCKED_SUBS 裁剪验证
    plugin.init_plugin({"enabled": True})
    # 预填接近上限的 locked_subs
    plugin.save_data("locked_subs", {str(10000 + i): {"resolution": True, "ts": i} for i in range(mod._MAX_LOCKED_SUBS)})
    concurrent_subs = []
    for i in range(12):
        sid = 500 + i
        s = SimpleNamespace(
            id=sid, name=f"并发剧{i}", type="电视剧", season=1, media_source="themoviedb", media_id=str(sid), resolution="", effect=""
        )
        concurrent_subs.append(s)
        state["subscriptions"].append(s)
        state["download_history"][f"hc_{i}"] = SimpleNamespace(
            type="电视剧", title=f"并发剧{i}", seasons="S01", media_source="themoviedb", media_id=str(sid), torrent_name=""
        )

    threads = [
        threading.Thread(
            target=plugin.on_download_added,
            args=(_make_event(events_mod, dl_hash=f"hc_{i}", effect="HDR", source=f'Subscribe|{{"id": {500 + i}}}'),),
        )
        for i in range(12)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    for s in concurrent_subs:
        assert s.resolution == mod.RESOLUTION_4K_PATTERN
        assert s.effect == mod.EFFECT_PATTERN_HDR_FAMILY
    locked_after = plugin.get_data("locked_subs")
    assert len(locked_after) == mod._MAX_LOCKED_SUBS
    for i in range(12):
        assert str(500 + i) in locked_after
    assert len(plugin.get_data("history_handle")) >= 12


def test_only_subscribe_downloads_multi_season_isolation_and_corrupted_store():
    mod, state, events_mod = _load_plugin_module()
    s1 = SimpleNamespace(id=1, name="康熙", type="电视剧", season=1, media_source="themoviedb", media_id="91066", resolution="", effect="")
    s2 = SimpleNamespace(id=2, name="康熙", type="电视剧", season=2, media_source="themoviedb", media_id="91066", resolution="", effect="")
    s3 = SimpleNamespace(id=3, name="康熙", type="电视剧", season=3, media_source="themoviedb", media_id="91066", resolution="", effect="")
    state["subscriptions"] = [s1, s2, s3]

    plugin = mod.SubscribeQualityLock()
    plugin.init_plugin({"enabled": True})  # only_subscribe_downloads=True

    # 手动搜索下载不触发锁定
    state["download_history"]["h_manual"] = SimpleNamespace(
        type="电视剧", title="康熙", seasons="S01", media_source="themoviedb", media_id="91066", torrent_name=""
    )
    plugin.on_download_added(_make_event(events_mod, dl_hash="h_manual", effect="HDR", source="ManualSearch"))
    assert s1.resolution == "" and s2.resolution == "" and s3.resolution == ""

    # 关闭 only_subscribe_downloads 时，S01-S02 合包仅锁定 S01 和 S02，绝不误锁 S03
    plugin.init_plugin({"enabled": True, "only_subscribe_downloads": False})
    plugin.save_data("history_handle", "corrupted-string")
    plugin.save_data("locked_subs", ["corrupted-list"])
    plugin.save_data("history", [{"name": f"old-{i}", "time": "2026-01-01"} for i in range(mod._MAX_HISTORY_RECORDS + 10)])
    state["download_history"]["h_s12"] = SimpleNamespace(
        type="电视剧", title="康熙", seasons="S01-S02", media_source="themoviedb", media_id="91066", torrent_name=""
    )
    plugin.on_download_added(_make_event(events_mod, dl_hash="h_s12", effect="HDR", source=""))
    assert s1.resolution == mod.RESOLUTION_4K_PATTERN
    assert s2.resolution == mod.RESOLUTION_4K_PATTERN
    assert s3.resolution == ""
    assert len(plugin.get_data("history")) == mod._MAX_HISTORY_RECORDS
    assert plugin.get_data("history_handle") == ["h_s12"]

    # 未知季号且存在多条不同季订阅时保守跳过，不误锁 S03
    state["download_history"]["h_unk"] = SimpleNamespace(
        type="电视剧", title="康熙", seasons="", media_source="themoviedb", media_id="91066", torrent_name=""
    )
    plugin.on_download_added(_make_event(events_mod, dl_hash="h_unk", effect="HDR", source=""))
    assert s3.resolution == ""

