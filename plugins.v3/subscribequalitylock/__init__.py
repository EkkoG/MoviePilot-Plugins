import json
import re
import threading
import time
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Set, Tuple

from app.sdk.events import DownloadAddedContractData, Event, eventmanager
from app.sdk.logging import logger
from app.sdk.plugin import PluginChain, _PluginBase
from app.sdk.queries import (
    DownloadHistoryFilter,
    QueryPageRequest,
    SubscriptionFilter,
    list_download_history,
    list_subscriptions,
)
from app.schemas.types import EventType, MediaType


# 与主程序 4K 分辨率筛选正则一致
RESOLUTION_4K_PATTERN = "4K|2160p|x2160"

# 自带非字母数字词边界，确保拼成组合正则后也能匹配 [DV]、-DV、Dolby-Vision、HDR10.Plus、HDRVivid 等写法，
# 同时避免误伤 Ludovic / Moldovia / HDRip / HDR100 / DVD
EFFECT_PATTERN_DV = r"Dolby[\s._-]+Vision|(?<![A-Za-z0-9])(?:DOVI|DV)(?![A-Za-z0-9])"
EFFECT_PATTERN_HDR10PLUS = r"(?<![A-Za-z0-9])HDR[\s.]*10[\s.]*(?:\+|Plus(?![A-Za-z0-9]))"
EFFECT_PATTERN_HDR10 = r"(?<![A-Za-z0-9])HDR10(?![\s.]*(?:\+|Plus(?![A-Za-z0-9]))|[0-9])"
EFFECT_PATTERN_HDR = r"(?<![A-Za-z0-9])HDR(?:[\s.]*Vivid)?(?![A-Za-z0-9])"

# 从高到低排列（0=DV, 1=HDR10+, 2=HDR10, 3=HDR/HDRVivid）
EFFECT_PATTERNS_ORDERED = [
    EFFECT_PATTERN_DV,
    EFFECT_PATTERN_HDR10PLUS,
    EFFECT_PATTERN_HDR10,
    EFFECT_PATTERN_HDR,
]
EFFECT_PATTERN_HDR_FAMILY = "|".join(EFFECT_PATTERNS_ORDERED)

# 精确单标签 UI 别名（仅用于整串精确匹配，不参与子串剥离）
_UI_DV_ALIASES = frozenset({"杜比视界", "杜比視界", "dolby vision", "dovi", "dv"})
_UI_HDR_ALIASES = frozenset({"hdr"})

# 按档位分组的完整已知正则表达式（含 v3.1.0 现行、v3.0.0 旧版与主程序 UI 预设），按长度降序剥离以防碎片误吞
_TIER_REGEX_TOKENS: Tuple[Tuple[int, str], ...] = tuple(
    sorted(
        (
            # Tier 0: DV
            (0, EFFECT_PATTERN_DV),
            (0, r"Dolby[\s.]+Vision|DOVI|(?<![A-Za-z0-9])DV(?![A-Za-z0-9])"),
            (0, r"Dolby[\s.]+Vision|DOVI|[\s.]+DV[\s.]+"),
            # Tier 1: HDR10+
            (1, EFFECT_PATTERN_HDR10PLUS),
            (1, r"HDR10\+|HDR10Plus|HDR[\s.]*10[\s.]*\+"),
            # Tier 2: HDR10
            (2, EFFECT_PATTERN_HDR10),
            (2, r"HDR10(?!\s*\+)(?!Plus)"),
            # Tier 3: HDR / HDRVivid
            (3, EFFECT_PATTERN_HDR),
            (3, r"(?<![A-Za-z0-9])HDR(?![A-Za-z0-9])|HDR10|HDR10\+"),
            (3, r"[\s.]+HDR[\s.]+|HDR10|HDR10\+"),
            (3, r"[\s.]+HDR[\s.]+|\bHDR\b"),
        ),
        key=lambda item: len(item[1]),
        reverse=True,
    )
)

_NON_HDR_EFFECT_GUARD_RE = re.compile(r"Atmos|SDR|全景声|全景聲", re.IGNORECASE)
_SEASON_TOKEN_RE = re.compile(r"S?(\d{1,3})(?:[-~]S?(\d{1,3}))?", re.IGNORECASE)

_MAX_HISTORY_RECORDS = 300
_MAX_HANDLE_RECORDS = 1000
_MAX_LOCKED_SUBS = 500
_MAX_SEASON_RANGE_SPAN = 20


def _cfg_bool(config: Dict[str, Any], key: str, default: bool) -> bool:
    val = config.get(key)
    return default if val is None else bool(val)


def _norm_identity(value: Any) -> str:
    return str(getattr(value, "value", value) or "").strip().lower()


class SubscribeQualityLock(_PluginBase):
    """在电视剧下载到 4K 资源后按安全规则锁定对应订阅的分辨率与特效。"""

    plugin_name = "电视剧订阅画质锁"
    plugin_desc = (
        "电视剧通过订阅下载到 4K 资源后，按开关锁定该季订阅的 4K 分辨率与 HDR 家族特效；"
        "兼容 HDRVivid、HDR10.Plus 与 [DV] 写法，默认不收窄为仅限杜比视界，并尊重手动清空或松绑。"
    )
    plugin_icon = "teamwork.png"
    plugin_version = "3.1.0"
    plugin_author = "EkkoG"
    author_url = "https://github.com/EkkoG/MoviePilot-Plugins"
    plugin_config_prefix = "subscribequalitylock_"
    plugin_order = 27
    auth_level = 2

    _enabled: bool = False
    _lock_resolution: bool = True
    _lock_effect: bool = True
    _narrow_to_dv: bool = False
    _only_when_empty: bool = False
    _only_subscribe_downloads: bool = True
    _respect_manual_clear: bool = True
    _clear_history: bool = False
    _clear_handle: bool = False
    _chain: Optional[PluginChain] = None

    def __init__(self):
        super().__init__()
        self._lock = threading.RLock()

    def _get_lock(self) -> threading.RLock:
        lock = getattr(self, "_lock", None)
        if lock is None:
            lock = threading.RLock()
            self._lock = lock
        return lock

    def init_plugin(self, config: dict = None):
        """初始化插件配置与 v3 订阅事务入口。"""
        with self._get_lock():
            self._enabled = False
            self._lock_resolution = True
            self._lock_effect = True
            self._narrow_to_dv = False
            self._only_when_empty = False
            self._only_subscribe_downloads = True
            self._respect_manual_clear = True
            self._clear_history = False
            self._clear_handle = False
            self._chain = PluginChain()
            if not config:
                return
            self._enabled = _cfg_bool(config, "enabled", False)
            self._lock_resolution = _cfg_bool(config, "lock_resolution", True)
            self._lock_effect = _cfg_bool(config, "lock_effect", True)
            self._narrow_to_dv = _cfg_bool(config, "narrow_to_dv", False)
            self._only_when_empty = _cfg_bool(config, "only_when_empty", False)
            self._only_subscribe_downloads = _cfg_bool(config, "only_subscribe_downloads", True)
            self._respect_manual_clear = _cfg_bool(config, "respect_manual_clear", True)
            self._clear_history = _cfg_bool(config, "clear_history", False)
            self._clear_handle = _cfg_bool(config, "clear_handle", False)

            if self._clear_handle:
                self.del_data(key="history_handle")
                self.del_data(key="locked_subs")
                self._clear_handle = False
                self.__persist_config()
                logger.info("订阅画质锁：已清空「已处理下载与已锁定订阅」记录")

            if self._clear_history:
                self.del_data(key="history")
                self._clear_history = False
                self.__persist_config()
                logger.info("订阅画质锁：已清空操作历史")

    def __persist_config(self):
        """持久化清理一次性开关后的配置。"""
        self.update_config({
            "enabled": self._enabled,
            "lock_resolution": self._lock_resolution,
            "lock_effect": self._lock_effect,
            "narrow_to_dv": self._narrow_to_dv,
            "only_when_empty": self._only_when_empty,
            "only_subscribe_downloads": self._only_subscribe_downloads,
            "respect_manual_clear": self._respect_manual_clear,
            "clear_history": self._clear_history,
            "clear_handle": self._clear_handle,
        })

    @staticmethod
    def __is_4k(resource_pix: Optional[str]) -> bool:
        if not resource_pix:
            return False
        return bool(re.search(r"4K|2160p|x2160", str(resource_pix), re.IGNORECASE))

    @staticmethod
    def __parse_pix(resource_pix: Optional[str]) -> Optional[str]:
        """将原始分辨率元信息规范为订阅用正则串。"""
        if not resource_pix:
            return None
        s = str(resource_pix).strip()
        if re.match(r"1080[pi]|x1080", s, re.IGNORECASE):
            return "1080[pi]|x1080"
        if re.match(r"4K|2160p|x2160", s, re.IGNORECASE):
            return RESOLUTION_4K_PATTERN
        if re.match(r"720[pi]|x720", s, re.IGNORECASE):
            return "720[pi]|x720"
        return s

    @staticmethod
    def __detect_single_effect(text: Optional[str]) -> Optional[str]:
        """从给定字符串按 DV > HDR10+ > HDR10 > HDR/HDRVivid 检测最高特效档位。"""
        if not text:
            return None
        s = str(text)
        if re.search(EFFECT_PATTERN_DV, s, re.IGNORECASE):
            return EFFECT_PATTERN_DV
        if re.search(EFFECT_PATTERN_HDR10PLUS, s, re.IGNORECASE):
            return EFFECT_PATTERN_HDR10PLUS
        if re.search(EFFECT_PATTERN_HDR10, s, re.IGNORECASE):
            return EFFECT_PATTERN_HDR10
        if re.search(EFFECT_PATTERN_HDR, s, re.IGNORECASE):
            return EFFECT_PATTERN_HDR
        return None

    @classmethod
    def __effect_pattern_from_meta(
        cls,
        resource_effect: Optional[str],
        torrent_title: Optional[str] = None,
    ) -> Optional[str]:
        """
        同时检测 meta.resource_effect 与 torrent_title，取更高优先级的特效档位：
        避免主程序把 Dolby.Vision 截断成 'Dolby' 或在双层/HDR10+ 标题上只返回 'HDR' 导致漏判或降档，
        同时因正则自带词边界，不误把 Dolby Atmos 或普通片名中的 dovi 子串当成 DV。
        """
        best: Optional[str] = None
        best_idx = 999
        for src in (resource_effect, torrent_title):
            detected = cls.__detect_single_effect(src)
            if detected is not None:
                idx = EFFECT_PATTERNS_ORDERED.index(detected)
                if idx < best_idx:
                    best_idx = idx
                    best = detected
        return best

    @staticmethod
    def __build_inclusive_effect(single_pattern: str) -> str:
        """返回包含当前级别及所有更高级别的组合正则。"""
        try:
            idx = EFFECT_PATTERNS_ORDERED.index(single_pattern)
        except ValueError:
            return single_pattern
        return "|".join(EFFECT_PATTERNS_ORDERED[: idx + 1])

    @classmethod
    def __classify_existing_effect(cls, pattern: Optional[str]) -> Tuple[str, int]:
        """
        识别订阅当前已设置的特效表达式类型与最宽松等级：
          - ("empty", 999): 未设置
          - ("managed", 0..3): 可识别的 DV/HDR 系列预设（0=DV, 1=HDR10+, 2=HDR10, 3=HDR）
          - ("custom", -1): 其他自定义特效（如 Atmos / SDR / 用户手写正则），绝不覆盖
        """
        raw = str(pattern or "").strip()
        if not raw:
            return "empty", 999
        if _NON_HDR_EFFECT_GUARD_RE.search(raw):
            return "custom", -1

        low = raw.casefold()
        if low in _UI_DV_ALIASES:
            return "managed", 0
        if low in _UI_HDR_ALIASES:
            return "managed", 3

        max_tier = -1
        remainder = raw
        for tier, token in _TIER_REGEX_TOKENS:
            if token in remainder:
                if tier > max_tier:
                    max_tier = tier
                # 用 '|' 替换而非空串，避免剥离中间片段后左右无关文本粘连成其他 token
                remainder = remainder.replace(token, "|")

        if max_tier >= 0 and not re.sub(r"[\s|]+", "", remainder):
            return "managed", max_tier

        return "custom", -1

    @staticmethod
    def __parse_subscribe_source(source: Optional[str]) -> Tuple[bool, Optional[int]]:
        """
        解析 DownloadAdded.source：
        例如 'Subscribe|{"id": 778, ...}' → (True, 778)。
        """
        raw = str(source or "").strip()
        if not raw or not raw.startswith("Subscribe"):
            return False, None
        if "|" in raw:
            _, payload_str = raw.split("|", 1)
            try:
                obj = json.loads(payload_str)
                if isinstance(obj, dict):
                    sub_id = obj.get("id")
                    if isinstance(sub_id, int) and not isinstance(sub_id, bool) and sub_id > 0:
                        return True, sub_id
            except Exception:  # noqa: BLE001
                pass
        return True, None

    @staticmethod
    def __parse_seasons(raw_seasons: Any, meta: Any = None) -> Optional[Set[int]]:
        """
        解析下载记录涉及的季号集合：
          - 'S01' → {1}
          - 'S01-S02' / 'S01 - S02' → {1, 2}
          - 'S01,S03' → {1, 3}
          - 0 / 'S00' → {0}
          - raw_seasons 为空或无法解析时，回退读取 meta.begin_season / meta.end_season；仍未知返回 None。
        """
        text = "" if raw_seasons is None else str(raw_seasons).strip()
        if text:
            norm_text = re.sub(r"\s*([-~])\s*", r"\1", text)
            seasons: Set[int] = set()
            parse_ok = True
            for part in re.split(r"[,，;/\s]+", norm_text):
                tok = part.strip()
                if not tok:
                    continue
                m = _SEASON_TOKEN_RE.fullmatch(tok)
                if not m:
                    parse_ok = False
                    break
                start_s = int(m.group(1))
                end_s = int(m.group(2)) if m.group(2) is not None else start_s
                if start_s < 0 or end_s < start_s or (end_s - start_s) > _MAX_SEASON_RANGE_SPAN:
                    parse_ok = False
                    break
                seasons.update(range(start_s, end_s + 1))
            if parse_ok and seasons:
                return seasons

        if meta is not None:
            b_s = getattr(meta, "begin_season", None)
            e_s = getattr(meta, "end_season", None)
            if isinstance(b_s, int) and not isinstance(b_s, bool) and b_s >= 0:
                if isinstance(e_s, int) and not isinstance(e_s, bool) and e_s >= b_s:
                    if (e_s - b_s) <= _MAX_SEASON_RANGE_SPAN:
                        return set(range(b_s, e_s + 1))
                    return None
                return {b_s}
        return None

    @staticmethod
    def __list_subscribes(filters: SubscriptionFilter) -> List[Any]:
        """遍历 v3 查询分页，返回符合条件的全部订阅。"""
        subscribes: List[Any] = []
        page_number = 1
        while True:
            page = list_subscriptions(
                filters,
                QueryPageRequest(page=page_number, count=200),
            )
            subscribes.extend(page.items)
            if not page.has_next:
                return subscribes
            page_number += 1

    def __load_handle_list(self) -> List[str]:
        raw = self.get_data("history_handle")
        if not isinstance(raw, list):
            return []
        return [str(x) for x in raw if isinstance(x, str) and x]

    def __load_history_list(self) -> List[Dict[str, Any]]:
        raw = self.get_data("history")
        if not isinstance(raw, list):
            return []
        return [x for x in raw if isinstance(x, dict)]

    def __load_locked_subs(self) -> Dict[str, Dict[str, Any]]:
        raw = self.get_data("locked_subs")
        if not isinstance(raw, dict):
            return {}
        return {str(k): dict(v) for k, v in raw.items() if isinstance(v, dict)}

    @staticmethod
    def __prune_locked_subs(locked_subs: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
        if len(locked_subs) <= _MAX_LOCKED_SUBS:
            return locked_subs
        ordered = sorted(
            locked_subs.items(),
            key=lambda kv: int(kv[1].get("ts") or 0),
        )
        return dict(ordered[-_MAX_LOCKED_SUBS:])

    @eventmanager.register(EventType.DownloadAdded)
    def on_download_added(self, event: Event = None):
        """处理下载添加事件并按安全规则更新对应的电视剧订阅。"""
        if not event or not event.event_data:
            return
        with self._get_lock():
            if not self._enabled:
                return
            chain = self._chain
            if chain is None:
                logger.error("订阅画质锁：v3 订阅事务入口尚未初始化")
                return

            event_snapshot = event.snapshot()
            payload = event_snapshot.payload
            if not isinstance(payload, DownloadAddedContractData):
                logger.warning(
                    f"订阅画质锁：下载事件不符合 v3 契约 "
                    f"{'; '.join(event_snapshot.errors) or event.event_data}"
                )
                return

            has_source_attr = hasattr(payload, "source")
            is_sub_source, source_sub_id = self.__parse_subscribe_source(
                getattr(payload, "source", None) if has_source_attr else None
            )
            if self._only_subscribe_downloads:
                if not has_source_attr:
                    logger.warning(
                        "订阅画质锁：当前宿主 DownloadAdded 事件缺少 source 字段，已自动降级为媒体身份+季号匹配"
                    )
                elif not is_sub_source:
                    logger.debug(f"订阅画质锁：非订阅触发的下载（source={getattr(payload, 'source', None)}），跳过")
                    return

            download_hash = str(getattr(payload, "hash", "") or "").strip()
            if not download_hash:
                logger.warning("订阅画质锁：下载事件缺少有效 hash，跳过")
                return

            history_handle = self.__load_handle_list()
            if download_hash in history_handle:
                logger.debug(f"订阅画质锁：种子 hash {download_hash} 已处理过，跳过")
                return

            download_page = list_download_history(
                DownloadHistoryFilter(download_hash=download_hash),
                QueryPageRequest(page=1, count=1),
            )
            download_history = download_page.items[0] if download_page.items else None
            if not download_history:
                logger.warning(f"订阅画质锁：hash {download_hash} 无下载历史记录")
                return

            if download_history.type != MediaType.TV.value:
                return

            ctx = getattr(payload, "context", None)
            meta = getattr(ctx, "meta_info", None) if ctx is not None else None
            torrent = getattr(ctx, "torrent_info", None) if ctx is not None else None
            resource_pix = getattr(meta, "resource_pix", None) if meta is not None else None
            if not self.__is_4k(resource_pix):
                return

            if not self._lock_resolution and not self._lock_effect:
                logger.debug("订阅画质锁：已关闭分辨率与特效锁定，跳过")
                return

            resource_effect = getattr(meta, "resource_effect", None) if meta is not None else None
            torrent_title = (
                getattr(torrent, "title", None)
                or getattr(download_history, "torrent_name", None)
                or getattr(meta, "org_string", None)
                or ""
            )
            detected_effect = (
                self.__effect_pattern_from_meta(resource_effect, torrent_title=torrent_title)
                if self._lock_effect
                else None
            )

            # 查找目标订阅：优先按事件 source 里的精确订阅 ID，避免多季合包误锁其他季
            subscribes: List[Any] = []
            if source_sub_id is not None:
                candidates = self.__list_subscribes(
                    SubscriptionFilter(ids=(source_sub_id,), media_types=(MediaType.TV,))
                )
                dl_src = _norm_identity(getattr(download_history, "media_source", None))
                dl_mid = _norm_identity(getattr(download_history, "media_id", None))
                for sub in candidates:
                    sub_src = _norm_identity(getattr(sub, "media_source", None))
                    sub_mid = _norm_identity(getattr(sub, "media_id", None))
                    if dl_src and dl_mid and sub_src and sub_mid and (sub_src != dl_src or sub_mid != dl_mid):
                        continue
                    subscribes.append(sub)
            else:
                if not download_history.media_source or not download_history.media_id:
                    logger.warning(
                        f"订阅画质锁：{download_history.title} 的下载历史缺少 v3 规范媒体身份，跳过"
                    )
                    return

                target_seasons = self.__parse_seasons(download_history.seasons, meta=meta)
                all_tv_subs = self.__list_subscribes(
                    SubscriptionFilter(
                        media_source=download_history.media_source,
                        media_id=download_history.media_id,
                        media_types=(MediaType.TV,),
                    )
                )
                if target_seasons is not None:
                    exact = [s for s in all_tv_subs if getattr(s, "season", None) in target_seasons]
                    if not exact and 1 in target_seasons:
                        seasonless = [s for s in all_tv_subs if getattr(s, "season", None) is None]
                        if len(seasonless) == 1:
                            exact = seasonless
                    subscribes = exact
                elif len(all_tv_subs) == 1:
                    subscribes = all_tv_subs
                elif len(all_tv_subs) > 1:
                    logger.info(
                        f"订阅画质锁：{download_history.title} 无法确定下载季号（seasons={download_history.seasons!r}）"
                        f"且存在 {len(all_tv_subs)} 条不同季订阅，跳过以避免误锁"
                    )
                    return

            if not subscribes:
                logger.info(
                    f"订阅画质锁：{download_history.title} "
                    f"{download_history.media_source}:{download_history.media_id} 未找到匹配订阅"
                )
                return

            parsed_res = self.__parse_pix(resource_pix)
            target_resolution = (
                RESOLUTION_4K_PATTERN
                if parsed_res == RESOLUTION_4K_PATTERN or self.__is_4k(resource_pix)
                else (parsed_res or RESOLUTION_4K_PATTERN)
            )

            target_effect_pattern: Optional[str] = None
            target_effect_level = 999
            if detected_effect is not None:
                if self._narrow_to_dv:
                    target_effect_pattern = self.__build_inclusive_effect(detected_effect)
                    target_effect_level = EFFECT_PATTERNS_ORDERED.index(detected_effect)
                else:
                    # 默认安全模式：统一锁定为 HDR 家族（含 DV / HDR10+ / HDR10 / HDR / HDRVivid），屏蔽 SDR 但绝不锁死单档卡断追更
                    target_effect_pattern = EFFECT_PATTERN_HDR_FAMILY
                    target_effect_level = len(EFFECT_PATTERNS_ORDERED) - 1

            updated_any = False
            actor = SimpleNamespace(name=self.__class__.__name__, is_superuser=True)
            locked_subs = self.__load_locked_subs()
            locked_subs_dirty = False
            history = self.__load_history_list()
            history_dirty = False

            with chain.sync_subscription_mutation_scope() as mutation:
                for subscribe in subscribes:
                    sub_key = str(subscribe.id)
                    prior_lock = locked_subs.get(sub_key) or {}
                    update_dict: Dict[str, Any] = {}

                    if self._lock_resolution:
                        current_res = str(subscribe.resolution or "").strip()
                        if self._only_when_empty and current_res:
                            logger.info(
                                f"订阅画质锁：订阅「{subscribe.name}」已设置分辨率，跳过分辨率（仅空缺时写入已开启）"
                            )
                        elif (
                            self._respect_manual_clear
                            and prior_lock.get("resolution")
                            and current_res != target_resolution
                        ):
                            logger.info(
                                f"订阅画质锁：订阅「{subscribe.name}」的分辨率曾被锁定后清空或调整（当前={current_res or '空'}），跳过重复锁定"
                            )
                        elif current_res != target_resolution:
                            update_dict["resolution"] = target_resolution

                    if self._lock_effect and target_effect_pattern:
                        current_fx = str(subscribe.effect or "").strip()
                        cur_kind, cur_level = self.__classify_existing_effect(current_fx)
                        prior_fx_level = prior_lock.get("effect_level")
                        prior_fx_loosened = (
                            cur_kind == "empty"
                            or (
                                cur_kind == "managed"
                                and isinstance(prior_fx_level, int)
                                and not isinstance(prior_fx_level, bool)
                                and cur_level > prior_fx_level
                            )
                        )
                        if self._only_when_empty and current_fx:
                            logger.info(
                                f"订阅画质锁：订阅「{subscribe.name}」已设置特效，跳过特效（仅空缺时写入已开启）"
                            )
                        elif self._respect_manual_clear and prior_lock.get("effect") and prior_fx_loosened:
                            logger.info(
                                f"订阅画质锁：订阅「{subscribe.name}」的特效曾被锁定后清空或松绑，跳过重复锁定"
                            )
                        elif cur_kind == "custom":
                            logger.info(
                                f"订阅画质锁：订阅「{subscribe.name}」存在自定义特效（{current_fx}），跳过以免覆盖"
                            )
                        elif cur_level > target_effect_level and current_fx != target_effect_pattern:
                            update_dict["effect"] = target_effect_pattern
                            logger.info(
                                f"订阅画质锁：订阅「{subscribe.name}」特效锁定 "
                                f"({current_fx or '空'} → {target_effect_pattern})"
                            )

                    if not update_dict:
                        logger.debug(f"订阅画质锁：订阅「{subscribe.name}」无需更新（已与目标一致或受选项跳过）")
                        continue

                    result = mutation.update(
                        subscribe.id,
                        update_dict,
                        actor,
                        scene="plugin:subscribe-quality-lock",
                    )
                    if result is None or not result.business_committed:
                        logger.warning(f"订阅画质锁：订阅「{subscribe.name}」更新未提交")
                        continue

                    updated_any = True
                    rec = dict(prior_lock)
                    if "resolution" in update_dict:
                        rec["resolution"] = True
                    if "effect" in update_dict:
                        rec["effect"] = True
                        rec["effect_level"] = target_effect_level
                    rec["ts"] = int(time.time())
                    locked_subs[sub_key] = rec
                    locked_subs_dirty = True

                    parts = []
                    if "resolution" in update_dict:
                        parts.append(f"分辨率={update_dict['resolution']}")
                    if "effect" in update_dict:
                        parts.append(f"特效={update_dict['effect']}")
                    logger.info(f"订阅画质锁：已将订阅「{subscribe.name}」更新：{', '.join(parts)}")

                    history.append({
                        "name": subscribe.name,
                        "type": "4K 下载后更新订阅规则",
                        "content": json.dumps(update_dict, ensure_ascii=False),
                        "time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time())),
                    })
                    history_dirty = True

            if locked_subs_dirty:
                self.save_data("locked_subs", self.__prune_locked_subs(locked_subs))
            if history_dirty:
                self.save_data(key="history", value=history[-_MAX_HISTORY_RECORDS:])
            if updated_any:
                history_handle.append(download_hash)
                self.save_data("history_handle", history_handle[-_MAX_HANDLE_RECORDS:])

    def get_state(self) -> bool:
        """返回插件启用状态。"""
        return bool(self._enabled)

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """返回插件远程命令列表。"""
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        """返回插件 API 列表。"""
        return []

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        """返回插件配置表单与默认值。"""
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "enabled",
                                            "label": "启用",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "lock_resolution",
                                            "label": "锁定分辨率（4K）",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "lock_effect",
                                            "label": "锁定特效（HDR 家族）",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "only_subscribe_downloads",
                                            "label": "仅订阅触发的下载生效",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "respect_manual_clear",
                                            "label": "清空或松绑后不再重复锁定",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "only_when_empty",
                                            "label": "仅空缺时写入（分辨率/特效分项）",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "narrow_to_dv",
                                            "label": "允许特效收窄至仅限杜比视界（慎开）",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "clear_handle",
                                            "label": "清空已处理与锁定记录",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "clear_history",
                                            "label": "清空操作历史",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": "电视剧下载到 4K 资源后按开关锁定对应订阅：默认仅对订阅触发的下载生效，"
                                            "优先按事件订阅 ID 精确匹配（多季合包不误锁他季）。"
                                            "特效默认锁定为包含 DV、HDR10+、HDR10、HDR 与 HDRVivid 的整体条件，"
                                            "屏蔽 SDR 且避免单集 DV 卡断后续剧集；若手动清空或被解阻松绑，默认不再重复写回。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "lock_resolution": True,
            "lock_effect": True,
            "narrow_to_dv": False,
            "only_when_empty": False,
            "only_subscribe_downloads": True,
            "respect_manual_clear": True,
            "clear_history": False,
            "clear_handle": False,
        }

    def get_page(self) -> List[dict]:
        """返回插件操作历史页面。"""
        rows = self.__load_history_list()
        if not rows:
            return [
                {
                    "component": "div",
                    "text": "暂无操作记录",
                    "props": {"class": "text-center"},
                }
            ]
        rows = sorted(rows, key=lambda x: x.get("time") or "", reverse=True)

        tbody = [
            {
                "component": "tr",
                "props": {"class": "text-sm"},
                "content": [
                    {"component": "td", "props": {"class": "whitespace-nowrap"}, "text": h.get("time")},
                    {"component": "td", "text": h.get("name")},
                    {"component": "td", "text": h.get("type")},
                    {"component": "td", "text": h.get("content") or ""},
                ],
            }
            for h in rows
        ]

        return [
            {
                "component": "VRow",
                "content": [
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            {
                                "component": "VTable",
                                "props": {"hover": True},
                                "content": [
                                    {
                                        "component": "thead",
                                        "content": [
                                            {
                                                "component": "th",
                                                "props": {"class": "text-start ps-4"},
                                                "text": "时间",
                                            },
                                            {
                                                "component": "th",
                                                "props": {"class": "text-start ps-4"},
                                                "text": "订阅",
                                            },
                                            {
                                                "component": "th",
                                                "props": {"class": "text-start ps-4"},
                                                "text": "类型",
                                            },
                                            {
                                                "component": "th",
                                                "props": {"class": "text-start ps-4"},
                                                "text": "内容",
                                            },
                                        ],
                                    },
                                    {"component": "tbody", "content": tbody},
                                ],
                            }
                        ],
                    }
                ],
            }
        ]

    def stop_service(self):
        """释放插件持有的宿主链入口。"""
        with self._get_lock():
            self._chain = None
