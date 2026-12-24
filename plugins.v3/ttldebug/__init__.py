"""
TTL调试(一次性诊断插件)

用途:
  排查 / 验证 MoviePilot 内存缓存后端(app.sdk.cache.MemoryBackend)的 TTL 行为。
  打印每个 region 的默认 ttl、缓存类型、maxsize、条目数;
  对支持 per-key ttl 的 _MemoryTLRUCache(基于 cachetools.TLRUCache),
  进一步打印每个 key 的过期时刻与剩余存活秒数。

  打开「启用」开关并保存后立即写入日志(搜索 ttl-debug)。用完请关闭并卸载。
"""

import time
from typing import Any, Dict, List, Tuple

from app.sdk.cache import MemoryBackend
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase


def _fmt_secs(secs) -> str:
    """把秒数转换为便于诊断的紧凑文本。"""
    if not isinstance(secs, (int, float)):
        return "?"
    if secs < 0:
        return f"{secs:.0f}s(已过期)"
    if secs < 3600:
        return f"{secs:.0f}s"
    if secs < 86400:
        return f"{secs/3600:.2f}h"
    return f"{secs/86400:.2f}d({secs/3600:.1f}h)"


class TtlDebug(_PluginBase):
    """打印 MoviePilot v3 内存缓存区域与单键 TTL 诊断信息。"""

    plugin_name = "TTL调试"
    plugin_desc = "一次性诊断:打印内存缓存各 region 及每个 key 的 TTL(排查 per-key ttl)"
    plugin_icon = "bug.png"
    plugin_version = "0.4.1"
    plugin_author = "EkkoG"
    author_url = "https://github.com/EkkoG/MoviePilot-Plugins"
    plugin_config_prefix = "ttldebug_"
    plugin_order = 99
    auth_level = 1

    _enabled: bool = False
    # 每个 region 最多打印多少个 key 的明细,防止刷屏
    _max_keys_per_region: int = 50

    def init_plugin(self, config: dict = None):
        """保存启用状态，并在启用时立即打印一次诊断。"""
        self._enabled = bool(config and config.get("enabled"))
        if self._enabled:
            self._dump()

    def get_state(self) -> bool:
        """返回插件启用状态。"""
        return bool(self._enabled)

    @staticmethod
    def stop_service():
        """本插件没有后台服务需要释放。"""

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """返回插件远程命令列表。"""
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        """返回手动刷新 TTL 诊断的接口。"""
        return [
            {
                "path": "/refresh",
                "endpoint": self.refresh,
                "auth": "bear",
                "methods": ["POST"],
                "summary": "重新打印缓存 TTL",
                "description": "触发一次缓存 region 与 per-key TTL 的日志打印",
            }
        ]

    def refresh(self) -> Dict[str, Any]:
        """
        刷新按钮回调:重新打印一次缓存 TTL 到日志
        """
        try:
            self._dump()
            return {"success": True, "message": "已打印,请到日志搜索 ttl-debug", "data": None}
        except Exception as error:  # noqa: BLE001
            logger.exception(f"[ttl-debug] 刷新失败: {error}")
            return {"success": False, "message": f"打印失败: {error}", "data": None}

    def _dump(self):
        """在宿主缓存锁内打印区域默认 TTL 与单键剩余时间。"""
        caches = getattr(MemoryBackend, "_region_caches", None)
        cache_lock = getattr(MemoryBackend, "_lock", None)
        if caches is None or cache_lock is None:
            raise RuntimeError("MemoryBackend 缺少 v3 区域缓存诊断接口")

        with cache_lock:
            logger.error(f"[ttl-debug] ===== 共 {len(caches)} 个 region =====")

            for region_name, rc in sorted(caches.items()):
                self._dump_region(region_name, rc)

            # 重点关注 115 r302 缓存
            target_region = MemoryBackend.get_region("p115strmhelper_r302_cache")
            target = caches.get(target_region)
            if target is None:
                logger.error(f"[ttl-debug] 未找到 {target_region}")
            else:
                target_ttl = getattr(target, "ttl", None)
                logger.error(
                    f"[ttl-debug] >>> p115strmhelper_r302_cache 默认 ttl = "
                    f"{target_ttl if target_ttl is not None else '不适用'} 秒 ≈ "
                    f"{_fmt_secs(target_ttl)}"
                )

    def _dump_region(self, region_name: str, rc):
        """打印一个缓存区域的容量、默认 TTL 和单键过期明细。"""
        ctype = type(rc).__name__
        default_ttl = getattr(rc, "ttl", None)
        maxsize = getattr(rc, "maxsize", None)
        try:
            size = len(rc)
        except Exception:  # noqa
            size = "?"

        logger.error(
            f"[ttl-debug] region={region_name} type={ctype} "
            f"默认ttl={default_ttl}({_fmt_secs(default_ttl)}) maxsize={maxsize} size={size}"
        )

        # 仅对支持 per-key ttl 的 TLRUCache 打印每个 key 的过期明细
        items_map = getattr(rc, "_TLRUCache__items", None)
        if items_map is None:
            if ctype != "LRUCache":
                logger.error(f"[ttl-debug]   (无法读取 per-key 过期信息,type={ctype})")
            return
        if not items_map:
            logger.error("[ttl-debug]   per-key 明细(当前无 key)")
            return

        timer = getattr(rc, "timer", None)
        now = timer() if callable(timer) else time.monotonic()
        logger.error(f"[ttl-debug]   per-key 明细(共 {len(items_map)} 条,最多列 {self._max_keys_per_region} 条):")
        for idx, (key, item) in enumerate(items_map.items()):
            if idx >= self._max_keys_per_region:
                logger.error(f"[ttl-debug]   ... 其余 {len(items_map) - self._max_keys_per_region} 条省略")
                break
            expires = getattr(item, "expires", None)
            removed = getattr(item, "removed", None)
            remaining = (expires - now) if isinstance(expires, (int, float)) else None
            expires_text = f"{expires:.0f}" if isinstance(expires, (int, float)) else "?"
            key_disp = key if len(str(key)) <= 60 else str(key)[:57] + "..."
            logger.error(
                f"[ttl-debug]     key={key_disp} "
                f"剩余={_fmt_secs(remaining)} expires={expires_text} removed={removed}"
            )

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        """返回插件启用开关。"""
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
                                            "text": "打开「启用」并保存后,立即把各缓存 region 的默认 TTL 与"
                                            "每个 key 的剩余存活时间写入日志(搜索 ttl-debug)。看完请关闭并卸载。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                ],
            }
        ], {"enabled": False}

    def get_page(self) -> List[dict]:
        """返回手动刷新 TTL 诊断的数据页。"""
        return [
            {
                "component": "VCard",
                "props": {"variant": "outlined"},
                "content": [
                    {
                        "component": "VCardText",
                        "props": {"class": "pa-6 d-flex flex-column align-center"},
                        "content": [
                            {
                                "component": "VBtn",
                                "props": {
                                    "color": "primary",
                                    "variant": "elevated",
                                    "size": "large",
                                    "prepend-icon": "mdi-refresh",
                                    "class": "mb-3",
                                },
                                "text": "刷新并打印 TTL",
                                "events": {
                                    "click": {
                                        "api": "plugin/TtlDebug/refresh",
                                        "method": "post",
                                    },
                                },
                            },
                            {
                                "component": "div",
                                "props": {"class": "text-caption text-medium-emphasis"},
                                "text": "点击后把各缓存 region 的默认 TTL 与每个 key 的剩余存活时间写入日志(搜索 ttl-debug)",
                            },
                        ],
                    },
                ],
            }
        ]
