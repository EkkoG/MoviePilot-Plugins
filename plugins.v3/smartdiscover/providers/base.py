"""媒体服务器适配抽象层：为接入 Emby、Jellyfin、Plex、飞牛等提供统一接口。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Optional, Tuple

from ..discovery import MediaLibrarySnapshot


class ProviderScanError(RuntimeError):
    """媒体服务器库存或用户行为扫描失败时抛出（Fail-Closed）。"""


@dataclass(frozen=True)
class ProviderScanOptions:
    """传递给媒体服务器适配器的扫描选项。"""

    sync_libraries: Tuple[str, ...] = ()
    excluded_libraries: Tuple[str, ...] = ()
    excluded_users: Tuple[str, ...] = ()
    skip_adult_providers: bool = True


class MediaLibraryProvider(ABC):
    """
    媒体服务器适配器抽象基类。

    接入新媒体服务器（例如 Jellyfin、Plex、飞牛影视等）时：
    1. 在 `providers/` 目录新建模块并继承本类；
    2. 声明与 MoviePilot 媒体服务器配置一致的 `server_type`（如 `"jellyfin"` / `"plex"`）；
    3. 使用 `@register_provider("<server_type>")` 注册；
    4. 实现 `scan(...)` 返回标准 `MediaLibrarySnapshot`，任意关键库存读取失败必须抛出 `ProviderScanError`。
    """

    server_type: str = ""
    display_name: str = ""
    supports_tagging: bool = False

    @abstractmethod
    def scan(
        self,
        *,
        server_name: str,
        service_info: Any,
        options: ProviderScanOptions,
    ) -> MediaLibrarySnapshot:
        """
        扫描媒体服务器的库存（电影、剧集、已入库季号）与多用户观影行为。

        :param server_name: MoviePilot 中配置的媒体服务器名称
        :param service_info: `MediaServerHelper().get_services()` 返回的 `ServiceInfo`
        :param options: 扫描过滤选项（同步库、排除库、排除用户、成人过滤）
        :return: 标准化 `MediaLibrarySnapshot`
        :raises ProviderScanError: 任一核心库存查询失败时抛出，阻止在库存不明时误下单
        """
        raise NotImplementedError

    def tag_item(
        self,
        *,
        server_name: str,
        service_info: Any,
        media_type: str,
        tmdb_id: int,
        tag: str,
    ) -> Optional[str]:
        """
        可选能力：为媒体服务器中已入库的指定影片打上推广标签（供下游推荐插件识别优先曝光）。

        :return: 成功打标（或标签已存在）时返回媒体服务器条目 ID；影片尚未被媒体服务器扫入库时返回 None
        """
        return None

    def untag_item(
        self,
        *,
        server_name: str,
        service_info: Any,
        item_id: str,
        tag: str,
    ) -> bool:
        """
        可选能力：摘除已到期的推广标签，保持媒体库整洁。

        :return: 摘除成功返回 True，否则返回 False
        """
        return False
