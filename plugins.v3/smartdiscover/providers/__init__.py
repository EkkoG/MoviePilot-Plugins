"""媒体服务器适配器注册表。"""

from __future__ import annotations

from typing import Callable, Dict, List, Optional, Type

from .base import MediaLibraryProvider, ProviderScanError, ProviderScanOptions
from .emby import EmbyInventoryClient, EmbyProvider

_PROVIDER_REGISTRY: Dict[str, Type[MediaLibraryProvider]] = {}


def register_provider(server_type: str) -> Callable[[Type[MediaLibraryProvider]], Type[MediaLibraryProvider]]:
    """注册媒体服务器适配器类，键与 MoviePilot 媒体服务器配置中的 type 一致。"""
    normalized = str(server_type or "").strip().lower()
    if not normalized:
        raise ValueError("server_type 不能为空")

    def _decorator(cls: Type[MediaLibraryProvider]) -> Type[MediaLibraryProvider]:
        _PROVIDER_REGISTRY[normalized] = cls
        return cls

    return _decorator


def get_provider(server_type: Optional[str]) -> Optional[MediaLibraryProvider]:
    """按媒体服务器类型创建对应适配器实例，未适配时返回 None。"""
    key = str(server_type or "").strip().lower()
    provider_cls = _PROVIDER_REGISTRY.get(key)
    return provider_cls() if provider_cls else None


def list_supported_server_types() -> List[str]:
    """返回当前已适配的媒体服务器类型列表。"""
    return sorted(_PROVIDER_REGISTRY.keys())


# 默认注册内置适配器；后续接入 Jellyfin / Plex / 飞牛等只需追加注册即可
register_provider("emby")(EmbyProvider)

__all__ = [
    "EmbyInventoryClient",
    "EmbyProvider",
    "MediaLibraryProvider",
    "ProviderScanError",
    "ProviderScanOptions",
    "get_provider",
    "list_supported_server_types",
    "register_provider",
]
