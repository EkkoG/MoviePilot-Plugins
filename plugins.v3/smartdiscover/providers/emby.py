"""Emby 媒体服务器适配器（Fail-Closed，直连不走容器代理环境变量）。"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple
import requests

from ..discovery import MediaLibrarySnapshot, build_library_snapshot, sanitize_secret_text
from .base import MediaLibraryProvider, ProviderScanError, ProviderScanOptions


def normalize_emby_base_url(host: str) -> str:
    """
    标准化 Emby 基础地址：
    - 兼容 MoviePilot 中可能缺少协议头的写法（如 192.168.33.120:8096 -> http://192.168.33.120:8096）
    - 去掉尾部斜杠以及多余的 /emby 后缀，避免拼出 /emby/emby/... 404
    """
    base = (host or "").strip()
    if not base:
        return ""
    if not base.lower().startswith(("http://", "https://")):
        base = f"http://{base}"
    base = base.rstrip("/")
    if base.lower().endswith("/emby"):
        base = base[:-5].rstrip("/")
    return base


class EmbyInventoryClient:
    """直连 Emby REST API 扫描全量媒体库与多用户观影记录。"""

    def __init__(self, host: str, apikey: str, timeout: int = 20) -> None:
        base = normalize_emby_base_url(host)
        if not base:
            raise ProviderScanError("Emby 服务器地址为空")
        if not (apikey or "").strip():
            raise ProviderScanError("Emby API Key 为空")
        self._base_url = base
        self._apikey = apikey.strip()
        self._timeout = timeout
        # 显式关闭环境变量代理继承，避免容器配置了 HTTP_PROXY/HTTPS_PROXY 时误代理内网 Emby
        self._session = requests.Session()
        self._session.trust_env = False

    def close(self) -> None:
        try:
            self._session.close()
        except Exception:  # noqa: BLE001
            pass

    def _get_json(self, path: str, params: Optional[Dict[str, Any]] = None) -> Any:
        url = f"{self._base_url}{path}"
        headers = {"X-Emby-Token": self._apikey, "Accept": "application/json"}
        try:
            resp = self._session.get(
                url,
                params=params,
                headers=headers,
                timeout=self._timeout,
                allow_redirects=False,
            )
            if resp.status_code >= 300:
                raise ProviderScanError(f"Emby 接口 {path} 返回状态码 {resp.status_code}")
            return resp.json()
        except ProviderScanError:
            raise
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc), [self._apikey])
            raise ProviderScanError(f"请求 Emby 接口 {path} 失败: {safe_err}") from exc

    def _get_paginated_items(
        self,
        path: str,
        base_params: Dict[str, Any],
        page_size: int = 500,
        max_pages: int = 100,
    ) -> List[Dict[str, Any]]:
        if max_pages <= 0:
            raise ProviderScanError(f"Emby 接口 {path} 分页上限配置非法")
        results: List[Dict[str, Any]] = []
        start_index = 0
        total: Any = None
        for _ in range(max_pages):
            params = dict(base_params)
            params["StartIndex"] = start_index
            params["Limit"] = page_size
            payload = self._get_json(path, params=params)
            if not isinstance(payload, dict):
                raise ProviderScanError(f"Emby 接口 {path} 返回格式异常")
            items = payload.get("Items")
            if not isinstance(items, list):
                raise ProviderScanError(f"Emby 接口 {path} 缺少 Items 列表")
            results.extend(item for item in items if isinstance(item, dict))
            total = payload.get("TotalRecordCount")
            if not items or len(items) < page_size:
                break
            start_index += len(items)
            if isinstance(total, int) and not isinstance(total, bool) and start_index >= total:
                break
        else:
            # 达到 max_pages 仍未自然结束（无论 TotalRecordCount 是否存在），一律 Fail-Closed
            raise ProviderScanError(
                f"Emby 接口 {path} 条目数超过分页上限（已拉取 {start_index}/{total if total is not None else '未知'}），为防止误订已中止"
            )
        return results

    def list_libraries(self) -> List[Dict[str, str]]:
        """列出 Emby 顶层媒体库（id 与 name）。"""
        payload = self._get_json("/emby/Library/MediaFolders")
        items = payload.get("Items") if isinstance(payload, dict) else []
        libraries: List[Dict[str, str]] = []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            lib_id = str(item.get("Id") or "").strip()
            name = str(item.get("Name") or "").strip()
            if lib_id:
                libraries.append({"id": lib_id, "name": name})
        return libraries

    def list_active_users(self, excluded_users: Tuple[str, ...] = ()) -> List[Tuple[str, str]]:
        """列出未禁用且未被排除的 Emby 用户 (user_id, username)。"""
        payload = self._get_json("/emby/Users")
        if not isinstance(payload, list):
            raise ProviderScanError("Emby /emby/Users 返回格式异常")
        excluded_l = {u.strip().casefold() for u in excluded_users if u.strip()}
        users: List[Tuple[str, str]] = []
        for user in payload:
            if not isinstance(user, dict):
                continue
            policy = user.get("Policy") or {}
            if isinstance(policy, dict) and policy.get("IsDisabled"):
                continue
            uid = str(user.get("Id") or "").strip()
            uname = str(user.get("Name") or uid).strip()
            if not uid:
                continue
            if uid.casefold() in excluded_l or uname.casefold() in excluded_l:
                continue
            users.append((uid, uname))
        return users

    def scan_snapshot(
        self,
        *,
        server_name: str,
        options: ProviderScanOptions,
    ) -> MediaLibrarySnapshot:
        """
        执行完整 Emby 库存与多用户观影行为扫描（Fail-Closed）。

        - 全量扫描所有媒体库以构建完整去重库存（防止被排除或未同步库中的片被误当成库外新片）；
        - `excluded_libraries` 与 `sync_libraries` 仅限制哪些库参与观影口味统计与种子提取；
        - 若存在顶层媒体库，但筛选后没有任何可用于种子提取的库，直接抛出 ProviderScanError。
        """
        libraries = self.list_libraries()
        excluded_names_l = {n.strip().casefold() for n in options.excluded_libraries if n.strip()}
        raw_sync = [str(x).strip() for x in options.sync_libraries if str(x).strip()]
        # 与 MoviePilot Emby 模块保持一致：sync_libraries 只要包含 "all" 即表示不限制
        has_all = any(x.lower() == "all" for x in raw_sync)
        sync_set = set() if has_all else set(raw_sync)

        seed_excluded_lib_ids: set[str] = set()
        seed_included_lib_ids: List[str] = []
        for lib in libraries:
            lib_id = lib["id"]
            lib_name_l = lib["name"].casefold()
            if lib_name_l in excluded_names_l or lib_id.casefold() in excluded_names_l:
                seed_excluded_lib_ids.add(lib_id)
                continue
            if sync_set and lib_id not in sync_set:
                seed_excluded_lib_ids.add(lib_id)
                continue
            seed_included_lib_ids.append(lib_id)

        if libraries and not seed_included_lib_ids:
            raise ProviderScanError("筛选后没有可用的 Emby 媒体库，请检查排除媒体库或同步库配置")

        # 全量按库扫描库存，确保 excluded_libraries 中的影片同样参与全库去重（但标记 _LibraryId 以区分种子资格）
        all_items: List[Dict[str, Any]] = []
        if libraries:
            for lib in libraries:
                lib_id = lib["id"]
                lib_items = self._get_paginated_items(
                    "/emby/Items",
                    {
                        "ParentId": lib_id,
                        "Recursive": "true",
                        "IncludeItemTypes": "Movie,Series,Season",
                        "Fields": "ProviderIds,Genres,ProductionYear,OriginalTitle,ParentId,SeriesId,IndexNumber",
                    },
                )
                for it in lib_items:
                    it["_LibraryId"] = lib_id
                all_items.extend(lib_items)
        else:
            all_items = self._get_paginated_items(
                "/emby/Items",
                {
                    "Recursive": "true",
                    "IncludeItemTypes": "Movie,Series,Season",
                    "Fields": "ProviderIds,Genres,ProductionYear,OriginalTitle,ParentId,SeriesId,IndexNumber",
                },
            )

        users = self.list_active_users(excluded_users=options.excluded_users)
        user_signals: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
        for uid, _uname in users:
            common_params = {
                "Recursive": "true",
                "IncludeItemTypes": "Movie,Series",
                "Fields": "ProviderIds,Genres,ProductionYear,OriginalTitle,ParentId,UserData",
            }
            played = self._get_paginated_items(
                f"/emby/Users/{uid}/Items",
                {**common_params, "Filters": "IsPlayed"},
            )
            favorite = self._get_paginated_items(
                f"/emby/Users/{uid}/Items",
                {**common_params, "Filters": "IsFavorite"},
            )
            # Emby 4.8+ 必须使用 Filters=IsResumable（IsResumable=true 会被忽略导致全库遍历全部剧集）
            resumable = self._get_paginated_items(
                f"/emby/Users/{uid}/Items",
                {
                    "Recursive": "true",
                    "IncludeItemTypes": "Movie,Episode",
                    "Fields": "ProviderIds,Genres,ProductionYear,ParentId,SeriesId,UserData",
                    "Filters": "IsResumable",
                },
            )
            user_signals[uid] = {
                "played": played,
                "favorite": favorite,
                "resumable": resumable,
            }

        return build_library_snapshot(
            all_items,
            user_signals,
            server_type="emby",
            server_name=server_name,
            seed_excluded_library_ids=seed_excluded_lib_ids,
            skip_adult_providers=options.skip_adult_providers,
            restrict_signals_to_library=bool(seed_excluded_lib_ids),
        )


class EmbyProvider(MediaLibraryProvider):
    """Emby 媒体服务器适配器实现。"""

    server_type = "emby"
    display_name = "Emby"

    def scan(
        self,
        *,
        server_name: str,
        service_info: Any,
        options: ProviderScanOptions,
    ) -> MediaLibrarySnapshot:
        conf_obj = getattr(service_info, "config", None)
        conf_dict = getattr(conf_obj, "config", None) or {}
        instance = getattr(service_info, "instance", None)

        # 优先使用已初始化实例规范化后的地址，回退到原始配置字典
        host = str(getattr(instance, "_host", "") or conf_dict.get("host") or "").strip()
        apikey = str(getattr(instance, "_apikey", "") or conf_dict.get("apikey") or "").strip()
        if not host or not apikey:
            raise ProviderScanError(f"Emby 服务器「{server_name}」缺少地址或 API Key")

        client = EmbyInventoryClient(host=host, apikey=apikey)
        try:
            return client.scan_snapshot(server_name=server_name, options=options)
        finally:
            client.close()
