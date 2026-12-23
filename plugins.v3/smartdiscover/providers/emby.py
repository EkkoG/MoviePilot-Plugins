"""Emby 媒体服务器适配器（Fail-Closed，直连不走容器代理环境变量）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import re
from typing import Any, Dict, List, Optional, Set, Tuple
import requests

from ..discovery import (
    MediaLibrarySnapshot,
    build_library_snapshot,
    normalize_title,
    parse_iso_datetime,
    sanitize_secret_text,
)
from .base import MediaLibraryProvider, ProviderScanError, ProviderScanOptions

# Emby 4.8 (VideoPlayback/VideoPlaybackStopped) & Emby 4.9/4.10/4.11+ (playback.start/playback.stop)
_EMBY_PB_START_TYPES = frozenset({"VideoPlayback", "playback.start"})
_EMBY_PB_STOP_TYPES = frozenset({"VideoPlaybackStopped", "playback.stop"})
_EMBY_PB_TYPES = _EMBY_PB_START_TYPES | _EMBY_PB_STOP_TYPES
_EMBY_WS_RE = re.compile(r"\s+")

# 解析 Emby ActivityLog 中的真实播放事件（兼容 4.8–4.11+ 与简中/繁中/英文，单空格防回溯）
_EMBY_PB_CN_RE = re.compile(r"^(?P<user>.+?) 在 .+? 上(?:开始|開始|停止|正在|已完成|已停止)播放 (?P<title>.+)$")
_EMBY_PB_HK_RE = re.compile(r"^(?P<user>.+?) (?:正在|已在) .+? 上(?:完成|停止)?播放 (?P<title>.+)$")
_EMBY_PB_TW_RE = re.compile(r"^(?P<user>.+?) (?:正在|已經在|已在) .+? (?:停止|完成)?播放 (?P<title>.+)$")
_EMBY_PB_EN_RE = re.compile(
    r"^(?P<user>.+?) (?:is playing|has started playing|has finished playing|has stopped playing) (?P<title>.+) on .+$",
    re.IGNORECASE,
)
# Emby 4.9/4.10+ 简体中文停止播放倒置语序："{设备} 上 {用户} 已停止播放 {片名}"
_EMBY_PB_CN_REV_STOP_RE = re.compile(r"^.+? 上 (?P<user>.+?) 已(?:停止|完成)播放 (?P<title>.+)$")


def parse_emby_activity_playback(entry: Dict[str, Any]) -> Optional[Tuple[str, str]]:
    """从 Emby ActivityLog 的播放条目（兼容 4.8–4.11+）提取 (username, raw_title)。"""
    etype = str(entry.get("Type") or "").strip()
    if etype not in _EMBY_PB_TYPES:
        return None
    name = _EMBY_WS_RE.sub(" ", str(entry.get("Name") or "")).strip()
    if not name:
        return None
    m = (
        _EMBY_PB_CN_RE.match(name)
        or _EMBY_PB_HK_RE.match(name)
        or _EMBY_PB_TW_RE.match(name)
        or _EMBY_PB_EN_RE.match(name)
    )
    if not m and etype in _EMBY_PB_STOP_TYPES:
        m = _EMBY_PB_CN_REV_STOP_RE.match(name)
    if not m:
        return None
    user = m.group("user").strip()
    title = m.group("title").strip()
    if not user or not title:
        return None
    return user, title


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

    def _post_json(
        self,
        path: str,
        body: Dict[str, Any],
        *,
        ok_statuses: Tuple[int, ...] = (),
    ) -> int:
        url = f"{self._base_url}{path}"
        headers = {
            "X-Emby-Token": self._apikey,
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        try:
            resp = self._session.post(
                url,
                json=body,
                headers=headers,
                timeout=self._timeout,
                allow_redirects=False,
            )
            if resp.status_code >= 300 and resp.status_code not in ok_statuses:
                raise ProviderScanError(f"Emby 写入接口 {path} 返回状态码 {resp.status_code}")
            return int(resp.status_code)
        except ProviderScanError:
            raise
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc), [self._apikey])
            raise ProviderScanError(f"请求 Emby 写入接口 {path} 失败: {safe_err}") from exc

    def find_item_by_tmdb(self, media_type: str, tmdb_id: int) -> Optional[Dict[str, Any]]:
        """按 TMDB ID 精确定位 Emby 中已入库的 Movie 或 Series 条目。"""
        emby_type = "Movie" if media_type == "movie" else "Series"
        payload = self._get_json(
            "/emby/Items",
            params={
                "Recursive": "true",
                "IncludeItemTypes": emby_type,
                "AnyProviderIdEquals": f"tmdb.{tmdb_id}",
                "Fields": "ProviderIds,Tags",
                "Limit": 20,
            },
        )
        items = payload.get("Items") if isinstance(payload, dict) else []
        target_str = str(tmdb_id)
        for item in items or []:
            if not isinstance(item, dict):
                continue
            pids = item.get("ProviderIds") or {}
            if not isinstance(pids, dict):
                continue
            matched = any(
                str(k).strip().lower() in ("tmdb", "tmdbid", "tmdb_id") and str(v).strip() == target_str
                for k, v in pids.items()
            )
            if matched and item.get("Id"):
                return item
        return None

    def add_tag(self, item_id: str, tag: str) -> bool:
        """通过 Emby 4.8+ 原子标签接口追加标签，不影响已有标签与元数据。"""
        clean_tag = (tag or "").strip()
        clean_id = (item_id or "").strip()
        if not clean_id or not clean_tag:
            return False
        self._post_json(f"/emby/Items/{clean_id}/Tags/Add", {"Tags": [{"Name": clean_tag}]})
        return True

    def remove_tag(self, item_id: str, tag: str) -> bool:
        """通过 Emby 4.8+ 原子标签接口摘除指定标签；若条目已被删除（404）则视作已清理成功。"""
        clean_tag = (tag or "").strip()
        clean_id = (item_id or "").strip()
        if not clean_id or not clean_tag:
            return False
        self._post_json(
            f"/emby/Items/{clean_id}/Tags/Delete",
            {"Tags": [{"Name": clean_tag}]},
            ok_statuses=(404,),
        )
        return True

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

    def fetch_recent_playback_titles(
        self,
        users: List[Tuple[str, str]],
        *,
        days: int = 120,
        now_utc: Optional[datetime] = None,
    ) -> Tuple[Optional[Dict[str, Set[str]]], Optional[datetime]]:
        """
        读取近 N 天 Emby ActivityLog 中的真实播放记录，用于区分「真正播放过」与「仅手动点击标记已看」。
        - 失败或服务端无播放日志时返回 (None, None)，平滑回退到普通 UserData，不影响 Fail-Closed 主流程。
        - 若触发分页上限，将有效窗口起点收窄到实际拉到的最早时间，避免误伤更早期的真实观看记录。
        """
        ref_now = now_utc or datetime.now(timezone.utc)
        if ref_now.tzinfo is None:
            ref_now = ref_now.replace(tzinfo=timezone.utc)
        else:
            ref_now = ref_now.astimezone(timezone.utc)
        min_date = ref_now - timedelta(days=max(1, days))
        min_date_str = min_date.strftime("%Y-%m-%dT%H:%M:%SZ")
        uid_by_norm_id = {uid.replace("-", "").strip().casefold(): uid for uid, _uname in users if uid}
        name_to_uid = {uname.strip().casefold(): uid for uid, uname in users if uname and uid}
        if not name_to_uid and not uid_by_norm_id:
            return None, None

        playback_by_uid: Dict[str, Set[str]] = {}
        found_any_playback = False
        oldest_seen: Optional[datetime] = None
        page_size = 500
        max_pages = 20

        try:
            for page in range(max_pages):
                data = self._get_json(
                    "/emby/System/ActivityLog/Entries",
                    {
                        "MinDate": min_date_str,
                        "HasUserId": "true",
                        "StartIndex": page * page_size,
                        "Limit": page_size,
                    },
                )
                if not isinstance(data, dict):
                    break
                batch = data.get("Items")
                if not isinstance(batch, list):
                    break
                for entry in batch:
                    if not isinstance(entry, dict):
                        continue
                    dt = parse_iso_datetime(entry.get("Date"))
                    if dt is not None and (oldest_seen is None or dt < oldest_seen):
                        oldest_seen = dt

                    etype = str(entry.get("Type") or "").strip()
                    if etype not in _EMBY_PB_TYPES:
                        continue

                    parsed = parse_emby_activity_playback(entry)
                    # 优先用结构化 UserId 定位用户，无则回退日志文本用户名
                    raw_uid = str(entry.get("UserId") or "").strip().replace("-", "").casefold()
                    uid = uid_by_norm_id.get(raw_uid) if raw_uid else None
                    if not uid and parsed is not None:
                        uid = name_to_uid.get(parsed[0].casefold())
                    if not uid:
                        continue

                    bucket = playback_by_uid.setdefault(uid, set())
                    raw_item_id = str(entry.get("ItemId") or "").strip()
                    if raw_item_id and raw_item_id != "0":
                        bucket.add(f"id:{raw_item_id}")
                        found_any_playback = True

                    if parsed is not None:
                        found_any_playback = True
                        raw_title = parsed[1]
                        norm_full = normalize_title(raw_title)
                        if norm_full:
                            bucket.add(norm_full)
                        # 记录全部 " - " 前缀，兼容含连字符的多段剧名（如「星际迷航 - 发现号 - 第1集」）
                        search_from = 0
                        while search_from < len(raw_title):
                            dash_idx = raw_title.find(" - ", search_from)
                            if dash_idx <= 0:
                                break
                            prefix_norm = normalize_title(raw_title[:dash_idx])
                            if prefix_norm:
                                bucket.add(prefix_norm)
                            search_from = dash_idx + 3

                total_raw = data.get("TotalRecordCount")
                fetched_so_far = page * page_size + len(batch)
                if len(batch) < page_size or (isinstance(total_raw, int) and fetched_so_far >= total_raw):
                    break
        except Exception:  # noqa: BLE001
            return None, None

        if not found_any_playback:
            return None, None
        # 无论是否翻完分页，窗口起点均不早于实际日志最早时间（防新服/清过日志时误伤更早期的真实观看）
        window_start = max(min_date, oldest_seen) if oldest_seen is not None else min_date
        return playback_by_uid, window_start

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
            # Emby 4.8+ 必须显式请求 UserDataLastPlayedDate,UserDataPlayCount，否则 LastPlayedDate 会被省略且 PlayCount 恒为 0
            common_params = {
                "Recursive": "true",
                "IncludeItemTypes": "Movie,Series",
                "Fields": "ProviderIds,Genres,ProductionYear,OriginalTitle,ParentId,UserData,UserDataLastPlayedDate,UserDataPlayCount",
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
                    "Fields": "ProviderIds,Genres,ProductionYear,ParentId,SeriesId,UserData,UserDataLastPlayedDate,UserDataPlayCount",
                    "Filters": "IsResumable",
                },
            )
            user_signals[uid] = {
                "played": played,
                "favorite": favorite,
                "resumable": resumable,
            }

        real_playback_by_user, playback_window_start = self.fetch_recent_playback_titles(users, days=120)

        return build_library_snapshot(
            all_items,
            user_signals,
            server_type="emby",
            server_name=server_name,
            seed_excluded_library_ids=seed_excluded_lib_ids,
            skip_adult_providers=options.skip_adult_providers,
            restrict_signals_to_library=bool(seed_excluded_lib_ids),
            real_playback_by_user=real_playback_by_user,
            playback_window_start_utc=playback_window_start,
            user_name_to_id={uname: uid for uid, uname in users if uname and uid},
        )


class EmbyProvider(MediaLibraryProvider):
    """Emby 媒体服务器适配器实现（支持库存扫描与原子标签联动）。"""

    server_type = "emby"
    display_name = "Emby"
    supports_tagging = True

    @staticmethod
    def _build_client(server_name: str, service_info: Any) -> EmbyInventoryClient:
        conf_obj = getattr(service_info, "config", None)
        conf_dict = getattr(conf_obj, "config", None) or {}
        instance = getattr(service_info, "instance", None)

        host = str(getattr(instance, "_host", "") or conf_dict.get("host") or "").strip()
        apikey = str(getattr(instance, "_apikey", "") or conf_dict.get("apikey") or "").strip()
        if not host or not apikey:
            raise ProviderScanError(f"Emby 服务器「{server_name}」缺少地址或 API Key")
        return EmbyInventoryClient(host=host, apikey=apikey)

    def scan(
        self,
        *,
        server_name: str,
        service_info: Any,
        options: ProviderScanOptions,
    ) -> MediaLibrarySnapshot:
        client = self._build_client(server_name, service_info)
        try:
            return client.scan_snapshot(server_name=server_name, options=options)
        finally:
            client.close()

    def tag_item(
        self,
        *,
        server_name: str,
        service_info: Any,
        media_type: str,
        tmdb_id: int,
        tag: str,
    ) -> Optional[str]:
        clean_tag = (tag or "").strip()
        if not clean_tag or tmdb_id <= 0:
            return None
        client = self._build_client(server_name, service_info)
        try:
            item = client.find_item_by_tmdb(media_type, tmdb_id)
            if not item:
                return None
            item_id = str(item.get("Id") or "").strip()
            if not item_id:
                return None
            existing_tags = {str(t).strip().casefold() for t in (item.get("Tags") or []) if str(t).strip()}
            for ti in item.get("TagItems") or []:
                if isinstance(ti, dict) and ti.get("Name"):
                    existing_tags.add(str(ti["Name"]).strip().casefold())
            if clean_tag.casefold() not in existing_tags:
                client.add_tag(item_id, clean_tag)
            return item_id
        finally:
            client.close()

    def untag_item(
        self,
        *,
        server_name: str,
        service_info: Any,
        item_id: str,
        tag: str,
    ) -> bool:
        clean_tag = (tag or "").strip()
        clean_id = (item_id or "").strip()
        if not clean_tag or not clean_id:
            return False
        client = self._build_client(server_name, service_info)
        try:
            return client.remove_tag(clean_id, clean_tag)
        finally:
            client.close()
