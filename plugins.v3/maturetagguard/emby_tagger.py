"""Emby 限制级标签读写客户端（直连防代理劫持、单字段锁 Tags、防并发覆盖复验）。"""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple
import requests

from .classifier import MediaItemBrief, normalize_media_type, parse_tmdb_id, sanitize_secret_text


class EmbyGuardError(RuntimeError):
    """Emby API 调用或校验失败时抛出。"""


class EmbyItemNotFoundError(EmbyGuardError):
    """Emby 条目不存在（HTTP 404）时抛出。"""


def normalize_emby_base_url(host: str) -> str:
    """标准化 Emby 地址：补齐协议头、去尾斜杠与多余 /emby 后缀。"""
    base = (host or "").strip()
    if not base:
        return ""
    if not base.lower().startswith(("http://", "https://")):
        base = f"http://{base}"
    base = base.rstrip("/")
    if base.lower().endswith("/emby"):
        base = base[:-5].rstrip("/")
    return base


def _interruptible_sleep(seconds: float, stop_event: Optional[threading.Event] = None) -> bool:
    """可中断休眠：若在等待期间收到停止信号则返回 True。"""
    if seconds <= 0:
        return bool(stop_event and stop_event.is_set())
    if stop_event is not None:
        return stop_event.wait(seconds)
    time.sleep(seconds)
    return False


class EmbyTagClient:
    """面向 Emby 4.8–4.11+ 的轻量媒体清单与单字段锁标签客户端。"""

    def __init__(self, host: str, apikey: str, timeout: int = 20) -> None:
        base = normalize_emby_base_url(host)
        if not base:
            raise EmbyGuardError("Emby 服务器地址为空")
        if not (apikey or "").strip():
            raise EmbyGuardError("Emby API Key 为空")
        self._base_url = base
        self._apikey = apikey.strip()
        self._timeout = timeout
        self._admin_user_id: Optional[str] = None
        self._media_folders_cache: Optional[List[Dict[str, Any]]] = None
        self._session = requests.Session()
        self._session.trust_env = False

    def close(self) -> None:
        try:
            self._session.close()
        except Exception:  # noqa: BLE001
            pass

    def _headers(self) -> Dict[str, str]:
        return {"X-Emby-Token": self._apikey, "Accept": "application/json"}

    def _get_json(self, path: str, params: Optional[Dict[str, Any]] = None) -> Any:
        url = f"{self._base_url}{path}"
        try:
            resp = self._session.get(
                url,
                params=params,
                headers=self._headers(),
                timeout=self._timeout,
                allow_redirects=False,
            )
            if resp.status_code == 404:
                raise EmbyItemNotFoundError(f"Emby GET {path} 返回 404（条目不存在）")
            if resp.status_code >= 300:
                raise EmbyGuardError(f"Emby GET {path} 返回状态码 {resp.status_code}")
            return resp.json() if resp.text.strip() else {}
        except EmbyGuardError:
            raise
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc), [self._apikey])
            raise EmbyGuardError(f"请求 Emby {path} 失败: {safe_err}") from exc

    def _post_json(self, path: str, payload: Any) -> int:
        url = f"{self._base_url}{path}"
        headers = self._headers()
        headers["Content-Type"] = "application/json"
        try:
            resp = self._session.post(
                url,
                json=payload,
                headers=headers,
                timeout=self._timeout,
                allow_redirects=False,
            )
            if resp.status_code == 404:
                raise EmbyItemNotFoundError(f"Emby POST {path} 返回 404（条目不存在）")
            if resp.status_code not in (200, 204):
                raise EmbyGuardError(f"Emby POST {path} 返回状态码 {resp.status_code}")
            return resp.status_code
        except EmbyGuardError:
            raise
        except Exception as exc:  # noqa: BLE001
            safe_err = sanitize_secret_text(str(exc), [self._apikey])
            raise EmbyGuardError(f"写入 Emby {path} 失败: {safe_err}") from exc

    def get_admin_user_id(self) -> str:
        if self._admin_user_id:
            return self._admin_user_id
        users = self._get_json("/emby/Users")
        if not isinstance(users, list) or not users:
            raise EmbyGuardError("Emby 未返回任何用户")
        for u in users:
            if isinstance(u, dict) and (u.get("Policy") or {}).get("IsAdministrator") and u.get("Id"):
                self._admin_user_id = str(u["Id"])
                return self._admin_user_id
        first_id = str(users[0].get("Id") or "").strip() if isinstance(users[0], dict) else ""
        if not first_id:
            raise EmbyGuardError("无法解析 Emby 管理员用户 ID")
        self._admin_user_id = first_id
        return self._admin_user_id

    def _resolve_included_parent_ids(self, excluded_libraries: Sequence[str]) -> Optional[List[str]]:
        excluded_norm = {str(x).strip().casefold() for x in excluded_libraries if str(x).strip()}
        if not excluded_norm:
            return None
        if self._media_folders_cache is None:
            data = self._get_json("/emby/Library/MediaFolders")
            folders = data.get("Items") if isinstance(data, dict) else []
            self._media_folders_cache = [f for f in (folders or []) if isinstance(f, dict)]
        included: List[str] = []
        for f in self._media_folders_cache:
            fid = str(f.get("Id") or "").strip()
            name = str(f.get("Name") or "").strip()
            if fid and name.casefold() not in excluded_norm:
                included.append(fid)
        return included

    @staticmethod
    def _parse_item_brief(raw: Dict[str, Any]) -> Optional[MediaItemBrief]:
        emby_id = str(raw.get("Id") or "").strip()
        mtype = normalize_media_type(raw.get("Type"))
        title = str(raw.get("Name") or "").strip()
        if not emby_id or not mtype or not title:
            return None
        pids = raw.get("ProviderIds") if isinstance(raw.get("ProviderIds"), dict) else {}
        tmdb_id = parse_tmdb_id(pids.get("Tmdb") or pids.get("tmdb"))
        tag_names: List[str] = []
        for t in raw.get("TagItems") or []:
            if isinstance(t, dict) and str(t.get("Name") or "").strip():
                name = str(t["Name"]).strip()
                if name not in tag_names:
                    tag_names.append(name)
        for t in raw.get("Tags") or []:
            name = str(t or "").strip()
            if name and name not in tag_names:
                tag_names.append(name)
        year_raw = raw.get("ProductionYear")
        year = int(year_raw) if isinstance(year_raw, int) and not isinstance(year_raw, bool) and 1880 <= year_raw <= 2100 else None
        return MediaItemBrief(
            emby_id=emby_id,
            media_type=mtype,
            title=title,
            original_title=str(raw.get("OriginalTitle") or "").strip(),
            year=year,
            tmdb_id=tmdb_id,
            official_rating=str(raw.get("OfficialRating") or "").strip(),
            genres=[str(g).strip() for g in (raw.get("Genres") or []) if str(g).strip()],
            existing_tags=tag_names,
            overview=str(raw.get("Overview") or "").strip(),
            origin_countries=[str(c).strip() for c in (raw.get("ProductionLocations") or []) if str(c).strip()],
            path=str(raw.get("Path") or "").strip(),
        )

    def _query_items_paginated(self, base_params: Dict[str, Any], page_size: int = 500) -> List[MediaItemBrief]:
        admin_id = self.get_admin_user_id()
        out: List[MediaItemBrief] = []
        start = 0
        while True:
            params = dict(base_params)
            params["StartIndex"] = start
            params["Limit"] = page_size
            data = self._get_json(f"/emby/Users/{admin_id}/Items", params=params)
            raw_items = data.get("Items") if isinstance(data, dict) else []
            if not isinstance(raw_items, list) or not raw_items:
                break
            for raw in raw_items:
                if isinstance(raw, dict):
                    brief = self._parse_item_brief(raw)
                    if brief is not None:
                        out.append(brief)
            total = int(data.get("TotalRecordCount") or 0) if isinstance(data, dict) else 0
            start += len(raw_items)
            if len(raw_items) < page_size or (total > 0 and start >= total):
                break
        return out

    def list_library_items(self, excluded_libraries: Sequence[str] = ()) -> List[MediaItemBrief]:
        """分页拉取全库电影与剧集列表，支持按媒体库名称排除。"""
        base_params = {
            "Recursive": "true",
            "IncludeItemTypes": "Movie,Series",
            "Fields": "OriginalTitle,ProductionYear,OfficialRating,Genres,Tags,Overview,ProviderIds,ProductionLocations,Path",
        }
        parent_ids = self._resolve_included_parent_ids(excluded_libraries)
        if parent_ids is None:
            return self._query_items_paginated(base_params)
        if not parent_ids:
            return []
        merged: List[MediaItemBrief] = []
        seen_ids: Set[str] = set()
        for pid in parent_ids:
            params = dict(base_params)
            params["ParentId"] = pid
            for brief in self._query_items_paginated(params):
                if brief.emby_id not in seen_ids:
                    seen_ids.add(brief.emby_id)
                    merged.append(brief)
        return merged

    def find_items_by_tmdb(
        self,
        media_type: str,
        tmdb_id: int,
        excluded_libraries: Sequence[str] = (),
    ) -> List[MediaItemBrief]:
        """按 TMDB ID 精准查找 Emby 中对应的电影或剧集条目。"""
        mt = normalize_media_type(media_type)
        tid = parse_tmdb_id(tmdb_id)
        if not mt or not tid:
            return []
        include_type = "Movie" if mt == "movie" else "Series"
        base_params = {
            "Recursive": "true",
            "IncludeItemTypes": include_type,
            "AnyProviderIdEquals": f"tmdb.{tid}",
            "Fields": "OriginalTitle,ProductionYear,OfficialRating,Genres,Tags,Overview,ProviderIds,ProductionLocations,Path",
        }
        parent_ids = self._resolve_included_parent_ids(excluded_libraries)
        if parent_ids is None:
            return self._query_items_paginated(base_params, page_size=50)
        if not parent_ids:
            return []
        found: List[MediaItemBrief] = []
        seen: Set[str] = set()
        for pid in parent_ids:
            params = dict(base_params)
            params["ParentId"] = pid
            for brief in self._query_items_paginated(params, page_size=50):
                if brief.emby_id not in seen:
                    seen.add(brief.emby_id)
                    found.append(brief)
        return found

    def get_full_item(self, item_id: str) -> Dict[str, Any]:
        admin_id = self.get_admin_user_id()
        data = self._get_json(f"/emby/Users/{admin_id}/Items/{item_id}")
        if not isinstance(data, dict) or not data.get("Id"):
            raise EmbyGuardError(f"无法读取 Emby 条目 {item_id}")
        return data

    @staticmethod
    def _extract_tag_names(full_item: Dict[str, Any]) -> List[str]:
        names: List[str] = []
        for t in full_item.get("TagItems") or []:
            if isinstance(t, dict) and str(t.get("Name") or "").strip():
                n = str(t["Name"]).strip()
                if n not in names:
                    names.append(n)
        for t in full_item.get("Tags") or []:
            n = str(t or "").strip()
            if n and n not in names:
                names.append(n)
        return names

    def apply_tags_and_lock(
        self,
        item_id: str,
        add_tags: Iterable[str],
        *,
        lock_tags_field: bool = True,
        verify_delay: float = 1.0,
        max_retries: int = 2,
        stop_event: Optional[threading.Event] = None,
    ) -> Tuple[List[str], List[str]]:
        """
        向 Emby 条目写入标签并仅追加锁定 Tags 单字段：
        - 保留所有原有标签与原有 LockedFields（如 Genres）；
        - 永不将 LockData 设为 True（不影响封面、简介、演职员刷新）；
        - 写入后做延迟复验，规避 MediaInfoKeeper 浏览详情提取并发覆盖。
        """
        wanted = [str(t).strip() for t in add_tags if str(t).strip()]
        if not wanted:
            full = self.get_full_item(item_id)
            return self._extract_tag_names(full), list(full.get("LockedFields") or [])

        attempts = max(1, max_retries)
        last_err: Optional[Exception] = None
        for attempt in range(attempts):
            full = self.get_full_item(item_id)
            existing_tag_items = [
                t for t in (full.get("TagItems") or []) if isinstance(t, dict) and str(t.get("Name") or "").strip()
            ]
            existing_names = {str(t["Name"]).strip() for t in existing_tag_items}
            new_tag_items = list(existing_tag_items)
            for tag in wanted:
                if tag not in existing_names:
                    new_tag_items.append({"Name": tag})
                    existing_names.add(tag)

            existing_tags = [str(t).strip() for t in (full.get("Tags") or []) if str(t).strip()]
            for tag in wanted:
                if tag not in existing_tags:
                    existing_tags.append(tag)
            for name in existing_names:
                if name not in existing_tags:
                    existing_tags.append(name)

            existing_locked = [str(f).strip() for f in (full.get("LockedFields") or []) if str(f).strip()]
            new_locked = list(existing_locked)
            if lock_tags_field and "Tags" not in new_locked:
                new_locked.append("Tags")

            full["TagItems"] = new_tag_items
            full["Tags"] = existing_tags
            full["LockedFields"] = new_locked
            full["LockData"] = bool(full.get("LockData", False))

            self._post_json(f"/emby/Items/{item_id}", full)

            if _interruptible_sleep(verify_delay, stop_event):
                raise EmbyGuardError(f"条目 {item_id} 复验被停止信号中断")

            after = self.get_full_item(item_id)
            after_tags = self._extract_tag_names(after)
            after_locked = [str(f).strip() for f in (after.get("LockedFields") or []) if str(f).strip()]
            tags_ok = all(t in after_tags for t in wanted)
            lock_ok = (not lock_tags_field) or ("Tags" in after_locked)
            if tags_ok and lock_ok:
                return after_tags, after_locked
            last_err = EmbyGuardError(
                f"条目 {item_id} 第 {attempt + 1} 次复验未通过: tags={after_tags}, locked={after_locked}"
            )
            if attempt + 1 < attempts:
                if _interruptible_sleep(2.0, stop_event):
                    raise last_err

        raise last_err or EmbyGuardError(f"条目 {item_id} 写入标签复验失败")

    def remove_tags(
        self,
        item_id: str,
        remove_tags: Iterable[str],
        *,
        verify_delay: float = 0.5,
        max_retries: int = 2,
        stop_event: Optional[threading.Event] = None,
    ) -> List[str]:
        """移除指定的限制级标签（用于白名单放行），带并发覆写复验与重试，保留其他标签与现有锁定设置。"""
        to_remove = {str(t).strip() for t in remove_tags if str(t).strip()}
        if not to_remove:
            full = self.get_full_item(item_id)
            return self._extract_tag_names(full)

        attempts = max(1, max_retries)
        last_err: Optional[Exception] = None
        for attempt in range(attempts):
            full = self.get_full_item(item_id)
            new_tag_items = [
                t
                for t in (full.get("TagItems") or [])
                if isinstance(t, dict) and str(t.get("Name") or "").strip() not in to_remove
            ]
            new_tags = [
                str(t).strip()
                for t in (full.get("Tags") or [])
                if str(t).strip() and str(t).strip() not in to_remove
            ]
            full["TagItems"] = new_tag_items
            full["Tags"] = new_tags
            full["LockData"] = bool(full.get("LockData", False))
            self._post_json(f"/emby/Items/{item_id}", full)

            if _interruptible_sleep(verify_delay, stop_event):
                raise EmbyGuardError(f"条目 {item_id} 撤标复验被停止信号中断")

            after = self.get_full_item(item_id)
            after_tags = self._extract_tag_names(after)
            if all(t not in after_tags for t in to_remove):
                return after_tags
            last_err = EmbyGuardError(f"条目 {item_id} 第 {attempt + 1} 次撤标复验未通过: tags={after_tags}")
            if attempt + 1 < attempts:
                if _interruptible_sleep(1.5, stop_event):
                    raise last_err

        raise last_err or EmbyGuardError(f"条目 {item_id} 撤除标签复验失败")
