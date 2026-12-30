"""同路径 .strm 覆盖检测、MediaInfoKeeper 媒体信息自动刷新与 Emby 杜比视界 P5 只读巡检。"""

from __future__ import annotations

from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import threading
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

import requests

from .guard_rules import sanitize_secret_text

STALE_MTIME_MARGIN_SEC = 600
MIN_SETTLE_AGE_SEC = 60
RETRY_COOLDOWN_SEC = 21600
MAX_ATTEMPTS_PER_SHA = 3
MAX_STRM_FILE_BYTES = 65536


class EmbyGuardError(RuntimeError):
    """Emby 接口调用异常。"""


def normalize_emby_host(host: str) -> str:
    """规范化 Emby 地址：补全协议并去除末尾 /emby 与斜杠。"""
    raw = str(host or "").strip()
    if not raw:
        raise EmbyGuardError("Emby 服务器地址为空")
    if not raw.startswith(("http://", "https://")):
        raw = f"http://{raw}"
    raw = raw.rstrip("/")
    if raw.lower().endswith("/emby"):
        raw = raw[:-5].rstrip("/")
    return raw


def hash_strm_content(path: Path) -> Optional[str]:
    """计算 .strm 文件内容的简短指纹（跳过符号链接与超大异常文件）。"""
    try:
        if path.is_symlink():
            return None
        st = path.stat()
        if st.st_size > MAX_STRM_FILE_BYTES:
            return None
        raw = path.read_bytes().strip()
        return hashlib.sha256(raw).hexdigest()[:16]
    except OSError:
        return None


def load_strm_state(state_path: Path) -> Dict[str, Dict[str, Any]]:
    if not state_path.is_file():
        return {}
    try:
        data = json.loads(state_path.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("files"), dict):
            return dict(data["files"])
    except (OSError, ValueError):
        pass
    return {}


def save_strm_state(state_path: Path, files_state: Dict[str, Dict[str, Any]]) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = state_path.with_suffix(".tmp")
    payload = {
        "version": 1,
        "updated_at": datetime.now().isoformat(timespec="seconds"),
        "files": files_state,
    }
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, state_path)


def _index_mediainfo_json_mtimes(
    json_dir: Path,
    *,
    stop_event: Optional[threading.Event] = None,
) -> Tuple[Dict[str, float], Dict[str, Optional[float]], bool]:
    """
    递归索引 MediaInfoKeeper 缓存 JSON 的 mtime：
      - rel_mtimes: 相对路径 stem -> mtime（精确匹配层级目录）
      - unique_stem_mtimes: 文件名 stem -> mtime（若多个目录同名冲突则置 None 避免误配）
    """
    rel_mtimes: Dict[str, float] = {}
    unique_stem_mtimes: Dict[str, Optional[float]] = {}
    aborted = False
    suffix = "-mediainfo.json"
    try:
        for root, _, files in os.walk(json_dir, followlinks=False):
            if stop_event is not None and stop_event.is_set():
                aborted = True
                break
            for fn in files:
                if not fn.endswith(suffix):
                    continue
                full = Path(root) / fn
                if full.is_symlink():
                    continue
                try:
                    mtime = full.stat().st_mtime
                except OSError:
                    continue
                rel_key = full.relative_to(json_dir).as_posix()[: -len(suffix)]
                rel_mtimes[rel_key] = mtime
                stem = fn[: -len(suffix)]
                if stem in unique_stem_mtimes:
                    unique_stem_mtimes[stem] = None
                else:
                    unique_stem_mtimes[stem] = mtime
    except OSError:
        pass
    return rel_mtimes, unique_stem_mtimes, aborted


def scan_strm_candidates(
    strm_root: Path,
    state: Dict[str, Dict[str, Any]],
    *,
    now: float,
    json_dir: Optional[Path] = None,
    stale_margin_sec: int = STALE_MTIME_MARGIN_SEC,
    min_settle_sec: int = MIN_SETTLE_AGE_SEC,
    cooldown_sec: int = RETRY_COOLDOWN_SEC,
    max_attempts: int = MAX_ATTEMPTS_PER_SHA,
    stop_event: Optional[threading.Event] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Dict[str, Any]], bool, bool]:
    """
    扫描 .strm 目录，检测内容发生变化（同路径覆盖）或晚于缓存 JSON 的条目。

    返回 (待刷新候选列表, 更新后的基线状态, 是否首次建库基线, 是否被停止信号中断)。
    当 aborted=True 时，调用方不得覆写持久化基线状态文件。
    """
    is_initial_baseline = len(state) == 0
    rel_mtimes: Dict[str, float] = {}
    unique_stem_mtimes: Dict[str, Optional[float]] = {}
    aborted = False

    if json_dir is not None and json_dir.is_dir():
        rel_mtimes, unique_stem_mtimes, aborted = _index_mediainfo_json_mtimes(json_dir, stop_event=stop_event)
        if aborted:
            return [], dict(state), is_initial_baseline, True

    candidates: List[Dict[str, Any]] = []
    next_state: Dict[str, Dict[str, Any]] = {}

    for root, _, files in os.walk(strm_root, followlinks=False):
        if stop_event is not None and stop_event.is_set():
            aborted = True
            break
        for fn in files:
            if not fn.endswith(".strm"):
                continue
            full = Path(root) / fn
            if full.is_symlink():
                continue
            try:
                st = full.stat()
            except OSError:
                continue
            if st.st_size > MAX_STRM_FILE_BYTES:
                continue
            sha = hash_strm_content(full)
            if sha is None:
                continue

            rel = full.relative_to(strm_root).as_posix()
            rel_no_ext = rel[:-5]
            prev = state.get(rel)
            stem = fn[:-5]
            jm = rel_mtimes.get(rel_no_ext)
            if jm is None:
                jm = unique_stem_mtimes.get(stem)
            age = now - st.st_mtime

            if age < min_settle_sec:
                if prev is not None:
                    next_state[rel] = dict(prev)
                continue

            reason: Optional[str] = None
            if prev is not None and prev.get("sha") and prev.get("sha") != sha:
                reason = "content_changed"
            elif jm is not None and (st.st_mtime - jm) > stale_margin_sec:
                reason = "stale_json_mtime"

            if reason is None:
                next_state[rel] = {"sha": sha, "attempts": 0}
                continue

            if prev is not None:
                next_state[rel] = dict(prev)

            # 对同一内容指纹的已尝试/未索引/失败条目施加退避与次数上限，避免卡死批次配额
            tried_sha = str((prev or {}).get("tried_sha") or (prev or {}).get("sha") or "")
            if prev is not None and tried_sha == sha:
                attempts = int(prev.get("attempts") or 0)
                last_ts = float(prev.get("last_tried_at") or prev.get("last_refreshed_at") or 0.0)
                if attempts >= max_attempts or (now - last_ts) < cooldown_sec:
                    continue

            candidates.append(
                {
                    "rel": rel,
                    "sha": sha,
                    "reason": reason,
                    "strm_mtime": st.st_mtime,
                    "json_mtime": jm,
                }
            )

    if aborted:
        return [], dict(state), is_initial_baseline, True

    candidates.sort(key=lambda c: c["strm_mtime"], reverse=True)
    return candidates, next_state, is_initial_baseline, False


_HDR_TRANSFERS = {"smpte2084", "arib-std-b67"}


def is_dv_profile5_stream(stream: Dict[str, Any]) -> bool:
    """判断单条 Emby 视频流是否为无 HDR10/HLG/SDR 兼容层的纯杜比视界 Profile 5。"""
    if str(stream.get("Type") or "") != "Video":
        return False
    # 若服务端明确提供了 DvProfile（如 Jellyfin 或部分 Emby 版本），优先以 DvProfile 为准
    dv_profile = stream.get("DvProfile")
    if dv_profile is not None and not isinstance(dv_profile, bool):
        try:
            return int(dv_profile) == 5
        except (TypeError, ValueError):
            pass

    vrt = str(stream.get("VideoRangeType") or "").strip().upper()
    transfer = str(stream.get("ColorTransfer") or "").strip().lower()
    title = str(stream.get("DisplayTitle") or stream.get("Title") or "").upper()

    is_dv = vrt.startswith("DOVI") or "DOLBY" in vrt or "DOVI" in vrt
    if not is_dv and not vrt and ("DOLBY VISION" in title or "DOVI" in title):
        is_dv = True
    if not is_dv:
        return False

    # Emby 4.8-4.11 通过 VideoRangeType（DOVIWithHDR10 / DOVIWithHLG / DOVIWithSDR）与 ColorTransfer 区分兼容层
    if any(tok in vrt for tok in ("HDR", "HLG", "SDR")) or transfer in _HDR_TRANSFERS:
        return False
    return True


class EmbyGuardClient:
    """面向媒体库守护的轻量 Emby 客户端（禁用环境代理，分页扫描，支持 MediaInfoKeeper 刷新与 P5 巡检）。"""

    def __init__(self, host: str, apikey: str, *, timeout: int = 45) -> None:
        self.base_url = normalize_emby_host(host)
        self.apikey = str(apikey or "").strip()
        if not self.apikey:
            raise EmbyGuardError("Emby API Key 为空")
        self.timeout = timeout
        self._session = requests.Session()
        self._session.trust_env = False
        self._session.headers.update(
            {
                "X-Emby-Token": self.apikey,
                "Accept": "application/json",
            }
        )

    def close(self) -> None:
        try:
            self._session.close()
        except Exception:  # noqa: BLE001
            pass

    def _get_json(self, path: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        url = f"{self.base_url}{path}"
        try:
            resp = self._session.get(url, params=params, timeout=self.timeout)
        except requests.RequestException as exc:
            raise EmbyGuardError(sanitize_secret_text(str(exc), [self.apikey])) from exc
        if resp.status_code >= 300:
            raise EmbyGuardError(f"Emby GET {path} 返回 HTTP {resp.status_code}")
        try:
            data = resp.json()
            return data if isinstance(data, dict) else {}
        except ValueError as exc:
            raise EmbyGuardError(f"Emby GET {path} 返回非 JSON 响应") from exc

    def _post_json(self, path: str, body: Dict[str, Any]) -> Tuple[int, str]:
        url = f"{self.base_url}{path}"
        try:
            resp = self._session.post(url, json=body, timeout=self.timeout)
        except requests.RequestException as exc:
            raise EmbyGuardError(sanitize_secret_text(str(exc), [self.apikey])) from exc
        return resp.status_code, sanitize_secret_text((resp.text or "")[:200], [self.apikey])

    def build_path_to_id_map(
        self,
        *,
        page_size: int = 1500,
        stop_event: Optional[threading.Event] = None,
    ) -> Dict[str, str]:
        """分页构建 Emby 容器内路径 -> ItemId 映射，避免大媒体库单次请求超时。"""
        mapping: Dict[str, str] = {}
        start_index = 0
        while True:
            if stop_event is not None and stop_event.is_set():
                break
            data = self._get_json(
                "/emby/Items",
                {
                    "Recursive": "true",
                    "IsFolder": "false",
                    "IncludeItemTypes": "Movie,Episode",
                    "Fields": "Path",
                    "EnableImages": "false",
                    "EnableUserData": "false",
                    "StartIndex": str(start_index),
                    "Limit": str(page_size),
                },
            )
            items = data.get("Items") or []
            if not items:
                break
            for item in items:
                p = item.get("Path")
                iid = item.get("Id")
                if p and iid:
                    mapping[str(p)] = str(iid)
            total_records = int(data.get("TotalRecordCount") or 0)
            start_index += len(items)
            if len(items) < page_size or (total_records > 0 and start_index >= total_records):
                break
        return mapping

    def refresh_mediainfo_batch(
        self,
        batch: Sequence[Tuple[Dict[str, Any], str, str]],
        *,
        settle_delay: float = 2.0,
        stop_event: Optional[threading.Event] = None,
    ) -> Tuple[bool, str]:
        """
        执行 MediaInfoKeeper 三步刷新（不删条目标识、保留观看进度）：
          1. DeleteMediaInfoPersist
          2. Library/Media/Updated
          3. ExtractMediaInfo
        若 Emby 未安装 MediaInfoKeeper（404），自动降级为仅通知 Emby Library/Media/Updated。
        """
        ids = [iid for _, _, iid in batch]
        updates = [{"Path": cpath, "UpdateType": "Modified"} for _, cpath, _ in batch]

        st1, body1 = self._post_json("/emby/MediaInfoKeeper/Items/DeleteMediaInfoPersist", {"Ids": ids})
        mik_available = st1 != 404
        if mik_available and st1 >= 300:
            return False, f"DeleteMediaInfoPersist HTTP {st1}: {body1[:100]}"

        st2, body2 = self._post_json("/emby/Library/Media/Updated", {"Updates": updates})
        if st2 >= 300:
            return False, f"Library/Media/Updated HTTP {st2}: {body2[:100]}"

        if not mik_available:
            return True, "仅触发 Emby 路径刷新（未检测到 MediaInfoKeeper 接口）"

        if settle_delay > 0:
            if stop_event is not None:
                if stop_event.wait(settle_delay):
                    return False, "收到停止信号，中止 MediaInfoKeeper 提取"
            else:
                time.sleep(settle_delay)

        st3, body3 = self._post_json("/emby/MediaInfoKeeper/Items/ExtractMediaInfo", {"Ids": ids})
        if st3 >= 300:
            return False, f"ExtractMediaInfo HTTP {st3}: {body3[:100]}"

        return True, f"已提交 {len(ids)} 条 MediaInfoKeeper 刷新"

    def audit_dv_profile5(
        self,
        *,
        page_size: int = 500,
        max_samples: int = 20,
        stop_event: Optional[threading.Event] = None,
    ) -> Dict[str, Any]:
        """只读扫描 Emby 影片与剧集，统计无 HDR10 兼容层的杜比视界 Profile 5 数量与样本。"""
        start_index = 0
        total_scanned = 0
        p5_count = 0
        p5_samples: List[Dict[str, Any]] = []
        interrupted = False

        while True:
            if stop_event is not None and stop_event.is_set():
                interrupted = True
                break
            data = self._get_json(
                "/emby/Items",
                {
                    "Recursive": "true",
                    "IsFolder": "false",
                    "IncludeItemTypes": "Movie,Episode",
                    "Fields": "MediaSources,MediaStreams,Path,ProductionYear",
                    "EnableImages": "false",
                    "EnableUserData": "false",
                    "StartIndex": str(start_index),
                    "Limit": str(page_size),
                },
            )
            items = data.get("Items") or []
            if not items:
                break
            total_scanned += len(items)
            for item in items:
                streams: List[Dict[str, Any]] = []
                for ms in item.get("MediaSources") or []:
                    if isinstance(ms, dict):
                        streams.extend(ms.get("MediaStreams") or [])
                if not streams:
                    streams.extend(item.get("MediaStreams") or [])
                if any(is_dv_profile5_stream(st) for st in streams if isinstance(st, dict)):
                    p5_count += 1
                    if len(p5_samples) < max_samples:
                        series_name = str(item.get("SeriesName") or "").strip()
                        name = str(item.get("Name") or "").strip()
                        s_no = item.get("ParentIndexNumber")
                        e_no = item.get("IndexNumber")
                        if series_name and s_no is not None and e_no is not None:
                            label = f"{series_name} S{int(s_no):02d}E{int(e_no):02d}"
                        else:
                            label = name or str(item.get("Id") or "")
                        p5_samples.append(
                            {
                                "emby_id": str(item.get("Id") or ""),
                                "title": label,
                                "type": str(item.get("Type") or ""),
                                "year": item.get("ProductionYear"),
                            }
                        )
            total_records = int(data.get("TotalRecordCount") or 0)
            start_index += len(items)
            if len(items) < page_size or (total_records > 0 and start_index >= total_records):
                break

        return {
            "total_scanned": total_scanned,
            "p5_count": p5_count,
            "samples": p5_samples,
            "interrupted": interrupted,
        }

    _MOVIE_FILE_EXTS = frozenset(
        {
            ".mkv",
            ".mp4",
            ".m4v",
            ".mov",
            ".avi",
            ".ts",
            ".m2ts",
            ".rmvb",
            ".flv",
            ".wmv",
            ".webm",
            ".mpg",
            ".mpeg",
            ".vob",
            ".iso",
            ".strm",
            ".bdmv",
        }
    )

    @classmethod
    def _extract_emby_folder_path(cls, raw_path: str, norm_type: str, is_folder: bool = False) -> str:
        norm = str(raw_path or "").replace("\\", "/").strip().rstrip("/")
        if not norm:
            return ""
        if norm_type == "tv":
            return norm
        # 电影：兼容文件型电影（取直接父目录排除同目录多版本堆叠）与蓝光/DVD 目录型电影
        cur = norm
        if os.path.basename(cur).upper() in ("BDMV", "VIDEO_TS", "CERTIFICATE"):
            cur = os.path.dirname(cur).rstrip("/")
        if not cur:
            return ""
        if is_folder:
            return cur
        ext = os.path.splitext(os.path.basename(cur))[1].lower()
        if ext in cls._MOVIE_FILE_EXTS:
            parent = os.path.dirname(cur).rstrip("/")
            if os.path.basename(parent).upper() in ("BDMV", "VIDEO_TS", "CERTIFICATE"):
                parent = os.path.dirname(parent).rstrip("/")
            return parent
        return cur

    def audit_duplicate_tmdb_items(
        self,
        *,
        page_size: int = 500,
        stop_event: Optional[threading.Event] = None,
    ) -> Tuple[List[Dict[str, Any]], Dict[Tuple[str, int], List[str]], bool]:
        """
        只读扫描 Emby 剧集与电影，按 TMDB ID 聚合：
          1. 按同父目录检出因译名变动导致同 TMDB ID 分裂出多个不同目录名的重复剧集/电影（不误报多媒体库刻意分存）；
          2. 同步产出 (media_type, tmdb_id) -> 现存目录名列表，供 TransferRename 热路径做零网络 IO 的存活性校验；
          3. 返回 interrupted 标记，确保中途停止时不会将截断索引写入缓存或覆盖上次巡检结果。
        """
        grouped: Dict[Tuple[str, int, str], List[Dict[str, Any]]] = {}
        folder_index: Dict[Tuple[str, int], List[str]] = {}
        interrupted = False

        for emby_type, norm_type in (("Series", "tv"), ("Movie", "movie")):
            if stop_event is not None and stop_event.is_set():
                interrupted = True
                break
            start_index = 0
            while True:
                if stop_event is not None and stop_event.is_set():
                    interrupted = True
                    break
                data = self._get_json(
                    "/emby/Items",
                    {
                        "Recursive": "true",
                        "IncludeItemTypes": emby_type,
                        "Fields": "Path,ProviderIds,ProductionYear,RecursiveItemCount,IsFolder",
                        "EnableImages": "false",
                        "EnableUserData": "false",
                        "StartIndex": str(start_index),
                        "Limit": str(page_size),
                    },
                )
                items = data.get("Items") or []
                if not items:
                    break
                for item in items:
                    pids = item.get("ProviderIds") or {}
                    raw_tid = (
                        next((v for k, v in pids.items() if str(k).lower() == "tmdb" and v is not None), None)
                        if isinstance(pids, dict)
                        else None
                    )
                    try:
                        tid = int(str(raw_tid).strip()) if raw_tid is not None else 0
                    except (TypeError, ValueError):
                        tid = 0
                    if tid <= 0:
                        continue
                    raw_path = str(item.get("Path") or "").replace("\\", "/").strip().rstrip("/")
                    if not raw_path:
                        continue
                    folder_path = self._extract_emby_folder_path(
                        raw_path,
                        norm_type,
                        is_folder=bool(item.get("IsFolder")),
                    )
                    if not folder_path:
                        continue
                    folder_name = os.path.basename(folder_path).strip()
                    parent_dir = os.path.dirname(folder_path).rstrip("/")
                    if not folder_name:
                        continue

                    idx_key = (norm_type, tid)
                    fnames = folder_index.setdefault(idx_key, [])
                    if folder_name not in fnames:
                        fnames.append(folder_name)

                    if parent_dir:
                        grouped.setdefault((norm_type, tid, parent_dir), []).append(
                            {
                                "emby_id": str(item.get("Id") or ""),
                                "name": str(item.get("Name") or folder_name).strip(),
                                "folder_name": folder_name,
                                "year": item.get("ProductionYear"),
                                "path": folder_path,
                                "item_count": int(item.get("RecursiveItemCount") or 0),
                            }
                        )
                total_records = int(data.get("TotalRecordCount") or 0)
                start_index += len(items)
                if len(items) < page_size or (total_records > 0 and start_index >= total_records):
                    break
            if interrupted:
                break

        findings_by_key: Dict[Tuple[str, int], Dict[str, Any]] = {}
        for (norm_type, tid, _parent_dir), entries in grouped.items():
            by_fname: Dict[str, Dict[str, Any]] = {}
            for e in entries:
                fn = str(e["folder_name"])
                prev = by_fname.get(fn)
                if prev is None or int(e.get("item_count") or 0) > int(prev.get("item_count") or 0):
                    by_fname[fn] = e
            if len(by_fname) < 2:
                continue
            uniq = sorted(by_fname.values(), key=lambda x: (-int(x.get("item_count") or 0), str(x.get("folder_name") or "")))
            type_lbl = "剧集" if norm_type == "tv" else "电影"
            if norm_type == "tv":
                desc = " / ".join(
                    f"「{u['folder_name']}」({u['item_count']}集)" if u["item_count"] else f"「{u['folder_name']}」"
                    for u in uniq[:4]
                )
            else:
                desc = " / ".join(f"「{u['folder_name']}」" for u in uniq[:4])
            cand = {
                "id": f"dupf:{norm_type}:{tid}",
                "kind": "duplicate_tmdb_folder",
                "media_type": norm_type,
                "tmdb_id": tid,
                "title": str(uniq[0].get("name") or uniq[0].get("folder_name") or f"TMDB:{tid}"),
                "folders": uniq[:6],
                "summary": f"Emby 中同一{type_lbl}（TMDB {tid}）在同一父目录下存在 {len(uniq)} 个目录：{desc}，疑似译名变动导致重复入库",
            }
            existing = findings_by_key.get((norm_type, tid))
            if existing is None or len(cand["folders"]) > len(existing["folders"]):
                findings_by_key[(norm_type, tid)] = cand
        findings = sorted(findings_by_key.values(), key=lambda x: (x["media_type"], x["tmdb_id"]))
        return findings, folder_index, interrupted
