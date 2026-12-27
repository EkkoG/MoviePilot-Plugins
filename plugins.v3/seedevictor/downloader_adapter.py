"""下载器统一适配器：复用 MoviePilot v3 DownloaderHelper 读取 qBittorrent / Transmission 并执行原子安全淘汰。"""

from __future__ import annotations

from collections import Counter
import os
import shutil
import stat
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .engine import (
    ACTIVE_DOWNLOAD_STATES,
    ACTIVE_UPLOAD_STATES,
    GIB,
    ContentGroup,
    EvictionConfig,
    StorageCheckResult,
    TorrentRecord,
    VolumeScope,
    _effective_content_key,
    _expand_torrent_file_paths,
    extract_tracker_host,
    is_dead_tracker_message,
    is_effectively_hardlinked,
    is_missing_data_message,
    is_path_within,
    normalize_posix_path,
    resolve_site_name,
    sanitize_text,
)

# Transmission RPC 显式字段清单：补全 MoviePilot 默认 _trarg 缺失的 secondsSeeding 与 files
_TR_TORRENT_FIELDS: Tuple[str, ...] = (
    "id",
    "hashString",
    "name",
    "downloadDir",
    "totalSize",
    "percentDone",
    "status",
    "labels",
    "addedDate",
    "doneDate",
    "activityDate",
    "secondsSeeding",
    "uploadRatio",
    "uploadedEver",
    "rateUpload",
    "trackers",
    "trackerStats",
    "error",
    "errorString",
    "files",
)


class DownloaderAdapterError(RuntimeError):
    """下载器连接或读取异常（触发 fail-closed，中止本次淘汰）。"""


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val is None or isinstance(val, bool):
        return default
    try:
        num = float(val)
        return num if num == num else default
    except (TypeError, ValueError):
        return default


def _safe_int(val: Any, default: int = 0) -> int:
    if val is None or isinstance(val, bool):
        return default
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _normalize_tr_state(raw_status: Any) -> str:
    """将 transmission-rpc 返回的状态字符串或整数统一映射为 engine 状态名。"""
    if isinstance(raw_status, int):
        mapping = {
            0: "stopped",
            1: "tr_queued_check",
            2: "tr_checking",
            3: "tr_queued_download",
            4: "tr_downloading",
            5: "tr_queued_seed",
            6: "seeding",
        }
        return mapping.get(raw_status, f"tr_{raw_status}")
    s = str(raw_status or "").strip().lower().replace(" ", "_")
    mapping_str = {
        "stopped": "stopped",
        "check_pending": "tr_queued_check",
        "checking": "tr_checking",
        "download_pending": "tr_queued_download",
        "downloading": "tr_downloading",
        "seed_pending": "tr_queued_seed",
        "seeding": "seeding",
    }
    return mapping_str.get(s, s or "unknown")


def _extract_tr_field(torrent: Any, attr: str, field_key: str, default: Any = None) -> Any:
    """安全读取 transmission-rpc Torrent 字段，防御未请求字段时 property 抛 KeyError。"""
    fields = getattr(torrent, "fields", None)
    if isinstance(fields, dict) and field_key in fields:
        val = fields.get(field_key)
        if val is not None:
            return val
    try:
        val = getattr(torrent, attr, default)
    except (AttributeError, KeyError):
        return default
    return default if val is None else val


def _to_unix_ts(val: Any) -> float:
    if val is None or isinstance(val, bool):
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    ts_fn = getattr(val, "timestamp", None)
    if callable(ts_fn):
        try:
            return float(ts_fn())
        except Exception:
            return 0.0
    return _safe_float(val, 0.0)


def load_host_site_map() -> Dict[str, str]:
    """从 MoviePilot 宿主站点表动态读取「域名 -> 站点名称」映射（失败时静默降级为内置表）。"""
    mapping: Dict[str, str] = {}
    try:
        from app.db.site_oper import SiteOper

        sites = SiteOper().list() or []
        for s in sites:
            name = str(getattr(s, "name", "") or "").strip()
            domain = str(getattr(s, "domain", "") or "").strip().lower()
            url = str(getattr(s, "url", "") or "").strip()
            if not name:
                continue
            if domain:
                mapping[domain] = name
            host = extract_tracker_host(url)
            if host and host not in mapping:
                mapping[host] = name
    except Exception:
        pass
    return mapping


class UnifiedDownloaderAdapter:
    """统一读取与操作 MoviePilot 配置的 qBittorrent / Transmission 下载器。"""

    def __init__(
        self,
        services: Dict[str, Any],
        host_site_map: Optional[Dict[str, str]] = None,
        max_qb_tracker_probes: int = 200,
    ) -> None:
        self._services = services or {}
        self._host_site_map = host_site_map if host_site_map is not None else load_host_site_map()
        self._max_qb_tracker_probes = max(0, int(max_qb_tracker_probes))

    def _collect_all_services(self, allowed_names: Sequence[str] = ()) -> List[Tuple[str, str, Any]]:
        """
        收集宿主全部已配置的 qB/TR 下载器用于全局物理文件归组（防止部分选择下载器时误删跨端辅种）：
        - 若用户指定了 allowed_names，任一指定名称缺失/不可用则 fail-closed 报错；
        - 任一已配置下载器未初始化同样 fail-closed 报错；
        - 未选中的下载器仍会被只读扫描并在 engine 中作为保护屏障阻止其关联文件组被淘汰。
        """
        wanted = {str(x).strip() for x in allowed_names if str(x).strip()}
        all_supported: List[Tuple[str, str, Any]] = []
        found_names = set()

        for name, svc in self._services.items():
            stype = str(getattr(svc, "type", "") or "").strip().lower()
            if stype not in ("qbittorrent", "transmission"):
                continue
            inst = getattr(svc, "instance", None)
            if inst is None:
                raise DownloaderAdapterError(f"下载器 {name} 未初始化或连接不可用，已中止以防漏判辅种")
            sname = str(name).strip()
            found_names.add(sname)
            all_supported.append((sname, stype, inst))

        if wanted:
            missing = sorted(wanted - found_names)
            if missing:
                raise DownloaderAdapterError(
                    f"配置的监控下载器不可用或已更名：{', '.join(missing)}，已安全中止"
                )
        if not all_supported:
            raise DownloaderAdapterError("MoviePilot 中未配置可用的 qBittorrent / Transmission 下载器")
        return all_supported

    def fetch_all_torrents(
        self,
        allowed_names: Sequence[str] = (),
        *,
        now_ts: Optional[float] = None,
    ) -> Tuple[List[TorrentRecord], List[Tuple[str, str, Any]]]:
        """
        拉取全部已配置 qB/TR 下载器的种子列表并标准化为 TorrentRecord。
        采用严格 fail-closed 策略：任一下载器连接失败即抛 DownloaderAdapterError。
        """
        now = float(now_ts) if now_ts is not None else time.time()
        all_services = self._collect_all_services(allowed_names)
        records: List[TorrentRecord] = []

        for name, stype, inst in all_services:
            if stype == "qbittorrent":
                records.extend(self._fetch_qb_torrents(name, inst, now))
            elif stype == "transmission":
                records.extend(self._fetch_tr_torrents(name, inst, now))

        return records, all_services

    def _fetch_qb_torrents(self, dl_name: str, inst: Any, now: float) -> List[TorrentRecord]:
        try:
            torrents, err = inst.get_torrents()
        except Exception as exc:
            raise DownloaderAdapterError(f"读取 qBittorrent({dl_name}) 种子失败：{sanitize_text(exc)}") from exc
        if err or torrents is None:
            raise DownloaderAdapterError(f"qBittorrent({dl_name}) 连接异常，已中止本次扫描以防漏判辅种")

        # 优先恢复 tracker 为空的种子（如暂停/临时断连种子，避免绕过单站保护规则），再做 0 做种死种探测
        recovered_tracker: Dict[str, str] = {}
        dead_map: Dict[str, str] = {}
        qbc = getattr(inst, "qbc", None)
        if qbc is not None:
            empty_tracker_hashes: List[str] = []
            zero_seeder_hashes: List[str] = []
            for t in torrents:
                h = str(t.get("hash") or "").strip()
                if not h:
                    continue
                tr_url = str(t.get("tracker") or "").strip()
                prog = _safe_float(t.get("progress"), 0.0)
                num_comp = _safe_int(t.get("num_complete"), 0)
                if not tr_url:
                    empty_tracker_hashes.append(h)
                elif prog >= 0.9999 and num_comp == 0:
                    zero_seeder_hashes.append(h)

            probe_list = empty_tracker_hashes + zero_seeder_hashes[: self._max_qb_tracker_probes]
            for h in probe_list:
                try:
                    trs = qbc.torrents_trackers(torrent_hash=h) or []
                    real_trs = [x for x in trs if _safe_int(x.get("tier"), -1) >= 0]
                    if not real_trs:
                        continue
                    for x in real_trs:
                        u = str(x.get("url") or "").strip()
                        if u:
                            recovered_tracker[h] = u
                            break
                    # 仅当没有任何一个 tracker 处于 Working (status == 2) 且存在明确死种提示时，才判为死种
                    any_working = any(_safe_int(x.get("status"), 0) == 2 for x in real_trs)
                    if not any_working:
                        dead_msgs = [
                            str(x.get("msg") or "").strip()
                            for x in real_trs
                            if is_dead_tracker_message(x.get("msg"))
                        ]
                        if dead_msgs:
                            dead_map[h] = sanitize_text(" | ".join(dict.fromkeys(dead_msgs)))[:140]
                except Exception:
                    continue

        out: List[TorrentRecord] = []
        for t in torrents:
            h = str(t.get("hash") or "").strip()
            if not h:
                continue
            save_path = normalize_posix_path(t.get("save_path"))
            content_path = normalize_posix_path(t.get("content_path"))
            name = str(t.get("name") or "").strip()
            tr_url = str(t.get("tracker") or "").strip() or recovered_tracker.get(h, "")
            tr_host = extract_tracker_host(tr_url)
            site_name = resolve_site_name(tr_url, self._host_site_map)
            raw_tags = str(t.get("tags") or "")
            tags = tuple(x.strip() for x in raw_tags.split(",") if x.strip())
            state = str(t.get("state") or "").strip()

            seeding_days = max(0.0, _safe_float(t.get("seeding_time"), 0.0) / 86400.0)
            added_on = _to_unix_ts(t.get("added_on"))
            added_days = max(0.0, (now - added_on) / 86400.0) if added_on > 0 else 0.0
            last_act = _to_unix_ts(t.get("last_activity"))
            idle_days = max(0.0, (now - last_act) / 86400.0) if last_act > 0 else max(seeding_days, added_days)

            dead_reason = dead_map.get(h, "")
            missing = is_missing_data_message(state, "")

            out.append(
                TorrentRecord(
                    downloader_name=dl_name,
                    client_type="qbittorrent",
                    torrent_id=h,
                    name=name,
                    save_path=save_path,
                    content_path=content_path,
                    size_bytes=max(0, _safe_int(t.get("size"), 0)),
                    progress=_safe_float(t.get("progress"), 0.0),
                    state=state,
                    tracker_host=tr_host,
                    site_name=site_name,
                    tags=tags,
                    seeding_days=seeding_days,
                    added_days=added_days,
                    idle_days=idle_days,
                    ratio=_safe_float(t.get("ratio"), 0.0),
                    uploaded_bytes=max(0, _safe_int(t.get("uploaded"), 0)),
                    seeder_count=max(0, _safe_int(t.get("num_complete"), 0)),
                    is_dead_tracker=bool(dead_reason),
                    dead_reason=dead_reason,
                    is_missing_data=missing,
                    files=(),
                )
            )
        return out

    def _fetch_tr_torrents(self, dl_name: str, inst: Any, now: float) -> List[TorrentRecord]:
        # MoviePilot 的 Transmission.get_torrents() 默认 _trarg 不含 secondsSeeding 与 files，
        # 优先直接通过 inst.trc.get_torrents(arguments=...) 一次 RPC 拉齐所需字段。
        trc = getattr(inst, "trc", None)
        torrents: Any = None
        if trc is not None and callable(getattr(trc, "get_torrents", None)):
            try:
                torrents = trc.get_torrents(arguments=list(_TR_TORRENT_FIELDS))
            except Exception as exc:
                raise DownloaderAdapterError(
                    f"读取 Transmission({dl_name}) 种子失败：{sanitize_text(exc)}"
                ) from exc
        else:
            try:
                torrents, err = inst.get_torrents()
            except Exception as exc:
                raise DownloaderAdapterError(
                    f"读取 Transmission({dl_name}) 种子失败：{sanitize_text(exc)}"
                ) from exc
            if err or torrents is None:
                raise DownloaderAdapterError(f"Transmission({dl_name}) 连接异常，已中止本次扫描以防漏判辅种")

        if torrents is None:
            raise DownloaderAdapterError(f"Transmission({dl_name}) 返回空种子列表对象，已中止本次扫描")

        out: List[TorrentRecord] = []
        for t in torrents:
            h = str(
                _extract_tr_field(t, "hashString", "hashString", "")
                or _extract_tr_field(t, "hash_string", "hashString", "")
            ).strip()
            raw_id = _safe_int(_extract_tr_field(t, "id", "id", 0), 0)
            if not h:
                continue

            save_path = normalize_posix_path(_extract_tr_field(t, "download_dir", "downloadDir", ""))
            name = str(_extract_tr_field(t, "name", "name", "") or "").strip()

            raw_files = _extract_tr_field(t, "files", "files", None)
            file_names: List[str] = []
            if isinstance(raw_files, list):
                for f in raw_files:
                    fn = f.get("name") if isinstance(f, dict) else getattr(f, "name", None)
                    if fn:
                        file_names.append(str(fn))
            elif callable(getattr(t, "get_files", None)):
                try:
                    for f in t.get_files() or []:
                        fn = getattr(f, "name", None)
                        if fn:
                            file_names.append(str(fn))
                except Exception:
                    pass

            # 仅当单文件或所有文件共享同一顶级子目录时才派生 content_path；
            # 平铺多文件种子（["A.mkv", "B.mkv"]）保留 content_path=save_path，交由 files 列表参与归组保护。
            if len(file_names) == 1 and save_path:
                content_path = normalize_posix_path(f"{save_path}/{file_names[0]}")
            elif len(file_names) > 1 and save_path:
                norm_fns = [fn.replace("\\", "/").lstrip("/") for fn in file_names]
                if all("/" in fn for fn in norm_fns):
                    tops = {fn.split("/", 1)[0] for fn in norm_fns}
                    if len(tops) == 1:
                        content_path = normalize_posix_path(f"{save_path}/{next(iter(tops))}")
                    else:
                        content_path = save_path
                else:
                    content_path = save_path
            elif name and save_path:
                content_path = normalize_posix_path(f"{save_path}/{name}")
            else:
                content_path = ""

            trackers = _extract_tr_field(t, "trackers", "trackers", []) or []
            first_announce = ""
            if trackers:
                first_tr = trackers[0]
                first_announce = str(
                    first_tr.get("announce") if isinstance(first_tr, dict) else getattr(first_tr, "announce", "") or ""
                )
            tr_host = extract_tracker_host(first_announce)
            site_name = resolve_site_name(first_announce, self._host_site_map)

            tstats = _extract_tr_field(t, "tracker_stats", "trackerStats", []) or []
            dead_msgs: List[str] = []
            seeder_cnt = 0
            any_tr_working = False
            for ts in tstats:
                succeeded = ts.get("lastAnnounceSucceeded") if isinstance(ts, dict) else getattr(ts, "last_announce_succeeded", False)
                if succeeded:
                    any_tr_working = True
                res = str(
                    ts.get("lastAnnounceResult") if isinstance(ts, dict) else getattr(ts, "last_announce_result", "") or ""
                ).strip()
                if is_dead_tracker_message(res):
                    dead_msgs.append(sanitize_text(res))
                sc = _safe_int(
                    ts.get("seederCount") if isinstance(ts, dict) else getattr(ts, "seeder_count", 0), 0
                )
                if sc > seeder_cnt:
                    seeder_cnt = sc

            err_code = _safe_int(_extract_tr_field(t, "error", "error", 0), 0)
            err_str = str(_extract_tr_field(t, "error_string", "errorString", "") or "").strip()
            if not any_tr_working and is_dead_tracker_message(err_str):
                dead_msgs.append(sanitize_text(err_str))
            if any_tr_working:
                dead_msgs = []

            raw_status = _extract_tr_field(t, "status", "status", "")
            state = _normalize_tr_state(raw_status)
            rate_up = _safe_int(_extract_tr_field(t, "rate_upload", "rateUpload", 0), 0)
            if state == "seeding" and rate_up > 0:
                state = "tr_uploading"

            missing = (err_code != 0 and is_missing_data_message(state, err_str)) or is_missing_data_message(state, err_str)

            raw_labels = _extract_tr_field(t, "labels", "labels", []) or []
            tags = tuple(str(x).strip() for x in raw_labels if str(x).strip())

            # secondsSeeding 优先；旧版 TR 若缺失则仅在 doneDate 有效时保守估算
            raw_sec_seed = _extract_tr_field(t, "seconds_seeding", "secondsSeeding", None)
            added_ts = _to_unix_ts(_extract_tr_field(t, "added_date", "addedDate", 0))
            done_ts = _to_unix_ts(_extract_tr_field(t, "done_date", "doneDate", 0))
            if raw_sec_seed is not None:
                seeding_days = max(0.0, _safe_float(raw_sec_seed, 0.0) / 86400.0)
            elif done_ts > 0 and state in ("seeding", "tr_uploading"):
                seeding_days = max(0.0, (now - done_ts) / 86400.0)
            else:
                seeding_days = 0.0

            added_days = max(0.0, (now - added_ts) / 86400.0) if added_ts > 0 else 0.0
            act_ts = _to_unix_ts(_extract_tr_field(t, "activity_date", "activityDate", 0))
            idle_days = max(0.0, (now - act_ts) / 86400.0) if act_ts > 0 else max(seeding_days, added_days)

            dead_reason = " | ".join(dict.fromkeys(dead_msgs))[:140]
            out.append(
                TorrentRecord(
                    downloader_name=dl_name,
                    client_type="transmission",
                    torrent_id=h,
                    name=name,
                    save_path=save_path,
                    content_path=content_path,
                    size_bytes=max(0, _safe_int(_extract_tr_field(t, "total_size", "totalSize", 0), 0)),
                    progress=_safe_float(_extract_tr_field(t, "percent_done", "percentDone", 0.0), 0.0),
                    state=state,
                    tracker_host=tr_host,
                    site_name=site_name,
                    tags=tags,
                    seeding_days=seeding_days,
                    added_days=added_days,
                    idle_days=idle_days,
                    ratio=_safe_float(_extract_tr_field(t, "upload_ratio", "uploadRatio", 0.0), 0.0),
                    uploaded_bytes=max(0, _safe_int(_extract_tr_field(t, "uploaded_ever", "uploadedEver", 0), 0)),
                    seeder_count=seeder_cnt,
                    is_dead_tracker=bool(dead_reason),
                    dead_reason=dead_reason,
                    is_missing_data=missing,
                    files=tuple(file_names),
                    raw_tr_id=raw_id or None,
                )
            )
        return out

    @staticmethod
    def _top_non_nested_paths(paths: Sequence[str]) -> List[str]:
        """去重并保留互不包含的顶层规范化路径，避免重复遍历同一目录树。"""
        unique = sorted({normalize_posix_path(p) for p in paths if normalize_posix_path(p)}, key=len)
        top: List[str] = []
        for p in unique:
            if not any(is_path_within(p, tp) for tp in top):
                top.append(p)
        return top

    @staticmethod
    def _verify_path_volume(path: str, save_path: str, volume_scope: VolumeScope) -> Tuple[str, str]:
        """校验单条路径是否属于目标监控磁盘/目录（无法确认时 fail-closed）。"""
        if not volume_scope.enforced:
            return "ok", ""
        p = normalize_posix_path(path)
        sp = normalize_posix_path(save_path)
        eff_p = p or sp
        if not eff_p:
            return "unknown_volume", "缺少任务路径"

        if volume_scope.device_id is not None:
            real_root = volume_scope.real_root_path or volume_scope.root_path
            if os.path.exists(eff_p):
                try:
                    st = os.stat(eff_p)
                except OSError:
                    return "unknown_volume", "读取文件属性失败"
                if st.st_dev != volume_scope.device_id:
                    return "other_volume", "文件位于其他磁盘"
                if volume_scope.explicit_monitor_path:
                    if not real_root:
                        return "unknown_volume", "监控根目录无效"
                    real_p = normalize_posix_path(os.path.realpath(eff_p))
                    if not is_path_within(real_p, real_root):
                        return "other_volume", "文件不在指定监控目录内"
                return "ok", ""

            # 目标文件在本地不可见时，若其 save_path 在本地可见且明确属于其他磁盘/目录，则标记 other_volume；否则 fail-closed
            if sp and os.path.exists(sp):
                try:
                    sp_st = os.stat(sp)
                    if sp_st.st_dev != volume_scope.device_id:
                        return "other_volume", "任务目录位于其他磁盘"
                    if volume_scope.explicit_monitor_path and real_root:
                        real_sp = normalize_posix_path(os.path.realpath(sp))
                        if not is_path_within(real_sp, real_root):
                            return "other_volume", "任务目录不在指定监控目录内"
                except OSError:
                    pass
            return "unknown_volume", "本地无法访问该路径，无法确认所在磁盘"

        if not volume_scope.root_path:
            return "unknown_volume", "无法确定监控根目录"
        if not is_path_within(eff_p, volume_scope.root_path):
            return "other_volume", "路径不在监控目录内"
        return "ok", ""

    def detect_disk_space_with_scope(
        self,
        selected_services: Sequence[Tuple[str, str, Any]],
        torrents: Sequence[TorrentRecord],
        monitor_path: str = "",
    ) -> Tuple[Optional[float], Optional[float], str, VolumeScope]:
        """
        检测目标下载盘剩余空间（GiB）、总容量（GiB）以及对应的磁盘作用域 VolumeScope：
        1. 若显式配置了 monitor_path，严格读取该路径并绑定其 st_dev + realpath（不可访问时 fail-closed）；
        2. 否则优先通过 qBittorrent / Transmission 官方 API 查询，并尽量确定其对应默认盘根目录与本地 st_dev；
        3. 最后兜底检测占比最多的 save_path 本机挂载点。
        """
        mpath = normalize_posix_path(monitor_path)
        if mpath:
            if not os.path.exists(mpath):
                return (
                    None,
                    None,
                    f"配置的监控路径不可访问：{mpath}",
                    VolumeScope(root_path=mpath, explicit_monitor_path=True, enforced=True),
                )
            try:
                du = shutil.disk_usage(mpath)
                st = os.stat(mpath)
                real_root = normalize_posix_path(os.path.realpath(mpath))
                scope = VolumeScope(
                    root_path=mpath,
                    real_root_path=real_root,
                    device_id=st.st_dev,
                    explicit_monitor_path=True,
                    enforced=True,
                )
                return du.free / GIB, du.total / GIB, f"本地路径 {mpath}", scope
            except OSError as exc:
                return (
                    None,
                    None,
                    f"读取监控路径 {mpath} 失败：{sanitize_text(exc)}",
                    VolumeScope(root_path=mpath, explicit_monitor_path=True, enforced=True),
                )

        sp_counts = Counter(
            normalize_posix_path(t.save_path)
            for t in torrents
            if normalize_posix_path(t.save_path) and not t.is_missing_data
        )
        primary_sp = sp_counts.most_common(1)[0][0] if sp_counts else ""

        def _build_auto_scope(root_path: str) -> Tuple[VolumeScope, Optional[float]]:
            rp = normalize_posix_path(root_path)
            if rp and os.path.exists(rp):
                try:
                    st = os.stat(rp)
                    du = shutil.disk_usage(rp)
                    real_root = normalize_posix_path(os.path.realpath(rp))
                    return (
                        VolumeScope(
                            root_path=rp,
                            real_root_path=real_root,
                            device_id=st.st_dev,
                            explicit_monitor_path=False,
                            enforced=True,
                        ),
                        du.total / GIB,
                    )
                except OSError:
                    pass
            return (
                VolumeScope(
                    root_path=rp,
                    real_root_path="",
                    device_id=None,
                    explicit_monitor_path=False,
                    enforced=True,
                ),
                None,
            )

        for dl_name, stype, inst in selected_services:
            if stype == "qbittorrent":
                qbc = getattr(inst, "qbc", None)
                if qbc is not None:
                    try:
                        md = qbc.sync_maindata() or {}
                        free_bytes = _safe_int((md.get("server_state") or {}).get("free_space_on_disk"), -1)
                        if free_bytes >= 0:
                            qb_default_sp = ""
                            if callable(getattr(qbc, "app_preferences", None)):
                                try:
                                    prefs = qbc.app_preferences()
                                    if isinstance(prefs, dict) and isinstance(prefs.get("save_path"), str):
                                        qb_default_sp = normalize_posix_path(prefs.get("save_path"))
                                except Exception:
                                    qb_default_sp = ""

                            dl_sp_set = {
                                normalize_posix_path(t.save_path)
                                for t in torrents
                                if t.downloader_name == dl_name
                                and normalize_posix_path(t.save_path)
                                and not t.is_missing_data
                            }
                            dl_top_roots = self._top_non_nested_paths(list(dl_sp_set))

                            target_root = ""
                            if qb_default_sp:
                                target_root = qb_default_sp
                            elif len(dl_top_roots) == 1 and os.path.exists(dl_top_roots[0]):
                                # 无 qB 默认目录时，仅当本机可测且该目录剩余空间与 qB 上报值一致时才绑定，防跨盘误配
                                try:
                                    cand_du = shutil.disk_usage(dl_top_roots[0])
                                    tol = max(50 * GIB, int(cand_du.total * 0.05))
                                    if abs(cand_du.free - free_bytes) <= tol:
                                        target_root = dl_top_roots[0]
                                except OSError:
                                    target_root = ""

                            scope, total_gb = _build_auto_scope(target_root)
                            src = f"qBittorrent({dl_name})" + (f" · {target_root}" if target_root else "")
                            return free_bytes / GIB, total_gb, src, scope
                    except Exception:
                        pass

        for dl_name, stype, inst in selected_services:
            if stype == "transmission":
                tr_sp_counts = Counter(
                    normalize_posix_path(t.save_path)
                    for t in torrents
                    if t.downloader_name == dl_name
                    and normalize_posix_path(t.save_path)
                    and not t.is_missing_data
                )
                tr_target_sp = tr_sp_counts.most_common(1)[0][0] if tr_sp_counts else primary_sp
                if not tr_target_sp:
                    continue
                trc = getattr(inst, "trc", None)
                if trc is not None and callable(getattr(trc, "free_space", None)):
                    try:
                        free_bytes = _safe_int(trc.free_space(tr_target_sp), -1)
                        if free_bytes >= 0:
                            scope, total_gb = _build_auto_scope(tr_target_sp)
                            return free_bytes / GIB, total_gb, f"Transmission({dl_name}) · {tr_target_sp}", scope
                    except Exception:
                        pass

        if primary_sp and os.path.exists(primary_sp):
            try:
                du = shutil.disk_usage(primary_sp)
                scope, _ = _build_auto_scope(primary_sp)
                return du.free / GIB, du.total / GIB, f"本地路径 {primary_sp}", scope
            except OSError:
                pass

        return None, None, "", VolumeScope(enforced=False)

    def measure_scope_free_gb(
        self,
        selected_services: Sequence[Tuple[str, str, Any]],
        volume_scope: VolumeScope,
    ) -> Optional[float]:
        """按指定的目标磁盘作用域精确复测剩余空间（GiB），避免清理后主目录切换导致跨盘差值失真。"""
        rp = normalize_posix_path(volume_scope.root_path)
        if rp and os.path.exists(rp):
            try:
                st = os.stat(rp)
                if volume_scope.device_id is None or st.st_dev == volume_scope.device_id:
                    return shutil.disk_usage(rp).free / GIB
            except OSError:
                pass

        if rp:
            for _dl_name, stype, inst in selected_services:
                if stype == "qbittorrent":
                    qbc = getattr(inst, "qbc", None)
                    if qbc is not None and callable(getattr(qbc, "app_preferences", None)):
                        try:
                            prefs = qbc.app_preferences()
                            if isinstance(prefs, dict) and normalize_posix_path(prefs.get("save_path")) == rp:
                                md = qbc.sync_maindata() or {}
                                free_bytes = _safe_int((md.get("server_state") or {}).get("free_space_on_disk"), -1)
                                if free_bytes >= 0:
                                    return free_bytes / GIB
                        except Exception:
                            pass
                elif stype == "transmission":
                    trc = getattr(inst, "trc", None)
                    if trc is not None and callable(getattr(trc, "free_space", None)):
                        try:
                            free_bytes = _safe_int(trc.free_space(rp), -1)
                            if free_bytes >= 0:
                                return free_bytes / GIB
                        except Exception:
                            pass
        return None

    def detect_disk_space(
        self,
        selected_services: Sequence[Tuple[str, str, Any]],
        torrents: Sequence[TorrentRecord],
        monitor_path: str = "",
    ) -> Tuple[Optional[float], Optional[float], str]:
        """兼容入口：返回 (剩余空间 GiB, 总容量 GiB, 来源描述)。"""
        free_gb, total_gb, src, _ = self.detect_disk_space_with_scope(
            selected_services=selected_services,
            torrents=torrents,
            monitor_path=monitor_path,
        )
        return free_gb, total_gb, src

    def inspect_groups_storage(
        self,
        groups: Sequence[ContentGroup],
        volume_scope: VolumeScope,
        *,
        max_files_per_group: int = 10000,
    ) -> Dict[str, StorageCheckResult]:
        """
        核查每个文件组的磁盘卷归属与本地硬链接占用：
        - 卷校验采用 fail-closed：任一成员位于其他磁盘或无法确认所在磁盘，全组标记拦截；
        - 当路径在本地可访问时，不跟随顶层或内部符号链接，统计组内去重 inode 的 st_nlink 与组内链接数，
          剔除外部硬链接占用，并同步拦截目录内嵌套的其他磁盘挂载点；遍历出错或超限时在本地卷校验下 fail-closed。
        """
        results: Dict[str, StorageCheckResult] = {}
        file_cap = max(1, int(max_files_per_group))

        for grp in groups:
            has_other = False
            has_unknown = False
            block_detail = ""
            local_candidates: List[str] = []

            for m in grp.torrents:
                ckey, is_valid = _effective_content_key(m)
                sp = normalize_posix_path(m.save_path)
                check_targets: List[str] = []
                if is_valid:
                    check_targets.append(ckey)
                else:
                    exp_files = _expand_torrent_file_paths(m)
                    if exp_files:
                        check_targets.extend(exp_files)
                    else:
                        check_targets.append("")

                for target_p in check_targets:
                    v_status, v_detail = self._verify_path_volume(target_p, sp, volume_scope)
                    if v_status == "other_volume":
                        has_other = True
                        block_detail = v_detail
                        break
                    if v_status == "unknown_volume":
                        has_unknown = True
                        if not block_detail:
                            block_detail = v_detail
                    elif target_p:
                        local_candidates.append(target_p)
                if has_other:
                    break

            if has_other:
                results[grp.group_key] = StorageCheckResult(volume_status="other_volume", detail=block_detail)
                continue
            if has_unknown:
                results[grp.group_key] = StorageCheckResult(volume_status="unknown_volume", detail=block_detail)
                continue

            top_paths = self._top_non_nested_paths(local_candidates)
            if not top_paths or not all(os.path.lexists(tp) for tp in top_paths):
                results[grp.group_key] = StorageCheckResult(volume_status="ok", hardlink_checked=False)
                continue

            inode_map: Dict[Tuple[int, int], List[int]] = {}  # (st_dev, st_ino) -> [st_nlink, st_size, internal_cnt]
            files_seen = 0
            truncated = False
            submount_found = False
            walk_ok = True

            def _on_walk_error(_err: OSError) -> None:
                nonlocal walk_ok
                walk_ok = False

            for tp in top_paths:
                try:
                    top_st = os.lstat(tp)
                except OSError:
                    walk_ok = False
                    break
                if volume_scope.enforced and volume_scope.device_id is not None and top_st.st_dev != volume_scope.device_id:
                    submount_found = True
                    break

                if stat.S_ISLNK(top_st.st_mode):
                    # 顶层路径本身是符号链接：删除仅移除链接本身，释放 0 字节数据，绝不把目标文件大小计为可释放空间
                    files_seen += 1
                    continue

                if stat.S_ISREG(top_st.st_mode):
                    files_seen += 1
                    ik = (top_st.st_dev, top_st.st_ino)
                    slot = inode_map.get(ik)
                    if slot is None:
                        inode_map[ik] = [top_st.st_nlink, top_st.st_size, 1]
                    else:
                        slot[2] += 1
                elif stat.S_ISDIR(top_st.st_mode):
                    for dirpath, dirnames, filenames in os.walk(tp, followlinks=False, onerror=_on_walk_error):
                        if not walk_ok:
                            dirnames[:] = []
                            break
                        try:
                            dst = os.lstat(dirpath)
                        except OSError:
                            walk_ok = False
                            dirnames[:] = []
                            break
                        if volume_scope.enforced and volume_scope.device_id is not None and dst.st_dev != volume_scope.device_id:
                            submount_found = True
                            dirnames[:] = []
                            break
                        for dn in list(dirnames):
                            sub_d = os.path.join(dirpath, dn)
                            try:
                                d_lst = os.lstat(sub_d)
                            except OSError:
                                walk_ok = False
                                break
                            if volume_scope.enforced and volume_scope.device_id is not None and d_lst.st_dev != volume_scope.device_id:
                                submount_found = True
                                break
                            if stat.S_ISLNK(d_lst.st_mode):
                                # 符号链接目录不递归进入，且计为 0 字节释放
                                files_seen += 1
                                dirnames.remove(dn)
                        if submount_found or not walk_ok:
                            dirnames[:] = []
                            break
                        for fn in filenames:
                            files_seen += 1
                            if files_seen > file_cap:
                                truncated = True
                                break
                            full_f = os.path.join(dirpath, fn)
                            try:
                                fst = os.lstat(full_f)
                            except OSError:
                                walk_ok = False
                                break
                            if volume_scope.enforced and volume_scope.device_id is not None and fst.st_dev != volume_scope.device_id:
                                submount_found = True
                                break
                            if stat.S_ISREG(fst.st_mode):
                                ik = (fst.st_dev, fst.st_ino)
                                slot = inode_map.get(ik)
                                if slot is None:
                                    inode_map[ik] = [fst.st_nlink, fst.st_size, 1]
                                else:
                                    slot[2] += 1
                        if submount_found or truncated or not walk_ok:
                            dirnames[:] = []
                            break
                if submount_found or truncated or not walk_ok:
                    break

            if submount_found:
                results[grp.group_key] = StorageCheckResult(
                    volume_status="other_volume",
                    detail="目录内包含其他磁盘的挂载点",
                )
                continue

            if (not walk_ok or truncated) and volume_scope.enforced and volume_scope.device_id is not None:
                results[grp.group_key] = StorageCheckResult(
                    volume_status="unknown_volume",
                    hardlink_checked=False,
                    total_files_checked=files_seen,
                    detail="目录遍历受限或文件过多，无法完整确认所在磁盘",
                )
                continue

            if walk_ok and not truncated and files_seen > 0:
                reclaim_bytes = 0
                hardlink_bytes = 0
                hardlink_files = 0
                for nlink, fsize, internal_cnt in inode_map.values():
                    if nlink > internal_cnt:
                        hardlink_bytes += fsize
                        hardlink_files += 1
                    else:
                        reclaim_bytes += fsize
                results[grp.group_key] = StorageCheckResult(
                    volume_status="ok",
                    hardlink_checked=True,
                    reclaimable_bytes=reclaim_bytes,
                    hardlinked_bytes=hardlink_bytes,
                    hardlinked_files=hardlink_files,
                    total_files_checked=files_seen,
                )
            else:
                results[grp.group_key] = StorageCheckResult(
                    volume_status="ok",
                    hardlink_checked=False,
                    total_files_checked=files_seen,
                )

        return results

    def evict_group(
        self,
        group: ContentGroup,
        selected_services: Sequence[Tuple[str, str, Any]],
        config: EvictionConfig,
        volume_scope: Optional[VolumeScope] = None,
    ) -> Tuple[bool, str]:
        """
        原子安全淘汰单个物理文件组：
        1. 删除前逐条向下载器二次复核实时状态、标签、保存路径与目标磁盘范围（防 TOCTOU）；
        2. 针对每个非嵌套顶层路径，选择体积最大的种子作为最终 delete_file=True 执行者（防止子集辅种删不干净），
           其余任务先以 delete_file=False 移出；
        3. 若中途任一调用失败，立即中止并返回已移除任务数供审计。
        """
        svc_map: Dict[str, Tuple[str, Any]] = {name: (stype, inst) for name, stype, inst in selected_services}
        prot_tags_lower = {tg.strip().lower() for tg in config.protect_tags if tg.strip()}

        # 1. TOCTOU 复核（状态、保护标签、路径漂移与目标磁盘范围）
        live_members: List[TorrentRecord] = []
        for m in group.torrents:
            pair = svc_map.get(m.downloader_name)
            if not pair:
                return False, f"下载器 {m.downloader_name} 不可用"
            stype, inst = pair
            try:
                cur_list, err = inst.get_torrents(ids=m.torrent_id)
            except Exception as exc:
                return False, f"删除前复核 {m.downloader_name} 失败：{sanitize_text(exc)}"
            if err:
                return False, f"删除前复核 {m.downloader_name} 连接异常"
            if not cur_list:
                continue
            cur = cur_list[0]
            if stype == "qbittorrent":
                cur_state = str(cur.get("state") or "").strip().lower()
                cur_tags = [x.strip().lower() for x in str(cur.get("tags") or "").split(",") if x.strip()]
                cur_prog = _safe_float(cur.get("progress"), 0.0)
                cur_sp = normalize_posix_path(cur.get("save_path"))
                cur_cp = normalize_posix_path(cur.get("content_path"))
            else:
                raw_st = _extract_tr_field(cur, "status", "status", "")
                cur_state = _normalize_tr_state(raw_st).lower()
                if cur_state == "seeding" and _safe_int(_extract_tr_field(cur, "rate_upload", "rateUpload", 0), 0) > 0:
                    cur_state = "tr_uploading"
                raw_lbls = _extract_tr_field(cur, "labels", "labels", []) or []
                cur_tags = [str(x).strip().lower() for x in raw_lbls if str(x).strip()]
                cur_prog = _safe_float(_extract_tr_field(cur, "percent_done", "percentDone", 0.0), 0.0)
                cur_sp = normalize_posix_path(_extract_tr_field(cur, "download_dir", "downloadDir", ""))
                cur_cp = ""

            if any(tg in prot_tags_lower for tg in cur_tags):
                return False, "删除前复核发现新增保护标签，已中止"
            if cur_prog < 0.9999 or cur_state in ACTIVE_DOWNLOAD_STATES:
                return False, f"删除前复核发现任务处于非完成状态({cur_state})，已中止"
            if cur_state in ACTIVE_UPLOAD_STATES:
                return False, "删除前复核发现任务正在上传，已跳过"

            orig_sp = normalize_posix_path(m.save_path)
            orig_cp = normalize_posix_path(m.content_path)
            if cur_sp and orig_sp and cur_sp != orig_sp:
                return False, "删除前复核发现任务保存目录已变更，已中止"
            if cur_cp and orig_cp and cur_cp != orig_cp:
                return False, "删除前复核发现任务文件路径已变更，已中止"

            if volume_scope is not None and volume_scope.enforced:
                v_status, v_detail = self._verify_path_volume(
                    cur_cp or orig_cp,
                    cur_sp or orig_sp,
                    volume_scope,
                )
                if v_status != "ok":
                    return False, f"删除前复核未通过磁盘范围校验（{v_detail or v_status}），已中止"

            live_members.append(m)

        if not live_members:
            return True, "组内种子已全部移除"

        # 1.5 删除前复核本地子挂载点与硬链接状态（防规划到删除窗口期内刚完成整理硬链接或新增子挂载）
        live_scope = volume_scope if volume_scope is not None else VolumeScope(enforced=False)
        fresh_checks = self.inspect_groups_storage([group], live_scope)
        fresh_chk = fresh_checks.get(group.group_key)
        if fresh_chk is not None:
            if live_scope.enforced and fresh_chk.volume_status != "ok":
                return False, f"删除前复核未通过磁盘范围校验（{fresh_chk.detail or fresh_chk.volume_status}），已中止"
            group.hardlink_checked = fresh_chk.hardlink_checked
            group.hardlinked_bytes = max(0, int(fresh_chk.hardlinked_bytes))
            if fresh_chk.reclaimable_bytes is not None:
                group.reclaimable_bytes = max(0, min(group.phys_bytes, int(fresh_chk.reclaimable_bytes)))
            if config.skip_hardlinked_groups and is_effectively_hardlinked(
                group.reclaimable_bytes, group.hardlinked_bytes, group.hardlink_checked
            ):
                return False, "删除前复核发现文件已被本地硬链接占用，已中止"

        # 2. 为每个非嵌套顶层路径挑选体积最大（覆盖文件最全）的成员执行 delete_file=True
        norm_paths = {id(m): normalize_posix_path(m.content_path) for m in live_members}
        unique_paths = sorted({p for p in norm_paths.values() if p}, key=len)
        top_paths: List[str] = []
        for p in unique_paths:
            if not any(p.startswith(tp + "/") for tp in top_paths):
                top_paths.append(p)
        top_path_set = set(top_paths)

        file_deleters: Dict[str, TorrentRecord] = {}
        for m in live_members:
            p = norm_paths[id(m)]
            if p not in top_path_set:
                continue
            prev = file_deleters.get(p)
            if prev is None or (m.size_bytes, m.downloader_name, m.torrent_id) > (
                prev.size_bytes,
                prev.downloader_name,
                prev.torrent_id,
            ):
                file_deleters[p] = m
        deleter_ids = {id(m) for m in file_deleters.values()}
        if not deleter_ids:
            biggest = max(live_members, key=lambda x: (x.size_bytes, x.downloader_name, x.torrent_id))
            deleter_ids = {id(biggest)}

        non_deleters = [m for m in live_members if id(m) not in deleter_ids]
        deleters = [m for m in live_members if id(m) in deleter_ids]
        non_deleters.sort(key=lambda x: (-len(norm_paths[id(x)]), x.downloader_name, x.torrent_id))
        deleters.sort(key=lambda x: (x.downloader_name, x.torrent_id))
        ordered = non_deleters + deleters

        removed_so_far = 0
        for m in ordered:
            delete_file = id(m) in deleter_ids
            _, inst = svc_map[m.downloader_name]
            try:
                ok = bool(inst.delete_torrents(delete_file=delete_file, ids=m.torrent_id))
            except Exception as exc:
                return False, (
                    f"删除 {m.downloader_name} 种子出错（此前已移除 {removed_so_far} 条任务）：{sanitize_text(exc)}"
                )
            if not ok:
                return False, (
                    f"下载器 {m.downloader_name} 未能删除种子 {m.torrent_id[:8]}（此前已移除 {removed_so_far} 条任务）"
                )
            removed_so_far += 1

        if group.hardlink_checked and group.hardlinked_bytes > 0:
            return True, (
                f"已从 {len(ordered)} 个任务同步移除（任务体积 {group.phys_gb:.2f} GiB，"
                f"预计可腾出约 {group.reclaim_gb:.2f} GiB）"
            )
        return True, f"已从 {len(ordered)} 个任务同步移除（预计可腾出约 {group.reclaim_gb:.2f} GiB）"
