"""下载器统一适配器：复用 MoviePilot v3 DownloaderHelper 读取 qBittorrent / Transmission 并执行原子安全淘汰。"""

from __future__ import annotations

from collections import Counter
import os
import shutil
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .engine import (
    ACTIVE_DOWNLOAD_STATES,
    ACTIVE_UPLOAD_STATES,
    GIB,
    ContentGroup,
    EvictionConfig,
    TorrentRecord,
    extract_tracker_host,
    is_dead_tracker_message,
    is_missing_data_message,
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

    def detect_disk_space(
        self,
        selected_services: Sequence[Tuple[str, str, Any]],
        torrents: Sequence[TorrentRecord],
        monitor_path: str = "",
    ) -> Tuple[Optional[float], Optional[float], str]:
        """
        检测目标下载盘剩余空间（GiB）与总容量（GiB）：
        1. 若显式配置了 monitor_path，严格读取该路径（不可访问时 fail-closed，绝不静默切到其他磁盘）；
        2. 否则优先通过 qBittorrent / Transmission 官方 API 查询（无需跨容器挂载）；
        3. 最后兜底检测占比最多的 save_path 本机挂载点。
        """
        mpath = normalize_posix_path(monitor_path)
        if mpath:
            if not os.path.exists(mpath):
                return None, None, f"配置的监控路径不可访问：{mpath}"
            try:
                du = shutil.disk_usage(mpath)
                return du.free / GIB, du.total / GIB, f"本地路径 {mpath}"
            except OSError as exc:
                return None, None, f"读取监控路径 {mpath} 失败：{sanitize_text(exc)}"

        sp_counts = Counter(t.save_path for t in torrents if t.save_path and not t.is_missing_data)
        primary_sp = sp_counts.most_common(1)[0][0] if sp_counts else ""

        local_total_gb: Optional[float] = None
        if primary_sp and os.path.exists(primary_sp):
            try:
                local_total_gb = shutil.disk_usage(primary_sp).total / GIB
            except OSError:
                local_total_gb = None

        for dl_name, stype, inst in selected_services:
            if stype == "qbittorrent":
                qbc = getattr(inst, "qbc", None)
                if qbc is not None:
                    try:
                        md = qbc.sync_maindata() or {}
                        free_bytes = _safe_int((md.get("server_state") or {}).get("free_space_on_disk"), -1)
                        if free_bytes >= 0:
                            return free_bytes / GIB, local_total_gb, f"qBittorrent({dl_name})"
                    except Exception:
                        pass

        if primary_sp:
            for dl_name, stype, inst in selected_services:
                if stype == "transmission":
                    trc = getattr(inst, "trc", None)
                    if trc is not None and callable(getattr(trc, "free_space", None)):
                        try:
                            free_bytes = _safe_int(trc.free_space(primary_sp), -1)
                            if free_bytes >= 0:
                                return free_bytes / GIB, local_total_gb, f"Transmission({dl_name})"
                        except Exception:
                            pass

        if primary_sp and os.path.exists(primary_sp):
            try:
                du = shutil.disk_usage(primary_sp)
                return du.free / GIB, du.total / GIB, f"本地路径 {primary_sp}"
            except OSError:
                pass

        return None, None, ""

    def evict_group(
        self,
        group: ContentGroup,
        selected_services: Sequence[Tuple[str, str, Any]],
        config: EvictionConfig,
    ) -> Tuple[bool, str]:
        """
        原子安全淘汰单个物理文件组：
        1. 删除前逐条向下载器二次复核实时状态与标签（防 TOCTOU：新增保护标签、转为下载/上传即中止）；
        2. 针对每个非嵌套顶层路径，选择体积最大的种子作为最终 delete_file=True 执行者（防止子集辅种删不干净），
           其余任务先以 delete_file=False 移出；
        3. 若中途任一调用失败，立即中止并返回已移除任务数供审计。
        """
        svc_map: Dict[str, Tuple[str, Any]] = {name: (stype, inst) for name, stype, inst in selected_services}
        prot_tags_lower = {tg.strip().lower() for tg in config.protect_tags if tg.strip()}

        # 1. TOCTOU 复核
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
            else:
                raw_st = _extract_tr_field(cur, "status", "status", "")
                cur_state = _normalize_tr_state(raw_st).lower()
                if cur_state == "seeding" and _safe_int(_extract_tr_field(cur, "rate_upload", "rateUpload", 0), 0) > 0:
                    cur_state = "tr_uploading"
                raw_lbls = _extract_tr_field(cur, "labels", "labels", []) or []
                cur_tags = [str(x).strip().lower() for x in raw_lbls if str(x).strip()]
                cur_prog = _safe_float(_extract_tr_field(cur, "percent_done", "percentDone", 0.0), 0.0)

            if any(tg in prot_tags_lower for tg in cur_tags):
                return False, "删除前复核发现新增保护标签，已中止"
            if cur_prog < 0.9999 or cur_state in ACTIVE_DOWNLOAD_STATES:
                return False, f"删除前复核发现任务处于非完成状态({cur_state})，已中止"
            if cur_state in ACTIVE_UPLOAD_STATES:
                return False, "删除前复核发现任务正在上传，已跳过"
            live_members.append(m)

        if not live_members:
            return True, "组内种子已全部移除"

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

        return True, f"已从 {len(ordered)} 个任务同步移除并释放约 {group.phys_gb:.2f} GiB"
