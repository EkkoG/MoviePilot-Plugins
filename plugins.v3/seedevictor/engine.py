"""智能保种淘汰核心引擎：跨下载器物理文件组归组、硬门槛保护、单位空间价值评分与双水位线规划。"""

from __future__ import annotations

from dataclasses import dataclass
import math
import posixpath
import re
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple
from urllib.parse import urlparse

GIB = 1024 ** 3
TIB = 1024 ** 4

# 常见公开/中文 PT Tracker 域名到默认显示名映射（仅作展示兜底，优先复用 MoviePilot 宿主站点名）
DEFAULT_TRACKER_SITE_MAP: Dict[str, str] = {
    "audiences.me": "观众",
    "cinefiles.info": "观众",
    "hhanclub.net": "憨憨",
    "hhanclub.top": "憨憨",
    "pterclub.net": "猫站",
    "pterclub.com": "猫站",
    "ubits.club": "UBits",
    "hdhome.org": "家园",
    "totheglory.im": "听听歌",
    "hdfans.org": "红豆饭",
    "tjupt.org": "北洋园",
    "btschool.club": "学校",
    "ptchdbits.co": "彩虹岛",
    "rainbowisland.co": "彩虹岛",
    "chdbits.xyz": "彩虹岛",
    "ourbits.club": "我堡",
    "agsvpt.cn": "AGSVPT",
    "agsvpt.com": "AGSVPT",
    "52pt.site": "52pt",
    "monikadesign.uk": "莫妮卡",
    "hdwing.org": "瓷器",
    "springsunday.net": "春天",
    "m-team.cc": "馒头",
    "m-team.io": "馒头",
    "hdsky.me": "天空",
    "keepfrds.com": "朋友",
    "hdchina.org": "瓷器",
    "chdbits.co": "彩虹岛",
    "ilovelemonhd.me": "柠檬",
}

# 严格限定为明确指向「该种子本身已被站点注销/删除」的提示词，
# 避免把客户端被封（Client banned）、网络截断（truncated）或账号/passkey 错误误判为死种。
DEAD_TRACKER_KEYWORDS: Tuple[str, ...] = (
    "unregistered",
    "not registered",
    "torrent deleted",
    "torrent has been deleted",
    "torrent does not exist",
    "torrent not exist",
    "torrent not found",
    "种子不存在",
    "种子已被删除",
    "种子已删",
    "未注册种子",
)

MISSING_DATA_KEYWORDS: Tuple[str, ...] = (
    "no data found",
    "missing files",
    "missingfiles",
    "files missing",
    "找不到数据",
)

ACTIVE_DOWNLOAD_STATES: Set[str] = {
    "downloading",
    "stalleddl",
    "queueddl",
    "metadl",
    "forceddl",
    "forcedmetadl",
    "pauseddl",
    "stoppeddl",
    "allocating",
    "checkingdl",
    "checkingup",
    "checkingresumedata",
    "moving",
    "error",
    "unknown",
    "tr_downloading",
    "tr_queued_download",
    "tr_checking",
    "tr_queued_check",
}

ACTIVE_UPLOAD_STATES: Set[str] = {
    "uploading",
    "forcedup",
    "tr_uploading",
}

_SECRET_PATTERNS = (
    re.compile(r"((?:passkey|authkey|apikey|api_key|token|secret|password|cookie)\s*[=:]\s*)([^&\s,;\"']+)", re.I),
    re.compile(r"(Bearer\s+)([^\s\"']+)", re.I),
    re.compile(r"(://)([^/\s:@]+):([^/\s@]+)@"),
    re.compile(r"(/)[0-9a-fA-F]{32,}(/announce\b)", re.I),
)


def sanitize_text(text: Any) -> str:
    """脱敏日志或提示文本中的 passkey/token/password/URL 凭据等敏感字段。"""
    s = str(text or "")
    s = _SECRET_PATTERNS[0].sub(r"\1***", s)
    s = _SECRET_PATTERNS[1].sub(r"\1***", s)
    s = _SECRET_PATTERNS[2].sub(r"\1***:***@", s)
    s = _SECRET_PATTERNS[3].sub(r"\1***\2", s)
    return s


def normalize_posix_path(path: Any) -> str:
    """规范化 POSIX 路径，去除尾部斜杠与冗余 '.'。"""
    raw = str(path or "").strip().replace("\\", "/")
    if not raw:
        return ""
    norm = posixpath.normpath(raw)
    if norm == ".":
        return ""
    return norm


def extract_tracker_host(tracker_url: Any) -> str:
    """提取 tracker URL 的小写主机名（不含路径和 passkey）。"""
    raw = str(tracker_url or "").strip()
    if not raw:
        return ""
    try:
        parsed = urlparse(raw if "://" in raw else f"http://{raw}")
        return (parsed.hostname or "").lower().strip()
    except Exception:
        return ""


def resolve_site_name(
    tracker_url: Any,
    host_site_map: Optional[Dict[str, str]] = None,
) -> str:
    """根据宿主站点域名表与内置域名兜底表解析站点显示名。"""
    host = extract_tracker_host(tracker_url)
    if not host:
        return "未知站点"
    if host_site_map:
        for dom in sorted(host_site_map.keys(), key=len, reverse=True):
            d = dom.lower().strip()
            if d and (host == d or host.endswith("." + d)):
                return str(host_site_map[dom]).strip() or host
    for dom in sorted(DEFAULT_TRACKER_SITE_MAP.keys(), key=len, reverse=True):
        if host == dom or host.endswith("." + dom):
            return DEFAULT_TRACKER_SITE_MAP[dom]
    return host


def is_dead_tracker_message(msg: Any) -> bool:
    """判断 Tracker 返回消息是否明确指示该种子已注销/已删除。"""
    low = str(msg or "").lower()
    if not low:
        return False
    return any(kw in low for kw in DEAD_TRACKER_KEYWORDS)


def is_missing_data_message(state: Any, error_msg: Any) -> bool:
    """判断种子是否属于本地文件丢失（如旧盘残留 No data found / missingFiles）。"""
    combined = f"{state or ''} {error_msg or ''}".lower()
    return any(kw in combined for kw in MISSING_DATA_KEYWORDS)


@dataclass(frozen=True)
class SiteRule:
    """单站点可选覆写规则（默认留空，按需配置）。"""

    site_key: str
    min_seed_days: Optional[float] = None
    weight: float = 1.0
    protected: bool = False


@dataclass(frozen=True)
class EvictionConfig:
    """淘汰引擎配置快照。"""

    enabled: bool = False
    dry_run_only: bool = True
    downloaders: Tuple[str, ...] = ()
    monitor_path: str = ""
    trigger_free_gb: float = 1500.0
    target_free_gb: float = 3000.0
    max_evict_gb_per_run: float = 1500.0
    max_evict_groups_per_run: int = 80
    require_organized_tag: bool = True
    organized_tags: Tuple[str, ...] = ("已整理",)
    protect_tags: Tuple[str, ...] = ("保种", "KEEP", "pin")
    min_seed_days: float = 30.0
    min_idle_days: float = 15.0
    size_exponent: float = 0.85
    evict_dead_trackers: bool = True
    ignore_missing_data_torrents: bool = True
    skip_hardlinked_groups: bool = True
    site_rules: Tuple[SiteRule, ...] = ()
    notify: bool = True


@dataclass(frozen=True)
class VolumeScope:
    """目标监控磁盘/卷作用域，用于防止多盘场景下误删非目标盘的保种文件。"""

    root_path: str = ""
    real_root_path: str = ""
    device_id: Optional[int] = None
    explicit_monitor_path: bool = False
    enforced: bool = False


@dataclass(frozen=True)
class StorageCheckResult:
    """单组本地卷归属与硬链接核查结果。"""

    volume_status: str = "ok"  # "ok" | "other_volume" | "unknown_volume"
    hardlink_checked: bool = False
    reclaimable_bytes: Optional[int] = None
    hardlinked_bytes: int = 0
    hardlinked_files: int = 0
    total_files_checked: int = 0
    detail: str = ""


@dataclass(frozen=True)
class TorrentRecord:
    """统一标准化后的单条下载器种子快照（兼容 qBittorrent 与 Transmission）。"""

    downloader_name: str
    client_type: str  # "qbittorrent" | "transmission"
    torrent_id: str  # qB: hash; TR: hashString
    name: str
    save_path: str
    content_path: str
    size_bytes: int
    progress: float
    state: str
    tracker_host: str
    site_name: str
    tags: Tuple[str, ...] = ()
    seeding_days: float = 0.0
    added_days: float = 0.0
    idle_days: float = 0.0
    ratio: float = 0.0
    uploaded_bytes: int = 0
    seeder_count: int = 0
    is_dead_tracker: bool = False
    dead_reason: str = ""
    is_missing_data: bool = False
    files: Tuple[str, ...] = ()
    raw_tr_id: Optional[int] = None


@dataclass
class ContentGroup:
    """跨客户端物理文件组：同一物理文件/目录集合的所有种子合并为原子淘汰单位。"""

    group_key: str
    display_name: str
    torrents: List[TorrentRecord]
    phys_bytes: int
    sites: Tuple[str, ...]
    clients: Tuple[str, ...]
    all_done: bool
    has_organized: bool
    has_protect_tag: bool
    is_pinned: bool
    is_site_protected: bool
    has_unmonitored_client: bool
    all_dead_tracker: bool
    any_uploading: bool
    min_seed_days: float
    min_idle_days: float
    total_uploaded_bytes: int
    max_ratio: float
    min_seeders: int
    reclaimable_bytes: int = 0
    hardlinked_bytes: int = 0
    hardlink_checked: bool = False
    volume_status: str = "ok"
    eligible: bool = False
    block_reason: str = ""
    score: float = float("inf")

    @property
    def phys_gb(self) -> float:
        return self.phys_bytes / GIB

    @property
    def reclaim_gb(self) -> float:
        return self.reclaimable_bytes / GIB

    @property
    def hardlinked_gb(self) -> float:
        return self.hardlinked_bytes / GIB

    @property
    def total_uploaded_gb(self) -> float:
        return self.total_uploaded_bytes / GIB

    def to_summary_dict(self) -> Dict[str, Any]:
        return {
            "group_key": self.group_key,
            "name": self.display_name,
            "phys_gb": round(self.phys_gb, 2),
            "reclaim_gb": round(self.reclaim_gb, 2),
            "hardlinked_gb": round(self.hardlinked_gb, 2),
            "hardlink_checked": self.hardlink_checked,
            "volume_status": self.volume_status,
            "torrent_count": len(self.torrents),
            "site_count": len(self.sites),
            "sites": list(self.sites),
            "clients": list(self.clients),
            "min_seed_days": round(self.min_seed_days, 1),
            "min_idle_days": round(self.min_idle_days, 1),
            "uploaded_gb": round(self.total_uploaded_gb, 2),
            "max_ratio": round(self.max_ratio, 2),
            "min_seeders": self.min_seeders,
            "all_dead_tracker": self.all_dead_tracker,
            "eligible": self.eligible,
            "block_reason": self.block_reason,
            "score": round(self.score, 5) if math.isfinite(self.score) else None,
        }


@dataclass
class EvictionPlan:
    """一次水位线评估与淘汰规划结果。"""

    current_free_gb: Optional[float]
    disk_total_gb: Optional[float]
    disk_source: str
    triggered: bool
    need_free_gb: float
    total_torrents: int
    ignored_missing_count: int
    total_groups: int
    eligible_groups: List[ContentGroup]
    selected_groups: List[ContentGroup]
    blocked_counts: Dict[str, int]
    site_reclaim_stats: List[Dict[str, Any]]
    planned_free_gb: float
    planned_removed_gb: float = 0.0
    reason: str = ""


def parse_site_rules(raw_text: Any) -> Tuple[Tuple[SiteRule, ...], List[str]]:
    """
    解析可选的单站点规则文本，每行一条：
    - 站点名或域名: protect
    - 站点名或域名: min_days=45, weight=1.5
    """
    text = str(raw_text or "").strip()
    if not text:
        return (), []

    rules: List[SiteRule] = []
    warnings: List[str] = []
    seen_keys: Dict[str, int] = {}

    for line_no, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        sep = ":" if ":" in line else ("：" if "：" in line else "")
        if not sep:
            warnings.append(f"第 {line_no} 行缺少冒号分隔符，已忽略")
            continue
        site_key, spec_str = line.split(sep, 1)
        site_key = site_key.strip()
        if not site_key:
            warnings.append(f"第 {line_no} 行站点名为空，已忽略")
            continue

        min_days: Optional[float] = None
        weight: float = 1.0
        protected: bool = False
        tokens = [tok.strip() for tok in spec_str.replace("，", ",").split(",") if tok.strip()]
        if not tokens:
            warnings.append(f"第 {line_no} 行规则内容为空，已忽略")
            continue
        for tok in tokens:
            low = tok.lower()
            if low in ("protect", "protected", "keep", "保种", "保护", "不删"):
                protected = True
            elif "=" in tok:
                k, v = tok.split("=", 1)
                k = k.strip().lower()
                v = v.strip()
                if k in ("min_days", "days", "min_seed_days", "天数"):
                    try:
                        val = float(v)
                        if math.isfinite(val) and val >= 0:
                            min_days = min(val, 3650.0)
                        else:
                            warnings.append(f"第 {line_no} 行天数无效：{v}")
                    except ValueError:
                        warnings.append(f"第 {line_no} 行天数无效：{v}")
                elif k in ("weight", "w", "权重"):
                    try:
                        val = float(v)
                        if math.isfinite(val) and val > 0:
                            weight = max(0.1, min(val, 20.0))
                        else:
                            warnings.append(f"第 {line_no} 行权重无效：{v}")
                    except ValueError:
                        warnings.append(f"第 {line_no} 行权重无效：{v}")
                elif k in ("protect", "protected"):
                    protected = v.lower() in ("1", "true", "yes", "on")
                else:
                    warnings.append(f"第 {line_no} 行未识别参数：{k}")
            else:
                warnings.append(f"第 {line_no} 行未识别指令：{tok}")

        rule = SiteRule(site_key=site_key, min_seed_days=min_days, weight=weight, protected=protected)
        norm_key = site_key.lower()
        if norm_key in seen_keys:
            rules[seen_keys[norm_key]] = rule
        else:
            seen_keys[norm_key] = len(rules)
            rules.append(rule)

    return tuple(rules), warnings


def match_site_rule(
    site_name: str,
    tracker_host: str,
    rules: Sequence[SiteRule],
) -> Optional[SiteRule]:
    """按站点显示名精确匹配或 tracker 域名严格后缀匹配单站点规则。"""
    if not rules:
        return None
    sn = (site_name or "").strip().lower()
    th = (tracker_host or "").strip().lower()
    for rule in rules:
        rk = rule.site_key.strip().lower()
        if rk and (rk == sn or rk == th):
            return rule
    for rule in sorted(rules, key=lambda r: len(r.site_key), reverse=True):
        rk = rule.site_key.strip().lower()
        if rk and th and th.endswith("." + rk):
            return rule
    return None


class _UnionFind:
    def __init__(self, n: int) -> None:
        self.parent = list(range(n))

    def find(self, x: int) -> int:
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def union(self, a: int, b: int) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            if ra < rb:
                self.parent[rb] = ra
            else:
                self.parent[ra] = rb


def _effective_content_key(t: TorrentRecord) -> Tuple[str, bool]:
    """
    返回 (标准化物理路径键, 是否为有效具体路径)。
    若 content_path 为空或直接等于 save_path（例如元数据未拉取或平铺无子目录多文件种子），
    返回隔离占位键，避免把整个 save_path 下的所有种子误合并为一个组。
    """
    sp = normalize_posix_path(t.save_path)
    cp = normalize_posix_path(t.content_path)
    if cp and cp != sp and cp != "/":
        return cp, True
    return f"__unready__:{t.downloader_name}:{t.torrent_id}", False


def _expand_torrent_file_paths(t: TorrentRecord) -> List[str]:
    """展开种子显式文件列表为标准化完整物理路径（排除 save_path 本身与根目录）。"""
    sp = normalize_posix_path(t.save_path)
    out: List[str] = []
    for rel_f in t.files:
        rf = normalize_posix_path(rel_f)
        if not rf:
            continue
        full_f = rf if rf.startswith("/") else (f"{sp}/{rf}" if sp else rf)
        full_f = normalize_posix_path(full_f)
        if full_f and full_f != sp and full_f != "/":
            out.append(full_f)
    return out


def is_path_within(path: str, root: str) -> bool:
    """判断规范化 POSIX 路径 path 是否严格位于 root 目录内（或等于 root）。"""
    p = normalize_posix_path(path)
    r = normalize_posix_path(root)
    if not p or not r:
        return False
    if r == "/":
        return p.startswith("/")
    return p == r or p.startswith(r + "/")


def is_effectively_hardlinked(
    reclaimable_bytes: int,
    hardlinked_bytes: int,
    hardlink_checked: bool,
    min_reclaim_ratio: float = 0.05,
) -> bool:
    """
    判断文件组是否实质上被外部硬链接占用（删后基本不腾空间）。
    除了严格 0 字节可释放外，若 95% 以上体积均被外部硬链接占用（如仅剩 .nfo/.srt/sample 等边角文件），
    同样视为不可通过删种释放空间，防止边角小文件绕过硬链接保护。
    """
    if not hardlink_checked or hardlinked_bytes <= 0:
        return False
    if reclaimable_bytes <= 0:
        return True
    total = hardlinked_bytes + reclaimable_bytes
    return total > 0 and (reclaimable_bytes / total) < min_reclaim_ratio


def group_torrents(
    torrents: Sequence[TorrentRecord],
    config: EvictionConfig,
    protected_group_keys: Optional[Set[str]] = None,
    *,
    volume_scope: Optional[VolumeScope] = None,
    storage_checks: Optional[Dict[str, StorageCheckResult]] = None,
) -> Tuple[List[ContentGroup], int]:
    """
    将跨客户端种子按统一物理路径集合归组并计算硬门槛与价值评分。

    归组规则（Union-Find + 统一路径表 + 显式祖先链回溯）：
    1. 所有有效 content_path 与所有显式文件路径（含平铺多文件种子）统一注册到 path_owner，
       任意相同路径直接合并；
    2. 对每条已注册路径沿 posixpath.dirname 向上回溯父目录（严格停在 save_path 之上之前），
       若任一祖先目录也是其他种子的物理路径则合并——与排序无关，彻底免疫 '.'/'-'/空格 ASCII 排序问题；
    3. 同一剧集目录下的多个独立单集文件（如 ShowDir/E01.mp4 与 ShowDir/E02.mp4）互不为祖先，保持独立分组。
    """
    pinned_set = {normalize_posix_path(k) or str(k).strip() for k in (protected_group_keys or set()) if str(k).strip()}
    monitored_clients = {str(x).strip() for x in config.downloaders if str(x).strip()}

    live_torrents: List[TorrentRecord] = []
    ignored_missing = 0
    for t in torrents:
        if config.ignore_missing_data_torrents and t.is_missing_data:
            ignored_missing += 1
            continue
        live_torrents.append(t)

    n = len(live_torrents)
    if n == 0:
        return [], ignored_missing

    uf = _UnionFind(n)
    # 统一路径归属表：同时涵盖 content_path 与显式 files 完整路径
    path_owner: Dict[str, int] = {}
    indexed_entries: List[Tuple[str, str, int]] = []  # (path, save_path, torrent_idx)

    for idx, t in enumerate(live_torrents):
        sp = normalize_posix_path(t.save_path)
        ckey, is_valid = _effective_content_key(t)
        if is_valid:
            if ckey in path_owner:
                uf.union(idx, path_owner[ckey])
            else:
                path_owner[ckey] = idx
            indexed_entries.append((ckey, sp, idx))

        # 即使 content_path==save_path（平铺多文件种子），仍必须索引其全部 files 路径以保护同文件单种
        for full_f in _expand_torrent_file_paths(t):
            if full_f in path_owner:
                uf.union(idx, path_owner[full_f])
            else:
                path_owner[full_f] = idx
            indexed_entries.append((full_f, sp, idx))

    # 显式向上回溯祖先目录直至根目录（O(depth) / 条，顺序无关；因 save_path 本身绝不入 path_owner，
    # 即使某单集种子的 save_path 恰好落在另一整季包种子的 content_path 内部，也能安全命中并合并）
    for path_str, _sp, idx in indexed_entries:
        cur = posixpath.dirname(path_str)
        while cur and cur != "/":
            owner = path_owner.get(cur)
            if owner is not None:
                uf.union(idx, owner)
            nxt = posixpath.dirname(cur)
            if nxt == cur:
                break
            cur = nxt

    buckets: Dict[int, List[TorrentRecord]] = {}
    for idx, t in enumerate(live_torrents):
        root = uf.find(idx)
        buckets.setdefault(root, []).append(t)

    org_tags_lower = {tg.strip().lower() for tg in config.organized_tags if tg.strip()}
    prot_tags_lower = {tg.strip().lower() for tg in config.protect_tags if tg.strip()}

    groups: List[ContentGroup] = []
    for members in buckets.values():
        valid_keys = sorted(
            {_effective_content_key(m)[0] for m in members if _effective_content_key(m)[1]},
            key=lambda s: (len(s), s),
        )
        if valid_keys:
            group_key = valid_keys[0]
            display_name = posixpath.basename(group_key) or members[0].name
        else:
            group_key = _effective_content_key(members[0])[0]
            display_name = members[0].name

        # 物理体积估算：按非嵌套顶层路径去重汇总，与单条最大体积取较大值
        by_cp: Dict[str, int] = {}
        for m in members:
            mk = _effective_content_key(m)[0]
            by_cp[mk] = max(by_cp.get(mk, 0), max(0, int(m.size_bytes)))
        if len(by_cp) == 1:
            phys_bytes = next(iter(by_cp.values()))
        else:
            top_paths: List[str] = []
            for p in sorted(by_cp.keys(), key=len):
                if not any(p.startswith(tp + "/") for tp in top_paths):
                    top_paths.append(p)
            phys_bytes = max(sum(by_cp[p] for p in top_paths), max(by_cp.values()))

        sites = tuple(sorted({m.site_name for m in members if m.site_name}))
        clients = tuple(sorted({m.downloader_name for m in members if m.downloader_name}))

        all_done = all(
            (m.progress >= 0.9999)
            and (m.state.lower() not in ACTIVE_DOWNLOAD_STATES)
            and _effective_content_key(m)[1]
            for m in members
        )
        has_organized = any(
            tg.strip().lower() in org_tags_lower
            for m in members
            for tg in m.tags
        )
        has_protect_tag = any(
            tg.strip().lower() in prot_tags_lower
            for m in members
            for tg in m.tags
        )
        is_pinned = (group_key in pinned_set) or (display_name in pinned_set)
        has_unmonitored_client = bool(monitored_clients) and any(
            m.downloader_name not in monitored_clients for m in members
        )

        matched_rules = [match_site_rule(m.site_name, m.tracker_host, config.site_rules) for m in members]
        is_site_protected = any(r is not None and r.protected for r in matched_rules)

        all_dead_tracker = all(m.is_dead_tracker for m in members)
        any_uploading = any(m.state.lower() in ACTIVE_UPLOAD_STATES for m in members)

        min_seed_days = min(m.seeding_days for m in members)
        min_idle_days = min(m.idle_days for m in members)
        total_uploaded_bytes = sum(max(0, int(m.uploaded_bytes)) for m in members)
        max_ratio = max(m.ratio for m in members)
        positive_seeders = [m.seeder_count for m in members if m.seeder_count > 0]
        min_seeders = min(positive_seeders) if positive_seeders else 0

        grp = ContentGroup(
            group_key=group_key,
            display_name=display_name,
            torrents=members,
            phys_bytes=phys_bytes,
            reclaimable_bytes=phys_bytes,
            sites=sites,
            clients=clients,
            all_done=all_done,
            has_organized=has_organized,
            has_protect_tag=has_protect_tag,
            is_pinned=is_pinned,
            is_site_protected=is_site_protected,
            has_unmonitored_client=has_unmonitored_client,
            all_dead_tracker=all_dead_tracker,
            any_uploading=any_uploading,
            min_seed_days=min_seed_days,
            min_idle_days=min_idle_days,
            total_uploaded_bytes=total_uploaded_bytes,
            max_ratio=max_ratio,
            min_seeders=min_seeders,
        )
        _apply_storage_check(grp, config, volume_scope=volume_scope, storage_checks=storage_checks)
        _evaluate_single_group(grp, config)
        groups.append(grp)

    return groups, ignored_missing


def _apply_storage_check(
    grp: ContentGroup,
    config: EvictionConfig,
    *,
    volume_scope: Optional[VolumeScope],
    storage_checks: Optional[Dict[str, StorageCheckResult]],
) -> None:
    """将磁盘卷归属与硬链接核查结果绑定到文件组（若未传入本地 stat 结果则按路径前缀做保守校验）。"""
    chk = (storage_checks or {}).get(grp.group_key)
    if chk is not None:
        grp.volume_status = chk.volume_status
        grp.hardlink_checked = chk.hardlink_checked
        grp.hardlinked_bytes = max(0, int(chk.hardlinked_bytes))
        if chk.reclaimable_bytes is not None:
            grp.reclaimable_bytes = max(0, min(grp.phys_bytes, int(chk.reclaimable_bytes)))
        return

    # 无本地 stat 核查结果时的纯路径回退校验：
    # 只要显式配置了 monitor_path 或启用了 VolumeScope.enforced，必须确认全组成员路径均在目标根目录下。
    eff_root = ""
    enforced = False
    if volume_scope is not None and volume_scope.enforced:
        eff_root = normalize_posix_path(volume_scope.root_path)
        enforced = True
    elif normalize_posix_path(config.monitor_path):
        eff_root = normalize_posix_path(config.monitor_path)
        enforced = True

    if not enforced:
        grp.volume_status = "ok"
        return

    if not eff_root:
        grp.volume_status = "unknown_volume"
        return

    for m in grp.torrents:
        ckey, is_valid = _effective_content_key(m)
        target_p = ckey if is_valid else normalize_posix_path(m.save_path)
        if not target_p:
            grp.volume_status = "unknown_volume"
            return
        if not is_path_within(target_p, eff_root):
            grp.volume_status = "other_volume"
            return
    grp.volume_status = "ok"


def _has_protective_site_rules(config: EvictionConfig) -> bool:
    """判断用户是否配置了站点保护或更长做种天数规则。"""
    for r in config.site_rules:
        if r.protected:
            return True
        if r.min_seed_days is not None and r.min_seed_days > config.min_seed_days:
            return True
    return False


def _evaluate_single_group(grp: ContentGroup, config: EvictionConfig) -> None:
    """对单个物理文件组执行硬保护门槛判定与单位空间价值评分。"""
    # 1. 硬门槛校验（按保护优先级从高到低）
    if not grp.all_done:
        grp.eligible = False
        grp.block_reason = "下载或校验未完成"
        return
    if grp.has_unmonitored_client:
        grp.eligible = False
        grp.block_reason = "含未监控下载器的辅种"
        return
    if grp.volume_status == "other_volume":
        grp.eligible = False
        grp.block_reason = "不在监控磁盘内"
        return
    if grp.volume_status == "unknown_volume":
        grp.eligible = False
        grp.block_reason = "无法确认所在磁盘"
        return
    if grp.has_protect_tag:
        grp.eligible = False
        grp.block_reason = "带有保护标签"
        return
    if grp.is_pinned:
        grp.eligible = False
        grp.block_reason = "白名单永久保护"
        return
    if grp.is_site_protected:
        grp.eligible = False
        grp.block_reason = "所属站点受保护"
        return
    if config.require_organized_tag and not grp.has_organized:
        grp.eligible = False
        grp.block_reason = "缺少已整理标签"
        return
    if grp.any_uploading:
        grp.eligible = False
        grp.block_reason = "当前正在上传"
        return

    # 若配置了站点保护/更严做种天数，而某个成员 tracker 域名暂未解析到，保守保护防止宕机期间绕过站点规则
    if _has_protective_site_rules(config) and any(not m.tracker_host and not m.is_dead_tracker for m in grp.torrents):
        grp.eligible = False
        grp.block_reason = "站点未识别，已保守跳过"
        return

    # 硬链接保护：本地存在外部硬链接且删后预计几乎不腾空间时，跳过不删以免白删保种却不腾空间
    if config.skip_hardlinked_groups and is_effectively_hardlinked(
        grp.reclaimable_bytes, grp.hardlinked_bytes, grp.hardlink_checked
    ):
        grp.eligible = False
        grp.block_reason = "本地硬链接占用，删后不释放空间"
        return

    # Tier 0：全组死种（Tracker 明确已删除/注销）且已通过入库、上传、卷归属与人工保护检查
    if grp.all_dead_tracker and config.evict_dead_trackers:
        grp.eligible = True
        grp.block_reason = ""
        grp.score = -1.0
        return

    # 2. 逐成员 H&R / 最小做种期校验（任一成员不满足即全组保护）
    for m in grp.torrents:
        rule = match_site_rule(m.site_name, m.tracker_host, config.site_rules)
        req_days = rule.min_seed_days if (rule is not None and rule.min_seed_days is not None) else config.min_seed_days
        if m.seeding_days < req_days:
            grp.eligible = False
            grp.block_reason = f"做种未满 {req_days:g} 天"
            return

    # 3. 最小闲置期保护
    if grp.min_idle_days < config.min_idle_days:
        grp.eligible = False
        grp.block_reason = f"近期活跃（闲置未满 {config.min_idle_days:g} 天）"
        return

    # 4. 通过全部硬门槛，计算单位空间保留价值分（分数越低越优先淘汰）
    grp.eligible = True
    grp.block_reason = ""

    site_weight_sum = 0.0
    site_host_sample: Dict[str, str] = {}
    for m in grp.torrents:
        if m.site_name not in site_host_sample or (not site_host_sample[m.site_name] and m.tracker_host):
            site_host_sample[m.site_name] = m.tracker_host
    for sname, shost in site_host_sample.items():
        rule = match_site_rule(sname, shost, config.site_rules)
        site_weight_sum += rule.weight if rule is not None else 1.0

    # 用预计可释放空间（剔除外部硬链接占用）计算性价比分母，避免优先删除删完不腾空间的硬链接组
    effective_gb = max(grp.reclaim_gb if grp.hardlink_checked else grp.phys_gb, 0.5)
    phys_gb = max(grp.phys_gb, 0.5)
    activity_bonus = 2.0 / (1.0 + (max(0.0, grp.min_idle_days) / 5.0))
    upload_bonus = min(1.5, (grp.total_uploaded_gb / max(phys_gb, 1.0)) * 0.5)
    scarce_bonus = 0.8 if (0 < grp.min_seeders <= 3) else (0.3 if (3 < grp.min_seeders <= 6) else 0.0)

    exp = max(0.3, min(1.5, float(config.size_exponent)))
    grp.score = (site_weight_sum + activity_bonus + upload_bonus + scarce_bonus) / (effective_gb ** exp)


def plan_eviction(
    torrents: Sequence[TorrentRecord],
    config: EvictionConfig,
    *,
    current_free_gb: Optional[float],
    disk_total_gb: Optional[float] = None,
    disk_source: str = "",
    protected_group_keys: Optional[Set[str]] = None,
    volume_scope: Optional[VolumeScope] = None,
    storage_checks: Optional[Dict[str, StorageCheckResult]] = None,
) -> EvictionPlan:
    """生成完整的双水位线淘汰规划（纯函数，无副作用）。"""
    groups, ignored_missing = group_torrents(
        torrents,
        config,
        protected_group_keys=protected_group_keys,
        volume_scope=volume_scope,
        storage_checks=storage_checks,
    )

    eligible: List[ContentGroup] = []
    blocked_counts: Dict[str, int] = {}
    site_stats_map: Dict[str, Dict[str, Any]] = {}

    for g in groups:
        if g.eligible:
            eligible.append(g)
            member_hosts: Dict[str, str] = {}
            for m in g.torrents:
                if m.site_name and (m.site_name not in member_hosts or (not member_hosts[m.site_name] and m.tracker_host)):
                    member_hosts[m.site_name] = m.tracker_host
            for s in g.sites:
                entry = site_stats_map.setdefault(s, {"site": s, "host": "", "groups": 0, "size_gb": 0.0})
                if not entry["host"] and member_hosts.get(s):
                    entry["host"] = member_hosts[s]
                entry["groups"] += 1
                entry["size_gb"] += g.reclaim_gb
        else:
            key = g.block_reason or "其他保护"
            blocked_counts[key] = blocked_counts.get(key, 0) + 1

    eligible.sort(key=lambda g: (g.score, -g.reclaimable_bytes, -g.phys_bytes, g.group_key))

    site_reclaim_stats = []
    for entry in sorted(site_stats_map.values(), key=lambda x: -x["size_gb"]):
        rule = match_site_rule(entry["site"], entry.get("host") or "", config.site_rules)
        rule_desc = "默认"
        if rule is not None:
            parts = []
            if rule.protected:
                parts.append("保护")
            if rule.min_seed_days is not None:
                parts.append(f"≥{rule.min_seed_days:g}天")
            if abs(rule.weight - 1.0) > 1e-6:
                parts.append(f"权重×{rule.weight:g}")
            if parts:
                rule_desc = " / ".join(parts)
        site_reclaim_stats.append(
            {
                "site": entry["site"],
                "groups": entry["groups"],
                "size_gb": round(entry["size_gb"], 2),
                "rule": rule_desc,
            }
        )

    if current_free_gb is None:
        return EvictionPlan(
            current_free_gb=None,
            disk_total_gb=disk_total_gb,
            disk_source=disk_source,
            triggered=False,
            need_free_gb=0.0,
            total_torrents=len(torrents),
            ignored_missing_count=ignored_missing,
            total_groups=len(groups),
            eligible_groups=eligible,
            selected_groups=[],
            blocked_counts=blocked_counts,
            site_reclaim_stats=site_reclaim_stats,
            planned_free_gb=0.0,
            reason=f"无法读取磁盘剩余空间（{disk_source or '未获取到有效挂载/API'}），已暂停自动清理",
        )

    trigger_gb = max(0.0, float(config.trigger_free_gb))
    target_gb = max(trigger_gb, float(config.target_free_gb))
    triggered = current_free_gb < trigger_gb
    need_free_gb = max(0.0, target_gb - current_free_gb) if triggered else 0.0

    selected: List[ContentGroup] = []
    planned_gb = 0.0
    planned_removed_gb = 0.0
    # 熔断上限：<= 0 时视为 0 允许（绝不误当无限放开）
    max_gb = max(0.0, float(config.max_evict_gb_per_run))
    max_groups = max(0, int(config.max_evict_groups_per_run))

    if triggered and need_free_gb > 0 and max_gb > 0 and max_groups > 0:
        for g in eligible:
            if planned_gb >= need_free_gb:
                break
            if len(selected) >= max_groups:
                break
            g_reclaim = g.reclaim_gb
            g_phys = g.phys_gb
            # 空间触发的自动清理只选择确实能释放空间的资源，避免 0 释放或仅剩边角文件的硬链接项占用名额
            if g.hardlink_checked and (
                g.reclaimable_bytes <= 0
                or is_effectively_hardlinked(g.reclaimable_bytes, g.hardlinked_bytes, g.hardlink_checked)
            ):
                continue
            if (planned_removed_gb + g_phys) > max_gb:
                continue
            selected.append(g)
            planned_gb += g_reclaim
            planned_removed_gb += g_phys

    if not triggered:
        reason = f"当前剩余空间 {current_free_gb:.1f} GiB，高于 {trigger_gb:.0f} GiB，暂无需清理"
    elif not selected:
        reason = "剩余空间已低于阈值，但暂时没有符合条件的可清理资源"
    else:
        reason = f"剩余空间低于 {trigger_gb:.0f} GiB，建议清理 {len(selected)} 项（预计腾出约 {planned_gb:.1f} GiB）"

    return EvictionPlan(
        current_free_gb=round(current_free_gb, 2),
        disk_total_gb=round(disk_total_gb, 2) if disk_total_gb is not None else None,
        disk_source=disk_source,
        triggered=triggered,
        need_free_gb=round(need_free_gb, 2),
        total_torrents=len(torrents),
        ignored_missing_count=ignored_missing,
        total_groups=len(groups),
        eligible_groups=eligible,
        selected_groups=selected,
        blocked_counts=blocked_counts,
        site_reclaim_stats=site_reclaim_stats,
        planned_free_gb=round(planned_gb, 2),
        planned_removed_gb=round(planned_removed_gb, 2),
        reason=reason,
    )
