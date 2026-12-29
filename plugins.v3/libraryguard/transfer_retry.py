"""整理失败自动重试判定模块（存储无关，兼容本地/SMB/各类网盘）。

只对文件转移阶段的临时性失败（如网盘上传/网络抖动/限流/临时IO错误）执行受控重试，
严格跳过画质降级拦截、覆写拒绝、媒体识别失败、插件主动拦截、权限/磁盘空间不足、
附加花絮文件、已在排队/人工复核任务以及已被更新版本覆盖的过期失败记录。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, tzinfo
import os
import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

DEFAULT_RETRY_LOOKBACK_HOURS = 72
DEFAULT_RETRY_SETTLE_SECONDS = 180
DEFAULT_RETRY_COOLDOWN_MINUTES = 30
DEFAULT_RETRY_MAX_ATTEMPTS = 3
DEFAULT_RETRY_MAX_PER_RUN = 5
DEFAULT_MAX_CONSECUTIVE_SUBMIT_FAILURES = 2

# 限流/风控退避档位（分钟）：首次遵循 1 小时（与主流网盘风控冷却一致），连续复发逐级拉大至 2h / 3h
DEFAULT_RATE_LIMIT_BACKOFF_MINUTES: Tuple[int, ...] = (60, 120, 180)
# 宿主存储冷却结束后的安全缓冲（秒），避免踩点撞上尚未解封的边界
DEFAULT_RATE_LIMIT_BUFFER_SECONDS = 120
# 冷却结束后进入试探期（秒），试探期内每轮每个受限存储最多试探 1 条，直至出现真实成功入库或期满恢复
DEFAULT_POST_COOLDOWN_PROBE_WINDOW_SECONDS = 3600
DEFAULT_RATE_LIMIT_PROBE_CAP = 1
DEFAULT_STORAGE_BACKOFF_TTL_HOURS = 12
# 普通临时失败按重试次数递增间隔（1x -> 2x -> 4x，如 30m -> 60m -> 120m）
DEFAULT_ITEM_COOLDOWN_MAX_MULTIPLIER = 4

# 明确不可重试的失败阶段（非文件传输阶段）
_NON_RETRYABLE_STAGES: frozenset[str] = frozenset(
    {
        "overwrite",
        "recognize",
        "recognition",
        "plan",
        "planning",
        "media",
        "intercept",
        "guard",
        "permission",
        "config",
        "conflict",
        "manual_review",
        "metadata",
        "source_access",
        "destination_access",
        "downloader_cleanup",
        "execution",
    }
)

# 允许进入进一步研判的失败阶段（空字符串兼容旧版宿主无 failure_stage 字段）
# 注意：宿主 classify_transfer_failure 将 "transfer" 作为兜底默认阶段，因此仍必须结合正向临时错误特征二次确认
_RETRYABLE_STAGES: frozenset[str] = frozenset({"transfer", ""})

# 正在排队/执行/结算/待人工复核的持久任务 execution_state：命中则绝不重复提交
ACTIVE_PENDING_STATES: frozenset[str] = frozenset(
    {
        "not_started",
        "pending",
        "queued",
        "running",
        "processing",
        "settling",
        "retry_wait",
        "manual_review",
    }
)

# 旧版宿主无 execution_state 仅使用 TransferPending.state 时的活跃态集合（排除 failed/completed/discarded/cancelled）
LEGACY_ACTIVE_PENDING_STATES: frozenset[str] = ACTIVE_PENDING_STATES | frozenset(
    {
        "accepted",
        "provider_pending",
        "planned",
    }
)

# 明确属于永久错误、人为策略拦截、插件拦截或高风险状态的报错关键词（命中即永不自动重试）
_PERMANENT_ERROR_RE = re.compile(
    r"(?:"
    r"拒绝画质降级|媒体库守护|拦截|覆写|覆盖|目标文件已存在|文件已存在|already\s+exists|"
    r"未识别|识别失败|媒体信息.*失败|未匹配到媒体|刮削失败|"
    r"不存在|找不到|no\s+such\s+file|file\s+not\s+found|filenotfounderror|path\s+not\s+found|"
    r"权限不足|无权限|permission\s+denied|access\s+denied|operation\s+not\s+permitted|read-only|只读|"
    r"磁盘空间不足|空间不足|容量不足|配额不足|no\s+space\s+left|disk\s+full|quota\s+exceeded|"
    r"人工复核|manual_review|unsupported|不支持|格式错误|无效参数|文件损坏|corrupt|invalid\s+argument|"
    r"同路径|错季|超集|非正片|附加文件|"
    r"但\s*TMDB\s*仅有|超出\s*TMDB\s*第.*总集数|准备归入第\s*\d+\s*季|与目标第\s*\d+\s*季.*不符|原识别为\s*E\d+"
    r")",
    re.IGNORECASE,
)

# 正向临时传输错误特征（无论 failure_stage 是否为 "transfer"，均需命中正向证据，遵循宁漏勿错）
_TRANSIENT_ERROR_RE = re.compile(
    r"(?:"
    r"多次失败|稍后重试|请重试|请稍后再试|临时(?:故障|错误|失败|异常|不可用)|"
    r"上传.*失败|复制.*失败|移动.*失败|传输.*失败|转移.*失败|硬链接.*失败|软链接.*失败|请求.*失败|"
    r"超时|timeout|timed\s*out|连接.*失败|connection|reset\s+by\s+peer|broken\s+pipe|socket|"
    r"网络|network|ssl|eof|remote\s+disconnected|ioerror|"
    r"\b(?:429|500|502|503|504)\b|限流|频繁|rate\s*limit|too\s+many\s+requests|temporarily\s+unavailable|"
    r"busy|locked|try\s+again"
    r")",
    re.IGNORECASE,
)

# 明确命中限流/风控冷却特征的报错关键词（存储无关，避免媒体文件名中的 429 / Throttle 误命中）
_RATE_LIMIT_ERROR_RE = re.compile(
    r"(?:"
    r"(?:http[/\s\d.]*|status(?:\s*code)?[\s:=]*|code[\s:=]*|错误[\s:：]*|状态码[\s:：]*|限流[\s(（]*)429\b|"
    r"\b429\s*(?:too\s+many|client\s+error)|"
    r"too\s+many\s+requests|rate\s*limit(?:ed|ing)?|"
    r"throttl(?:ed|ing)|(?:api|rate|request)\s+throttle|"
    r"风控|已达到当前访问上限|访问上限|触发限流|接口限流|限流|"
    r"请求(?:过于)?频繁|操作(?:过于)?频繁|访问(?:过于)?频繁|冷却中|"
    r"验证码|captcha|temporarily\s+blocked"
    r")",
    re.IGNORECASE,
)

# 明显的非正片附加/样例/菜单文件（不自动重试）
_EXTRA_OR_SAMPLE_PATH_RE = re.compile(
    r"(?:^|[/\\])(?:SPs|Extras|Featurettes|Bonus|Menus?|Trailers?|Samples?|Scans|CDs|BDMV|CERTIFICATE)(?:[/\\]|$)"
    r"|(?:^|[/\\._\-\[\(])(?:Sample|Trailer|NCOP|NCED|Creditless)(?:[/\\._\-\]\)\d]|$)",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class RetryEligibility:
    """单条失败整理记录的重试判定结果。"""

    eligible: bool
    reason_code: str
    reason: str
    history_id: int
    src: str
    src_storage: str
    dest_storage: str
    title: str
    seasons: str
    episodes: str
    ledger_key: str
    rate_limited: bool = False


def is_rate_limit_error(text: Any) -> bool:
    """判断错误文本是否包含限流或风控特征。"""
    raw = str(text or "").strip()
    return bool(raw and _RATE_LIMIT_ERROR_RE.search(raw))


def storage_backoff_key(dest_storage: Any) -> str:
    """归一化目标存储键，用于按存储独立跟踪限流/风控冷却。"""
    val = str(dest_storage or "").strip().lower()
    return val if val else "default"


def resolve_storage_backoff_key(
    dest_storage: Any,
    storage_aliases: Optional[Dict[str, str]] = None,
) -> str:
    """结合别名映射（如类型别名 -> 精确实例 ID）解析规范存储键。"""
    key = storage_backoff_key(dest_storage)
    if storage_aliases:
        mapped = storage_aliases.get(key)
        if mapped:
            return storage_backoff_key(mapped)
    return key


def compute_item_cooldown_seconds(cooldown_minutes: int, attempts: int) -> int:
    """计算单条记录按重试次数递增的冷却秒数（1x -> 2x -> 4x）；cooldown_minutes<=0 时返回 0。"""
    base_min = max(0, int(cooldown_minutes))
    att = max(0, int(attempts))
    if base_min <= 0 or att <= 0:
        return 0
    mult = min(DEFAULT_ITEM_COOLDOWN_MAX_MULTIPLIER, 2 ** max(0, att - 1))
    return base_min * 60 * mult


def prune_storage_backoff(
    backoff_map: Optional[Dict[str, Dict[str, Any]]],
    *,
    now_ts: float,
    ttl_hours: int = DEFAULT_STORAGE_BACKOFF_TTL_HOURS,
) -> Dict[str, Dict[str, Any]]:
    """清理过期的存储限流退避状态，保持持久化字典精简。"""
    ttl_sec = max(1, int(ttl_hours)) * 3600
    cleaned: Dict[str, Dict[str, Any]] = {}
    for k, v in (backoff_map or {}).items():
        if not isinstance(v, dict):
            continue
        last_hit = float(v.get("last_hit_ts") or 0.0)
        next_allowed = float(v.get("next_allowed_ts") or 0.0)
        probe_until = float(v.get("probe_until_ts") or 0.0)
        anchor = max(last_hit, next_allowed, probe_until)
        if anchor > 0 and now_ts <= anchor + ttl_sec:
            cleaned[storage_backoff_key(k)] = dict(v)
    return cleaned


def extract_row_rate_limit_signal(
    row: Dict[str, Any],
    *,
    now_ts: float,
    host_tz: Optional[tzinfo] = None,
    ttl_hours: int = DEFAULT_STORAGE_BACKOFF_TTL_HOURS,
) -> Optional[Tuple[float, str, str, str]]:
    """
    从单条失败整理记录中提取有效的限流/风控信号。
    严格要求：存在明确目标存储、处于允许重试的失败阶段、不含永久错误、含可解析时间且在 TTL 内。
    返回 (clamped_event_ts, dest_storage, signal_key, reason) 或 None。
    """
    dest_storage = str(row.get("dest_storage") or "").strip()
    if not dest_storage:
        return None
    stage = str(row.get("failure_stage") or "").strip().lower()
    if stage in _NON_RETRYABLE_STAGES or (stage and stage not in _RETRYABLE_STAGES):
        return None
    combined = " | ".join(
        part
        for part in (str(row.get("errmsg") or "").strip(), str(row.get("detail_error") or "").strip())
        if part
    )
    if not combined or _PERMANENT_ERROR_RE.search(combined) or not is_rate_limit_error(combined):
        return None
    row_ts = parse_history_timestamp(row.get("date"), tz=host_tz)
    if row_ts is None:
        return None
    eff_ts = min(row_ts, float(now_ts))
    if (float(now_ts) - eff_ts) > max(1, int(ttl_hours)) * 3600:
        return None
    hid = _safe_int_id(row.get("id"))
    sig_key = f"hist:{hid}:{row.get('date')}"
    return eff_ts, dest_storage, sig_key, combined[:140]


def canonicalize_storage_backoff(
    backoff_map: Optional[Dict[str, Dict[str, Any]]],
    storage_aliases: Optional[Dict[str, str]] = None,
) -> Dict[str, Dict[str, Any]]:
    """将退避字典中的存储别名键统一合并为规范实例 ID，避免同一存储并存多条记录。"""
    merged: Dict[str, Dict[str, Any]] = {}
    for raw_k, raw_v in (backoff_map or {}).items():
        if not isinstance(raw_v, dict):
            continue
        ckey = resolve_storage_backoff_key(raw_k, storage_aliases)
        entry = dict(raw_v)
        prev = merged.get(ckey)
        if prev is None:
            merged[ckey] = entry
            continue
        newer = entry if float(entry.get("last_hit_ts") or 0.0) >= float(prev.get("last_hit_ts") or 0.0) else prev
        combined = dict(newer)
        combined["level"] = max(int(prev.get("level") or 1), int(entry.get("level") or 1))
        combined["next_allowed_ts"] = max(
            float(prev.get("next_allowed_ts") or 0.0), float(entry.get("next_allowed_ts") or 0.0)
        )
        combined["probe_until_ts"] = max(
            float(prev.get("probe_until_ts") or 0.0), float(entry.get("probe_until_ts") or 0.0)
        )
        combined["host_limit_until"] = max(
            float(prev.get("host_limit_until") or 0.0), float(entry.get("host_limit_until") or 0.0)
        )
        combined["host_live"] = bool(prev.get("host_live")) or bool(entry.get("host_live"))
        combined["last_hit_ts"] = max(
            float(prev.get("last_hit_ts") or 0.0), float(entry.get("last_hit_ts") or 0.0)
        )
        merged[ckey] = combined
    return merged


def reconcile_host_cooldowns(
    backoff_map: Dict[str, Dict[str, Any]],
    active_host_keys: Set[str],
    *,
    probed_ok: bool,
) -> None:
    """当宿主存储模块探测成功时，清除已不在宿主实时冷却中的陈旧 host_limit_until / host_live 标记。"""
    if not probed_ok:
        return
    for k, entry in list(backoff_map.items()):
        if not isinstance(entry, dict):
            continue
        if k not in active_host_keys:
            if float(entry.get("host_limit_until") or 0.0) > 0.0 or bool(entry.get("host_live")):
                updated = dict(entry)
                updated["host_limit_until"] = 0.0
                updated["host_live"] = False
                backoff_map[k] = updated


def record_storage_rate_limit(
    backoff_map: Dict[str, Dict[str, Any]],
    dest_storage: Any,
    *,
    now_ts: float,
    event_ts: Optional[float] = None,
    signal_key: str = "",
    host_limit_until: float = 0.0,
    host_live: bool = False,
    reason: str = "",
    source: str = "error_text",
    display_name: str = "",
) -> Dict[str, Any]:
    """
    记录或升级指定存储的限流/风控退避窗口。
    - 同一 signal_key 或同一宿主冷却窗口内重复扫描保持幂等，不重复升级档位。
    - 首次触发遵循 1 小时（宿主有精确 _limit_until 时直接对齐宿主解封时间 + 安全缓冲），
      连续复发按 1h -> 2h -> 3h 逐级拉大间隔。
    """
    key = storage_backoff_key(dest_storage)
    eff_event_ts = min(float(event_ts), float(now_ts)) if event_ts is not None else float(now_ts)
    prev = backoff_map.get(key) if isinstance(backoff_map.get(key), dict) else None
    host_until = float(host_limit_until or 0.0)
    is_host_live = bool(host_live) or (host_until > now_ts)
    host_target = (host_until + DEFAULT_RATE_LIMIT_BUFFER_SECONDS) if host_until > now_ts else 0.0
    label = str(display_name or (prev or {}).get("display_name") or dest_storage or key).strip()

    if prev is not None:
        prev_sig = str(prev.get("last_signal_key") or "")
        prev_next = float(prev.get("next_allowed_ts") or 0.0)
        prev_host_until = float(prev.get("host_limit_until") or 0.0)
        same_signal = bool(signal_key and signal_key != "host:active" and prev_sig == signal_key)
        same_host_window = (
            source == "host_cooldown"
            and is_host_live
            and prev_next > now_ts
            and (host_until <= 0.0 or host_until <= max(prev_host_until, prev_next) + 60.0)
        )
        if same_signal or same_host_window:
            updated = dict(prev)
            if host_target > prev_next:
                updated["next_allowed_ts"] = host_target
                updated["probe_until_ts"] = max(
                    float(updated.get("probe_until_ts") or 0.0),
                    host_target + DEFAULT_POST_COOLDOWN_PROBE_WINDOW_SECONDS,
                )
            if host_until > prev_host_until:
                updated["host_limit_until"] = host_until
            if is_host_live:
                updated["host_live"] = True
            if label:
                updated["display_name"] = label
            backoff_map[key] = updated
            return updated

    prev_level = int((prev or {}).get("level") or 0)
    prev_hit = float((prev or {}).get("last_hit_ts") or 0.0)
    prev_next = float((prev or {}).get("next_allowed_ts") or 0.0)
    ttl_sec = DEFAULT_STORAGE_BACKOFF_TTL_HOURS * 3600

    if prev is None or (eff_event_ts - prev_hit) > ttl_sec:
        level = 1
    elif source == "submit_error":
        level = min(len(DEFAULT_RATE_LIMIT_BACKOFF_MINUTES), max(1, prev_level + 1))
    elif eff_event_ts >= prev_next - 60.0 or (source == "host_cooldown" and host_until > prev_next + 60.0):
        # 上一轮冷却已接近或结束又再次触发，或宿主刷新了新的冷却截止时间 -> 升级退避档位
        level = min(len(DEFAULT_RATE_LIMIT_BACKOFF_MINUTES), max(1, prev_level + 1))
    else:
        level = max(1, prev_level)

    cooldown_min = DEFAULT_RATE_LIMIT_BACKOFF_MINUTES[min(level - 1, len(DEFAULT_RATE_LIMIT_BACKOFF_MINUTES) - 1)]
    if level == 1 and host_target > now_ts:
        next_allowed = max(prev_next, host_target)
    else:
        next_allowed = max(prev_next, eff_event_ts + cooldown_min * 60.0, host_target)

    probe_until = max(
        float((prev or {}).get("probe_until_ts") or 0.0),
        next_allowed + DEFAULT_POST_COOLDOWN_PROBE_WINDOW_SECONDS,
    )
    entry = {
        "level": level,
        "next_allowed_ts": next_allowed,
        "probe_until_ts": probe_until,
        "host_limit_until": max(float((prev or {}).get("host_limit_until") or 0.0), host_until),
        "host_live": is_host_live,
        "last_hit_ts": max(prev_hit, eff_event_ts),
        "last_signal_key": str(signal_key or (prev or {}).get("last_signal_key") or ""),
        "source": str(source or "error_text"),
        "reason": str(reason or (prev or {}).get("reason") or "触发限流/风控")[:160],
        "display_name": label,
    }
    backoff_map[key] = entry
    return entry


def clear_storage_rate_limit(
    backoff_map: Dict[str, Dict[str, Any]],
    dest_storage: Any,
    *,
    storage_aliases: Optional[Dict[str, str]] = None,
) -> bool:
    """清除指定存储的限流/风控退避状态。"""
    key = resolve_storage_backoff_key(dest_storage, storage_aliases)
    return backoff_map.pop(key, None) is not None


def get_storage_backoff_state(
    backoff_map: Optional[Dict[str, Dict[str, Any]]],
    dest_storage: Any,
    *,
    now_ts: float,
    storage_aliases: Optional[Dict[str, str]] = None,
) -> Tuple[bool, bool, bool, float, int, str]:
    """
    查询目标存储当前的限流/风控退避状态。
    返回 (in_cooldown, in_probe_mode, host_live_cooldown, remaining_sec, level, reason)。
    """
    if not backoff_map:
        return False, False, False, 0.0, 0, ""
    key = resolve_storage_backoff_key(dest_storage, storage_aliases)
    entry = backoff_map.get(key)
    if not isinstance(entry, dict):
        return False, False, False, 0.0, 0, ""
    next_allowed = float(entry.get("next_allowed_ts") or 0.0)
    probe_until = float(entry.get("probe_until_ts") or 0.0)
    host_until = float(entry.get("host_limit_until") or 0.0)
    level = int(entry.get("level") or 1)
    reason = str(entry.get("reason") or "").strip()
    host_live = (host_until > now_ts) or (bool(entry.get("host_live")) and next_allowed > now_ts)
    if next_allowed > now_ts:
        return True, False, host_live, (next_allowed - now_ts), level, reason
    if probe_until > now_ts:
        return False, True, host_live, 0.0, level, reason
    return False, False, host_live, 0.0, 0, ""


def active_backoff_summary(
    backoff_map: Optional[Dict[str, Dict[str, Any]]],
    *,
    now_ts: float,
) -> List[Dict[str, Any]]:
    """汇总当前仍处于限流/风控冷却期的存储列表，供详情页告警与状态汇报使用。"""
    items: List[Dict[str, Any]] = []
    for k, v in (backoff_map or {}).items():
        if not isinstance(v, dict):
            continue
        next_allowed = float(v.get("next_allowed_ts") or 0.0)
        if next_allowed <= now_ts:
            continue
        remain_sec = next_allowed - now_ts
        items.append(
            {
                "storage": str(k),
                "display_name": str(v.get("display_name") or k),
                "remaining_minutes": max(1, int(remain_sec // 60) + 1),
                "level": int(v.get("level") or 1),
                "host_live": (float(v.get("host_limit_until") or 0.0) > now_ts) or bool(v.get("host_live")),
                "next_allowed_ts": next_allowed,
                "reason": str(v.get("reason") or ""),
            }
        )
    items.sort(key=lambda x: x["next_allowed_ts"], reverse=True)
    return items


def _safe_int_id(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def normalize_storage_name(storage: Any) -> str:
    """规范化存储名称；空值默认视为 local。"""
    val = str(storage or "").strip()
    return val if val else "local"


def is_local_storage(storage: Any) -> bool:
    """判断存储是否为本容器可直接用 os.path 校验的本地存储。"""
    return normalize_storage_name(storage).lower() == "local"


def make_retry_ledger_key(history_id: Any, src_storage: Any, src: Any) -> str:
    """生成稳定的重试计数键（优先绑定历史 ID，缺失时回退到存储+源路径）。"""
    hid = _safe_int_id(history_id)
    if hid > 0:
        return f"id:{hid}"
    return f"src:{normalize_storage_name(src_storage).lower()}:{str(src or '').strip()}"


def make_src_fingerprint(src_storage: Any, src: Any) -> str:
    """生成 (存储, 源路径) 归一化指纹。"""
    return f"{normalize_storage_name(src_storage).lower()}::{str(src or '').strip()}"


def parse_history_timestamp(date_str: Any, tz: Optional[tzinfo] = None) -> Optional[float]:
    """解析 MoviePilot 整理历史时间字符串为时间戳；保留 ISO 时区偏移，无时区字符串按 tz（或本机时区）解释。"""
    raw = str(date_str or "").strip()
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None and tz is not None:
            dt = dt.replace(tzinfo=tz)
        return dt.timestamp()
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M", "%Y/%m/%d %H:%M:%S"):
        try:
            dt = datetime.strptime(raw[:19], fmt)
            if tz is not None:
                dt = dt.replace(tzinfo=tz)
            return dt.timestamp()
        except ValueError:
            continue
    return None


def parse_history_season_number(seasons: Any) -> Optional[int]:
    """将单个季号文本（如 S01）解析为整数；多季范围或非法值返回 None。"""
    raw = str(seasons or "").strip().upper()
    if not raw or "-" in raw:
        return None
    m = re.fullmatch(r"S?(\d{1,3})", raw)
    if not m:
        return None
    return int(m.group(1))


def parse_history_episode_detail(episodes: Any) -> Optional[str]:
    """将整理历史集号（如 E08 或 E01-E03）解析为 EpisodeFormat.detail 字符串。"""
    raw = str(episodes or "").strip().upper()
    if not raw:
        return None
    if "-" not in raw:
        m = re.fullmatch(r"E?(\d{1,4})", raw)
        return str(int(m.group(1))) if m else None
    parts = raw.split("-")
    if len(parts) != 2:
        return None
    m1 = re.fullmatch(r"E?(\d{1,4})", parts[0].strip())
    m2 = re.fullmatch(r"E?(\d{1,4})", parts[1].strip())
    if not m1 or not m2:
        return None
    start_ep, end_ep = int(m1.group(1)), int(m2.group(1))
    if end_ep < start_ep or (end_ep - start_ep) > 200:
        return None
    return ",".join(str(e) for e in range(start_ep, end_ep + 1))


def make_media_episode_keys(row: Dict[str, Any]) -> List[Tuple[str, str, str, str, str]]:
    """
    构造媒体归属键列表，用于判断电影或电视剧分集是否已被更新的成功版本替代。
    - 仅支持电影与电视剧；音乐等分轨类型返回空列表（按同源路径精确去重，避免同专辑其他曲目误判替代）。
    - 电视剧展开集数范围并归一化补零（如 E1 / E01-E02 -> E01, E02）。
    """
    mtype = str(row.get("type") or "").strip()
    if mtype not in ("电影", "电视剧"):
        return []
    media_id = str(row.get("media_id") or row.get("tmdb_id") or "").strip()
    if not media_id:
        return []
    media_source = str(row.get("media_source") or "themoviedb").strip().lower() or "themoviedb"
    if mtype == "电影":
        return [(media_source, media_id, "电影", "", "")]

    raw_seasons = str(row.get("seasons") or "").strip().upper()
    raw_episodes = str(row.get("episodes") or "").strip().upper()
    if not raw_seasons or not raw_episodes:
        return []
    season_num = parse_history_season_number(raw_seasons)
    norm_season = f"S{season_num:02d}" if season_num is not None else raw_seasons

    detail = parse_history_episode_detail(raw_episodes)
    if detail:
        eps = [f"E{int(tok):02d}" for tok in detail.split(",") if tok.isdigit()]
        if eps:
            return [(media_source, media_id, "电视剧", norm_season, ep) for ep in eps]
    return [(media_source, media_id, "电视剧", norm_season, raw_episodes)]


def make_media_episode_key(row: Dict[str, Any]) -> Optional[Tuple[str, str, str, str, str]]:
    """返回首个媒体归属键（单集/电影兼容入口）。"""
    keys = make_media_episode_keys(row)
    return keys[0] if keys else None


def build_success_index(
    success_rows: Iterable[Dict[str, Any]],
    *,
    host_tz: Optional[tzinfo] = None,
) -> Tuple[Set[str], Dict[Tuple[str, str, str, str, str], Tuple[int, float]]]:
    """
    构建成功入库记录索引：
      - success_src_fps: 已成功转移过的 (src_storage, src) 指纹集合
      - latest_media_ep: 每个 (media_source, media_id, type, season, episode) 的最新成功 (id, timestamp)
    """
    success_src_fps: Set[str] = set()
    latest_media_ep: Dict[Tuple[str, str, str, str, str], Tuple[int, float]] = {}
    for row in success_rows:
        if not row.get("status"):
            continue
        src = str(row.get("src") or "").strip()
        if src:
            success_src_fps.add(make_src_fingerprint(row.get("src_storage"), src))
        ep_keys = make_media_episode_keys(row)
        if not ep_keys:
            continue
        rid = _safe_int_id(row.get("id"))
        ts = parse_history_timestamp(row.get("date"), tz=host_tz) or 0.0
        for ep_key in ep_keys:
            prev = latest_media_ep.get(ep_key)
            if prev is None or (ts, rid) > (prev[1], prev[0]):
                latest_media_ep[ep_key] = (rid, ts)
    return success_src_fps, latest_media_ep


def classify_failed_transfer_for_retry(
    row: Dict[str, Any],
    *,
    now_ts: float,
    success_src_fps: Set[str],
    latest_media_ep: Dict[Tuple[str, str, str, str, str], Tuple[int, float]],
    active_pending_task_ids: Set[str],
    retry_ledger: Dict[str, Dict[str, Any]],
    active_pending_src_fps: Optional[Set[str]] = None,
    intercepted_src_fps: Optional[Set[str]] = None,
    storage_backoff: Optional[Dict[str, Dict[str, Any]]] = None,
    storage_aliases: Optional[Dict[str, str]] = None,
    latest_success_by_storage: Optional[Dict[str, float]] = None,
    allow_rate_limit_probe: bool = False,
    host_tz: Optional[tzinfo] = None,
    lookback_hours: int = DEFAULT_RETRY_LOOKBACK_HOURS,
    settle_seconds: int = DEFAULT_RETRY_SETTLE_SECONDS,
    cooldown_minutes: int = DEFAULT_RETRY_COOLDOWN_MINUTES,
    max_attempts: int = DEFAULT_RETRY_MAX_ATTEMPTS,
    local_exists_fn: Optional[Callable[[str], bool]] = None,
) -> RetryEligibility:
    """判定单条失败整理记录是否应自动重新排队整理。"""
    hid = _safe_int_id(row.get("id"))
    src = str(row.get("src") or "").strip()
    src_storage = normalize_storage_name(row.get("src_storage"))
    dest_storage = str(row.get("dest_storage") or "").strip()
    title = str(row.get("title") or "").strip()
    seasons = str(row.get("seasons") or "").strip()
    episodes = str(row.get("episodes") or "").strip()
    ledger_key = make_retry_ledger_key(hid, src_storage, src)

    def _deny(code: str, reason: str, *, rate_limited: bool = False) -> RetryEligibility:
        return RetryEligibility(
            eligible=False,
            reason_code=code,
            reason=reason,
            history_id=hid,
            src=src,
            src_storage=src_storage,
            dest_storage=dest_storage,
            title=title,
            seasons=seasons,
            episodes=episodes,
            ledger_key=ledger_key,
            rate_limited=rate_limited,
        )

    if hid <= 0 or not src:
        return _deny("missing_source", "缺少历史记录编号或源路径")
    if bool(row.get("status")):
        return _deny("already_succeeded", "记录本身已成功")
    if bool(row.get("auto_paused")):
        return _deny("auto_paused", "宿主已自动暂停该条整理")

    # 1. 已在排队、运行中、结算中或等待人工复核的持久任务绝不重复提交
    src_fp = make_src_fingerprint(src_storage, src)
    task_id = str(row.get("transfer_task_id") or "").strip()
    if (task_id and task_id in active_pending_task_ids) or (
        active_pending_src_fps is not None and src_fp in active_pending_src_fps
    ):
        return _deny("pending_or_manual_review", "关联任务已在队列中或等待人工复核")

    # 1b. 本插件近期主动拦截过的源文件，绝不自动重试
    if intercepted_src_fps is not None and (
        src_fp in intercepted_src_fps or f"*::{src}" in intercepted_src_fps
    ):
        return _deny("intercepted_by_guard", "该文件已被媒体库守护拦截，跳过自动重试")

    # 2. 失败阶段白名单 + 永久错误拦截 + 正向临时传输错误确认（合并整理历史与持久任务步骤错误细节）
    stage = str(row.get("failure_stage") or "").strip().lower()
    errmsg = str(row.get("errmsg") or "").strip()
    detail_error = str(row.get("detail_error") or "").strip()
    combined_error = " | ".join(part for part in (errmsg, detail_error) if part)
    if stage in _NON_RETRYABLE_STAGES or (stage and stage not in _RETRYABLE_STAGES):
        return _deny("non_retryable_stage", f"失败阶段为 {stage}，不属于临时传输失败")
    if combined_error and _PERMANENT_ERROR_RE.search(combined_error):
        return _deny("permanent_or_guarded_error", "属于规则拦截、文件冲突或不可恢复错误")
    row_rate_limited = is_rate_limit_error(combined_error)
    if not (combined_error and (_TRANSIENT_ERROR_RE.search(combined_error) or row_rate_limited)):
        return _deny("unclassified_non_transient_error", "错误信息未命中临时传输故障特征，跳过自动重试")

    # 3. 过滤明显的非正片附加/样例/菜单文件
    if _EXTRA_OR_SAMPLE_PATH_RE.search(src):
        return _deny("extra_or_sample_file", "疑似花絮、菜单或样例文件，跳过自动重试")

    # 4. 时间窗口：太旧的不翻旧账，刚失败（含时钟偏移导致的负差值）的留给宿主自带即时重试先收敛
    row_ts = parse_history_timestamp(row.get("date"), tz=host_tz)
    if row_ts is not None:
        age_sec = now_ts - row_ts
        if age_sec > max(1, int(lookback_hours)) * 3600:
            return _deny("expired_lookback", "超出自动重试回溯时长")
        settle_s = max(0, int(settle_seconds))
        if settle_s > 0 and age_sec < settle_s:
            return _deny("settling", "刚刚失败，等待宿主自行收敛后再判断是否重试")

    # 5. 检查是否已由同一文件或更新版本成功入库（注意：旧于本次失败的成功记录属于洗版前原版本，不跳过！）
    if src_fp in success_src_fps:
        return _deny("same_source_succeeded", "同一源文件已成功入库")

    ep_keys = make_media_episode_keys(row)
    if ep_keys:
        all_superseded = True
        for ep_key in ep_keys:
            succ = latest_media_ep.get(ep_key)
            if succ is None:
                all_superseded = False
                break
            succ_id, succ_ts = succ
            is_newer = (row_ts is not None and succ_ts > row_ts) or (row_ts is None and succ_id > hid)
            if not is_newer:
                all_superseded = False
                break
        if all_superseded:
            return _deny("superseded_by_newer_success", "同剧集已有更新的成功入库版本")

    # 6. 本地存储直接校验源文件仍在；非本地存储（网盘/SMB/Alist 等）不误用 os.path.exists，交由宿主存储链校验
    if is_local_storage(src_storage):
        exists_fn = local_exists_fn or os.path.exists
        try:
            if not exists_fn(src):
                return _deny("local_source_missing", "本地源文件已不存在")
        except OSError:
            return _deny("local_source_unreadable", "本地源文件不可读")

    # 6b. 目标存储限流/风控退避检查（在计次之前检查，避免冷却期内消耗重试次数）
    in_cooldown, in_probe, host_live, remain_sec, _bk_level, _bk_reason = get_storage_backoff_state(
        storage_backoff,
        dest_storage,
        now_ts=now_ts,
        storage_aliases=storage_aliases,
    )
    skey_norm = resolve_storage_backoff_key(dest_storage, storage_aliases)
    storage_recovered_after_row = (
        row_ts is not None
        and latest_success_by_storage is not None
        and latest_success_by_storage.get(skey_norm, 0.0) > min(row_ts, now_ts)
    )
    if in_cooldown:
        # 宿主存储本身仍处于内存风控冷却期时，即便手动触发也禁止盲目提交（宿主会直接短路返回失败并白耗重试次数）
        if host_live or not allow_rate_limit_probe:
            remain_min = max(1, int(remain_sec // 60) + 1)
            return _deny(
                "rate_limit_backoff",
                f"目标存储正处于限流/风控冷却中（约 {remain_min} 分钟后再试）",
                rate_limited=True,
            )
    elif row_rate_limited and not allow_rate_limit_probe and not storage_recovered_after_row and row_ts is not None:
        initial_rl_sec = DEFAULT_RATE_LIMIT_BACKOFF_MINUTES[0] * 60
        if (now_ts - row_ts) < initial_rl_sec:
            remain_min = max(1, int((initial_rl_sec - (now_ts - row_ts)) // 60) + 1)
            return _deny(
                "rate_limit_backoff",
                f"命中限流/风控错误，已自动拉大重试间隔（约 {remain_min} 分钟后再试）",
                rate_limited=True,
            )

    # 7. 每条记录的重试上限与递增冷却时间（attempt 1 -> 1x, attempt 2 -> 2x, attempt 3+ -> 4x；cooldown_minutes=0 允许手动立即重试）
    cap = max(1, int(max_attempts))
    for key in (ledger_key, f"src:{src_fp}"):
        entry = retry_ledger.get(key)
        if not isinstance(entry, dict):
            continue
        attempts = int(entry.get("attempts") or 0)
        if attempts >= cap:
            return _deny("max_attempts_reached", f"已达自动重试上限（{attempts}/{cap} 次）")
        last_ts = float(entry.get("last_attempt_ts") or 0.0)
        item_cooldown_sec = compute_item_cooldown_seconds(cooldown_minutes, attempts)
        if item_cooldown_sec > 0 and last_ts > 0 and (now_ts - last_ts) < item_cooldown_sec:
            remain_min = max(1, int((item_cooldown_sec - (now_ts - last_ts)) // 60) + 1)
            return _deny("cooldown", f"重试冷却中（约 {remain_min} 分钟后再试）")

    return RetryEligibility(
        eligible=True,
        reason_code="eligible",
        reason="符合文件转移阶段临时失败自动重试条件",
        history_id=hid,
        src=src,
        src_storage=src_storage,
        dest_storage=dest_storage,
        title=title,
        seasons=seasons,
        episodes=episodes,
        ledger_key=ledger_key,
        rate_limited=bool((row_rate_limited and not storage_recovered_after_row) or in_cooldown or in_probe),
    )


def select_retry_candidates(
    failed_rows: Sequence[Dict[str, Any]],
    *,
    now_ts: float,
    success_rows: Sequence[Dict[str, Any]],
    active_pending_task_ids: Set[str],
    retry_ledger: Dict[str, Dict[str, Any]],
    active_pending_src_fps: Optional[Set[str]] = None,
    intercepted_src_fps: Optional[Set[str]] = None,
    storage_backoff: Optional[Dict[str, Dict[str, Any]]] = None,
    storage_aliases: Optional[Dict[str, str]] = None,
    latest_success_by_storage: Optional[Dict[str, float]] = None,
    allow_rate_limit_probe: bool = False,
    rate_limit_probe_cap: int = DEFAULT_RATE_LIMIT_PROBE_CAP,
    host_tz: Optional[tzinfo] = None,
    lookback_hours: int = DEFAULT_RETRY_LOOKBACK_HOURS,
    settle_seconds: int = DEFAULT_RETRY_SETTLE_SECONDS,
    cooldown_minutes: int = DEFAULT_RETRY_COOLDOWN_MINUTES,
    max_attempts: int = DEFAULT_RETRY_MAX_ATTEMPTS,
    max_per_run: int = DEFAULT_RETRY_MAX_PER_RUN,
    local_exists_fn: Optional[Callable[[str], bool]] = None,
) -> Tuple[List[Tuple[Dict[str, Any], RetryEligibility]], List[RetryEligibility]]:
    """
    从失败整理记录中筛选本轮待重试列表（按时间由新到旧，最多返回 max_per_run 条，并对同源路径去重；
    处于限流/风控试探期的目标存储本轮最多试探 rate_limit_probe_cap 条）。
    返回 (可重试项列表, 全部跳过项列表)。
    """
    success_src_fps, latest_media_ep = build_success_index(success_rows, host_tz=host_tz)
    selected: List[Tuple[Dict[str, Any], RetryEligibility]] = []
    skipped: List[RetryEligibility] = []
    seen_src_fps: Set[str] = set()
    selected_per_storage: Dict[str, int] = {}
    cap_per_run = max(1, int(max_per_run))
    probe_cap = max(1, int(rate_limit_probe_cap))

    # 优先重试较新的失败记录，保证刚出问题的追更剧集先恢复
    ordered_rows = sorted(
        failed_rows,
        key=lambda r: (parse_history_timestamp(r.get("date"), tz=host_tz) or 0.0, _safe_int_id(r.get("id"))),
        reverse=True,
    )

    for row in ordered_rows:
        decision = classify_failed_transfer_for_retry(
            row,
            now_ts=now_ts,
            success_src_fps=success_src_fps,
            latest_media_ep=latest_media_ep,
            active_pending_task_ids=active_pending_task_ids,
            retry_ledger=retry_ledger,
            active_pending_src_fps=active_pending_src_fps,
            intercepted_src_fps=intercepted_src_fps,
            storage_backoff=storage_backoff,
            storage_aliases=storage_aliases,
            latest_success_by_storage=latest_success_by_storage,
            allow_rate_limit_probe=allow_rate_limit_probe,
            host_tz=host_tz,
            lookback_hours=lookback_hours,
            settle_seconds=settle_seconds,
            cooldown_minutes=cooldown_minutes,
            max_attempts=max_attempts,
            local_exists_fn=local_exists_fn,
        )
        if not decision.eligible:
            skipped.append(decision)
            continue
        fp = make_src_fingerprint(decision.src_storage, decision.src)
        if fp in seen_src_fps:
            skipped.append(
                RetryEligibility(
                    eligible=False,
                    reason_code="duplicate_src_in_run",
                    reason="本轮已有同一源文件的更新失败记录排队重试",
                    history_id=decision.history_id,
                    src=decision.src,
                    src_storage=decision.src_storage,
                    dest_storage=decision.dest_storage,
                    title=decision.title,
                    seasons=decision.seasons,
                    episodes=decision.episodes,
                    ledger_key=decision.ledger_key,
                    rate_limited=decision.rate_limited,
                )
            )
            continue
        seen_src_fps.add(fp)
        skey = resolve_storage_backoff_key(decision.dest_storage, storage_aliases)
        if decision.rate_limited and selected_per_storage.get(skey, 0) >= probe_cap:
            skipped.append(
                RetryEligibility(
                    eligible=False,
                    reason_code="deferred_rate_limit_cap",
                    reason=f"目标存储处于限流/风控恢复试探期，本轮最多先试探 {probe_cap} 条",
                    history_id=decision.history_id,
                    src=decision.src,
                    src_storage=decision.src_storage,
                    dest_storage=decision.dest_storage,
                    title=decision.title,
                    seasons=decision.seasons,
                    episodes=decision.episodes,
                    ledger_key=decision.ledger_key,
                    rate_limited=True,
                )
            )
            continue
        if len(selected) < cap_per_run:
            selected.append((row, decision))
            selected_per_storage[skey] = selected_per_storage.get(skey, 0) + 1
        else:
            skipped.append(
                RetryEligibility(
                    eligible=False,
                    reason_code="deferred_per_run_cap",
                    reason="超过单轮最多重试数，留待下轮继续",
                    history_id=decision.history_id,
                    src=decision.src,
                    src_storage=decision.src_storage,
                    dest_storage=decision.dest_storage,
                    title=decision.title,
                    seasons=decision.seasons,
                    episodes=decision.episodes,
                    ledger_key=decision.ledger_key,
                    rate_limited=decision.rate_limited,
                )
            )
    return selected, skipped


def prune_retry_ledger(
    ledger: Dict[str, Dict[str, Any]],
    *,
    now_ts: float,
    ttl_days: int = 14,
    max_entries: int = 500,
) -> Dict[str, Dict[str, Any]]:
    """清理过期的自动重试记录，限制持久字典大小。"""
    cutoff = now_ts - max(1, int(ttl_days)) * 86400
    kept: List[Tuple[str, Dict[str, Any], float]] = []
    for k, v in (ledger or {}).items():
        if not isinstance(v, dict):
            continue
        ts = float(v.get("last_attempt_ts") or 0.0)
        if ts >= cutoff:
            kept.append((str(k), v, ts))
    kept.sort(key=lambda item: item[2], reverse=True)
    return {k: v for k, v, _ in kept[: max(50, int(max_entries))]}
