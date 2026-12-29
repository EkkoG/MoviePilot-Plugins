"""宿主大模型语义复核模块：构建紧凑提示词并严格解析 JSON 裁决。"""

from __future__ import annotations

from dataclasses import dataclass
import json
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .guard_rules import CourOffsetEstimate, PrecheckSignal, TmdbEpisodeInfo, TmdbSeasonInfo, TorrentCandidate

_RE_JSON_FENCE = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL | re.IGNORECASE)

_VALID_VERDICTS = (
    "ok",
    "offset_rule",
    "season_rewrite_rule",
    "single_file_retransfer",
    "rollback_managed_rule",
    "wrong_match",
    "uncertain",
)
_VALID_CONFIDENCES = ("high", "medium", "low")


@dataclass(frozen=True)
class DownloadVerdict:
    verdict: str  # "ok" | "offset_rule" | "season_rewrite_rule" | "single_file_retransfer" | "rollback_managed_rule" | "wrong_match" | "uncertain"
    confidence: str  # "high" | "medium" | "low"
    target_season: Optional[int] = None
    episode_offset: int = 0
    proposed_rule: str = ""
    rollback_rules: Tuple[str, ...] = ()
    reason: str = ""


@dataclass(frozen=True)
class RuleRollbackVerdict:
    should_rollback: bool
    confidence: str  # "high" | "medium" | "low"
    rollback_rules: Tuple[str, ...] = ()
    target_season: Optional[int] = None
    reason: str = ""


@dataclass(frozen=True)
class TransferAnomalyVerdict:
    is_real_misroute: bool
    confidence: str
    reason: str = ""
    suggested_action: str = ""
    parsed_ok: bool = True


def _parse_bool_flag(raw: Any, default: bool = False) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)):
        return raw != 0
    if isinstance(raw, str):
        norm = raw.strip().lower()
        if norm in ("true", "1", "yes", "y", "是"):
            return True
        if norm in ("false", "0", "no", "n", "否", ""):
            return False
    return default


def _extract_json_object(raw_text: str) -> Optional[Dict[str, Any]]:
    """稳健提取回复中的 JSON 对象，支持外围解释文字中包含 {1,2} 等正则量词大括号。"""
    text = str(raw_text or "").strip()
    if not text:
        return None

    for m in _RE_JSON_FENCE.finditer(text):
        try:
            obj = json.loads(m.group(1))
            if isinstance(obj, dict):
                return obj
        except (ValueError, TypeError):
            continue

    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            return obj
    except (ValueError, TypeError):
        pass

    decoder = json.JSONDecoder()
    pos = 0
    while True:
        idx = text.find("{", pos)
        if idx == -1:
            break
        try:
            obj, _end = decoder.raw_decode(text, idx)
            if isinstance(obj, dict):
                return obj
        except ValueError:
            pass
        pos = idx + 1
    return None


def build_download_verdict_prompt(
    candidate: TorrentCandidate,
    signals: Sequence[PrecheckSignal],
    tmdb_seasons: Sequence[TmdbSeasonInfo],
    cour_estimate: Optional[CourOffsetEstimate] = None,
    managed_rule_impacts: Optional[Sequence[Dict[str, Any]]] = None,
) -> Tuple[str, str]:
    """构建下载前语义复核提示词，明确要求只返回 JSON，且集数偏移严格服从 TMDB 日期依据。"""
    sys_prompt = (
        "你是 MoviePilot 媒体库入库审核助手。你的职责是根据种子原始名称、副标题、MoviePilot 识别结果"
        "与 TMDB 各季清单，判断该种子是否存在错季、合并季集数偏移、插件托管识别词误伤或匹配错剧问题。\n"
        "判断原则：\n"
        "1. 若种子标注 S02/S03 等但 TMDB 将多篇章合并在 Season 1，且给出了基于 TMDB 播出日期的偏移估算，"
        "确认属于同一部剧的新篇章时返回 verdict='offset_rule'，episode_offset 必须严格采用 TMDB 提供的准确偏移量，严禁凭空猜测数字。\n"
        "2. 若 TMDB 存在独立目标季（如 Season 3/4），只是种子标成 S01 或标错季号，返回 verdict='season_rewrite_rule' 与准确 target_season。\n"
        "3. 若上下文提供了 matched_managed_rules，且你结合原片名、副标题、年份与 TMDB 分季确认是插件自动预配的某条识别词误改了原本正确的季/集，"
        "返回 verdict='rollback_managed_rule'，在 rollback_rules 数组中填入需撤回的完整规则原文（只能从 matched_managed_rules 中选择），"
        "并给出撤回后应归入的 target_season。\n"
        "4. 若种子明显匹配到了错误的剧集、错误的年份版本或衍生剧，返回 verdict='wrong_match'。\n"
        "5. 若为正常洗版/重编码/合集且季集无误，返回 verdict='ok'。\n"
        "6. 信息不足以确认时返回 verdict='uncertain'，切勿盲目撤回或新增规则。\n"
        "输出要求：仅输出一个合法 JSON 对象，字段如下：\n"
        '{"verdict": "ok|offset_rule|season_rewrite_rule|rollback_managed_rule|wrong_match|uncertain", '
        '"confidence": "high|medium|low", '
        '"target_season": 1, '
        '"episode_offset": 0, '
        '"proposed_rule": "", '
        '"rollback_rules": [], '
        '"reason": "不超过60字的平实中文说明"}\n'
        "MoviePilot 识别词语法参考：\n"
        "- 仅改季号：Title.S01(?=.*Group) => Title.S03\n"
        "- 改季号+集数偏移：Title.S02E(?=.*Group) => Title.S01E && S01E <> 2026 >> EP+28\n"
        "proposed_rule 必须包含剧名与发布组/年份特征；不确定时可留空字符串，由程序自动构造。\n"
        "辅助工具使用说明：如信息不足或需要核实，你可主动调用只读工具查看种子内文件列表（list_torrent_files）、"
        "查询 TMDB 分集日期（get_tmdb_season_episodes）、搜索 TMDB 同名剧集（search_tmdb_tv）、"
        "查看本剧已入库记录（list_recent_show_transfers）、参考现行识别词（get_existing_custom_rules），"
        "并在提交 proposed_rule 前用 test_custom_rule 试跑验证。"
    )

    payload: Dict[str, Any] = {
        "torrent_title": candidate.torrent_title,
        "torrent_subtitle": candidate.torrent_subtitle,
        "recognized_media": {
            "title": candidate.media_title,
            "tmdb_id": candidate.tmdb_id,
            "media_year": candidate.media_year,
            "meta_season": candidate.meta_season,
            "meta_begin_episode": candidate.meta_begin_episode,
            "meta_end_episode": candidate.meta_end_episode,
            "meta_year": candidate.meta_year,
            "episodes": list(candidate.episodes[:20]),
        },
        "precheck_signals": [
            {"code": s.code, "severity": s.severity, "summary": s.summary}
            for s in signals
        ],
        "tmdb_seasons": [
            {
                "season": s.season_number,
                "episode_count": s.episode_count,
                "air_year": s.air_year,
                "name": s.name,
            }
            for s in tmdb_seasons
        ],
    }
    if cour_estimate is not None:
        payload["tmdb_cour_offset_estimate"] = {
            "target_season": cour_estimate.target_season,
            "offset": cour_estimate.offset,
            "cour_start_episode": cour_estimate.cour_start_episode,
            "cour_year": cour_estimate.cour_year,
            "confidence": cour_estimate.confidence,
            "reason": cour_estimate.reason,
        }
    if managed_rule_impacts:
        payload["matched_managed_rules"] = list(managed_rule_impacts[:6])

    user_prompt = json.dumps(payload, ensure_ascii=False, indent=2)
    return sys_prompt, user_prompt


def _parse_rollback_rules_field(raw: Any) -> Tuple[str, ...]:
    if isinstance(raw, str):
        items = [raw]
    elif isinstance(raw, (list, tuple)):
        items = list(raw)
    else:
        return ()
    out: List[str] = []
    for item in items:
        if not isinstance(item, str):
            continue
        clean = item.strip()
        if "\n" in clean or "\r" in clean:
            clean = clean.splitlines()[0].strip()
        if clean and clean not in out:
            out.append(clean)
    return tuple(out[:8])


def parse_download_verdict_response(raw_text: str) -> DownloadVerdict:
    obj = _extract_json_object(raw_text)
    if obj is None:
        return DownloadVerdict(verdict="uncertain", confidence="low", reason="大模型返回格式无法解析")

    verdict = str(obj.get("verdict") or "uncertain").strip().lower()
    if verdict not in _VALID_VERDICTS:
        verdict = "uncertain"

    confidence = str(obj.get("confidence") or "low").strip().lower()
    if confidence not in _VALID_CONFIDENCES:
        confidence = "low"

    raw_ts = obj.get("target_season")
    target_season: Optional[int] = None
    if not isinstance(raw_ts, bool) and raw_ts is not None:
        try:
            v = int(raw_ts)
            if 0 <= v <= 50:
                target_season = v
        except (TypeError, ValueError):
            target_season = None

    raw_off = obj.get("episode_offset")
    episode_offset = 0
    if not isinstance(raw_off, bool) and raw_off is not None:
        try:
            v_off = int(raw_off)
            if -500 <= v_off <= 500:
                episode_offset = v_off
        except (TypeError, ValueError):
            episode_offset = 0

    proposed_rule = str(obj.get("proposed_rule") or "").strip()
    if "\n" in proposed_rule or "\r" in proposed_rule:
        proposed_rule = proposed_rule.splitlines()[0].strip()

    rollback_rules = _parse_rollback_rules_field(obj.get("rollback_rules"))

    reason = str(obj.get("reason") or "").strip()[:120]
    return DownloadVerdict(
        verdict=verdict,
        confidence=confidence,
        target_season=target_season,
        episode_offset=episode_offset,
        proposed_rule=proposed_rule,
        rollback_rules=rollback_rules,
        reason=reason,
    )


def build_transfer_anomaly_prompt(
    *,
    title: str,
    tmdb_id: Optional[int],
    season: Optional[int],
    years: Sequence[int],
    sample_paths: Sequence[str],
    tmdb_seasons: Sequence[TmdbSeasonInfo],
) -> Tuple[str, str]:
    """构建整理历史跨季异常复核提示词。"""
    sys_prompt = (
        "你是媒体库巡检助手。请根据同一季内出现多组不同年份文件的路径样本和 TMDB 分季信息，"
        "判断这是否是真正的跨季错归（例如第 3 季被错归到第 1 季），还是同一季的正常重制/洗版。\n"
        "仅输出合法 JSON："
        '{"is_real_misroute": true, "confidence": "high|medium|low", '
        '"reason": "不超过60字的平实中文说明", "suggested_action": "不超过50字的修复建议"}'
    )
    payload = {
        "title": title,
        "tmdb_id": tmdb_id,
        "recorded_season": season,
        "years_seen_in_season": list(years),
        "sample_source_paths": list(sample_paths[:6]),
        "tmdb_seasons": [
            {"season": s.season_number, "episode_count": s.episode_count, "air_year": s.air_year, "name": s.name}
            for s in tmdb_seasons
        ],
    }
    return sys_prompt, json.dumps(payload, ensure_ascii=False, indent=2)


def parse_transfer_anomaly_response(raw_text: str) -> TransferAnomalyVerdict:
    obj = _extract_json_object(raw_text)
    if obj is None:
        return TransferAnomalyVerdict(is_real_misroute=False, confidence="low", reason="复核返回无法解析", parsed_ok=False)
    is_mis = _parse_bool_flag(obj.get("is_real_misroute"), default=False)
    conf = str(obj.get("confidence") or "low").strip().lower()
    if conf not in _VALID_CONFIDENCES:
        conf = "low"
    return TransferAnomalyVerdict(
        is_real_misroute=is_mis,
        confidence=conf,
        reason=str(obj.get("reason") or "").strip()[:120],
        suggested_action=str(obj.get("suggested_action") or "").strip()[:100],
        parsed_ok=True,
    )


def build_transfer_intercept_prompt(
    *,
    src_path: str,
    title: str,
    tmdb_id: Optional[int],
    meta_season: Optional[int],
    meta_begin_episode: Optional[int],
    intercept_reason: str,
    tmdb_seasons: Sequence[TmdbSeasonInfo],
    cour_estimate: Optional[CourOffsetEstimate] = None,
    is_variety: bool = False,
    variety_hint: Optional[Dict[str, Any]] = None,
    managed_rule_impacts: Optional[Sequence[Dict[str, Any]]] = None,
) -> Tuple[str, str]:
    """构建整理拦截后的异步自愈决策提示词，支持区分全局识别词修复、托管识别词反向撤回、综艺专项策略与单文件指定季重整。"""
    sys_prompt = (
        "你是 MoviePilot 媒体库入库自愈助手。有一个文件在整理入库前被同步拦截了，"
        "请结合源文件路径、被拦截原因、TMDB 分季信息、命中该文件的插件托管识别词对照（matched_managed_rules）以及你的只读核查工具，判断如何自动修正。\n"
        "判断原则：\n"
        "1. 若 matched_managed_rules 显示插件自动预配的某条识别词改写了该文件名，且你结合完整路径、年份、TMDB 各季名/集数核实"
        "是这条预配识别词误改导致错季或超集（去掉该规则后原本应归属的季集才正确）-> 返回 verdict='rollback_managed_rule'，confidence 仅在证据充分时填 'high'，"
        "rollback_rules 填入需撤回的完整规则原文（只能从 matched_managed_rules 中选择），target_season 填撤回后该文件正确的季号。\n"
        "2. 若属于合并季集数偏移（如 TMDB 只有 Season 1 但源文件标 S02E01），且有 TMDB 日期依据 -> 返回 verdict='offset_rule'，episode_offset 严格采用 TMDB 算出的准确数字。\n"
        "3. 若整个目录/整季资源普遍标错季号或采用数字续集/独立季名（如 大宋提刑官2、The.Outcast.3、神断狄仁杰 S01）-> 返回 verdict='season_rewrite_rule' 与准确 target_season。\n"
        "4. 若只是合集包内偶发单集文件名手误（如 S01 包内夹杂 S05E11），不需要改全局词表 -> 返回 verdict='single_file_retransfer' 与准确 target_season。\n"
        "5. 若属于综艺非正片（纯享/加更/花絮/先导/衍生等）试图写入正片季，除非 TMDB 当季该集本身就是该内容，否则返回 verdict='wrong_match' 保持拦截不污染正片。\n"
        "6. 若确实匹配错剧、或无法确认托管识别词是否有误 -> 返回 verdict='wrong_match' 或 'uncertain'，切勿盲目撤回有效规则。\n"
        "仅输出一个合法 JSON 对象：\n"
        '{"verdict": "rollback_managed_rule|offset_rule|season_rewrite_rule|single_file_retransfer|wrong_match|uncertain", '
        '"confidence": "high|medium|low", "target_season": 1, "episode_offset": 0, '
        '"proposed_rule": "", "rollback_rules": [], "reason": "不超过60字的平实中文说明"}'
    )
    payload: Dict[str, Any] = {
        "src_path": src_path,
        "title": title,
        "tmdb_id": tmdb_id,
        "is_variety": is_variety,
        "recognized_season": meta_season,
        "recognized_episode": meta_begin_episode,
        "intercept_reason": intercept_reason,
        "tmdb_seasons": [
            {"season": s.season_number, "episode_count": s.episode_count, "air_year": s.air_year, "name": s.name}
            for s in tmdb_seasons
        ],
    }
    if variety_hint:
        payload["variety_strategy_hint"] = variety_hint
    if cour_estimate is not None:
        payload["tmdb_cour_offset_estimate"] = {
            "target_season": cour_estimate.target_season,
            "offset": cour_estimate.offset,
            "cour_year": cour_estimate.cour_year,
            "confidence": cour_estimate.confidence,
            "reason": cour_estimate.reason,
        }
    if managed_rule_impacts:
        payload["matched_managed_rules"] = list(managed_rule_impacts[:6])
    return sys_prompt, json.dumps(payload, ensure_ascii=False, indent=2)


def build_rule_rollback_review_prompt(
    *,
    event_scene: str,
    src_path: str,
    title: str,
    tmdb_id: Optional[int],
    error_reason: str,
    managed_rule_impacts: Sequence[Dict[str, Any]],
    tmdb_seasons: Sequence[TmdbSeasonInfo] = (),
    existing_src_hint: str = "",
) -> Tuple[str, str]:
    """构建托管识别词反向矫正复核提示词（用于整理失败或跨季覆写冲突场景，由大模型全权裁决是否撤回）。"""
    sys_prompt = (
        "你是 MoviePilot 媒体库识别词审查助手。一条由插件自动预配/写入的自定义识别词改写了当前文件名，"
        "随后该文件发生了整理失败或跨季覆写冲突。请你结合完整路径、报错原因、TMDB 分季信息、"
        "带规则与去规则的对照解析结果（matched_managed_rules）以及只读核查工具，判断这条托管识别词本身是否写错或误伤。\n"
        "判断原则：\n"
        "1. 只有当你能明确确认是某条托管识别词把原本正确的文件名改坏（如错季、超集、年份撞车、把原片名改坏导致未识别），"
        "且去掉该规则后解析结果明显更符合事实，才返回 should_rollback=true 与 confidence='high'，并在 rollback_rules 中精准列出需撤回的规则原文。\n"
        "2. 若托管识别词映射本身是正确的（例如确实应将独立季名/数字续集归入正确季号，只是网络/存储故障或种子本身重复），"
        "必须返回 should_rollback=false 保留该规则。\n"
        "3. 证据不足或拿不准时，返回 should_rollback=false、confidence='low'，绝不盲目撤回。\n"
        "4. rollback_rules 只能从 matched_managed_rules 中原样挑选。\n"
        "仅输出一个合法 JSON 对象：\n"
        '{"should_rollback": true, "confidence": "high|medium|low", '
        '"rollback_rules": ["完整规则原文"], "target_season": 1, "reason": "不超过60字的平实中文说明"}'
    )
    payload: Dict[str, Any] = {
        "event_scene": event_scene,
        "src_path": src_path,
        "title": title,
        "tmdb_id": tmdb_id,
        "error_reason": error_reason,
        "matched_managed_rules": list(managed_rule_impacts[:6]),
        "tmdb_seasons": [
            {"season": s.season_number, "episode_count": s.episode_count, "air_year": s.air_year, "name": s.name}
            for s in tmdb_seasons
        ],
    }
    if existing_src_hint:
        payload["existing_library_source_hint"] = existing_src_hint
    return sys_prompt, json.dumps(payload, ensure_ascii=False, indent=2)


def parse_rule_rollback_response(raw_text: str) -> RuleRollbackVerdict:
    obj = _extract_json_object(raw_text)
    if obj is None:
        return RuleRollbackVerdict(should_rollback=False, confidence="low", reason="大模型返回格式无法解析")
    should_rb = _parse_bool_flag(obj.get("should_rollback"), default=False)
    conf = str(obj.get("confidence") or "low").strip().lower()
    if conf not in _VALID_CONFIDENCES:
        conf = "low"
    rb_rules = _parse_rollback_rules_field(obj.get("rollback_rules"))
    raw_ts = obj.get("target_season")
    target_season: Optional[int] = None
    if not isinstance(raw_ts, bool) and raw_ts is not None:
        try:
            v = int(raw_ts)
            if 0 <= v <= 50:
                target_season = v
        except (TypeError, ValueError):
            target_season = None
    reason = str(obj.get("reason") or "").strip()[:120]
    if not should_rb or not rb_rules:
        return RuleRollbackVerdict(should_rollback=False, confidence=conf, rollback_rules=(), target_season=target_season, reason=reason)
    return RuleRollbackVerdict(
        should_rollback=True,
        confidence=conf,
        rollback_rules=rb_rules,
        target_season=target_season,
        reason=reason,
    )


@dataclass(frozen=True)
class SubPreRuleItem:
    rule: str
    positive_samples: Tuple[str, ...] = ()
    reason: str = ""


@dataclass(frozen=True)
class SubPreRulePlan:
    rules: Tuple[SubPreRuleItem, ...] = ()
    skip_reason: str = ""
    parsed_ok: bool = True


@dataclass(frozen=True)
class VarietyInterceptVerdict:
    verdict: str  # "keep_blocked" | "route_season0" | "allow_main_season" | "retransfer_episode" | "uncertain"
    confidence: str  # "high" | "medium" | "low"
    target_season: Optional[int] = None
    target_episode: Optional[int] = None
    target_part: str = ""
    reason: str = ""


@dataclass(frozen=True)
class AuditFindingVerdict:
    is_real_issue: bool
    confidence: str  # "high" | "medium" | "low"
    reason: str = ""
    parsed_ok: bool = True


def build_subscription_prerule_prompt(
    *,
    cn_title: str,
    en_title: str,
    tmdb_id: int,
    target_season: int,
    tmdb_seasons: Sequence[TmdbSeasonInfo],
    cour_estimate: Optional[CourOffsetEstimate] = None,
    template_candidates: Sequence[str] = (),
    existing_rules: Sequence[str] = (),
    rejected_rules: Sequence[str] = (),
) -> Tuple[str, str]:
    """构建订阅预配识别词的大模型规划提示词，由大模型决定是否需要预配及具体规则（后续仍经 4 层沙箱校验）。"""
    sys_prompt = (
        "你是 MoviePilot 自定义识别词规划助手。用户刚刚新建或巡检了一条剧集订阅，请结合 TMDB 各季信息、"
        "中英文片名、常见 PT 站点命名习惯、以及程序给出的模板参考（template_candidates），决定是否需要预先写入搜索识别词。\n"
        "判断原则：\n"
        "1. 只有当该季在 PT 站存在真实歧义风险时才输出规则，例如：\n"
        "   - 第 2 季及以上常被标为数字续集（如 铁齿铜牙纪晓岚3、神探狄仁杰3、大宋提刑官2）而缺少 S02/S03；\n"
        "   - 该季有独立季名/副标题（如 虎啸龙吟、神断狄仁杰），PT 站常标为 S01 或无季号；\n"
        "   - TMDB 将多篇章合并在 Season 1 且提供了精确 cour_estimate 偏移量。\n"
        "2. 每条规则必须带**年份锁定** `(?=.*YYYY)` 或强特征锚定，严禁宽泛匹配误伤其他剧集或同剧其他季。\n"
        "   - 特别警惕**同年播出两季**的剧（例如 S01 与 S02 同在 2017 年播）：只对独立季名（如 虎啸龙吟）或明确数字续集写规则，避免把 S01 误改到 S02！\n"
        "3. 果断舍弃冗余或站里根本不会出现的超长英文直译规则；只保留真正实用、简明的规则（通常 0～3 条）。\n"
        "4. 严禁输出 rejected_rules 中已被撤回的规则，也不要重复输出 existing_rules 里已有的规则。\n"
        "5. 为每条规则提供 1～2 个真实的 positive_samples（模拟 PT 种子文件名），便于程序做四层沙箱校验。\n"
        "MoviePilot 识别词语法：`正则 => 替换文本`（或合并季偏移 `正则 => 替换文本 && 前锚点 <> 后锚点 >> EP+N`）。\n"
        "如果该订阅不需要预配识别词，返回空数组 `rules: []` 并填写 skip_reason。\n"
        "仅输出一个合法 JSON 对象：\n"
        '{"rules": [{"rule": "完整识别词", "positive_samples": ["样例文件名.mkv"], "reason": "不超过40字说明"}], '
        '"skip_reason": "若无需预配则填简短原因，否则留空"}'
    )
    payload: Dict[str, Any] = {
        "target_subscription": {
            "tmdb_id": tmdb_id,
            "cn_title": cn_title,
            "en_title": en_title,
            "target_season": target_season,
        },
        "tmdb_seasons": [
            {
                "season": s.season_number,
                "episode_count": s.episode_count,
                "air_year": s.air_year,
                "name": s.name,
            }
            for s in tmdb_seasons
        ],
        "template_candidates": list(template_candidates[:6]),
        "existing_rules_count": len(existing_rules),
        "rejected_rules_never_reuse": list(rejected_rules[:20]),
    }
    if cour_estimate is not None:
        payload["tmdb_cour_offset_estimate"] = {
            "target_season": cour_estimate.target_season,
            "offset": cour_estimate.offset,
            "cour_start_episode": cour_estimate.cour_start_episode,
            "cour_year": cour_estimate.cour_year,
            "confidence": cour_estimate.confidence,
            "reason": cour_estimate.reason,
        }
    return sys_prompt, json.dumps(payload, ensure_ascii=False, indent=2)


def parse_subscription_prerule_response(raw_text: str) -> SubPreRulePlan:
    obj = _extract_json_object(raw_text)
    if obj is None or not isinstance(obj.get("rules"), list):
        return SubPreRulePlan(rules=(), skip_reason="大模型返回格式无法解析", parsed_ok=False)
    raw_rules = obj.get("rules")
    out: List[SubPreRuleItem] = []
    seen: set[str] = set()
    for item in raw_rules[:5]:
        if isinstance(item, str):
            r_txt = item.strip().splitlines()[0].strip() if item.strip() else ""
            samples: Tuple[str, ...] = ()
            reason = ""
        elif isinstance(item, dict):
            raw_r = str(item.get("rule") or "").strip()
            r_txt = raw_r.splitlines()[0].strip() if raw_r else ""
            raw_s = item.get("positive_samples")
            if isinstance(raw_s, list):
                samples = tuple(str(x).strip()[:160] for x in raw_s[:3] if str(x or "").strip())
            else:
                samples = ()
            reason = str(item.get("reason") or "").strip()[:80]
        else:
            continue
        if not r_txt or r_txt in seen:
            continue
        seen.add(r_txt)
        out.append(SubPreRuleItem(rule=r_txt, positive_samples=samples, reason=reason))
    return SubPreRulePlan(
        rules=tuple(out),
        skip_reason=str(obj.get("skip_reason") or "").strip()[:100],
        parsed_ok=True,
    )


def build_variety_intercept_prompt(
    *,
    src_path: str,
    title: str,
    tmdb_id: int,
    meta_season: Optional[int],
    meta_begin_episode: Optional[int],
    intercept_reason: str,
    reason_code: str,
    season_episodes: Sequence[TmdbEpisodeInfo] = (),
    s0_episodes: Sequence[TmdbEpisodeInfo] = (),
) -> Tuple[str, str]:
    """构建综艺整理拦截的兜底大模型裁决提示词（用于正则未唯一命中 Season 0 / 集号或疑似误杀正片时）。"""
    sys_prompt = (
        "你是 MoviePilot 综艺媒体库入库审核助手。一个综艺视频文件在入库前被同步拦截，"
        "但规则未能唯一确定它的处理方式。请结合完整路径、拦截原因、TMDB 当季正片分集清单与 Season 0 特别篇清单，做出精准裁决。\n"
        "可选 verdict：\n"
        "1. 'route_season0'：确属加更/番外/特别篇，且你在 tmdb_season0_episodes 中找到了明确对应的集号（填写 target_season=0 和准确的 target_episode）。\n"
        "2. 'retransfer_episode'：确属正片但原集号/分段解析不对，你已结合日期或期号从 tmdb_season_episodes 核实了准确的 target_season、target_episode 与可选 target_part（如 'Part1'/'Part2'）。\n"
        "3. 'allow_main_season'：经核实该文件其实就是当季正片（例如正片标题本身含敏感词导致规则误判），填写准确的 target_season 放行入库。\n"
        "4. 'keep_blocked'：确属纯享/花絮/先导/陪看等非正片，且 TMDB Season 0 中没有对应词条，必须保持拦截以免污染正片目录。\n"
        "5. 'uncertain'：信息不足以高置信判定，保持拦截。\n"
        "仅输出一个合法 JSON 对象：\n"
        '{"verdict": "keep_blocked|route_season0|retransfer_episode|allow_main_season|uncertain", '
        '"confidence": "high|medium|low", "target_season": 0, "target_episode": 1, "target_part": "", '
        '"reason": "不超过60字的平实中文说明"}'
    )
    payload = {
        "src_path": src_path,
        "title": title,
        "tmdb_id": tmdb_id,
        "recognized_season": meta_season,
        "recognized_episode": meta_begin_episode,
        "reason_code": reason_code,
        "intercept_reason": intercept_reason,
        "tmdb_season_episodes": [
            {"ep": e.episode_number, "air_date": e.air_date, "name": e.name[:50]}
            for e in season_episodes[-30:]
        ],
        "tmdb_season0_episodes": [
            {"ep": e.episode_number, "air_date": e.air_date, "name": e.name[:60]}
            for e in s0_episodes[-40:]
        ],
    }
    return sys_prompt, json.dumps(payload, ensure_ascii=False, indent=2)


def parse_variety_intercept_response(raw_text: str) -> VarietyInterceptVerdict:
    obj = _extract_json_object(raw_text)
    if obj is None:
        return VarietyInterceptVerdict(verdict="uncertain", confidence="low", reason="大模型返回格式无法解析")
    verdict = str(obj.get("verdict") or "uncertain").strip().lower()
    if verdict not in ("keep_blocked", "route_season0", "retransfer_episode", "allow_main_season", "uncertain"):
        verdict = "uncertain"
    conf = str(obj.get("confidence") or "low").strip().lower()
    if conf not in _VALID_CONFIDENCES:
        conf = "low"

    def _opt_int(val: Any, lo: int, hi: int) -> Optional[int]:
        if isinstance(val, bool) or val is None:
            return None
        try:
            n = int(val)
            return n if lo <= n <= hi else None
        except (TypeError, ValueError):
            return None

    t_season = _opt_int(obj.get("target_season"), 0, 50)
    t_ep = _opt_int(obj.get("target_episode"), 1, 999)
    t_part = str(obj.get("target_part") or "").strip()[:20]
    if t_part and not re.fullmatch(r"(?:Part|CD|Disc)[A-Za-z0-9_-]{1,10}", t_part, re.IGNORECASE):
        t_part = ""
    return VarietyInterceptVerdict(
        verdict=verdict,
        confidence=conf,
        target_season=t_season,
        target_episode=t_ep,
        target_part=t_part,
        reason=str(obj.get("reason") or "").strip()[:120],
    )


def build_audit_finding_verify_prompt(
    *,
    kind: str,
    title: str,
    tmdb_id: Optional[int],
    season: Optional[int],
    summary: str,
    sample_paths: Sequence[str],
    tmdb_seasons: Sequence[TmdbSeasonInfo] = (),
    season_episodes: Sequence[TmdbEpisodeInfo] = (),
) -> Tuple[str, str]:
    """构建定时巡检异常（如存量综艺非正片混入、订阅异常等）的大模型降噪核验提示词。"""
    sys_prompt = (
        "你是 MoviePilot 媒体库健康巡检复核助手。规则引擎检出了一条疑似异常，请你结合文件路径样本、TMDB 分季与分集标题，"
        "判断这是否属于真正需要提醒用户的媒体库问题，还是规则误报（例如正片标题碰巧含敏感词、单季正常跨年播出等）。\n"
        "仅输出合法 JSON：\n"
        '{"is_real_issue": true, "confidence": "high|medium|low", "reason": "不超过60字的平实中文结论"}'
    )
    payload = {
        "finding_kind": kind,
        "title": title,
        "tmdb_id": tmdb_id,
        "season": season,
        "rule_summary": summary,
        "sample_paths": list(sample_paths[:8]),
        "tmdb_seasons": [
            {"season": s.season_number, "episode_count": s.episode_count, "air_year": s.air_year, "name": s.name}
            for s in tmdb_seasons
        ],
        "tmdb_season_episodes": [
            {"ep": e.episode_number, "air_date": e.air_date, "name": e.name[:45]}
            for e in season_episodes[-25:]
        ],
    }
    return sys_prompt, json.dumps(payload, ensure_ascii=False, indent=2)


def parse_audit_finding_verify_response(raw_text: str) -> AuditFindingVerdict:
    obj = _extract_json_object(raw_text)
    if obj is None or "is_real_issue" not in obj:
        return AuditFindingVerdict(is_real_issue=True, confidence="low", reason="复核返回无法解析", parsed_ok=False)
    is_real = _parse_bool_flag(obj.get("is_real_issue"), default=True)
    conf = str(obj.get("confidence") or "low").strip().lower()
    if conf not in _VALID_CONFIDENCES:
        conf = "low"
    return AuditFindingVerdict(
        is_real_issue=is_real,
        confidence=conf,
        reason=str(obj.get("reason") or "").strip()[:120],
        parsed_ok=True,
    )
