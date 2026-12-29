"""宿主大模型语义复核模块：构建紧凑提示词并严格解析 JSON 裁决。"""

from __future__ import annotations

from dataclasses import dataclass
import json
import re
from typing import Any, Dict, Optional, Sequence, Tuple

from .guard_rules import CourOffsetEstimate, PrecheckSignal, TmdbSeasonInfo, TorrentCandidate

_RE_JSON_FENCE = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL | re.IGNORECASE)

_VALID_VERDICTS = ("ok", "offset_rule", "season_rewrite_rule", "single_file_retransfer", "wrong_match", "uncertain")
_VALID_CONFIDENCES = ("high", "medium", "low")


@dataclass(frozen=True)
class DownloadVerdict:
    verdict: str  # "ok" | "offset_rule" | "season_rewrite_rule" | "single_file_retransfer" | "wrong_match" | "uncertain"
    confidence: str  # "high" | "medium" | "low"
    target_season: Optional[int] = None
    episode_offset: int = 0
    proposed_rule: str = ""
    reason: str = ""


@dataclass(frozen=True)
class TransferAnomalyVerdict:
    is_real_misroute: bool
    confidence: str
    reason: str = ""
    suggested_action: str = ""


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
) -> Tuple[str, str]:
    """构建下载前语义复核提示词，明确要求只返回 JSON，且集数偏移严格服从 TMDB 日期依据。"""
    sys_prompt = (
        "你是 MoviePilot 媒体库入库审核助手。你的职责是根据种子原始名称、副标题、MoviePilot 识别结果"
        "与 TMDB 各季清单，判断该种子是否存在错季、合并季集数偏移或匹配错剧问题。\n"
        "判断原则：\n"
        "1. 若种子标注 S02/S03 等但 TMDB 将多篇章合并在 Season 1，且给出了基于 TMDB 播出日期的偏移估算，"
        "确认属于同一部剧的新篇章时返回 verdict='offset_rule'，episode_offset 必须严格采用 TMDB 提供的准确偏移量，严禁凭空猜测数字。\n"
        "2. 若 TMDB 存在独立目标季（如 Season 3/4），只是种子标成 S01 或标错季号，返回 verdict='season_rewrite_rule' 与准确 target_season。\n"
        "3. 若种子明显匹配到了错误的剧集、错误的年份版本或衍生剧，返回 verdict='wrong_match'。\n"
        "4. 若为正常洗版/重编码/合集且季集无误，返回 verdict='ok'。\n"
        "5. 信息不足以确认时返回 verdict='uncertain'。\n"
        "输出要求：仅输出一个合法 JSON 对象，字段如下：\n"
        '{"verdict": "ok|offset_rule|season_rewrite_rule|wrong_match|uncertain", '
        '"confidence": "high|medium|low", '
        '"target_season": 1, '
        '"episode_offset": 0, '
        '"proposed_rule": "", '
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

    user_prompt = json.dumps(payload, ensure_ascii=False, indent=2)
    return sys_prompt, user_prompt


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

    reason = str(obj.get("reason") or "").strip()[:120]
    return DownloadVerdict(
        verdict=verdict,
        confidence=confidence,
        target_season=target_season,
        episode_offset=episode_offset,
        proposed_rule=proposed_rule,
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
        return TransferAnomalyVerdict(is_real_misroute=False, confidence="low", reason="复核返回无法解析")
    is_mis = _parse_bool_flag(obj.get("is_real_misroute"), default=False)
    conf = str(obj.get("confidence") or "low").strip().lower()
    if conf not in _VALID_CONFIDENCES:
        conf = "low"
    return TransferAnomalyVerdict(
        is_real_misroute=is_mis,
        confidence=conf,
        reason=str(obj.get("reason") or "").strip()[:120],
        suggested_action=str(obj.get("suggested_action") or "").strip()[:100],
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
) -> Tuple[str, str]:
    """构建整理拦截后的异步自愈决策提示词，支持区分全局识别词修复、综艺专项策略与单文件指定季重整。"""
    sys_prompt = (
        "你是 MoviePilot 媒体库入库自愈助手。有一个文件在整理入库前被同步拦截了，"
        "请结合源文件路径、被拦截原因、TMDB 分季信息以及你的只读核查工具，判断如何自动修正。\n"
        "判断原则：\n"
        "1. 若属于合并季集数偏移（如 TMDB 只有 Season 1 但源文件标 S02E01），且有 TMDB 日期依据 -> 返回 verdict='offset_rule'，episode_offset 严格采用 TMDB 算出的准确数字。\n"
        "2. 若整个目录/整季资源普遍标错季号或采用数字续集/独立季名（如 大宋提刑官2、The.Outcast.3、神断狄仁杰 S01）-> 返回 verdict='season_rewrite_rule' 与准确 target_season。\n"
        "3. 若只是合集包内偶发单集文件名手误（如 S01 包内夹杂 S05E11），不需要改全局词表 -> 返回 verdict='single_file_retransfer' 与准确 target_season。\n"
        "4. 若属于综艺非正片（纯享/加更/花絮/先导/衍生等）试图写入正片季，除非 TMDB 当季该集本身就是该内容，否则返回 verdict='wrong_match' 保持拦截不污染正片。\n"
        "5. 若确实匹配错剧或无法安全自动归位 -> 返回 verdict='wrong_match' 或 'uncertain'。\n"
        "仅输出一个合法 JSON 对象：\n"
        '{"verdict": "offset_rule|season_rewrite_rule|single_file_retransfer|wrong_match|uncertain", '
        '"confidence": "high|medium|low", "target_season": 1, "episode_offset": 0, '
        '"proposed_rule": "", "reason": "不超过60字的平实中文说明"}'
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
    return sys_prompt, json.dumps(payload, ensure_ascii=False, indent=2)
