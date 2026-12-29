"""面向媒体库守护大模型的只读决策辅助工具（查询 TMDB 分集、种子文件清单、已入库记录、现行识别词与规则实测）。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import json
import threading
import time
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from .guard_rules import (
    SimulationResult,
    TmdbEpisodeInfo,
    parse_mp_rule_syntax,
    parse_season_number,
    parse_year_from_media_path,
    sanitize_secret_text,
)

DEFAULT_MAX_ROUNDS = 5
DEFAULT_MAX_TOTAL_CALLS = 10
DEFAULT_MAX_PARALLEL_PER_TURN = 3


def _dump_compact_json(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def _extract_tool_calls(response: Any) -> List[Dict[str, Any]]:
    raw_calls = getattr(response, "tool_calls", None)
    if not raw_calls and isinstance(response, Mapping):
        raw_calls = response.get("tool_calls")
    if not isinstance(raw_calls, (list, tuple)):
        return []
    out: List[Dict[str, Any]] = []
    for idx, call in enumerate(raw_calls):
        if isinstance(call, Mapping):
            cid = str(call.get("id") or f"call_{idx}")
            cname = str(call.get("name") or "").strip()
            cargs = call.get("args")
        else:
            cid = str(getattr(call, "id", "") or f"call_{idx}")
            cname = str(getattr(call, "name", "") or "").strip()
            cargs = getattr(call, "args", None)
        if not cname:
            continue
        if isinstance(cargs, str):
            try:
                parsed = json.loads(cargs)
                cargs = parsed if isinstance(parsed, dict) else {}
            except ValueError:
                cargs = {}
        elif not isinstance(cargs, dict):
            cargs = {}
        out.append({"id": cid, "name": cname, "args": cargs})
    return out


def _extract_response_text(response: Any, extract_text_fn: Optional[Callable[[Any], str]] = None) -> str:
    content = getattr(response, "content", response)
    if callable(extract_text_fn):
        try:
            return str(extract_text_fn(content) or "").strip()
        except Exception:  # noqa: BLE001
            pass
    if isinstance(content, list):
        parts: List[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, Mapping) and block.get("type") == "text":
                parts.append(str(block.get("text") or ""))
        return "\n".join(p for p in parts if p).strip()
    return str(content or "").strip()


@dataclass
class ToolLoopResult:
    content: str = ""
    tool_supported: bool = True
    rounds_used: int = 0
    tool_calls_used: int = 0
    error: str = ""


class GuardToolRuntime:
    """严格只读的大模型决策辅助工具运行时，带总次数上限与紧凑输出截断。"""

    def __init__(
        self,
        *,
        fetch_tmdb_episodes: Callable[[int, int], List[TmdbEpisodeInfo]],
        search_tmdb_tv: Callable[[str], List[Dict[str, Any]]],
        list_torrent_files: Callable[[str, str], List[str]],
        list_show_transfers: Callable[[int], List[Dict[str, Any]]],
        read_custom_rules: Callable[[], List[str]],
        simulate_rule: Callable[[str, str], SimulationResult],
        default_download_hash: str = "",
        default_downloader: str = "",
        max_total_calls: int = DEFAULT_MAX_TOTAL_CALLS,
    ) -> None:
        self._fetch_tmdb_episodes = fetch_tmdb_episodes
        self._search_tmdb_tv = search_tmdb_tv
        self._list_torrent_files = list_torrent_files
        self._list_show_transfers = list_show_transfers
        self._read_custom_rules = read_custom_rules
        self._simulate_rule = simulate_rule
        self._default_download_hash = default_download_hash
        self._default_downloader = default_downloader
        self._max_total_calls = max(1, max_total_calls)
        self._lock = threading.Lock()
        self._calls_used = 0

    @property
    def calls_used(self) -> int:
        with self._lock:
            return self._calls_used

    def _consume_budget(self) -> bool:
        with self._lock:
            if self._calls_used >= self._max_total_calls:
                return False
            self._calls_used += 1
            return True

    def dispatch_sync(self, name: str, args: Dict[str, Any]) -> str:
        if not self._consume_budget():
            return _dump_compact_json({"status": "budget_exhausted", "message": "已达只读工具调用上限，请直接输出最终 JSON"})
        try:
            if name == "get_tmdb_season_episodes":
                return self._tool_get_tmdb_season_episodes(args)
            if name == "search_tmdb_tv":
                return self._tool_search_tmdb_tv(args)
            if name == "list_torrent_files":
                return self._tool_list_torrent_files(args)
            if name == "list_recent_show_transfers":
                return self._tool_list_recent_show_transfers(args)
            if name == "get_existing_custom_rules":
                return self._tool_get_existing_custom_rules(args)
            if name == "test_custom_rule":
                return self._tool_test_custom_rule(args)
            return _dump_compact_json({"error": f"未知工具：{name}"})
        except Exception as exc:  # noqa: BLE001
            return _dump_compact_json({"error": sanitize_secret_text(str(exc))[:160]})

    def _tool_get_tmdb_season_episodes(self, args: Dict[str, Any]) -> str:
        raw_tid = args.get("tmdb_id")
        raw_season = args.get("season") if args.get("season") is not None else 1
        if isinstance(raw_tid, bool) or isinstance(raw_season, bool):
            return _dump_compact_json({"error": "tmdb_id 或 season 参数无效"})
        try:
            tmdb_id = int(raw_tid or 0)
            season = int(raw_season)
        except (TypeError, ValueError):
            return _dump_compact_json({"error": "tmdb_id 或 season 参数无效"})
        if tmdb_id <= 0 or season < 0 or season > 50:
            return _dump_compact_json({"error": "tmdb_id 或 season 超出有效范围"})
        eps = self._fetch_tmdb_episodes(tmdb_id, season)
        if not eps:
            return _dump_compact_json({"tmdb_id": tmdb_id, "season": season, "episode_count": 0, "episodes": []})
        # 超过 50 集时优先保留前 15 集 + 末尾 15 集 + 最多 30 条跨年边界集，绝不截断最新集数
        if len(eps) <= 50:
            picked = eps
        else:
            head_tail = set(range(15)) | set(range(len(eps) - 15, len(eps)))
            boundary: List[int] = []
            for idx in range(1, len(eps)):
                y1 = eps[idx - 1].air_date[:4]
                y2 = eps[idx].air_date[:4]
                if y1 and y2 and y1 != y2:
                    if (idx - 1) not in head_tail and (idx - 1) not in boundary:
                        boundary.append(idx - 1)
                    if idx not in head_tail and idx not in boundary:
                        boundary.append(idx)
            indices = head_tail | set(boundary[:30])
            picked = [eps[i] for i in sorted(indices)]
        return _dump_compact_json(
            {
                "tmdb_id": tmdb_id,
                "season": season,
                "episode_count": len(eps),
                "episodes": [
                    {"ep": e.episode_number, "air_date": e.air_date, "name": e.name[:30]}
                    for e in picked
                ],
            }
        )

    def _tool_search_tmdb_tv(self, args: Dict[str, Any]) -> str:
        query = str(args.get("query") or "").strip()
        if not query:
            return _dump_compact_json({"error": "query 不能为空"})
        results = self._search_tmdb_tv(query)[:6]
        return _dump_compact_json({"query": query, "results": results})

    def _tool_list_torrent_files(self, args: Dict[str, Any]) -> str:
        dl_hash = str(args.get("download_hash") or self._default_download_hash or "").strip()
        downloader = str(args.get("downloader") or self._default_downloader or "").strip()
        if not dl_hash:
            return _dump_compact_json({"files": [], "note": "当前任务无种子哈希"})
        files = self._list_torrent_files(dl_hash, downloader)
        return _dump_compact_json({"total_files": len(files), "sample_files": files[:25]})

    def _tool_list_recent_show_transfers(self, args: Dict[str, Any]) -> str:
        raw_tid = args.get("tmdb_id")
        if isinstance(raw_tid, bool):
            return _dump_compact_json({"error": "tmdb_id 无效"})
        try:
            tmdb_id = int(raw_tid or 0)
        except (TypeError, ValueError):
            return _dump_compact_json({"error": "tmdb_id 无效"})
        if tmdb_id <= 0:
            return _dump_compact_json({"error": "tmdb_id 必须为正整数"})
        rows = self._list_show_transfers(tmdb_id)
        by_season: Dict[int, Dict[str, Any]] = {}
        for r in rows:
            s_no = parse_season_number(r.get("seasons"))
            if s_no is None:
                continue
            bucket = by_season.setdefault(s_no, {"season": s_no, "count": 0, "years": set(), "samples": []})
            bucket["count"] += 1
            yr = parse_year_from_media_path(str(r.get("src") or ""))
            if yr:
                bucket["years"].add(yr)
            src = str(r.get("src") or "").strip().replace("\\", "/")
            if src and len(bucket["samples"]) < 3:
                bucket["samples"].append(src.rsplit("/", 1)[-1][:100])
        summary = [
            {
                "season": b["season"],
                "count": b["count"],
                "years": sorted(b["years"]),
                "samples": b["samples"],
            }
            for _k, b in sorted(by_season.items())
        ]
        return _dump_compact_json({"tmdb_id": tmdb_id, "seasons_in_library": summary})

    def _tool_get_existing_custom_rules(self, args: Dict[str, Any]) -> str:
        keyword = str(args.get("keyword") or "").strip().lower()
        rules = self._read_custom_rules()
        matched: List[str] = []
        for line in rules:
            s = str(line or "").strip()
            if not s or s.startswith("#"):
                continue
            if not keyword or keyword in s.lower():
                matched.append(s)
            if len(matched) >= 15:
                break
        return _dump_compact_json({"total_rules": len(rules), "matched": matched})

    def _tool_test_custom_rule(self, args: Dict[str, Any]) -> str:
        rule = str(args.get("rule") or "").strip()
        raw_samples = args.get("sample_filenames")
        if not isinstance(raw_samples, list) or not raw_samples:
            return _dump_compact_json({"valid": False, "error": "sample_filenames 必须为非空字符串数组"})
        parsed, err = parse_mp_rule_syntax(rule)
        if err or parsed is None:
            return _dump_compact_json({"valid": False, "syntax_error": err or "规则语法无效"})
        results = []
        for fn in raw_samples[:5]:
            s_fn = str(fn or "").strip()
            if not s_fn:
                continue
            sim = self._simulate_rule(parsed.raw, s_fn)
            results.append(
                {
                    "input": s_fn,
                    "output": sim.prepared_title,
                    "season": sim.season,
                    "episode": sim.begin_episode,
                    "applied": bool(sim.applied_words),
                    "error": sim.error,
                }
            )
        return _dump_compact_json({"valid": True, "offset_value": parsed.offset_value, "results": results})


def _build_tool_definitions() -> List[Dict[str, Any]]:
    """构造与 OpenAI / LangChain `bind_tools` 兼容的标准工具 JSON Schema（不强依赖 pydantic）。"""
    return [
        {
            "type": "function",
            "function": {
                "name": "get_tmdb_season_episodes",
                "description": "查询指定 TMDB 剧集某一季的分集编号、首播日期与集名，用于核实合并季断层或确认真实总集数。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "tmdb_id": {"type": "integer", "description": "TMDB 剧集 ID"},
                        "season": {"type": "integer", "description": "季号（如 0、1、2）"},
                    },
                    "required": ["tmdb_id", "season"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "search_tmdb_tv",
                "description": "按剧名搜索 TMDB 剧集列表，用于核查种子是否实际属于同名续作、翻拍或独立条目。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "搜索关键词（中英文剧名）"},
                    },
                    "required": ["query"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "list_torrent_files",
                "description": "查看当前下载种子内部包含的实际视频文件名（前 25 个），用于判断真实季号与集数范围。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "download_hash": {"type": "string", "description": "可选，留空自动使用当前种子哈希"},
                        "downloader": {"type": "string", "description": "可选，留空自动使用当前下载器"},
                    },
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "list_recent_show_transfers",
                "description": "查看本剧近期已整理入库的各季记录、源片年份与文件样本，判断是否会发生跨季覆盖。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "tmdb_id": {"type": "integer", "description": "TMDB 剧集 ID"},
                    },
                    "required": ["tmdb_id"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "get_existing_custom_rules",
                "description": "查询 MoviePilot 现行自定义识别词中含指定关键词的规则，参考写法并避免重复。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "keyword": {"type": "string", "description": "剧名或发布组关键词"},
                    },
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "test_custom_rule",
                "description": "使用 MoviePilot 真实识别词引擎试跑候选规则，核对语法、季号与集数偏移输出是否准确。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "rule": {"type": "string", "description": "单条 MoviePilot 自定义识别词规则"},
                        "sample_filenames": {
                            "type": "array",
                            "items": {"type": "string"},
                            "description": "待试跑的种子名或文件名列表（1~5 条）",
                        },
                    },
                    "required": ["rule", "sample_filenames"],
                },
            },
        },
    ]


async def run_tool_assisted_review(
    llm: Any,
    sys_prompt: str,
    user_prompt: str,
    runtime: GuardToolRuntime,
    *,
    extract_text_fn: Optional[Callable[[Any], str]] = None,
    stop_event: Optional[threading.Event] = None,
    max_rounds: int = DEFAULT_MAX_ROUNDS,
    turn_timeout: float = 45.0,
    total_timeout: float = 110.0,
    tool_timeout: float = 12.0,
) -> ToolLoopResult:
    """
    执行有界多轮只读工具辅助决策循环：
    - 全程保持 bound_llm（兼容 Anthropic/Bedrock/Gemini 协议），每条 tool_call 一一对应 ToolMessage；
    - 若模型或网关不支持 bind_tools 或首轮报错，返回 tool_supported=False 由调用方无缝降级至单轮直出。
    """
    if not hasattr(llm, "bind_tools"):
        return ToolLoopResult(tool_supported=False, error="模型实例不支持 bind_tools")

    try:
        bound_llm = llm.bind_tools(_build_tool_definitions())
    except Exception as exc:  # noqa: BLE001
        return ToolLoopResult(tool_supported=False, error=f"bind_tools 失败：{sanitize_secret_text(str(exc))[:80]}")

    try:
        from langchain_core.messages import HumanMessage, SystemMessage, ToolMessage

        use_lc_msgs = True
        messages: List[Any] = [SystemMessage(content=sys_prompt), HumanMessage(content=user_prompt)]
    except ImportError:
        use_lc_msgs = False
        messages = [
            {"role": "system", "content": sys_prompt},
            {"role": "user", "content": user_prompt},
        ]

    deadline = time.monotonic() + max(20.0, total_timeout)
    total_rounds = max(2, max_rounds)
    rounds_used = 0

    for round_idx in range(total_rounds):
        if stop_event is not None and stop_event.is_set():
            return ToolLoopResult(tool_supported=True, rounds_used=rounds_used, tool_calls_used=runtime.calls_used, error="收到停止信号")

        rem_total = deadline - time.monotonic()
        if rem_total <= 4.0:
            break

        is_final_forced = (round_idx == total_rounds - 1) or (round_idx > 0 and rem_total < 20.0)
        if is_final_forced:
            nudge = "资料核查阶段已结束，请不要再调用工具，立即严格按约定格式输出最终 JSON 对象。"
            messages.append(HumanMessage(content=nudge) if use_lc_msgs else {"role": "user", "content": nudge})

        call_timeout = min(turn_timeout, max(8.0, rem_total))
        try:
            response = await asyncio.wait_for(bound_llm.ainvoke(messages), timeout=call_timeout)
        except Exception as exc:  # noqa: BLE001
            if round_idx == 0:
                return ToolLoopResult(tool_supported=False, error=f"首轮工具调用失败：{sanitize_secret_text(str(exc))[:80]}")
            return ToolLoopResult(
                tool_supported=True,
                rounds_used=rounds_used,
                tool_calls_used=runtime.calls_used,
                error=f"第 {round_idx + 1} 轮调用失败：{sanitize_secret_text(str(exc))[:80]}",
            )

        rounds_used += 1
        tool_calls = _extract_tool_calls(response)
        if not tool_calls or is_final_forced:
            text = _extract_response_text(response, extract_text_fn)
            return ToolLoopResult(
                content=text,
                tool_supported=True,
                rounds_used=rounds_used,
                tool_calls_used=runtime.calls_used,
                error="" if text else "终轮未输出有效文本",
            )

        messages.append(response)

        async def _exec_call(idx: int, call_obj: Dict[str, Any]) -> Tuple[str, str]:
            cid = call_obj["id"]
            cname = call_obj["name"]
            cargs = call_obj["args"]
            if idx >= DEFAULT_MAX_PARALLEL_PER_TURN:
                return cid, _dump_compact_json({"status": "skipped", "message": "单轮并行调用超过上限"})
            rem = deadline - time.monotonic()
            if rem <= 3.0:
                return cid, _dump_compact_json({"status": "timeout", "message": "时间预算不足"})
            try:
                out = await asyncio.wait_for(
                    asyncio.to_thread(runtime.dispatch_sync, cname, cargs),
                    timeout=min(tool_timeout, max(3.0, rem - 2.0)),
                )
                return cid, out
            except asyncio.TimeoutError:
                return cid, _dump_compact_json({"status": "timeout", "message": f"工具 {cname} 超时"})
            except Exception as exc:  # noqa: BLE001
                return cid, _dump_compact_json({"error": sanitize_secret_text(str(exc))[:120]})

        results = await asyncio.gather(*(_exec_call(i, c) for i, c in enumerate(tool_calls)))
        for cid, content_str in results:
            if use_lc_msgs:
                messages.append(ToolMessage(content=content_str, tool_call_id=cid))
            else:
                messages.append({"role": "tool", "tool_call_id": cid, "content": content_str})

    return ToolLoopResult(
        content="",
        tool_supported=True,
        rounds_used=rounds_used,
        tool_calls_used=runtime.calls_used,
        error="工具循环达到上限仍未产出最终回复",
    )
