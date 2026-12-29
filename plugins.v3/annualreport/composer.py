"""MoviePilot v3 native runtime tool-calling Two-Stage Report Composer.

Architecture:
- Reuses MoviePilot's host LLM (`LLMHelper.get_llm(streaming=False, thinking_level="auto")`)
  on `main_loop_registry.current` (zero duplicate API keys, never hardcodes temperature,
  always closes LLM in `finally`).
- Stage 1 (Brainstorm + Runtime Tool Calling): Pre-injects deterministic `FactBundle`
  and equips the model with read-only deep-dive tools via LangChain `bind_tools`
  (`get_day_diary`, `get_work_timeline`, `search_sessions`, `get_taste_breakdown`)
  to investigate real dates/timelines and output `EditorialBrief` JSON.
- Stage 2 (Storyboard Composer): Takes `EditorialBrief` + locked `FactBundle` + Stage 1
  findings and outputs complete dynamic `Storyboard` JSON.
- Graceful 3-tier degradation:
  1. `bind_tools` unsupported -> seamless 1-shot Stage 1/2 fallback with FactBundle.
  2. Host LLM failure / timeout -> circuit breaker short-circuits remaining calls.
  3. Pure deterministic Jinja2 static report fallback (zero crash, always produces HTML).
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import os
from pathlib import Path
import re
import tempfile
import threading
import time
from typing import Any, Callable, Coroutine, Dict, List, Mapping, Optional, Sequence, Tuple, TypeVar

from .report_tools import ReportToolbox

_T = TypeVar("_T")

STAGE1_PROMPT_VERSION = "mp_stage1_v2"
STAGE2_PROMPT_VERSION = "mp_stage2_v3"

_BANNED_REPORT_PHRASES: Tuple[str, ...] = (
    "光影之旅", "视觉盛宴", "心灵栖息地", "时光荏苒",
    "下单", "采买", "结账", "分账单", "带货", "蹭车", "白嫖",
    "冷宫", "巨无霸", "强迫症", "搬运", "主理人", "下钻", "续命", "自首", "嘴硬", "吃灰",
)

VALID_MOODS = ("midnight_gold", "cinema_amber", "noir_rose", "emerald_slate", "violet_dusk")

CREATIVE_WIDGETS_COMMON = (
    "freshness_archaeology",
    "device_receipts",
    "behavior_forensics",
    "constellation_map",
    "next_prescription",
    "self_quiz",
    "share_card",
)

MAIN_USER_WIDGETS = (
    "cinema_ticket", "trait_spectrum", "fun_equivalents",
    "keyword_trio", "spotlight", "diary_timeline", "heatmap", "monthly_chart",
    "hourly_clock", "weekday_chart", "curated_gallery", "ranking_bars",
    "people_wall", "contrast_facts", "milestones_strip", "mp_user_closure",
) + CREATIVE_WIDGETS_COMMON

_USER_ONLY_WIDGETS = {"mp_user_closure", "self_quiz"}

MAIN_GLOBAL_WIDGETS = tuple(w for w in MAIN_USER_WIDGETS if w not in _USER_ONLY_WIDGETS) + (
    "concurrent_gantt", "mp_ops_pipeline", "findings_ops", "shared_overlap",
    "library_health", "awards_grid", "leaderboard",
)

EMBY18_USER_WIDGETS = (
    "cinema_ticket", "trait_spectrum", "fun_equivalents",
    "keyword_trio", "spotlight", "diary_timeline", "heatmap", "monthly_chart",
    "hourly_clock", "weekday_chart", "duration_chart", "funnel_card",
    "curated_gallery", "actress_wall", "ranking_bars", "contrast_facts", "milestones_strip",
) + CREATIVE_WIDGETS_COMMON

EMBY18_GLOBAL_WIDGETS = tuple(w for w in EMBY18_USER_WIDGETS if w not in _USER_ONLY_WIDGETS) + (
    "findings_ops", "shared_overlap", "library_health", "leaderboard",
)

VALID_DIMENSIONS_MAIN = ("genres", "categories", "decades", "devices")
VALID_DIMENSIONS_18 = ("xp_genres", "studios", "version_prefs", "decades", "devices")

STAGE1_DEEP_TOOLS = {"get_day_diary", "get_work_timeline", "search_sessions", "get_taste_breakdown"}

# Text sanitization helpers (zero emoji, zero markdown, plain Chinese)
_EMOJI_RE = re.compile(
    "["
    "\U0001F300-\U0001F9FF"
    "\U0001FA00-\U0001FAFF"
    "\U00002600-\U000027BF"
    "\U0000FE0F"
    "]+",
    flags=re.UNICODE,
)
_MD_DECOR_RE = re.compile(r"[`*_#>]+")


def _flatten_to_plain_text(val: Any) -> str:
    """Safely turn str / dict / list LLM outputs into clean Chinese prose (never raw Python repr)."""
    if val is None:
        return ""
    if isinstance(val, str):
        return val
    if isinstance(val, Mapping):
        label = str(val.get("label") or val.get("title") or val.get("name") or val.get("key") or "").strip()
        value = str(val.get("value") or val.get("val") or val.get("stat") or "").strip()
        detail = str(
            val.get("detail")
            or val.get("caption")
            or val.get("note")
            or val.get("desc")
            or val.get("description")
            or val.get("sub")
            or val.get("text")
            or val.get("fact")
            or val.get("content")
            or ""
        ).strip()
        if label and value and detail:
            return f"{label}：{value}（{detail.rstrip('。')}）"
        if label and value:
            return f"{label}：{value}"
        if label and detail:
            return f"{label}：{detail}"
        if value and detail:
            return f"{value}（{detail.rstrip('。')}）"
        left = str(val.get("left") or val.get("before") or "").strip()
        right = str(val.get("right") or val.get("after") or "").strip()
        if left and right:
            return f"{left} 对比 {right}"
        parts = [_flatten_to_plain_text(v).strip() for v in val.values() if v not in (None, "", [], {})]
        return " · ".join(p for p in parts if p)
    if isinstance(val, (list, tuple)):
        parts = [_flatten_to_plain_text(x).strip() for x in val if x not in (None, "", [], {})]
        return "、".join(p for p in parts if p)
    return str(val)


def _clean_text(val: Any, max_len: int, *, append_period: bool = True) -> str:
    s = _flatten_to_plain_text(val).replace("\r", " ").replace("\n", " ")
    s = _EMOJI_RE.sub("", s)
    s = _MD_DECOR_RE.sub("", s)
    s = re.sub(r"\s+", " ", s).strip()
    if not s:
        return ""
    if len(s) > max_len:
        s = s[: max(1, max_len - 1)].rstrip("，,、;；:： ")
        if append_period and s and s[-1] not in "。！？.!?…":
            s += "。"
    return s


def _clean_str_list(val: Any, limit: int = 3, max_len: int = 120) -> List[str]:
    if not isinstance(val, list):
        return []
    out: List[str] = []
    for item in val:
        cleaned = _clean_text(item, max_len)
        if cleaned and cleaned not in out:
            out.append(cleaned)
        if len(out) >= limit:
            break
    return out


def _clean_keywords(val: Any) -> List[Dict[str, str]]:
    if not isinstance(val, list):
        return []
    out: List[Dict[str, str]] = []
    for it in val[:3]:
        if not isinstance(it, dict):
            continue
        w = _clean_text(it.get("word"), 10, append_period=False)
        d = _clean_text(it.get("desc"), 42, append_period=False)
        if w and d:
            out.append({"word": w, "desc": d})
    return out


def _first_present(mapping: Mapping[str, Any], *keys: str) -> Any:
    """Return the first non-None, non-empty-string value (preserving numeric 0 / 0.0)."""
    for k in keys:
        v = mapping.get(k)
        if v is None:
            continue
        if isinstance(v, str) and not v.strip():
            continue
        return v
    return None


def _clean_findings(val: Any) -> List[Dict[str, str]]:
    if not isinstance(val, list):
        return []
    out: List[Dict[str, str]] = []
    for it in val[:4]:
        if not isinstance(it, dict):
            continue
        t = _clean_text(it.get("title"), 24, append_period=False)
        m_raw = _first_present(it, "metric", "stat", "value")
        m = _clean_text(m_raw, 20, append_period=False) if m_raw is not None else ""
        b = _clean_text(it.get("body"), 64)
        if t and (b or m):
            item: Dict[str, str] = {"title": t, "body": b}
            if m:
                item["metric"] = m
            out.append(item)
    return out


_METRIC_LINE_RE = re.compile(
    r"^([^：:]{2,18}?)(?:：\s*|(?<!\d):\s*)([^\s（(]+(?:\s+[A-Za-z%℃°\u4e00-\u9fff/]{1,8})?)(?:\s*[（(]([^）)]{1,36})[）)])?$"
)


def _clean_contrast_facts(val: Any, limit: int = 4) -> List[Dict[str, Any]]:
    """Normalize contrast_facts into structured visual UI cards (compare bar / metric tile / short note)."""
    if not isinstance(val, list):
        return []
    out: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for raw in val:
        if len(out) >= limit:
            break
        item: Optional[Dict[str, Any]] = None
        if isinstance(raw, Mapping):
            l_lbl = _clean_text(raw.get("left_label"), 14, append_period=False)
            r_lbl = _clean_text(raw.get("right_label"), 14, append_period=False)
            l_raw = _first_present(raw, "left_val", "left", "before")
            r_raw = _first_present(raw, "right_val", "right", "after")
            l_val = _clean_text(l_raw, 20, append_period=False) if l_raw is not None else ""
            r_val = _clean_text(r_raw, 20, append_period=False) if r_raw is not None else ""
            if (l_lbl or l_val) and (r_lbl or r_val):
                pct_raw = raw.get("left_pct")
                left_pct: Optional[int] = None
                if pct_raw is not None and not isinstance(pct_raw, bool):
                    try:
                        pct_in = pct_raw.strip().rstrip("%").strip() if isinstance(pct_raw, str) else pct_raw
                        pct_f = float(pct_in)
                        if math.isfinite(pct_f):
                            left_pct = max(8, min(92, int(round(pct_f))))
                    except (TypeError, ValueError, OverflowError):
                        left_pct = None
                item = {
                    "mode": "compare",
                    "label": _clean_text(_first_present(raw, "label", "title"), 18, append_period=False) or "核心对比",
                    "left_label": l_lbl or "左侧",
                    "left_val": l_val if l_val != "" else (l_lbl or "0"),
                    "right_label": r_lbl or "右侧",
                    "right_val": r_val if r_val != "" else (r_lbl or "0"),
                    "left_pct": left_pct if left_pct is not None else 50,
                }
            else:
                lbl = _clean_text(_first_present(raw, "label", "title", "name", "key"), 18, append_period=False)
                val_raw = _first_present(raw, "value", "val", "stat")
                val_s = _clean_text(val_raw, 24, append_period=False) if val_raw is not None else ""
                det_raw = _first_present(raw, "detail", "sub", "note", "caption", "desc")
                det = _clean_text(det_raw, 38, append_period=False) if det_raw is not None else ""
                delta_raw = _first_present(raw, "delta", "change", "badge")
                delta = _clean_text(delta_raw, 16, append_period=False) if delta_raw is not None else ""
                if lbl and val_s != "":
                    item = {"mode": "metric", "label": lbl, "value": val_s, "detail": det, "delta": delta}
                else:
                    txt = _clean_text(raw, 54, append_period=False)
                    if txt:
                        item = {"mode": "note", "text": txt}
        else:
            txt = _clean_text(raw, 64, append_period=False)
            if txt:
                m = _METRIC_LINE_RE.match(txt)
                if (
                    m
                    and not re.fullmatch(r"[\d\s.\-]+", m.group(1).strip())
                    and re.search(r"\d", m.group(2))
                    and len(m.group(2).strip()) <= 24
                ):
                    item = {
                        "mode": "metric",
                        "label": m.group(1).strip(),
                        "value": m.group(2).strip(),
                        "detail": (m.group(3) or "").strip(),
                        "delta": "",
                    }
                else:
                    item = {"mode": "note", "text": _clean_text(txt, 54, append_period=False)}
        if not item:
            continue
        sig = json.dumps(item, ensure_ascii=False, sort_keys=True)
        if sig not in seen:
            seen.add(sig)
            out.append(item)
    return out


def _clean_note_map(val: Any, max_len: int = 64) -> Dict[str, str]:
    if not isinstance(val, dict):
        return {}
    out: Dict[str, str] = {}
    for k, v in val.items():
        ks = str(k or "").strip()
        vs = _clean_text(v, max_len)
        if ks and vs:
            out[ks] = vs
    return out


def _extract_json_object(text: str) -> Optional[Dict[str, Any]]:
    raw = (text or "").strip()
    if not raw:
        return None
    # Strip fenced markdown blocks if present
    fenced = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", raw, re.S | re.I)
    if fenced:
        raw = fenced.group(1).strip()
    try:
        obj = json.loads(raw)
        if isinstance(obj, dict):
            return obj
    except Exception:
        pass
    # Brace-balanced scan fallback
    start = raw.find("{")
    while start != -1:
        depth = 0
        in_str = False
        esc = False
        for i in range(start, len(raw)):
            ch = raw[i]
            if in_str:
                if esc:
                    esc = False
                elif ch == "\\":
                    esc = True
                elif ch == '"':
                    in_str = False
            else:
                if ch == '"':
                    in_str = True
                elif ch == "{":
                    depth += 1
                elif ch == "}":
                    depth -= 1
                    if depth == 0:
                        try:
                            obj = json.loads(raw[start : i + 1])
                            if isinstance(obj, dict):
                                return obj
                        except Exception:
                            break
        start = raw.find("{", start + 1)
    return None


def _extract_lc_text(response: Any, extract_fn: Optional[Callable[[Any], str]] = None) -> str:
    content = getattr(response, "content", response)
    if extract_fn is not None:
        try:
            return str(extract_fn(content) or "").strip()
        except Exception:
            pass
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        parts: List[str] = []
        for blk in content:
            if isinstance(blk, str):
                parts.append(blk)
            elif isinstance(blk, Mapping) and blk.get("type") == "text":
                parts.append(str(blk.get("text") or ""))
        return "\n".join(p for p in parts if p).strip()
    return str(content or "").strip()


def _extract_tool_calls(response: Any) -> List[Dict[str, Any]]:
    raw_calls = getattr(response, "tool_calls", None)
    if not raw_calls and isinstance(getattr(response, "additional_kwargs", None), dict):
        raw_calls = response.additional_kwargs.get("tool_calls")
    out: List[Dict[str, Any]] = []
    for idx, tc in enumerate(raw_calls or []):
        if isinstance(tc, Mapping):
            name = str(tc.get("name") or (tc.get("function") or {}).get("name") or "").strip()
            cid = str(tc.get("id") or f"call_{idx}")
            args = tc.get("args")
            if args is None and isinstance(tc.get("function"), Mapping):
                args = tc["function"].get("arguments")
            if isinstance(args, str):
                try:
                    args = json.loads(args)
                except Exception:
                    args = {}
            if name:
                out.append({"id": cid, "name": name, "args": args if isinstance(args, dict) else {}})
    return out


def _build_lc_deep_tools(toolbox: ReportToolbox) -> List[Any]:
    """Build LangChain StructuredTools for Stage 1 deep-dive investigation."""
    from langchain_core.tools import StructuredTool
    from pydantic import BaseModel, Field

    class DayDiaryArgs(BaseModel):
        date_str: str = Field(description="日期，格式 YYYY-MM-DD")
        limit: int = Field(default=30, description="最多返回条数（默认 30）")

    class WorkTimelineArgs(BaseModel):
        query: str = Field(description="作品名或番号，例如 凡人修仙传 或 IPX-580")

    class SearchSessionsArgs(BaseModel):
        month: Optional[int] = Field(default=None, description="可选，1-12 指定月份")
        hour_min: Optional[int] = Field(default=None, description="可选，0-23 起始小时")
        hour_max: Optional[int] = Field(default=None, description="可选，0-23 结束小时")
        keyword: Optional[str] = Field(default=None, description="可选，片名/番号/演员关键词")
        min_minutes: Optional[float] = Field(default=None, description="可选，最低单次时长（分钟）")
        sort_by: str = Field(default="duration", description="排序方式：duration / date_asc / date_desc")
        limit: int = Field(default=12, description="最多返回条数（1-25）")

    class TasteArgs(BaseModel):
        dimension: str = Field(description="维度名称，如 genres/categories/actors/directors/decades/devices/top_series/top_movies/actresses/studios/xp_genres")

    def _call(name: str, **kwargs: Any) -> str:
        res = toolbox.call_tool(name, kwargs)
        raw = json.dumps(res, ensure_ascii=False, separators=(",", ":"))
        return raw[:4800]

    return [
        StructuredTool.from_function(
            func=lambda date_str, limit=30: _call("get_day_diary", date_str=date_str, limit=limit),
            name="get_day_diary",
            description="查询某一天的完整逐条观影日记（时间、作品、时长、设备），用于确认真实日期故事并挂载 diary_timeline。",
            args_schema=DayDiaryArgs,
        ),
        StructuredTool.from_function(
            func=lambda query: _call("get_work_timeline", query=query),
            name="get_work_timeline",
            description="追踪某部电影、剧集或番号全年完整的观看轨迹（开看日、收官日、断更间隔、月度分布）。",
            args_schema=WorkTimelineArgs,
        ),
        StructuredTool.from_function(
            func=lambda month=None, hour_min=None, hour_max=None, keyword=None, min_minutes=None, sort_by="duration", limit=12: _call(
                "search_sessions",
                month=month,
                hour_min=hour_min,
                hour_max=hour_max,
                keyword=keyword,
                min_minutes=min_minutes,
                sort_by=sort_by,
                limit=limit,
            ),
            name="search_sessions",
            description="按月份、小时区间、关键词或最小时长筛选真实播放记录，用于深挖峰值月、深夜观影或长片马拉松。",
            args_schema=SearchSessionsArgs,
        ),
        StructuredTool.from_function(
            func=lambda dimension: _call("get_taste_breakdown", dimension=dimension),
            name="get_taste_breakdown",
            description="按指定维度拉取详细排行数据。",
            args_schema=TasteArgs,
        ),
    ]


LLM_THINKING_LEVELS: Tuple[str, ...] = ("auto", "off", "minimal", "low", "medium", "high", "max", "xhigh")
LLM_THINKING_ITEMS: List[Dict[str, str]] = [
    {"title": "自动（推荐）", "value": "auto"},
    {"title": "关闭思考（off）", "value": "off"},
    {"title": "极低（minimal）", "value": "minimal"},
    {"title": "低（low）", "value": "low"},
    {"title": "中（medium）", "value": "medium"},
    {"title": "高（high）", "value": "high"},
    {"title": "最高（max）", "value": "max"},
    {"title": "超高（xhigh）", "value": "xhigh"},
]


def normalize_llm_model(value: Any) -> str:
    """兼容 VCombobox 字符串与 {title, value} 对象，提取干净的模型 ID。"""
    if isinstance(value, dict):
        raw = value.get("value") or value.get("title") or ""
    elif value is None or isinstance(value, bool):
        raw = ""
    else:
        raw = str(value)
    return str(raw).strip()


def normalize_thinking_level(value: Any) -> str:
    """规范化大模型思考档位，无效或留空时回退 auto（避免静默落为 off）。"""
    norm = str(value or "").strip().lower()
    return norm if norm in LLM_THINKING_LEVELS else "auto"


class HostLLMRunner:
    """Thread-safe bridge invoking MoviePilot host LLMHelper with runtime tool calling & circuit breaker."""

    def __init__(
        self,
        *,
        llm_factory: Optional[Callable[[], Coroutine[Any, Any, Tuple[Any, Callable[[Any], str], Callable[[Any], Coroutine[Any, Any, None]]]]]] = None,
        stop_event: Optional[threading.Event] = None,
        turn_timeout: float = 180.0,
        llm_model: Optional[str] = None,
        llm_thinking_level: str = "auto",
    ) -> None:
        self._llm_factory = llm_factory
        self._stop_event = stop_event
        self._turn_timeout = turn_timeout
        self._llm_model = normalize_llm_model(llm_model)
        self._llm_thinking_level = normalize_thinking_level(llm_thinking_level)
        self._lock = threading.Lock()
        self._aborted = False
        self._consecutive_errors = 0
        self._model_label = self._llm_model or "mp_host_llm"

    @property
    def model_label(self) -> str:
        return self._model_label

    @property
    def aborted(self) -> bool:
        with self._lock:
            return self._aborted

    @staticmethod
    def _run_coro_sync(coro: Coroutine[Any, Any, _T], *, timeout: float) -> _T:
        main_loop = None
        try:
            from app.runtime.loop import main_loop_registry

            cand = main_loop_registry.current
            if cand is not None and cand.is_running() and not cand.is_closed():
                main_loop = cand
        except Exception:
            main_loop = None

        running_loop = None
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        if main_loop is not None and running_loop is not main_loop:
            fut = asyncio.run_coroutine_threadsafe(coro, main_loop)
            try:
                return fut.result(timeout=timeout)
            except Exception:
                fut.cancel()
                raise
        if running_loop is None:
            return asyncio.run(asyncio.wait_for(coro, timeout=timeout))
        pool = ThreadPoolExecutor(max_workers=1)
        fut = pool.submit(asyncio.run, asyncio.wait_for(coro, timeout=timeout))
        try:
            return fut.result(timeout=timeout + 0.5)
        except Exception:
            fut.cancel()
            raise
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

    async def _acquire_host_llm(self) -> Tuple[Any, Callable[[Any], str], Callable[[Any], Coroutine[Any, Any, None]]]:
        if self._llm_factory is not None:
            return await self._llm_factory()
        from app.agent.llm.helper import LLMHelper

        llm_kwargs: Dict[str, Any] = {
            "streaming": False,
            "thinking_level": self._llm_thinking_level,
        }
        if self._llm_model:
            llm_kwargs["model"] = self._llm_model
        llm = await LLMHelper.get_llm(**llm_kwargs)
        mname = str(
            getattr(llm, "model_name", None)
            or getattr(llm, "model", None)
            or self._llm_model
            or "mp_host_llm"
        )
        self._model_label = mname
        return llm, LLMHelper.extract_text_content, LLMHelper.close_llm

    async def _invoke_async(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        toolbox: Optional[ReportToolbox],
        max_rounds: int,
    ) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
        llm, extract_fn, close_fn = await self._acquire_host_llm()
        tool_records: List[Dict[str, Any]] = []
        try:
            from langchain_core.messages import HumanMessage, SystemMessage, ToolMessage

            use_tools = toolbox is not None and max_rounds > 0 and hasattr(llm, "bind_tools")
            bound_llm = None
            if use_tools and toolbox is not None:
                try:
                    lc_tools = _build_lc_deep_tools(toolbox)
                    bound_llm = llm.bind_tools(lc_tools)
                except Exception:
                    use_tools = False
                    bound_llm = None

            messages: List[Any] = [SystemMessage(content=system_prompt), HumanMessage(content=user_prompt)]

            if use_tools and bound_llm is not None and toolbox is not None:
                for r_idx in range(max_rounds + 1):
                    if self._stop_event is not None and self._stop_event.is_set():
                        return None, tool_records
                    is_final = r_idx == max_rounds
                    if is_final:
                        messages.append(HumanMessage(content="工具调研已结束，请不要再调用工具，直接输出严格合法的 JSON 对象。"))
                    try:
                        resp = await asyncio.wait_for(bound_llm.ainvoke(messages), timeout=self._turn_timeout)
                    except Exception:
                        if r_idx == 0:
                            # Seamless fallback to 1-shot invocation without tools
                            use_tools = False
                            break
                        return None, tool_records

                    calls = _extract_tool_calls(resp)
                    if not calls or is_final:
                        txt = _extract_lc_text(resp, extract_fn)
                        parsed = _extract_json_object(txt)
                        if parsed is not None:
                            return parsed, tool_records
                        if is_final:
                            # Model emitted tool_calls or non-JSON on final bound turn -> clean plain-LLM synthesis
                            summary_prompt = (
                                f"{user_prompt}\n\n"
                                f"已完成以下深挖调研结果（请勿再调用工具，直接输出严格合法 JSON）：\n"
                                f"{json.dumps(tool_records[:12], ensure_ascii=False)}"
                            )
                            fallback_resp = await asyncio.wait_for(
                                llm.ainvoke([SystemMessage(content=system_prompt), HumanMessage(content=summary_prompt)]),
                                timeout=self._turn_timeout,
                            )
                            return _extract_json_object(_extract_lc_text(fallback_resp, extract_fn)), tool_records
                        messages.append(resp)
                        messages.append(HumanMessage(content="请直接输出严格合法的 JSON 对象，不要附带额外解释。"))
                        continue

                    messages.append(resp)
                    for call_idx, call_obj in enumerate(calls):
                        cid, cname, cargs = call_obj["id"], call_obj["name"], call_obj["args"]
                        if call_idx >= 6:
                            res_obj: Dict[str, Any] = {"status": "skipped", "message": "单轮并行工具数已达上限"}
                        elif cname not in STAGE1_DEEP_TOOLS:
                            res_obj = {"error": f"Tool not allowed in this stage: {cname}"}
                        else:
                            try:
                                res_obj = await asyncio.to_thread(toolbox.call_tool, cname, cargs)
                            except Exception as exc:
                                res_obj = {"error": f"Tool execution error: {type(exc).__name__}"}
                            tool_records.append({"tool": cname, "args": cargs, "result": res_obj})
                        messages.append(
                            ToolMessage(
                                content=json.dumps(res_obj, ensure_ascii=False, separators=(",", ":"))[:4800],
                                tool_call_id=cid,
                                name=cname,
                            )
                        )

            # Single-shot JSON composition (Stage 2 or fallback when tools unsupported)
            if self._stop_event is not None and self._stop_event.is_set():
                return None, tool_records
            resp = await asyncio.wait_for(
                llm.ainvoke([SystemMessage(content=system_prompt), HumanMessage(content=user_prompt)]),
                timeout=self._turn_timeout,
            )
            txt = _extract_lc_text(resp, extract_fn)
            return _extract_json_object(txt), tool_records
        finally:
            try:
                await close_fn(llm)
            except Exception:
                pass

    def run_json_turn(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        toolbox: Optional[ReportToolbox] = None,
        max_rounds: int = 0,
        count_errors: bool = True,
    ) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
        with self._lock:
            if self._aborted:
                return None, []
        if self._stop_event is not None and self._stop_event.is_set():
            return None, []

        total_budget = self._turn_timeout * max(1, max_rounds + 1) + 20.0
        try:
            parsed, records = self._run_coro_sync(
                self._invoke_async(
                    system_prompt=system_prompt,
                    user_prompt=user_prompt,
                    toolbox=toolbox,
                    max_rounds=max_rounds,
                ),
                timeout=total_budget,
            )
            if parsed is not None:
                if count_errors:
                    with self._lock:
                        self._consecutive_errors = 0
                return parsed, records
            try:
                from app.sdk.logging import logger as _mp_log
                _mp_log.warning(f"[AnnualReport] 宿主 LLM 返回空或非法 JSON（max_rounds={max_rounds}）")
            except Exception:
                pass
            if count_errors:
                with self._lock:
                    self._consecutive_errors += 1
                    if self._consecutive_errors >= 5:
                        self._aborted = True
            return None, records
        except Exception as exc:
            try:
                from app.sdk.logging import logger as _mp_log
                _mp_log.warning(f"[AnnualReport] 宿主 LLM 调用异常 ({type(exc).__name__}): {str(exc)[:180]}")
            except Exception:
                pass
            if count_errors:
                with self._lock:
                    self._consecutive_errors += 1
                    if self._consecutive_errors >= 4:
                        self._aborted = True
            return None, []


def _classify_tier(kind: str, scope: str, scope_data: Dict[str, Any]) -> str:
    if scope == "global":
        return "flagship"
    if kind == "emby18":
        return "flagship"
    hours = float(scope_data.get("total_hours") or 0.0)
    if hours >= 100.0:
        return "flagship"
    if hours >= 20.0:
        return "standard"
    if hours >= 8.0:
        return "postcard"
    return "ticket"


def _build_fact_bundle(toolbox: ReportToolbox) -> Dict[str, Any]:
    bundle: Dict[str, Any] = {
        "overview": toolbox.get_overview(),
        "prev_year": toolbox.compare_with_prev_year(),
        "freshness_archaeology": toolbox.get_freshness_archaeology(),
        "device_personas": toolbox.get_device_personas(),
        "behavior_forensics": toolbox.get_behavior_forensics(),
        "constellation_insights": toolbox.get_constellation_insights(),
        "next_year_prescription": toolbox.get_next_year_prescription(),
    }
    if toolbox.scope == "global":
        bundle["compare_users"] = toolbox.compare_users()
        bundle["library_health"] = toolbox.get_library_health()
        if toolbox.kind == "main":
            bundle["concurrent_moments"] = toolbox.get_concurrent_moments()
        mp_ops = toolbox.get_mp_pipeline_insights()
        if mp_ops.get("has_data"):
            bundle["mp_ops"] = mp_ops
    elif toolbox.kind == "main":
        mp_prof = toolbox.get_user_mp_profile()
        if mp_prof.get("has_data"):
            bundle["mp_profile"] = mp_prof
    if toolbox.kind == "main":
        bundle["top_series"] = (toolbox._scope_data.get("top_series") or [])[:10]
        bundle["top_movies"] = (toolbox._scope_data.get("top_movies") or [])[:10]
    else:
        bundle["top_actresses"] = (toolbox._scope_data.get("top_actresses") or [])[:10]
        bundle["top_works"] = (toolbox._scope_data.get("top_works") or [])[:10]
        bundle["rewatch_works"] = (toolbox._scope_data.get("rewatch_works") or [])[:6]
    return bundle


def _compact_fact_bundle(bundle: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(bundle)
    if isinstance(out.get("compare_users"), dict):
        cu = dict(out["compare_users"])
        cu["leaderboard"] = [
            {k: r.get(k) for k in ("username", "hours", "deep_hours", "active_days", "movies_count", "series_count", "episodes_count", "peak_hour", "top_work", "top_actress") if k in r}
            for r in (cu.get("leaderboard") or [])
        ]
        out["compare_users"] = cu
    if isinstance(out.get("concurrent_moments"), dict):
        cm = dict(out["concurrent_moments"])
        if isinstance(cm.get("peak_night_schedule"), dict):
            pns = dict(cm["peak_night_schedule"])
            pns["tracks"] = (pns.get("tracks") or [])[:10]
            cm["peak_night_schedule"] = pns
        out["concurrent_moments"] = cm
    return out


def _build_stage1_prompt(kind: str, scope: str, tier: str, year: int) -> str:
    if kind == "main":
        tone = "MoviePilot + 家庭私有影院年度报告的【第一阶段 · 创意总监与事实调查员】"
        mood_hint = "从 midnight_gold、cinema_amber、emerald_slate、violet_dusk 中挑最贴合的一套情绪。"
        scope_note = (
            "全局视角：融合 MoviePilot 自动整理/下载/入库观看率、PT 站点年度上传与保种成长、全服点片贡献榜（mp_ops）与 Emby 多厅并发夜（concurrent_moments）、片库体检、最快首播与最老片单、高频影人与制片地分布、灵魂拍档与口味反差。"
            if scope == "global"
            else "单人独立视角：绝不提及任何其他用户！结合 MoviePilot 个人点片观看率/未看点片/带动他人观影时长/片源来源分布（若有 mp_profile）与 Emby 个人反差（大屏 vs 小屏、最快入库即看 vs 老片回顾、收藏未看/慢热长追、高频影人、未完追剧清单等）深挖。"
        )
    else:
        tone = "私密暗夜档案室（18+ 媒体库）年度报告的【第一阶段 · 暗夜策展总监与行为取证员】"
        mood_hint = "从 noir_rose、violet_dusk、midnight_gold 中挑最贴合的一套暗夜情绪。"
        scope_note = (
            "全局视角：聚焦藏书阁消耗率、中文字幕执念、合集命中率与成员对比，克制高级、带冷幽默。"
            if scope == "global"
            else "单人独立视角：绝不提及任何其他用户！克制冷幽默深挖选片切换轨迹、常点试看 vs 高留存深看标签、厂牌单人贡献主导与未深看遗珠。"
        )
    chapter_guide = {
        "flagship": "5–7 章旗舰年鉴",
        "standard": "4–5 章精装年鉴",
        "postcard": "3 章高浓度个人切片",
        "ticket": "2 章精致访客票根手记",
    }.get(tier, "4–5 章")

    return f"""你是{tone}。文风克制、犀利、有影评人眼光与冷幽默，严禁 AI 套话（禁用光影之旅/视觉盛宴/心灵栖息地/时光荏苒），严禁 emoji 和 Markdown。
{scope_note}

你的任务（第一阶段 · 挖料与立意）：
核心事实包（FactBundle）已直接附在用户消息中。请用 1–5 轮只读工具调用（按档位自动配额）充分深挖具体细节：
- 用 `get_day_diary` 核查最沉浸日、最晚熬夜日或并发高光夜（供第二阶段放入 `diary_timeline`）；
- 用 `get_work_timeline` 核查头号作品或慢热剧的追看起伏；
- 按需用 `search_sessions` 或 `get_taste_breakdown` 补查细节。

调研完成后输出严格合法的 JSON《策展创意简报 EditorialBrief》（{chapter_guide}）：
{{
  "theme_mood": "midnight_gold",
  "persona_title": "4-9字独一无二的年度称号（不得含用户名，不得与 avoid_titles 重复）",
  "editorial_angle": "40-90字核心叙事切口",
  "discovered_stories": ["35-85字真实反差故事1", "故事2", "故事3"],
  "featured_dates": ["YYYY-MM-DD"],
  "featured_works": ["精确片名或番号code"],
  "chapter_plan": [{{"kicker": "第一章 · 眉标", "focus": "本章故事", "widgets": ["积木名"]}}]
}}
{mood_hint} 绝不编造不存在的日期、片名、番号或数字。"""


def _build_stage2_prompt(kind: str, scope: str, tier: str, year: int) -> str:
    next_year = year + 1
    if kind == "main":
        widgets = MAIN_GLOBAL_WIDGETS if scope == "global" else MAIN_USER_WIDGETS
        dims = VALID_DIMENSIONS_MAIN
        tone = "MoviePilot + 家庭私有影院年度年鉴的总编辑兼版面设计师"
        mood_hint = "主库情绪可选：midnight_gold / cinema_amber / emerald_slate / violet_dusk。"
    else:
        widgets = EMBY18_GLOBAL_WIDGETS if scope == "global" else EMBY18_USER_WIDGETS
        dims = VALID_DIMENSIONS_18
        tone = "私密暗夜档案室（18+）年度年鉴的特约总编（克制高级、带冷幽默、绝不低俗露骨）"
        mood_hint = "18+ 情绪可选：noir_rose / violet_dusk / midnight_gold。"

    tier_rules = {
        "flagship": (
            "【旗舰全本版】：编排 5–7 章，善用创意积木（`mp_user_closure`（个人若有 mp_profile 必须使用）、`freshness_archaeology`、`device_receipts`、`behavior_forensics`、`constellation_map`、`next_prescription`、`diary_timeline`、`cinema_ticket`、`trait_spectrum`、`self_quiz`、`share_card`）"
            + ("；管理员全局版必须包含 `mp_ops_pipeline`（若有 mp_ops 数据，讲透入库体积、PT 站上传成长、各来源观看转化率与全服点片贡献榜）、`concurrent_gantt`（主库）、`leaderboard`（附每位成员一句 `user_notes`）、`findings_ops`、`library_health`、`monthly_chart`、`heatmap`。" if scope == "global" else "。")
        ),
        "standard": "【精装标准版】：编排 4–5 章，重点启用 `mp_user_closure`（若有 mp_profile）、`cinema_ticket`、`device_receipts`、`freshness_archaeology`、`constellation_map`、`next_prescription`、`self_quiz`、`share_card` 及 1–2 个主力趋势图。",
        "postcard": "【轻量明信片版】：精简为 3 章高浓度卡片！不要塞空白 heatmap/monthly_chart，改用 `cinema_ticket`、`mp_user_closure`（若有 mp_profile）、`keyword_trio`、`curated_gallery`、`device_receipts` 或 `freshness_archaeology`、`self_quiz`、`share_card`。",
        "ticket": "【轻量致谢版】：极简 2 章轻量手记！用 `cinema_ticket`、`diary_timeline`、`curated_gallery`、`contrast_facts`、`share_card`。",
    }[tier]

    return f"""你是{tone}。采用【UI 视觉优先、极简短文】风格：能用图表、指标卡、比例条、海报墙表达的，绝不用长段落文字复述！零 AI 套话，零 emoji，零 Markdown。
{tier_rules}
{"严格隐私边界：这是单人独立报告，绝不可提及任何其他用户名或全服排名！" if scope == "user" else "管理员全局视角：把 MoviePilot 自动整理入库表现与 Emby 多人观影数据自然结合。"}
用词要求：平实精炼，禁用「订单」「下单」「采买」「结账」「营业」「账单」「分账单」「带货」「蹭车」「白嫖」「冷宫」「巨无霸」「强迫症」「搬运」「消化」「主理人」「下钻」「续命」「自首」「嘴硬」「吃灰」等电商/物流/黑话/生硬网梗。

请直接输出严格合法的 JSON 报告蓝图（不附带 Markdown 代码块）：
- 绝不编造输入事实包以外的任何数字、日期、片名、番号、女优名或设备名。
- `persona_title` 4–8 个汉字，不得包含用户名，不得与 `avoid_titles` 重复。
- 严格控字：不要在 `hero_deck` 或 `section.lead` 里罗列下面图表已展示的数字；`section.lead` 可留空 `""` 或只写 1 句 28 字内短眉评；每个 widget 的 `caption` 可留空或 ≤ 18 字。
- 可用 `widget` 仅限：{', '.join(widgets)}
- `ranking_bars` 的 `dimension` 仅限：{', '.join(dims)}
- `diary_timeline` 的 `date` 必须是事实包或深挖记录中真实存在的 `YYYY-MM-DD`。
- `curated_gallery` 的 `ref` 必须严格使用真实作品名（主库）或原始番号 code（18+），每项 `note` 仅 6–18 字短评。
- `contrast_facts` 优先使用结构化视觉卡片（不要写长句子）：
  - 指标卡：`{{"label": "6-12字指标名", "value": "核心大字数值", "detail": "可选12字内补充", "delta": "可选如 +18%"}}`
  - 比例对比条：`{{"label": "对比标题", "left_label": "左项", "left_val": "数值", "right_label": "右项", "right_val": "数值", "left_pct": 72}}`
- `findings_ops`（仅全局）每条 `finding` 带 `metric` 大字徽章 + 28 字内精炼结论，每条 `suggestion` ≤ 30 字。
- 不要重复放同一个图表；单章不超过 4 个模块。{mood_hint}

输出 JSON 结构：
{{
  "theme_mood": "midnight_gold",
  "persona_title": "4-8字专属称号",
  "hero_headline": "8-18字专属年度大标题",
  "hero_deck": "16-38字单句副标题（不复述下方KPI数字）",
  "sections": [
    {{
      "kicker": "第一章 · 简短眉标",
      "title": "8-16字章节大标题",
      "lead": "可选0-28字一句短评（图表已自解释则留空）",
      "blocks": [
        {{"widget": "cinema_ticket", "hall": "如 客厅巨幕厅", "seat": "如 年度主座", "featured": "头号作品名", "tagline": "8-22字票根印字"}}
      ]
    }}
  ],
  "closing_kicker": "{next_year} 观影签",
  "closing_letter": "14-36字利落收官寄语"
}}"""


def _save_cache_atomic(cache_path: Path, data: Dict[str, Any]) -> None:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".mp_ar_", suffix=".tmp", dir=str(cache_path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, cache_path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _load_cache(cache_path: Path) -> Dict[str, Any]:
    if cache_path.exists():
        try:
            obj = json.loads(cache_path.read_text(encoding="utf-8"))
            if isinstance(obj, dict):
                return obj
        except Exception:
            pass
    return {}


def _is_valid_brief(b: Any) -> bool:
    if not isinstance(b, dict):
        return False
    return bool(_clean_text(b.get("editorial_angle"), 200) or (isinstance(b.get("discovered_stories"), list) and b["discovered_stories"]))


def _is_valid_storyboard(sb: Any) -> bool:
    if not isinstance(sb, dict):
        return False
    headline = _clean_text(sb.get("hero_headline"), 60, append_period=False)
    deck = _clean_text(sb.get("hero_deck"), 260)
    sections = sb.get("sections")
    if not headline or not deck or not isinstance(sections, list) or not sections:
        return False
    return any(isinstance(sec, dict) and (_clean_text(sec.get("title"), 60, append_period=False) or sec.get("blocks")) for sec in sections)


def _audit_storyboard_issues(
    raw_sb: Dict[str, Any],
    toolbox: ReportToolbox,
    fact_bundle: Dict[str, Any],
    kind: str,
    scope: str,
    avoid: Sequence[str] = (),
    tier: str = "flagship",
) -> Tuple[List[str], Dict[str, int]]:
    """第三阶段前质检：返回 (可读问题列表, 结构化分项计数)，用于大模型定点返修与严格防回退验收。"""
    issues: List[str] = []
    counts: Dict[str, int] = {"hard_refs": 0, "missing_widgets": 0, "title_issues": 0, "banned_hits": 0}
    persona_title = _clean_text(raw_sb.get("persona_title"), 24, append_period=False)
    if scope == "user" and persona_title:
        if persona_title in set(avoid or ()):
            issues.append(f"称号「{persona_title}」与其他成员重复，请换一个全新且不重复的 4-8 字称号")
            counts["title_issues"] += 1
        uname = str(toolbox.scope_user or "").strip()
        if len(uname) >= 2:
            if uname.isascii():
                hit_name = bool(re.search(rf"(?<![A-Za-z0-9]){re.escape(uname)}(?![A-Za-z0-9])", persona_title, re.IGNORECASE))
            else:
                hit_name = uname.lower() in persona_title.lower()
            if hit_name:
                issues.append("称号中包含了用户名，请改写为不含用户名的纯中文称号")
                counts["title_issues"] += 1

    text_chunks: List[str] = [
        persona_title,
        str(raw_sb.get("hero_headline") or ""),
        str(raw_sb.get("hero_deck") or ""),
        str(raw_sb.get("closing_kicker") or ""),
        str(raw_sb.get("closing_letter") or ""),
    ]
    used_widgets: set[str] = set()
    invalid_dates: List[str] = []
    invalid_refs: List[str] = []

    raw_sections = raw_sb.get("sections")
    sections_list = raw_sections if isinstance(raw_sections, list) else []
    for sec in sections_list:
        if not isinstance(sec, dict):
            continue
        text_chunks.extend([str(sec.get("kicker") or ""), str(sec.get("title") or ""), str(sec.get("lead") or "")])
        raw_blocks = sec.get("blocks")
        blocks_list = raw_blocks if isinstance(raw_blocks, list) else []
        for blk in blocks_list:
            if not isinstance(blk, dict):
                continue
            wtype = str(blk.get("widget") or "").strip()
            if wtype:
                used_widgets.add(wtype)
            text_chunks.extend([
                str(blk.get("title") or ""),
                str(blk.get("caption") or ""),
                str(blk.get("comment") or ""),
                str(blk.get("tagline") or ""),
                str(blk.get("hall") or ""),
                str(blk.get("seat") or ""),
            ])
            if wtype == "diary_timeline":
                dstr = str(blk.get("date") or "").strip()
                if dstr and not toolbox.resolve_diary_for_render(dstr):
                    invalid_dates.append(dstr)
            elif wtype == "curated_gallery":
                raw_items = blk.get("items")
                if isinstance(raw_items, list):
                    for gi in raw_items[:8]:
                        if not isinstance(gi, dict):
                            continue
                        ref = str(gi.get("ref") or gi.get("title") or gi.get("code") or "").strip()
                        if ref and not toolbox.resolve_work_for_gallery(ref):
                            invalid_refs.append(ref)
                        text_chunks.append(str(gi.get("note") or ""))
            elif wtype == "leaderboard":
                unotes = blk.get("user_notes")
                if isinstance(unotes, dict):
                    text_chunks.extend(str(v or "") for v in unotes.values())
            elif wtype == "findings_ops":
                raw_f = blk.get("findings")
                if isinstance(raw_f, list):
                    for fi in raw_f[:4]:
                        if isinstance(fi, dict):
                            text_chunks.extend([str(fi.get("title") or ""), str(fi.get("body") or "")])
                raw_s = blk.get("suggestions")
                if isinstance(raw_s, list):
                    text_chunks.extend(str(s or "") for s in raw_s[:4])
            elif wtype in ("contrast_facts", "fun_equivalents", "keyword_trio"):
                raw_items = blk.get("items")
                if isinstance(raw_items, list):
                    for ci in raw_items[:6]:
                        text_chunks.append(_flatten_to_plain_text(ci))

    if invalid_dates:
        issues.append(f"diary_timeline 引用了当年无播放记录的日期：{', '.join(invalid_dates[:3])}，请替换为事实包或深挖记录中的真实日期或移除")
        counts["hard_refs"] += len(invalid_dates)
    if invalid_refs:
        issues.append(f"curated_gallery 引用了库内未匹配的作品/番号：{', '.join(invalid_refs[:3])}，请改为事实包中精确存在的作品名或番号")
        counts["hard_refs"] += len(invalid_refs)

    if scope == "global":
        if kind == "main" and (fact_bundle.get("mp_ops") or {}).get("has_data") and "mp_ops_pipeline" not in used_widgets:
            issues.append("全局报告已有 MoviePilot 运维数据但遗漏了 mp_ops_pipeline 模块，请自然编排进章节")
            counts["missing_widgets"] += 1
        if kind == "main" and (fact_bundle.get("concurrent_moments") or {}).get("has_data") and "concurrent_gantt" not in used_widgets:
            issues.append("全局报告已有并发观影数据但遗漏了 concurrent_gantt 模块，请自然编排进章节")
            counts["missing_widgets"] += 1
        if "leaderboard" not in used_widgets:
            issues.append("全局报告遗漏了 leaderboard 成员排行模块，请补全并附每位成员简短 user_notes")
            counts["missing_widgets"] += 1
    elif (
        kind == "main"
        and tier != "ticket"
        and (fact_bundle.get("mp_profile") or {}).get("has_data")
        and (fact_bundle.get("mp_profile") or {}).get("linked")
        and "mp_user_closure" not in used_widgets
    ):
        issues.append("个人报告已有 MoviePilot 点片联动数据但遗漏了 mp_user_closure 模块，请自然编排进章节")
        counts["missing_widgets"] += 1

    # 剥离已知真实作品名后再检违禁词，防止真实片名碰巧含「自首/强迫症/巨无霸」等词触发误报
    combined_text = "\n".join(text_chunks)
    for w_title in (toolbox._work_lookup or {}):
        if len(w_title) >= 2 and w_title in combined_text:
            combined_text = combined_text.replace(w_title, "")
    hit_banned = [w for w in _BANNED_REPORT_PHRASES if w in combined_text]
    if hit_banned:
        issues.append(f"文案包含禁用套话/黑话（{'、'.join(hit_banned[:5])}），请改写为平实精准的日常中文")
        counts["banned_hits"] = len(hit_banned)

    return issues, counts


def _build_stage3_repair_prompt(kind: str, scope: str, tier: str, year: int) -> str:
    base = _build_stage2_prompt(kind, scope, tier, year)
    return (
        f"{base}\n\n"
        "【第三阶段 · 终审返修任务】\n"
        "你刚才产出的初稿在自动化质检中发现了具体问题（见 audit_issues）。"
        "请在保留初稿优秀叙事结构的基础上，逐项彻底修复 audit_issues 中列出的全部问题，输出修复后的完整合法 JSON。"
    )


def hydrate_storyboard(
    raw_sb: Dict[str, Any],
    toolbox: ReportToolbox,
    fact_bundle: Dict[str, Any],
    kind: str,
    scope: str,
) -> Dict[str, Any]:
    """Deterministically bind every widget to ground-truth facts from FactBundle & ReportToolbox."""
    allowed_widgets = (
        (MAIN_GLOBAL_WIDGETS if scope == "global" else MAIN_USER_WIDGETS)
        if kind == "main"
        else (EMBY18_GLOBAL_WIDGETS if scope == "global" else EMBY18_USER_WIDGETS)
    )
    allowed_dims = VALID_DIMENSIONS_MAIN if kind == "main" else VALID_DIMENSIONS_18
    default_mood = "noir_rose" if kind == "emby18" else "midnight_gold"

    mood = str(raw_sb.get("theme_mood") or "").strip()
    if mood not in VALID_MOODS:
        mood = default_mood

    persona_title = _clean_text(raw_sb.get("persona_title"), 20, append_period=False)
    hero_headline = _clean_text(raw_sb.get("hero_headline"), 36, append_period=False)
    hero_deck = _clean_text(raw_sb.get("hero_deck"), 68)
    closing_kicker = _clean_text(raw_sb.get("closing_kicker"), 24, append_period=False) or f"{toolbox.year + 1} 观影签"
    closing_letter = _clean_text(raw_sb.get("closing_letter"), 72)

    hydrated_sections: List[Dict[str, Any]] = []
    has_leaderboard = False
    has_concurrent = False
    has_mp_ops = False
    has_mp_user = False
    has_quiz = False
    has_share_card = False
    user_notes_collected: Dict[str, str] = {}
    used_singletons: set[str] = set()
    singletons = {
        "cinema_ticket", "trait_spectrum", "spotlight", "heatmap", "monthly_chart",
        "hourly_clock", "weekday_chart", "duration_chart", "funnel_card",
        "freshness_archaeology", "device_receipts", "behavior_forensics",
        "constellation_map", "next_prescription", "concurrent_gantt", "mp_ops_pipeline",
        "mp_user_closure", "self_quiz", "share_card", "library_health", "awards_grid",
        "leaderboard", "findings_ops",
    }
    quiz_questions = toolbox.build_self_quiz() if scope == "user" else []

    for idx, raw_sec in enumerate((raw_sb.get("sections") or [])[:8], 1):
        if not isinstance(raw_sec, dict):
            continue
        kicker = _clean_text(raw_sec.get("kicker"), 24, append_period=False)
        title = _clean_text(raw_sec.get("title"), 32, append_period=False)
        lead = _clean_text(raw_sec.get("lead"), 56)

        blocks: List[Dict[str, Any]] = []
        raw_blk_list = raw_sec.get("blocks")
        for raw_blk in (raw_blk_list if isinstance(raw_blk_list, list) else [])[:5]:
            if not isinstance(raw_blk, dict):
                continue
            wtype = str(raw_blk.get("widget") or "").strip()
            if wtype not in allowed_widgets:
                continue
            if wtype in singletons and wtype in used_singletons:
                continue

            if wtype == "cinema_ticket":
                used_singletons.add(wtype)
                blocks.append({
                    "widget": "cinema_ticket",
                    "hall": _clean_text(raw_blk.get("hall"), 24, append_period=False) or "私人放映厅",
                    "seat": _clean_text(raw_blk.get("seat"), 20, append_period=False) or f"{toolbox.year} 年度座",
                    "featured": _clean_text(raw_blk.get("featured"), 36, append_period=False),
                    "tagline": _clean_text(raw_blk.get("tagline"), 44, append_period=False),
                })
            elif wtype == "trait_spectrum":
                used_singletons.add(wtype)
                blocks.append({
                    "widget": "trait_spectrum",
                    "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or "观影性格光谱",
                    "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                })
            elif wtype == "fun_equivalents":
                eq_items = []
                raw_eq = raw_blk.get("items")
                for it in (raw_eq if isinstance(raw_eq, list) else [])[:3]:
                    if not isinstance(it, dict):
                        continue
                    v = _clean_text(it.get("value"), 24, append_period=False)
                    l = _clean_text(it.get("label"), 36, append_period=False)
                    if v and l:
                        eq_items.append({"value": v, "label": l})
                if eq_items:
                    blocks.append({
                        "widget": "fun_equivalents",
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or "换个尺度看这一年",
                        "items": eq_items,
                    })
            elif wtype == "keyword_trio":
                kws = _clean_keywords(raw_blk.get("items"))
                if kws:
                    blocks.append({"widget": "keyword_trio", "items": kws})
            elif wtype == "contrast_facts":
                facts = _clean_contrast_facts(raw_blk.get("items"), limit=4)
                if facts:
                    blocks.append({"widget": "contrast_facts", "items": facts})
            elif wtype == "spotlight":
                used_singletons.add(wtype)
                blocks.append({"widget": "spotlight", "comment": _clean_text(raw_blk.get("comment"), 60)})
            elif wtype == "diary_timeline":
                dstr = str(raw_blk.get("date") or "").strip()
                diary = toolbox.resolve_diary_for_render(dstr)
                if diary:
                    blocks.append({
                        "widget": "diary_timeline",
                        "title": _clean_text(raw_blk.get("title"), 32, append_period=False) or f"{dstr} 观影实录",
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "diary": diary,
                    })
            elif wtype == "curated_gallery":
                resolved_items: List[Dict[str, Any]] = []
                seen_keys: set[str] = set()
                raw_gal = raw_blk.get("items")
                for gi in (raw_gal if isinstance(raw_gal, list) else [])[:8]:
                    if not isinstance(gi, dict):
                        continue
                    ref = str(gi.get("ref") or gi.get("title") or gi.get("code") or "").strip()
                    work = toolbox.resolve_work_for_gallery(ref)
                    if not work:
                        continue
                    dkey = str(work.get("item_id") or work.get("code") or work.get("title") or ref)
                    if dkey in seen_keys:
                        continue
                    seen_keys.add(dkey)
                    note = _clean_text(gi.get("note"), 36, append_period=False)
                    if note:
                        work["llm_note"] = note
                    resolved_items.append(work)
                if resolved_items:
                    blocks.append({
                        "widget": "curated_gallery",
                        "title": _clean_text(raw_blk.get("title"), 32, append_period=False) or "精选片单",
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "items": resolved_items,
                    })
            elif wtype == "ranking_bars":
                dim = str(raw_blk.get("dimension") or "").strip().lower()
                if dim in allowed_dims:
                    blocks.append({
                        "widget": "ranking_bars",
                        "dimension": dim,
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False),
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                    })
            elif wtype == "freshness_archaeology":
                fa = fact_bundle.get("freshness_archaeology") or {}
                if fa.get("has_data"):
                    used_singletons.add(wtype)
                    blocks.append({
                        "widget": wtype,
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or "最快首播与最老片单",
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "data": fa,
                    })
            elif wtype == "device_receipts":
                dp = fact_bundle.get("device_personas") or {}
                if dp.get("has_data"):
                    used_singletons.add(wtype)
                    blocks.append({
                        "widget": wtype,
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or (
                            "双屏观影对比" if dp.get("mode") == "dual_screen" else "时段观影对比"
                        ),
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "data": dp,
                    })
            elif wtype == "behavior_forensics":
                bf = fact_bundle.get("behavior_forensics") or {}
                if bf.get("has_data"):
                    used_singletons.add(wtype)
                    blocks.append({
                        "widget": wtype,
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or (
                            "选片习惯与偏好对照" if kind == "emby18" else "标记、收藏与慢热剧"
                        ),
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "data": bf,
                    })
            elif wtype == "constellation_map":
                ci = fact_bundle.get("constellation_insights") or {}
                if ci.get("has_data"):
                    used_singletons.add(wtype)
                    blocks.append({
                        "widget": wtype,
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or (
                            "高频影人与制片地区" if kind == "main" else "共演星图与厂牌"
                        ),
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "data": ci,
                    })
            elif wtype == "next_prescription":
                np_data = fact_bundle.get("next_year_prescription") or {}
                if np_data.get("has_data"):
                    used_singletons.add(wtype)
                    blocks.append({
                        "widget": wtype,
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or f"{toolbox.year + 1} 待看清单",
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "data": np_data,
                    })
            elif wtype == "concurrent_gantt" and scope == "global" and kind == "main":
                cm = fact_bundle.get("concurrent_moments") or {}
                if cm.get("has_data"):
                    used_singletons.add(wtype)
                    has_concurrent = True
                    blocks.append({
                        "widget": wtype,
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or "多厅并行与全服接力",
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "data": cm,
                    })
            elif wtype == "mp_ops_pipeline" and scope == "global" and kind == "main":
                mp_ops = fact_bundle.get("mp_ops") or {}
                if mp_ops.get("has_data"):
                    used_singletons.add(wtype)
                    has_mp_ops = True
                    blocks.append({
                        "widget": wtype,
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or "MoviePilot 整理与观看率",
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "data": mp_ops,
                    })
            elif wtype == "mp_user_closure" and scope == "user" and kind == "main":
                mp_prof = fact_bundle.get("mp_profile") or {}
                if mp_prof.get("has_data"):
                    used_singletons.add(wtype)
                    has_mp_user = True
                    blocks.append({
                        "widget": wtype,
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or (
                            "MP 点片与观影档案" if mp_prof.get("linked") else "MP 片源来源统计"
                        ),
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "data": mp_prof,
                    })
            elif wtype == "self_quiz" and scope == "user":
                if len(quiz_questions) >= 2:
                    used_singletons.add(wtype)
                    has_quiz = True
                    blocks.append({
                        "widget": wtype,
                        "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or "三题观影自测",
                        "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                        "questions": quiz_questions,
                    })
            elif wtype == "share_card":
                used_singletons.add(wtype)
                has_share_card = True
                blocks.append({
                    "widget": wtype,
                    "title": _clean_text(raw_blk.get("title"), 28, append_period=False) or f"{toolbox.year} 竖版纪念卡",
                    "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                })
            elif wtype == "findings_ops" and scope == "global":
                used_singletons.add(wtype)
                findings = _clean_findings(raw_blk.get("findings"))
                suggestions = _clean_str_list(raw_blk.get("suggestions"), limit=4, max_len=52)
                if findings or suggestions:
                    blocks.append({"widget": "findings_ops", "findings": findings, "suggestions": suggestions})
            elif wtype == "leaderboard" and scope == "global":
                used_singletons.add(wtype)
                has_leaderboard = True
                user_notes_collected.update(_clean_note_map(raw_blk.get("user_notes"), max_len=36))
                blocks.append({"widget": "leaderboard", "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False)})
            else:
                if wtype in singletons:
                    used_singletons.add(wtype)
                blocks.append({
                    "widget": wtype,
                    "title": _clean_text(raw_blk.get("title"), 28, append_period=False),
                    "caption": _clean_text(raw_blk.get("caption"), 44, append_period=False),
                })

        if title or lead or blocks:
            hydrated_sections.append({
                "index": idx,
                "kicker": kicker or f"第 {idx} 章",
                "title": title,
                "lead": lead,
                "blocks": blocks,
            })

    if scope == "global" and kind == "main" and not has_mp_ops:
        mp_ops = fact_bundle.get("mp_ops") or {}
        if mp_ops.get("has_data"):
            hydrated_sections.insert(min(1, len(hydrated_sections)), {
                "index": 0,
                "kicker": "自动化统计",
                "title": "MoviePilot 整理与观看率",
                "lead": "",
                "blocks": [{
                    "widget": "mp_ops_pipeline",
                    "title": "MoviePilot 整理与观看率",
                    "caption": "",
                    "data": mp_ops,
                }],
            })

    if scope == "global" and kind == "main" and not has_concurrent:
        cm = fact_bundle.get("concurrent_moments") or {}
        if cm.get("has_data"):
            hydrated_sections.insert(min(2, len(hydrated_sections)), {
                "index": 0,
                "kicker": "影院实况",
                "title": "多厅并行与全服接力",
                "lead": "",
                "blocks": [{
                    "widget": "concurrent_gantt",
                    "title": "多厅并行排片表",
                    "caption": "",
                    "data": cm,
                }],
            })

    if scope == "global" and not has_leaderboard:
        hydrated_sections.append({
            "index": 0,
            "kicker": "成员档案",
            "title": "活跃成员排行榜",
            "lead": "",
            "blocks": [{"widget": "leaderboard", "caption": ""}],
        })

    if scope == "user" and kind == "main" and not has_mp_user:
        mp_prof = fact_bundle.get("mp_profile") or {}
        if mp_prof.get("has_data"):
            hydrated_sections.insert(min(2, len(hydrated_sections)), {
                "index": 0,
                "kicker": "MP 联动",
                "title": "点片与观影档案" if mp_prof.get("linked") else "片源来源统计",
                "lead": "",
                "blocks": [{
                    "widget": "mp_user_closure",
                    "title": "MoviePilot 点片与观影档案" if mp_prof.get("linked") else "MoviePilot 片源来源统计",
                    "caption": "",
                    "data": mp_prof,
                }],
            })

    if scope == "user" and not has_quiz and len(quiz_questions) >= 2:
        hydrated_sections.append({
            "index": 0,
            "kicker": "互动自测",
            "title": "三题观影自测",
            "lead": "",
            "blocks": [{
                "widget": "self_quiz",
                "title": "三题观影自测",
                "caption": "",
                "questions": quiz_questions,
            }],
        })

    hydrated: Dict[str, Any] = {
        "theme_mood": mood,
        "persona_title": persona_title,
        "hero_headline": hero_headline,
        "hero_deck": hero_deck,
        "sections": hydrated_sections,
        "closing_kicker": closing_kicker,
        "closing_letter": closing_letter,
        "user_notes": user_notes_collected,
    }
    share_data = toolbox.build_share_card_data(hydrated)
    if has_share_card:
        for sec in hydrated_sections:
            for blk in sec["blocks"]:
                if blk.get("widget") == "share_card":
                    blk["data"] = share_data
    else:
        hydrated_sections.append({
            "index": 0,
            "kicker": "留念卡片",
            "title": f"{toolbox.year} 竖版纪念卡",
            "lead": "",
            "blocks": [{
                "widget": "share_card",
                "title": f"{toolbox.year} 竖版纪念卡",
                "caption": "",
                "data": share_data,
            }],
        })

    for i, sec in enumerate(hydrated_sections, 1):
        sec["index"] = i
    return hydrated


def _fingerprint(version: str, fact_bundle: Dict[str, Any], scope: str = "user") -> str:
    payload: Dict[str, Any] = {"v": version, "ov": fact_bundle.get("overview")}
    if scope == "global":
        mp = fact_bundle.get("mp_ops") or {}
        if mp.get("has_data"):
            ptg = mp.get("pt_growth") or {}
            bops = mp.get("bot_ops") or {}
            ops_h = mp.get("ops_health") or {}
            sh = ops_h.get("site_health") or {}
            payload["mp"] = {
                "tr": mp.get("transfer_total"),
                "dl": mp.get("download_total"),
                "conv": mp.get("conversion_pct"),
                "vol": mp.get("volume_label"),
                "pt_up": ptg.get("upload_label"),
                "pt_seed": ptg.get("seeding_count"),
                "linked": mp.get("linked_users_count"),
                "bot_in": bops.get("inbound_total"),
                "ops_sites": sh.get("active_sites"),
                "ops_dl_fail": (ops_h.get("download_failures") or {}).get("total"),
                "ops_tr_fail": ops_h.get("transfer_fail_count"),
            }
        cu = fact_bundle.get("compare_users") or {}
        payload["users"] = [r.get("username") for r in (cu.get("leaderboard") or [])]
    else:
        mp_p = fact_bundle.get("mp_profile") or {}
        if mp_p.get("has_data"):
            hh = mp_p.get("hitchhike") or {}
            si = mp_p.get("shared_impact") or {}
            bs = mp_p.get("bot_stats") or {}
            payload["mp_u"] = {
                "linked": mp_p.get("linked"),
                "mp_user": mp_p.get("mp_user"),
                "req": mp_p.get("requested_titles_count"),
                "ful": mp_p.get("fulfillment_pct"),
                "hh": hh.get("hitchhike_pct"),
                "sup": hh.get("mp_supplied_watched"),
                "co_h": si.get("other_viewers_hours"),
                "bot": bs.get("inbound_messages"),
            }
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def compose_report_with_host_llm(
    *,
    report: Dict[str, Any],
    sessions_cur: List[Dict[str, Any]],
    sessions_prev: List[Dict[str, Any]],
    snapshot: Optional[Dict[str, Any]],
    kind: str,
    cache_dir: Path,
    force_refresh: bool = False,
    stop_event: Optional[threading.Event] = None,
    progress_cb: Optional[Callable[[int, int, str], None]] = None,
    llm_runner: Optional[HostLLMRunner] = None,
    llm_model: Optional[str] = None,
    llm_thinking_level: str = "auto",
) -> Dict[str, Any]:
    """Run MoviePilot host LLM two-stage runtime tool-calling composition for every user + global."""
    norm_model = normalize_llm_model(llm_model)
    norm_thinking = normalize_thinking_level(llm_thinking_level)
    runner = llm_runner or HostLLMRunner(
        stop_event=stop_event,
        llm_model=norm_model or None,
        llm_thinking_level=norm_thinking,
    )
    model_cache_suffix = (
        f"|m={norm_model}|t={norm_thinking}"
        if (norm_model or norm_thinking != "auto")
        else ""
    )
    stats: Dict[str, Any] = {
        "cache_hits": 0,
        "generated": 0,
        "fallback": 0,
        "tool_calls": 0,
        "stage1_generated": 0,
        "stage1_cache_hits": 0,
        "stage3_repaired": 0,
    }

    s1_cache_path = cache_dir / f"stage1_briefs_{kind}.json"
    s2_cache_path = cache_dir / f"stage2_storyboards_{kind}.json"
    s1_cache = _load_cache(s1_cache_path)
    s2_cache = _load_cache(s2_cache_path)
    s1_dirty = False
    s2_dirty = False
    year = report["year"]

    used_titles: List[str] = []
    lb_by_user = {r["username"]: r for r in (report["global"].get("leaderboard") or [])}
    user_items = list((report.get("users") or {}).items())
    total_targets = len(user_items) + 1
    completed_count = 0

    def _run_one(
        target_key: str,
        scope: str,
        uname: Optional[str],
        avoid: List[str],
        s1_cached: Any,
        s2_cached: Any,
    ) -> Dict[str, Any]:
        tb = ReportToolbox(
            kind=kind,
            scope=scope,
            scope_user=uname,
            year=year,
            report=report,
            sessions_cur=sessions_cur,
            sessions_prev=sessions_prev,
            snapshot=snapshot,
        )
        tier = _classify_tier(kind, scope, tb._scope_data)
        fact_bundle = _build_fact_bundle(tb)
        compact_facts = _compact_fact_bundle(fact_bundle)
        fp1 = _fingerprint(f"{STAGE1_PROMPT_VERSION}{model_cache_suffix}", fact_bundle, scope=scope)
        fp2 = _fingerprint(f"{STAGE1_PROMPT_VERSION}:{STAGE2_PROMPT_VERSION}:{tier}{model_cache_suffix}", fact_bundle, scope=scope)

        if (
            not force_refresh
            and isinstance(s2_cached, dict)
            and s2_cached.get("hash") == fp2
            and _is_valid_storyboard(s2_cached.get("storyboard"))
            and (
                scope == "global"
                or _clean_text(s2_cached["storyboard"].get("persona_title"), 24, append_period=False) not in avoid
            )
        ):
            return {
                "key": target_key, "uname": uname, "tb": tb, "facts": fact_bundle,
                "tier": tier, "fp1": fp1, "fp2": fp2,
                "s1_status": "skip", "s2_status": "cache", "s3_repaired": False,
                "brief": s1_cached.get("brief") if isinstance(s1_cached, dict) else None,
                "tool_records": s2_cached.get("tool_records") or [],
                "raw_sb": s2_cached["storyboard"],
            }

        brief: Optional[Dict[str, Any]] = None
        tool_records: List[Dict[str, Any]] = []
        s1_status = "skip"

        # 所有档位（含 postcard / ticket 轻量用户）均执行第一阶段工具深挖，不再跳过轻量观众
        if (
            not force_refresh
            and isinstance(s1_cached, dict)
            and s1_cached.get("hash") == fp1
            and _is_valid_brief(s1_cached.get("brief"))
        ):
            brief = s1_cached["brief"]
            tool_records = s1_cached.get("tool_records") or []
            s1_status = "cache"
        elif not runner.aborted:
            s1_sys = _build_stage1_prompt(kind, scope, tier, year)
            max_r = 5 if tier == "flagship" else (4 if tier == "standard" else 2)
            subject = f"片库 `{report['server_name']}` 管理员全局报告" if scope == "global" else f"观众 `{uname}` 的独立报告"
            s1_user = (
                f"请为【{subject}】（档位：{tier}）执行第一阶段【脑洞调研与策展立意】。\n"
                f"已使用过的称号（绝不可重复）：{json.dumps(avoid, ensure_ascii=False)}\n\n"
                f"确定性核心事实包 FactBundle：\n{json.dumps(compact_facts, ensure_ascii=False)}"
            )
            cand_brief, tool_records = runner.run_json_turn(
                system_prompt=s1_sys,
                user_prompt=s1_user,
                toolbox=tb,
                max_rounds=max_r,
            )
            if _is_valid_brief(cand_brief):
                brief = cand_brief
                s1_status = "gen"
            else:
                s1_status = "fallback"

        if runner.aborted:
            return {
                "key": target_key, "uname": uname, "tb": tb, "facts": fact_bundle,
                "tier": tier, "fp1": fp1, "fp2": fp2,
                "s1_status": s1_status, "s2_status": "fallback", "s3_repaired": False,
                "brief": brief, "tool_records": tool_records, "raw_sb": None,
            }

        s2_sys = _build_stage2_prompt(kind, scope, tier, year)
        subject = f"片库 `{report['server_name']}` 管理员全局年鉴" if scope == "global" else f"观众 `{uname}` 的专属独立年鉴"
        s2_payload: Dict[str, Any] = {
            "target": subject,
            "tier": tier,
            "avoid_titles": avoid,
            "fact_bundle": compact_facts,
        }
        if brief:
            s2_payload["stage1_editorial_brief"] = brief
        if tool_records:
            compact_findings = []
            for r in tool_records[:12]:
                raw_r = json.dumps(r.get("result"), ensure_ascii=False, separators=(",", ":"))
                compact_findings.append({
                    "tool": r.get("tool"),
                    "args": r.get("args"),
                    "result": r.get("result") if len(raw_r) <= 2200 else raw_r[:2200] + "...",
                })
            s2_payload["stage1_deep_dive_findings"] = compact_findings
        s2_user = f"请严格基于以下已锁定的真实数据与策展简报，输出最终的完整报告编排 JSON：\n{json.dumps(s2_payload, ensure_ascii=False)}"
        raw_sb, _ = runner.run_json_turn(
            system_prompt=s2_sys,
            user_prompt=s2_user,
            toolbox=None,
            max_rounds=0,
        )
        s2_status = "gen" if _is_valid_storyboard(raw_sb) else "fallback"
        s3_repaired = False
        if s2_status == "gen" and isinstance(raw_sb, dict) and not runner.aborted:
            try:
                audit_issues, old_counts = _audit_storyboard_issues(
                    raw_sb, tb, fact_bundle, kind, scope, avoid=avoid, tier=tier
                )
                if audit_issues:
                    s3_sys = _build_stage3_repair_prompt(kind, scope, tier, year)
                    s3_payload = {
                        "target": subject,
                        "tier": tier,
                        "avoid_titles": avoid,
                        "audit_issues": audit_issues,
                        "draft_storyboard": raw_sb,
                        "fact_bundle": compact_facts,
                    }
                    if s2_payload.get("stage1_deep_dive_findings"):
                        s3_payload["stage1_deep_dive_findings"] = s2_payload["stage1_deep_dive_findings"]
                    s3_user = f"请逐项修复 audit_issues 后输出完整的最终报告编排 JSON：\n{json.dumps(s3_payload, ensure_ascii=False)}"
                    revised_sb, _ = runner.run_json_turn(
                        system_prompt=s3_sys,
                        user_prompt=s3_user,
                        toolbox=None,
                        max_rounds=0,
                        count_errors=False,
                    )
                    if _is_valid_storyboard(revised_sb) and isinstance(revised_sb, dict):
                        _new_issues, new_counts = _audit_storyboard_issues(
                            revised_sb, tb, fact_bundle, kind, scope, avoid=avoid, tier=tier
                        )
                        old_total = sum(old_counts.values())
                        new_total = sum(new_counts.values())
                        # 绝不允许返修引入新的幻觉日期/作品引用，且总违规项必须严格减少
                        if new_counts["hard_refs"] <= old_counts["hard_refs"] and new_total < old_total:
                            raw_sb = revised_sb
                            s3_repaired = True
            except Exception as exc:  # noqa: BLE001
                try:
                    from app.sdk.logging import logger as _mp_log
                    _mp_log.warning(f"[AnnualReport] 第三阶段审校返修异常，保留第二阶段蓝图 ({type(exc).__name__}): {str(exc)[:140]}")
                except Exception:
                    pass

        return {
            "key": target_key, "uname": uname, "tb": tb, "facts": fact_bundle,
            "tier": tier, "fp1": fp1, "fp2": fp2,
            "s1_status": s1_status, "s2_status": s2_status, "s3_repaired": s3_repaired,
            "brief": brief, "tool_records": tool_records,
            "raw_sb": raw_sb if s2_status == "gen" else None,
        }

    def _run_one_safe(args_tuple: Tuple[Any, ...]) -> Dict[str, Any]:
        target_key, _scope, uname = args_tuple[0], args_tuple[1], args_tuple[2]
        try:
            return _run_one(*args_tuple)
        except Exception:
            return {
                "key": target_key, "uname": uname, "tb": None, "facts": {},
                "tier": "fallback", "fp1": "", "fp2": "",
                "s1_status": "fallback", "s2_status": "fallback", "s3_repaired": False,
                "brief": None, "tool_records": [], "raw_sb": None,
            }

    wave_size = 2
    for start_idx in range(0, len(user_items), wave_size):
        if stop_event is not None and stop_event.is_set():
            break
        wave = user_items[start_idx : start_idx + wave_size]
        avoid_snap = list(used_titles)
        wave_args = [
            (f"user:{uname}", "user", uname, avoid_snap, s1_cache.get(f"user:{uname}"), s2_cache.get(f"user:{uname}"))
            for uname, _ in wave
        ]
        if progress_cb:
            progress_cb(completed_count, total_targets, f"AI 编排中：{', '.join(u for u, _ in wave)}")

        with ThreadPoolExecutor(max_workers=wave_size) as ex:
            results = list(ex.map(_run_one_safe, wave_args))

        for res in results:
            completed_count += 1
            uname = res["uname"]
            if not uname or uname not in report["users"]:
                continue
            u = report["users"][uname]
            key = res["key"]
            if res["s1_status"] == "gen" and res["brief"]:
                s1_cache[key] = {"hash": res["fp1"], "brief": res["brief"], "tool_records": res["tool_records"]}
                s1_dirty = True
                stats["stage1_generated"] += 1
            elif res["s1_status"] == "cache":
                stats["stage1_cache_hits"] += 1

            tool_names = [r["tool"] for r in res["tool_records"] if isinstance(r, dict) and r.get("tool")]
            stats["tool_calls"] += len(tool_names)

            if res.get("s3_repaired"):
                stats["stage3_repaired"] += 1
            raw_sb = res["raw_sb"]
            if raw_sb and res["tb"] is not None:
                cand_title = _clean_text(raw_sb.get("persona_title"), 24, append_period=False)
                if cand_title in used_titles:
                    raw_sb = dict(raw_sb)
                    suffix = f"·{u['peak_hour']:02d}点档"
                    raw_sb["persona_title"] = f"{cand_title[: max(4, 24 - len(suffix))]}{suffix}"

                hydrated = hydrate_storyboard(raw_sb, res["tb"], res["facts"], kind=kind, scope="user")
                u["storyboard"] = hydrated
                u["agent_tools_used"] = tool_names
                u["report_tier"] = res["tier"]
                if hydrated["persona_title"]:
                    u["persona"]["title"] = hydrated["persona_title"]
                if hydrated["hero_deck"]:
                    u["persona"]["summary"] = hydrated["hero_deck"]

                if res["s2_status"] == "cache":
                    stats["cache_hits"] += 1
                else:
                    s2_cache[key] = {
                        "hash": res["fp2"],
                        "tier": res["tier"],
                        "storyboard": raw_sb,
                        "tool_records": res["tool_records"],
                    }
                    s2_dirty = True
                    stats["generated"] += 1
            else:
                stats["fallback"] += 1

            final_title = u["persona"]["title"]
            if final_title and uname.lower() not in final_title.lower() and final_title not in used_titles:
                used_titles.append(final_title)
            if uname in lb_by_user and final_title:
                lb_by_user[uname]["persona"] = final_title

        if s1_dirty:
            _save_cache_atomic(s1_cache_path, s1_cache)
            s1_dirty = False
        if s2_dirty:
            _save_cache_atomic(s2_cache_path, s2_cache)
            s2_dirty = False

    # Global Admin Storyboard
    if stop_event is None or not stop_event.is_set():
        if progress_cb:
            progress_cb(completed_count, total_targets, "AI 编排中：管理员全局特刊")
        g_res = _run_one_safe(("global", "global", None, [], s1_cache.get("global"), s2_cache.get("global")))
        completed_count += 1
        if g_res["s1_status"] == "gen" and g_res["brief"]:
            s1_cache["global"] = {"hash": g_res["fp1"], "brief": g_res["brief"], "tool_records": g_res["tool_records"]}
            s1_dirty = True
            stats["stage1_generated"] += 1
        elif g_res["s1_status"] == "cache":
            stats["stage1_cache_hits"] += 1

        if g_res.get("s3_repaired"):
            stats["stage3_repaired"] += 1
        g_tools = [r["tool"] for r in g_res["tool_records"] if isinstance(r, dict) and r.get("tool")]
        stats["tool_calls"] += len(g_tools)
        if g_res["raw_sb"] and g_res["tb"] is not None:
            g_hydrated = hydrate_storyboard(g_res["raw_sb"], g_res["tb"], g_res["facts"], kind=kind, scope="global")
            report["global"]["storyboard"] = g_hydrated
            report["global"]["agent_tools_used"] = g_tools
            for row in report["global"].get("leaderboard") or []:
                note = g_hydrated.get("user_notes", {}).get(row["username"])
                if note:
                    row["admin_note"] = note
            if g_res["s2_status"] == "cache":
                stats["cache_hits"] += 1
            else:
                s2_cache["global"] = {
                    "hash": g_res["fp2"],
                    "tier": g_res["tier"],
                    "storyboard": g_res["raw_sb"],
                    "tool_records": g_res["tool_records"],
                }
                s2_dirty = True
                stats["generated"] += 1
        else:
            stats["fallback"] += 1

    if s1_dirty:
        _save_cache_atomic(s1_cache_path, s1_cache)
    if s2_dirty:
        _save_cache_atomic(s2_cache_path, s2_cache)
    if progress_cb:
        progress_cb(total_targets, total_targets, "AI 编排完成")
    return stats
