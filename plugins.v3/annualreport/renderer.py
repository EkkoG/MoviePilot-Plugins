"""Unified self-contained Jinja2 static HTML renderer for MoviePilot v3 AnnualReport plugin.

Loads templates directly from pure-Python DictLoader bundles (`templates_main.py`,
`templates_18.py`) so plugin market installation and hot-sync require zero non-.py assets.
"""

from __future__ import annotations

from datetime import date, timedelta
import hashlib
import html
import json
from pathlib import Path
import re
from typing import Any, Dict, List, Set, Tuple

from jinja2 import DictLoader, Environment, select_autoescape

from .templates_18 import TEMPLATES_18
from .templates_main import TEMPLATES_MAIN


def _esc(val: Any) -> str:
    return html.escape("" if val is None else str(val), quote=True)


def _safe_json_for_script(obj: Any) -> str:
    raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    return (
        raw.replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def _safe_filename(name: str, used_lower: Set[str] | None = None) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_\-\u4e00-\u9fff]+", "_", (name or "").strip()).strip("_")
    base = cleaned or "user"
    if used_lower is None:
        return base
    candidate = base
    digest = hashlib.sha1((name or "").encode("utf-8")).hexdigest()[:6]
    suffix_idx = 0
    while candidate.lower() in used_lower:
        suffix_idx += 1
        candidate = f"{base}_{digest}" if suffix_idx == 1 else f"{base}_{digest}_{suffix_idx}"
    used_lower.add(candidate.lower())
    return candidate


# ------------------------------------------------------------------
# Main Emby poster ID collection & SVG generators
# ------------------------------------------------------------------

def _scope_poster_ids(scope: Dict[str, Any], is_global: bool = False) -> List[str]:
    ids: List[str] = []
    if not is_global:
        sig = scope.get("signature_work")
        if sig and sig.get("item_id"):
            ids.append(str(sig["item_id"]))
    series_limit = 10 if is_global else 8
    movies_limit = 10 if is_global else 8
    for w in (scope.get("top_series") or [])[:series_limit]:
        if w.get("item_id"):
            ids.append(str(w["item_id"]))
    for w in (scope.get("top_movies") or [])[:movies_limit]:
        if w.get("item_id"):
            ids.append(str(w["item_id"]))
    if is_global:
        for w in scope.get("shared_works") or []:
            if w.get("item_id"):
                ids.append(str(w["item_id"]))
    sb = scope.get("storyboard")
    if isinstance(sb, dict):
        for sec in sb.get("sections") or []:
            for blk in sec.get("blocks") or []:
                if blk.get("widget") == "curated_gallery":
                    for w in blk.get("items") or []:
                        if w.get("item_id"):
                            ids.append(str(w["item_id"]))
    return list(dict.fromkeys(ids))


def collect_needed_poster_ids(report: Dict[str, Any]) -> List[str]:
    ids = _scope_poster_ids(report["global"], is_global=True)
    for u_data in (report.get("users") or {}).values():
        ids.extend(_scope_poster_ids(u_data, is_global=False))
    return list(dict.fromkeys(ids))


def _svg_heatmap_main(calendar_days: Dict[str, Dict[str, Any]], year: int, end_date_str: str) -> str:
    cal_map = calendar_days or {}
    start_d = date(year, 1, 1)
    max_d = date(year, 12, 31)
    try:
        end_d = date.fromisoformat(end_date_str)
    except Exception:
        end_d = max_d
    if end_d < start_d or end_d > max_d:
        end_d = max_d

    vals = sorted(x["h"] for x in cal_map.values() if x.get("h", 0) > 0)
    def _q(p: float) -> float:
        return vals[min(len(vals) - 1, int(len(vals) * p))] if vals else 1.0
    t1, t2, t3 = _q(0.25), _q(0.55), _q(0.82)
    colors = ["rgba(255,255,255,0.055)", "#4a3d25", "#876933", "#c29244", "#f2c777"]
    def _lv(h: float) -> int:
        if h <= 0: return 0
        if h <= t1: return 1
        if h <= t2: return 2
        if h <= t3: return 3
        return 4

    cell, gap = 13, 3
    step = cell + gap
    padL, padT = 28, 20
    rects, month_labels = [], []
    last_month = -1
    col = 0
    cur = start_d
    row = cur.weekday()

    while cur <= end_d:
        ds = cur.isoformat()
        if cur.month != last_month and (cur.day <= 7 or col == 0):
            month_labels.append(f'<text x="{padL + col * step}" y="12" fill="#9aa2b2" font-size="10">{cur.month}月</text>')
            last_month = cur.month
        info = cal_map.get(ds)
        h = info["h"] if info else 0.0
        lv = _lv(h)
        x = padL + col * step
        y_pos = padT + row * step
        if info:
            lines = [f'观影时长：{h:.1f} 小时（{info.get("s", 1)} 次播放）']
            if info.get("t"):
                lines.append(f'当日主打：《{info["t"]}》')
            tip_body = "\n".join(lines)
        else:
            tip_body = "当日无观影记录"
        rects.append(
            f'<rect class="st-tip" data-title="{ds}" data-lines="{_esc(tip_body)}" '
            f'x="{x}" y="{y_pos}" width="{cell}" height="{cell}" rx="2.5" '
            f'fill="{colors[lv]}" style="cursor:pointer"><title>{_esc(ds + "\n" + tip_body)}</title></rect>'
        )
        cur += timedelta(days=1)
        row += 1
        if row == 7:
            row = 0
            col += 1

    total_cols = col if row == 0 else (col + 1)
    W = padL + total_cols * step + 8
    H = padT + 7 * step + 6
    day_labels = "".join(
        f'<text x="12" y="{padT + i * step + 10}" fill="#687082" font-size="10" text-anchor="middle">{lbl}</text>'
        for i, lbl in enumerate(["一", "", "三", "", "五", "", "日"])
        if lbl
    )
    sq = "".join(f'<span class="hm-sq" style="background:{c}"></span>' for c in colors)
    min_w = min(740, W)
    return (
        f'<div class="heatmap-scroll">'
        f'<svg viewBox="0 0 {W} {H}" style="min-width:{min_w}px;max-width:{W}px;width:100%;height:auto;">'
        f'{"".join(month_labels)}{day_labels}{"".join(rects)}</svg></div>'
        f'<div class="heatmap-legend"><span>浅</span>{sq}<span>深</span></div>'
    )


def _svg_monthly_main(monthly: List[Dict[str, Any]], year: int, prev_year: int, grad_id: str) -> str:
    W, H, padL, padR, padT, padB = 680, 236, 38, 16, 24, 30
    cw, ch = W - padL - padR, H - padT - padB
    max_val = max(1.0, *(max(m["hours"], m["prev_hours"]) for m in monthly)) if monthly else 1.0
    peak_cur = max((m["hours"] for m in monthly), default=0.0)
    peak_idx = next((i for i, m in enumerate(monthly) if m["hours"] == peak_cur and peak_cur > 0), -1)
    step_w = cw / 12.0
    has_prev = any(m["prev_hours"] > 0 for m in monthly)

    grid = []
    for i in range(5):
        val = (max_val / 4.0) * i
        y = padT + ch - (ch * i / 4.0)
        lbl = str(round(val)) if val >= 10 else f"{val:.1f}"
        grid.append(f'<line x1="{padL}" y1="{y:.1f}" x2="{W - padR}" y2="{y:.1f}" stroke="rgba(255,255,255,0.06)" />')
        grid.append(f'<text x="{padL - 8}" y="{y + 4:.1f}" fill="#687082" font-size="10" text-anchor="end">{lbl}</text>')

    bars = []
    for idx, m in enumerate(monthly):
        cx = padL + step_w * idx + step_w / 2.0
        bar_w = min(17.0, step_w * 0.34) if has_prev else min(26.0, step_w * 0.52)
        h_cur = (m["hours"] / max_val) * ch
        y_cur = padT + ch - h_cur
        if has_prev:
            h_prev = (m["prev_hours"] / max_val) * ch
            y_prev = padT + ch - h_prev
            bars.append(
                f'<rect x="{cx - bar_w - 1.5:.1f}" y="{y_prev:.1f}" width="{bar_w:.1f}" '
                f'height="{max(0.0, h_prev):.1f}" rx="3" fill="rgba(112,168,226,0.42)" />'
            )
            bars.append(
                f'<rect x="{cx + 1.5:.1f}" y="{y_cur:.1f}" width="{bar_w:.1f}" '
                f'height="{max(0.0, h_cur):.1f}" rx="3" fill="url(#{grad_id})" />'
            )
            cur_center = cx + 1.5 + bar_w / 2.0
        else:
            bars.append(
                f'<rect x="{cx - bar_w / 2.0:.1f}" y="{y_cur:.1f}" width="{bar_w:.1f}" '
                f'height="{max(0.0, h_cur):.1f}" rx="4" fill="url(#{grad_id})" />'
            )
            cur_center = cx
        if idx == peak_idx:
            bars.append(
                f'<text x="{cur_center:.1f}" y="{max(13.0, y_cur - 6):.1f}" fill="#f2cc84" '
                f'font-size="10" font-weight="600" text-anchor="middle">{m["hours"]}h</text>'
            )
        tip_lines = [f'{year} 年：{m["hours"]} 小时（{m["sessions"]} 次有效播放）']
        if has_prev:
            tip_lines.append(f'{prev_year} 年：{m["prev_hours"]} 小时（{m["prev_sessions"]} 次播放）')
        tip_title = f'{m["month"]} 月观影统计'
        tip_body = "\n".join(tip_lines)
        bars.append(
            f'<rect class="st-tip" data-title="{_esc(tip_title)}" data-lines="{_esc(tip_body)}" '
            f'x="{padL + step_w * idx:.1f}" y="{padT}" width="{step_w:.1f}" height="{ch}" '
            f'fill="transparent" style="cursor:pointer"><title>{_esc(tip_title + "\n" + tip_body)}</title></rect>'
        )
        bars.append(f'<text x="{cx:.1f}" y="{H - 8}" fill="#9aa2b2" font-size="11" text-anchor="middle">{m["month"]}月</text>')

    prev_leg = (
        f'<span class="legend-item"><span class="legend-swatch" style="background:rgba(112,168,226,0.55)"></span>{prev_year} 年同期时长</span>'
        if has_prev else ""
    )
    return (
        f'<svg viewBox="0 0 {W} {H}"><defs>'
        f'<linearGradient id="{grad_id}" x1="0" y1="0" x2="0" y2="1">'
        f'<stop offset="0%" stop-color="#f2cc84"/><stop offset="100%" stop-color="#c99345"/>'
        f'</linearGradient></defs>{"".join(grid)}{"".join(bars)}</svg>'
        f'<div class="legend-row">'
        f'<span class="legend-item"><span class="legend-swatch" style="background:var(--gold)"></span>{year} 年时长（小时）</span>'
        f'{prev_leg}</div>'
    )


def _svg_hourly_main(hourly: List[float]) -> str:
    W, H, padL, padR, padT, padB = 560, 192, 32, 10, 22, 26
    cw, ch = W - padL - padR, H - padT - padB
    max_val = max(0.5, *hourly) if hourly else 0.5
    peak_val = max(hourly) if hourly else 0.0
    peak_h = next((i for i, v in enumerate(hourly) if v == peak_val and peak_val > 0), -1)
    step = cw / 24.0
    parts = []
    for i in range(4):
        y = padT + ch - (ch * i / 3.0)
        parts.append(f'<line x1="{padL}" y1="{y:.1f}" x2="{W - padR}" y2="{y:.1f}" stroke="rgba(255,255,255,0.06)" />')
    for h, val in enumerate(hourly):
        bh = (val / max_val) * ch
        x = padL + h * step + 2.0
        bw = max(4.0, step - 4.0)
        y = padT + ch - bh
        color = "#e07a64" if h < 5 else ("#e5b567" if h >= 19 else "#70a8e2")
        parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{bw:.1f}" height="{max(1.0, bh):.1f}" rx="3" fill="{color}" opacity="0.9" />')
        if h == peak_h:
            if h >= 21:
                tx, anchor = W - padR, "end"
            elif h <= 2:
                tx, anchor = padL, "start"
            else:
                tx, anchor = x + bw / 2.0, "middle"
            parts.append(
                f'<text x="{tx:.1f}" y="{max(13.0, y - 6):.1f}" fill="{color}" '
                f'font-size="10" font-weight="600" text-anchor="{anchor}">{h:02d}:00 · {val:.1f}h</text>'
            )
        label = f"{h:02d}:00 - {(h + 1) % 24:02d}:00"
        line = f"累计观影：{val:.1f} 小时"
        parts.append(
            f'<rect class="st-tip" data-title="{_esc(label)}" data-lines="{_esc(line)}" '
            f'x="{padL + h * step:.1f}" y="{padT}" width="{step:.1f}" height="{ch}" '
            f'fill="transparent" style="cursor:pointer"><title>{_esc(label + "：" + line)}</title></rect>'
        )
        if h % 3 == 0:
            parts.append(f'<text x="{x + bw / 2.0:.1f}" y="{H - 7}" fill="#9aa2b2" font-size="10" text-anchor="middle">{h:02d}:00</text>')
    return (
        f'<svg viewBox="0 0 {W} {H}">{"".join(parts)}</svg>'
        f'<div class="legend-row">'
        f'<span class="legend-item"><span class="legend-swatch" style="background:var(--coral)"></span>深夜 00:00-04:59</span>'
        f'<span class="legend-item"><span class="legend-swatch" style="background:var(--blue)"></span>日间 05:00-18:59</span>'
        f'<span class="legend-item"><span class="legend-swatch" style="background:var(--gold)"></span>黄金档 19:00-23:59</span>'
        f'</div>'
    )


def _html_weekday_main(weekday_hours: List[float]) -> str:
    names = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"]
    max_val = max(0.5, *weekday_hours) if weekday_hours else 0.5
    tot = sum(weekday_hours) or 1.0
    rows = []
    for i, n in enumerate(names):
        h = weekday_hours[i] if i < len(weekday_hours) else 0.0
        pct = h / tot * 100.0
        w = max(4, round(h / max_val * 100)) if h > 0 else 0
        cls = "" if i >= 5 else "blue"
        suffix = "（周末）" if i >= 5 else ""
        rows.append(
            f'<div class="bar-row">'
            f'<div class="bar-top"><span class="bar-name">{n}{suffix}</span>'
            f'<span class="bar-val num">{h:.1f} 小时 · {pct:.1f}%</span></div>'
            f'<div class="bar-track"><div class="bar-fill {cls}" style="width:{w}%"></div></div>'
            f"</div>"
        )
    return '<div class="bar-list">' + "".join(rows) + "</div>"


TOOLTIP_JS_MAIN = r"""
(function() {
  const tip = document.getElementById('tooltip');
  if (!tip) return;
  document.querySelectorAll('.st-tip > title').forEach(t => t.remove());
  function esc(s) {
    return String(s || '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
  }
  function move(e) {
    const pad = 14, w = tip.offsetWidth || 200, h = tip.offsetHeight || 60;
    let x = e.clientX + pad, y = e.clientY + pad;
    if (x + w > window.innerWidth - 10) x = e.clientX - w - pad;
    if (y + h > window.innerHeight - 10) y = e.clientY - h - pad;
    tip.style.left = Math.max(8, Math.min(x, window.innerWidth - w - 8)) + 'px';
    tip.style.top = Math.max(8, Math.min(y, window.innerHeight - h - 8)) + 'px';
  }
  let activeNode = null;
  document.addEventListener('mouseover', e => {
    const node = e.target && e.target.closest ? e.target.closest('.st-tip') : null;
    if (!node || node === activeNode) return;
    activeNode = node;
    const title = node.getAttribute('data-title') || '';
    const lines = (node.getAttribute('data-lines') || '').split('\n').filter(Boolean);
    tip.innerHTML = `<div class="tt-title">${esc(title)}</div>` + lines.map(l => `<div>${esc(l)}</div>`).join('');
    tip.style.opacity = '1';
    move(e);
  });
  document.addEventListener('mousemove', e => { if (activeNode) move(e); });
  document.addEventListener('mouseout', e => {
    if (!activeNode) return;
    const rel = e.relatedTarget && e.relatedTarget.closest ? e.relatedTarget.closest('.st-tip') : null;
    if (rel !== activeNode) { activeNode = null; tip.style.opacity = '0'; }
  });
  document.addEventListener('click', e => {
    const btn = e.target && e.target.closest ? e.target.closest('.quiz-opt') : null;
    if (!btn) return;
    const qBox = btn.closest('.quiz-q');
    const root = btn.closest('[data-quiz-root]');
    if (!qBox || !root || qBox.classList.contains('answered')) return;
    const ans = Number(qBox.getAttribute('data-answer'));
    const picked = Number(btn.getAttribute('data-opt-idx'));
    qBox.classList.add('answered');
    qBox.setAttribute('data-hit', picked === ans ? '1' : '0');
    qBox.querySelectorAll('.quiz-opt').forEach(b => {
      const idx = Number(b.getAttribute('data-opt-idx'));
      b.disabled = true;
      if (idx === ans) b.classList.add('is-correct');
      else if (idx === picked) b.classList.add('is-wrong');
    });
    const allQ = Array.from(root.querySelectorAll('.quiz-q'));
    if (allQ.every(q => q.classList.contains('answered'))) {
      const hits = allQ.filter(q => q.getAttribute('data-hit') === '1').length;
      const badge = hits === allQ.length ? '骨灰级自我知己' : (hits >= 2 ? '清醒观影人' : '数据比你更懂你');
      const scoreEl = root.querySelector('[data-quiz-score]');
      if (scoreEl) {
        scoreEl.textContent = `自知之明成绩单：答对 ${hits} / ${allQ.length} 题 · 评级「${badge}」`;
        scoreEl.classList.add('show');
      }
    }
  });
})();
"""


def _prune_stale_htmls(output_dir: Path, keep_rel_paths: Set[str]) -> None:
    """Remove obsolete HTML files from prior runs (e.g. newly excluded users or mode switches)."""
    for f in list(output_dir.rglob("*.html")):
        if not f.is_file():
            continue
        rel = f.relative_to(output_dir).as_posix()
        if rel not in keep_rel_paths:
            try:
                f.unlink()
            except OSError:
                pass


def write_all_main_reports(
    report: Dict[str, Any],
    posters_map: Dict[str, str],
    output_dir: Path,
) -> Dict[str, Any]:
    env = Environment(
        loader=DictLoader(TEMPLATES_MAIN),
        autoescape=select_autoescape(["html", "xml"]),
    )
    styles_css = TEMPLATES_MAIN["styles_main.css"]

    output_dir.mkdir(parents=True, exist_ok=True)
    users_dir = output_dir / "users"
    users_dir.mkdir(parents=True, exist_ok=True)

    year = report["year"]
    user_rel_files: Dict[str, str] = {}
    written_users: List[Dict[str, Any]] = []
    used_lower: Set[str] = set()
    user_svgs: Dict[str, Dict[str, str]] = {}

    def _build_svgs(scope: Dict[str, Any], grad_id: str) -> Dict[str, str]:
        return {
            "heatmap": _svg_heatmap_main(scope.get("calendar_days") or {}, scope["year"], scope["end_date"]),
            "monthly": _svg_monthly_main(scope.get("monthly") or [], scope["year"], scope["prev_year"], grad_id),
            "hourly": _svg_hourly_main(scope.get("hourly_hours") or [0.0] * 24),
            "weekday": _html_weekday_main(scope.get("weekday_hours") or [0.0] * 7),
        }

    user_tpl = env.get_template("user_main.html")
    for idx, (uname, udata) in enumerate((report.get("users") or {}).items(), 1):
        svgs = _build_svgs(udata, grad_id=f"goldGradU{idx}")
        user_svgs[uname] = svgs
        needed = _scope_poster_ids(udata)
        user_posters = {iid: posters_map[iid] for iid in needed if iid in posters_map}

        stem = _safe_filename(uname, used_lower=used_lower)
        fname = f"{stem}_{year}.html"
        rel = f"users/{fname}"
        user_rel_files[uname] = rel
        out_path = users_dir / fname
        out_path.write_text(
            user_tpl.render(
                u=udata,
                posters=user_posters,
                svgs=svgs,
                styles_css=styles_css,
                tooltip_js=TOOLTIP_JS_MAIN,
                generated_at=report["generated_at"],
            ),
            encoding="utf-8",
        )
        written_users.append({
            "username": uname,
            "rel_path": rel,
            "size_kb": round(out_path.stat().st_size / 1024.0, 1),
            "hours": udata.get("total_hours", 0),
            "active_days": udata.get("active_days", 0),
            "persona": (udata.get("persona") or {}).get("title") or "",
            "top_work": ((udata.get("signature_work") or {}).get("title") or ""),
        })

    global_svgs = _build_svgs(report["global"], grad_id="goldGradGlobal")
    admin_fname = f"admin_{year}.html"
    admin_path = output_dir / admin_fname
    admin_tpl = env.get_template("admin_main.html")
    admin_path.write_text(
        admin_tpl.render(
            report=report,
            g=report["global"],
            posters=posters_map,
            posters_json=_safe_json_for_script(posters_map),
            user_files_json=_safe_json_for_script(user_rel_files),
            global_svgs=global_svgs,
            user_svgs=user_svgs,
            user_rel_files=user_rel_files,
            styles_css=styles_css,
            tooltip_js=TOOLTIP_JS_MAIN,
        ),
        encoding="utf-8",
    )

    index_path = output_dir / "index.html"
    index_tpl = env.get_template("index_main.html")
    index_path.write_text(
        index_tpl.render(
            report=report,
            g=report["global"],
            admin_file=admin_fname,
            user_rel_files=user_rel_files,
            styles_css=styles_css,
        ),
        encoding="utf-8",
    )

    keep_rels = {"index.html", admin_fname, *user_rel_files.values()}
    _prune_stale_htmls(output_dir, keep_rels)

    return {
        "index_rel": "index.html",
        "admin_rel": admin_fname,
        "admin_size_kb": round(admin_path.stat().st_size / 1024.0, 1),
        "users": written_users,
    }


# ------------------------------------------------------------------
# Emby18 cover collection, SVG generators & renderer
# ------------------------------------------------------------------

def collect_needed_covers18(report: Dict[str, Any]) -> List[Tuple[str, bool]]:
    specs: List[Tuple[str, bool]] = []
    seen: Set[str] = set()

    def _add(iid: str, has_thumb: bool) -> None:
        if iid and iid not in seen:
            seen.add(iid)
            specs.append((iid, has_thumb))

    def _scan_scope(scope: Dict[str, Any]) -> None:
        sa = scope.get("signature_actress")
        if sa and sa.get("cover_item_id"):
            _add(str(sa["cover_item_id"]), bool(sa.get("cover_has_thumb", True)))
        for bucket in ("top_works", "rewatch_works", "shared_works"):
            for w in scope.get(bucket) or []:
                if w.get("item_id"):
                    _add(str(w["item_id"]), bool(w.get("has_thumb", True)))
        sb = scope.get("storyboard")
        if isinstance(sb, dict):
            for sec in sb.get("sections") or []:
                for blk in sec.get("blocks") or []:
                    if blk.get("widget") == "curated_gallery":
                        for w in blk.get("items") or []:
                            if w.get("item_id"):
                                _add(str(w["item_id"]), bool(w.get("has_thumb", True)))

    _scan_scope(report["global"])
    for udata in (report.get("users") or {}).values():
        _scan_scope(udata)
    return specs


def _scope_cover_ids(scope: Dict[str, Any]) -> Set[str]:
    ids: Set[str] = set()
    sa = scope.get("signature_actress")
    if sa and sa.get("cover_item_id"):
        ids.add(str(sa["cover_item_id"]))
    for bucket in ("top_works", "rewatch_works", "shared_works"):
        for w in scope.get(bucket) or []:
            if w.get("item_id"):
                ids.add(str(w["item_id"]))
    sb = scope.get("storyboard")
    if isinstance(sb, dict):
        for sec in sb.get("sections") or []:
            for blk in sec.get("blocks") or []:
                if blk.get("widget") == "curated_gallery":
                    for w in blk.get("items") or []:
                        if w.get("item_id"):
                            ids.add(str(w["item_id"]))
    return ids


def _svg_heatmap18(calendar_days: Dict[str, Dict[str, Any]], year: int, end_date_str: str) -> str:
    cal_map = calendar_days or {}
    start_d = date(year, 1, 1)
    max_d = date(year, 12, 31)
    try:
        end_d = date.fromisoformat(end_date_str)
    except Exception:
        end_d = max_d
    if end_d < start_d or end_d > max_d:
        end_d = max_d

    vals = sorted(x["m"] for x in cal_map.values() if x.get("m", 0) > 0)
    def _q(p: float) -> float:
        return vals[min(len(vals) - 1, int(len(vals) * p))] if vals else 5.0
    t1, t2, t3 = _q(0.25), _q(0.55), _q(0.82)
    colors = ["rgba(255,255,255,0.055)", "#4d2336", "#873759", "#c24b77", "#f07ca1"]
    def _lv(m: float) -> int:
        if m <= 0: return 0
        if m <= t1: return 1
        if m <= t2: return 2
        if m <= t3: return 3
        return 4

    cell, gap = 13, 3
    step = cell + gap
    padL, padT = 28, 20
    rects, month_labels = [], []
    last_month = -1
    col = 0
    cur = start_d
    row = cur.weekday()

    while cur <= end_d:
        ds = cur.isoformat()
        if cur.month != last_month and (cur.day <= 7 or col == 0):
            month_labels.append(f'<text x="{padL + col * step}" y="12" fill="#a59bb2" font-size="10">{cur.month}月</text>')
            last_month = cur.month
        info = cal_map.get(ds)
        mins = info["m"] if info else 0
        lv = _lv(mins)
        x = padL + col * step
        y_pos = padT + row * step
        if info:
            lines = [f'深度观看：{mins} 分钟（{info.get("s", 0)} 次）']
            if info.get("t"):
                lines.append(f'当日主打：{info["t"]}')
            tip_body = " | ".join(lines)
        else:
            tip_body = "当日无深度观影记录"
        rects.append(
            f'<rect class="st-tip" data-title="{ds}" data-lines="{_esc(tip_body)}" '
            f'x="{x}" y="{y_pos}" width="{cell}" height="{cell}" rx="2.5" '
            f'fill="{colors[lv]}" style="cursor:pointer"><title>{_esc(ds + "：" + tip_body)}</title></rect>'
        )
        cur += timedelta(days=1)
        row += 1
        if row == 7:
            row = 0
            col += 1

    total_cols = col if row == 0 else (col + 1)
    W = padL + total_cols * step + 8
    H = padT + 7 * step + 6
    day_labels = "".join(
        f'<text x="12" y="{padT + i * step + 10}" fill="#6f667c" font-size="10" text-anchor="middle">{lbl}</text>'
        for i, lbl in enumerate(["一", "", "三", "", "五", "", "日"])
        if lbl
    )
    sq = "".join(f'<span class="hm-sq" style="background:{c}"></span>' for c in colors)
    min_w = min(740, W)
    return (
        f'<div class="heatmap-scroll">'
        f'<svg viewBox="0 0 {W} {H}" style="min-width:{min_w}px;max-width:{W}px;width:100%;height:auto;">'
        f'{"".join(month_labels)}{day_labels}{"".join(rects)}</svg></div>'
        f'<div class="heatmap-legend"><span>浅</span>{sq}<span>深</span></div>'
    )


def _svg_monthly18(monthly: List[Dict[str, Any]], year: int, prev_year: int, grad_id: str) -> str:
    W, H, padL, padR, padT, padB = 640, 224, 38, 14, 24, 28
    cw, ch = W - padL - padR, H - padT - padB
    max_val = max(0.5, *(max(m["hours"], m["prev_hours"]) for m in monthly)) if monthly else 1.0
    peak_cur = max((m["hours"] for m in monthly), default=0.0)
    peak_idx = next((i for i, m in enumerate(monthly) if m["hours"] == peak_cur and peak_cur > 0), -1)
    step_w = cw / 12.0
    has_prev = any(m["prev_hours"] > 0 for m in monthly)

    grid = []
    for i in range(5):
        val = (max_val / 4.0) * i
        y = padT + ch - (ch * i / 4.0)
        lbl = str(round(val)) if val >= 10 else f"{val:.1f}"
        grid.append(f'<line x1="{padL}" y1="{y:.1f}" x2="{W - padR}" y2="{y:.1f}" stroke="rgba(255,255,255,0.06)" />')
        grid.append(f'<text x="{padL - 8}" y="{y + 4:.1f}" fill="#6f667c" font-size="10" text-anchor="end">{lbl}</text>')

    bars = []
    for idx, m in enumerate(monthly):
        cx = padL + step_w * idx + step_w / 2.0
        bar_w = min(16.0, step_w * 0.34) if has_prev else min(24.0, step_w * 0.52)
        h_cur = (m["hours"] / max_val) * ch
        y_cur = padT + ch - h_cur
        if has_prev:
            h_prev = (m["prev_hours"] / max_val) * ch
            y_prev = padT + ch - h_prev
            bars.append(
                f'<rect x="{cx - bar_w - 1.5:.1f}" y="{y_prev:.1f}" width="{bar_w:.1f}" '
                f'height="{max(0.0, h_prev):.1f}" rx="3" fill="rgba(159,127,232,0.45)" />'
            )
            bars.append(
                f'<rect x="{cx + 1.5:.1f}" y="{y_cur:.1f}" width="{bar_w:.1f}" '
                f'height="{max(0.0, h_cur):.1f}" rx="3" fill="url(#{grad_id})" />'
            )
            cur_center = cx + 1.5 + bar_w / 2.0
        else:
            bars.append(
                f'<rect x="{cx - bar_w / 2.0:.1f}" y="{y_cur:.1f}" width="{bar_w:.1f}" '
                f'height="{max(0.0, h_cur):.1f}" rx="4" fill="url(#{grad_id})" />'
            )
            cur_center = cx
        if idx == peak_idx:
            bars.append(
                f'<text x="{cur_center:.1f}" y="{max(13.0, y_cur - 6):.1f}" fill="#f283a4" '
                f'font-size="10" font-weight="600" text-anchor="middle">{m["hours"]}h</text>'
            )
        tip_lines = [f'{year} 年：{m["hours"]} 小时（{m["sessions"]} 次深度观看）']
        if has_prev:
            tip_lines.append(f'{prev_year} 年：{m["prev_hours"]} 小时（{m["prev_sessions"]} 次）')
        tip_title = f'{m["month"]} 月观影统计'
        tip_body = " | ".join(tip_lines)
        bars.append(
            f'<rect class="st-tip" data-title="{_esc(tip_title)}" data-lines="{_esc(tip_body)}" '
            f'x="{padL + step_w * idx:.1f}" y="{padT}" width="{step_w:.1f}" height="{ch}" '
            f'fill="transparent" style="cursor:pointer"><title>{_esc(tip_title + "：" + tip_body)}</title></rect>'
        )
        bars.append(f'<text x="{cx:.1f}" y="{H - 7}" fill="#a59bb2" font-size="11" text-anchor="middle">{m["month"]}月</text>')

    prev_leg = (
        f'<span class="legend-item"><span class="legend-swatch" style="background:rgba(159,127,232,0.65)"></span>{prev_year} 年同期</span>'
        if has_prev else ""
    )
    return (
        f'<svg viewBox="0 0 {W} {H}"><defs>'
        f'<linearGradient id="{grad_id}" x1="0" y1="0" x2="0" y2="1">'
        f'<stop offset="0%" stop-color="#f283a4"/><stop offset="100%" stop-color="#be436b"/>'
        f'</linearGradient></defs>{"".join(grid)}{"".join(bars)}</svg>'
        f'<div class="legend-row">'
        f'<span class="legend-item"><span class="legend-swatch" style="background:var(--rose)"></span>{year} 年时长（小时）</span>'
        f'{prev_leg}</div>'
    )


def _svg_hourly18(hourly: List[float]) -> str:
    W, H, padL, padR, padT, padB = 560, 198, 32, 10, 22, 26
    cw, ch = W - padL - padR, H - padT - padB
    max_val = max(0.2, *hourly) if hourly else 0.5
    peak_val = max(hourly) if hourly else 0.0
    peak_h = next((i for i, v in enumerate(hourly) if v == peak_val and peak_val > 0), -1)
    step = cw / 24.0
    parts = []
    for i in range(4):
        y = padT + ch - (ch * i / 3.0)
        parts.append(f'<line x1="{padL}" y1="{y:.1f}" x2="{W - padR}" y2="{y:.1f}" stroke="rgba(255,255,255,0.06)" />')
    for h, val in enumerate(hourly):
        bh = (val / max_val) * ch
        x = padL + h * step + 2.0
        bw = max(4.0, step - 4.0)
        y = padT + ch - bh
        color = "#e06388" if h < 5 else ("#e6b07e" if h >= 19 else "#9f7fe8")
        parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{bw:.1f}" height="{max(1.0, bh):.1f}" rx="3" fill="{color}" opacity="0.92" />')
        if h == peak_h:
            if h >= 21:
                tx, anchor = W - padR, "end"
            elif h <= 2:
                tx, anchor = padL, "start"
            else:
                tx, anchor = x + bw / 2.0, "middle"
            parts.append(
                f'<text x="{tx:.1f}" y="{max(13.0, y - 6):.1f}" fill="{color}" '
                f'font-size="10" font-weight="600" text-anchor="{anchor}">{h:02d}:00 · {val:.1f}h</text>'
            )
        label = f"{h:02d}:00 - {(h + 1) % 24:02d}:00"
        mins = round(val * 60)
        line = f"累计深度观看：{val:.1f} 小时（{mins} 分钟）"
        parts.append(
            f'<rect class="st-tip" data-title="{_esc(label)}" data-lines="{_esc(line)}" '
            f'x="{padL + h * step:.1f}" y="{padT}" width="{step:.1f}" height="{ch}" '
            f'fill="transparent" style="cursor:pointer"><title>{_esc(label + "：" + line)}</title></rect>'
        )
        if h % 3 == 0:
            parts.append(f'<text x="{x + bw / 2.0:.1f}" y="{H - 7}" fill="#a59bb2" font-size="10" text-anchor="middle">{h:02d}:00</text>')
    return (
        f'<svg viewBox="0 0 {W} {H}">{"".join(parts)}</svg>'
        f'<div class="legend-row">'
        f'<span class="legend-item"><span class="legend-swatch" style="background:var(--rose)"></span>深夜 00:00–04:59</span>'
        f'<span class="legend-item"><span class="legend-swatch" style="background:var(--violet)"></span>日间 05:00–18:59</span>'
        f'<span class="legend-item"><span class="legend-swatch" style="background:var(--champagne)"></span>晚间 19:00–23:59</span>'
        f'</div>'
    )


def _html_weekday18(weekday_hours: List[float]) -> str:
    names = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"]
    max_val = max(0.2, *weekday_hours) if weekday_hours else 0.5
    tot = sum(weekday_hours) or 1.0
    rows = []
    for i, n in enumerate(names):
        h = weekday_hours[i] if i < len(weekday_hours) else 0.0
        pct = h / tot * 100.0
        w = max(4, round(h / max_val * 100)) if h > 0 else 0
        cls = "" if i >= 5 else "violet"
        suffix = "（周末）" if i >= 5 else ""
        rows.append(
            f'<div class="bar-row">'
            f'<div class="bar-top"><span class="bar-name">{n}{suffix}</span>'
            f'<span class="bar-val num">{h:.1f} 小时 · {pct:.1f}%</span></div>'
            f'<div class="bar-track"><div class="bar-fill {cls}" style="width:{w}%"></div></div>'
            f"</div>"
        )
    return '<div class="bar-list">' + "".join(rows) + "</div>"


TOOLTIP_JS_18 = r"""
(function() {
  const tip = document.getElementById('tooltip');
  if (!tip) return;
  document.querySelectorAll('.st-tip > title').forEach(t => t.remove());
  function esc(s) {
    return String(s || '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
  }
  function move(e) {
    const pad = 14, w = tip.offsetWidth || 200, h = tip.offsetHeight || 60;
    let x = e.clientX + pad, y = e.clientY + pad;
    if (x + w > window.innerWidth - 10) x = e.clientX - w - pad;
    if (y + h > window.innerHeight - 10) y = e.clientY - h - pad;
    tip.style.left = Math.max(8, Math.min(x, window.innerWidth - w - 8)) + 'px';
    tip.style.top = Math.max(8, Math.min(y, window.innerHeight - h - 8)) + 'px';
  }
  let activeNode = null;
  document.addEventListener('mouseover', e => {
    const node = e.target && e.target.closest ? e.target.closest('.st-tip') : null;
    if (!node || node === activeNode) return;
    activeNode = node;
    const title = node.getAttribute('data-title') || '';
    const lines = (node.getAttribute('data-lines') || '').split(' | ').filter(Boolean);
    tip.innerHTML = `<div class="tt-title">${esc(title)}</div>` + lines.map(l => `<div>${esc(l)}</div>`).join('');
    tip.style.opacity = '1';
    move(e);
  });
  document.addEventListener('mousemove', e => { if (activeNode) move(e); });
  document.addEventListener('mouseout', e => {
    if (!activeNode) return;
    const rel = e.relatedTarget && e.relatedTarget.closest ? e.relatedTarget.closest('.st-tip') : null;
    if (rel !== activeNode) { activeNode = null; tip.style.opacity = '0'; }
  });
  document.addEventListener('keydown', e => {
    if (e.key === 'Escape') {
      const cb = document.getElementById('privacy-toggle');
      if (cb) cb.checked = true;
      document.querySelectorAll('.share-redact-cb').forEach(scb => { scb.checked = true; });
    }
  });
  document.addEventListener('click', e => {
    const btn = e.target && e.target.closest ? e.target.closest('.quiz-opt') : null;
    if (!btn) return;
    const qBox = btn.closest('.quiz-q');
    const root = btn.closest('[data-quiz-root]');
    if (!qBox || !root || qBox.classList.contains('answered')) return;
    const ans = Number(qBox.getAttribute('data-answer'));
    const picked = Number(btn.getAttribute('data-opt-idx'));
    qBox.classList.add('answered');
    qBox.setAttribute('data-hit', picked === ans ? '1' : '0');
    qBox.querySelectorAll('.quiz-opt').forEach(b => {
      const idx = Number(b.getAttribute('data-opt-idx'));
      b.disabled = true;
      if (idx === ans) b.classList.add('is-correct');
      else if (idx === picked) b.classList.add('is-wrong');
    });
    const allQ = Array.from(root.querySelectorAll('.quiz-q'));
    if (allQ.every(q => q.classList.contains('answered'))) {
      const hits = allQ.filter(q => q.getAttribute('data-hit') === '1').length;
      const badge = hits === allQ.length ? '暗夜头号知己' : (hits >= 2 ? '清醒老司机' : '数据比你更懂你');
      const scoreEl = root.querySelector('[data-quiz-score]');
      if (scoreEl) {
        scoreEl.textContent = `自知之明成绩单：答对 ${hits} / ${allQ.length} 题 · 评级「${badge}」`;
        scoreEl.classList.add('show');
      }
    }
  });
})();
"""


def write_all_emby18_reports(
    report: Dict[str, Any],
    covers_map: Dict[str, str],
    output_dir: Path,
) -> Dict[str, Any]:
    env = Environment(
        loader=DictLoader(TEMPLATES_18),
        autoescape=select_autoescape(["html", "xml"]),
    )
    styles_css = TEMPLATES_18["styles_18.css"]

    output_dir.mkdir(parents=True, exist_ok=True)
    users_dir = output_dir / "users"
    users_dir.mkdir(parents=True, exist_ok=True)

    year = report["year"]
    user_rel_files: Dict[str, str] = {}
    written_users: List[Dict[str, Any]] = []
    used_lower: Set[str] = set()
    user_svgs: Dict[str, Dict[str, str]] = {}

    def _build_svgs(scope: Dict[str, Any], grad_id: str) -> Dict[str, str]:
        return {
            "heatmap": _svg_heatmap18(scope.get("calendar_days") or {}, scope["year"], scope["end_date"]),
            "monthly": _svg_monthly18(scope.get("monthly") or [], scope["year"], scope["prev_year"], grad_id),
            "hourly": _svg_hourly18(scope.get("hourly_hours") or [0.0] * 24),
            "weekday": _html_weekday18(scope.get("weekday_hours") or [0.0] * 7),
        }

    user_tpl = env.get_template("user_18.html")
    for idx, (uname, udata) in enumerate((report.get("users") or {}).items(), 1):
        svgs = _build_svgs(udata, grad_id=f"roseGradU{idx}")
        user_svgs[uname] = svgs
        needed = _scope_cover_ids(udata)
        user_covers = {iid: covers_map[iid] for iid in needed if iid in covers_map}

        stem = _safe_filename(uname, used_lower=used_lower)
        fname = f"{stem}_{year}.html"
        rel = f"users/{fname}"
        user_rel_files[uname] = rel
        out_path = users_dir / fname
        out_path.write_text(
            user_tpl.render(
                u=udata,
                covers=user_covers,
                svgs=svgs,
                styles_css=styles_css,
                tooltip_js=TOOLTIP_JS_18,
                generated_at=report["generated_at"],
            ),
            encoding="utf-8",
        )
        written_users.append({
            "username": uname,
            "rel_path": rel,
            "size_kb": round(out_path.stat().st_size / 1024.0, 1),
            "hours": udata.get("deep_hours", 0),
            "active_days": udata.get("active_days", 0),
            "persona": (udata.get("persona") or {}).get("title") or "",
            "top_work": ((udata.get("signature_actress") or {}).get("name") or ""),
        })

    global_svgs = _build_svgs(report["global"], grad_id="roseGradGlobal")
    admin_fname = f"admin18_{year}.html"
    admin_path = output_dir / admin_fname
    admin_tpl = env.get_template("admin_18.html")
    admin_path.write_text(
        admin_tpl.render(
            report=report,
            g=report["global"],
            covers=covers_map,
            global_svgs=global_svgs,
            user_svgs=user_svgs,
            user_rel_files=user_rel_files,
            styles_css=styles_css,
            tooltip_js=TOOLTIP_JS_18,
        ),
        encoding="utf-8",
    )

    index_path = output_dir / "index.html"
    index_tpl = env.get_template("index_18.html")
    index_path.write_text(
        index_tpl.render(
            report=report,
            g=report["global"],
            admin_file=admin_fname,
            user_rel_files=user_rel_files,
            styles_css=styles_css,
        ),
        encoding="utf-8",
    )

    keep_rels = {"index.html", admin_fname, *user_rel_files.values()}
    _prune_stale_htmls(output_dir, keep_rels)

    return {
        "index_rel": "index.html",
        "admin_rel": admin_fname,
        "admin_size_kb": round(admin_path.stat().st_size / 1024.0, 1),
        "users": written_users,
    }
