"""独立内置豆瓣公开数据源（免 Cookie、增量缓存、限流熔断与多用户口味融合，纯 Python 零宿主依赖）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import re
import time
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
import requests

from .discovery import (
    MediaLibrarySnapshot,
    MediaSeed,
    _finalize_seed_lists,
    normalize_title,
    parse_iso_datetime,
)

_CACHE_SCHEMA_VERSION = 2  # v2: status=mark 想看修正 + public_rating/comment/tags + total 尾页判断
_PAGE_SIZE = 50
_MAX_INITIAL_DONE_PAGES = 30  # 首次回填最多 1,500 条看过
_MAX_INITIAL_WISH_PAGES = 16  # 想看最多 800 条（Douban Rexxar 使用 status=mark）
_MAX_INCREMENTAL_PAGES = 6    # 日常增量最多翻 6 页
_MAX_DONE_ITEMS_CAP = 1500    # 单用户持久化上限，防止 plugindata 无限膨胀
_MAX_WISH_ITEMS_CAP = 800
_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
_MIN_SYNC_INTERVAL_HOURS = 12.0
_CIRCUIT_BREAK_HOURS = 6.0

_PEOPLE_URL_RE = re.compile(
    r"(?:^|https?://)(?:(?:www|m|movie)\.)?douban\.com/people/([A-Za-z0-9._-]{1,64})(?:/|$|\?|#)",
    re.IGNORECASE,
)
_VALID_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_LINE_PAIR_RE = re.compile(r"^([^=：:,]+?)\s*[=：:,]\s*(.+)$")
_YEAR_PREFIX_RE = re.compile(r"^\s*((?:19|20)\d{2})\b")
_TV_SEASON_SUFFIX_RE = re.compile(
    r"(?:(?:[\s·:：\-]*)第\s*[一二三四五六七八九十百\d]{1,3}\s*季|(?:[\s·:：\-]+)(?:Season\s*\d{1,2}|S0?\d{1,2}))\s*$",
    re.IGNORECASE,
)
_RESERVED_IDS = frozenset({".", "..", "people", "mine", "subject", "movie", "tv", "search"})

_DOUBAN_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148"
    ),
    "Referer": "https://m.douban.com/mine/movie",
    "Accept": "application/json, text/plain, */*",
}


def normalize_douban_id(raw: Any) -> str:
    """规范化豆瓣用户 ID 或主页链接（支持 www/m/movie 域名），拒绝非法字符与路径穿越。"""
    if raw is None:
        return ""
    s = str(raw).strip()
    if not s:
        return ""
    m = _PEOPLE_URL_RE.search(s)
    if m:
        s = m.group(1).strip()
    if not s or s.lower() in _RESERVED_IDS or ".." in s:
        return ""
    return s if _VALID_ID_RE.match(s) else ""


def strip_tv_season_suffix(title: str) -> Tuple[str, bool]:
    """去除豆瓣剧集标题末尾的季号后缀（如「权力的游戏 第二季」「黑镜 S02」），返回 (基础剧名, 是否含季后缀)。"""
    cleaned = str(title or "").strip()
    if not cleaned:
        return "", False
    m = _TV_SEASON_SUFFIX_RE.search(cleaned)
    if not m:
        return cleaned, False
    base = cleaned[: m.start()].strip()
    return (base, True) if base else (cleaned, False)


def parse_douban_user_lines(raw_text: Any) -> List[Tuple[Optional[str], str]]:
    """
    解析多行豆瓣用户配置，支持两种写法混合：
    - `Emby用户名=豆瓣ID或主页链接`（与 Emby.DailyPicks 格式完全通用，可合并去重）
    - 纯 `豆瓣ID或主页链接`（不绑定 Emby 用户也可作为独立家庭成员参与淘片）
    """
    if not raw_text:
        return []
    entries: List[Tuple[Optional[str], str]] = []
    seen_ids: set[str] = set()
    for raw_line in str(raw_text).splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        emby_user: Optional[str] = None
        raw_did = line
        if not line.lower().startswith(("http://", "https://")):
            m = _LINE_PAIR_RE.match(line)
            if m:
                left = m.group(1).strip()
                right = m.group(2).strip()
                if left and right:
                    emby_user = left
                    raw_did = right
        did = normalize_douban_id(raw_did)
        if not did:
            continue
        did_l = did.casefold()
        if did_l in seen_ids:
            continue
        seen_ids.add(did_l)
        entries.append((emby_user, did))
    return entries


def _safe_star_rating(val: Any) -> int:
    if isinstance(val, bool) or val is None:
        return 0
    try:
        rv = int(round(float(val)))
        return rv if 1 <= rv <= 5 else 0
    except (TypeError, ValueError, OverflowError):
        return 0


def _safe_public_rating(val: Any) -> float:
    if isinstance(val, bool) or val is None:
        return 0.0
    try:
        rv = float(val)
        return round(rv, 1) if 0.0 < rv <= 10.0 else 0.0
    except (TypeError, ValueError, OverflowError):
        return 0.0


def _sanitize_short_text(val: Any, max_len: int = 100) -> str:
    if not val:
        return ""
    text = re.sub(r"[\x00-\x1f\x7f]+", " ", str(val))
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > max_len:
        return text[: max(1, max_len - 1)].rstrip() + "…"
    return text


def parse_interest_entry(raw: Any, status: str) -> Optional[Dict[str, Any]]:
    """将豆瓣 Rexxar interest 字典提炼为紧凑持久化结构。"""
    if not isinstance(raw, Mapping):
        return None
    raw_status = str(raw.get("status") or "").strip().lower()
    if raw_status:
        expected_raw = "mark" if status == "wish" else status.lower()
        if raw_status != expected_raw:
            return None
    subj = raw.get("subject")
    if not isinstance(subj, Mapping):
        return None
    sid = str(subj.get("id") or "").strip()
    title = str(subj.get("title") or "").strip()
    if not sid or not title:
        return None

    stype = str(subj.get("type") or "").strip().lower()
    if stype not in ("movie", "tv"):
        stype = "movie"

    card_sub = str(subj.get("card_subtitle") or "").strip()
    year = str(subj.get("year") or "").strip()
    if not year and card_sub:
        ym = _YEAR_PREFIX_RE.match(card_sub)
        if ym:
            year = ym.group(1)

    r_obj = raw.get("rating")
    rating = _safe_star_rating(r_obj.get("value") if isinstance(r_obj, Mapping) else 0)

    sr_obj = subj.get("rating")
    public_rating = _safe_public_rating(sr_obj.get("value") if isinstance(sr_obj, Mapping) else 0)
    comment = _sanitize_short_text(raw.get("comment"), 100)
    user_tags: List[str] = []
    for t in raw.get("tags") or []:
        ts = _sanitize_short_text(t, 20)
        if ts and ts not in user_tags:
            user_tags.append(ts)
            if len(user_tags) >= 6:
                break

    genres: List[str] = []
    for g in subj.get("genres") or []:
        gs = str(g or "").strip()
        if gs and gs not in genres:
            genres.append(gs)
    if not genres and card_sub:
        parts = [p.strip() for p in card_sub.split("/")]
        if len(parts) >= 3:
            for tok in parts[2].split():
                if tok and tok not in genres:
                    genres.append(tok)

    directors: List[str] = []
    for d in (subj.get("directors") or [])[:2]:
        nm = str(d.get("name") if isinstance(d, Mapping) else d or "").strip()
        if nm and nm not in directors:
            directors.append(nm)

    return {
        "subject_id": sid,
        "title": title,
        "year": year,
        "type": stype,
        "status": status,
        "rating": rating,
        "public_rating": public_rating,
        "create_time": str(raw.get("create_time") or "").strip(),
        "comment": comment,
        "tags": user_tags,
        "genres": genres,
        "directors": directors,
    }


def _get_json_bounded(
    session: requests.Session,
    url: str,
    *,
    timeout: float = 10.0,
) -> Tuple[int, Optional[Dict[str, Any]]]:
    resp = session.get(url, headers=_DOUBAN_HEADERS, timeout=timeout, allow_redirects=False, stream=True)
    status = int(resp.status_code)
    if status < 200 or status >= 300:
        resp.close()
        return status, None
    chunks: List[bytes] = []
    total = 0
    try:
        for chunk in resp.iter_content(chunk_size=8192):
            if not chunk:
                continue
            total += len(chunk)
            if total > _MAX_RESPONSE_BYTES:
                break
            chunks.append(chunk)
    finally:
        resp.close()
    try:
        data = json.loads(b"".join(chunks).decode("utf-8", errors="ignore"))
        return status, data if isinstance(data, dict) else None
    except Exception:  # noqa: BLE001
        return status, None


def _is_rate_limited(status: int) -> bool:
    return status in (403, 418, 429)


def _sleep_interruptible(seconds: float, stop_event: Any) -> bool:
    """可中断等待，返回 True 表示收到停止信号。"""
    if seconds <= 0:
        return bool(stop_event is not None and getattr(stop_event, "is_set", lambda: False)())
    if stop_event is not None and hasattr(stop_event, "wait"):
        return bool(stop_event.wait(seconds))
    time.sleep(seconds)
    return False


def sync_douban_cache(
    cache: Optional[Dict[str, Any]],
    user_entries: Sequence[Tuple[Optional[str], str]],
    *,
    now_utc: Optional[datetime] = None,
    force_refresh: bool = False,
    timeout: float = 10.0,
    page_delay_sec: float = 0.55,
    session: Optional[requests.Session] = None,
    stop_event: Any = None,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    增量同步豆瓣公开用户缓存（遇限流熔断并保留已拉取进度，绝不抛出阻塞主流程）。
    返回 (updated_cache, stats_dict)。
    """
    ref_now = now_utc or datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)

    # 规范化并去重传入用户列表（防直调传入非法 ID）
    clean_entries: List[Tuple[Optional[str], str]] = []
    active_dids: set[str] = set()
    for emby_u, raw_did in user_entries or ():
        did = normalize_douban_id(raw_did)
        if not did:
            continue
        did_l = did.casefold()
        if did_l in active_dids:
            continue
        active_dids.add(did_l)
        clean_entries.append((emby_u, did))

    doc: Dict[str, Any] = dict(cache) if isinstance(cache, Mapping) else {}
    users_map: Dict[str, Dict[str, Any]] = {}
    pruned_any = False
    raw_users = doc.get("users")
    if isinstance(raw_users, Mapping):
        for k, v in raw_users.items():
            if not isinstance(k, str) or not isinstance(v, Mapping):
                continue
            if active_dids and k.casefold() not in active_dids:
                pruned_any = True
                continue
            users_map[k] = {
                "douban_id": str(v.get("douban_id") or k),
                "nickname": str(v.get("nickname") or ""),
                "last_sync_utc": str(v.get("last_sync_utc") or ""),
                "schema_version": int(v.get("schema_version") or 0),
                "full_done_backfill": bool(v.get("full_done_backfill")),
                "full_wish_backfill": bool(v.get("full_wish_backfill")),
                "done_items": list(v.get("done_items") or [])[:_MAX_DONE_ITEMS_CAP],
                "wish_items": list(v.get("wish_items") or [])[:_MAX_WISH_ITEMS_CAP],
            }
    doc["users"] = users_map

    stats: Dict[str, Any] = {
        "synced_users": 0,
        "cached_users": 0,
        "rate_limited": False,
        "errors": 0,
        "dirty": pruned_any,
    }
    if not clean_entries:
        return doc, stats

    circuit_until = parse_iso_datetime(doc.get("circuit_open_until_utc"))
    if not force_refresh and circuit_until is not None and ref_now < circuit_until:
        stats["rate_limited"] = True
        stats["cached_users"] = sum(1 for _eu, did in clean_entries if did in users_map)
        return doc, stats

    own_session = session is None
    sess = session or requests.Session()
    consecutive_errors = 0

    try:
        for _emby_user, did in clean_entries:
            if stop_event is not None and getattr(stop_event, "is_set", lambda: False)():
                break
            ucache = users_map.setdefault(
                did,
                {
                    "douban_id": did,
                    "nickname": "",
                    "last_sync_utc": "",
                    "schema_version": 0,
                    "full_done_backfill": False,
                    "full_wish_backfill": False,
                    "done_items": [],
                    "wish_items": [],
                },
            )
            needs_upgrade = int(ucache.get("schema_version") or 0) < _CACHE_SCHEMA_VERSION
            last_sync = parse_iso_datetime(ucache.get("last_sync_utc"))
            if (
                not force_refresh
                and not needs_upgrade
                and ucache.get("full_done_backfill")
                and ucache.get("full_wish_backfill")
                and last_sync is not None
                and (ref_now - last_sync) < timedelta(hours=_MIN_SYNC_INTERVAL_HOURS)
            ):
                stats["cached_users"] += 1
                continue
            if needs_upgrade:
                # 立即清空旧版受 status=wish 污染的想看缓存并升级 schema_version，
                # 避免 wish 中途触发限流后下次重试重复全量拉取 30 页 done
                ucache["full_done_backfill"] = False
                ucache["full_wish_backfill"] = False
                ucache["wish_items"] = []
                ucache["schema_version"] = _CACHE_SCHEMA_VERSION
                stats["dirty"] = True

            try:
                if not ucache.get("nickname"):
                    st_p, p_data = _get_json_bounded(
                        sess,
                        f"https://m.douban.com/rexxar/api/v2/user/{did}",
                        timeout=timeout,
                    )
                    if _is_rate_limited(st_p):
                        doc["circuit_open_until_utc"] = (ref_now + timedelta(hours=_CIRCUIT_BREAK_HOURS)).isoformat()
                        stats["rate_limited"] = True
                        stats["dirty"] = True
                        break
                    if st_p == 404:
                        # 用户不存在或主页不可见：单用户跳过，不触发全局 6 小时熔断
                        stats["errors"] += 1
                        continue
                    if isinstance(p_data, dict) and p_data.get("name"):
                        ucache["nickname"] = str(p_data["name"]).strip()
                        stats["dirty"] = True

                done_res = _sync_single_status(
                    sess,
                    did,
                    "done",
                    ucache["done_items"],
                    is_incremental=bool(ucache.get("full_done_backfill")),
                    max_initial_pages=_MAX_INITIAL_DONE_PAGES,
                    replace_on_complete=False,
                    item_cap=_MAX_DONE_ITEMS_CAP,
                    timeout=timeout,
                    page_delay_sec=page_delay_sec,
                    stop_event=stop_event,
                )
                if done_res["merged"]:
                    stats["dirty"] = True
                if done_res["stopped"]:
                    break
                if done_res["rate_limited"]:
                    doc["circuit_open_until_utc"] = (ref_now + timedelta(hours=_CIRCUIT_BREAK_HOURS)).isoformat()
                    stats["rate_limited"] = True
                    stats["dirty"] = True
                    break
                if done_res["not_found"]:
                    stats["errors"] += 1
                    continue
                if not done_res["ok"]:
                    stats["errors"] += 1
                    consecutive_errors += 1
                    if consecutive_errors >= 2:
                        doc["circuit_open_until_utc"] = (ref_now + timedelta(hours=_CIRCUIT_BREAK_HOURS)).isoformat()
                        stats["dirty"] = True
                        break
                    continue

                ucache["full_done_backfill"] = True
                stats["dirty"] = True

                if stop_event is not None and getattr(stop_event, "is_set", lambda: False)():
                    break

                wish_res = _sync_single_status(
                    sess,
                    did,
                    "wish",
                    ucache["wish_items"],
                    is_incremental=False,
                    max_initial_pages=_MAX_INITIAL_WISH_PAGES,
                    replace_on_complete=True,
                    item_cap=_MAX_WISH_ITEMS_CAP,
                    timeout=timeout,
                    page_delay_sec=page_delay_sec,
                    stop_event=stop_event,
                )
                if wish_res["merged"]:
                    stats["dirty"] = True
                if wish_res["stopped"]:
                    break
                if wish_res["rate_limited"]:
                    doc["circuit_open_until_utc"] = (ref_now + timedelta(hours=_CIRCUIT_BREAK_HOURS)).isoformat()
                    stats["rate_limited"] = True
                    stats["dirty"] = True
                    break
                if not wish_res["ok"]:
                    stats["errors"] += 1
                    continue

                ucache["full_wish_backfill"] = True
                ucache["schema_version"] = _CACHE_SCHEMA_VERSION
                ucache["last_sync_utc"] = ref_now.isoformat()
                consecutive_errors = 0
                stats["synced_users"] += 1
            except Exception:  # noqa: BLE001
                stats["errors"] += 1
                consecutive_errors += 1
                if consecutive_errors >= 2:
                    doc["circuit_open_until_utc"] = (ref_now + timedelta(hours=_CIRCUIT_BREAK_HOURS)).isoformat()
                    stats["dirty"] = True
                    break
    finally:
        if own_session:
            try:
                sess.close()
            except Exception:  # noqa: BLE001
                pass

    return doc, stats


def _merge_items_dedup(
    fetched_new: Sequence[Dict[str, Any]],
    existing_list: List[Dict[str, Any]],
    *,
    replace: bool,
    item_cap: int,
) -> bool:
    if replace:
        seen: set[str] = set()
        fresh: List[Dict[str, Any]] = []
        for it in fetched_new:
            sid = str(it.get("subject_id") or "")
            if sid and sid not in seen:
                seen.add(sid)
                fresh.append(it)
                if len(fresh) >= item_cap:
                    break
        existing_list[:] = fresh
        return True

    if not fetched_new:
        return False
    seen = set()
    merged: List[Dict[str, Any]] = []
    for it in fetched_new:
        sid = str(it.get("subject_id") or "")
        if sid and sid not in seen:
            seen.add(sid)
            merged.append(it)
            if len(merged) >= item_cap:
                break
    if len(merged) < item_cap:
        for it in existing_list:
            if isinstance(it, dict) and it.get("subject_id"):
                sid = str(it["subject_id"])
                if sid not in seen:
                    seen.add(sid)
                    merged.append(it)
                    if len(merged) >= item_cap:
                        break
    existing_list[:] = merged
    return True


def _sync_single_status(
    sess: requests.Session,
    douban_id: str,
    status: str,
    existing_list: List[Dict[str, Any]],
    *,
    is_incremental: bool,
    max_initial_pages: int,
    replace_on_complete: bool,
    item_cap: int,
    timeout: float,
    page_delay_sec: float,
    stop_event: Any = None,
) -> Dict[str, bool]:
    """返回 {'ok', 'rate_limited', 'stopped', 'not_found', 'merged'}；限流或停止时仍保留已拉取的分页进度。"""
    existing_by_sid: Dict[str, Dict[str, Any]] = {}
    for it in existing_list:
        if isinstance(it, dict) and it.get("subject_id"):
            existing_by_sid[str(it["subject_id"])] = it

    max_pages = _MAX_INCREMENTAL_PAGES if is_incremental else max_initial_pages
    fetched_new: List[Dict[str, Any]] = []
    hit_known = False
    stopped = False

    # Douban Rexxar 使用 status=mark 表示「想看」；传 status=wish 会混返全部状态！
    api_status = "mark" if status == "wish" else status
    for page in range(max_pages):
        if stop_event is not None and getattr(stop_event, "is_set", lambda: False)():
            stopped = True
            break
        start = page * _PAGE_SIZE
        url = (
            f"https://m.douban.com/rexxar/api/v2/user/{douban_id}/interests"
            f"?type=movie&status={api_status}&count={_PAGE_SIZE}&start={start}"
        )
        http_code, data = _get_json_bounded(sess, url, timeout=timeout)
        if _is_rate_limited(http_code):
            merged = _merge_items_dedup(fetched_new, existing_list, replace=False, item_cap=item_cap)
            return {"ok": False, "rate_limited": True, "stopped": False, "not_found": False, "merged": merged}
        if http_code == 404:
            return {"ok": False, "rate_limited": False, "stopped": False, "not_found": True, "merged": False}
        if http_code < 200 or http_code >= 300 or not isinstance(data, dict):
            merged = _merge_items_dedup(fetched_new, existing_list, replace=False, item_cap=item_cap)
            return {"ok": False, "rate_limited": False, "stopped": False, "not_found": False, "merged": merged}

        total = int(data.get("total") or 0)
        batch = data.get("interests")
        if not isinstance(batch, list) or not batch:
            break

        for raw_entry in batch:
            parsed = parse_interest_entry(raw_entry, status)
            if parsed is None:
                continue
            sid = parsed["subject_id"]
            prev = existing_by_sid.get(sid)
            if (
                is_incremental
                and prev is not None
                and str(prev.get("create_time") or "") == parsed["create_time"]
                and _safe_star_rating(prev.get("rating")) == parsed["rating"]
                and str(prev.get("comment") or "") == parsed["comment"]
            ):
                hit_known = True
                break
            fetched_new.append(parsed)

        # 豆瓣 Rexxar 在某页包含已下架/隐藏条目时会返回 48~49 条（少于 _PAGE_SIZE），但后续页仍有数据；
        # 只要返回了 total，必须以 start + _PAGE_SIZE >= total 判断尾页，仅在无 total 时回退到 len(batch) < _PAGE_SIZE。
        if hit_known or ((start + _PAGE_SIZE >= total) if total > 0 else (len(batch) < _PAGE_SIZE)):
            break
        if _sleep_interruptible(page_delay_sec, stop_event):
            stopped = True
            break

    if stopped:
        merged = _merge_items_dedup(fetched_new, existing_list, replace=False, item_cap=item_cap)
        return {"ok": False, "rate_limited": False, "stopped": True, "not_found": False, "merged": merged}

    # 完整跑完（含自然结束或正常到达 max_pages 上限）：想看列表直接全量替换以清理已取消想看的条目
    merged = _merge_items_dedup(fetched_new, existing_list, replace=replace_on_complete, item_cap=item_cap)
    return {"ok": True, "rate_limited": False, "stopped": False, "not_found": False, "merged": merged}


def _is_in_library_title_keys(
    snap: MediaLibrarySnapshot,
    mtype: str,
    norm_title: str,
    year: str,
    *,
    has_season_suffix: bool = False,
) -> bool:
    if not norm_title:
        return False
    if mtype == "tv":
        if has_season_suffix or not year:
            return (mtype, norm_title, "") in snap.title_keys
        if (mtype, norm_title, year) in snap.title_keys or (mtype, norm_title, "") in snap.title_keys:
            return True
        return False
    if year and year.isdigit():
        yi = int(year)
        for y in (year, str(yi - 1), str(yi + 1)):
            if (mtype, norm_title, y) in snap.title_keys:
                return True
        return False
    return (mtype, norm_title, "") in snap.title_keys


def merge_douban_into_snapshot(
    snap: MediaLibrarySnapshot,
    cache: Optional[Mapping[str, Any]],
    user_entries: Sequence[Tuple[Optional[str], str]],
    *,
    now_utc: Optional[datetime] = None,
) -> Dict[str, Any]:
    """
    将豆瓣缓存中的 1~5 星看过、想看与库外记录融合进 MediaLibrarySnapshot：
    - 已关联 Emby 用户的自动合并身份（防同一人在 Emby + 豆瓣重复计权）；
    - 未关联 Emby 用户的作为独立家庭成员参与口味与去重；
    - 4~5 星增强种子与流派正权，1~2 星撤回正面观看权重并记入避雷负反馈；
    - 统计外部已看人数（含剧集去季号归一化），并提取库外成员想看 & 多人高星共识候选。
    """
    ref_now = now_utc or datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)

    result: Dict[str, Any] = {
        "active_douban_users": 0,
        "done_records": 0,
        "wish_records": 0,
        "matched_seeds": 0,
        "consensus_picks": [],
    }
    if not cache or not user_entries:
        return result
    users_map = cache.get("users")
    if not isinstance(users_map, Mapping):
        return result

    emby_name_to_uid = {
        str(name).strip().casefold(): str(uid).strip()
        for name, uid in (snap.user_name_to_id or {}).items()
        if str(name).strip() and str(uid).strip()
    }
    emby_uid_norm = {
        str(uid).strip().replace("-", "").casefold(): str(uid).strip()
        for uid in (snap.user_name_to_id or {}).values()
        if str(uid).strip()
    }

    # 先按 (media_type, tmdb_id) 去重再建标题索引（防止同一种子既在 watched 又在 abandoned 时重复插入导致匹配失效）
    seeds_by_key: Dict[Tuple[str, int], MediaSeed] = {}
    for s in (*snap.watched_movies, *snap.watched_series, *snap.abandoned_seeds):
        seeds_by_key[(s.media_type, s.tmdb_id)] = s

    seeds_by_title: Dict[Tuple[str, str], List[MediaSeed]] = {}
    for s in seeds_by_key.values():
        nt = normalize_title(s.title)
        if nt:
            seeds_by_title.setdefault((s.media_type, nt), []).append(s)
        if s.media_type == "tv":
            base_t, stripped = strip_tv_season_suffix(s.title)
            nbt = normalize_title(base_t)
            if stripped and nbt and nbt != nt:
                seeds_by_title.setdefault((s.media_type, nbt), []).append(s)

    ext_watched_users_by_key: Dict[Tuple[str, str, str], set[str]] = {}
    ext_high_star_by_key: Dict[Tuple[str, str, str], set[str]] = {}
    ext_low_star_by_key: Dict[Tuple[str, str, str], set[str]] = {}
    offlib_candidates: Dict[str, Dict[str, Any]] = {}
    active_actors: set[str] = set()
    loved_examples: List[Dict[str, Any]] = []
    disliked_examples: List[Dict[str, Any]] = []
    wish_examples: List[Dict[str, Any]] = []
    offlib_directors: Dict[str, float] = {}
    offlib_similar_by_user: Dict[str, List[Dict[str, Any]]] = {}
    seen_similar_seed_keys: set[str] = set()

    for emby_user_hint, did in user_entries:
        ucache = users_map.get(did)
        if not isinstance(ucache, Mapping):
            continue
        done_items = ucache.get("done_items") or []
        wish_items = ucache.get("wish_items") or []
        if not done_items and not wish_items:
            continue

        actor_id = f"douban:{did}"
        if emby_user_hint:
            hint_l = emby_user_hint.strip().casefold()
            hint_norm = hint_l.replace("-", "")
            if hint_l in emby_name_to_uid:
                actor_id = emby_name_to_uid[hint_l]
            elif hint_norm in emby_uid_norm:
                actor_id = emby_uid_norm[hint_norm]
        active_actors.add(actor_id)
        user_done_sids: set[str] = set()
        user_done_keys: set[Tuple[str, str, str]] = set()
        user_wish_genre_count = 0

        for it in done_items:
            if not isinstance(it, Mapping):
                continue
            title = str(it.get("title") or "").strip()
            mtype = "tv" if str(it.get("type") or "").lower() == "tv" else "movie"
            base_title, has_season_suffix = strip_tv_season_suffix(title) if mtype == "tv" else (title, False)
            nt = normalize_title(base_title)
            if not nt:
                continue
            year = str(it.get("year") or "").strip()
            done_sid_raw = str(it.get("subject_id") or "").strip()
            if done_sid_raw:
                user_done_sids.add(done_sid_raw)
            exact_nt = normalize_title(title)
            if exact_nt:
                user_done_keys.add((mtype, exact_nt, year))
            rating = _safe_star_rating(it.get("rating"))
            pub_rating = _safe_public_rating(it.get("public_rating"))
            comment = _sanitize_short_text(it.get("comment"), 80)
            tags = [str(t).strip() for t in (it.get("tags") or []) if str(t).strip()][:4]
            genres = [str(g).strip() for g in (it.get("genres") or []) if str(g).strip()]
            directors = [str(d).strip() for d in (it.get("directors") or []) if str(d).strip()][:2]
            create_time_s = str(it.get("create_time") or "").strip()
            result["done_records"] += 1

            # 1) 全量豆瓣看过（含库外）按星级贡献流派正负偏好与常看导演
            if rating == 5:
                for g in genres:
                    snap.genre_positive_weights[g] = snap.genre_positive_weights.get(g, 0.0) + 1.5
                for d in directors:
                    offlib_directors[d] = offlib_directors.get(d, 0.0) + 1.5
            elif rating == 4:
                for g in genres:
                    snap.genre_positive_weights[g] = snap.genre_positive_weights.get(g, 0.0) + 0.9
                for d in directors:
                    offlib_directors[d] = offlib_directors.get(d, 0.0) + 0.8
            elif rating == 2:
                for g in genres:
                    snap.genre_abandoned_weights[g] = snap.genre_abandoned_weights.get(g, 0.0) + 0.6
            elif rating == 1:
                for g in genres:
                    snap.genre_abandoned_weights[g] = snap.genre_abandoned_weights.get(g, 0.0) + 1.1
            else:
                for g in genres:
                    snap.genre_positive_weights[g] = snap.genre_positive_weights.get(g, 0.0) + 0.3

            # 2) 匹配库内已有种子：4~5 星升红心级正反馈，1~2 星撤回正面观看权重并记避雷负反馈
            matched_seed = _match_single_seed(
                seeds_by_title, mtype, nt, year, allow_later_season_year=(mtype == "tv" and has_season_suffix)
            )
            in_lib_flag = matched_seed is not None or _is_in_library_title_keys(
                snap, mtype, nt, year, has_season_suffix=has_season_suffix
            )
            if rating >= 4 and len(loved_examples) < 120:
                loved_examples.append(
                    {
                        "title": base_title,
                        "year": year,
                        "media_type": mtype,
                        "rating": rating,
                        "public_rating": pub_rating,
                        "comment": comment,
                        "tags": tags,
                        "genres": genres[:3],
                        "in_library": in_lib_flag,
                        "create_time": create_time_s,
                    }
                )
            elif 1 <= rating <= 2 and len(disliked_examples) < 80:
                disliked_examples.append(
                    {
                        "title": base_title,
                        "year": year,
                        "media_type": mtype,
                        "rating": rating,
                        "public_rating": pub_rating,
                        "comment": comment,
                        "tags": tags,
                        "genres": genres[:3],
                        "in_library": in_lib_flag,
                        "create_time": create_time_s,
                    }
                )

            if matched_seed is not None:
                result["matched_seeds"] += 1
                if rating >= 4:
                    matched_seed.favorited_users.add(actor_id)
                elif 1 <= rating <= 2 and actor_id not in matched_seed.favorited_users:
                    matched_seed.watched_users.discard(actor_id)
                    matched_seed.manual_watched_users.discard(actor_id)
                    matched_seed.abandoned_users.add(actor_id)
                else:
                    if actor_id not in matched_seed.watched_users:
                        matched_seed.manual_watched_users.add(actor_id)
                continue

            # 3) 库外豆瓣看过：记录外部已看人数与星级分布（供防重惩罚 & 亲友安利）+ 收集库外高星相似种子
            if not in_lib_flag:
                ext_keys = [(mtype, nt, year)]
                if mtype == "tv":
                    ext_keys.append((mtype, nt, ""))
                for ek in ext_keys:
                    ext_watched_users_by_key.setdefault(ek, set()).add(actor_id)
                    if rating >= 4:
                        ext_high_star_by_key.setdefault(ek, set()).add(actor_id)
                    elif 1 <= rating <= 2:
                        ext_low_star_by_key.setdefault(ek, set()).add(actor_id)

                if rating == 5 and len(offlib_similar_by_user.get(actor_id, ())) < 4:
                    sk = f"{mtype}:{nt}:{year}"
                    if sk not in seen_similar_seed_keys:
                        seen_similar_seed_keys.add(sk)
                        offlib_similar_by_user.setdefault(actor_id, []).append(
                            {
                                "title": base_title,
                                "year": year,
                                "media_type": mtype,
                                "has_season_suffix": has_season_suffix,
                                "actor_id": actor_id,
                                "source": "douban_5star",
                            }
                        )

                sid = str(it.get("subject_id") or "").strip()
                cand_dedup_key = f"tv:{nt}" if mtype == "tv" else f"sid:{sid}"
                if sid:
                    entry = offlib_candidates.setdefault(
                        cand_dedup_key,
                        {
                            "subject_id": sid,
                            "media_type": mtype,
                            "title": base_title,
                            "year": year,
                            "has_season_suffix": has_season_suffix,
                            "genres": tuple(genres),
                            "public_rating": pub_rating,
                            "watched_users": set(),
                            "wish_users": set(),
                            "high_star_users": set(),
                            "high_star_by_user": {},
                            "high_star_latest_by_user": {},
                            "high_star_comment": "",
                            "low_star_users": set(),
                            "star_sum": 0,
                            "star_cnt": 0,
                        },
                    )
                    entry["watched_users"].add(actor_id)
                    if pub_rating > entry["public_rating"]:
                        entry["public_rating"] = pub_rating
                    if rating >= 4:
                        if actor_id not in entry["high_star_users"]:
                            entry["high_star_users"].add(actor_id)
                            entry["high_star_by_user"][actor_id] = rating
                            entry["high_star_latest_by_user"][actor_id] = create_time_s
                            entry["star_sum"] += rating
                            entry["star_cnt"] += 1
                        if comment and not entry["high_star_comment"]:
                            entry["high_star_comment"] = comment
                    elif 1 <= rating <= 2:
                        entry["low_star_users"].add(actor_id)

        for it in wish_items:
            if not isinstance(it, Mapping):
                continue
            title = str(it.get("title") or "").strip()
            sid = str(it.get("subject_id") or "").strip()
            mtype = "tv" if str(it.get("type") or "").lower() == "tv" else "movie"
            base_title, has_season_suffix = strip_tv_season_suffix(title) if mtype == "tv" else (title, False)
            nt = normalize_title(base_title)
            if not nt or not sid:
                continue
            year = str(it.get("year") or "").strip()
            exact_nt = normalize_title(title)
            if sid in user_done_sids or (exact_nt and (mtype, exact_nt, year) in user_done_keys):
                continue
            pub_rating = _safe_public_rating(it.get("public_rating"))
            comment = _sanitize_short_text(it.get("comment"), 80)
            tags = [str(t).strip() for t in (it.get("tags") or []) if str(t).strip()][:4]
            genres = [str(g).strip() for g in (it.get("genres") or []) if str(g).strip()]
            directors = [str(d).strip() for d in (it.get("directors") or []) if str(d).strip()][:2]
            result["wish_records"] += 1

            # 想看风向同步温和滋养流派偏好与常看导演（单用户上限 40 条，防囤积几百条想看淹没已看历史）
            if user_wish_genre_count < 40:
                user_wish_genre_count += 1
                for g in genres:
                    snap.genre_positive_weights[g] = snap.genre_positive_weights.get(g, 0.0) + 0.35
                for d in directors:
                    offlib_directors[d] = offlib_directors.get(d, 0.0) + 0.35

            in_lib_wish = _is_in_library_title_keys(snap, mtype, nt, year, has_season_suffix=has_season_suffix)
            if len(wish_examples) < 60:
                wish_examples.append(
                    {
                        "title": base_title,
                        "year": year,
                        "media_type": mtype,
                        "public_rating": pub_rating,
                        "comment": comment,
                        "tags": tags,
                        "genres": genres[:3],
                        "in_library": in_lib_wish,
                    }
                )
            if in_lib_wish:
                continue
            if len(offlib_similar_by_user.get(actor_id, ())) < 4:
                sk = f"{mtype}:{nt}:{year}"
                if sk not in seen_similar_seed_keys:
                    seen_similar_seed_keys.add(sk)
                    offlib_similar_by_user.setdefault(actor_id, []).append(
                        {
                            "title": base_title,
                            "year": year,
                            "media_type": mtype,
                            "has_season_suffix": has_season_suffix,
                            "actor_id": actor_id,
                            "source": "douban_wish",
                        }
                    )
            cand_dedup_key = f"tv:{nt}" if mtype == "tv" else f"sid:{sid}"
            entry = offlib_candidates.setdefault(
                cand_dedup_key,
                {
                    "subject_id": sid,
                    "media_type": mtype,
                    "title": base_title,
                    "year": year,
                    "has_season_suffix": has_season_suffix,
                    "genres": tuple(genres),
                    "public_rating": pub_rating,
                    "watched_users": set(),
                    "wish_users": set(),
                    "high_star_users": set(),
                    "high_star_by_user": {},
                    "high_star_latest_by_user": {},
                    "high_star_comment": "",
                    "low_star_users": set(),
                    "star_sum": 0,
                    "star_cnt": 0,
                },
            )
            if pub_rating > entry["public_rating"]:
                entry["public_rating"] = pub_rating
            entry["wish_users"].add(actor_id)

    snap.external_watched_counts = {k: len(v) for k, v in ext_watched_users_by_key.items()}
    snap.external_watched_high_star_counts = {k: len(v) for k, v in ext_high_star_by_key.items()}
    snap.external_watched_low_star_counts = {k: len(v) for k, v in ext_low_star_by_key.items()}
    snap.external_watched_user_total = len(active_actors)
    result["active_douban_users"] = len(active_actors)

    def _dedup_examples(items: List[Dict[str, Any]], limit: int) -> List[Dict[str, Any]]:
        seen_t: set[str] = set()
        out: List[Dict[str, Any]] = []
        for x in items:
            nt = normalize_title(x.get("title"))
            if not nt or nt in seen_t:
                continue
            seen_t.add(nt)
            out.append(x)
            if len(out) >= limit:
                break
        return out

    loved_examples.sort(
        key=lambda x: (int(x.get("rating") or 0), int(bool(x.get("comment"))), str(x.get("create_time") or "")),
        reverse=True,
    )
    disliked_examples.sort(key=lambda x: (int(x.get("rating") or 5), -int(bool(x.get("comment")))))
    snap.douban_loved_examples = _dedup_examples(loved_examples, 24)
    snap.douban_disliked_examples = _dedup_examples(disliked_examples, 16)
    snap.douban_wish_examples = _dedup_examples(wish_examples, 20)
    snap.douban_top_directors = dict(sorted(offlib_directors.items(), key=lambda kv: (-kv[1], kv[0]))[:16])
    # 按成员轮换公平抽取库外相似片种子（最多 6 个），防止首位成员包揽全部名额
    rr_similar_seeds: List[Dict[str, Any]] = []
    if offlib_similar_by_user:
        for idx in range(4):
            for u_k in sorted(offlib_similar_by_user.keys()):
                u_seeds = offlib_similar_by_user[u_k]
                if idx < len(u_seeds):
                    rr_similar_seeds.append(u_seeds[idx])
                    if len(rr_similar_seeds) >= 6:
                        break
            if len(rr_similar_seeds) >= 6:
                break
    snap.douban_offlib_similar_seeds = rr_similar_seeds

    max_g_pos = max(snap.genre_positive_weights.values(), default=1.0) or 1.0
    total_household = max(len(active_actors), int(snap.user_count or 0))
    recent_90d_cutoff = (ref_now - timedelta(days=90)).strftime("%Y-%m-%d")

    wish_picks: List[Dict[str, Any]] = []
    consensus_only_picks: List[Dict[str, Any]] = []
    peer_endorse_by_user: Dict[str, List[Dict[str, Any]]] = {}
    for entry in offlib_candidates.values():
        if entry["low_star_users"]:
            continue
        w_cnt = len(entry["wish_users"])
        h_cnt = len(entry["high_star_users"])
        watched_cnt = len(entry["watched_users"])
        pub_r = float(entry.get("public_rating") or 0.0)
        if w_cnt >= 1:
            wish_picks.append(
                {
                    "subject_id": entry["subject_id"],
                    "media_type": entry["media_type"],
                    "title": entry["title"],
                    "year": entry["year"],
                    "has_season_suffix": bool(entry.get("has_season_suffix")),
                    "genres": entry["genres"],
                    "public_rating": pub_r,
                    "channel": "douban_wish",
                    "matched_users": set(entry["wish_users"]) | set(entry["high_star_users"]),
                    "priority": w_cnt * 2.5 + h_cnt * 1.2 + (pub_r * 0.05),
                }
            )
        elif h_cnt >= 2:
            avg_star = entry["star_sum"] / max(1, entry["star_cnt"])
            if avg_star >= 4.2:
                unwatched_cnt = max(0, total_household - watched_cnt)
                peer_note = f"{h_cnt}位成员看过均{avg_star:.1f}★" + (f"，其余{unwatched_cnt}人未看" if unwatched_cnt > 0 else "")
                consensus_only_picks.append(
                    {
                        "subject_id": entry["subject_id"],
                        "media_type": entry["media_type"],
                        "title": entry["title"],
                        "year": entry["year"],
                        "has_season_suffix": bool(entry.get("has_season_suffix")),
                        "genres": entry["genres"],
                        "public_rating": pub_r,
                        "peer_note": peer_note,
                        "channel": "douban_consensus",
                        "matched_users": set(entry["high_star_users"]),
                        "priority": h_cnt * 1.6 + (avg_star - 4.0) + (pub_r * 0.05),
                    }
                )
        elif h_cnt == 1 and watched_cnt == 1 and total_household >= 3:
            # 严格校验全家庭仅此 1 位成员看过（不含其他成员 3★/未打分已看），确保其余多数人确实没看过
            endorser = next(iter(entry["high_star_users"]))
            star = int(entry["high_star_by_user"].get(endorser, 0))
            ctime = str(entry["high_star_latest_by_user"].get(endorser, "") or "")
            is_recent_90d = bool(ctime and ctime[:10] >= recent_90d_cutoff)
            if star == 5 or (star >= 4 and is_recent_90d):
                g_aff = (
                    sum(snap.genre_positive_weights.get(g, 0.0) / max_g_pos for g in entry["genres"]) / max(1, len(entry["genres"]))
                    if entry["genres"]
                    else 0.0
                )
                unwatched_cnt = max(1, total_household - watched_cnt)
                note = f"1位成员看过{star}★，其余{unwatched_cnt}人未看"
                if entry.get("high_star_comment"):
                    note += f"（短评：{entry['high_star_comment'][:24]}）"
                peer_endorse_by_user.setdefault(endorser, []).append(
                    {
                        "subject_id": entry["subject_id"],
                        "media_type": entry["media_type"],
                        "title": entry["title"],
                        "year": entry["year"],
                        "has_season_suffix": bool(entry.get("has_season_suffix")),
                        "genres": entry["genres"],
                        "public_rating": pub_r,
                        "peer_note": note,
                        "channel": "douban_peer_endorse",
                        "matched_users": {endorser},
                        "priority": (1.6 if is_recent_90d else 1.0) + (0.45 if star == 5 else 0.15) + g_aff * 0.5 + pub_r * 0.04,
                        "_sort_key": (int(is_recent_90d), star, round(g_aff, 3), pub_r, ctime),
                    }
                )

    selected_peer: List[Dict[str, Any]] = []
    if peer_endorse_by_user:
        for u_list in peer_endorse_by_user.values():
            u_list.sort(key=lambda x: x["_sort_key"], reverse=True)
        for slot_idx in range(2):
            for u_key in sorted(peer_endorse_by_user.keys()):
                u_list = peer_endorse_by_user[u_key]
                if slot_idx < len(u_list):
                    item = dict(u_list[slot_idx])
                    item.pop("_sort_key", None)
                    selected_peer.append(item)
                    if len(selected_peer) >= 6:
                        break
            if len(selected_peer) >= 6:
                break

    wish_picks.sort(key=lambda x: (-float(x["priority"]), str(x.get("title") or "")))
    consensus_only_picks.sort(key=lambda x: (-float(x["priority"]), str(x.get("title") or "")))
    selected_peer.sort(key=lambda x: (-float(x["priority"]), str(x.get("title") or "")))

    # 在前 18 个 TMDB 核验名额内为三条豆瓣通道保留保底配额（想看 9 + 全家高星 4 + 亲友安利 5），避免大户想看饿死亲友安利！
    reserved: List[Dict[str, Any]] = []
    reserved.extend(wish_picks[:9])
    reserved.extend(consensus_only_picks[:4])
    reserved.extend(selected_peer[:5])
    overflow = wish_picks[9:] + consensus_only_picks[4:] + selected_peer[5:]
    overflow.sort(key=lambda x: (-float(x["priority"]), str(x.get("title") or "")))
    result["consensus_picks"] = (reserved + overflow)[:28]

    _finalize_seed_lists(snap, seeds_by_key, now_utc=ref_now)
    return result


def _match_single_seed(
    seeds_by_title: Mapping[Tuple[str, str], List[MediaSeed]],
    mtype: str,
    norm_title: str,
    year: str,
    *,
    allow_later_season_year: bool = False,
) -> Optional[MediaSeed]:
    cands = seeds_by_title.get((mtype, norm_title))
    if not cands:
        return None
    d_year = int(year) if year.isdigit() else None
    matched: List[MediaSeed] = []
    for s in cands:
        s_year = int(s.year) if s.year.isdigit() else None
        if d_year is not None and s_year is not None:
            if allow_later_season_year:
                if d_year >= s_year - 1:
                    matched.append(s)
            elif abs(d_year - s_year) <= 1:
                matched.append(s)
        elif len(cands) == 1:
            matched.append(s)
    return matched[0] if len(matched) == 1 else None
