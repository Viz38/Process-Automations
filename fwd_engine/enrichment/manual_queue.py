"""
Cumulative 73-Column FWD Pending Manual Curation Queue (`A..BU`).

Decouples FWD-1..4 daily midnight clearing from manual curation/CDP turnaround:
- Enqueues eligible rows continuously every 5 min from FWD-1..4 (deduped on
  `(domain, domain_profile_id)`, upgrading P0 flag on duplicate P0 arrival).
- Dispatches to the 15 IE sheets using weighted priority (`P0 Escalated` ->
  `P0 Normal` -> aged Non-P0 `> 3d` reserving 25% of batch slots -> fresh Non-P0)
  after running a live Tracxn staleness check on rows older than 24h.
- Treats this queue sheet as the canonical source of truth for split-role
  Day-1 Curation + Day-2 CDP merges, Tracxn write movements, CPT Publish,
  Manager Rejections/Escalations, and current-date SS handoff.
- Mirrors updates back to FWD-1..4 best-effort ONLY when the matching
  `(domain, domain_profile_id)` still exists in today's FWD-1..4 sheets.
- Archives terminal rows nightly to `FWD_Pending_Archive_YYYY-MM` in the
  configured Shared Drive (`FWD_PENDING_ARCHIVE_FOLDER_ID`) strictly after
  verifying the archive append count (fail-closed delete guard).
"""

from __future__ import annotations

import asyncio
import datetime
import gzip
import csv
import io
import logging
import os
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from fwd_engine.core.schema_constants import (
    COL_ENGINE_CLEARED_TIME,
    IE_IDX_ADDRESS,
    IE_IDX_CDP_REQ,
    IE_IDX_COMPANY_NAME,
    IE_IDX_CURATION_REQ,
    IE_IDX_EMAIL,
    IE_IDX_FEED_ID,
    IE_IDX_FEED_NAME,
    IE_IDX_FUNNEL_COMMENTS,
    IE_IDX_FY,
    IE_IDX_INDUSTRY_ID,
    IE_IDX_INDUSTRY_NAME,
    IE_IDX_LD,
    IE_IDX_LINKEDIN,
    IE_IDX_LOGO,
    IE_IDX_MANUAL_STATUS,
    IE_IDX_PHONE,
    IE_IDX_SD,
    IE_IDX_SOCIAL_MEDIA,
    OP_IDX_ADDRESS,
    OP_IDX_CDP_SHEET,
    OP_IDX_CF_IF_STATUS,
    OP_IDX_CF_IF_TIME,
    OP_IDX_COMPANY_NAME,
    OP_IDX_CURATION_SHEET,
    OP_IDX_CURATION_TYPE,
    OP_IDX_DOMAIN,
    OP_IDX_EMAIL,
    OP_IDX_FEED_ID,
    OP_IDX_FEED_NAME,
    OP_IDX_FEED_VERIFICATION,
    OP_IDX_FY,
    OP_IDX_HASHTAGS_ADDED,
    OP_IDX_IF_ID,
    OP_IDX_IF_NAME,
    OP_IDX_IF_PF_STATUS,
    OP_IDX_IF_PF_TIME,
    OP_IDX_LD,
    OP_IDX_LINKEDIN,
    OP_IDX_LOGO,
    OP_IDX_MANUAL_WORK,
    OP_IDX_PHONE,
    OP_IDX_PLATFORM_LINK,
    OP_IDX_PROFILE_ID,
    OP_IDX_PUB_FUNNEL_ID,
    OP_IDX_PUB_FUNNEL_NAME,
    OP_IDX_PUBLISHED_STATUS,
    OP_IDX_SD,
    OP_IDX_SOCIAL_MEDIA,
    OP_SCHEMA_COL_COUNT,
    PQ_IDX_ADDRESS,
    PQ_IDX_CDP_CLEAR_TS,
    PQ_IDX_CDP_DONE,
    PQ_IDX_CDP_SHEET,
    PQ_IDX_CF_IF_STATUS,
    PQ_IDX_CF_IF_TIME,
    PQ_IDX_COMPANY_NAME,
    PQ_IDX_CURATION_CLEAR_TS,
    PQ_IDX_CURATION_DONE,
    PQ_IDX_CURATION_SHEET,
    PQ_IDX_CURATION_TYPE,
    PQ_IDX_DOMAIN,
    PQ_IDX_EMAIL,
    PQ_IDX_ESC_REJECT_REASON,
    PQ_IDX_FEED_ID,
    PQ_IDX_FEED_NAME,
    PQ_IDX_FEED_NUM,
    PQ_IDX_FEED_VERIFICATION,
    PQ_IDX_FY,
    PQ_IDX_HASHTAGS_ADDED,
    PQ_IDX_IE_COMMENTS,
    PQ_IDX_IF_ID,
    PQ_IDX_IF_NAME,
    PQ_IDX_IF_NUM,
    PQ_IDX_IF_PF_STATUS,
    PQ_IDX_IF_PF_TIME,
    PQ_IDX_LAST_ASSIGNED_DATE,
    PQ_IDX_LD,
    PQ_IDX_LINKEDIN,
    PQ_IDX_LOGO,
    PQ_IDX_MANUAL_WORK,
    PQ_IDX_P0_FLAG,
    PQ_IDX_PHONE,
    PQ_IDX_PLATFORM_LINK,
    PQ_IDX_PROFILE_ID,
    PQ_IDX_PUB_FUNNEL_ID,
    PQ_IDX_PUB_FUNNEL_NAME,
    PQ_IDX_PUBLISHED_STATUS,
    PQ_IDX_QUEUE_STATUS,
    PQ_IDX_RAW_DATA,
    PQ_IDX_RECEIVED_TS,
    PQ_IDX_SD,
    PQ_IDX_SHARED_TS,
    PQ_IDX_SOCIAL_MEDIA,
    PQ_IDX_SOURCE_SHEET,
    PQ_IDX_SS_SHARED_TS,
    PQ_RAW_ID_COLS,
    PQ_ROW1_HEADERS,
    PQ_ROW2_HEADERS,
    PQ_SECTION_LEFT_BORDER_COLS,
    PQ_SHIFT_FROM_TC,
    PQ_TOTAL_SCHEMA_COLUMNS,
    append_rows_anchored,
    build_ie_added_fill_requests,
    col_letter,
    is_p0_payload,
)
from fwd_engine.core.llm_config import get_central_funnel_id
from fwd_engine.core.sheet_registry import get_sheet_id, get_sheet_str

logger = logging.getLogger(__name__)

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
RAW_DATA_STUB = "Raw Data Appended - csv only"
QUEUE_TAB_NAME = "Sheet1"

QS_QUEUED = "Queued"
QS_ASSIGNED = "Assigned"
QS_PARTIAL_CUR = "Partial (Cur Done)"
QS_PARTIAL_CDP = "Partial (CDP Done)"
QS_ESCALATED = "Escalated"
QS_PUBLISHED = "Published"
QS_REJECTED = "Rejected"
QS_SNOOZED = "Snoozed"
QS_API_ERROR = "API Error"
QS_CLOSED_EXTERNAL = "Closed (External)"

TERMINAL_QUEUE_STATUSES: Set[str] = {
    QS_PUBLISHED.lower(),
    QS_REJECTED.lower(),
    QS_SNOOZED.lower(),
    QS_CLOSED_EXTERNAL.lower(),
}
STALE_EXTERNAL_REASONS: Set[str] = {"status_published", "sameAs", "feed_tagged"}
IE_IDX_DOMAIN = 0
IE_IDX_PROFILE_ID = 10


def get_pending_manual_sheet_id() -> str:
    return get_sheet_id("FWD_PENDING_MANUAL_SHEET_ID")


def get_pending_archive_folder_id() -> str:
    return get_sheet_id("FWD_PENDING_ARCHIVE_FOLDER_ID")


def _clean(val: Any) -> str:
    return "" if val is None else str(val).strip()


def _now_ist_dt() -> datetime.datetime:
    return datetime.datetime.now(IST)


def _format_ist_ts(dt: Optional[datetime.datetime] = None) -> str:
    return (dt or _now_ist_dt()).strftime("%d/%b/%Y %H:%M:%S")


def _parse_ist_ts(raw: str) -> Optional[datetime.datetime]:
    s = _clean(raw)
    if not s:
        return None
    for fmt in ("%d/%b/%Y %H:%M:%S", "%d/%b/%Y %H:%M", "%Y-%m-%d %H:%M:%S", "%d-%m-%Y %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.datetime.strptime(s, fmt).replace(tzinfo=IST)
        except ValueError:
            continue
    return None


def _queue_key(domain: Any, profile_id: Any = "") -> Tuple[str, str]:
    return (_clean(domain).lower(), _clean(profile_id))


def _pad_queue_row(row: Sequence[Any]) -> List[str]:
    out = ["" if v is None else str(v) for v in row]
    if len(out) < PQ_TOTAL_SCHEMA_COLUMNS:
        out.extend([""] * (PQ_TOTAL_SCHEMA_COLUMNS - len(out)))
    return out[:PQ_TOTAL_SCHEMA_COLUMNS]


def _ie_val(row: Sequence[Any], idx: int) -> str:
    return _clean(row[idx] if len(row) > idx else "")


def ops_row_to_queue_row(
    ops_row: Sequence[Any],
    *,
    source_sheet: str,
    received_ts: str = "",
    is_p0: Optional[bool] = None,
) -> List[str]:
    """Convert a 62-col Operations row (`A..BJ`) into a 73-col Queue row (`A..BU`)."""
    src = (list(ops_row) + [""] * OP_SCHEMA_COL_COUNT)[:OP_SCHEMA_COL_COUNT]
    q = [""] * PQ_TOTAL_SCHEMA_COLUMNS
    for i in range(17):
        q[i] = _clean(src[i])
    q[PQ_IDX_RECEIVED_TS] = received_ts or _format_ist_ts()
    q[PQ_IDX_SHARED_TS] = ""
    q[PQ_IDX_CURATION_CLEAR_TS] = ""
    for op_i in range(19, OP_SCHEMA_COL_COUNT):
        q[op_i + PQ_SHIFT_FROM_TC] = _clean(src[op_i])
    q[PQ_IDX_RAW_DATA] = RAW_DATA_STUB
    q[PQ_IDX_QUEUE_STATUS] = QS_QUEUED
    q[PQ_IDX_CDP_CLEAR_TS] = ""
    q[PQ_IDX_SOURCE_SHEET] = _clean(source_sheet)
    p0_flag = is_p0_payload(src) if is_p0 is None else bool(is_p0)
    q[PQ_IDX_P0_FLAG] = "Yes" if p0_flag else "No"
    q[PQ_IDX_LAST_ASSIGNED_DATE] = ""
    q[PQ_IDX_CURATION_DONE] = "No"
    q[PQ_IDX_CDP_DONE] = "No"
    q[PQ_IDX_ESC_REJECT_REASON] = ""
    q[PQ_IDX_IE_COMMENTS] = ""
    q[PQ_IDX_SS_SHARED_TS] = ""
    return q


def _is_ops_row_eligible_for_queue(row: Sequence[Any]) -> bool:
    """Only P0 payload rows are sent to manual curation; Non-P0 rows are dropped."""
    if not row or not _clean(row[OP_IDX_DOMAIN] if len(row) > OP_IDX_DOMAIN else ""):
        return False
    mw = _clean(row[OP_IDX_MANUAL_WORK] if len(row) > OP_IDX_MANUAL_WORK else "").upper()
    pub_st = _clean(row[OP_IDX_PUBLISHED_STATUS] if len(row) > OP_IDX_PUBLISHED_STATUS else "").lower()
    if not (mw == "YES" or mw.startswith(("DISCOVERY", "SR", "CPT"))):
        return False
    if pub_st in ("published", "already_published", "rejected", "snoozed"):
        return False
    return is_p0_payload(row)


def prioritize_queue_candidates(
    candidates: Sequence[Dict[str, Any]],
    *,
    now_ist: Optional[datetime.datetime] = None,
    batch_size: int = 20,
    aged_days: int = 3,
    aged_reserve_ratio: float = 0.25,
) -> List[Dict[str, Any]]:
    """
    Order candidates with zero starvation and zero auto-drop:
    Per slice of `batch_size`: `P0 Escalated` -> reserve up to `aged_reserve_ratio`
    slots for `Aged Non-P0 (>= aged_days)` -> `P0 Normal` -> remaining `Aged Non-P0`
    -> `Fresh Non-P0`. Within each tier, oldest rows come first.
    """
    ref = now_ist or _now_ist_dt()
    eff_batch = max(1, int(batch_size or 20))
    reserve_per_batch = max(0, min(eff_batch, int(round(eff_batch * aged_reserve_ratio))))

    def _age_key(rec: Dict[str, Any]) -> Tuple[float, str]:
        dt = _parse_ist_ts(_clean(rec.get("received_ts")))
        return (dt.timestamp() if dt else ref.timestamp(), _clean(rec.get("domain")).lower())

    p0_esc: List[Dict[str, Any]] = []
    p0_norm: List[Dict[str, Any]] = []
    non_p0_aged: List[Dict[str, Any]] = []
    non_p0_fresh: List[Dict[str, Any]] = []

    for rec in candidates:
        dt = _parse_ist_ts(_clean(rec.get("received_ts")))
        age_d = (ref - dt).total_seconds() / 86400.0 if dt else 0.0
        if rec.get("_is_p0"):
            (p0_esc if rec.get("_is_escalated") else p0_norm).append(rec)
        elif age_d >= float(aged_days):
            non_p0_aged.append(rec)
        else:
            non_p0_fresh.append(rec)

    for bucket in (p0_esc, p0_norm, non_p0_aged, non_p0_fresh):
        bucket.sort(key=_age_key)

    ordered: List[Dict[str, Any]] = []
    while p0_esc or p0_norm or non_p0_aged or non_p0_fresh:
        slice_rows: List[Dict[str, Any]] = []
        while p0_esc and len(slice_rows) < eff_batch:
            slice_rows.append(p0_esc.pop(0))
        aged_taken = 0
        while non_p0_aged and aged_taken < reserve_per_batch and len(slice_rows) < eff_batch:
            slice_rows.append(non_p0_aged.pop(0))
            aged_taken += 1
        while p0_norm and len(slice_rows) < eff_batch:
            slice_rows.append(p0_norm.pop(0))
        while non_p0_aged and len(slice_rows) < eff_batch:
            slice_rows.append(non_p0_aged.pop(0))
        while non_p0_fresh and len(slice_rows) < eff_batch:
            slice_rows.append(non_p0_fresh.pop(0))
        ordered.extend(slice_rows)
    return ordered


def _queue_row_to_dispatch_record(q_row: Sequence[Any], row_num: int) -> Dict[str, Any]:
    r = _pad_queue_row(q_row)
    cur_done = _clean(r[PQ_IDX_CURATION_DONE]).lower() == "yes"
    cdp_done = _clean(r[PQ_IDX_CDP_DONE]).lower() == "yes"
    q_st = _clean(r[PQ_IDX_QUEUE_STATUS]).lower()
    if_num = _clean(r[PQ_IDX_IF_NUM]).upper()
    feed_num = _clean(r[PQ_IDX_FEED_NUM]).upper()
    cf_st = _clean(r[PQ_IDX_CF_IF_STATUS]).upper()
    is_esc = (q_st == QS_ESCALATED.lower()) or if_num == "23" or "ESCALATED" in if_num or "ESCALATED" in feed_num or "ESCALATED" in cf_st
    return {
        "queue_row_num": row_num,
        "domain": _clean(r[PQ_IDX_DOMAIN]),
        "domain_profile_id": _clean(r[PQ_IDX_PROFILE_ID]),
        "platform_link": _clean(r[PQ_IDX_PLATFORM_LINK]),
        "input_cols": list(r[:17]),
        "received_ts": _clean(r[PQ_IDX_RECEIVED_TS]),
        "manual_work": _clean(r[PQ_IDX_MANUAL_WORK]),
        "sd": _clean(r[PQ_IDX_SD]),
        "ld": _clean(r[PQ_IDX_LD]),
        "industry_name": _clean(r[PQ_IDX_IF_NAME]),
        "industry_funnel_id": _clean(r[PQ_IDX_IF_ID]),
        "feed_name": _clean(r[PQ_IDX_FEED_NAME]),
        "feed_id": _clean(r[PQ_IDX_FEED_ID]),
        "feed_verification": _clean(r[PQ_IDX_FEED_VERIFICATION]),
        "cf_if": _clean(r[PQ_IDX_CF_IF_STATUS]),
        "if_pf": _clean(r[PQ_IDX_IF_PF_STATUS]),
        "company_name": _clean(r[PQ_IDX_COMPANY_NAME]),
        "fy": _clean(r[PQ_IDX_FY]),
        "logo": _clean(r[PQ_IDX_LOGO]),
        "address": _clean(r[PQ_IDX_ADDRESS]),
        "linkedin": _clean(r[PQ_IDX_LINKEDIN]),
        "social_media": _clean(r[PQ_IDX_SOCIAL_MEDIA]),
        "email": _clean(r[PQ_IDX_EMAIL]),
        "phone": _clean(r[PQ_IDX_PHONE]),
        "curation_type": _clean(r[PQ_IDX_CURATION_TYPE]),
        "existing_curation_sheet": "DONE" if cur_done else _clean(r[PQ_IDX_CURATION_SHEET]),
        "existing_company_sheet": "DONE" if cdp_done else _clean(r[PQ_IDX_CDP_SHEET]),
        "_is_p0": _clean(r[PQ_IDX_P0_FLAG]).lower() == "yes" or is_p0_payload(r[:17]),
        "_is_escalated": is_esc,
        "_queue_status": _clean(r[PQ_IDX_QUEUE_STATUS]) or QS_QUEUED,
        "_source_sheet": _clean(r[PQ_IDX_SOURCE_SHEET]),
    }


async def enqueue_from_ops_rows(
    queue_ws: Any,
    items: Sequence[Tuple[str, int, Sequence[Any]]],
    *,
    now_ist: str = "",
    queue_sh: Any = None,
) -> Dict[str, int]:
    """
    Append deduplicated rows (`(source_sheet, main_row_num, ops_row)`) into the
    cumulative queue using `RAW` writes so 24-hex IDs never become scientific notation.
    Upgrades `P0 Flag` (`Col BO`) when an existing non-P0 row re-arrives as P0.
    """
    if not items:
        return {"enqueued": 0, "deduped": 0, "upgraded_p0": 0}
    from fwd_engine.enrichment.ie_router import _ws_get_all_values
    ts = now_ist or _format_ist_ts()
    existing_rows = await _ws_get_all_values(queue_ws)
    index_by_key: Dict[Tuple[str, str], Tuple[int, List[str]]] = {}
    for r_num, raw in enumerate(existing_rows[2:], start=3):
        r = _pad_queue_row(raw)
        dom = _clean(r[PQ_IDX_DOMAIN])
        if not dom:
            continue
        index_by_key[_queue_key(dom, r[PQ_IDX_PROFILE_ID])] = (r_num, r)

    to_append: List[List[str]] = []
    p0_upgrades: List[Dict[str, Any]] = []
    deduped = 0
    upgraded_p0 = 0
    p0_col = col_letter(PQ_IDX_P0_FLAG)

    for source_sheet, _main_rnum, ops_row in items:
        dom = _clean(ops_row[OP_IDX_DOMAIN] if len(ops_row) > OP_IDX_DOMAIN else "")
        pid = _clean(ops_row[OP_IDX_PROFILE_ID] if len(ops_row) > OP_IDX_PROFILE_ID else "")
        if not dom:
            continue
        key = _queue_key(dom, pid)
        row_is_p0 = is_p0_payload(ops_row)
        if key in index_by_key:
            deduped += 1
            ex_rnum, ex_row = index_by_key[key]
            ex_st = _clean(ex_row[PQ_IDX_QUEUE_STATUS]).lower()
            if row_is_p0 and _clean(ex_row[PQ_IDX_P0_FLAG]).lower() != "yes" and ex_st not in TERMINAL_QUEUE_STATUSES:
                p0_upgrades.append({"range": f"{p0_col}{ex_rnum}", "values": [["Yes"]]})
                ex_row[PQ_IDX_P0_FLAG] = "Yes"
                upgraded_p0 += 1
            continue
        q_row = ops_row_to_queue_row(ops_row, source_sheet=source_sheet, received_ts=ts, is_p0=row_is_p0)
        to_append.append(q_row)
        index_by_key[key] = (len(existing_rows) + len(to_append), q_row)

    if p0_upgrades:
        await queue_ws.batch_update(p0_upgrades, value_input_option="RAW")
    if to_append:
        start_idx = max(2, len(existing_rows))
        await append_rows_anchored(queue_ws, to_append, table_range="A1:BU2", value_input_option="RAW")
        # Re-write any =HYPERLINK(...) cells in BJ/BK using USER_ENTERED so links stay clickable
        # while all 24-hex ID columns remain safely written as RAW.
        hl_ups: List[Dict[str, Any]] = []
        cur_col = col_letter(PQ_IDX_CURATION_SHEET)
        cdp_col = col_letter(PQ_IDX_CDP_SHEET)
        for off, q_r in enumerate(to_append):
            r_num = start_idx + 1 + off
            bj_v = _clean(q_r[PQ_IDX_CURATION_SHEET])
            bk_v = _clean(q_r[PQ_IDX_CDP_SHEET])
            if bj_v.upper().startswith("=HYPERLINK("):
                hl_ups.append({"range": f"{cur_col}{r_num}", "values": [[bj_v]]})
            if bk_v.upper().startswith("=HYPERLINK("):
                hl_ups.append({"range": f"{cdp_col}{r_num}", "values": [[bk_v]]})
        if hl_ups:
            await queue_ws.batch_update(hl_ups, value_input_option="USER_ENTERED")
        # Clear header fill & bold inherited from Row 2 during INSERT_ROWS append
        sh_target = queue_sh or getattr(queue_ws, "spreadsheet", None)
        if sh_target is not None:
            try:
                from fwd_engine.enrichment.ie_router import _book_batch_update
                reqs = build_ie_added_fill_requests(
                    getattr(queue_ws, "id", 0) or 0,
                    start_idx,
                    start_idx + len(to_append),
                    col_count=PQ_TOTAL_SCHEMA_COLUMNS,
                )
                if reqs:
                    await _book_batch_update(sh_target, {"requests": reqs})
            except Exception as fmt_err:
                logger.warning(f"Manual Queue Enqueue: Could not clear appended row formatting: {fmt_err}")

    return {"enqueued": len(to_append), "deduped": deduped, "upgraded_p0": upgraded_p0}


async def close_stale_queue_rows(
    queue_ws: Any,
    queue_rows: Sequence[Sequence[Any]],
    *,
    now_dt: Optional[datetime.datetime] = None,
    stale_after_hours: float = 24.0,
) -> Set[str]:
    """
    Live-check active unassigned queue rows older than `stale_after_hours` against
    Tracxn API v2.2 (`batch_validate_domains`). Rows already published, aliased
    (`sameAs`), or feed-tagged externally are closed as `Closed (External)`.
    """
    ref = now_dt or _now_ist_dt()
    targets: List[Tuple[int, str, str]] = []
    dp_map: Dict[str, str] = {}
    for r_num, raw in enumerate(queue_rows[2:], start=3):
        r = _pad_queue_row(raw)
        dom = _clean(r[PQ_IDX_DOMAIN])
        if not dom:
            continue
        q_st = _clean(r[PQ_IDX_QUEUE_STATUS]).lower()
        if q_st in TERMINAL_QUEUE_STATUSES or q_st == QS_ASSIGNED.lower():
            continue
        rec_dt = _parse_ist_ts(r[PQ_IDX_RECEIVED_TS])
        if not rec_dt or (ref - rec_dt).total_seconds() < stale_after_hours * 3600.0:
            continue
        dkey = dom.lower()
        pid = _clean(r[PQ_IDX_PROFILE_ID])
        targets.append((r_num, dkey, pid))
        if pid:
            dp_map[dkey] = pid

    if not targets:
        return set()

    from fwd_engine.ingestion.domain_filter_validator import batch_validate_domains

    unique_doms = list(dict.fromkeys(t[1] for t in targets))
    try:
        res_map = await asyncio.to_thread(
            batch_validate_domains,
            unique_doms,
            domain_profile_ids=dp_map or None,
            chunk_size=50,
        )
    except Exception as err:
        logger.warning(f"Manual Queue: Live staleness check failed (fail-open to keep queued): {err}")
        return set()

    pub_col = col_letter(PQ_IDX_PUBLISHED_STATUS)
    qs_col = col_letter(PQ_IDX_QUEUE_STATUS)
    rsn_col = col_letter(PQ_IDX_ESC_REJECT_REASON)
    updates: List[Dict[str, Any]] = []
    closed_doms: Set[str] = set()
    for r_num, dkey, _pid in targets:
        is_leaked, reason = res_map.get(dkey, (False, ""))
        if is_leaked and reason in STALE_EXTERNAL_REASONS:
            updates.append({"range": f"{pub_col}{r_num}", "values": [[QS_CLOSED_EXTERNAL]]})
            updates.append({"range": f"{qs_col}{r_num}", "values": [[QS_CLOSED_EXTERNAL]]})
            updates.append({"range": f"{rsn_col}{r_num}", "values": [[f"Auto-closed: {reason}"]]})
            closed_doms.add(dkey)

    if updates:
        await queue_ws.batch_update(updates, value_input_option="RAW")
    return closed_doms


def _find_matching_queue_rows(
    queue_rows: Sequence[Sequence[Any]],
    dom_low: str,
    dp_id: str,
) -> List[Tuple[int, List[str]]]:
    exact: List[Tuple[int, List[str]]] = []
    by_dom: List[Tuple[int, List[str]]] = []
    for r_num, raw in enumerate(queue_rows[2:], start=3):
        r = _pad_queue_row(raw)
        rd = _clean(r[PQ_IDX_DOMAIN]).lower()
        if rd != dom_low:
            continue
        rp = _clean(r[PQ_IDX_PROFILE_ID])
        if dp_id and rp and rp == dp_id:
            exact.append((r_num, r))
        elif _clean(r[PQ_IDX_QUEUE_STATUS]).lower() not in TERMINAL_QUEUE_STATUSES:
            by_dom.append((r_num, r))
    return exact or by_dom


async def _mirror_updates_to_main_sheets(
    agc: Any,
    mirror_records: Dict[Tuple[str, str], Dict[str, Any]],
    *,
    main_sheet_id: str = "",
) -> int:
    """
    Best-effort same-day mirror back to FWD-1..4 (`A..BJ`) ONLY when `(domain, profile_id)`
    still exists in today's sheet. Older domains cleared at midnight are safely skipped.
    """
    if not mirror_records:
        return 0
    from fwd_engine.enrichment.ie_router import (
        MAIN_CONSOLE_TAB_NAME,
        _get_target_main_sheet_ids,
        _open_by_key_with_failover,
        _ws_get_all_values,
    )

    mirrored = 0
    for t_sid in _get_target_main_sheet_ids(main_sheet_id):
        try:
            sh = await _open_by_key_with_failover(agc, t_sid)
            ws = await sh.worksheet(MAIN_CONSOLE_TAB_NAME)
            main_rows = await _ws_get_all_values(ws)
        except Exception as err:
            logger.warning(f"Manual Queue Mirror: Could not open {t_sid}: {err}")
            continue

        raw_ups: List[Dict[str, Any]] = []
        formula_ups: List[Dict[str, Any]] = []
        for r_idx, m_raw in enumerate(main_rows[2:], start=3):
            dom = _clean(m_raw[OP_IDX_DOMAIN] if len(m_raw) > OP_IDX_DOMAIN else "").lower()
            pid = _clean(m_raw[OP_IDX_PROFILE_ID] if len(m_raw) > OP_IDX_PROFILE_ID else "")
            if not dom:
                continue
            payload = mirror_records.get((dom, pid)) or mirror_records.get((dom, ""))
            if not payload:
                continue
            for op_col, val in (payload.get("raw") or {}).items():
                raw_ups.append({"range": f"{col_letter(op_col)}{r_idx}", "values": [[val]]})
            for op_col, val in (payload.get("formula") or {}).items():
                formula_ups.append({"range": f"{col_letter(op_col)}{r_idx}", "values": [[val]]})
            mirrored += 1

        if raw_ups:
            await ws.batch_update(raw_ups, value_input_option="RAW")
        if formula_ups:
            await ws.batch_update(formula_ups, value_input_option="USER_ENTERED")
    return mirrored


def _resolve_publish_funnel_from_cache(feed_name: str) -> Tuple[str, str]:
    if not feed_name:
        return ("", "")
    try:
        import fwd_engine.pipeline.engine as _pe
        fmap = (
            getattr(_pe, "config_feed_name_funnel_map", None)
            or ((getattr(_pe, "_RUN_CACHE", {}) or {}).get("feed_mappings") or {}).get("FeedNameFunnelMap")
            or {}
        )
        frow = fmap.get(feed_name) or fmap.get(feed_name.lower())
        if isinstance(frow, (list, tuple)) and len(frow) > 6:
            return (_clean(frow[5]), _clean(frow[6]))
    except Exception:
        pass
    return ("", "")


async def sync_completed_ie_rows_to_queue(
    agc: Any,
    queue_ws: Any,
    completed_rows: Sequence[Sequence[Any]],
    *,
    now_ist: str = "",
    main_sheet_id: str = "",
    validation_out: Optional[Dict[str, Tuple[bool, bool]]] = None,
    mirror_to_main: bool = True,
) -> int:
    """
    Merge completed IE Console rows into `FWD - Pending Manual Curation` as the
    canonical source of truth (works identically for today's AND older domains!).
    Executes Tracxn movements + CPT Publish + current-date SS handoff, then
    mirrors best-effort back to today's FWD-1..4 when present.
    """
    if not completed_rows:
        return 0
    ts = now_ist or _format_ist_ts()
    ie_rows_by_dom: Dict[str, List[List[Any]]] = {}
    for ir in completed_rows:
        dom = _ie_val(ir, IE_IDX_DOMAIN).lower()
        if dom:
            ie_rows_by_dom.setdefault(dom, []).append(list(ir))
    if not ie_rows_by_dom:
        return 0

    from fwd_engine.enrichment.cpt_extractor import compute_cdp_needs_manual, execute_cpt_write_api, format_ie_address_and_phone
    from fwd_engine.enrichment.ss_handoff import push_published_domains_to_ss
    import aiohttp

    from fwd_engine.enrichment.ie_router import _ws_get_all_values
    write_apis_enabled = os.getenv("ENABLE_TRACXN_WRITE_APIS", "false").lower() == "true"
    q_rows = await _ws_get_all_values(queue_ws)
    raw_updates: List[Dict[str, Any]] = []
    newly_published_records: List[Dict[str, str]] = []
    published_q_rnums: List[int] = []
    mirror_records: Dict[Tuple[str, str], Dict[str, Any]] = {}
    total_synced = 0

    async with aiohttp.ClientSession() as http_sess:
        for dkey, ie_group in ie_rows_by_dom.items():
            dp_hint = next((_ie_val(r, IE_IDX_PROFILE_ID) for r in ie_group if _ie_val(r, IE_IDX_PROFILE_ID)), "")
            matches = _find_matching_queue_rows(q_rows, dkey, dp_hint)
            if not matches:
                continue
            r_num, q_row = matches[0]
            if _clean(q_row[PQ_IDX_QUEUE_STATUS]).lower() == QS_REJECTED.lower():
                continue

            cur_done_now = _clean(q_row[PQ_IDX_CURATION_DONE]).lower() == "yes"
            cdp_done_now = _clean(q_row[PQ_IDX_CDP_DONE]).lower() == "yes"
            cur_updated = False
            comp_updated = False
            comments_seen: List[str] = []
            mirror_raw: Dict[int, str] = {}

            for ie_row in ie_group:
                col_cur = _ie_val(ie_row, IE_IDX_CURATION_REQ).lower()
                col_cdp = _ie_val(ie_row, IE_IDX_CDP_REQ).lower()
                w_done = _ie_val(ie_row, IE_IDX_MANUAL_STATUS).lower() == "done"
                row_cur_done = (col_cur == "done") or (w_done and col_cur != "not required")
                row_comp_done = (col_cdp == "done") or (w_done and col_cdp != "not required")
                c_txt = _ie_val(ie_row, IE_IDX_FUNNEL_COMMENTS)
                if c_txt:
                    comments_seen.append(c_txt)

                def _val(i37: int, _r=ie_row) -> str:
                    rv = _ie_val(_r, i37)
                    return "" if rv.lower() in ("manual - pending", "do not update") else rv

                if row_cur_done:
                    cur_updated = True
                    pairs = [
                        (PQ_IDX_SD, OP_IDX_SD, _val(IE_IDX_SD)),
                        (PQ_IDX_LD, OP_IDX_LD, _val(IE_IDX_LD)),
                        (PQ_IDX_IF_NAME, OP_IDX_IF_NAME, _val(IE_IDX_INDUSTRY_NAME)),
                        (PQ_IDX_IF_ID, OP_IDX_IF_ID, _val(IE_IDX_INDUSTRY_ID)),
                        (PQ_IDX_FEED_NAME, OP_IDX_FEED_NAME, _val(IE_IDX_FEED_NAME)),
                        (PQ_IDX_FEED_ID, OP_IDX_FEED_ID, _val(IE_IDX_FEED_ID)),
                    ]
                    for pq_i, op_i, v in pairs:
                        if v:
                            q_row[pq_i] = v
                            raw_updates.append({"range": f"{col_letter(pq_i)}{r_num}", "values": [[v]]})
                            mirror_raw[op_i] = v
                    if not _clean(q_row[PQ_IDX_PUB_FUNNEL_ID]) and _clean(q_row[PQ_IDX_FEED_NAME]):
                        pf_nm, pf_id = _resolve_publish_funnel_from_cache(_clean(q_row[PQ_IDX_FEED_NAME]))
                        if pf_nm or pf_id:
                            q_row[PQ_IDX_PUB_FUNNEL_NAME] = pf_nm or q_row[PQ_IDX_PUB_FUNNEL_NAME]
                            q_row[PQ_IDX_PUB_FUNNEL_ID] = pf_id or q_row[PQ_IDX_PUB_FUNNEL_ID]
                            raw_updates.append({"range": f"{col_letter(PQ_IDX_PUB_FUNNEL_NAME)}{r_num}:{col_letter(PQ_IDX_PUB_FUNNEL_ID)}{r_num}", "values": [[q_row[PQ_IDX_PUB_FUNNEL_NAME], q_row[PQ_IDX_PUB_FUNNEL_ID]]]})
                            mirror_raw[OP_IDX_PUB_FUNNEL_NAME] = q_row[PQ_IDX_PUB_FUNNEL_NAME]
                            mirror_raw[OP_IDX_PUB_FUNNEL_ID] = q_row[PQ_IDX_PUB_FUNNEL_ID]
                    if _clean(q_row[PQ_IDX_SD]) and _clean(q_row[PQ_IDX_LD]) and _clean(q_row[PQ_IDX_IF_ID]) and _clean(q_row[PQ_IDX_FEED_ID]):
                        if not _clean(q_row[PQ_IDX_FEED_VERIFICATION]) or _clean(q_row[PQ_IDX_FEED_VERIFICATION]).lower().startswith("no"):
                            q_row[PQ_IDX_FEED_VERIFICATION] = "Yes (Manual)"
                            raw_updates.append({"range": f"{col_letter(PQ_IDX_FEED_VERIFICATION)}{r_num}", "values": [["Yes (Manual)"]]})
                            mirror_raw[OP_IDX_FEED_VERIFICATION] = "Yes (Manual)"

                if row_comp_done:
                    comp_updated = True
                    cdp_pairs = [
                        (PQ_IDX_COMPANY_NAME, OP_IDX_COMPANY_NAME, IE_IDX_COMPANY_NAME),
                        (PQ_IDX_FY, OP_IDX_FY, IE_IDX_FY),
                        (PQ_IDX_LOGO, OP_IDX_LOGO, IE_IDX_LOGO),
                        (PQ_IDX_ADDRESS, OP_IDX_ADDRESS, IE_IDX_ADDRESS),
                        (PQ_IDX_LINKEDIN, OP_IDX_LINKEDIN, IE_IDX_LINKEDIN),
                        (PQ_IDX_SOCIAL_MEDIA, OP_IDX_SOCIAL_MEDIA, IE_IDX_SOCIAL_MEDIA),
                        (PQ_IDX_EMAIL, OP_IDX_EMAIL, IE_IDX_EMAIL),
                        (PQ_IDX_PHONE, OP_IDX_PHONE, IE_IDX_PHONE),
                    ]
                    for pq_i, _op_i, i37 in cdp_pairs:
                        v = _val(i37)
                        if v:
                            q_row[pq_i] = v
                    if _clean(q_row[PQ_IDX_ADDRESS]) or _clean(q_row[PQ_IDX_PHONE]):
                        fmt_addr, fmt_phone = await format_ie_address_and_phone(
                            http_sess, domain=dkey, address=_clean(q_row[PQ_IDX_ADDRESS]), phone=_clean(q_row[PQ_IDX_PHONE])
                        )
                        if fmt_addr:
                            q_row[PQ_IDX_ADDRESS] = fmt_addr
                        if _clean(q_row[PQ_IDX_PHONE]):
                            q_row[PQ_IDX_PHONE] = fmt_phone
                    cdp_slice = q_row[PQ_IDX_COMPANY_NAME:PQ_IDX_PHONE + 1]
                    raw_updates.append({"range": f"{col_letter(PQ_IDX_COMPANY_NAME)}{r_num}:{col_letter(PQ_IDX_PHONE)}{r_num}", "values": [cdp_slice]})
                    for idx_off, op_i in enumerate(range(OP_IDX_COMPANY_NAME, OP_IDX_PHONE + 1)):
                        mirror_raw[op_i] = cdp_slice[idx_off]

            if comments_seen:
                existing_cmt = _clean(q_row[PQ_IDX_IE_COMMENTS])
                merged_cmt = " | ".join(dict.fromkeys([p for p in [existing_cmt, *comments_seen] if p]))
                q_row[PQ_IDX_IE_COMMENTS] = merged_cmt
                raw_updates.append({"range": f"{col_letter(PQ_IDX_IE_COMMENTS)}{r_num}", "values": [[merged_cmt]]})

            merged_cdp = {
                "company_name": q_row[PQ_IDX_COMPANY_NAME],
                "fy": q_row[PQ_IDX_FY],
                "logo": q_row[PQ_IDX_LOGO],
                "address": q_row[PQ_IDX_ADDRESS],
                "linkedin": q_row[PQ_IDX_LINKEDIN],
                "social_media": q_row[PQ_IDX_SOCIAL_MEDIA],
                "email": q_row[PQ_IDX_EMAIL],
                "phone": q_row[PQ_IDX_PHONE],
                "sd": _clean(q_row[PQ_IDX_SD]),
                "ld": _clean(q_row[PQ_IDX_LD]),
            }
            cur_complete = bool(_clean(q_row[PQ_IDX_SD]) and _clean(q_row[PQ_IDX_LD]) and _clean(q_row[PQ_IDX_IF_ID]) and _clean(q_row[PQ_IDX_FEED_ID]))
            cdp_complete = not compute_cdp_needs_manual(merged_cdp)

            if cur_updated and cur_complete:
                cur_done_now = True
                q_row[PQ_IDX_CURATION_DONE] = "Yes"
                q_row[PQ_IDX_CURATION_CLEAR_TS] = ts
                raw_updates.append({"range": f"{col_letter(PQ_IDX_CURATION_DONE)}{r_num}", "values": [["Yes"]]})
                raw_updates.append({"range": f"{col_letter(PQ_IDX_CURATION_CLEAR_TS)}{r_num}", "values": [[ts]]})
            if comp_updated and cdp_complete:
                cdp_done_now = True
                q_row[PQ_IDX_CDP_DONE] = "Yes"
                q_row[PQ_IDX_CDP_CLEAR_TS] = ts
                raw_updates.append({"range": f"{col_letter(PQ_IDX_CDP_DONE)}{r_num}", "values": [["Yes"]]})
                raw_updates.append({"range": f"{col_letter(PQ_IDX_CDP_CLEAR_TS)}{r_num}", "values": [[ts]]})

            dp_id = _clean(q_row[PQ_IDX_PROFILE_ID])
            cpt_write_verified = False
            if write_apis_enabled and dp_id and cur_complete:
                try:
                    from fwd_engine.pipeline.engine import (
                        TRACXN_CLIENT,
                        TRACXN_KEY_MANAGER,
                        WriteAPI_Domain_Funnel_async,
                        sync_post_movement_hashtags_async,
                    )
                    cf_st = _clean(q_row[PQ_IDX_CF_IF_STATUS]).upper()
                    pf_st = _clean(q_row[PQ_IDX_IF_PF_STATUS]).upper()
                    tok = ""
                    if TRACXN_CLIENT is not None and hasattr(TRACXN_CLIENT, "_acquire_token"):
                        tok = await TRACXN_CLIENT._acquire_token()
                    elif TRACXN_KEY_MANAGER is not None and hasattr(TRACXN_KEY_MANAGER, "get_token"):
                        tok = TRACXN_KEY_MANAGER.get_token()

                    if tok and (cf_st != "DONE" or pf_st != "DONE"):
                        src_fid = _clean(q_row[2]) or (getattr(TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id()) if TRACXN_CLIENT else get_central_funnel_id())
                        fg_id = _clean(q_row[4])
                        f_id = _clean(q_row[6])
                        ind_fid = _clean(q_row[PQ_IDX_IF_ID])
                        pub_fid = _clean(q_row[PQ_IDX_PUB_FUNNEL_ID])
                        feed_id_v = _clean(q_row[PQ_IDX_FEED_ID])
                        if cf_st != "DONE" and ind_fid:
                            mv_cf = await WriteAPI_Domain_Funnel_async(dp_id, src_fid, fg_id, f_id, ind_fid, "MOVED_OUT", "Manual IE curated CF->IF", tok, session=http_sess)
                            if str(mv_cf).strip().upper() in ("TRUE", "DONE"):
                                q_row[PQ_IDX_CF_IF_STATUS], q_row[PQ_IDX_CF_IF_TIME] = "DONE", ts
                                raw_updates.append({"range": f"{col_letter(PQ_IDX_CF_IF_STATUS)}{r_num}:{col_letter(PQ_IDX_CF_IF_TIME)}{r_num}", "values": [["DONE", ts]]})
                                mirror_raw[OP_IDX_CF_IF_STATUS], mirror_raw[OP_IDX_CF_IF_TIME] = "DONE", ts
                        if feed_id_v and TRACXN_CLIENT is not None:
                            await TRACXN_CLIENT.associate_feed_to_company(http_sess, dp_id, feed_id_v)
                        if pf_st != "DONE" and ind_fid and pub_fid:
                            mv_pf = await WriteAPI_Domain_Funnel_async(dp_id, ind_fid, None, None, pub_fid, "MOVED_OUT", "Manual IE curated IF->PF", tok, session=http_sess, is_pf_move=True)
                            if str(mv_pf).strip().upper() in ("TRUE", "DONE"):
                                q_row[PQ_IDX_IF_PF_STATUS], q_row[PQ_IDX_IF_PF_TIME] = "DONE", ts
                                raw_updates.append({"range": f"{col_letter(PQ_IDX_IF_PF_STATUS)}{r_num}:{col_letter(PQ_IDX_IF_PF_TIME)}{r_num}", "values": [["DONE", ts]]})
                                mirror_raw[OP_IDX_IF_PF_STATUS], mirror_raw[OP_IDX_IF_PF_TIME] = "DONE", ts
                        from fwd_engine.ai.prompt_store import resolve_feed_check_tag_from_cache
                        ex_tags = [t.strip() for t in _clean(q_row[PQ_IDX_HASHTAGS_ADDED]).split(",") if t.strip()]
                        fc_tag_cand = resolve_feed_check_tag_from_cache(
                            _clean(q_row[PQ_IDX_FEED_NAME]),
                            feed_id_v,
                            _clean(q_row[PQ_IDX_FEED_VERIFICATION]),
                        )
                        extra_tag_st: Dict[str, str] = {}
                        t_if, t_pf, t_disc, _ = await sync_post_movement_hashtags_async(
                            dkey, q_row[PQ_IDX_CF_IF_STATUS], q_row[PQ_IDX_IF_PF_STATUS], "", "", "",
                            industry_funnel_id=ind_fid, token=tok, session=http_sess,
                            feed_check_tag=fc_tag_cand, existing_hashtags=ex_tags, extra_tag_status_out=extra_tag_st,
                        )
                        confirmed_extra = (
                            [fc_tag_cand]
                            if fc_tag_cand and str(extra_tag_st.get("feed_check_tag") or "").strip().upper() in ("YES", "TRUE")
                            else None
                        )
                        from fwd_engine.enrichment.sr_integration import merge_sr_and_discovery_hashtags
                        merged_t = merge_sr_and_discovery_hashtags(
                            ex_tags, q_row[PQ_IDX_SD], q_row[PQ_IDX_LD],
                            q_row[PQ_IDX_CF_IF_STATUS], q_row[PQ_IDX_IF_PF_STATUS],
                            tag_status_if=t_if, tag_status_pf=t_pf, tag_status_discovery=t_disc,
                            extra_hashtags=confirmed_extra,
                        )
                        q_row[PQ_IDX_HASHTAGS_ADDED] = ", ".join(merged_t)
                        raw_updates.append({"range": f"{col_letter(PQ_IDX_HASHTAGS_ADDED)}{r_num}", "values": [[q_row[PQ_IDX_HASHTAGS_ADDED]]]})
                        mirror_raw[OP_IDX_HASHTAGS_ADDED] = q_row[PQ_IDX_HASHTAGS_ADDED]

                    if cdp_complete:
                        tags_list = [t.strip() for t in _clean(q_row[PQ_IDX_HASHTAGS_ADDED]).split(",") if t.strip()]
                        cpt_out = await execute_cpt_write_api(
                            session=http_sess, domain=dkey, domain_profile_id=dp_id,
                            cdp_data=merged_cdp, publish_eligible=True, hashtags=tags_list or None,
                        )
                        cpt_write_verified = bool(cpt_out.get("ok")) and str(cpt_out.get("status") or "") in ("UPDATED", "PUBLISHED", "ALREADY_PUBLISHED")
                except Exception as cpt_err:
                    logger.warning(f"Manual Queue: CPT/Tracxn write error for {dkey}: {cpt_err}")
            elif write_apis_enabled and dp_id and comp_updated and cdp_complete:
                try:
                    tags_list = [t.strip() for t in _clean(q_row[PQ_IDX_HASHTAGS_ADDED]).split(",") if t.strip()]
                    await execute_cpt_write_api(
                        session=http_sess, domain=dkey, domain_profile_id=dp_id,
                        cdp_data=merged_cdp, publish_eligible=False, hashtags=tags_list or None,
                    )
                except Exception as cpt_err:
                    logger.warning(f"Manual Queue: partial CDP write error for {dkey}: {cpt_err}")

            if validation_out is not None:
                pub_ok = (cpt_write_verified or not write_apis_enabled) if (cur_complete and cdp_complete) else True
                validation_out[dkey] = (cur_complete and pub_ok, cdp_complete and pub_ok)

            if cur_complete and cdp_complete and (cpt_write_verified or not write_apis_enabled):
                q_row[PQ_IDX_PUBLISHED_STATUS] = QS_PUBLISHED
                q_row[PQ_IDX_MANUAL_WORK] = "Done"
                q_row[PQ_IDX_QUEUE_STATUS] = QS_PUBLISHED
                raw_updates.append({"range": f"{col_letter(PQ_IDX_PUBLISHED_STATUS)}{r_num}", "values": [[QS_PUBLISHED]]})
                raw_updates.append({"range": f"{col_letter(PQ_IDX_MANUAL_WORK)}{r_num}", "values": [["Done"]]})
                raw_updates.append({"range": f"{col_letter(PQ_IDX_QUEUE_STATUS)}{r_num}", "values": [[QS_PUBLISHED]]})
                mirror_raw[OP_IDX_PUBLISHED_STATUS] = QS_PUBLISHED
                mirror_raw[OP_IDX_MANUAL_WORK] = "Done"
                mirror_raw[COL_ENGINE_CLEARED_TIME] = ts
                published_q_rnums.append(r_num)
                newly_published_records.append({
                    "domain": _clean(q_row[PQ_IDX_DOMAIN]),
                    "domain_profile_id": dp_id,
                    "sd": _clean(q_row[PQ_IDX_SD]),
                    "ld": _clean(q_row[PQ_IDX_LD]),
                    "feed": _clean(q_row[PQ_IDX_FEED_NAME]),
                    "feed_id": _clean(q_row[PQ_IDX_FEED_ID]),
                    "tdp_id": "",
                    "curation_type": _clean(q_row[PQ_IDX_CURATION_TYPE]),
                })
            elif cur_complete and cdp_complete:
                q_row[PQ_IDX_QUEUE_STATUS] = QS_API_ERROR
                raw_updates.append({"range": f"{col_letter(PQ_IDX_QUEUE_STATUS)}{r_num}", "values": [[QS_API_ERROR]]})
            elif cur_done_now and not cdp_done_now:
                q_row[PQ_IDX_QUEUE_STATUS] = QS_PARTIAL_CUR
                raw_updates.append({"range": f"{col_letter(PQ_IDX_QUEUE_STATUS)}{r_num}", "values": [[QS_PARTIAL_CUR]]})
            elif cdp_done_now and not cur_done_now:
                q_row[PQ_IDX_QUEUE_STATUS] = QS_PARTIAL_CDP
                raw_updates.append({"range": f"{col_letter(PQ_IDX_QUEUE_STATUS)}{r_num}", "values": [[QS_PARTIAL_CDP]]})

            if mirror_raw:
                mirror_records[_queue_key(dkey, dp_id)] = {"raw": mirror_raw}
            total_synced += 1

        if newly_published_records:
            try:
                await push_published_domains_to_ss(newly_published_records, session=http_sess, agc=agc)
                for p_rnum in published_q_rnums:
                    raw_updates.append({"range": f"{col_letter(PQ_IDX_SS_SHARED_TS)}{p_rnum}", "values": [[ts]]})
            except Exception as ss_err:
                logger.warning(f"Manual Queue: SS handoff error: {ss_err}")

    if raw_updates:
        await queue_ws.batch_update(raw_updates, value_input_option="RAW")
    if mirror_to_main and mirror_records:
        await _mirror_updates_to_main_sheets(agc, mirror_records, main_sheet_id=main_sheet_id)
    return total_synced


async def sync_rejected_ie_rows_to_queue(
    agc: Any,
    queue_ws: Any,
    rejected_items: Sequence[Sequence[Any]],
    now_ist: str,
    *,
    main_sheet_id: str = "",
) -> int:
    """Persist Manager Rejections on the queue sheet & mirror best-effort to FWD-1..4."""
    from fwd_engine.enrichment.ie_router import _sync_rejected_ie_rows_to_main_sheet, _ws_get_all_values
    cnt = await _sync_rejected_ie_rows_to_main_sheet(agc, rejected_items, now_ist, main_sheet_id=main_sheet_id)
    q_rows = await _ws_get_all_values(queue_ws)
    raw_ups: List[Dict[str, Any]] = []
    for item in rejected_items or []:
        dom = _ie_val(item, IE_IDX_DOMAIN).lower()
        dp_id = _ie_val(item, IE_IDX_PROFILE_ID)
        comment = _ie_val(item, IE_IDX_FUNNEL_COMMENTS) or "Rejected by Manager (90-day snooze)"
        if not dom:
            continue
        for r_num, _r in _find_matching_queue_rows(q_rows, dom, dp_id):
            raw_ups.append({"range": f"{col_letter(PQ_IDX_PUBLISHED_STATUS)}{r_num}", "values": [[QS_REJECTED]]})
            raw_ups.append({"range": f"{col_letter(PQ_IDX_MANUAL_WORK)}{r_num}", "values": [[QS_REJECTED]]})
            raw_ups.append({"range": f"{col_letter(PQ_IDX_QUEUE_STATUS)}{r_num}", "values": [[QS_REJECTED]]})
            raw_ups.append({"range": f"{col_letter(PQ_IDX_ESC_REJECT_REASON)}{r_num}", "values": [[comment]]})
            raw_ups.append({"range": f"{col_letter(PQ_IDX_IE_COMMENTS)}{r_num}", "values": [[comment]]})
    if raw_ups:
        await queue_ws.batch_update(raw_ups, value_input_option="RAW")
    return cnt


async def record_escalations_on_queue(
    queue_ws: Any,
    escalations: Sequence[Tuple[str, str, str, str, str]],
) -> int:
    """Persist `(domain, dp_id, mgr_name, mgr_link, comment)` escalations on the queue sheet."""
    if not escalations:
        return 0
    from fwd_engine.enrichment.ie_router import _ws_get_all_values
    q_rows = await _ws_get_all_values(queue_ws)
    raw_ups: List[Dict[str, Any]] = []
    formula_ups: List[Dict[str, Any]] = []
    updated = 0
    for dom, dp_id, mgr_name, mgr_link, comment in escalations:
        for r_num, r in _find_matching_queue_rows(q_rows, dom.lower(), dp_id):
            raw_ups.append({"range": f"{col_letter(PQ_IDX_QUEUE_STATUS)}{r_num}", "values": [[QS_ESCALATED]]})
            raw_ups.append({"range": f"{col_letter(PQ_IDX_ESC_REJECT_REASON)}{r_num}", "values": [[mgr_name]]})
            if comment:
                raw_ups.append({"range": f"{col_letter(PQ_IDX_IE_COMMENTS)}{r_num}", "values": [[comment]]})
            if mgr_link:
                if _clean(r[PQ_IDX_CURATION_DONE]).lower() != "yes":
                    formula_ups.append({"range": f"{col_letter(PQ_IDX_CURATION_SHEET)}{r_num}", "values": [[mgr_link]]})
                if _clean(r[PQ_IDX_CDP_DONE]).lower() != "yes":
                    formula_ups.append({"range": f"{col_letter(PQ_IDX_CDP_SHEET)}{r_num}", "values": [[mgr_link]]})
            updated += 1
    if raw_ups:
        await queue_ws.batch_update(raw_ups, value_input_option="RAW")
    if formula_ups:
        await queue_ws.batch_update(formula_ups, value_input_option="USER_ENTERED")
    return updated


async def enqueue_all_main_sheets_to_queue(
    agc: Any,
    queue_ws: Any,
    *,
    main_sheet_id: str = "",
    start_row: int = 3,
    cycle_ctx: Any = None,
    queue_sh: Any = None,
) -> Dict[str, int]:
    """Scan FWD-1..4 for eligible manual rows and enqueue them into the cumulative queue."""
    from fwd_engine.enrichment.ie_router import (
        MAIN_CONSOLE_TAB_NAME,
        _get_target_main_sheet_ids,
        _open_by_key_with_failover,
        _ws_get_all_values,
    )
    items: List[Tuple[str, int, Sequence[Any]]] = []
    sheet_num_by_sid = {get_sheet_id(f"SHEET{n}_ID"): f"FWD-{n}" for n in (1, 2, 3, 4) if get_sheet_id(f"SHEET{n}_ID")}
    for t_sid in _get_target_main_sheet_ids(main_sheet_id):
        label = sheet_num_by_sid.get(t_sid, "FWD")
        try:
            if cycle_ctx is not None:
                _sh, _ws, all_rows = await cycle_ctx.get_worksheet_and_rows(agc, t_sid, MAIN_CONSOLE_TAB_NAME)
            else:
                sh = await _open_by_key_with_failover(agc, t_sid)
                ws = await sh.worksheet(MAIN_CONSOLE_TAB_NAME)
                all_rows = await _ws_get_all_values(ws)
        except Exception as err:
            logger.warning(f"Manual Queue Enqueue: Could not read {label} ({t_sid}): {err}")
            continue
        for idx, row in enumerate(all_rows[max(start_row - 1, 0):], start=start_row):
            if _is_ops_row_eligible_for_queue(row):
                items.append((label, idx, row))
    return await enqueue_from_ops_rows(queue_ws, items, queue_sh=queue_sh)


async def dispatch_from_queue_to_ies(
    agc: Any,
    queue_ws: Any,
    *,
    main_sheet_id: str = "",
    roster_sheet_id: str = "",
    cycle_ctx: Any = None,
    batch_size: int = 20,
    aged_days: int = 3,
    aged_reserve_ratio: float = 0.25,
) -> Dict[str, Any]:
    """Run >24h staleness check, weighted prioritize, dispatch to IEs, update queue + mirror FWD-1..4."""
    from fwd_engine.enrichment.ie_router import (
        IE_ROSTER_SHEET_ID,
        _record_needs_company,
        _record_needs_curation,
        _ws_get_all_values,
        dispatch_manual_curation_batches,
    )
    q_rows = await _ws_get_all_values(queue_ws)
    await close_stale_queue_rows(queue_ws, q_rows)
    q_rows = await _ws_get_all_values(queue_ws)

    candidates: List[Dict[str, Any]] = []
    rec_by_dom: Dict[str, Dict[str, Any]] = {}
    for r_num, raw in enumerate(q_rows[2:], start=3):
        r = _pad_queue_row(raw)
        if not _clean(r[PQ_IDX_DOMAIN]):
            continue
        q_st = _clean(r[PQ_IDX_QUEUE_STATUS]).lower()
        if q_st in TERMINAL_QUEUE_STATUSES or q_st == QS_API_ERROR.lower():
            continue
        rec = _queue_row_to_dispatch_record(r, r_num)
        if not rec.get("_is_p0"):
            continue
        cur_open = _record_needs_curation(rec) and not _clean(rec["existing_curation_sheet"])
        cdp_open = _record_needs_company(rec) and not _clean(rec["existing_company_sheet"])
        if not (cur_open or cdp_open):
            continue
        candidates.append(rec)
        rec_by_dom[rec["domain"].lower()] = rec

    if not candidates:
        return {"assigned_curation": 0, "assigned_company": 0, "assigned_domains": [], "assigned_details": {}}

    ordered = prioritize_queue_candidates(
        candidates, batch_size=batch_size, aged_days=aged_days, aged_reserve_ratio=aged_reserve_ratio
    )
    now_ts = _format_ist_ts()
    today_dmy = _now_ist_dt().strftime("%Y-%m-%d")

    async def _on_assigned(details: Dict[str, Dict[str, str]]) -> None:
        raw_ups: List[Dict[str, Any]] = []
        formula_ups: List[Dict[str, Any]] = []
        mirror_records: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for dk, det in (details or {}).items():
            rec = rec_by_dom.get(str(dk).strip().lower())
            if not rec:
                continue
            rnum = rec["queue_row_num"]
            cur_link = _clean(det.get("curation"))
            cdp_link = _clean(det.get("company"))
            m_raw: Dict[int, str] = {}
            m_form: Dict[int, str] = {}
            if cur_link:
                formula_ups.append({"range": f"{col_letter(PQ_IDX_CURATION_SHEET)}{rnum}", "values": [[cur_link]]})
                m_form[OP_IDX_CURATION_SHEET] = cur_link
            if cdp_link:
                formula_ups.append({"range": f"{col_letter(PQ_IDX_CDP_SHEET)}{rnum}", "values": [[cdp_link]]})
                m_form[OP_IDX_CDP_SHEET] = cdp_link
            raw_ups.append({"range": f"{col_letter(PQ_IDX_SHARED_TS)}{rnum}", "values": [[now_ts]]})
            raw_ups.append({"range": f"{col_letter(PQ_IDX_LAST_ASSIGNED_DATE)}{rnum}", "values": [[today_dmy]]})
            if rec["_queue_status"].lower() in ("", QS_QUEUED.lower()):
                raw_ups.append({"range": f"{col_letter(PQ_IDX_QUEUE_STATUS)}{rnum}", "values": [[QS_ASSIGNED]]})
            new_bi = cur_link or rec["existing_curation_sheet"]
            new_bj = cdp_link or rec["existing_company_sheet"]
            all_assigned = (not _record_needs_curation(rec) or bool(new_bi)) and (not _record_needs_company(rec) or bool(new_bj))
            if all_assigned:
                raw_ups.append({"range": f"{col_letter(PQ_IDX_MANUAL_WORK)}{rnum}", "values": [["Assigned"]]})
                m_raw[OP_IDX_MANUAL_WORK] = "Assigned"
            mirror_records[_queue_key(rec["domain"], rec["domain_profile_id"])] = {"raw": m_raw, "formula": m_form}
        if raw_ups:
            await queue_ws.batch_update(raw_ups, value_input_option="RAW")
        if formula_ups:
            await queue_ws.batch_update(formula_ups, value_input_option="USER_ENTERED")
        if mirror_records:
            await _mirror_updates_to_main_sheets(agc, mirror_records, main_sheet_id=main_sheet_id)

    return await dispatch_manual_curation_batches(
        agc,
        ordered,
        assigned_time=now_ts,
        max_batch=batch_size,
        on_sheet_assigned=_on_assigned,
        roster_sheet_id=roster_sheet_id or IE_ROSTER_SHEET_ID,
        cycle_ctx=cycle_ctx,
    )


def _write_local_archive_backup(rows: Sequence[Sequence[str]], month_key: str) -> str:
    backup_dir = Path("runtime") / "manual_queue_archive"
    backup_dir.mkdir(parents=True, exist_ok=True)
    ts_tag = _now_ist_dt().strftime("%Y-%m-%d_%H%M%S")
    out_path = backup_dir / f"manual_queue_archive_{month_key}_{ts_tag}.csv.gz"
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(PQ_ROW2_HEADERS)
    for r in rows:
        writer.writerow(_pad_queue_row(r))
    with gzip.open(out_path, "wt", encoding="utf-8") as gz:
        gz.write(buf.getvalue())
    return str(out_path)


async def _append_rows_to_monthly_archive(
    agc: Any,
    rows: Sequence[Sequence[str]],
    month_key: str,
) -> Tuple[bool, int]:
    """
    Append terminal rows to `FWD_Pending_Archive_{month_key}` inside Shared Drive
    `FWD_PENDING_ARCHIVE_FOLDER_ID` using Drive API v3 (`supportsAllDrives=true`).
    Always writes a local `.csv.gz` backup first. Returns `(verified_ok, row_count)`.
    """
    if not rows:
        return (True, 0)
    try:
        _write_local_archive_backup(rows, month_key)
    except Exception as bk_err:
        logger.warning(f"Manual Queue Archive: Local backup write warning: {bk_err}")

    folder_id = get_pending_archive_folder_id()
    if not folder_id:
        logger.warning("Manual Queue Archive: FWD_PENDING_ARCHIVE_FOLDER_ID unset; keeping rows on Sheet1.")
        return (False, 0)

    def _sync_archive() -> Tuple[bool, int]:
        import json
        from google.oauth2 import service_account
        from google.auth.transport.requests import AuthorizedSession

        sa_raw = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON", "").strip()
        if not sa_raw:
            return (False, 0)
        creds = service_account.Credentials.from_service_account_info(
            json.loads(sa_raw),
            scopes=["https://www.googleapis.com/auth/drive", "https://www.googleapis.com/auth/spreadsheets"],
        )
        sess = AuthorizedSession(creds)
        title = f"FWD_Pending_Archive_{month_key}"
        q = f"name='{title}' and '{folder_id}' in parents and mimeType='application/vnd.google-apps.spreadsheet' and trashed=false"
        lr = sess.get(
            "https://www.googleapis.com/drive/v3/files",
            params={"q": q, "supportsAllDrives": "true", "includeItemsFromAllDrives": "true", "fields": "files(id,name)"},
            timeout=30,
        )
        lr.raise_for_status()
        files = lr.json().get("files", [])
        if files:
            arch_id = files[0]["id"]
        else:
            cr = sess.post(
                "https://www.googleapis.com/drive/v3/files",
                params={"supportsAllDrives": "true", "fields": "id"},
                json={"name": title, "mimeType": "application/vnd.google-apps.spreadsheet", "parents": [folder_id]},
                timeout=30,
            )
            cr.raise_for_status()
            arch_id = cr.json()["id"]
            sess.put(
                f"https://sheets.googleapis.com/v4/spreadsheets/{arch_id}/values/Sheet1!A1:BU2",
                params={"valueInputOption": "RAW"},
                json={"values": [list(PQ_ROW1_HEADERS), list(PQ_ROW2_HEADERS)]},
                timeout=30,
            ).raise_for_status()

        ar = sess.post(
            f"https://sheets.googleapis.com/v4/spreadsheets/{arch_id}/values/Sheet1!A1:BU2:append",
            params={"valueInputOption": "RAW", "insertDataOption": "INSERT_ROWS"},
            json={"values": [_pad_queue_row(r) for r in rows]},
            timeout=60,
        )
        ar.raise_for_status()
        updated_rows = int((ar.json().get("updates") or {}).get("updatedRows") or 0)
        return (updated_rows == len(rows), updated_rows)

    try:
        return await asyncio.to_thread(_sync_archive)
    except Exception as err:
        logger.error(f"Manual Queue Archive: Failed archiving {len(rows)} rows to {month_key}: {err}")
        return (False, 0)


async def archive_terminal_queue_rows(
    agc: Any,
    queue_sh: Any,
    queue_ws: Any,
    *,
    month_key: str = "",
) -> Dict[str, Any]:
    """
    Copy terminal rows (`Published` / `Rejected` / `Snoozed` / `Closed (External)`) to the
    monthly Shared Drive archive workbook and delete them from `Sheet1` ONLY after
    verified `written_count == len(terminal_rows)` (fail-closed data-loss guard).
    """
    from fwd_engine.enrichment.ie_router import _ws_get_all_values
    eff_month = month_key or _now_ist_dt().strftime("%Y-%m")
    all_rows = await _ws_get_all_values(queue_ws)
    terminal_indices: List[int] = []
    terminal_payload: List[List[str]] = []
    for idx, raw in enumerate(all_rows[2:], start=2):
        r = _pad_queue_row(raw)
        if not _clean(r[PQ_IDX_DOMAIN]):
            continue
        q_st = _clean(r[PQ_IDX_QUEUE_STATUS]).lower()
        p_st = _clean(r[PQ_IDX_PUBLISHED_STATUS]).lower()
        if q_st in TERMINAL_QUEUE_STATUSES or p_st in TERMINAL_QUEUE_STATUSES:
            terminal_indices.append(idx)
            terminal_payload.append(r)

    if not terminal_payload:
        return {"archived": 0, "kept": max(0, len(all_rows) - 2)}

    ok, written = await _append_rows_to_monthly_archive(agc, terminal_payload, eff_month)
    if not ok or written != len(terminal_payload):
        logger.error(
            f"Manual Queue Archive: Abort delete on Sheet1 (ok={ok}, written={written}, expected={len(terminal_payload)})."
        )
        return {"archived": 0, "kept": max(0, len(all_rows) - 2), "error": "archive_verify_failed"}

    ws_id = getattr(queue_ws, "id", 0) or 0
    delete_reqs = [
        {"deleteDimension": {"range": {"sheetId": ws_id, "dimension": "ROWS", "startIndex": i, "endIndex": i + 1}}}
        for i in sorted(terminal_indices, reverse=True)
    ]
    await queue_sh.batch_update({"requests": delete_reqs})
    return {"archived": len(terminal_payload), "kept": max(0, len(all_rows) - 2 - len(terminal_payload))}


async def ensure_pending_manual_73col_schema(queue_sh: Any, queue_ws: Any) -> bool:
    """Resize queue sheet to 73 cols (`A..BU`), write canonical headers, plain-text ID cols & borders."""
    if getattr(queue_ws, "col_count", 0) < PQ_TOTAL_SCHEMA_COLUMNS and hasattr(queue_ws, "resize"):
        await queue_ws.resize(cols=PQ_TOTAL_SCHEMA_COLUMNS)
    await queue_ws.update(range_name="A1:BU2", values=[list(PQ_ROW1_HEADERS), list(PQ_ROW2_HEADERS)], value_input_option="RAW")
    ws_id = getattr(queue_ws, "id", 0) or 0
    reqs: List[Dict[str, Any]] = []
    border_spec = {"style": "SOLID_MEDIUM", "color": {"red": 0, "green": 0, "blue": 0}}
    row_end = max(int(getattr(queue_ws, "row_count", 1000) or 1000), 10)
    for ci in PQ_SECTION_LEFT_BORDER_COLS:
        reqs.append({
            "updateBorders": {
                "range": {"sheetId": ws_id, "startRowIndex": 0, "endRowIndex": row_end, "startColumnIndex": ci, "endColumnIndex": ci + 1},
                "left": border_spec,
            }
        })
    for ci in PQ_RAW_ID_COLS:
        reqs.append({
            "repeatCell": {
                "range": {"sheetId": ws_id, "startRowIndex": 2, "endRowIndex": row_end, "startColumnIndex": ci, "endColumnIndex": ci + 1},
                "cell": {"userEnteredFormat": {"numberFormat": {"type": "TEXT"}}},
                "fields": "userEnteredFormat.numberFormat",
            }
        })
    # Also ensure BL..BU metadata header format matches row 1/2 bold centered
    reqs.append({
        "repeatCell": {
            "range": {"sheetId": ws_id, "startRowIndex": 0, "endRowIndex": 2, "startColumnIndex": 63, "endColumnIndex": PQ_TOTAL_SCHEMA_COLUMNS},
            "cell": {"userEnteredFormat": {"textFormat": {"bold": True}, "horizontalAlignment": "CENTER", "verticalAlignment": "MIDDLE", "wrapStrategy": "WRAP"}},
            "fields": "userEnteredFormat(textFormat.bold,horizontalAlignment,verticalAlignment,wrapStrategy)",
        }
    })
    await queue_sh.batch_update({"requests": reqs})
    return True
