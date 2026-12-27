"""Read-only diagnostics, run analysis, and per-domain inspection builders for FWD Engine APIs.

Strictly secret-free: never reads or exposes API keys, tokens, or service account JSONs.
All reads execute fast point/metadata queries against SQLite WAL cache & local CSV state.
"""

from __future__ import annotations

import csv
import os
from collections import Counter
from typing import Any, Dict, List, Optional

from fwd_engine.core.local_cache import (
    get_now_ist,
    is_5am_ist_cutoff,
    is_drain_resume_cutoff_window,
    is_nim_drain_cutoff_window,
    is_pid_alive,
    is_pre_cutoff_window,
    is_tc_gen_cutoff_window,
    is_tracxn_write_cutoff_window,
    load_sqlite_cache_map,
    read_single_cache_record,
)
from fwd_engine.reporting.daily_lifecycle import has_ingested_today_marker, is_midnight_stage_done
from fwd_engine.reporting.gsheet_circuit_breaker import is_csv_only_mode

_INVALID_VALUES = {"", "NONE", "NULL", "N/A", "NA", "-", "NOT FOUND", "MISMATCH", "FAILED", "ERROR"}


def _non_empty_field(val: Any) -> bool:
    s = str(val or "").strip()
    return bool(s) and s.upper() not in _INVALID_VALUES


def _read_local_sheet_domains(base_dir: str) -> List[str]:
    csv_p = os.path.join(base_dir, "local_sheet.csv")
    if not os.path.exists(csv_p):
        return []
    doms: List[str] = []
    try:
        with open(csv_p, "r", encoding="utf-8", errors="replace") as f:
            for row in csv.reader(f):
                if row and str(row[0] or "").strip():
                    d = str(row[0]).strip().lower()
                    if d != "domain" and "." in d:
                        doms.append(d)
    except Exception:
        pass
    return doms


def build_diagnostics_payload(
    *,
    base_dir: str,
    sheet_num: int,
    service_label: str,
    state: Dict[str, Any],
) -> Dict[str, Any]:
    now_ist = get_now_ist()
    today_iso = now_ist.strftime("%Y-%m-%d")

    cpu_pct = None
    ram_pct = None
    supervisor_rss_mb = None
    worker_rss_mb = None
    active_pid = state.get("active_pid")
    try:
        import psutil

        cpu_pct = round(float(psutil.cpu_percent(interval=0.0)), 1)
        ram_pct = round(float(psutil.virtual_memory().percent), 1)
        supervisor_rss_mb = round(psutil.Process(os.getpid()).memory_info().rss / (1024 * 1024), 1)
        if active_pid and is_pid_alive(int(active_pid)):
            worker_rss_mb = round(psutil.Process(int(active_pid)).memory_info().rss / (1024 * 1024), 1)
    except Exception:
        pass

    sqlite_p = os.path.join(base_dir, "discovery_cache.sqlite3")
    sqlite_size_mb = round(os.path.getsize(sqlite_p) / (1024 * 1024), 2) if os.path.exists(sqlite_p) else 0.0
    cache_map = load_sqlite_cache_map(base_dir, include_raw=False)
    local_doms = _read_local_sheet_domains(base_dir)
    precrawl_p = os.path.join(base_dir, "next_day_pre_crawl.csv")
    precrawl_rows = 0
    if os.path.exists(precrawl_p):
        try:
            with open(precrawl_p, "r", encoding="utf-8", errors="replace") as pf:
                precrawl_rows = sum(1 for r in csv.reader(pf) if r and str(r[0] or "").strip())
        except Exception:
            pass

    return {
        "sheet_num": int(sheet_num),
        "service": service_label,
        "timestamp_ist": now_ist.isoformat(),
        "status": state.get("status", "idle"),
        "current_task": state.get("current_task"),
        "startup_resume_pending": bool(state.get("startup_resume_pending")),
        "midnight_maintenance_in_progress": bool(state.get("midnight_maintenance_in_progress")),
        "worker_pid": active_pid,
        "worker_alive": bool(active_pid and is_pid_alive(int(active_pid))),
        "host": {
            "cpu_percent": cpu_pct,
            "ram_percent": ram_pct,
            "supervisor_rss_mb": supervisor_rss_mb,
            "worker_rss_mb": worker_rss_mb,
        },
        "storage": {
            "sqlite_cache_exists": os.path.exists(sqlite_p),
            "sqlite_size_mb": sqlite_size_mb,
            "cache_records": len(cache_map),
            "local_sheet_rows": len(local_doms),
            "precrawl_staged_rows": precrawl_rows,
            "csv_only_mode": is_csv_only_mode(base_dir),
        },
        "markers": {
            "today_ist": today_iso,
            "ingested_today": has_ingested_today_marker(base_dir, today_iso),
            "midnight_snapshot_done": is_midnight_stage_done(base_dir, "snapshot", today_iso),
            "midnight_cleared_done": is_midnight_stage_done(base_dir, "cleared", today_iso),
            "midnight_rotated_done": is_midnight_stage_done(base_dir, "rotated", today_iso),
            "stop_requested": os.path.exists(os.path.join(base_dir, ".stop_requested")),
            "flush_requested": os.path.exists(os.path.join(base_dir, ".flush_requested")),
        },
        "cutoffs": {
            "midnight_blackout": is_5am_ist_cutoff(now_ist),
            "tc_gen_cutoff": is_tc_gen_cutoff_window(now_ist),
            "scrape_cutoff": is_pre_cutoff_window(now_ist),
            "nim_drain_cutoff": is_nim_drain_cutoff_window(now_ist),
            "drain_resume_cutoff": is_drain_resume_cutoff_window(now_ist),
            "tracxn_write_cutoff": is_tracxn_write_cutoff_window(now_ist),
        },
    }


def build_analysis_summary(base_dir: str) -> Dict[str, Any]:
    local_doms = _read_local_sheet_domains(base_dir)
    unique_local = set(local_doms)
    internal_dups = max(0, len(local_doms) - len(unique_local))
    cache_map = load_sqlite_cache_map(base_dir, include_raw=False)

    crawl_counts: Counter = Counter()
    scrape_sources: Counter = Counter()
    if_dist: Counter = Counter()

    sd_ld_valid = 0
    if_predicted = 0
    if_irrelevant = 0
    if_escalated = 0
    feed_predicted = 0
    feed_check_yes = 0
    feed_check_no = 0
    cdp_counts: Counter = Counter()

    for dom, rec in cache_map.items():
        st = str(rec.get("engineClearedStatus") or "").strip().upper() or "PENDING"
        crawl_counts[st] += 1

        tc_st = str(rec.get("tc_status") or "").strip().upper()
        sig = str(rec.get("tc_signals") or "").strip().upper()
        err_c = str(rec.get("tc_error_code") or "").strip().upper()
        if "WATERFALL" in sig or tc_st.startswith("SUCCESS:"):
            scrape_sources["waterfall"] += 1
        elif tc_st == "SUCCESS":
            scrape_sources["tech_crawler"] += 1
        elif err_c == "FAILED_DNS":
            scrape_sources["failed_dns"] += 1
        elif tc_st == "FAILED":
            scrape_sources["failed"] += 1
        else:
            scrape_sources["other"] += 1

        if _non_empty_field(rec.get("sr_sd")) and _non_empty_field(rec.get("sr_ld")):
            sd_ld_valid += 1

        if_raw = str(rec.get("output_data_if") or "").strip().upper()
        if_name = str(rec.get("output_data_if_name") or "").strip()
        if if_raw in ("22", "MARKED_IRRELEVANT"):
            if_irrelevant += 1
        elif if_raw in ("23", "ESCALATED"):
            if_escalated += 1
        elif _non_empty_field(if_name) or _non_empty_field(if_raw):
            if_predicted += 1
            if if_name:
                if_dist[if_name] += 1

        if _non_empty_field(rec.get("final_feed_name")) or _non_empty_field(rec.get("output_data_feed")):
            feed_predicted += 1

        fv = str(rec.get("feed_verification") or "").strip().lower()
        if fv.startswith("yes"):
            feed_check_yes += 1
        elif fv.startswith("no"):
            feed_check_no += 1

        has_cn = _non_empty_field(rec.get("cdp_company_name"))
        has_fy = _non_empty_field(rec.get("cdp_fy"))
        has_logo = _non_empty_field(rec.get("cdp_logo"))
        has_addr = _non_empty_field(rec.get("cdp_address"))
        has_li = _non_empty_field(rec.get("cdp_linkedin"))
        if has_cn:
            cdp_counts["company_name"] += 1
        if has_fy:
            cdp_counts["fy"] += 1
        if has_logo:
            cdp_counts["logo"] += 1
        if has_addr:
            cdp_counts["address"] += 1
        if has_li:
            cdp_counts["linkedin"] += 1
        if _non_empty_field(rec.get("cdp_email")):
            cdp_counts["email"] += 1
        if _non_empty_field(rec.get("cdp_phone")):
            cdp_counts["phone"] += 1

        pub_st = str(rec.get("cdp_published_status") or rec.get("published_status") or "").strip().lower()
        if (has_cn and (has_fy or has_logo or has_addr or has_li)) or ("publish" in pub_st and "not" not in pub_st):
            cdp_counts["publish_eligible"] += 1
        if pub_st == "published":
            cdp_counts["published"] += 1

    return {
        "total_sheet_rows": len(local_doms),
        "unique_sheet_domains": len(unique_local),
        "internal_duplicates": internal_dups,
        "cache_records": len(cache_map),
        "crawling_status": dict(crawl_counts),
        "scraping_sources": dict(scrape_sources),
        "llm": {
            "sd_ld_valid": sd_ld_valid,
            "if_predicted": if_predicted,
            "if_irrelevant": if_irrelevant,
            "if_escalated": if_escalated,
            "feed_predicted": feed_predicted,
            "feed_check_yes": feed_check_yes,
            "feed_check_no": feed_check_no,
            "top_industries": dict(if_dist.most_common(10)),
        },
        "cdp": {
            "company_name": cdp_counts["company_name"],
            "fy": cdp_counts["fy"],
            "logo": cdp_counts["logo"],
            "address": cdp_counts["address"],
            "linkedin": cdp_counts["linkedin"],
            "email": cdp_counts["email"],
            "phone": cdp_counts["phone"],
            "publish_eligible": cdp_counts["publish_eligible"],
            "published": cdp_counts["published"],
        },
    }


def build_analysis_failures(base_dir: str, limit: int = 50) -> Dict[str, Any]:
    capped_limit = max(1, min(int(limit or 50), 200))
    cache_map = load_sqlite_cache_map(base_dir, include_raw=False)
    by_reason: Counter = Counter()
    items: List[Dict[str, str]] = []

    for dom, rec in sorted(cache_map.items()):
        crawl_st = str(rec.get("engineClearedStatus") or "").strip().upper()
        tc_err = str(rec.get("tc_error_code") or "").strip().upper()
        err_reason = str(rec.get("tc_error_reason") or "").strip()
        has_sd_ld = _non_empty_field(rec.get("sr_sd")) and _non_empty_field(rec.get("sr_ld"))
        has_if = _non_empty_field(rec.get("output_data_if"))
        fv = str(rec.get("feed_verification") or "").strip().lower()

        bucket = ""
        if tc_err == "FAILED_DNS":
            bucket = "FAILED_DNS"
        elif crawl_st in ("NOT WORKING", "PARKED", "REDIRECTION"):
            bucket = f"SCRAPE_{crawl_st.replace(' ', '_')}"
        elif crawl_st == "TO BE CHECKED":
            bucket = "TO_BE_CHECKED"
        elif crawl_st == "DONE" and not has_sd_ld:
            bucket = "SD_LD_MISSING"
        elif has_sd_ld and not has_if:
            bucket = "IF_MISSING"
        elif fv.startswith("no"):
            bucket = "FEED_CHECK_NO"

        if bucket:
            by_reason[bucket] += 1
            if len(items) < capped_limit:
                items.append({
                    "domain": dom,
                    "bucket": bucket,
                    "crawling_status": crawl_st,
                    "tc_status": str(rec.get("tc_status") or "").strip(),
                    "tc_error_code": tc_err,
                    "error_reason": err_reason[:200],
                    "if_name": str(rec.get("output_data_if_name") or "").strip(),
                    "feed_name": str(rec.get("final_feed_name") or "").strip(),
                    "feed_verification": str(rec.get("feed_verification") or "").strip(),
                })

    return {
        "total_failed_or_incomplete": sum(by_reason.values()),
        "by_bucket": dict(by_reason),
        "limit": capped_limit,
        "items": items,
    }


def build_domain_inspection(base_dir: str, domain: str, include_raw: bool = False) -> Dict[str, Any]:
    clean_d = str(domain or "").strip().lower()
    rec = read_single_cache_record(base_dir, clean_d)
    if not rec:
        return {"found": False, "domain": clean_d, "record": None}
    safe_rec: Dict[str, Any] = {}
    for k, v in rec.items():
        if k in ("scrappingBeautySoup", "tc_raw_html"):
            if include_raw:
                safe_rec[k] = str(v or "")[:4000]
            else:
                safe_rec[f"{k}_chars"] = len(str(v or ""))
        else:
            safe_rec[k] = v
    return {"found": True, "domain": clean_d, "record": safe_rec}
