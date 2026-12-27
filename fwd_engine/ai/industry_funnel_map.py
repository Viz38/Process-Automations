"""Dynamic Industry Funnel & Feed Taxonomy Resolver (Zero Hardcoded Proprietary Data).

All Industry Funnels, Feed IDs, Feed Types (Type A/B/C), and Publishing Funnel mappings
are loaded strictly from the live Config Sheet (`CONFIG_SHEET_ID`) via the daily gitignored
local cache (`runtime/config_cache/taxonomy_cache.csv`). Nothing proprietary is hardcoded in git.
"""

from __future__ import annotations

import logging
import re
import threading
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger("fwd_engine.taxonomy")

TERMINAL_IF_PREDICTIONS: Dict[str, str] = {
    "22": "MARKED_IRRELEVANT",
    "MARKED_IRRELEVANT": "MARKED_IRRELEVANT",
    "23": "ESCALATED",
    "ESCALATED": "ESCALATED",
}

_TAXONOMY_LOCK = threading.Lock()
_LOADED = False

# Dynamically populated strictly from runtime/config_cache/taxonomy_cache.csv or live Config Sheet
NUMBER_TO_FUNNEL: Dict[str, Dict[str, Any]] = {}
NAME_TO_FUNNEL: Dict[str, Dict[str, Any]] = {}
ID_TO_FUNNEL: Dict[str, Dict[str, Any]] = {}
FEED_TYPE_BY_ID: Dict[str, str] = {}
FEED_TYPE_BY_NAME: Dict[str, str] = {}
PF_TYPE_BY_ID: Dict[str, str] = {}
PF_TYPE_BY_NAME: Dict[str, str] = {}


def _normalize_feed_type(raw: Any) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    m = re.search(r"(?:type[\s_-]*)?([ABC])\b", s, re.IGNORECASE)
    if m:
        return f"Type {m.group(1).upper()}"
    return ""


def _clear_maps() -> None:
    NUMBER_TO_FUNNEL.clear()
    NAME_TO_FUNNEL.clear()
    ID_TO_FUNNEL.clear()
    FEED_TYPE_BY_ID.clear()
    FEED_TYPE_BY_NAME.clear()
    PF_TYPE_BY_ID.clear()
    PF_TYPE_BY_NAME.clear()


def _register_entry(name: str, fid: str, num: str = "", ftype: str = "") -> None:
    n = str(name or "").strip()
    i = str(fid or "").strip()
    if not n and not i:
        return
    entry = {"name": n, "id": i, "number": str(num or "").strip(), "subtype": ftype}
    if n:
        NAME_TO_FUNNEL.setdefault(n.lower(), entry)
    if i:
        ID_TO_FUNNEL.setdefault(i, entry)
    if num and str(num).strip():
        NUMBER_TO_FUNNEL.setdefault(str(num).strip(), entry)


def reload_taxonomy_cache(csv_path: Optional[str] = None) -> int:
    """Reloads in-memory lookup dicts strictly from gitignored `runtime/config_cache/taxonomy_cache.csv`."""
    global _LOADED
    from fwd_engine.ai.prompt_store import load_taxonomy_from_csv

    rows = load_taxonomy_from_csv(csv_path)
    with _TAXONOMY_LOCK:
        _clear_maps()
        for r in rows:
            kind = str(r.get("kind") or "").strip().lower()
            if kind == "industry_funnel":
                _register_entry(
                    name=r.get("industry_funnel", ""),
                    fid=r.get("industry_funnel_id", ""),
                    num=r.get("sl_no", ""),
                )
            elif kind == "feed":
                ftype = _normalize_feed_type(r.get("feed_curation_type") or r.get("feed_type"))
                feed_id = str(r.get("feed_id") or "").strip()
                feed_name = str(r.get("feed_name") or "").strip()
                pf_name = str(r.get("publishing_funnel_name") or "").strip()
                pf_id = str(r.get("publishing_funnel_id") or "").strip()
                if pf_name or pf_id:
                    _register_entry(name=pf_name, fid=pf_id, ftype=ftype)
                if ftype:
                    if feed_id:
                        FEED_TYPE_BY_ID[feed_id] = ftype
                    if feed_name:
                        FEED_TYPE_BY_NAME[feed_name.lower()] = ftype
                    if pf_id:
                        PF_TYPE_BY_ID[pf_id] = ftype
                    if pf_name:
                        PF_TYPE_BY_NAME[pf_name.lower()] = ftype
        _LOADED = True
    return len(rows)


def _ensure_loaded() -> None:
    if not _LOADED:
        reload_taxonomy_cache()


def get_feed_type_from_taxonomy(
    feed_id: str = "",
    feed_name: str = "",
    publishing_funnel_id: str = "",
    publishing_funnel_name: str = "",
) -> str:
    """Returns normalized `'Type A'` / `'Type B'` / `'Type C'` (or `''`) strictly from daily taxonomy cache."""
    _ensure_loaded()
    fid = str(feed_id or "").strip()
    fname = str(feed_name or "").strip().lower()
    pfid = str(publishing_funnel_id or "").strip()
    pfname = str(publishing_funnel_name or "").strip().lower()
    return (
        (FEED_TYPE_BY_ID.get(fid) if fid else "")
        or (FEED_TYPE_BY_NAME.get(fname) if fname else "")
        or (PF_TYPE_BY_ID.get(pfid) if pfid else "")
        or (PF_TYPE_BY_NAME.get(pfname) if pfname else "")
        or ""
    )


_CONNECTOR_STOPWORDS = frozenset({"and", "the", "of", "for", "in"})


def _singular_compact(text: str) -> str:
    cleaned = re.sub(r"\band\b", " ", str(text or "").lower().replace("&", " "))
    s = re.sub(r"[^a-z0-9]+", "", cleaned)
    if s.endswith("s") and len(s) > 4:
        s = s[:-1]
    return s


def _normalized_tokens(text: str) -> frozenset[str]:
    tokens = []
    for raw_tok in re.findall(r"[a-z0-9]+", str(text or "").lower().replace("&", " ")):
        if raw_tok in _CONNECTOR_STOPWORDS:
            continue
        if raw_tok.endswith("s") and len(raw_tok) > 4:
            raw_tok = raw_tok[:-1]
        tokens.append(raw_tok)
    return frozenset(tokens)


def parse_if_prompt_categories(prompt_text: str) -> Dict[str, str]:
    """Parses numbered Industry Funnel options (`1. Foo`, `2) Bar`, etc.) directly from the sheet prompt."""
    cats: Dict[str, str] = {}
    if not prompt_text:
        return cats
    for line in str(prompt_text).splitlines():
        cleaned = line.strip().strip("*`")
        m = re.match(r"^(\d{1,3})\s*[.):\-]\s*(.+?)\s*$", cleaned)
        if not m:
            continue
        num_str = m.group(1).strip()
        label = re.split(r"\s*(?:\(|:|—|–|-)(?:\s+|$)", m.group(2).strip(), maxsplit=1)[0].strip(" .*`\"':-–—")
        if label and num_str not in cats:
            cats[num_str] = label
    return cats


def _match_label_in_live_map(
    label: str,
    live_name_map: Dict[str, Tuple[str, str]],
) -> Tuple[str, str]:
    clean = str(label or "").strip(" .*`\"':-–—")
    if not clean or not live_name_map:
        return ("", "")
    low = clean.lower()
    if low in live_name_map:
        return live_name_map[low]
    compact = _singular_compact(clean)
    if compact:
        for k, pair in live_name_map.items():
            if _singular_compact(k) == compact:
                return pair
    label_tokens = _normalized_tokens(clean)
    if label_tokens:
        for k, pair in live_name_map.items():
            if _normalized_tokens(k) == label_tokens:
                return pair
    if len(low) >= 6:
        for k, pair in live_name_map.items():
            if k.startswith(low) or low.startswith(k):
                return pair
    if len(label_tokens) >= 2:
        best_score = 0.0
        best_pair: Tuple[str, str] = ("", "")
        tied = False
        for k, pair in live_name_map.items():
            cand_tokens = _normalized_tokens(k)
            if not cand_tokens:
                continue
            if label_tokens.issubset(cand_tokens) or cand_tokens.issubset(label_tokens):
                union_len = len(label_tokens | cand_tokens)
                score = (len(label_tokens & cand_tokens) / union_len) if union_len else 0.0
                if score > best_score:
                    best_score = score
                    best_pair = pair
                    tied = False
                elif score == best_score and score > 0:
                    tied = True
        if best_score >= 0.60 and not tied:
            return best_pair
    return ("", "")


def extract_classification_number_or_terminal(val: Any) -> str:
    """Extract clean serial number or terminal status from single-line or multi-line LLM classification output."""
    s = str(val or "").strip()
    if not s:
        return ""
    terminal_upper = {"MARKED_IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED_FOR_LATER"}
    if s.upper() in terminal_upper:
        return s.upper()
    m_lead = re.match(r"^(\d{1,3})(?:[.:)\s]|$)", s)
    if m_lead and "\n" not in s:
        return m_lead.group(1)
    lines = [ln.strip(" \t*`\"'.") for ln in s.splitlines() if ln.strip()]
    for ln in reversed(lines):
        if ln.upper() in terminal_upper:
            return ln.upper()
        if re.fullmatch(r"\d{1,3}", ln):
            return ln
        m_tail = re.search(
            r"(?:final answer|answer|output|serial number|category|industry|feed|classification)\s*(?:is|:|=)?\s*[*`\"']*(\d{1,3}|MARKED_IRRELEVANT|ESCALATED)[*`\"']*\.?$",
            ln,
            re.IGNORECASE,
        )
        if m_tail:
            tok = m_tail.group(1)
            return tok.upper() if not tok.isdigit() else tok
    if m_lead:
        return m_lead.group(1)
    trail_nums = re.findall(r"(?:^|[\s(*\"'])(\d{1,3}|MARKED_IRRELEVANT|ESCALATED)[*\"')]*\.?\s*$", s)
    if trail_nums:
        tok = trail_nums[-1]
        return tok.upper() if not tok.isdigit() else tok
    return ""


def resolve_industry_funnel_from_config(
    val: Any,
    config_funnel_prompt: Optional[Dict[str, Any]] = None,
    if_pred_prompt: str = "",
) -> Tuple[str, str]:
    """Resolves LLM IF output strictly using Config Sheet's live funnels (zero hardcoded defaults)."""
    if val is None:
        return ("", "")
    s = str(val).strip()
    if not s:
        return ("", "")

    cfg = config_funnel_prompt if isinstance(config_funnel_prompt, dict) else {}
    raw_name_map = cfg.get("FunnelNamePromptMap") or {}
    raw_id_map = cfg.get("FunnelIdPromptMap") or {}
    raw_num_map = cfg.get("FunnelNumPromptMap") or {}

    has_live_config = bool(raw_name_map or raw_id_map or raw_num_map)
    if not has_live_config:
        return resolve_industry_funnel(s)

    live_name_map: Dict[str, Tuple[str, str]] = {}
    live_id_map: Dict[str, Tuple[str, str]] = {}
    live_num_map: Dict[str, Tuple[str, str]] = {}

    for k, row in raw_name_map.items():
        if isinstance(row, (list, tuple)) and len(row) >= 2:
            if len(row) >= 3 and str(row[2]).strip() and str(row[2]).strip().lower() != "live":
                continue
            name, fid = str(row[0]).strip(), str(row[1]).strip()
            if name and fid:
                live_name_map[name.lower()] = (name, fid)
                live_id_map[fid] = (name, fid)
                if len(row) > 7 and str(row[7]).strip():
                    live_num_map.setdefault(str(row[7]).strip(), (name, fid))
        elif k and isinstance(row, str):
            live_name_map[str(k).strip().lower()] = (str(k).strip(), row.strip())

    for fid, row in raw_id_map.items():
        if isinstance(row, (list, tuple)) and len(row) >= 2:
            if len(row) >= 3 and str(row[2]).strip() and str(row[2]).strip().lower() != "live":
                continue
            name, rfid = str(row[0]).strip(), str(row[1]).strip() or str(fid).strip()
            if name and rfid:
                live_id_map.setdefault(rfid, (name, rfid))
                live_name_map.setdefault(name.lower(), (name, rfid))
                if len(row) > 7 and str(row[7]).strip():
                    live_num_map.setdefault(str(row[7]).strip(), (name, rfid))

    for num_k, row in raw_num_map.items():
        if isinstance(row, (list, tuple)) and len(row) >= 2:
            if len(row) >= 3 and str(row[2]).strip() and str(row[2]).strip().lower() != "live":
                continue
            name, fid = str(row[0]).strip(), str(row[1]).strip()
            if name and fid:
                live_num_map[str(num_k).strip()] = (name, fid)
                live_name_map.setdefault(name.lower(), (name, fid))
                live_id_map.setdefault(fid, (name, fid))

    prompt_cats = parse_if_prompt_categories(if_pred_prompt)
    terminal_upper = {"MARKED_IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED_FOR_LATER"}

    if s.upper() in terminal_upper:
        return ("", "")

    m = re.match(r"^(\d{1,3})(?:[.:)\s]|$)", s) if "\n" not in s else None
    if m:
        num_prefix = m.group(1)
        if num_prefix in live_num_map:
            return live_num_map[num_prefix]
        prompt_label = prompt_cats.get(num_prefix, "")
        if prompt_label:
            if prompt_label.upper() in terminal_upper:
                return ("", "")
            matched = _match_label_in_live_map(prompt_label, live_name_map)
            if matched[0] and matched[1]:
                return matched
        remainder = s[m.end():].strip(" .:-)")
        if remainder:
            if remainder.upper() in terminal_upper:
                return ("", "")
            return _match_label_in_live_map(remainder, live_name_map)
        return ("", "")

    if s in live_id_map:
        return live_id_map[s]

    direct = _match_label_in_live_map(s, live_name_map)
    if direct[0] and direct[1]:
        return direct

    s_low = s.lower()
    for num_str, cat_label in prompt_cats.items():
        if cat_label.lower() == s_low or _singular_compact(cat_label) == _singular_compact(s_low):
            if num_str in live_num_map:
                return live_num_map[num_str]
            matched = _match_label_in_live_map(cat_label, live_name_map)
            if matched[0] and matched[1]:
                return matched

    extracted = extract_classification_number_or_terminal(s)
    if extracted and extracted != s:
        if extracted.upper() in terminal_upper:
            return ("", "")
        if extracted in live_num_map:
            return live_num_map[extracted]
        prompt_label = prompt_cats.get(extracted, "")
        if prompt_label:
            if prompt_label.upper() in terminal_upper:
                return ("", "")
            matched = _match_label_in_live_map(prompt_label, live_name_map)
            if matched[0] and matched[1]:
                return matched

    return ("", "")


def resolve_industry_funnel(val: Any) -> Tuple[str, str]:
    """Resolves a funnel number, name, or ID strictly against the daily Config Sheet taxonomy cache."""
    if val is None:
        return ("", "")
    s = str(val).strip()
    if not s:
        return ("", "")
    _ensure_loaded()

    if s in NUMBER_TO_FUNNEL:
        return (NUMBER_TO_FUNNEL[s]["name"], NUMBER_TO_FUNNEL[s]["id"])
    m = re.match(r"^(\d{1,3})([.:\s]|$)", s)
    if m and m.group(1) in NUMBER_TO_FUNNEL:
        return (NUMBER_TO_FUNNEL[m.group(1)]["name"], NUMBER_TO_FUNNEL[m.group(1)]["id"])
    if s in ID_TO_FUNNEL:
        return (ID_TO_FUNNEL[s]["name"], ID_TO_FUNNEL[s]["id"])
    live_map = {k: (entry["name"], entry["id"]) for k, entry in NAME_TO_FUNNEL.items()}
    return _match_label_in_live_map(s, live_map)


def build_default_funnel_maps() -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Any]]:
    """Builds `(funnel_name_map, funnel_id_map, funnel_num_map)` dynamically from daily taxonomy cache."""
    _ensure_loaded()
    funnel_name_map: Dict[str, Any] = {"name": [], "id": []}
    funnel_id_map: Dict[str, Any] = {"name": [], "id": []}
    funnel_num_map: Dict[str, Any] = {"name": [], "id": []}

    for entry in ID_TO_FUNNEL.values():
        name = entry.get("name", "")
        fid = entry.get("id", "")
        pnum = entry.get("number", "")
        stub = [name, fid, "Live", entry.get("subtype", ""), "", "", "", pnum]
        if name and name not in funnel_name_map:
            funnel_name_map[name] = stub
            funnel_name_map["name"].append(name)
            funnel_name_map["id"].append(fid)
        if fid and fid not in funnel_id_map:
            funnel_id_map[fid] = stub
            funnel_id_map["name"].append(name)
            funnel_id_map["id"].append(fid)
        if pnum and pnum not in funnel_num_map:
            funnel_num_map[pnum] = stub
            funnel_num_map["name"].append(name)
            funnel_num_map["id"].append(fid)
    return (funnel_name_map, funnel_id_map, funnel_num_map)
