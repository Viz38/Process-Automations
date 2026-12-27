"""Prompt substitution, centralized prompt-map parsing, and LLM classification output parsers."""

import re
from typing import Any, Dict, List, Optional, Tuple

from fwd_engine.ai.industry_funnel_map import (
    extract_classification_number_or_terminal,
)
from fwd_engine.core.local_cache import safe_str


def sanitize_summary_output(raw_output: str) -> str:
    """Clean model outputs, stripping reasoning tags, markdown fences, echoed prompts, and planning babble."""
    if not raw_output:
        return ""
    text = str(raw_output).strip()
    text = re.sub(r"<think>[\s\S]*?</think>", "", text, flags=re.IGNORECASE)
    text = re.sub(r"^```(?:json|markdown)?\s*", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\s*```$", "", text)
    if (text.startswith('"') and text.endswith('"')) or (text.startswith("'") and text.endswith("'")):
        text = text[1:-1].strip()
    return text.strip()


def Utility_Replace_Response(addableData, basePrompt, replacableChar):
    """
    Substitutes addableData into basePrompt by replacing replacableChar.
    Supports:
      - Single string token (e.g., "[Domain_Extraction]")
      - Multi-token candidate iterables (e.g., ["[Domain_Extraction]", "YYYY", "[Extract_Summary]"])
      - Automatic context-aware fallback families:
          * Domain family: [replacableChar, "XXXX", "[Extract_Domain]", "[Domain]", "xxxx"]
          * Summary family: [replacableChar, "YYYY", "[Domain_Extraction]", "[Extract_Summary]", "yyyy"]
      - Graceful fallback: appends addableData if no replacement tokens were found in basePrompt.
    """
    if not basePrompt:
        return str(addableData or "")
    if addableData is None:
        addableData = ""
    addable_str = str(addableData)

    candidates = []
    if isinstance(replacableChar, (list, tuple, set)):
        candidates.extend([str(c) for c in replacableChar if c])
    elif replacableChar:
        candidates.append(str(replacableChar))

    # Automatic context-aware fallback token families
    domain_family = ("XXXX", "[Extract_Domain]", "[Domain]", "xxxx")
    summary_family = ("YYYY", "[Domain_Extraction]", "[Extract_Summary]", "yyyy")

    has_domain_hint = any(c in domain_family for c in candidates)
    has_summary_hint = any(c in summary_family for c in candidates)

    if has_domain_hint:
        for fb in domain_family:
            if fb not in candidates:
                candidates.append(fb)
    elif has_summary_hint:
        for fb in summary_family:
            if fb not in candidates:
                candidates.append(fb)

    replaced = False
    outputQuery = basePrompt
    for cand in candidates:
        if cand and cand in outputQuery:
            outputQuery = outputQuery.replace(cand, addable_str)
            replaced = True

    if not replaced:
        outputQuery = f"{basePrompt}\n\n{addable_str}"

    return outputQuery


def _if_name_variants(name: str) -> List[str]:
    """Return normalized Industry Funnel name aliases preserving Title Case and singular/plural variants."""
    s = str(name or "").strip()
    if not s:
        return []
    low = re.sub(r"\s+", " ", s.lower())
    variants = {s, low, s.title()}
    alias_pairs = (
        ("business service", "business services"),
        ("consumer service", "consumer services"),
        ("financial service", "financial services"),
    )
    for singular, plural in alias_pairs:
        if low == singular or low == plural:
            variants.update([singular, plural, singular.title(), plural.title()])
    return [v for v in variants if v]


def _parse_sr_prompts_rows(sr_rows: List[List[Any]]) -> Tuple[Dict[str, list], Dict[str, list]]:
    """Build (FeedNumFunnelMap, FeedNameFunnelMap) from 'SR - Prompts' worksheet rows."""
    num_map: Dict[str, list] = {}
    name_map: Dict[str, list] = {}
    for r in (sr_rows or [])[1:]:
        if len(r) < 3:
            continue
        ind_raw = str(r[0]).strip()
        ind_name = ind_raw.lower()
        sl_no = str(r[1]).strip()
        f_name = str(r[2]).strip()
        if not ind_raw and sl_no.lower() == "gemini prompt sd ld":
            continue
        if sl_no:
            if sl_no not in num_map:
                num_map[sl_no] = r
            if ind_name:
                num_map[f"{ind_name}::{sl_no}"] = r
                num_map[f"{ind_name}$${sl_no}"] = r
            for alias in _if_name_variants(ind_raw):
                num_map.setdefault(f"{alias}$${sl_no}", r)
        if f_name:
            name_map[f_name] = r
            name_map[f_name.lower()] = r
            if ind_name:
                name_map[f"{ind_name}$${f_name}"] = r
                name_map[f"{ind_name}$${f_name.lower()}"] = r
                name_map[f"{ind_name}::{f_name}"] = r
                name_map[f"{ind_name}::{f_name.lower()}"] = r
            for alias in _if_name_variants(ind_raw):
                name_map.setdefault(f"{alias}$${f_name}", r)
    return num_map, name_map


def _build_funnel_prompt_maps_from_centralised(prompts: dict) -> Tuple[Dict[str, list], Dict[str, list]]:
    """Build (FunnelIdPromptMap, FunnelNamePromptMap) from centralised prompts payload."""
    ind_prompt = prompts.get("industry_prompt", "") if isinstance(prompts, dict) else ""
    ind_ids = prompts.get("industry_funnel_ids", {}) if isinstance(prompts, dict) else {}
    ind_display = prompts.get("industry_display_names", {}) if isinstance(prompts, dict) else {}
    name_map: Dict[str, list] = {}
    id_map: Dict[str, list] = {}
    for ind_key, feed_prompt in (prompts.get("feed_prompts_by_industry", {}) if isinstance(prompts, dict) else {}).items():
        f_id = ind_ids.get(ind_key, "")
        display_name = ind_display.get(ind_key, "") or ind_key
        try:
            from fwd_engine.ai.industry_funnel_map import resolve_industry_funnel as _resolve_if_fn
            _res_name, _res_id = _resolve_if_fn(display_name)
            if not f_id and _res_id:
                f_id = _res_id
            if _res_name:
                display_name = _res_name
        except Exception:
            pass
        row_stub = [display_name, f_id, "Live", "", ind_prompt, feed_prompt, "", "", "", "", "", "", "", "", "", ""]
        for variant in _if_name_variants(display_name) + _if_name_variants(ind_key):
            if variant not in name_map:
                name_map[variant] = row_stub
        if f_id and f_id not in id_map:
            id_map[f_id] = row_stub
    return id_map, name_map


def classify_terminal_if_action(output_data_if: Any) -> str:
    """Normalizes Gemini/NIM IF terminal outputs (22 / MARKED_IRRELEVANT, 23 / ESCALATED)."""
    s = safe_str(output_data_if).strip()
    if not s:
        return ""
    up = s.upper()
    extracted = extract_classification_number_or_terminal(s).upper()
    if extracted == "MARKED_IRRELEVANT" or extracted == "22":
        return "MARKED_IRRELEVANT"
    if extracted == "ESCALATED" or extracted == "23":
        return "ESCALATED"
    if "MARKED_IRRELEVANT" in up or (re.match(r"^22(?:[.:)\s-]|$)", up) and "\n" not in up):
        return "MARKED_IRRELEVANT"
    if "ESCALATED" in up or (re.match(r"^23(?:[.:)\s-]|$)", up) and "\n" not in up):
        return "ESCALATED"
    return ""


def _lookup_feed_mapping_row(
    if_name: str,
    feed_output: str,
    feed_num_map: dict,
    feed_name_map: dict,
):
    """Looks up the SR - Prompts / Feed_Mapping_PF row by $$ or :: key, case-insensitive name, or digit regex."""
    if not feed_output:
        return None
    if_clean = str(if_name or "").strip()
    feed_clean = str(feed_output).strip()
    if_low = if_clean.lower()
    feed_low = feed_clean.lower()

    if if_clean:
        for sep in ("$$", "::"):
            key_exact = f"{if_clean}{sep}{feed_clean}"
            if key_exact in feed_name_map:
                return feed_name_map[key_exact]
            if key_exact in feed_num_map:
                return feed_num_map[key_exact]
            key_low = f"{if_low}{sep}{feed_low}"
            if key_low in feed_name_map:
                return feed_name_map[key_low]
            if key_low in feed_num_map:
                return feed_num_map[key_low]
            for mapping in (feed_name_map, feed_num_map):
                for k, row in mapping.items():
                    if str(k).strip().lower() == key_low:
                        return row

        extracted_num = extract_classification_number_or_terminal(feed_clean)
        digit_candidates = []
        if extracted_num and extracted_num.isdigit():
            digit_candidates.append(extracted_num)
        all_digits = re.findall(r"\b(\d{1,3})\b", feed_clean)
        if all_digits:
            for d in (all_digits[-1], all_digits[0]):
                if d not in digit_candidates:
                    digit_candidates.append(d)
        for digit in digit_candidates:
            for sep in ("$$", "::"):
                for num_key in (f"{if_clean}{sep}{digit}", f"{if_low}{sep}{digit}"):
                    if num_key in feed_num_map:
                        return feed_num_map[num_key]
                    num_low = num_key.lower()
                    for k, row in feed_num_map.items():
                        if str(k).strip().lower() == num_low:
                            return row

    if feed_clean in feed_name_map:
        return feed_name_map[feed_clean]
    if feed_low in feed_name_map:
        return feed_name_map[feed_low]
    return None


def parse_feed_check_verdict(raw_text: Any) -> str:
    """
    Normalizes Feed Check LLM output into strictly 'Yes', 'No', or '' (retryable).
    Handles direct 'Yes'/'No', pipe-delimited 'Company | Yes | Reason',
    and '<domain> Yes'/'<domain> No' formats while rejecting truncated reasoning.
    """
    s = str(raw_text or "").strip()
    if not s:
        return ""
    s_clean = re.sub(r"^\*{1,2}|\*{1,2}$", "", s).strip()
    # 1. Direct leading Yes / No
    m_start = re.match(r"^(yes|no)\b", s_clean, flags=re.IGNORECASE)
    if m_start:
        return "Yes" if m_start.group(1).lower() == "yes" else "No"
    # 2. Pipe-delimited format: "<Company> | Yes | <Reason>" or "<Company> | No | <Reason>"
    if "|" in s_clean:
        parts = [p.strip().strip("*").strip() for p in s_clean.split("|")]
        for p in parts[1:3]:
            if p.lower() in ("yes", "no"):
                return "Yes" if p.lower() == "yes" else "No"
    # 3. Single-line "<domain> Yes" / "<domain> No"
    lines = [ln.strip().strip("*").strip() for ln in s_clean.splitlines() if ln.strip()]
    if len(lines) == 1:
        m_end = re.match(r"^[a-z0-9.-]+\.[a-z]{2,}\s+(yes|no)\.?$", lines[0], flags=re.IGNORECASE)
        if m_end:
            return "Yes" if m_end.group(1).lower() == "yes" else "No"
    # 4. Explicit final verdict line at end of multi-line output (e.g. "Final Output: Yes")
    if lines:
        m_last = re.match(r"^(?:final\s*(?:output|answer|verdict|decision)\s*[:\-]\s*)?(yes|no)\.?$", lines[-1], flags=re.IGNORECASE)
        if m_last:
            return "Yes" if m_last.group(1).lower() == "yes" else "No"
    return ""

