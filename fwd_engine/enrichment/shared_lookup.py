"""Shared CDP/CPT normalization & lookup utilities (single source of truth).

Consolidates previously duplicated helpers across `cpt_extractor.py` and `cdp_integration.py`
(calling-code inference, E.164 phone normalization, Next.js logo URL unwrapping,
image magic-byte validation, and social-media URL classification).
"""

from __future__ import annotations

import re
from typing import Dict, List
from urllib.parse import parse_qs, unquote, urljoin, urlparse

_COUNTRY_CALLING_CODES = (
    ("india", "91"),
    ("united states", "1"), ("usa", "1"), ("u.s.a", "1"), ("canada", "1"),
    ("california", "1"), ("new york", "1"), ("texas", "1"), ("florida", "1"),
    ("united kingdom", "44"), ("england", "44"), ("scotland", "44"), ("uk", "44"),
    ("australia", "61"), ("new south wales", "61"), ("victoria", "61"),
    ("singapore", "65"),
    ("united arab emirates", "971"), ("dubai", "971"), ("abu dhabi", "971"),
    ("germany", "49"),
    ("france", "33"),
    ("netherlands", "31"),
    ("switzerland", "41"),
    ("sweden", "46"),
    ("spain", "34"),
    ("italy", "39"),
    ("japan", "81"),
    ("china", "86"),
    ("south korea", "82"),
    ("brazil", "55"),
    ("mexico", "52"),
    ("israel", "972"),
    ("indonesia", "62"),
    ("malaysia", "60"),
    ("philippines", "63"),
    ("thailand", "66"),
    ("vietnam", "84"),
    ("nigeria", "234"),
    ("south africa", "27"),
    ("kenya", "254"),
    ("new zealand", "64"),
    ("ireland", "353"),
    ("poland", "48"),
)

_TLD_CALLING_CODES: Dict[str, str] = {
    ".in": "91",
    ".co.uk": "44", ".uk": "44",
    ".au": "61", ".com.au": "61",
    ".sg": "65", ".com.sg": "65",
    ".ae": "971",
    ".de": "49",
    ".fr": "33",
    ".nl": "31",
    ".ch": "41",
    ".se": "46",
    ".es": "34",
    ".it": "39",
    ".jp": "81",
    ".cn": "86",
    ".kr": "82",
    ".br": "55",
    ".mx": "52",
    ".ca": "1",
    ".us": "1",
    ".il": "972",
    ".id": "62",
    ".my": "60",
    ".ph": "63",
    ".th": "66",
    ".vn": "84",
    ".nz": "64",
    ".ie": "353",
    ".pl": "48",
    ".za": "27",
}

_EMPTY_PHONE_MARKERS = frozenset({"null", "none", "n/a", "na", "-", "not found", "mismatch"})


def infer_calling_code(domain: str = "", address: str = "") -> str:
    addr_low = str(address or "").lower()
    for kw, cc in _COUNTRY_CALLING_CODES:
        if re.search(rf"\b{re.escape(kw)}\b", addr_low):
            return cc
    dom_low = str(domain or "").strip().lower()
    for tld in sorted(_TLD_CALLING_CODES, key=len, reverse=True):
        if dom_low.endswith(tld):
            return _TLD_CALLING_CODES[tld]
    return ""


def normalize_phone_e164(raw_phone: str, domain: str = "", address: str = "") -> str:
    """Normalize phone number(s) into compact E.164 (`+919811618476`, max 2 comma-separated)."""
    raw = str(raw_phone or "").strip().lstrip("'")
    if not raw or raw.lower() in _EMPTY_PHONE_MARKERS:
        return ""

    inferred_cc = infer_calling_code(domain, address)
    cleaned_list: List[str] = []
    seen = set()

    for part in re.split(r"[,;/|\n]+", raw):
        token = part.strip()
        if not token:
            continue
        had_plus = token.startswith("+") or token.startswith("00")
        if token.startswith("00"):
            token = "+" + token[2:]
        digits = re.sub(r"\D", "", token)
        if not (7 <= len(digits) <= 15):
            continue

        if had_plus:
            if digits.startswith("910") and len(digits) == 13:
                digits = "91" + digits[3:]
            formatted = f"+{digits}"
        else:
            if len(digits) == 11 and digits.startswith("0"):
                sub = digits[1:]
                cc = inferred_cc or ("91" if sub[0] in "6789" else "1")
                formatted = f"+{cc}{sub}"
            elif len(digits) == 10:
                if inferred_cc:
                    formatted = f"+{inferred_cc}{digits}"
                elif digits[0] in "6789":
                    formatted = f"+91{digits}"
                else:
                    formatted = f"+1{digits}"
            elif len(digits) == 12 and digits.startswith("91"):
                formatted = f"+{digits}"
            elif len(digits) == 11 and digits.startswith("1"):
                formatted = f"+{digits}"
            elif inferred_cc and digits.startswith(inferred_cc) and 9 <= len(digits) <= 15:
                formatted = f"+{digits}"
            elif inferred_cc and 8 <= len(digits) <= 10:
                formatted = f"+{inferred_cc}{digits}"
            else:
                formatted = f"+{digits}"

        if 9 <= len(formatted) <= 16 and formatted not in seen:
            seen.add(formatted)
            cleaned_list.append(formatted)

    return ", ".join(cleaned_list[:2])


def normalize_logo_url(raw_url: str, domain: str = "") -> str:
    """Resolve relative logo URLs and unwrap Next.js `/_next/image?url=...` proxies."""
    u = str(raw_url or "").strip().strip("'\"")
    if not u:
        return ""
    low = u.lower()
    if low.startswith(("data:", "blob:", "javascript:")) or "static.licdn.com" in low:
        return ""

    if "/_next/image" in low:
        try:
            parsed_proxy = urlparse(u)
            qs = parse_qs(parsed_proxy.query)
            inner = unquote((qs.get("url") or [""])[0]).strip()
            if inner:
                u = inner
                low = u.lower()
            else:
                return ""
        except Exception:
            return ""

    if low.startswith(("data:", "blob:", "javascript:")) or "static.licdn.com" in low:
        return ""

    if u.startswith("//"):
        u = f"https:{u}"
    elif not u.lower().startswith(("http://", "https://")):
        dom = re.sub(r"^https?://", "", str(domain or "").strip()).split("/")[0].strip()
        if not dom:
            return ""
        u = urljoin(f"https://{dom}/", u)

    parsed = urlparse(u)
    if parsed.scheme not in ("http", "https") or not parsed.netloc or "." not in parsed.netloc:
        return ""
    if "/_next/image" in parsed.path.lower() or "static.licdn.com" in parsed.netloc.lower():
        return ""
    return u


def looks_like_image_bytes(buf: bytes) -> bool:
    if not buf:
        return False
    b = buf.lstrip()[:64]
    low = b.lower()
    return (
        buf.startswith(b"\x89PNG\r\n\x1a\n")
        or buf.startswith(b"\xff\xd8\xff")
        or buf.startswith((b"GIF87a", b"GIF89a"))
        or (buf.startswith(b"RIFF") and b"WEBP" in buf[:16])
        or buf.startswith(b"\x00\x00\x01\x00")
        or low.startswith(b"<svg")
        or b"<svg" in low
    )


def split_social_media_links(social_media: str) -> Dict[str, str]:
    """Classify comma/pipe-separated social URLs into facebook, twitter, instagram, and blog."""
    out = {"facebook": "", "twitter": "", "instagram": "", "blog": ""}
    raw = str(social_media or "").strip()
    if not raw or raw.upper() in ("-", "NOT FOUND", "MISMATCH", "N/A"):
        return out
    tokens: List[str] = []
    for part in re.split(r"[\n,|]+", raw):
        s = part.strip()
        if not s:
            continue
        m_pref = re.match(r"^(?:facebook|fb|twitter|x|instagram|insta|blog|linkedin)\s*:\s*(.+)$", s, re.IGNORECASE)
        if m_pref:
            s = m_pref.group(1).strip()
        if s and s.upper() not in ("-", "NOT FOUND", "MISMATCH", "N/A"):
            tokens.append(s)

    for u in tokens:
        low = u.lower()
        if not low.startswith(("http://", "https://")):
            if "." in low and " " not in low:
                u = f"https://{u}"
                low = u.lower()
            else:
                continue
        host = (urlparse(low).netloc or "").lstrip("www.")
        if not host or "." not in host:
            continue
        if host == "linkedin.com" or host.endswith(".linkedin.com"):
            continue
        if host in ("facebook.com", "m.facebook.com", "fb.com") or host.endswith(".facebook.com"):
            if not out["facebook"]:
                out["facebook"] = u
        elif host in ("twitter.com", "mobile.twitter.com", "x.com") or host.endswith(".twitter.com"):
            if not out["twitter"]:
                out["twitter"] = u
        elif host in ("instagram.com", "instagr.am") or host.endswith(".instagram.com"):
            if not out["instagram"]:
                out["instagram"] = u
        else:
            if not out["blog"]:
                out["blog"] = u
    return out
