"""
common/public_suffix.py

Shared registrable root-domain & global multi-tenant hosting suffix resolver.
Used by BOTH `common/domain_creator.py` (VD vs parent_domain_exists check) and
`common/cpt_extractor.py` (_domains_root_match cross-tenant collision guard).

Resolution layers (100% offline during lookups):
  1. Editable Google Sheet dictionary (`MULTI_TENANT_SUFFIXES_SHEET_ID` /
     `MULTI_TENANT_SUFFIXES_GID`, refreshed explicitly via
     `refresh_multi_tenant_suffixes_from_sheet()`), falling back offline to
     `common/multi_tenant_suffixes.txt`, always merged with optional `.env`
     `EXTRA_MULTI_TENANT_SUFFIXES`.
  2. Bundled Mozilla Public Suffix List via `tld.get_fld()` (10,153 ICANN +
     PRIVATE multi-tenant rules in `tld 0.13.2`).
  3. Deterministic ccTLD / 3-level regex / 2-label fallback for non-ICANN TLDs
     (such as `.vdtrxn`).
"""

from __future__ import annotations

import logging
import os
import re
import threading
import time
from pathlib import Path
from typing import Any, FrozenSet, Optional, Set
from urllib.parse import urlparse

logger = logging.getLogger("PublicSuffix")

_FALLBACK_FILE = Path(__file__).with_name("multi_tenant_suffixes.txt")
_DEFAULT_SHEET_TTL_SEC = 1800.0  # 30 minutes

MULTI_PART_SLDS: Set[str] = {
    "co", "com", "org", "net", "edu", "gov", "gouv", "gob", "ac", "mil", "res", "nic",
    "or", "ne", "ad", "ed", "go", "gr", "lg", "in", "me", "ltd", "plc", "asn", "id",
    "ind", "firm", "gen", "web", "sch", "biz", "info", "nom", "pro", "rec", "adv",
    "agr", "arq", "art", "eng", "eti", "far", "flog", "fm", "fot", "fst", "g12",
    "imb", "inf", "jor", "jus", "lel", "mat", "med", "mus", "not", "ntr", "odo",
    "ppg", "psc", "psi", "qsl", "srv", "tec", "tmp", "trd", "tur", "tv", "vet",
    "zlg", "govt", "av", "bel", "pp", "kiev", "kyiv", "msk", "spb",
}

THREE_LEVEL_PUBLIC_SUFFIX_REGEX = re.compile(
    r"^(?:[a-z0-9-]+\.sch\.uk|k12\.[a-z]{2}\.us|lib\.[a-z]{2}\.us|"
    r"(?:vic|nsw|qld|wa|sa|tas|act|nt)\.(?:edu|gov)\.au|"
    r"(?:sp|rj|mg|rs|pr|sc|ba|pe|ce|go|df|pa|mt|ms|es|am|pi|rn|pb|se|al|ma)\.gov\.br)$"
)

_LOCK = threading.RLock()
_FILE_SUFFIXES: Optional[FrozenSet[str]] = None
_SHEET_SUFFIXES: Optional[FrozenSet[str]] = None
_SHEET_LOADED_AT: float = 0.0

try:
    from tld import get_fld as _tld_get_fld
except ImportError:  # pragma: no cover
    _tld_get_fld = None


def _normalize_host(raw: Any) -> str:
    """Normalize a URL or hostname to lowercase host without scheme, path, port, or leading www./m."""
    if not raw:
        return ""
    s = str(raw).strip(" ,;\t\r\n").lower()
    if not s or s in ("null", "none", "n/a", "na", "-"):
        return ""
    if "://" not in s and "/" in s:
        s = s.split("/", 1)[0]
    if "://" in s:
        try:
            host = urlparse(s).netloc
        except Exception:
            host = re.sub(r"^[a-z]+://", "", s, flags=re.IGNORECASE)
    else:
        host = s
    host = host.split("@")[-1].split("/")[0].split("?")[0].split("#")[0].split(":")[0]
    host = host.strip(" ,;\t\r\n").rstrip(".")
    for prefix in ("www.", "m."):
        if host.startswith(prefix):
            host = host[len(prefix):]
    return host


def _normalize_suffix_token(raw: Any) -> str:
    tok = _normalize_host(raw)
    if tok.startswith("*."):
        tok = tok[2:]
    if not tok or "." not in tok or " " in tok:
        return ""
    return tok


def _load_file_suffixes() -> FrozenSet[str]:
    global _FILE_SUFFIXES
    with _LOCK:
        if _FILE_SUFFIXES is not None:
            return _FILE_SUFFIXES
        loaded: Set[str] = set()
        if _FALLBACK_FILE.exists():
            try:
                for line in _FALLBACK_FILE.read_text(encoding="utf-8").splitlines():
                    cleaned = line.split("#", 1)[0].strip()
                    tok = _normalize_suffix_token(cleaned)
                    if tok:
                        loaded.add(tok)
            except Exception as err:
                logger.warning(f"Failed reading fallback multi-tenant suffixes file {_FALLBACK_FILE}: {err}")
        _FILE_SUFFIXES = frozenset(loaded)
        return _FILE_SUFFIXES


def _load_env_extra_suffixes() -> FrozenSet[str]:
    raw = os.getenv("EXTRA_MULTI_TENANT_SUFFIXES", "").strip()
    if not raw:
        return frozenset()
    out: Set[str] = set()
    for part in raw.split(","):
        tok = _normalize_suffix_token(part)
        if tok:
            out.add(tok)
    return frozenset(out)


def get_multi_tenant_suffixes() -> FrozenSet[str]:
    """Return active multi-tenant suffix overrides (Sheet cache or offline file) + `.env` extras."""
    with _LOCK:
        base = _SHEET_SUFFIXES if _SHEET_SUFFIXES else _load_file_suffixes()
    extras = _load_env_extra_suffixes()
    return base | extras if extras else base


def reset_multi_tenant_suffix_cache() -> None:
    """Clear in-memory suffix caches (useful for tests or forcing reload)."""
    global _FILE_SUFFIXES, _SHEET_SUFFIXES, _SHEET_LOADED_AT
    with _LOCK:
        _FILE_SUFFIXES = None
        _SHEET_SUFFIXES = None
        _SHEET_LOADED_AT = 0.0


def refresh_multi_tenant_suffixes_from_sheet(
    gc: Any,
    sheet_id: str = "",
    gid: Optional[int] = None,
    *,
    force: bool = True,
    ttl_sec: float = _DEFAULT_SHEET_TTL_SEC,
) -> FrozenSet[str]:
    """
    Refresh the editable Global Multi Tenant Builders dictionary from Google Sheets.
    Reads Column B (`URL`), falling back silently to the cached/offline list on errors.
    """
    global _SHEET_SUFFIXES, _SHEET_LOADED_AT
    target_sid = (sheet_id or os.getenv("MULTI_TENANT_SUFFIXES_SHEET_ID", "")).strip()
    if gid is None:
        raw_gid = os.getenv("MULTI_TENANT_SUFFIXES_GID", "0").strip()
        target_gid = int(raw_gid) if raw_gid.isdigit() else 0
    else:
        target_gid = int(gid)

    if not target_sid or gc is None:
        return get_multi_tenant_suffixes()

    now = time.monotonic()
    with _LOCK:
        if not force and _SHEET_SUFFIXES and (now - _SHEET_LOADED_AT) < ttl_sec:
            return get_multi_tenant_suffixes()

    try:
        sh = gc.open_by_key(target_sid)
        worksheets = sh.worksheets()
        ws = next((w for w in worksheets if getattr(w, "id", None) == target_gid), None)
        if ws is None:
            ws = worksheets[0] if worksheets else None
        if ws is None:
            return get_multi_tenant_suffixes()

        rows = ws.get_all_values()
        parsed: Set[str] = set()
        for idx, row in enumerate(rows):
            if not row:
                continue
            raw_url = row[1] if len(row) > 1 else row[0]
            if idx == 0 and str(raw_url or "").strip().lower() in ("url", "domain", "suffix", "host"):
                continue
            tok = _normalize_suffix_token(raw_url)
            if tok:
                parsed.add(tok)

        if parsed:
            with _LOCK:
                _SHEET_SUFFIXES = frozenset(parsed)
                _SHEET_LOADED_AT = time.monotonic()
            logger.info(f"Loaded {len(parsed)} multi-tenant builder suffixes from sheet {target_sid} (gid={target_gid}).")
    except Exception as err:
        logger.warning(f"Failed refreshing multi-tenant suffixes from sheet {target_sid} (using cached/fallback list): {err}")

    return get_multi_tenant_suffixes()


def match_multi_tenant_suffix(raw: Any) -> str:
    """Return the longest matching multi-tenant hosting suffix for `raw`, or '' if none matches."""
    host = _normalize_host(raw)
    if not host or "." not in host:
        return ""
    overrides = get_multi_tenant_suffixes()
    parts = [p for p in host.split(".") if p]
    # Try longest suffix first (e.g. my.canva.site before canva.site)
    for start in range(0, len(parts) - 1):
        cand = ".".join(parts[start:])
        if cand in overrides:
            return cand
    return ""


def get_registrable_root_domain(raw: Any) -> str:
    """
    Extract normalized registrable root domain preserving global multi-tenant builder
    and public-suffix tenant boundaries:
      1. Curated / Sheet / `.env` multi-tenant overrides (longest match)
      2. Bundled Mozilla Public Suffix List (`tld.get_fld()`, ICANN + PRIVATE)
      3. Deterministic ccTLD / 3-level regex / 2-label fallback (e.g. `.vdtrxn`)
    """
    host = _normalize_host(raw)
    if not host or "." not in host:
        return ""
    parts = [p for p in host.split(".") if p]
    if len(parts) <= 2:
        return ".".join(parts)

    # Layer 1: Multi-tenant overrides (Sheet / offline file / .env)
    matched_suffix = match_multi_tenant_suffix(host)
    if matched_suffix:
        suf_labels = matched_suffix.split(".")
        if len(parts) <= len(suf_labels):
            return matched_suffix
        return ".".join(parts[-(len(suf_labels) + 1) :])

    # Layer 2: Bundled Mozilla PSL (ICANN + PRIVATE sections)
    if _tld_get_fld is not None:
        try:
            fld = _tld_get_fld(f"https://{host}", fix_protocol=True, fail_silently=True)
            if fld:
                return fld.lower().rstrip(".")
        except Exception:
            pass

    # Layer 3: Deterministic fallback for non-ICANN TLDs (e.g. .vdtrxn) & ccTLDs
    last2 = f"{parts[-2]}.{parts[-1]}"
    last3 = f"{parts[-3]}.{last2}"
    if THREE_LEVEL_PUBLIC_SUFFIX_REGEX.match(last3):
        return ".".join(parts[-4:]) if len(parts) >= 4 else ".".join(parts)

    tld = parts[-1]
    sld = parts[-2]
    if len(tld) == 2 and sld in MULTI_PART_SLDS:
        return ".".join(parts[-3:])

    return last2


def domains_share_registrable_root(domain_a: Any, domain_b: Any) -> bool:
    """Strict equality check on registrable root domains (returns False if either is blank/invalid)."""
    ra = get_registrable_root_domain(domain_a)
    rb = get_registrable_root_domain(domain_b)
    return bool(ra and rb and ra == rb)
