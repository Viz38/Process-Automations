"""FWD Engine — Layered, production-hardened discovery, scraping, AI curation, and CDP platform.

Intentionally keeps package `__init__.py` lightweight (ZERO eager heavy imports) so `uvicorn`
supervisors and background subprocesses boot in <0.4s with minimal RAM footprint.
"""

__all__ = ["core", "api", "scraping", "ai", "ingestion", "enrichment", "reporting", "pipeline"]
