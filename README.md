# Process Automations

> **Multi-branch automation platform housing independent production engines tailored to distinct operational workflows.**

---

## Branch & Engine Overview

This repository organizes separate automation systems into dedicated branches so each operational workflow evolves independently without cross-engine coupling:

| Engine | Branch | Role & Operational Scope |
| :--- | :--- | :--- |
| **FWD Engine** | `FWD-Engine` | High-throughput, multi-worker discovery, content extraction, AI-assisted classification & enrichment, and automated operational reporting across distributed nodes. |
| **OR Engine** | `OR-Engine` | Continuous standalone processing, enrichment, verification, and workload routing engine operating on its own dedicated schedule and state store. |
| **Projects Engine** | *TBD* | Planned workflow automation engine for dedicated project-oriented operational pipelines. |

---

## How the Engines Work

### 1. FWD Engine (`FWD-Engine` Branch)

The **FWD Engine** is built as a single unified, layered Python package (`fwd_engine/`) designed to run reliably on resource-constrained always-on hosts:

- **Supervisor / Worker Isolation (`fwd_engine/api/`, `fwd_engine/cli.py`)**:
  - Lightweight FastAPI supervisors manage lifecycle scheduling, health checks, crash recovery, and authenticated control/diagnostics APIs while keeping memory footprint minimal.
  - Heavy processing runs in isolated single-instance worker processes guarded by OS-level file locks (`fcntl.flock`), ensuring clean restarts and preventing duplicate execution.
- **Staged Event-Driven Pipeline (`fwd_engine/pipeline/`)**:
  - Work flows continuously through asynchronous decoupled stages with bounded backpressure queues:
    1. **Acquisition & Multi-Tier Extraction (`fwd_engine/scraping/`)**: Combines fast pre-filtering, lightweight HTTP extraction, and bounded headless browser fallbacks with automatic pool recycling and memory guards.
    2. **AI Classification & Multi-Stage Verification (`fwd_engine/ai/`)**: Executes structured description generation, hierarchical taxonomy classification, and verification passes using sharded key rotation and multi-tier idle recovery passes for transient failures.
    3. **Enrichment, Routing & Publishing (`fwd_engine/enrichment/`)**: Consolidates local indexed lookups, multi-tier attribute extraction, quality verification, and capacity-aware workload routing.
    4. **Reporting & Daily Lifecycle (`fwd_engine/reporting/`)**: Maintains atomic local state in SQLite WAL storage, synchronizes batched updates with circuit-breaker protection, captures structured daily operational snapshots, and rolls over cleanly at midnight boundaries.
- **Distributed Multi-Node Coordination (`fwd_engine/ingestion/`)**:
  - Coordinates sequential work reservation and cross-node deduplication across peer hosts using fail-closed turn locks and background preparation relays, with automatic self-healing when any node restarts or falls behind.
- **Configuration & Operational Separation**:
  - All runtime credentials, model selections, endpoints, and operational definitions are externalized from application code into environment configuration and daily-synced local runtime caches so workflow adjustments require zero code changes.

### 2. OR Engine (`OR-Engine` Branch)

The **OR Engine** operates on the dedicated `OR-Engine` branch with its own autonomous loop tailored to continuous processing queues:

- Runs independently from the FWD Engine fleet while maintaining strict deduplication boundaries so items are never double-processed across engines.
- Shares core reliability patterns — staged asynchronous execution, rate-limit-aware key rotation, capacity-capped queue routing, and live status/metrics reporting — tuned for its dedicated operational workflow.

### 3. Projects Engine (*Branch TBD*)

Reserved for upcoming project-scoped process automation pipelines following the same layered architecture, runtime isolation, and configuration-driven design principles.

---

## High-Level Module Architecture (`FWD-Engine` Branch)

```text
fwd_engine/
├── cli.py          # Unified CLI entrypoint (supervisor, worker, background prep, migration)
├── core/           # Paths, settings, strict env config, SQLite WAL state, key rotation & hygiene
├── api/            # Authenticated FastAPI supervisor, diagnostics, analysis & coordination endpoints
├── scraping/       # Multi-tier content extraction, cleaning & classification
├── ai/             # LLM client wrappers, daily config/prompt caching, recovery scheduler & usage trackers
├── ingestion/      # Quota allocation, validation, cross-node deduplication & distributed relay orchestration
├── enrichment/     # Attribute extraction, quality verification, workload routing & downstream handoffs
├── reporting/      # Batched synchronization, circuit breakers, midnight lifecycle & telemetry snapshots
└── pipeline/       # Main staged asynchronous pipeline orchestrator
```

---

## Core Engineering Guarantees

- **Fail-Closed Coordination**: Unreachable peers, missing configuration, or incomplete prerequisite stages halt safely and retry autonomously rather than risking duplication or data loss.
- **Crash-Resilient State**: Persisted SQLite WAL storage and idempotent disk markers allow mid-run restarts to resume cleanly without losing completed work.
- **Authenticated Observability**: Every operational, diagnostic, and analytics endpoint enforces token authentication and redacts all sensitive credentials.
