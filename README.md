# DS Integration — Engineering Work Samples

> Six core features from the **POS → remote DS** automation: a daily Python ETL
> that pulls order data for **120 cafés**, enriches **~16,000 orders/day** against
> **2.6M+ reference records**, and pushes formatted sessions to the remote DS
> cloud — end to end in **under 10 minutes**.
>
> **Stack:** Python ETL · pandas vectorization · OAuth2/JWT cloud API · chunked bulk DB writes
> **Source:** `DS/` (`transformers/`, `services/`, `repositories/`, `models.py`)

---

## The six samples

Ranked as a blend of **business impact** and **technical sophistication**. Each file
has verbatim (trimmed) source, an explanation of how it works, and the value it delivers.

| # | Sample | One-line pitch | Primary value |
|---|--------|----------------|---------------|
| 1 | [In-Memory Reference Preload](./ds-01-in-memory-reference-preload.md) | Replaces per-order database lookups with a single up-front bulk load into memory — N+1 elimination across a dozen reference tables | **Performance at scale** |
| 2 | [7-Step Vectorized Enrichment Pipeline](./ds-02-enrichment-pipeline.md) | Translates raw POS orders into remote-DS shape through a 7-step vectorized transform — the core of the automation | **Core automation** |
| 3 | [Multi-Pass Fallback Cascades](./ds-03-multi-pass-fallback-cascades.md) | Progressive broader-match retries so messy real-world POS records (dead terminals, reopened orders) are never silently dropped | **Data completeness** |
| 4 | [Concurrency + Chunked Bulk Writes](./ds-04-concurrency-and-bulk-writes.md) | Parallel processing plus chunked bulk inserts to hold the full run under ten minutes | **Throughput** |
| 5 | [Resilient remote API + JWT Auto-Refresh](./ds-05-jwt-auto-refresh-api.md) | Centralizes OAuth2/JWT for every cloud call, refreshing expired tokens transparently | **Reliable integration** |
| 6 | [Run-Status Tracking, Validation & Self-Healing](./ds-06-run-status-validation.md) | Detects silent failures (missed schedule, API outage) and self-heals instead of failing quietly | **Reliability + observability** |

---

## Reading order

- **Skimming for breadth?** Read **1** (performance win) and **2** (the pipeline) — they define the system.
- **Evaluating depth?** Read **2 → 3 → 4** for the data-engineering core, then **5 → 6** for the integration and reliability layers.

*All code excerpts are verbatim from the project source, trimmed with `# ...` elisions for focus. File paths and line numbers are cited at the top of each sample.*
