# Responsible design

- **Human decides.** Recommendations only. Never auto-dispatch, change billing/service, control valves. `auto_dispatch=false`. No verdicts of wrongdoing. `illegal_connection_review` is a review category only. `leak_repaired` says field-confirmed only after a crew result; before that "suspected loss, needs verification".
- **Honesty.** Never show high confidence on stale/missing/estimated/conflicting data. Stale/offline → per-DMA degraded + caps. Conflict surfaced. Fallback → manual review. `ground_truth_tag` quarantined for offline validation only. No invented readings; evidence-bound EN/BN. Staleness computed against replay clock `as_of`, never wall-clock.
- **Safe wording.** suspected loss · needs verification · unusual pattern. No "theft/proof/confirmed leak before field result".
- **Privacy.** Synthetic IDs only. PII scrubbed in logs. No raw citizen report bodies logged. No hard-coded secrets. No real customer data. No production SCADA/CIS.
- **Resilience.** Invalid ingest rejected + logged. One role down → fuse rest + surface gap. Fusion down → fallback ranker + review. DB issue → cached read-only. Never silently drop. Human review on low confidence.
- **Limits.** Synthetic data; tiny real baseline + labelled generated; not hydraulic-grade; NRW bands uncertain; no real-time. See DATA_NOTE.
