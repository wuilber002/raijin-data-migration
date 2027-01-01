# Express production task — baseline afd0e6a4

- [x] 44–48: split checkpoint costs, continuous samples, monotone capture, empty files, slot retention.
- [x] 49–52: operational publication on the consolidator, event refresh, independent history health, admission metrics.
- [ ] 53–56: shared accounting, adaptive file concurrency, fair multipart service, simulation.

Rollout: no live cloud writes during validation. Keep the global expiry veto,
immutable grants and durable recovery evidence. Verify progress and expiry
headroom on a post-update bundle before increasing the concurrency ceiling.
