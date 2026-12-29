# 1. One writer goroutine instead of per-account locks

**Context.** A transfer touches two accounts. Per-account locks need a global lock order, and each transfer would still wait for its own fsync.

**Decision.** All writes go through one goroutine that commits them in batches.

**Consequences.** There are no deadlocks, the order is total, and the sequence number is gap-free, which makes the outbox simple. Validation is limited to one core. The fsync is far slower than validation, so the disk is the bottleneck, and batching addresses exactly that.
