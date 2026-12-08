# Security and reliability

Use a private report to the repository maintainer for security-sensitive issues. Include the affected version, policy configuration, target, impact, and a minimal reproducer. Avoid including real credentials or customer data. A public security contact can be added when the repository has a published maintainer identity.

The framework depends on callers to supply monotonic clocks, correctly implemented timer and cancellation wakeups, and resource bounds appropriate for their workloads. Retry jitter is non-cryptographic. Hedging requires duplicate-safe operations and shared budgets when amplification matters. Cache entries can retain caller-owned memory through shared references. Scope keys to the security principal and resource identity when cached data is tenant-sensitive.
