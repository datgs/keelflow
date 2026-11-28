# Decisions

Decision records preserve lasting product, architecture, data ownership,
security, compatibility, and validation choices that future work must inherit.

Use `docs/templates/decision.md`. Task-local implementation choices remain in
the active execution plan and do not require a separate decision.

An installed consumer begins with no fabricated decisions. Add local decision
documents here as real choices are accepted, then index them in this file.

- [0001 Kernel: Chancy](0001-kernel-chancy.md)
- [0002 Publish-time fan-out: event subscribers become real jobs](0002-publish-time-fanout.md)
- [0003 Framework-owned relay and application outbox contract](0003-framework-owned-relay.md)
- [0004 Cross-database protection key: validation hook, shell runs, stall semantics](0004-cross-db-protection-key.md)
