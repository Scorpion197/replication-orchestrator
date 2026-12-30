# Runbooks

Monitoring signals show where to look. They never prove a state. Every runbook ends at durable state (the catalog, ETL state, the source) and at the M5 procedures.

| Alert | Runbook |
| --- | --- |
| WalDistanceIncreasing, SourceDiskCritical | [source-wal-growth.md](source-wal-growth.md) |
| (no alert; table not ready) | [initial-sync-stalled.md](initial-sync-stalled.md) |
| WorkerObservationStale | [worker-unknown.md](worker-unknown.md) |
| ControllerDegraded, ManagementUnavailable | [management-db-outage.md](management-db-outage.md) |
| HandoverBlocked | [handover-blocked.md](handover-blocked.md) |
| ReconciliationStalled, WorkerCapacityPressure, SourceQuotaPressure | [queue-capacity-saturation.md](queue-capacity-saturation.md) |
| ReplicationErrors | [destination-source-outage.md](destination-source-outage.md) |
| TelemetryMissing | [telemetry-outage.md](telemetry-outage.md) |

Rules for every runbook:

- Read fresh values only. A value older than its group's `ro_collector_snapshot_age_seconds` limit is unknown.
- Change state only through the management API.
- Never drop a slot, reset a checkpoint or delete ETL state to clear an alert.
