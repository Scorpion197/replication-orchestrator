# Telemetry outage

## Symptoms

- `TelemetryMissing` fires: a target is down, or `ro_collector_up == 0`.
- Dashboards show "unknown" panels.

## Diagnose

- Treat affected health as unknown, not as healthy and not as failed.
- Check the API directly: `GET /readyz` on each replica, `GET /v1/pipelines`, `GET /v1/workers`.
- Check the collector log: the `class` of `ro_collector_errors_total` (timeout, unavailable, permission, lineage).
- Check source slots directly with `scripts/slots.sh` if needed.

## Allowed

- Restart Prometheus, Grafana or the collector.
- Fix the collector's read-only credentials.

## Prohibited

- Any lifecycle action because a metric is missing.
- Giving the collector write privileges.

## Verify

- `ro_collector_up == 1` and `ro_collector_snapshot_age_seconds` stays below the stale limit.
- Panels show values again. Missing intervals stay visible in history.
