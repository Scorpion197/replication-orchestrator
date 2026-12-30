# Management or orchestration DB outage

## Symptoms

- `ControllerDegraded` or `ManagementUnavailable` fires.
- API calls return 503 or time out.

## Diagnose

- Call each replica directly: `GET http://<replica>/readyz`. Check `store` and `config` in the body.
- Call through the proxy: `GET http://<proxy>/readyz`.
- Check the orchestration database: `pg_isready`, connections, disk.
- Check replication independently: active slots, destination freshness. Workers do not need controllers.

## Allowed

- Restore the database or the network path.
- Restart a failed replica. It gets a fresh incarnation.
- After recovery, resolve every mutation whose response was lost: repeat it with the same `Idempotency-Key`. The stored outcome is returned.

## Prohibited

- Writing to the catalog by hand.
- Restarting workers to "help" the control plane.
- Re-sending a mutation with a new key before the old outcome is known.

## Verify

- `/readyz` is 200 on the expected replicas.
- Each ambiguous request returns its stored outcome.
- `GET /v1/outbox` drains.
