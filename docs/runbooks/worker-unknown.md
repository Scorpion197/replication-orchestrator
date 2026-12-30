# Worker unknown

## Symptoms

- `WorkerObservationStale` fires.
- `GET /v1/workers/{id}` shows `unreachable`, `unknown` or `recovery_required`.

## Diagnose

- Check the accepted observation: age, incarnation and sequence in `GET /v1/workers/{id}`.
- Check the network path from each controller to the worker endpoint.
- Check the worker process on its host: is it running, and with which incarnation in its log?
- Check whether its pipelines still replicate: slot `active` on the source, destination freshness.

## Allowed

- Restore the network path or the process.
- If the process was replaced, prove the old one is gone, then use `POST /v1/workers/{id}/recover`.
- Move a pipeline only with an M5 handover (`POST /v1/pipelines/{id}/handover`), with the evidence it asks for.

## Prohibited

- Releasing reservations because the worker is silent.
- Starting the pipeline on another worker outside a handover.
- Treating a timeout or a missing metric as proof the process is dead.

## Verify

- The worker returns to `reachable` with the expected incarnation.
- Its pipelines report `observed_state` as expected, and data converges.
