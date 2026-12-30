# Handover blocked

## Symptoms

- `HandoverBlocked` fires.
- `GET /v1/handovers/{id}` shows a `blocker`, or one phase lasts too long.

## Diagnose

- Read the workflow: `GET /v1/handovers/{id}`. Note `phase`, `blocker` and the retirement record.
- Read the origin and target workers: `GET /v1/workers/{id}`.
- For a recovery handover, list the missing evidence in the response.
- Check the source slot: same name, active or not, and its distance.

## Allowed

- Restore the target or the origin path and let the workflow continue.
- Supply the missing evidence with `POST /v1/handovers/{id}/recovery-evidence`.
- Cancel with `POST /v1/handovers/{id}/cancel` while retirement cannot have escaped.
- Leave it blocked. Blocked is a safe state.

## Prohibited

- Resetting ETL state or dropping a slot to force progress.
- Starting the pipeline on the target outside the workflow.
- Clearing a blocker by editing the catalog.

## Verify

- The phase reaches `completed` or `cancelled`.
- `GET /v1/pipelines/{id}/assignments` shows one cutover.
- The logical verifier passes after the move.
