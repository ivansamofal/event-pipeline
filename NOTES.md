# Implementation Notes

## Decisions

**Single service for consumer + API.** The consumer runs as a background `asyncio.Task` inside the FastAPI process. This keeps deployment simple (one container, one port) at the cost of coupling. In production I'd separate them so each can scale and fail independently.

**Deduplication via `ON CONFLICT DO NOTHING` on `event_id`.** The DB unique constraint is the single source of truth. This gives idempotent writes without any in-memory state — safe across restarts and horizontal replicas.

**Checkpoint = max timepoint seen per batch.** After every 10 events we commit both the events and the new checkpoint in a single transaction. On restart we reconnect with `?from_timepoint=<checkpoint>`. Worst case: re-process the last partial batch; duplicates are silently dropped by the unique constraint.

**Out-of-order events.** They're stored as-is with their original `timepoint`. The checkpoint tracks only the high-water mark of *normal* events, so out-of-order events with old timepoints don't regress the checkpoint.

**NDJSON streaming over SSE.** Simpler to produce and consume with `httpx` async streaming. The consumer reconnects automatically on any network error.

## Trade-offs accepted

- The mock stream generates *new* events on reconnect rather than replaying from storage. A real stream (Kafka, Kinesis) would replay deterministically.
- The checkpoint granularity (batch of 10) means up to 10 events could be re-delivered and deduplicated on restart. Acceptable for this workload.
- No schema migrations — `create_all` on startup is fine for development; production needs Alembic.
- No auth on the API endpoints.

## What I'd do differently in production

1. **Separate consumer and API** into independent services with their own scaling policies.
2. **Alembic migrations** instead of `create_all`.
3. **Dead-letter queue** for events that fail validation/parsing rather than just logging and skipping.
4. **Metrics** (Prometheus counters for events ingested, duplicates dropped, consumer lag).
5. **Structured logging** with correlation IDs.
6. **Kubernetes-native checkpoint**: for multiple consumer replicas, use a distributed lock (Redis) or a message queue (Kafka consumer groups) to partition the stream.
