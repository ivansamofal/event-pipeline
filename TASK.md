# Backend Engineer Hiring Task

## Context

You're building a production-grade event ingestion pipeline. It consumes a real-time event stream, processes and persists events reliably, and exposes them via a REST API. This service needs to handle failures correctly and be designed with operational concerns in mind.

We're less interested in whether you finish everything — we're interested in the decisions you make and how you reason about them.

---

## The Problem

A data source emits a continuous stream of JSON events over HTTP. Each event looks like this:

```python
{
  "id": "evt_abc123",
  "entity_id": "org_456",
  "event_type": "updated",     # "created" | "updated" | "deleted"
  "payload": { ... },
  "timepoint": "2024-01-15T10:23:00Z"
}
```

The stream endpoint accepts `?from_timepoint=` and resumes from that position. The stream is imperfect — it occasionally emits duplicate IDs and out-of-order events.

Build a service that reliably ingests this stream, persists the events, and makes them queryable. How you structure and implement it is up to you.

---

## Hard Requirements

- Python 3.11+, async/await throughout
- PostgreSQL for persistence, async SQLAlchemy 2.0+ with asyncpg
- No blocking I/O in async context
- The service must survive restarts and resume without data loss or duplicate writes
- Duplicate and out-of-order events from the stream must be handled correctly
- Events must be queryable via a REST API

---

## Deliverables

A zip or private GitHub repo with:

- A mock stream server (FastAPI is fine)
- The consumer + API service
- `README.md` with setup and run instructions (Docker Compose preferred)
- `NOTES.md` (1 page max): the decisions you made, the trade-offs you accepted, and what you'd do differently in production

---

**Expected time: 4–6 hours.** If you go over, stop and describe what's left in `NOTES.md`.
