# Event Pipeline

A production-grade event ingestion pipeline: a mock stream server emits JSON events; the consumer service ingests them into PostgreSQL with deduplication; a REST API exposes them for querying.

## Quick start

### Requirements
- Docker and Docker Compose

### Run

```bash
docker compose up --build
```

Services:
| Service | URL |
|---|---|
| Consumer API | http://localhost:8000 |
| Stream Server | http://localhost:8001 |

### API

**List events**
```
GET /events?entity_id=org_001&event_type=created&limit=50&offset=0&from_time=2024-01-01T00:00:00Z&to_time=2025-01-01T00:00:00Z
```

**Get single event**
```
GET /events/{event_id}
```

**Health / event count**
```
GET /health
```

### Stop and clean up

```bash
docker compose down -v
```
