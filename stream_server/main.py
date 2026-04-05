import asyncio
import json
import random
import string
from datetime import datetime, timedelta, timezone
from typing import Optional, AsyncGenerator

from fastapi import FastAPI, Query
from fastapi.responses import StreamingResponse

app = FastAPI(title="Mock Event Stream Server")

ENTITY_POOL = [f"org_{i:03d}" for i in range(1, 21)]
EVENT_TYPES = ["created", "updated", "deleted"]


def _rand_str(length: int = 8) -> str:
    return "".join(random.choices(string.ascii_lowercase + string.digits, k=length))


async def _stream(from_timepoint: Optional[str]) -> AsyncGenerator[bytes, None]:
    if from_timepoint:
        try:
            current_time = datetime.fromisoformat(from_timepoint.replace("Z", "+00:00"))
        except ValueError:
            current_time = datetime.now(timezone.utc)
    else:
        current_time = datetime.now(timezone.utc)

    recent_events: list[dict] = []

    while True:
        r = random.random()

        if r < 0.05 and recent_events:
            event = random.choice(recent_events[-20:])
        elif r < 0.10:
            past_time = current_time - timedelta(seconds=random.randint(30, 300))
            event = {
                "id": "evt_" + _rand_str(),
                "entity_id": random.choice(ENTITY_POOL),
                "event_type": random.choice(EVENT_TYPES),
                "payload": {"value": random.randint(1, 1000), "label": _rand_str(6)},
                "timepoint": past_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
        else:
            current_time += timedelta(milliseconds=random.randint(100, 500))
            event = {
                "id": "evt_" + _rand_str(),
                "entity_id": random.choice(ENTITY_POOL),
                "event_type": random.choice(EVENT_TYPES),
                "payload": {"value": random.randint(1, 1000), "label": _rand_str(6)},
                "timepoint": current_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            recent_events.append(event)
            if len(recent_events) > 50:
                recent_events.pop(0)

        yield (json.dumps(event) + "\n").encode()
        await asyncio.sleep(0.2)


@app.get("/stream")
async def stream_events(from_timepoint: Optional[str] = Query(None)):
    return StreamingResponse(_stream(from_timepoint), media_type="application/x-ndjson")


@app.get("/health")
async def health():
    return {"status": "ok"}
