import asyncio
import json
import logging
import os
from datetime import datetime, timezone

import httpx
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from database import AsyncSessionLocal
from models import Checkpoint, Event

logger = logging.getLogger(__name__)

STREAM_URL = os.getenv("STREAM_URL", "http://localhost:8001/stream")
CHECKPOINT_NAME = "stream_consumer"
BATCH_SIZE = 10


async def _get_checkpoint() -> str | None:
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            select(Checkpoint).where(Checkpoint.name == CHECKPOINT_NAME)
        )
        row = result.scalar_one_or_none()
        return row.last_timepoint if row else None


async def _flush(batch: list[dict], max_timepoint: str | None) -> None:
    async with AsyncSessionLocal() as session:
        async with session.begin():
            for evt in batch:
                try:
                    tp = datetime.fromisoformat(evt["timepoint"].replace("Z", "+00:00"))
                except (KeyError, ValueError):
                    continue
                stmt = pg_insert(Event).values(
                    event_id=evt["id"],
                    entity_id=evt["entity_id"],
                    event_type=evt["event_type"],
                    payload=evt.get("payload"),
                    timepoint=tp,
                    ingested_at=datetime.now(timezone.utc),
                )
                # Idempotent: first write wins; duplicates silently ignored
                stmt = stmt.on_conflict_do_nothing(index_elements=["event_id"])
                await session.execute(stmt)

            if max_timepoint:
                cp_stmt = pg_insert(Checkpoint).values(
                    name=CHECKPOINT_NAME, last_timepoint=max_timepoint
                )
                cp_stmt = cp_stmt.on_conflict_do_update(
                    index_elements=["name"],
                    set_={"last_timepoint": max_timepoint},
                )
                await session.execute(cp_stmt)

    logger.info("Flushed %d events | checkpoint: %s", len(batch), max_timepoint)


async def consume() -> None:
    logger.info("Consumer starting…")

    while True:
        try:
            from_timepoint = await _get_checkpoint()
            params = {"from_timepoint": from_timepoint} if from_timepoint else {}
            if from_timepoint:
                logger.info("Resuming from checkpoint: %s", from_timepoint)
            else:
                logger.info("No checkpoint — starting from now")

            async with httpx.AsyncClient(timeout=None) as client:
                async with client.stream("GET", STREAM_URL, params=params) as resp:
                    resp.raise_for_status()
                    logger.info("Connected to stream at %s", STREAM_URL)

                    batch: list[dict] = []
                    max_timepoint = from_timepoint

                    async for line in resp.aiter_lines():
                        line = line.strip()
                        if not line:
                            continue

                        try:
                            evt = json.loads(line)
                        except json.JSONDecodeError:
                            logger.warning("Bad JSON, skipping: %.100s", line)
                            continue

                        batch.append(evt)
                        tp = evt.get("timepoint", "")
                        if tp and (max_timepoint is None or tp > max_timepoint):
                            max_timepoint = tp

                        if len(batch) >= BATCH_SIZE:
                            await _flush(batch, max_timepoint)
                            batch.clear()

        except (httpx.ConnectError, httpx.RemoteProtocolError, httpx.ReadError) as exc:
            logger.error("Stream connection error: %s — retrying in 5 s", exc)
            await asyncio.sleep(5)
        except Exception as exc:
            logger.exception("Unexpected consumer error: %s — retrying in 5 s", exc)
            await asyncio.sleep(5)
