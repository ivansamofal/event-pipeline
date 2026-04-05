import asyncio
import logging

from contextlib import asynccontextmanager

from fastapi import FastAPI

from api import router
from consumer import consume
from database import Base, engine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Wait for DB and create tables
    for attempt in range(30):
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            logger.info("Database tables ready")
            break
        except Exception as exc:
            logger.warning("DB not ready (attempt %d/30): %s", attempt + 1, exc)
            await asyncio.sleep(2)
    else:
        raise RuntimeError("Could not connect to database after 30 attempts")

    task = asyncio.create_task(consume())
    logger.info("Consumer task started")

    yield

    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    await engine.dispose()


app = FastAPI(title="Event Pipeline API", lifespan=lifespan)
app.include_router(router)
