from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from database import AsyncSessionLocal
from models import Event

router = APIRouter()


class EventOut(BaseModel):
    id: int
    event_id: str
    entity_id: str
    event_type: str
    payload: Optional[dict]
    timepoint: datetime
    ingested_at: datetime

    model_config = {"from_attributes": True}


async def _get_session():
    async with AsyncSessionLocal() as session:
        yield session


@router.get("/events", response_model=list[EventOut])
async def list_events(
    entity_id: Optional[str] = Query(None),
    event_type: Optional[str] = Query(None),
    from_time: Optional[datetime] = Query(None),
    to_time: Optional[datetime] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    session: AsyncSession = Depends(_get_session),
):
    q = select(Event).order_by(Event.timepoint.desc())
    if entity_id:
        q = q.where(Event.entity_id == entity_id)
    if event_type:
        q = q.where(Event.event_type == event_type)
    if from_time:
        q = q.where(Event.timepoint >= from_time)
    if to_time:
        q = q.where(Event.timepoint <= to_time)
    q = q.limit(limit).offset(offset)
    result = await session.execute(q)
    return result.scalars().all()


@router.get("/events/{event_id}", response_model=EventOut)
async def get_event(event_id: str, session: AsyncSession = Depends(_get_session)):
    result = await session.execute(select(Event).where(Event.event_id == event_id))
    evt = result.scalar_one_or_none()
    if not evt:
        raise HTTPException(status_code=404, detail="Event not found")
    return evt


@router.get("/health")
async def health(session: AsyncSession = Depends(_get_session)):
    count = await session.scalar(select(func.count()).select_from(Event))
    return {"status": "ok", "event_count": count}
