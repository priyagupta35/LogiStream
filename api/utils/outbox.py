import asyncio
import json
import logging
from datetime import datetime, timedelta
from typing import Any, Dict, Optional

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from api.models.entities import OutboxEvent
from api.schemas.schemas import EventEnvelope

logger = logging.getLogger("logistream.outbox")

OUTBOX_STATUS_PENDING = "PENDING"
OUTBOX_STATUS_PUBLISHED = "PUBLISHED"
OUTBOX_STATUS_FAILED = "FAILED"


def build_outbox_event(
    topic: str,
    event_type: str,
    order_id: str,
    payload: Dict[str, Any],
    aggregate_type: str = "Order",
    event_id: Optional[str] = None,
) -> OutboxEvent:
    """Create an OutboxEvent wrapping a serialized EventEnvelope."""
    envelope_kwargs: Dict[str, Any] = {
        "event_type": event_type,
        "order_id": order_id,
        "payload": payload,
    }
    if event_id is not None:
        envelope_kwargs["event_id"] = event_id

    envelope = EventEnvelope(**envelope_kwargs)
    envelope_dict = envelope.model_dump() if hasattr(envelope, "model_dump") else envelope.dict()

    return OutboxEvent(
        event_id=envelope.event_id,
        aggregate_type=aggregate_type,
        aggregate_id=order_id,
        topic=topic,
        event_type=event_type,
        payload=json.dumps(envelope_dict),
        status=OUTBOX_STATUS_PENDING,
        retry_count=0,
    )


def _apply_skip_locked(stmt, db: AsyncSession):
    bind = db.get_bind()
    if bind is not None and bind.dialect.name == "postgresql":
        return stmt.with_for_update(skip_locked=True)
    return stmt


def _record_publish_failure(row: OutboxEvent, exc: Exception, max_retries: int) -> None:
    row.retry_count += 1
    row.last_error = str(exc)[:1000]
    if row.retry_count >= max_retries:
        row.status = OUTBOX_STATUS_FAILED
        row.next_retry_at = None
        logger.error(
            f"Outbox event {row.event_id} ({row.event_type}) exhausted {max_retries} retries: {exc}"
        )
    else:
        backoff_seconds = min(2 ** row.retry_count, 60)
        row.next_retry_at = datetime.utcnow() + timedelta(seconds=backoff_seconds)
        logger.warning(
            f"Outbox publish failed for {row.event_id} (attempt {row.retry_count}/{max_retries}); "
            f"retrying in {backoff_seconds}s: {exc}"
        )


async def publish_outbox_event(
    db: AsyncSession,
    outbox_id: str,
    kafka_producer,
    max_retries: int = 10,
) -> bool:
    """
    Attempt immediate publication of a single PENDING outbox row.
    Returns True if published, False otherwise (leaving row PENDING for relay).
    """
    stmt = _apply_skip_locked(
        select(OutboxEvent).filter(
            OutboxEvent.id == outbox_id,
            OutboxEvent.status == OUTBOX_STATUS_PENDING,
        ),
        db,
    )
    res = await db.execute(stmt)
    row = res.scalars().first()
    if row is None:
        return False

    try:
        envelope_dict = json.loads(row.payload)
        await kafka_producer.publish_envelope(
            topic=row.topic,
            key=row.aggregate_id,
            envelope_dict=envelope_dict,
        )
        row.status = OUTBOX_STATUS_PUBLISHED
        row.published_at = datetime.utcnow()
        row.last_error = None
        await db.commit()
        return True
    except Exception as exc:
        _record_publish_failure(row, exc, max_retries=max_retries)
        await db.commit()
        return False


async def publish_pending_outbox_events(
    session_factory,
    kafka_producer,
    batch_size: int = 50,
    max_retries: int = 10,
) -> int:
    """
    Poll due PENDING outbox events and publish them to Kafka in creation order.
    Returns the number of events successfully published in this batch.
    """
    now = datetime.utcnow()
    published_count = 0

    async with session_factory() as db:
        stmt = (
            select(OutboxEvent)
            .filter(
                OutboxEvent.status == OUTBOX_STATUS_PENDING,
                or_(OutboxEvent.next_retry_at.is_(None), OutboxEvent.next_retry_at <= now),
            )
            .order_by(OutboxEvent.created_at.asc())
            .limit(batch_size)
        )
        stmt = _apply_skip_locked(stmt, db)

        res = await db.execute(stmt)
        rows = res.scalars().all()
        if not rows:
            return 0

        for row in rows:
            try:
                envelope_dict = json.loads(row.payload)
                await kafka_producer.publish_envelope(
                    topic=row.topic,
                    key=row.aggregate_id,
                    envelope_dict=envelope_dict,
                )
                row.status = OUTBOX_STATUS_PUBLISHED
                row.published_at = datetime.utcnow()
                row.last_error = None
                published_count += 1
            except Exception as exc:
                _record_publish_failure(row, exc, max_retries=max_retries)

        await db.commit()

    return published_count


async def run_outbox_relay(
    session_factory,
    kafka_producer,
    poll_interval_seconds: float = 0.5,
    stop_event: Optional[asyncio.Event] = None,
) -> None:
    """Background loop that drains PENDING outbox events until stopped."""
    logger.info("Starting Transactional Outbox relay loop...")
    while not (stop_event and stop_event.is_set()):
        try:
            await publish_pending_outbox_events(session_factory, kafka_producer)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error(f"Outbox relay cycle error: {exc}")

        if stop_event:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=poll_interval_seconds)
            except asyncio.TimeoutError:
                pass
        else:
            await asyncio.sleep(poll_interval_seconds)
