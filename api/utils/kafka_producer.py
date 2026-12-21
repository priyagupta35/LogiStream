import json
import logging
import asyncio
from typing import Optional, Dict, Any
from aiokafka import AIOKafkaProducer
from api.config import settings
from api.schemas.schemas import EventEnvelope

logger = logging.getLogger("logistream.kafka")

class EventProducer:
    def __init__(self):
        self._producer: Optional[AIOKafkaProducer] = None
        self._is_connected = False

    async def start(self):
        """Initializes the Kafka Producer connection."""
        try:
            self._producer = AIOKafkaProducer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",  # Strongest durability guarantee
                retry_backoff_ms=500,
                request_timeout_ms=5000
            )
            await self._producer.start()
            self._is_connected = True
            logger.info(f"Kafka Producer connected to {settings.KAFKA_BOOTSTRAP_SERVERS}")
        except Exception as e:
            logger.warning(f"Could not connect Kafka Producer to {settings.KAFKA_BOOTSTRAP_SERVERS}: {e}. (Will retry on send)")
            self._is_connected = False

    async def stop(self):
        """Gracefully flushes and closes the producer."""
        if self._producer and self._is_connected:
            await self._producer.stop()
            self._is_connected = False
            logger.info("Kafka Producer stopped")

    async def publish_envelope(self, topic: str, key: str, envelope_dict: Dict[str, Any]) -> None:
        """
        Publishes a pre-built EventEnvelope dict to Kafka, partitioned by key.
        Raises an exception if Kafka is unavailable or publishing fails so callers
        (such as the transactional outbox relay) can retry safely.
        """
        if not self._is_connected or not self._producer:
            await self.start()
        if not self._is_connected or not self._producer:
            raise ConnectionError(f"Kafka producer unavailable at {settings.KAFKA_BOOTSTRAP_SERVERS}")

        try:
            await self._producer.send_and_wait(
                topic=topic,
                key=key,
                value=envelope_dict,
            )
            logger.info(
                f"Emitted {envelope_dict.get('event_type')} for order {key} to {topic} "
                f"[event_id={envelope_dict.get('event_id')}]"
            )
        except Exception as e:
            self._is_connected = False
            logger.error(f"Failed to publish event {envelope_dict.get('event_id')} to {topic}: {e}")
            raise

    async def emit_event(
        self,
        topic: str,
        event_type: str,
        order_id: str,
        payload: Dict[str, Any]
    ) -> EventEnvelope:
        """
        Publishes a strongly typed EventEnvelope to Kafka, partitioned by order_id.
        """
        envelope = EventEnvelope(
            event_type=event_type,
            order_id=order_id,
            payload=payload
        )
        envelope_dict = envelope.model_dump() if hasattr(envelope, "model_dump") else envelope.dict()
        await self.publish_envelope(topic=topic, key=order_id, envelope_dict=envelope_dict)
        return envelope

producer = EventProducer()
