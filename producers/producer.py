from __future__ import annotations

import logging
from typing import Optional

from confluent_kafka import Producer
from confluent_kafka.error import KafkaException

from config import KafkaAuthConfig

logger = logging.getLogger(__name__)


class KafkaMessageProducer:
    def __init__(self, kafka_config: KafkaAuthConfig):
        self._producer = Producer(
            {
                "bootstrap.servers": kafka_config.bootstrap_servers,
                "security.protocol": kafka_config.security_protocol,
                "sasl.mechanism": kafka_config.sasl_mechanism,
                "sasl.username": kafka_config.sasl_username,
                "sasl.password": kafka_config.sasl_password,
            }
        )

    def send(self, topic: str, value: bytes, key: Optional[str] = None) -> None:
        try:
            self._producer.produce(topic=topic, value=value, key=key)
            self._producer.poll(0)
        except KafkaException as exc:
            logger.exception("Kafka produce failed for topic '%s': %s", topic, exc)
            raise

    def flush(self, timeout: float = 10.0) -> None:
        self._producer.flush(timeout=timeout)
