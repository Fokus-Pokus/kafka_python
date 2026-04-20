from __future__ import annotations

import logging
from typing import Optional

from confluent_kafka import Producer
from confluent_kafka.error import KafkaException

from config import KafkaAuthConfig

logger = logging.getLogger(__name__)


class KafkaMessageProducer:
    """
    Тонкая обертка над confluent_kafka.Producer.

    Содержит минимальную логику отправки и flush.
    """

    def __init__(self, kafka_config: KafkaAuthConfig):
        # Параметры подключения для producer.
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
        """
        Отправляет сообщение в Kafka.

        key используется для партиционирования (в нашем случае — GUID).
        """
        try:
            self._producer.produce(topic=topic, value=value, key=key)
            # poll(0) запускает callback delivery и продвигает внутренние очереди producer'а.
            self._producer.poll(0)
        except KafkaException as exc:
            logger.exception("Kafka produce failed for topic '%s': %s", topic, exc)
            raise

    def flush(self, timeout: float = 10.0) -> None:
        """Дожидается отправки накопленных сообщений."""
        self._producer.flush(timeout=timeout)
