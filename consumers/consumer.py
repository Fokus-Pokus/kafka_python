from __future__ import annotations

import logging
from typing import Optional

from confluent_kafka import Consumer, Message
from confluent_kafka.error import KafkaException

from config import KafkaAuthConfig

logger = logging.getLogger(__name__)


class KafkaMessageConsumer:
    def __init__(self, kafka_config: KafkaAuthConfig, topic: str, group_id: str):
        self._topic = topic
        self._consumer = Consumer(
            {
                "bootstrap.servers": kafka_config.bootstrap_servers,
                "security.protocol": kafka_config.security_protocol,
                "sasl.mechanism": kafka_config.sasl_mechanism,
                "sasl.username": kafka_config.sasl_username,
                "sasl.password": kafka_config.sasl_password,
                "group.id": group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": True,
            }
        )
        self._consumer.subscribe([topic])

    def poll(self, timeout: float = 1.0) -> Optional[Message]:
        try:
            msg = self._consumer.poll(timeout)
            if msg is None:
                return None
            if msg.error():
                logger.error("Kafka consumer error on topic '%s': %s", self._topic, msg.error())
                return None
            return msg
        except KafkaException as exc:
            logger.exception("Kafka poll failed on topic '%s': %s", self._topic, exc)
            return None

    def close(self) -> None:
        self._consumer.close()
