from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class KafkaAuthConfig:
    """Параметры подключения к Kafka через SASL/PLAIN."""

    bootstrap_servers: str
    security_protocol: str
    sasl_mechanism: str
    sasl_username: str
    sasl_password: str


@dataclass(frozen=True)
class FlowConfig:
    """Конфигурация одного бизнес-потока (input topic -> output topic)."""

    name: str
    input_topic: str
    output_topic: str
    group_id: str
    template_mpack: str
    template_json: str
    send_method: str  # mpack_template | json_template


@dataclass(frozen=True)
class AppConfig:
    """Корневая конфигурация приложения."""

    kafka: KafkaAuthConfig
    flow_1: FlowConfig
    flow_2: FlowConfig
    rate_limit_ms: int
    templates_dir: Path


def load_config() -> AppConfig:
    """
    Загружает конфигурацию из переменных окружения.

    Все значения имеют безопасные значения по умолчанию, чтобы
    приложение можно было быстро запустить локально как заглушку.
    """
    # Каталог с шаблонами ответов (JSON/MessagePack).
    templates_dir = Path(os.getenv("TEMPLATES_DIR", "templates"))

    # Общие параметры подключения к Kafka.
    kafka = KafkaAuthConfig(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        sasl_username=os.getenv("KAFKA_SASL_USERNAME", "username"),
        sasl_password=os.getenv("KAFKA_SASL_PASSWORD", "password"),
    )

    # Поток №1: topic-1 -> topic-2, group-id group-1.
    flow_1 = FlowConfig(
        name="flow-1",
        input_topic=os.getenv("FLOW_1_INPUT_TOPIC", "topic-1"),
        output_topic=os.getenv("FLOW_1_OUTPUT_TOPIC", "topic-2"),
        group_id=os.getenv("FLOW_1_GROUP_ID", "group-1"),
        template_mpack=os.getenv("FLOW_1_TEMPLATE_MPACK", "template1.mpack"),
        template_json=os.getenv("FLOW_1_TEMPLATE_JSON", "template2.json"),
        send_method=os.getenv("FLOW_1_SEND_METHOD", "mpack_template"),
    )

    # Поток №2: topic-3 -> topic-4, group-id group-2.
    flow_2 = FlowConfig(
        name="flow-2",
        input_topic=os.getenv("FLOW_2_INPUT_TOPIC", "topic-3"),
        output_topic=os.getenv("FLOW_2_OUTPUT_TOPIC", "topic-4"),
        group_id=os.getenv("FLOW_2_GROUP_ID", "group-2"),
        template_mpack=os.getenv("FLOW_2_TEMPLATE_MPACK", "template1.mpack"),
        template_json=os.getenv("FLOW_2_TEMPLATE_JSON", "template2.json"),
        send_method=os.getenv("FLOW_2_SEND_METHOD", "json_template"),
    )

    # Rate limit между отправками в миллисекундах.
    rate_limit_ms = int(os.getenv("RATE_LIMIT_MS", "200"))

    return AppConfig(
        kafka=kafka,
        flow_1=flow_1,
        flow_2=flow_2,
        rate_limit_ms=rate_limit_ms,
        templates_dir=templates_dir,
    )
