from __future__ import annotations

import logging
import signal
import threading
import time
from typing import Callable

from config import FlowConfig, load_config
from consumers.consumer import KafkaMessageConsumer
from producers.producer import KafkaMessageProducer
from services.messagepack_service import MessagePackService
from services.template_service import TemplateService
from utils.guid_extractor import extract_guid

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("kafka_app")


class FlowRunner:
    """
    Исполнитель одного потока обработки:
    input topic -> извлечение GUID -> формирование ответа -> output topic.
    """

    def __init__(
        self,
        flow_config: FlowConfig,
        consumer: KafkaMessageConsumer,
        producer: KafkaMessageProducer,
        template_service: TemplateService,
        rate_limit_ms: int,
    ):
        self.flow_config = flow_config
        self.consumer = consumer
        self.producer = producer
        self.template_service = template_service
        self.rate_limit_ms = rate_limit_ms

    def run(self, stop_event: threading.Event) -> None:
        """Основной цикл чтения и обработки сообщений."""
        logger.info("Starting %s (%s -> %s)", self.flow_config.name, self.flow_config.input_topic, self.flow_config.output_topic)
        while not stop_event.is_set():
            # 1) Читаем сообщение из входного топика.
            msg = self.consumer.poll(timeout=1.0)
            if msg is None:
                continue

            try:
                # 2) Десериализуем MessagePack -> Python объект.
                payload = MessagePackService.deserialize(msg.value())
            except Exception:
                logger.error("Skip message: failed to deserialize MessagePack in %s", self.flow_config.name)
                continue

            # 3) Ищем GUID в любом месте payload.
            guid = extract_guid(payload)
            if not guid:
                logger.error("Skip message: GUID not found in %s", self.flow_config.name)
                continue

            try:
                # 4) Формируем payload ответа выбранным методом шаблона.
                output_bytes = self._build_output(guid)
                # 5) Отправляем в выходной топик.
                self.producer.send(self.flow_config.output_topic, output_bytes, key=guid)
                logger.info("%s sent message to %s with guid=%s", self.flow_config.name, self.flow_config.output_topic, guid)
            except Exception as exc:
                logger.exception("Failed processing message in %s: %s", self.flow_config.name, exc)
                continue

            # 6) Rate-limit между отправками.
            time.sleep(self.rate_limit_ms / 1000)

        self.consumer.close()
        logger.info("Stopped %s", self.flow_config.name)

    def _build_output(self, guid: str) -> bytes:
        """Выбирает метод построения сообщения на основе send_method из конфига."""
        methods: dict[str, Callable[[str, str], bytes]] = {
            "mpack_template": self.template_service.build_from_mpack_template,
            "json_template": self.template_service.build_from_json_template,
        }
        method = methods.get(self.flow_config.send_method)
        if not method:
            raise ValueError(f"Unknown send method: {self.flow_config.send_method}")

        template_name = (
            self.flow_config.template_mpack
            if self.flow_config.send_method == "mpack_template"
            else self.flow_config.template_json
        )
        return method(template_name, guid)


def main() -> None:
    """Точка входа: инициализация зависимостей и запуск двух потоков."""
    config = load_config()
    stop_event = threading.Event()

    # Один producer используется обоими потоками.
    producer = KafkaMessageProducer(config.kafka)
    template_service = TemplateService(config.templates_dir)

    # Поток №1: topic-1 -> topic-2.
    flow_1_runner = FlowRunner(
        flow_config=config.flow_1,
        consumer=KafkaMessageConsumer(config.kafka, config.flow_1.input_topic, config.flow_1.group_id),
        producer=producer,
        template_service=template_service,
        rate_limit_ms=config.rate_limit_ms,
    )
    # Поток №2: topic-3 -> topic-4.
    flow_2_runner = FlowRunner(
        flow_config=config.flow_2,
        consumer=KafkaMessageConsumer(config.kafka, config.flow_2.input_topic, config.flow_2.group_id),
        producer=producer,
        template_service=template_service,
        rate_limit_ms=config.rate_limit_ms,
    )

    def _shutdown(*_args):
        # Обработчик SIGINT/SIGTERM для корректного завершения.
        logger.info("Shutdown signal received")
        stop_event.set()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    # Запускаем оба flow в отдельных daemon-thread.
    thread_1 = threading.Thread(target=flow_1_runner.run, args=(stop_event,), daemon=True)
    thread_2 = threading.Thread(target=flow_2_runner.run, args=(stop_event,), daemon=True)
    thread_1.start()
    thread_2.start()

    # Основной поток просто ждёт сигнал завершения.
    while not stop_event.is_set():
        time.sleep(0.2)

    # Дожидаемся завершения worker-потоков.
    thread_1.join(timeout=5)
    thread_2.join(timeout=5)
    # Финально отправляем накопленные сообщения producer'а.
    producer.flush()


if __name__ == "__main__":
    main()
