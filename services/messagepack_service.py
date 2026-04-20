from __future__ import annotations

import logging
from typing import Any

import msgpack

logger = logging.getLogger(__name__)


class MessagePackService:
    """Сервис сериализации/десериализации MessagePack."""

    @staticmethod
    def deserialize(payload: bytes) -> Any:
        """
        Преобразует bytes (MessagePack) в Python-объект.

        Ожидаемо поддерживаются dict/list и вложенные структуры.
        """
        try:
            # raw=False: строки декодируются как str, а не bytes.
            return msgpack.unpackb(payload, raw=False)
        except (msgpack.ExtraData, msgpack.FormatError, msgpack.StackError, ValueError, TypeError) as exc:
            logger.exception("MessagePack deserialization failed: %s", exc)
            raise

    @staticmethod
    def serialize(data: Any) -> bytes:
        """
        Преобразует Python-объект в MessagePack bytes.

        use_bin_type=True корректно кодирует бинарные поля и строки.
        """
        try:
            return msgpack.packb(data, use_bin_type=True)
        except (TypeError, ValueError) as exc:
            logger.exception("MessagePack serialization failed: %s", exc)
            raise
