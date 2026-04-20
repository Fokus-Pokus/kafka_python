from __future__ import annotations

import logging
from typing import Any

import msgpack

logger = logging.getLogger(__name__)


class MessagePackService:
    @staticmethod
    def deserialize(payload: bytes) -> Any:
        try:
            return msgpack.unpackb(payload, raw=False)
        except (msgpack.ExtraData, msgpack.FormatError, msgpack.StackError, ValueError, TypeError) as exc:
            logger.exception("MessagePack deserialization failed: %s", exc)
            raise

    @staticmethod
    def serialize(data: Any) -> bytes:
        try:
            return msgpack.packb(data, use_bin_type=True)
        except (TypeError, ValueError) as exc:
            logger.exception("MessagePack serialization failed: %s", exc)
            raise
