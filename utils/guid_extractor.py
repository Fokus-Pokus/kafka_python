from __future__ import annotations

import logging
import re
from typing import Any

logger = logging.getLogger(__name__)

# Шаблон ищет GUID только если он идет сразу после символа '$'.
# Пример валидного фрагмента: "$123e4567-e89b-12d3-a456-426614174000"
GUID_PATTERN = re.compile(r"\$([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})")


def extract_guid(payload: Any) -> str | None:
    """
    Ищет GUID в любом месте payload (dict/list/tuple/скаляры).

    Логика:
    1) Рекурсивно обходим структуру.
    2) Каждый элемент приводим к строке (если возможно).
    3) Применяем regex и возвращаем первое совпадение.
    """
    try:
        for text in _iterate_strings(payload):
            match = GUID_PATTERN.search(text)
            if match:
                return match.group(1)
    except re.error as exc:
        logger.exception("Regex error while extracting GUID: %s", exc)
        return None

    return None


def _iterate_strings(node: Any):
    """
    Генератор строк для поиска GUID.

    Упрощает задачу: business-логике не важно, где именно в payload лежит GUID.
    """
    if isinstance(node, dict):
        # Для dict проверяем и ключи, и значения.
        for key, value in node.items():
            yield from _iterate_strings(key)
            yield from _iterate_strings(value)
    elif isinstance(node, list):
        for item in node:
            yield from _iterate_strings(item)
    elif isinstance(node, tuple):
        for item in node:
            yield from _iterate_strings(item)
    elif isinstance(node, (str, int, float, bool)):
        yield str(node)
