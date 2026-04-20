from __future__ import annotations

import logging
import re
from typing import Any

logger = logging.getLogger(__name__)

GUID_PATTERN = re.compile(r"\$([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})")


def extract_guid(payload: Any) -> str | None:
    """Depth-first search of dict/list/scalars to find a `$<guid>` token."""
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
    if isinstance(node, dict):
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
