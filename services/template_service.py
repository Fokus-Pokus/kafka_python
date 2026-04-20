from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from services.messagepack_service import MessagePackService

logger = logging.getLogger(__name__)
PLACEHOLDER = "{{guid}}"


class TemplateService:
    def __init__(self, templates_dir: Path):
        self.templates_dir = templates_dir

    def build_from_mpack_template(self, template_name: str, guid: str) -> bytes:
        template_path = self.templates_dir / template_name
        raw = template_path.read_bytes()
        data = MessagePackService.deserialize(raw)
        hydrated = self._replace_guid(data, guid)
        return MessagePackService.serialize(hydrated)

    def build_from_json_template(self, template_name: str, guid: str) -> bytes:
        template_path = self.templates_dir / template_name
        with template_path.open("r", encoding="utf-8") as file:
            data = json.load(file)
        hydrated = self._replace_guid(data, guid)
        return MessagePackService.serialize(hydrated)

    def _replace_guid(self, node: Any, guid: str) -> Any:
        if isinstance(node, dict):
            return {self._replace_guid(k, guid): self._replace_guid(v, guid) for k, v in node.items()}
        if isinstance(node, list):
            return [self._replace_guid(item, guid) for item in node]
        if isinstance(node, tuple):
            return tuple(self._replace_guid(item, guid) for item in node)
        if isinstance(node, str):
            return node.replace(PLACEHOLDER, guid)
        return node
