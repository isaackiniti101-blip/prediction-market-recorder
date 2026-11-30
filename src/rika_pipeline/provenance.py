from __future__ import annotations

import re
from dataclasses import replace
from typing import Any, Mapping

from .models import RawMarketEvent
from .storage import Recorder


class ProvenanceRecorder(Recorder):
    """Attach immutable collector/shard provenance before durable queueing."""

    def __init__(self, *args: Any, event_metadata: Mapping[str, Any], **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.event_metadata = dict(event_metadata)

    async def emit(self, event: RawMarketEvent) -> None:
        enriched = replace(
            event,
            metadata={**dict(event.metadata), **self.event_metadata},
        )
        await super().emit(enriched)


def safe_blob_component(value: str) -> str:
    """Make operator-provided topology labels safe as one blob path component."""

    sanitized = re.sub(r"[^A-Za-z0-9._-]+", "-", value.strip()).strip("-.")
    if not sanitized:
        raise ValueError("blob path component is empty after sanitization")
    return sanitized[:128]
