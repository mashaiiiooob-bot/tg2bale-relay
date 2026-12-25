from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any


class JobKind(str, Enum):
    TEXT = "text"
    PHOTO = "photo"
    VIDEO = "video"
    DOCUMENT = "document"
    AUDIO = "audio"
    ALBUM = "album"
    UNSUPPORTED = "unsupported"


@dataclass
class MediaSpec:
    kind: JobKind
    caption: str = ""
    file_name: str | None = None
    mime_type: str | None = None
    size: int | None = None
    duration: float | None = None
    width: int | None = None
    height: int | None = None
    source_message_id: int | None = None
    is_voice: bool = False
    is_video_note: bool = False

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["kind"] = self.kind.value
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "MediaSpec":
        return cls(
            kind=JobKind(data.get("kind", JobKind.DOCUMENT.value)),
            caption=data.get("caption") or "",
            file_name=data.get("file_name"),
            mime_type=data.get("mime_type"),
            size=data.get("size"),
            duration=data.get("duration"),
            width=data.get("width"),
            height=data.get("height"),
            source_message_id=data.get("source_message_id"),
            is_voice=bool(data.get("is_voice", False)),
            is_video_note=bool(data.get("is_video_note", False)),
        )


@dataclass
class Job:
    id: int
    tenant_id: str
    source: str
    source_message_id: int
    kind: JobKind
    payload: dict[str, Any] = field(default_factory=dict)
    attempts: int = 0
    max_attempts: int = 8
    route_id: str | None = None
    destination_chat_id: str | None = None

    @classmethod
    def from_row(cls, row: Any) -> "Job":
        keys = row.keys()
        return cls(
            id=int(row["id"]),
            tenant_id=row["tenant_id"],
            source=row["source"],
            source_message_id=int(row["source_message_id"]),
            kind=JobKind(row["kind"]),
            payload=json.loads(row["payload"] or "{}"),
            attempts=int(row["attempts"]),
            max_attempts=int(row["max_attempts"]),
            route_id=row["route_id"] if "route_id" in keys else None,
            destination_chat_id=row["destination_chat_id"] if "destination_chat_id" in keys else None,
        )
