"""Signal schema and JSON validation helpers."""
from __future__ import annotations
import re, time
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any

_reason_re = re.compile(r"^[a-z0-9_]+$")
_type_re = re.compile(r"^[a-z0-9_.*]+$")

try:  # optional Rust hot path (crates/interferon-core); Python fallback below
    from interferon import _core as _rust
except Exception:  # pragma: no cover - exercised when the wheel is absent
    _rust = None

class SignalPriority(str, Enum):
    CRITICAL = "critical"; WARNING = "warning"; INFO = "info"
    @property
    def rank(self) -> int: return {"info":0,"warning":1,"critical":2}[self.value]

@dataclass(slots=True)
class Signal:
    type: str
    container: str
    timestamp: float
    priority: SignalPriority = SignalPriority.WARNING
    reason: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    ttl: float | None = None
    expires_at: float | None = None
    exit_code: int | None = None
    image: str | None = None
    docker_event_id: str | None = None
    project_signature: str | None = None
    container_labels: dict[str,str] = field(default_factory=dict)

    @classmethod
    def create(cls, **kwargs: Any) -> Signal:
        kwargs.setdefault("timestamp", time.time())
        if isinstance(kwargs.get("priority"), str): kwargs["priority"] = SignalPriority(kwargs["priority"].lower())
        ttl = kwargs.get("ttl")
        if ttl is not None and kwargs.get("expires_at") is None:
            kwargs["expires_at"] = float(kwargs["timestamp"]) + float(ttl)
        s = cls(**kwargs); s.validate(); return s

    @classmethod
    def from_dict(cls, data: dict[str,Any]) -> Signal:
        d = dict(data)
        if isinstance(d.get("priority"), str): d["priority"] = SignalPriority(d["priority"].lower())
        return cls.create(**d)

    def validate(self) -> None:
        if _rust is not None:
            _rust.validate(self.type, self.container, self.reason, self.ttl)
            if not isinstance(self.metadata, dict): raise ValueError("metadata must be a dict")
            if not isinstance(self.container_labels, dict): raise ValueError("container_labels must be a dict")
            return
        if not self.type or not _type_re.match(self.type): raise ValueError(f"invalid signal type: {self.type!r}")
        if not self.container: raise ValueError("signal container is required")
        if self.reason is not None and not _reason_re.match(self.reason): raise ValueError(f"invalid reason: {self.reason!r}")
        if self.ttl is not None and self.ttl <= 0: raise ValueError("signal ttl must be positive")
        if not isinstance(self.metadata, dict): raise ValueError("metadata must be a dict")
        if not isinstance(self.container_labels, dict): raise ValueError("container_labels must be a dict")

    def is_expired(self, now: float|None=None) -> bool:
        return self.expires_at is not None and self.expires_at < (now if now is not None else time.time())
    def to_dict(self) -> dict[str,Any]:
        if _rust is not None:
            return _rust.to_dict(self.type, self.container, self.timestamp, self.priority.value,
                self.reason, self.metadata, self.ttl, self.expires_at, self.exit_code, self.image,
                self.docker_event_id, self.project_signature, self.container_labels)
        d = asdict(self); d["priority"] = self.priority.value; return d
