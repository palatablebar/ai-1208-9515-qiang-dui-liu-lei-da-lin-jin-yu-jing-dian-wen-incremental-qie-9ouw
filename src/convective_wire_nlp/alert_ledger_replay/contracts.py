"""Contracts for alert ledger replay: folded bulletin state and replay reports."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class LedgerReplayReport:
    """Result of replaying the append-only alert change journal into a current ledger."""

    ok: bool
    change_count: int
    ledger: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    changes: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    quarantined: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    station_code: str | None = None
    session_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize replay report into a JSON-safe dictionary."""
        return {
            "ok": self.ok,
            "station_code": self.station_code,
            "session_id": self.session_id,
            "change_count": self.change_count,
            "changes": list(self.changes),
            "ledger": list(self.ledger),
            "quarantined": list(self.quarantined),
            "effective_ledger": [
                entry
                for entry in self.ledger
                if entry.get("status") == "COMMITTED" or entry.get("active_echoes")
            ],
        }
