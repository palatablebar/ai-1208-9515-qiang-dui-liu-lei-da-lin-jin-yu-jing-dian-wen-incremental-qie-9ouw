"""Alert ledger replay: ordered change folding and duty-officer ledger reconstruction."""

from convective_wire_nlp.alert_ledger_replay.contracts import LedgerReplayReport
from convective_wire_nlp.alert_ledger_replay.service import (
    AlertLedgerReplayer,
    fold_alert_changes,
)

# Short alias for callers that name the component after the ledger itself.
LedgerReplayer = AlertLedgerReplayer

__all__ = [
    "AlertLedgerReplayer",
    "LedgerReplayReport",
    "LedgerReplayer",
    "fold_alert_changes",
]
