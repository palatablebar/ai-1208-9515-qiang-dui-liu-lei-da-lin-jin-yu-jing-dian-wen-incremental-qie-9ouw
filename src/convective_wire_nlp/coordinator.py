"""End-to-end convective radar wire processing coordinator across all eight domain subsystems."""

from __future__ import annotations

import json
import random
import tempfile
import threading
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

from convective_wire_nlp.alert_ledger_replay import AlertLedgerReplayer
from convective_wire_nlp.alert_release_policy import (
    AlertReleasePolicy,
    EarlyEmissionEvent,
    ReleaseAction,
    ReleaseDecision,
)
from convective_wire_nlp.bulletin_token_lexer import BulletinTokenLexer, LexerConfig
from convective_wire_nlp.grid_coord_guard import GridCoordGuard
from convective_wire_nlp.noisy_wire_quarantine import (
    NoisyWireQuarantine,
    QuarantineConfig,
    QuarantineReason,
)
from convective_wire_nlp.radar_alert_wal import (
    AlertChangeKind,
    AlertChangeRecord,
    CalibrationProfile,
    QuarantineRecord,
    RadarAlertWalStore,
)
from convective_wire_nlp.radar_wire_intake import (
    IntakeConfig,
    RadarWireIntake,
    SessionStatusSnapshot,
)
from convective_wire_nlp.weather_bulletin_fsm import (
    FsmEventKind,
    FsmPhase,
    WeatherBulletinFsm,
)


@dataclass(frozen=True)
class ChunkProcessReport:
    """Structured output returned for each incremental feed or EOF flush."""

    session_id: str
    station_code: str
    bound_calib_version: str
    consumed_bytes: int
    bom_stripped: bool
    version_invalidated: bool
    decode_fault_count: int
    early_emissions: tuple[EarlyEmissionEvent, ...] = field(default_factory=tuple)
    decisions: tuple[ReleaseDecision, ...] = field(default_factory=tuple)
    quarantined: tuple[QuarantineRecord, ...] = field(default_factory=tuple)
    alert_changes: tuple[AlertChangeRecord, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize chunk processing result."""
        return {
            "session_id": self.session_id,
            "station_code": self.station_code,
            "bound_calib_version": self.bound_calib_version,
            "consumed_bytes": self.consumed_bytes,
            "bom_stripped": self.bom_stripped,
            "version_invalidated": self.version_invalidated,
            "decode_fault_count": self.decode_fault_count,
            "early_emissions": [e.to_dict() for e in self.early_emissions],
            "decisions": [d.to_dict() for d in self.decisions],
            "quarantined": [q.to_dict() for q in self.quarantined],
            "alert_changes": [c.to_dict() for c in self.alert_changes],
        }


@dataclass(frozen=True)
class SplitEquivalenceReport:
    """Comparison outcome verifying 1-byte, random-chunk, and single-chunk parse equivalence."""

    equivalent: bool
    seed: int
    total_bytes: int
    whole_signature: dict[str, Any]
    single_byte_signature: dict[str, Any]
    random_chunk_signature: dict[str, Any]
    alert_changes_equivalent: bool = True
    change_signatures: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize split-equivalence verification report."""
        return {
            "equivalent": self.equivalent,
            "seed": self.seed,
            "total_bytes": self.total_bytes,
            "whole_signature": self.whole_signature,
            "single_byte_signature": self.single_byte_signature,
            "random_chunk_signature": self.random_chunk_signature,
            "alert_changes_equivalent": self.alert_changes_equivalent,
            "change_signatures": self.change_signatures,
        }


@dataclass
class _SessionPipelineState:
    session_id: str
    station_code: str
    lexer: BulletinTokenLexer
    fsm: WeatherBulletinFsm
    stale_isolated: bool = False


class ConvectiveWirePipeline:
    """Coordinates intake, UTF-8 stitching, lexing, protocol FSM, coord guard, policy, and WAL."""

    def __init__(
        self,
        data_dir: str | Path | None = None,
        intake_config: IntakeConfig | None = None,
        lexer_config: LexerConfig | None = None,
        quarantine_config: QuarantineConfig | None = None,
    ) -> None:
        self.db_path = RadarAlertWalStore.resolve_db_path(data_dir)
        self.wal = RadarAlertWalStore(self.db_path, seed_defaults=True)
        self.intake = RadarWireIntake(self.wal, config=intake_config or IntakeConfig())
        self.coord_guard = GridCoordGuard()
        self.quarantine = NoisyWireQuarantine(self.wal, config=quarantine_config or QuarantineConfig())
        self.policy = AlertReleasePolicy(self.wal, self.coord_guard, self.quarantine)
        self.ledger_replayer = AlertLedgerReplayer(self.wal)
        self._lexer_config = lexer_config or LexerConfig()
        self._lock = threading.RLock()
        self._pipelines: dict[str, _SessionPipelineState] = {}

    def close(self) -> None:
        """Close the WAL connection cleanly."""
        self.wal.close()

    def open_session(
        self,
        session_id: str,
        station_code: str,
        calib_version: str | None = None,
    ) -> SessionStatusSnapshot:
        """Open a station stream session with isolated decoder, lexer, and protocol FSM."""
        with self._lock:
            snap = self.intake.open_session(session_id, station_code, calib_version=calib_version)
            if session_id not in self._pipelines:
                self._pipelines[session_id] = _SessionPipelineState(
                    session_id=session_id,
                    station_code=station_code,
                    lexer=BulletinTokenLexer(config=self._lexer_config),
                    fsm=WeatherBulletinFsm(),
                )
            return snap

    def rebind_session(self, session_id: str) -> SessionStatusSnapshot:
        """Rebind a stale session onto the active station calibration and reset its parsers."""
        with self._lock:
            snap = self.intake.rebind_session_to_active_calibration(session_id)
            pipe = self._pipelines.get(session_id)
            if pipe is not None:
                pipe.lexer.reset()
                pipe.fsm.reset()
                pipe.stale_isolated = False
            return snap

    @staticmethod
    def _retract_verdict(decision: ReleaseDecision) -> ReleaseDecision | None:
        """Build the explicit RETTRACT verdict carried alongside a tail decision."""
        retract_records = tuple(
            change
            for change in decision.changes
            if change.change_type == AlertChangeKind.RETRACT.value
        )
        if not retract_records:
            return None
        return ReleaseDecision(
            action=ReleaseAction.RETRACT_EARLY_EMISSION,
            bulletin_id=decision.bulletin_id,
            station_code=decision.station_code,
            calib_version=decision.calib_version,
            effective_severity=retract_records[-1].severity,
            detail=(
                f"Recalled {len(retract_records)} early emission(s) "
                "invalidated by the tail verdict"
            ),
            changes=retract_records,
        )

    def _persist_alert_changes(
        self,
        changes: list[AlertChangeRecord] | tuple[AlertChangeRecord, ...],
    ) -> tuple[AlertChangeRecord, ...]:
        """Persist one report's ordered alert changes in a single WAL transaction."""
        if not changes:
            return ()
        return self.wal.append_alert_changes(changes)

    def process_chunk(
        self,
        session_id: str,
        chunk: bytes | bytearray | memoryview,
        eof: bool = False,
    ) -> ChunkProcessReport:
        """Feed one raw byte chunk through the full incremental parsing and arbitration pipeline."""
        with self._lock:
            pipe = self._pipelines.get(session_id)
            if pipe is None:
                raise RuntimeError(f"Session {session_id} has not been opened")

            if chunk:
                self.intake.enqueue_chunk(session_id, chunk)
            drain = self.intake.drain_decoded(session_id, eof=eof)

            early_events: list[EarlyEmissionEvent] = []
            decisions: list[ReleaseDecision] = []
            quarantined: list[QuarantineRecord] = []
            change_records: list[AlertChangeRecord] = []

            if drain.version_invalidated:
                fsm_snap = pipe.fsm.snapshot()
                if not pipe.stale_isolated and fsm_snap.phase != FsmPhase.IDLE:
                    qrec = self.quarantine.isolate_frame(
                        session_id=session_id,
                        station_code=drain.station_code,
                        calib_version=drain.bound_calib_version,
                        reason=QuarantineReason.STALE_CALIBRATION,
                        fault_code="STALE_PARTIAL_FRAME_ISOLATED",
                        byte_offset=drain.end_byte_offset,
                        char_offset=drain.end_char_offset,
                        raw_excerpt=f"phase={fsm_snap.phase.value}",
                        detail=(
                            f"Isolated uncommitted partial bulletin bound to {drain.bound_calib_version} "
                            f"after switch to {drain.active_calib_version}"
                        ),
                    )
                    quarantined.append(qrec)
                pipe.stale_isolated = True
                pipe.lexer.reset(preserve_offset=True)
                pipe.fsm.reset()
                isolation_decisions = self.policy.build_session_isolation_retractions(
                    session_id=session_id,
                    station_code=drain.station_code,
                    calib_version=drain.bound_calib_version,
                )
                decisions.extend(isolation_decisions)
                for isolation_decision in isolation_decisions:
                    change_records.extend(isolation_decision.changes)
                persisted_changes = self._persist_alert_changes(change_records)
                return ChunkProcessReport(
                    session_id=session_id,
                    station_code=drain.station_code,
                    bound_calib_version=drain.bound_calib_version,
                    consumed_bytes=0,
                    bom_stripped=False,
                    version_invalidated=True,
                    decode_fault_count=0,
                    decisions=tuple(decisions),
                    quarantined=tuple(quarantined),
                    alert_changes=tuple(persisted_changes),
                )

            tokens = pipe.lexer.feed(drain.text) if drain.text else []
            if eof:
                tokens.extend(pipe.lexer.flush())

            fsm_events = pipe.fsm.feed_tokens(tokens) if tokens else []
            if eof:
                fsm_events.extend(pipe.fsm.flush_eof(drain.end_char_offset))

            for ev in fsm_events:
                if ev.kind in {FsmEventKind.CELL_SEGMENT_READY, FsmEventKind.TRACK_SEGMENT_READY}:
                    dec = self.policy.evaluate_early_segment(
                        session_id=session_id,
                        station_code=drain.station_code,
                        bound_calib_version=drain.bound_calib_version,
                        event=ev,
                    )
                    decisions.append(dec)
                    change_records.extend(dec.changes)
                    if dec.action == ReleaseAction.EARLY_EMIT_TRACKING and dec.early_event is not None:
                        early_events.append(dec.early_event)
                elif ev.kind == FsmEventKind.BULLETIN_COMPLETE and ev.bulletin is not None:
                    dec = self.policy.arbitrate_complete_bulletin(
                        session_id=session_id,
                        station_code=drain.station_code,
                        bound_calib_version=drain.bound_calib_version,
                        bulletin=ev.bulletin,
                        byte_offset=drain.end_byte_offset,
                    )
                    decisions.append(dec)
                    change_records.extend(dec.changes)
                    retract_verdict = self._retract_verdict(dec)
                    if retract_verdict is not None:
                        decisions.append(retract_verdict)
                    if dec.action == ReleaseAction.QUARANTINED and dec.quarantine_id:
                        rows = self.wal.list_quarantined(station_code=drain.station_code, limit=5)
                        for row in rows:
                            if row.quarantine_id == dec.quarantine_id:
                                quarantined.append(row)
                                break
                elif ev.kind == FsmEventKind.FRAME_FAULT:
                    qrec = self.quarantine.isolate_fsm_fault(
                        session_id=session_id,
                        station_code=drain.station_code,
                        calib_version=drain.bound_calib_version,
                        event=ev,
                        byte_offset=drain.end_byte_offset,
                    )
                    quarantined.append(qrec)
                    retract_decision = self.policy.build_frame_fault_retraction(
                        session_id=session_id,
                        station_code=drain.station_code,
                        calib_version=drain.bound_calib_version,
                        event=ev,
                    )
                    if retract_decision is not None:
                        decisions.append(retract_decision)
                        change_records.extend(retract_decision.changes)

            persisted_changes = self._persist_alert_changes(change_records)
            return ChunkProcessReport(
                session_id=session_id,
                station_code=drain.station_code,
                bound_calib_version=drain.bound_calib_version,
                consumed_bytes=drain.consumed_bytes,
                bom_stripped=drain.bom_stripped,
                version_invalidated=False,
                decode_fault_count=len(drain.decode_faults),
                early_emissions=tuple(early_events),
                decisions=tuple(decisions),
                quarantined=tuple(quarantined),
                alert_changes=tuple(persisted_changes),
            )

    def process_wire_stream(
        self,
        session_id: str,
        station_code: str,
        chunks: Iterable[bytes],
        close_eof: bool = True,
    ) -> dict[str, Any]:
        """Process an iterable of raw byte chunks for a station session and summarize all outputs."""
        self.open_session(session_id, station_code)
        early_list: list[dict[str, Any]] = []
        decisions_list: list[dict[str, Any]] = []
        quarantined_list: list[dict[str, Any]] = []
        changes_list: list[dict[str, Any]] = []
        total_bytes = 0
        total_decode_faults = 0
        bom_stripped = False
        version_invalidated = False

        for chunk in chunks:
            rep = self.process_chunk(session_id, chunk, eof=False)
            total_bytes += rep.consumed_bytes
            total_decode_faults += rep.decode_fault_count
            bom_stripped = bom_stripped or rep.bom_stripped
            version_invalidated = version_invalidated or rep.version_invalidated
            early_list.extend(e.to_dict() for e in rep.early_emissions)
            decisions_list.extend(d.to_dict() for d in rep.decisions)
            quarantined_list.extend(q.to_dict() for q in rep.quarantined)
            changes_list.extend(c.to_dict() for c in rep.alert_changes)

        if close_eof:
            eof_rep = self.process_chunk(session_id, b"", eof=True)
            total_decode_faults += eof_rep.decode_fault_count
            version_invalidated = version_invalidated or eof_rep.version_invalidated
            early_list.extend(e.to_dict() for e in eof_rep.early_emissions)
            decisions_list.extend(d.to_dict() for d in eof_rep.decisions)
            quarantined_list.extend(q.to_dict() for q in eof_rep.quarantined)
            changes_list.extend(c.to_dict() for c in eof_rep.alert_changes)

        retractions_list = [
            change for change in changes_list
            if change.get("change_type") == AlertChangeKind.RETRACT.value
        ]
        return {
            "session_id": session_id,
            "station_code": station_code,
            "total_bytes": total_bytes,
            "bom_stripped": bom_stripped,
            "version_invalidated": version_invalidated,
            "decode_fault_count": total_decode_faults,
            "early_emissions": early_list,
            "decisions": decisions_list,
            "quarantined": quarantined_list,
            "alert_changes": changes_list,
            "retractions": retractions_list,
            "alert_change_count": len(changes_list),
            "retraction_count": len(retractions_list),
        }

    def replay_alert_ledger(
        self,
        station_code: str | None = None,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        """Replay the persisted alert change journal into the current duty-officer ledger."""
        return self.ledger_replayer.replay_dict(
            station_code=station_code, session_id=session_id
        )

    #: Concise alias for ledger replay.
    replay_ledger = replay_alert_ledger

    def replay_wire_stream(
        self,
        raw_stream: bytes,
        station_code: str = "Z9371",
        session_id: str | None = None,
        chunks: Iterable[bytes] | None = None,
        close_eof: bool = True,
    ) -> dict[str, Any]:
        """Replay a whole captured packet through the original intake entry and fold its changes.

        ``chunks`` defaults to the whole packet (整包回放); pass an iterable of
        slices to replay an arbitrary split through the identical entry path.
        """
        sid = session_id or f"ledger-replay-{uuid.uuid4().hex[:12]}"
        if chunks is None:
            chunks = [raw_stream]
        summary = self.process_wire_stream(
            session_id=sid,
            station_code=station_code,
            chunks=chunks,
            close_eof=close_eof,
        )
        ledger = self.replay_alert_ledger(station_code=station_code, session_id=sid)
        return {
            "ok": True,
            "session_id": sid,
            "station_code": station_code,
            "total_bytes": summary["total_bytes"],
            "alert_changes": summary["alert_changes"],
            "retractions": summary["retractions"],
            "retraction_count": summary["retraction_count"],
            "alert_change_count": summary["alert_change_count"],
            "decisions": summary["decisions"],
            "quarantined": summary["quarantined"],
            "ledger": ledger["ledger"],
            "effective_ledger": ledger["effective_ledger"],
        }

    #: Alias matching the natural "replay a wire capture" wording.
    replay_wire = replay_wire_stream

    def switch_station_calibration(
        self,
        profile: CalibrationProfile,
        expected_rev: int,
    ) -> CalibrationProfile:
        """Atomically publish a new radar calibration version with optimistic revision guard."""
        return self.wal.update_calibration_optimistic(profile, expected_rev=expected_rev)

    def rollback_station_calibration(
        self,
        station_code: str,
        target_calib_version: str,
        expected_rev: int,
    ) -> CalibrationProfile:
        """Roll back a station to a historical calibration version and invalidate stale sessions."""
        return self.wal.rollback_calibration(
            station_code, target_calib_version, expected_rev=expected_rev
        )

    @staticmethod
    def _canonical_signature(summary: dict[str, Any]) -> dict[str, Any]:
        quarantined_sig = [
            {
                "fault_code": q["fault_code"],
                "char_offset": q["char_offset"],
                "resync_offset": q["resync_offset"],
                "raw_excerpt": q["raw_excerpt"],
            }
            for q in summary["quarantined"]
        ]
        decisions_sig = [
            {
                "action": d["action"],
                "bulletin_id": d["bulletin_id"],
                "effective_severity": d["effective_severity"],
                "dedup_key": d["dedup_key"],
                "conflict_notes": d["conflict_notes"],
            }
            for d in summary["decisions"]
        ]
        early_sig = [
            {
                "bulletin_id": e["bulletin_id"],
                "segment_kind": e["segment_kind"],
                "payload": e["payload"],
            }
            for e in summary["early_emissions"]
        ]
        changes_sig = [
            {
                "change_type": c["change_type"],
                "bulletin_id": c["bulletin_id"],
                "segment_kind": c.get("segment_kind", ""),
                "severity": c.get("severity", ""),
                "reason_code": c.get("reason_code", ""),
                "payload": c.get("payload", {}),
            }
            for c in summary.get("alert_changes", [])
        ]
        return {
            "bom_stripped": summary["bom_stripped"],
            "decode_fault_count": summary["decode_fault_count"],
            "early_emissions": early_sig,
            "alert_changes": changes_sig,
            "decisions": decisions_sig,
            "quarantined": quarantined_sig,
        }

    @classmethod
    def verify_split_equivalence(
        cls,
        raw_stream: bytes,
        station_code: str = "Z9371",
        seed: int = 42,
    ) -> SplitEquivalenceReport:
        """Compare whole-stream, 1-byte-at-a-time, and random 1..17B chunking for exact equivalence."""
        rng = random.Random(seed)
        rand_chunks: list[bytes] = []
        pos = 0
        while pos < len(raw_stream):
            step = rng.randint(1, 17)
            rand_chunks.append(raw_stream[pos : pos + step])
            pos += step

        modes = {
            "whole": [raw_stream],
            "single_byte": [raw_stream[i : i + 1] for i in range(len(raw_stream))],
            "random_chunk": rand_chunks,
        }
        signatures: dict[str, dict[str, Any]] = {}
        for mode_name, chunks in modes.items():
            with tempfile.TemporaryDirectory() as tmpdir:
                pipeline = cls(data_dir=tmpdir)
                try:
                    summary = pipeline.process_wire_stream(
                        session_id=f"eq-{mode_name}",
                        station_code=station_code,
                        chunks=chunks,
                        close_eof=True,
                    )
                    signatures[mode_name] = cls._canonical_signature(summary)
                finally:
                    pipeline.close()

        whole_json = json.dumps(signatures["whole"], sort_keys=True, ensure_ascii=False)
        byte_json = json.dumps(signatures["single_byte"], sort_keys=True, ensure_ascii=False)
        rand_json = json.dumps(signatures["random_chunk"], sort_keys=True, ensure_ascii=False)

        change_signatures = {
            mode: sig["alert_changes"] for mode, sig in signatures.items()
        }
        change_whole_json = json.dumps(
            change_signatures["whole"], sort_keys=True, ensure_ascii=False
        )
        change_byte_json = json.dumps(
            change_signatures["single_byte"], sort_keys=True, ensure_ascii=False
        )
        change_rand_json = json.dumps(
            change_signatures["random_chunk"], sort_keys=True, ensure_ascii=False
        )
        alert_changes_equivalent = (
            change_whole_json == change_byte_json == change_rand_json
        )
        return SplitEquivalenceReport(
            equivalent=(whole_json == byte_json == rand_json),
            seed=seed,
            total_bytes=len(raw_stream),
            whole_signature=signatures["whole"],
            single_byte_signature=signatures["single_byte"],
            random_chunk_signature=signatures["random_chunk"],
            alert_changes_equivalent=alert_changes_equivalent,
            change_signatures=change_signatures,
        )


def build_sample_convective_stream() -> bytes:
    """Construct a realistic multi-frame convective radar wire stream with BOM, CJK, DMS, and noise."""
    bulletin_tracking = (
        "ZCZC 101\r\n"
        "WSCI40 ZBAA 080900\r\n"
        'MSG_ID=CN-Z9371-20261208-001;STATION=Z9371;LEVEL=BLUE;TITLE="郑州西南常规回波追踪 34°32′N 113°29′E"\r\n'
        'CELL{id=C01,az=220.0°,rng=35.0km,dbz=38.5,vil=14.2,top=7.5km,loc="新密东北"}\r\n'
        'TRACK{id=T01,dir=NE,spd=36.0km/h,eta=20min,zone="郑州西南"}\r\n'
        "NNNN\r\n"
    ).encode("utf-8")

    noise_burst = b"\xff\xfe\x80GARBAGE_LINE_DROP\r\n"

    bulletin_severe_hail = (
        "ZCZC 102\r\n"
        "WSCI40 ZBAA 080915\r\n"
        'MSG_ID=CN-Z9371-20261208-002;STATION=Z9371;LEVEL=RED;HAZARD=HAIL,TORNADO;'
        'TITLE="郑州新密冰雹龙卷红色预警 34°31′N 113°23′E ⛈️"\r\n'
        'NOTE="局地伴短时强降水与雷暴大风 \\"11级\\""\r\n'
        'CELL{id=C02,az=228.5°,rng=41.2km,dbz=66.5,vil=58.0,top=13.4km,'
        'lat=34°27′36″N,lon=113°21′36″E,loc="新密伏羲山",core={dbz=68.5,rot=21.0}}\r\n'
        'TRACK{id=T02,dir=ENE,spd=52.5km/h,eta=12min,zone="新密—郑州城区"}\r\n'
        "NNNN\r\n"
    ).encode("utf-8")

    bulletin_escalated = (
        "ZCZC 103\r\n"
        "WSCI40 ZBAA 080920\r\n"
        'MSG_ID=CN-Z9371-20261208-003;STATION=Z9371;LEVEL=BLUE;HAZARD=HAIL;'
        'TITLE="荥阳强回波突增实测"\r\n'
        'CELL{id=C03,az=285.0°,rng=28.0km,dbz=64.0,vil=55.5,top=12.8km,loc="荥阳广武"}\r\n'
        "NNNN\r\n"
    ).encode("utf-8")

    return b"\xef\xbb\xbf" + bulletin_tracking + noise_burst + bulletin_severe_hail + bulletin_escalated
