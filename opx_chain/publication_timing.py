"""Optional, bounded timing for a single option-chain publication attempt."""

from __future__ import annotations

from asyncio import CancelledError
from collections.abc import Callable, Iterator
from concurrent.futures import CancelledError as FutureCancelledError
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import perf_counter_ns

PHASES = (
    "combined_validation",
    "export_frame_preparation",
    "sidecar_artifacts",
    "dataset_write",
    "run_finalization",
    "csv_export",
    "iv_history_ingestion",
    "storage_serialization",
    "storage_readback_validation",
    "storage_publication",
)
_TAIL = "publication_tail"
_STORAGE_PHASES = frozenset(PHASES[-3:])
_COUNT_NAMES = ("row_count", "byte_count")
_STATUS_ORDER = ("completed", "failed", "cancelled")

__all__ = ["PHASES", "PublicationTimingEvent", "publication_observer"]


@dataclass(frozen=True)
class PublicationTimingEvent:  # pylint: disable=too-many-instance-attributes
    """One immutable operational observation, without source payloads."""

    run_id: str
    attempt_id: str
    chain_run_id: str | None
    phase: str
    status: str
    parent_phase: str | None = None
    started_ns: int | None = None
    finished_ns: int | None = None
    elapsed_ns: int = 0
    counts: tuple[tuple[str, int], ...] = ()
    timed_union_ns: int = 0
    unattributed_ns: int = 0
    schema_version: str = "1.0"


@dataclass(frozen=True)
class _Observer:
    callback: Callable[[PublicationTimingEvent], None]
    run_id: str
    attempt_id: str


@dataclass
class _Phase:
    started_ns: int
    finished_ns: int = 0
    elapsed_ns: int = 0
    status: str = "completed"
    counts: dict[str, int] = field(default_factory=dict)

    def record(self, start: int, finish: int, status: str, counts: dict[str, int]) -> None:
        """Aggregate disjoint segments such as sidecar writes around the dataset."""
        self.finished_ns = finish
        self.elapsed_ns += finish - start
        if _STATUS_ORDER.index(status) > _STATUS_ORDER.index(self.status):
            self.status = status
        for name in _COUNT_NAMES:
            value = counts.get(name)
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                self.counts[name] = self.counts.get(name, 0) + value


@dataclass
class _Attempt:
    observer: _Observer
    chain_run_id: str | None
    started_ns: int
    active_phase: str | None = None
    phases: dict[str, _Phase] = field(default_factory=dict)

    def event(self, phase: str, status: str, **facts) -> PublicationTimingEvent:
        """Bind a phase transition to this attempt's fixed identities."""
        return PublicationTimingEvent(
            run_id=self.observer.run_id,
            attempt_id=self.observer.attempt_id,
            chain_run_id=self.chain_run_id,
            phase=phase,
            status=status,
            **facts,
        )

    def events(self, finish: int, status: str) -> Iterator[PublicationTimingEvent]:
        """Yield ordered phase transitions followed by the attempt summary."""
        transitions: list[tuple[int, PublicationTimingEvent]] = []
        totals = dict.fromkeys(
            ("failed_phase_count", "cancelled_phase_count", "skipped_phase_count"), 0,
        )
        timed_union = 0
        for name in PHASES:
            parent = "dataset_write" if name in _STORAGE_PHASES else _TAIL
            phase = self.phases.get(name)
            if phase is None:
                totals["skipped_phase_count"] += 1
                transitions.append((finish, self.event(name, "skipped", parent_phase=parent)))
                continue
            if phase.status != "completed":
                totals[f"{phase.status}_phase_count"] += 1
            totals[name + "_ns"] = phase.elapsed_ns
            # Allowed outer segments never overlap. Children are inclusive in dataset_write.
            if parent == _TAIL:
                timed_union += phase.elapsed_ns
            transitions.extend((
                (phase.started_ns, self.event(
                    name, "started", parent_phase=parent, started_ns=phase.started_ns
                )),
                (phase.finished_ns, self.event(
                    name, phase.status, parent_phase=parent, started_ns=phase.started_ns,
                    finished_ns=phase.finished_ns, elapsed_ns=phase.elapsed_ns,
                    counts=tuple(phase.counts.items()),
                )),
            ))
        for _, event in sorted(transitions, key=lambda pair: pair[0]):
            yield event
        elapsed = finish - self.started_ns
        yield self.event(
            _TAIL, status, started_ns=self.started_ns, finished_ns=finish, elapsed_ns=elapsed,
            timed_union_ns=timed_union, unattributed_ns=elapsed - timed_union,
            counts=tuple(totals.items()),
        )


_OBSERVER: ContextVar[_Observer | None] = ContextVar("publication_observer", default=None)
_ATTEMPT: ContextVar[_Attempt | None] = ContextVar("publication_attempt", default=None)


def _failure_status(error: BaseException) -> str:
    cancellation = (
        KeyboardInterrupt, CancelledError, FutureCancelledError, GeneratorExit, SystemExit,
    )
    if isinstance(error, cancellation):
        return "cancelled"
    return "failed"


@contextmanager
def publication_observer(
    callback: Callable[[PublicationTimingEvent], None], *, run_id: str, attempt_id: str,
) -> Iterator[None]:
    """Observe attempts in this context, restoring any outer observer on exit."""
    observer_token = _OBSERVER.set(_Observer(callback, run_id, attempt_id))
    attempt_token = _ATTEMPT.set(None)
    try:
        yield
    finally:
        _ATTEMPT.reset(attempt_token)
        _OBSERVER.reset(observer_token)


@contextmanager
def publication_tail(chain_run_id: str | None) -> Iterator[None]:
    """Start timing after ticker acquisition; dispatch after publication work."""
    observer = _OBSERVER.get()
    if observer is None or _ATTEMPT.get() is not None:
        yield
        return
    attempt = _Attempt(observer, chain_run_id, perf_counter_ns())
    token = _ATTEMPT.set(attempt)
    status = "completed"
    try:
        yield
    except BaseException as error:
        status = _failure_status(error)
        raise
    finally:
        finish = perf_counter_ns()
        _ATTEMPT.reset(token)
        observer_token = _OBSERVER.set(None)
        try:
            for event in attempt.events(finish, status):
                try:
                    observer.callback(event)
                except (Exception, CancelledError):  # pylint: disable=broad-exception-caught
                    # An observer cannot change publication or its original exception.
                    pass
        finally:
            _OBSERVER.reset(observer_token)


@contextmanager
def publication_phase(name: str) -> Iterator[dict[str, int] | None]:
    """Time an operation only inside its assigned publication parent."""
    attempt = _ATTEMPT.get()
    parent = "dataset_write" if name in _STORAGE_PHASES else None
    if attempt is None or attempt.active_phase != parent or name not in PHASES:
        yield None
        return
    start = perf_counter_ns()
    phase = attempt.phases.setdefault(name, _Phase(start))
    counts: dict[str, int] = {}
    status = "completed"
    attempt.active_phase = name
    try:
        yield counts
    except BaseException as error:
        status = _failure_status(error)
        raise
    finally:
        attempt.active_phase = parent
        phase.record(start, perf_counter_ns(), status, counts)
