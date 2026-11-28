"""Offline controls for bounded, advisory publication timing."""

from asyncio import CancelledError

import pytest

from opx_chain import publication_timing as timing


def test_nested_and_split_spans_preserve_exact_timed_union(monkeypatch):
    """Split sidecar phases and nested storage phases must not double-count."""
    ticks = iter([100, 110, 120, 130, 135, 150, 160, 170, 180, 200])
    monkeypatch.setattr(timing, "perf_counter_ns", lambda: next(ticks))
    events = []
    with timing.publication_observer(events.append, run_id="run", attempt_id="attempt"):
        with timing.publication_tail("chain"):
            with timing.publication_phase("sidecar_artifacts") as counts:
                counts.update(byte_count=8, unrecognized_field=9000)
            with timing.publication_phase("dataset_write"):
                with timing.publication_phase("storage_serialization") as counts:
                    counts.update(byte_count=15)
            with timing.publication_phase("sidecar_artifacts") as counts:
                counts.update(byte_count=12, row_count=True)
            assert not events  # No observer runs inside publication work.

    tail = events[-1]
    assert (tail.phase, tail.status) == ("publication_tail", "completed")
    assert (tail.started_ns, tail.finished_ns, tail.elapsed_ns) == (100, 200, 100)
    assert (tail.timed_union_ns, tail.unattributed_ns) == (50, 50)
    assert dict(tail.counts) == {
        "failed_phase_count": 0, "cancelled_phase_count": 0, "skipped_phase_count": 7,
        "sidecar_artifacts_ns": 20, "dataset_write_ns": 30, "storage_serialization_ns": 15,
    }
    assert {(event.run_id, event.attempt_id, event.chain_run_id) for event in events} == {
        ("run", "attempt", "chain"),
    }
    completed = {item.phase: item for item in events if item.status == "completed"}
    sidecar = completed["sidecar_artifacts"]
    assert (sidecar.parent_phase, sidecar.started_ns, sidecar.finished_ns) == (
        "publication_tail", 110, 180,
    )
    assert dict(sidecar.counts) == {"byte_count": 20}
    assert completed["storage_serialization"].parent_phase == "dataset_write"
    assert dict(completed["storage_serialization"].counts) == {"byte_count": 15}


def test_every_span_emits_at_most_one_transition_pair():
    """Known parents, repeated segments, and reentrant callbacks stay bounded."""
    events = []

    def callback(event):
        events.append(event)
        with timing.publication_tail("not-a-new-attempt"):
            with timing.publication_phase("csv_export") as counts:
                assert counts is None

    with timing.publication_observer(callback, run_id="run", attempt_id="attempt"):
        with timing.publication_tail("chain"):
            with timing.publication_phase("storage_readback_validation") as counts:
                assert counts is None
            for name in timing.PHASES[:-3]:
                with timing.publication_phase(name):
                    if name == "dataset_write":
                        for child in timing.PHASES[-3:]:
                            with timing.publication_phase(child):
                                pass
            for _ in range(40):
                with timing.publication_phase("sidecar_artifacts"):
                    pass
    assert len(events) == 21
    assert all(event.schema_version == "1.0" for event in events)
    for name in timing.PHASES:
        assert [event.status for event in events if event.phase == name] == [
            "started", "completed",
        ]
    assert dict(events[-1].counts)["skipped_phase_count"] == 0


@pytest.mark.parametrize(("error_type", "status"), [
    (OSError, "failed"), (KeyboardInterrupt, "cancelled"), (CancelledError, "cancelled"),
])
@pytest.mark.parametrize("callback_error", [RuntimeError, CancelledError])
def test_observer_errors_do_not_replace_original_failure(error_type, status, callback_error):
    """Callback exceptions have no authority over the fetch outcome."""
    events = []

    def callback(event):
        events.append(event)
        raise callback_error("observer failure")

    original = error_type("private details")
    with timing.publication_observer(callback, run_id="run", attempt_id="attempt"):
        with pytest.raises(error_type) as captured:
            with timing.publication_tail("chain"):
                with timing.publication_phase("dataset_write"):
                    with timing.publication_phase("storage_serialization"):
                        raise original
    assert captured.value is original
    assert events[-1].status == status
    assert dict(events[-1].counts)[status + "_phase_count"] == 2
    assert "private details" not in repr(events)


def test_observer_cancellation_does_not_cancel_successful_work():
    """A callback-raised cancellation is not a cancellation of the fetch."""
    events = []

    def callback(event):
        events.append(event)
        raise CancelledError("observer cancelled")

    with timing.publication_observer(callback, run_id="run", attempt_id="attempt"):
        with timing.publication_tail("chain"):
            with timing.publication_phase("csv_export"):
                result = 42
    assert result == 42
    assert events[-1].status == "completed"


def test_no_clock_without_active_observer_and_context_is_restored(monkeypatch):
    """Nested observer bindings do not leak into outer or future attempts."""
    outer, inner = [], []
    with timing.publication_observer(outer.append, run_id="run", attempt_id="outer"):
        with timing.publication_observer(inner.append, run_id="run", attempt_id="inner"):
            with timing.publication_tail(None):
                pass
        with timing.publication_tail("chain"):
            pass
    assert {(event.attempt_id, event.chain_run_id) for event in inner} == {("inner", None)}
    assert {(event.attempt_id, event.chain_run_id) for event in outer} == {("outer", "chain")}

    def fail_if_called():
        pytest.fail("disabled timing must not read the clock")

    monkeypatch.setattr(timing, "perf_counter_ns", fail_if_called)
    with timing.publication_tail("untimed"):
        with timing.publication_phase("csv_export") as counts:
            assert counts is None
