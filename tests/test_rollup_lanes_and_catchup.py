"""Rollup robustness: a brand that fell behind catches up a few days per run, each brand has its own time budget
and its statements are cancelled on the server when it runs out (or when the client loses the connection), the
rollup connection reads without row locks, and one brand's slow run never holds back the others."""

import threading
import time
from datetime import date, datetime, timedelta

import pytest

import aws_background  # noqa: F401  (loads pipeline.orchestration the way the app does: they import each other)
from pipeline import orchestration, rollups
from pipeline.state import IST

from tests.test_intent_phase2_phase3 import Conn, ScriptCursor

NOW = datetime(2026, 12, 7, 17, 0, tzinfo=IST)
OLD_MARK = datetime(2026, 11, 11, 0, 0, tzinfo=IST)
BACKLOG = [date(2026, 11, 10) + timedelta(days=i) for i in range(28)]   # 10 Nov .. 7 Dec, as BBB had


class LostConnection(Exception):
    errno = 2013


@pytest.fixture(autouse=True)
def _isolated(monkeypatch):
    monkeypatch.setenv("INTENT_ROLLUP_SKIP_UNCHANGED", "off")
    rollups._last_run.clear()
    original = rollups._ROLLUP_STAGES
    marks.clear()
    cancels.clear()
    monkeypatch.setattr(rollups, "_ensure_all_rollup_tables", lambda c, conn: None)
    monkeypatch.setattr(rollups, "update_pipeline_metadata_timestamp", lambda c, conn, key, value: marks.append(value))
    monkeypatch.setattr(rollups, "_cancel_server_query", lambda *a: cancels.append(a))
    monkeypatch.setattr(rollups, "_prepare_source", lambda c, conn, dates: rollups._DIRECT)
    yield
    rollups._ROLLUP_STAGES = original
    rollups._last_run.clear()


marks, cancels = [], []


def _cursor():
    return ScriptCursor(rows_for={"CONNECTION_ID()": [{"id": 4242}]})


def _run(monkeypatch, dates, stages, cursor=None):
    seen = []
    monkeypatch.setattr(rollups, "_determine_affected_dates", lambda c, now: (dates, OLD_MARK))

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW

    monkeypatch.setattr(rollups, "datetime", Clock)
    rollups._ROLLUP_STAGES = tuple((name, (lambda fn: lambda c, conn, d, s: (seen.append(list(d)), fn())[1])(fn))
                                   for name, fn in stages)
    cursor = cursor or _cursor()
    rollups.run_rollups_for_brand(2, "BBB", cursor, Conn())
    return seen, cursor


OK = [("a", lambda: None), ("b", lambda: None)]


# ---------------- catch-up ----------------

def test_a_long_backlog_is_worked_off_oldest_days_first(monkeypatch):
    seen, _ = _run(monkeypatch, BACKLOG, OK)
    assert seen[0] == BACKLOG[:3]                               # 10..12 Nov only
    # the watermark points at the start of 13 Nov (plus the overlap _determine_affected_dates subtracts)
    assert marks == [datetime(2026, 11, 13, 1, 0, tzinfo=IST)]
    next_start = (marks[0] - rollups.ROLLUP_OVERLAP).astimezone(IST).date()
    assert next_start == date(2026, 11, 13)


def test_a_normal_window_is_unchanged_and_moves_the_watermark_to_now(monkeypatch):
    seen, _ = _run(monkeypatch, BACKLOG[-2:], OK)
    assert seen[0] == BACKLOG[-2:]
    assert marks == [NOW]


def test_the_backlog_catches_up_and_ends_on_today(monkeypatch):
    remaining, runs = list(BACKLOG), 0
    while True:
        marks.clear()
        _run(monkeypatch, remaining, OK)
        runs += 1
        if marks[0] == NOW:
            break
        next_day = (marks[0] - rollups.ROLLUP_OVERLAP).astimezone(IST).date()
        remaining = [d for d in BACKLOG if d >= next_day]
    assert runs == 10        # 28 days, 3 per run (the last run takes the final day)


def test_a_failed_catch_up_run_does_not_move_the_watermark(monkeypatch):
    _run(monkeypatch, BACKLOG, [("a", lambda: (_ for _ in ()).throw(RuntimeError("boom")))])
    assert marks == []


# ---------------- isolation ----------------

def test_the_rollup_connection_reads_without_row_locks(monkeypatch):
    _, cursor = _run(monkeypatch, BACKLOG[-1:], OK)
    statements = [sql for sql, _ in cursor.calls]
    assert statements[0] == "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED"


def test_isolation_can_be_left_to_the_server(monkeypatch):
    monkeypatch.setattr(rollups, "ROLLUP_ISOLATION", "DEFAULT")
    _, cursor = _run(monkeypatch, BACKLOG[-1:], OK)
    assert not any("ISOLATION" in sql for sql, _ in cursor.calls)


# ---------------- per-brand time budget and server-side cancel ----------------

def test_a_run_out_of_time_is_cancelled_on_the_server_and_skips_the_rest(monkeypatch):
    monkeypatch.setattr(rollups, "ROLLUP_BRAND_TIMEOUT_S", 0.2)
    seen, _ = _run(monkeypatch, BACKLOG[-1:], [("slow", lambda: time.sleep(0.5)), ("next", lambda: None)])
    assert len(seen) == 1                                  # "next" never ran
    assert cancels and cancels[0][:3] == (2, "BBB", 4242)  # KILL QUERY on this brand's connection
    assert marks == []                                     # retried next run


def test_a_lost_connection_cancels_the_orphaned_statement_and_stops(monkeypatch):
    def lost():
        raise LostConnection("Lost connection to MySQL server during query")

    seen, _ = _run(monkeypatch, BACKLOG[-1:], [("copy", lost), ("next", lambda: None)])
    assert len(seen) == 1                                  # no retry, no further stage on a dead connection
    assert cancels and cancels[0][2] == 4242
    assert marks == []


def test_a_lost_connection_during_the_temp_copy_is_not_mistaken_for_missing_privileges(monkeypatch):
    monkeypatch.undo()   # the real _prepare_source
    monkeypatch.setattr(rollups, "_ensure_all_rollup_tables", lambda c, conn: None)
    monkeypatch.setattr(rollups, "update_pipeline_metadata_timestamp", lambda c, conn, key, value: marks.append(value))
    monkeypatch.setattr(rollups, "_cancel_server_query", lambda *a: cancels.append(a))
    monkeypatch.setenv("INTENT_ROLLUP_SKIP_UNCHANGED", "off")
    monkeypatch.setattr(rollups, "_temp_unavailable", False)
    cursor = ScriptCursor(rows_for={"CONNECTION_ID()": [{"id": 7}]},
                          fail_on={"CREATE TEMPORARY TABLE tmp_rollup_events": LostConnection("lost")})
    seen, _ = _run(monkeypatch, BACKLOG[-1:], OK, cursor)
    assert seen == []
    assert cancels and cancels[0][2] == 7
    assert rollups._temp_unavailable is False


# ---------------- lanes ----------------

def test_a_slow_brand_skips_its_own_slot_without_holding_back_the_others(monkeypatch):
    release = threading.Event()
    runs = []

    def fake_brand(mongo_id, db_name, job_id):
        runs.append(db_name)
        if db_name == "BBB":
            release.wait(5)

    monkeypatch.setattr(orchestration, "_process_mapped_brand", fake_brand)
    monkeypatch.setattr(orchestration, "_lanes", {})
    brands = {"bbb_shop": "BBB", "pts_shop": "PTS", "tmc_shop": "TMC"}

    first = orchestration.dispatch_brands(brands, "job-1", max_workers=3)
    for name in ("PTS", "TMC"):
        first[name].result(timeout=5)
    second = orchestration.dispatch_brands(brands, "job-2", max_workers=3)   # the next slot, BBB still busy
    assert sorted(second) == ["PTS", "TMC"]
    for future in second.values():
        future.result(timeout=5)
    release.set()
    first["BBB"].result(timeout=5)
    third = orchestration.dispatch_brands(brands, "job-3", max_workers=3)    # BBB free again
    assert sorted(third) == ["BBB", "PTS", "TMC"]
    for future in third.values():
        future.result(timeout=5)
    assert runs.count("BBB") == 2 and runs.count("PTS") == 3


def test_a_failing_brand_does_not_affect_the_others(monkeypatch):
    def fake_brand(mongo_id, db_name, job_id):
        if db_name == "BBB":
            raise RuntimeError("boom")

    monkeypatch.setattr(orchestration, "_process_mapped_brand", fake_brand)
    monkeypatch.setattr(orchestration, "_lanes", {})
    started = orchestration.dispatch_brands({"bbb_shop": "BBB", "pts_shop": "PTS"}, "job", max_workers=2)
    assert started["PTS"].result(timeout=5) is None
    with pytest.raises(RuntimeError):
        started["BBB"].result(timeout=5)


# ---------------- path stage: never sorts event_sequence in the sort buffer ----------------

def _path_cursor(has_index):
    return ScriptCursor(rows_for={"index_name = 'idx_session_start'": [{"n": 1 if has_index else 0}]})


def test_the_path_stage_reads_sessions_in_index_order_without_a_sort():
    cursor = _path_cursor(True)
    rollups._rollup_behavioral_path_daily(cursor, Conn(), [date(2026, 11, 11)])
    reads = [sql for sql, _ in cursor.calls if "event_sequence" in sql and "FROM intent_sessions" in sql]
    assert reads and all("FROM intent_sessions FORCE INDEX (idx_session_start)" in sql for sql in reads)


def test_the_path_stage_still_runs_where_the_index_does_not_exist():
    cursor = _path_cursor(False)
    rollups._rollup_behavioral_path_daily(cursor, Conn(), [date(2026, 11, 11)])
    reads = [sql for sql, _ in cursor.calls if "event_sequence" in sql and "FROM intent_sessions" in sql]
    assert reads and not any("FORCE INDEX" in sql for sql in reads)
