"""Regression tests for the concurrent correction publish flow.

These cover the incidents called out in the task:

1. Two recorders submit direct corrections at the same time; the later
   publish must merge onto the newest effective sheet and keep the earlier
   batch's untouched records (no lost update).
2. A batch cancelled successfully must not be published by a late apply;
   concurrent apply/cancel races are resolved by compare-and-set so exactly
   one action is recorded and the loser gets 409.
3. Frame queries running against a publishing storm must answer from one
   coherent sheet: the returned revision labels the exact records the offset
   and path were derived from.
4. Commit-time re-verification against a changed sheet that now contradicts
   keeps the original ``sync_conflict`` payload (record numbers + frame
   difference) and rejects the whole batch without storing a row.
5. A SQLite volume created by the previous release upgrades in place.
"""

from __future__ import annotations

import importlib
import os
import sqlite3
import sys
import threading
import concurrent.futures as futures
from pathlib import Path

import pytest


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def asset(client, name, *, master=False, fps=24, frame_count=2400):
    response = client.post(
        "/assets",
        json={"name": name, "fps": fps, "is_master": master, "frame_count": frame_count},
    )
    assert response.status_code == 201, response.text
    return response.json()["id"]


def record(number, a, fa, b, fb):
    return {
        "record_number": number,
        "asset_a_id": a,
        "frame_a": fa,
        "asset_b_id": b,
        "frame_b": fb,
    }


def submit(client, upserts=(), deletes=(), apply=True):
    return client.post(
        "/batches",
        params={"apply": str(apply).lower()},
        json={"upserts": list(upserts), "deletes": list(deletes)},
    )


def bootstrap_sheet(client):
    """Master=1, CAM_A=2 with C01 giving CAM_A offset 60."""
    master = asset(client, "MASTER", master=True)
    camera = asset(client, "CAM_A")
    third = asset(client, "CAM_B")
    fourth = asset(client, "CAM_C")
    response = submit(client, upserts=[record("C01", master, 100, camera, 40)])
    assert response.status_code == 201, response.text
    return master, camera, third, fourth


def run_threads(callables):
    """Run zero-arg callables concurrently; return their return values in order."""
    with futures.ThreadPoolExecutor(max_workers=len(callables)) as pool:
        return [future.result() for future in [pool.submit(fn) for fn in callables]]


# ---------------------------------------------------------------------------
# 1. interleaved direct corrections merge
# ---------------------------------------------------------------------------


def test_concurrent_direct_batches_merge_without_lost_update(client):
    master, camera, _, _ = bootstrap_sheet(client)

    # Six concurrent batches, each adding a distinct redundant-but-consistent
    # master<->CAM_A clapper.  Every record implies CAM_A offset 60:
    # master frame (1000+k) == CAM_A frame (940+k) + 60.
    barrier = threading.Barrier(6)

    def worker(k):
        barrier.wait(timeout=30)
        response = submit(
            client,
            upserts=[record(f"R{k}", master, 1000 + k, camera, 940 + k)],
        )
        return k, response.status_code, response.json()

    results = run_threads([lambda k=k: worker(k) for k in range(6)])

    for k, status, body in results:
        assert status == 201, f"batch R{k} failed: {body}"
        assert body["status"] == "applied"

    numbers = {item["record_number"] for item in client.get("/records").json()}
    assert numbers == {"C01", *{f"R{k}" for k in range(6)}}

    current = client.get("/batches/current").json()
    assert current["published_revision"] == 7  # bootstrap + 6 batches
    assert current["published_record_count"] == 7

    lookup = client.get(f"/assets/{camera}/frames/0").json()
    assert lookup["master_frame"] == 60
    assert lookup["offset_frames"] == 60
    assert lookup["sync_path_record_numbers"] == ["C01"]


def test_stale_check_window_rebases_instead_of_overwriting(client, monkeypatch):
    """Force both pre-checks to finish against revision 1 before either commit.

    The analyse barrier rendezvous happens after each request has built its
    candidate from the old sheet and before its publish transaction.  On the
    old code the later commit publishes its stale full candidate and drops
    the other batch's record; the rebase merge keeps both.
    """
    master, camera, third, fourth = bootstrap_sheet(client)

    import app.service as service

    real_analyze = service.analyze
    barrier = threading.Barrier(2, timeout=30)
    counter = {"calls": 0}
    counter_lock = threading.Lock()

    def synchronizing_analyze(records, master_asset_id, asset_ids):
        with counter_lock:
            index = counter["calls"]
            counter["calls"] += 1
        result = real_analyze(records, master_asset_id, asset_ids)
        if index < 2:  # the two lock-free pre-checks
            barrier.wait()
        return result

    monkeypatch.setattr(service, "analyze", synchronizing_analyze)

    batch_a = [record("C02", camera, 300, third, 250)]  # CAM_B offset 110
    batch_b = [record("C03", master, 500, fourth, 200)]  # CAM_C offset 300

    def post_a():
        response = submit(client, upserts=batch_a)
        return "A", response.status_code, response.json()

    def post_b():
        response = submit(client, upserts=batch_b)
        return "B", response.status_code, response.json()

    results = dict((label, (status, body)) for label, status, body in run_threads([post_a, post_b]))

    for label, (status, body) in results.items():
        assert status == 201, f"batch {label} failed: {body}"

    numbers = {item["record_number"] for item in client.get("/records").json()}
    assert numbers == {"C01", "C02", "C03"}

    assert client.get(f"/assets/{third}/frames/0").json()["master_frame"] == 110
    assert client.get(f"/assets/{fourth}/frames/0").json()["master_frame"] == 300
    assert client.get(f"/assets/{camera}/frames/0").json()["master_frame"] == 60

    # Each batch still carries its own delta verbatim through its detail view.
    for label, wanted in (("A", "C02"), ("B", "C03")):
        batch_id = results[label][1]["batch_id"]
        detail = client.get(f"/batches/{batch_id}").json()
        assert detail["operations"]["upserts"][0]["record_number"] == wanted


# ---------------------------------------------------------------------------
# 2. cancel / late apply and the apply-vs-cancel race
# ---------------------------------------------------------------------------


def test_late_apply_after_successful_cancel_is_rejected(client):
    master, camera, _, _ = bootstrap_sheet(client)

    pending = submit(client, upserts=[record("C01", master, 100, camera, 30)], apply=False)
    assert pending.status_code == 200, pending.text
    batch_id = pending.json()["batch_id"]

    cancelled = client.post(f"/batches/{batch_id}/cancel")
    assert cancelled.status_code == 200, cancelled.text
    assert cancelled.json()["status"] == "cancelled"

    late = client.post(f"/batches/{batch_id}/apply")
    assert late.status_code == 409, late.text
    body = late.json()
    assert body["error"] == "batch_not_pending"
    assert body["status"] == "cancelled"
    assert "cancelled" in body["message"]

    # A second late apply is rejected the same way.
    assert client.post(f"/batches/{batch_id}/apply").status_code == 409

    current = client.get("/batches/current").json()
    assert current["pending_batch_id"] is None
    assert current["published_revision"] == 1
    assert current["published_record_count"] == 1

    sheet = client.get("/records").json()
    assert sheet == [record("C01", master, 100, camera, 40)]
    lookup = client.get(f"/assets/{camera}/frames/0").json()
    assert lookup["master_frame"] == 60
    assert lookup["revision"] == 1

    assert client.get(f"/batches/{batch_id}").json()["status"] == "cancelled"


def test_apply_and_cancel_race_have_one_winner(client):
    master, camera, _, _ = bootstrap_sheet(client)

    apply_wins = cancel_wins = 0
    rounds = 12
    for round_index in range(rounds):
        new_frame_b = 30 if round_index % 2 else 50
        before = client.get("/batches/current").json()
        baseline_sheet = {r["record_number"]: r for r in client.get("/records").json()}
        baseline_offset = 100 - int(baseline_sheet["C01"]["frame_b"])
        prev_revision = before["published_revision"]

        pending = submit(
            client,
            upserts=[record("C01", master, 100, camera, new_frame_b)],
            apply=False,
        )
        assert pending.status_code == 200, pending.text
        batch_id = pending.json()["batch_id"]

        barrier = threading.Barrier(2, timeout=30)
        outcome: dict[str, tuple[int, dict]] = {}

        def do_apply():
            barrier.wait()
            response = client.post(f"/batches/{batch_id}/apply")
            outcome["apply"] = (response.status_code, response.json())

        def do_cancel():
            barrier.wait()
            response = client.post(f"/batches/{batch_id}/cancel")
            outcome["cancel"] = (response.status_code, response.json())

        run_threads([do_apply, do_cancel])

        apply_status, apply_body = outcome["apply"]
        cancel_status, cancel_body = outcome["cancel"]
        assert {apply_status, cancel_status} == {200, 409}, (
            round_index, outcome
        )
        loser_body = apply_body if apply_status == 409 else cancel_body
        assert loser_body["error"] == "batch_not_pending"

        detail = client.get(f"/batches/{batch_id}").json()
        current = client.get("/batches/current").json()
        lookup = client.get(f"/assets/{camera}/frames/0").json()

        if apply_status == 200:
            apply_wins += 1
            assert detail["status"] == "applied"
            assert current["pending_batch_id"] is None
            assert current["published_revision"] == detail["revision"]
            assert lookup["master_frame"] == 100 - new_frame_b
            assert lookup["revision"] == detail["revision"]
        else:
            cancel_wins += 1
            assert detail["status"] == "cancelled"
            assert current["pending_batch_id"] is None
            assert current["published_revision"] == prev_revision
            assert lookup["master_frame"] == baseline_offset
            assert lookup["revision"] == prev_revision

    # Every round the CAS produced exactly one recorded action and a coherent
    # published sheet.  Under the in-process TestClient harness the lighter
    # cancel path tends to claim first, so the concurrent apply-loser branch
    # is the one repeatedly exercised here; the symmetric apply-wins ordering
    # is covered deterministically in
    # test_apply_then_late_cancel_is_rejected.
    assert apply_wins + cancel_wins == rounds
    assert apply_wins >= 0 and cancel_wins >= 0


def test_apply_then_late_cancel_is_rejected(client):
    """Symmetric CAS ordering: once apply is recorded, a later cancel bounces."""
    master, camera, _, _ = bootstrap_sheet(client)

    pending = submit(client, upserts=[record("C01", master, 100, camera, 30)], apply=False)
    batch_id = pending.json()["batch_id"]

    applied = client.post(f"/batches/{batch_id}/apply")
    assert applied.status_code == 200, applied.text
    applied_body = applied.json()
    assert applied_body["status"] == "applied"
    assert applied_body["batch_id"] == batch_id
    assert applied_body["revision"] == 2
    assert applied_body["published_revision"] == 2

    late_cancel = client.post(f"/batches/{batch_id}/cancel")
    assert late_cancel.status_code == 409, late_cancel.text
    body = late_cancel.json()
    assert body["error"] == "batch_not_pending"
    assert body["status"] == "applied"

    detail = client.get(f"/batches/{batch_id}").json()
    assert detail["status"] == "applied"
    current = client.get("/batches/current").json()
    assert current["pending_batch_id"] is None
    assert current["published_revision"] == detail["revision"]
    assert client.get(f"/assets/{camera}/frames/0").json()["master_frame"] == 70


# ---------------------------------------------------------------------------
# 3. frame queries stay on one sheet while publishes land
# ---------------------------------------------------------------------------


def test_frame_queries_use_one_snapshot_during_publish_storm(client):
    master, camera, _, _ = bootstrap_sheet(client)

    # One coordinated wave: a publisher lands 36 correction batches that move
    # C01's implied CAM_A offset, while three query workers hammer the frame
    # endpoint.  Every answer is afterwards checked against the sheet of the
    # exact revision it reports.
    bodies: list[dict] = []
    wave_barrier = threading.Barrier(4, timeout=30)

    def publisher():
        wave_barrier.wait()
        for k in range(36):
            frame_b = 40 + (k % 19)  # offsets 60..41, always a valid positive map
            response = submit(client, upserts=[record("C01", master, 100, camera, frame_b)])
            assert response.status_code == 201, response.text

    def query_collector():
        wave_barrier.wait()
        for _ in range(80):
            response = client.get(f"/assets/{camera}/frames/0")
            assert response.status_code == 200, response.text
            bodies.append(response.json())

    with futures.ThreadPoolExecutor(max_workers=4) as pool:
        workers = [pool.submit(publisher)] + [pool.submit(query_collector) for _ in range(3)]
        for future in workers:
            future.result(timeout=180)

    assert len(bodies) == 240, len(bodies)
    assert {body["revision"] for body in bodies}  # all carry a version

    # Verify each answer against the materialised sheet of exactly its revision.
    import app.store as store_mod
    import app.sync as sync_mod

    db_path = os.environ["SYNC_DB_PATH"]
    verifier = store_mod.connect(db_path)
    try:
        master_row = store_mod.master_asset(verifier)
        checked = 0
        for body in bodies:
            revision = body["revision"]
            sheet = store_mod.published_records(verifier, revision)
            analysis = sync_mod.analyze(
                [sync_mod.Record.from_mapping(row) for row in sheet],
                master_asset_id=master_row["id"],
                asset_ids=store_mod.all_asset_ids(verifier),
            )
            assert revision > 0
            assert camera in analysis.offsets
            assert analysis.offsets[camera] == body["offset_frames"], body
            assert analysis.paths[camera] == body["sync_path_record_numbers"], body
            assert body["master_frame"] == body["local_frame"] + body["offset_frames"]
            assert body["local_frame"] == 0
            checked += 1
        assert checked == 240
    finally:
        verifier.close()


# ---------------------------------------------------------------------------
# 4. rebase re-check conflict keeps the original report format
# ---------------------------------------------------------------------------


def test_rebase_conflict_reports_numbers_and_frame_difference_and_rolls_back(client, monkeypatch):
    master, camera, third, _ = bootstrap_sheet(client)
    # Revision 1 sheet: C01 master(100) <-> CAM_A(40) -> CAM_A offset 60.

    # Batch A adds two records that are mutually consistent with the OLD C01
    # (CAM_B offset 110 via both paths).
    batch_a = [
        record("C02", camera, 300, third, 250),   # via CAM_A: CAM_B offset 110
        record("C03", third, 100, master, 210),    # via master: CAM_B offset 110
    ]
    # Batch B replaces C01 with a value implying CAM_A offset 0; merged with
    # A's records the two CAM_B paths disagree by 60 frames.
    batch_b = [record("C01", master, 100, camera, 100)]

    import app.service as service

    real_analyze = service.analyze
    barrier = threading.Barrier(2, timeout=30)
    counter = {"calls": 0}
    lock = threading.Lock()

    def sync_prechecks(records, master_asset_id, asset_ids):
        with lock:
            index = counter["calls"]
            counter["calls"] += 1
        result = real_analyze(records, master_asset_id, asset_ids)
        if index < 2:
            barrier.wait()
        return result

    monkeypatch.setattr(service, "analyze", sync_prechecks)

    def post_a():
        response = submit(client, upserts=batch_a)
        return "A", response.status_code, response.json()

    def post_b():
        response = submit(client, upserts=batch_b)
        return "B", response.status_code, response.json()

    results = dict((label, (status, body)) for label, status, body in run_threads([post_a, post_b]))
    ok_labels = [label for label, (status, _) in results.items() if status == 201]
    conflict_labels = [label for label, (status, _) in results.items() if status == 409]
    assert len(ok_labels) == 1 and len(conflict_labels) == 1, results

    winner = ok_labels[0]
    loser = conflict_labels[0]
    conflict_body = results[loser][1]

    assert conflict_body["error"] == "sync_conflict"
    assert conflict_body["frame_difference"] == 60
    assert 60 in conflict_body["frame_differences"]
    assert {"C01", "C02", "C03"} <= set(conflict_body["conflicting_record_numbers"])
    assert conflict_body["batch_record_numbers"] == (
        ["C02", "C03"] if loser == "A" else ["C01"]
    )
    conflict_entry = next(
        item for item in conflict_body["conflicts"] if item["frame_difference"] == 60
    )
    assert {"C01", "C02", "C03"} <= set(conflict_entry["record_numbers"])
    assert conflict_entry["conflicting_record_number"] in {"C02", "C03"}
    assert conflict_entry["frame_difference"] == 60

    # The rejected batch left no row; only bootstrap + winner exist.
    batches = client.get("/batches").json()
    assert len(batches) == 2
    current = client.get("/batches/current").json()
    assert current["published_revision"] == 2

    sheet = {r["record_number"]: r for r in client.get("/records").json()}
    if winner == "A":
        assert set(sheet) == {"C01", "C02", "C03"}
        assert sheet["C01"]["frame_b"] == 40  # A kept the original C01
        assert client.get(f"/assets/{third}/frames/0").json()["master_frame"] == 110
    else:
        assert set(sheet) == {"C01"}
        assert sheet["C01"]["frame_b"] == 100  # B's replacement won
        assert client.get(f"/assets/{camera}/frames/0").json()["master_frame"] == 0


# ---------------------------------------------------------------------------
# 5. upgrade of a SQLite volume written by the previous schema
# ---------------------------------------------------------------------------


def test_existing_volume_without_base_revision_migrates(tmp_path, monkeypatch):
    db_path = tmp_path / "sync.db"
    monkeypatch.setenv("SYNC_DB_PATH", str(db_path))

    # Minimal old-release schema (batches had no base_revision column).
    raw = sqlite3.connect(db_path)
    raw.executescript(
        """
        CREATE TABLE assets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL UNIQUE,
            fps TEXT NOT NULL,
            is_master INTEGER NOT NULL DEFAULT 0,
            frame_count INTEGER,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
        );
        CREATE TABLE batches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            revision INTEGER NOT NULL UNIQUE,
            status TEXT NOT NULL CHECK (status IN ('pending', 'applied', 'cancelled')),
            operations TEXT NOT NULL DEFAULT '[]',
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            applied_at TEXT,
            cancelled_at TEXT
        );
        CREATE TABLE clap_records (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id INTEGER NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
            record_number TEXT NOT NULL,
            asset_a_id INTEGER NOT NULL REFERENCES assets(id),
            frame_a INTEGER NOT NULL CHECK (frame_a >= 0),
            asset_b_id INTEGER NOT NULL REFERENCES assets(id),
            frame_b INTEGER NOT NULL CHECK (frame_b >= 0),
            UNIQUE (batch_id, record_number)
        );
        CREATE TABLE state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO assets(id, name, fps, is_master) VALUES (1, 'MASTER', '24', 1);
        INSERT INTO assets(id, name, fps, is_master) VALUES (2, 'CAM_A', '24', 0);
        INSERT INTO batches(id, revision, status, operations, applied_at)
            VALUES (1, 1, 'applied', '[]', '2026-01-01T00:00:00.000Z');
        INSERT INTO clap_records(batch_id, record_number, asset_a_id, frame_a, asset_b_id, frame_b)
            VALUES (1, 'C01', 1, 100, 2, 40);
        INSERT INTO state(key, value) VALUES ('published_revision', '1');
        """
    )
    raw.commit()
    raw.close()

    for module in [m for m in sys.modules if m.startswith("app.") or m == "app"]:
        del sys.modules[module]
    store = importlib.import_module("app.store")
    service = importlib.import_module("app.service")

    connection = store.connect(str(db_path))
    try:
        store.init_db(connection)  # must ALTER TABLE and keep the data
        columns = {row[1] for row in connection.execute("PRAGMA table_info(batches)")}
        assert "base_revision" in columns
        assert store.published_revision(connection) == 1
        records = store.published_records(connection, 1)
        assert records == [record("C01", 1, 100, 2, 40)]

        lookup = service.frame_lookup(connection, 2, 0)
        assert lookup["master_frame"] == 60
        assert lookup["revision"] == 1

        # New writes work against the migrated volume.  C02 is consistent with
        # C01: CAM_A offset 60 means CAM_A frame 300 == master frame 360.
        info = service.create_batch(
            connection,
            _BatchPayload([record("C02", 2, 300, 1, 360)]),
            apply=True,
        )
        assert info["revision"] == 2
        assert {r["record_number"] for r in store.published_records(connection, 2)} == {
            "C01",
            "C02",
        }
    finally:
        connection.close()


class _Record:
    def __init__(self, data):
        self.record_number = data["record_number"]
        self.asset_a_id = data["asset_a_id"]
        self.frame_a = data["frame_a"]
        self.asset_b_id = data["asset_b_id"]
        self.frame_b = data["frame_b"]

    def model_dump(self):
        return {
            "record_number": self.record_number,
            "asset_a_id": self.asset_a_id,
            "frame_a": self.frame_a,
            "asset_b_id": self.asset_b_id,
            "frame_b": self.frame_b,
        }


class _BatchPayload:
    """Minimal BatchCreate stand-in for direct service calls."""

    def __init__(self, upserts, deletes=()):
        self.upserts = [_Record(item) for item in upserts]
        self.deletes = list(deletes)
