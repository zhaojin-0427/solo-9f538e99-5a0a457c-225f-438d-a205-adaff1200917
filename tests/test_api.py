"""End-to-end API tests (run against a temporary SQLite file)."""

from __future__ import annotations

import importlib
import os
import sys
import tempfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db = tmp_path / "sync.db"
    monkeypatch.setenv("SYNC_DB_PATH", str(db))
    for module in [m for m in sys.modules if m.startswith("app.") or m == "app"]:
        del sys.modules[module]
    main = importlib.import_module("app.main")
    with TestClient(main.app) as test_client:
        yield test_client


def asset(client, name, *, master=False, fps=24, frame_count=None):
    response = client.post(
        "/assets",
        json={"name": name, "fps": fps, "is_master": master, "frame_count": frame_count},
    )
    assert response.status_code == 201, response.text
    return response.json()["id"]


def batch(client, upserts=(), deletes=(), apply=True):
    return client.post(
        "/batches",
        params={"apply": str(apply).lower()},
        json={"upserts": list(upserts), "deletes": list(deletes)},
    )


def record(number, a, fa, b, fb):
    return {
        "record_number": number,
        "asset_a_id": a,
        "frame_a": fa,
        "asset_b_id": b,
        "frame_b": fb,
    }


@pytest.fixture()
def three_assets(client):
    master = asset(client, "MASTER", master=True, frame_count=2400)
    camera = asset(client, "CAM_A", frame_count=2400)
    second = asset(client, "CAM_B", frame_count=2400)
    return master, camera, second


def bootstrap(client, master, camera):
    response = batch(
        client,
        upserts=[record("C01", master, 100, camera, 40)],
    )
    assert response.status_code == 201, response.text


def test_master_frame_zero_and_offset(client, three_assets):
    master, camera, _ = three_assets
    bootstrap(client, master, camera)

    assert client.get(f"/assets/{master}/frames/0").json()["master_frame"] == 0

    # CAM_A frame 40 == master 100, so offset = 60
    result = client.get(f"/assets/{camera}/frames/0")
    assert result.status_code == 200
    assert result.json()["master_frame"] == 60
    assert result.json()["offset_frames"] == 60
    assert result.json()["sync_path_record_numbers"] == ["C01"]


def test_two_hop_path(client, three_assets):
    master, camera, second = three_assets
    response = batch(
        client,
        upserts=[
            record("C01", master, 100, camera, 40),
            record("C02", camera, 300, second, 250),
        ],
    )
    assert response.status_code == 201, response.text

    # CAM_B 250 == CAM_A 300 == master 360; offset = 110
    result = client.get(f"/assets/{second}/frames/0")
    assert result.json()["master_frame"] == 110
    assert result.json()["sync_path_record_numbers"] == ["C01", "C02"]


def test_conflict_rejects_whole_batch(client, three_assets):
    master, camera, second = three_assets
    bootstrap(client, master, camera)

    response = batch(
        client,
        upserts=[
            record("C02", second, 0, master, 100),  # wants offset 100
            record("C03", second, 0, camera, 0),  # via CAM_A wants offset 60
        ],
    )
    assert response.status_code == 409, response.text
    body = response.json()
    assert body["error"] == "sync_conflict"
    assert set(body["conflicting_record_numbers"]) >= {"C02", "C03"}
    assert sorted(body["batch_record_numbers"]) == ["C02", "C03"]
    assert body["frame_difference"] == 40

    # Nothing from the rejected batch exists; lookups still use the old sheet.
    assert client.get("/batches").json()[-1]["status"] == "applied"
    assert client.get("/records").json() == [record("C01", master, 100, camera, 40)]
    assert client.get(f"/assets/{second}/frames/0").status_code == 409


def test_conflict_inside_one_pending_batch_same_asset(client, three_assets):
    master, camera, second = three_assets
    bootstrap(client, master, camera)

    response = batch(
        client,
        upserts=[
            record("C02", second, 0, camera, 10),  # offset 70
            record("C03", second, 0, master, 250),  # offset 250 -> diff 180
        ],
    )
    assert response.status_code == 409
    body = response.json()
    assert body["frame_difference"] == 180
    assert {"C02", "C03"} <= set(body["conflicting_record_numbers"])
    conflict = body["conflicts"][0]
    assert conflict["conflicting_record_number"] in {"C02", "C03"}
    assert conflict["frame_difference"] == 180
    assert {"C02", "C03"} <= set(conflict["record_numbers"])
    # Both disagreeing paths include the pre-existing C01.
    assert "C01" in conflict["record_numbers"]


def test_pending_batch_keeps_old_lookups_until_applied(client, three_assets):
    master, camera, second = three_assets
    bootstrap(client, master, camera)

    pending = batch(
        client,
        upserts=[record("C01", master, 100, camera, 30)],  # offset becomes 70
        apply=False,
    )
    assert pending.status_code == 200, pending.text
    staged = {offset["asset_id"]: offset["offset_frames"] for offset in pending.json()["offsets"]}
    assert staged == {master: 0, camera: 70}

    # Old lookup still answers with the published offset 60.
    old = client.get(f"/assets/{camera}/frames/0").json()
    assert old["master_frame"] == 60
    assert old["revision"] == 1
    batch_id = pending.json()["batch_id"]

    applied = client.post(f"/batches/{batch_id}/apply")
    assert applied.status_code == 200, applied.text
    new = client.get(f"/assets/{camera}/frames/0").json()
    assert new["master_frame"] == 70
    assert new["revision"] == 2


def test_cancel_pending_keeps_published(client, three_assets):
    master, camera, second = three_assets
    bootstrap(client, master, camera)

    pending = batch(client, upserts=[record("C01", master, 100, camera, 30)], apply=False)
    batch_id = pending.json()["batch_id"]
    assert client.post(f"/batches/{batch_id}/cancel").status_code == 200
    assert client.get(f"/assets/{camera}/frames/0").json()["master_frame"] == 60
    assert client.get("/batches/current").json()["pending_batch_id"] is None


def test_only_one_pending_batch(client, three_assets):
    master, camera, second = three_assets
    bootstrap(client, master, camera)

    assert batch(client, upserts=[record("C02", second, 0, camera, 0)], apply=False).status_code == 200
    second_attempt = batch(client, upserts=[record("C03", second, 0, camera, 0)], apply=False)
    assert second_attempt.status_code == 409
    assert second_attempt.json()["error"] == "batch_pending"


def test_removing_clapper_loses_alignment(client, three_assets):
    master, camera, second = three_assets
    response = batch(
        client,
        upserts=[
            record("C01", master, 100, camera, 40),
            record("C02", camera, 300, second, 250),
        ],
    )
    assert response.status_code == 201
    assert client.get(f"/assets/{second}/frames/0").status_code == 200

    removal = batch(client, deletes=["C02"])
    assert removal.status_code == 201, removal.text
    assert removal.json()["unaligned_asset_ids"] == [second]

    lookup = client.get(f"/assets/{second}/frames/0")
    assert lookup.status_code == 409
    body = lookup.json()
    assert body["error"] == "asset_not_aligned"
    assert body["reason"] == "no_path_to_master"

    # CAM_A is still aligned.
    assert client.get(f"/assets/{camera}/frames/0").json()["master_frame"] == 60


def test_upsert_and_delete_in_one_batch(client, three_assets):
    master, camera, second = three_assets
    response = batch(
        client,
        upserts=[record("C01", master, 100, camera, 40)],
    )
    assert response.status_code == 201

    response = batch(
        client,
        upserts=[record("C02", camera, 300, second, 250)],
        deletes=["C01"],
    )
    assert response.status_code == 201, response.text
    # CAM_A no longer aligned (the only path went through C01).
    assert client.get(f"/assets/{camera}/frames/0").status_code == 409
    assert client.get(f"/assets/{second}/frames/0").status_code == 409
    assert client.get("/records").json() == [record("C02", camera, 300, second, 250)]


def test_fps_mismatch_rejected(client, three_assets):
    master, camera, _ = three_assets
    response = client.post(
        "/assets", json={"name": "CAM_60", "fps": 60, "is_master": False}
    )
    assert response.status_code == 422
    assert response.json()["detail"]["error"] == "fps_mismatch"


def test_second_master_rejected(client, three_assets):
    response = client.post(
        "/assets", json={"name": "MASTER2", "fps": 24, "is_master": True}
    )
    assert response.status_code == 409
    assert response.json()["detail"]["error"] == "master_exists"


def test_frame_before_master_start(client, three_assets):
    master, camera, _ = three_assets
    # master 100 == CAM_A 40 => offset +60; CAM_A can't be before master start.
    # Use the reverse direction: master frame 0 == CAM_A 0 => offset 0, then
    # frame before start needs a negative offset (master 100 == CAM_A 40 gives
    # positive offset). Build a negative case with CAM_A 200 == master 100.
    response = batch(client, upserts=[record("C01", master, 100, camera, 200)])
    assert response.status_code == 201
    assert client.get(f"/assets/{camera}/frames/0").status_code == 422
    body = client.get(f"/assets/{camera}/frames/0").json()
    assert body["error"] == "frame_before_master_start"
    assert client.get(f"/assets/{camera}/frames/100").json()["master_frame"] == 0


def test_frame_out_of_range(client, three_assets):
    master, camera, _ = three_assets
    bootstrap(client, master, camera)
    response = client.get(f"/assets/{camera}/frames/2400")
    assert response.status_code == 422
    assert response.json()["error"] == "frame_out_of_range"


def test_non_conflicting_redundancy_is_allowed(client, three_assets):
    master, camera, second = three_assets
    response = batch(
        client,
        upserts=[
            record("C01", master, 100, camera, 40),
            record("C02", camera, 40, master, 100),  # same constraint, reversed
            record("C03", master, 200, camera, 140),  # same offset again
        ],
    )
    assert response.status_code == 201, response.text
    assert client.get(f"/assets/{camera}/frames/0").json()["master_frame"] == 60


def test_conflict_never_partially_visible(client, three_assets):
    master, camera, second = three_assets
    bootstrap(client, master, camera)
    before_records = client.get("/records").json()
    before_revision = client.get("/batches/current").json()["published_revision"]

    # A batch that deletes C01 is applied even though it unaligns CAM_A:
    # losing alignment is a legitimate outcome of a correction.
    response = batch(
        client,
        upserts=[record("C02", second, 0, master, 100)],
        deletes=["C01"],
    )
    assert response.status_code == 201
    after = client.get("/batches/current").json()
    assert after["published_revision"] == before_revision + 1
    assert client.get(f"/assets/{camera}/frames/0").status_code == 409

    # A contradictory batch stores nothing: same revision, same sheet.
    revision = after["published_revision"]
    sheet = client.get("/records").json()
    conflict = batch(
        client,
        upserts=[
            record("C02", second, 0, master, 100),
            record("C03", second, 0, master, 110),
        ],
    )
    assert conflict.status_code == 409
    assert client.get("/batches/current").json()["published_revision"] == revision
    assert client.get("/records").json() == sheet
    assert len(client.get("/batches").json()) == before_revision + 1


def test_upsert_replaces_same_record_number(client, three_assets):
    master, camera, _ = three_assets
    batch(client, upserts=[record("C01", master, 100, camera, 40)])
    response = batch(client, upserts=[record("C01", master, 100, camera, 50)])
    assert response.status_code == 201
    assert client.get(f"/assets/{camera}/frames/0").json()["master_frame"] == 50
    assert len(client.get("/records").json()) == 1


def test_delete_unknown_record_rejected(client, three_assets):
    master, camera, _ = three_assets
    bootstrap(client, master, camera)
    response = batch(client, deletes=["NOPE"])
    assert response.status_code == 422
    assert response.json()["error"] == "unknown_record"


def test_duplicate_record_numbers_in_batch_rejected(client, three_assets):
    master, camera, _ = three_assets
    response = client.post(
        "/batches",
        json={
            "upserts": [
                record("C01", master, 0, camera, 0),
                record("C01", master, 0, camera, 1),
            ]
        },
    )
    assert response.status_code == 422


def test_same_asset_record_rejected(client, three_assets):
    master, camera, _ = three_assets
    response = client.post(
        "/batches", json={"upserts": [record("C01", master, 0, master, 5)]}
    )
    assert response.status_code == 422


def test_no_master_registered(client):
    camera = asset(client, "CAM_A", frame_count=100)
    response = batch(client, upserts=[record("C01", camera, 0, camera, 1)])
    assert response.status_code == 422  # same-asset rejection comes first
    lookup = client.get(f"/assets/{camera}/frames/0")
    assert lookup.status_code == 409
    assert lookup.json()["error"] == "asset_not_aligned"
    assert lookup.json()["reason"] == "master_not_registered"


def test_unknown_asset_in_batch(client, three_assets):
    master, camera, _ = three_assets
    response = batch(client, upserts=[record("C01", master, 0, 999, 0)])
    assert response.status_code == 422
    assert response.json()["error"] == "unknown_asset"


def test_openapi_generation(client):
    response = client.get("/openapi.json")
    assert response.status_code == 200
    paths = response.json()["paths"]
    assert "/batches" in paths
    assert "/assets/{asset_id}/frames/{local_frame}" in paths
    assert client.get("/docs").status_code == 200


def test_ntsc_fps_registration_and_lookup(client):
    master = asset(client, "MASTER", master=True, fps=23.976, frame_count=2400)
    camera = asset(client, "CAM_A", fps=23.976, frame_count=2400)
    shown = client.get(f"/assets/{master}").json()
    assert shown["fps"] == 23.976

    other_rate = client.post("/assets", json={"name": "CAM_25", "fps": 25})
    assert other_rate.status_code == 422
    assert other_rate.json()["detail"]["error"] == "fps_mismatch"

    response = batch(client, upserts=[record("C01", master, 480, camera, 120)])
    assert response.status_code == 201, response.text
    assert client.get(f"/assets/{camera}/frames/0").json()["master_frame"] == 360


def test_fractional_frame_rejected(client, three_assets):
    master, camera, _ = three_assets
    response = client.post(
        "/batches",
        json={
            "upserts": [
                {
                    "record_number": "C01",
                    "asset_a_id": master,
                    "frame_a": 10.5,
                    "asset_b_id": camera,
                    "frame_b": 0,
                }
            ]
        },
    )
    assert response.status_code == 422
