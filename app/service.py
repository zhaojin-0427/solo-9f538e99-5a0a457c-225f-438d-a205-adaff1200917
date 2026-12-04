"""Domain rules: derive the candidate sheet, analyse it, apply it atomically."""

from __future__ import annotations

import json
import sqlite3
from fractions import Fraction
from typing import Any, Iterable

from . import store
from .sync import Record, SyncAnalysis, analyze


def _fps_json(value: str | Fraction) -> int | float:
    fraction = Fraction(value)
    return int(fraction) if fraction.denominator == 1 else float(fraction)


class ApiError(Exception):
    def __init__(self, status_code: int, detail: Any):
        super().__init__(str(detail))
        self.status_code = status_code
        self.detail = detail


def master_or_error(connection) -> dict[str, Any]:
    master = store.master_asset(connection)
    if master is None:
        raise ApiError(
            409,
            {
                "error": "master_not_registered",
                "message": "register exactly one master asset before syncing",
            },
        )
    return master


def _recorded_asset_ids(records: list[dict[str, Any]]) -> set[int]:
    ids: set[int] = set()
    for record in records:
        ids.add(int(record["asset_a_id"]))
        ids.add(int(record["asset_b_id"]))
    return ids


def _check_assets(connection, records: list[dict[str, Any]]) -> None:
    master = master_or_error(connection)
    master_fps = Fraction(master["fps"])
    for asset_id in sorted(_recorded_asset_ids(records)):
        asset = store.find_asset(connection, asset_id)
        if asset is None:
            raise ApiError(
                422,
                {"error": "unknown_asset", "message": f"asset {asset_id} is not registered"},
            )
        if Fraction(asset["fps"]) != master_fps:
            raise ApiError(
                422,
                {
                    "error": "fps_mismatch",
                    "message": (
                        f"asset {asset['name']!r} runs at {_fps_json(asset['fps'])} fps "
                        f"but the master runs at {_fps_json(master_fps)} fps; clapper "
                        "records need footage at the same frame rate"
                    ),
                    "asset_id": asset_id,
                    "asset_fps": _fps_json(asset["fps"]),
                    "master_fps": _fps_json(master_fps),
                },
            )


def analyse(connection, records: list[dict[str, Any]]) -> SyncAnalysis:
    master = master_or_error(connection)
    return analyze(
        [Record.from_mapping(record) for record in records],
        master_asset_id=master["id"],
        asset_ids=store.all_asset_ids(connection),
    )


def candidate_records(
    connection, upserts: list[Any], deletes: list[str]
) -> list[dict[str, Any]]:
    """Published sheet + upserts − deletes, as the next batch would store it."""
    existing = {record["record_number"]: record for record in store.published_records(connection)}
    for number in deletes:
        if number not in existing:
            raise ApiError(
                422,
                {
                    "error": "unknown_record",
                    "message": f"record {number!r} is not in the published sheet",
                    "record_number": number,
                },
            )
        del existing[number]
    for record in upserts:
        existing[record.record_number] = {
            "record_number": record.record_number,
            "asset_a_id": record.asset_a_id,
            "frame_a": record.frame_a,
            "asset_b_id": record.asset_b_id,
            "frame_b": record.frame_b,
        }
    return [existing[number] for number in sorted(existing)]


def validate_candidate(
    connection,
    candidate: list[dict[str, Any]],
    batch_numbers: Iterable[str] = (),
) -> SyncAnalysis:
    """Reject a candidate sheet only when its clapper paths contradict each other.

    Assets that lose their path to the master are *not* rejected: a correction
    that removes a clapper still takes effect, and lookups for the now-unlinked
    asset answer ``409 asset_not_aligned``.
    """
    _check_assets(connection, candidate)
    analysis = analyse(connection, candidate)
    if not analysis.consistent:
        payload = analysis.conflict_payload(batch_numbers)
        raise ApiError(
            409,
            {
                "error": "sync_conflict",
                "message": (
                    "the batch was rejected as a whole: clapper records imply two "
                    "different offsets between the same assets; nothing was stored"
                ),
                **payload,
            },
        )
    return analysis


def newly_unaligned(connection, analysis: SyncAnalysis) -> list[int]:
    """Assets that had a master path in the published sheet but do not in the candidate."""
    before = analyse(connection, store.published_records(connection))
    previously = set(before.offsets)
    return sorted(previously - set(analysis.offsets))


def _pending_error(pending: dict[str, Any]) -> ApiError:
    return ApiError(
        409,
        {
            "error": "batch_pending",
            "message": "a batch is already awaiting review; apply or cancel it first",
            "batch_id": pending["id"],
        },
    )


def create_batch(connection, payload, apply: bool) -> dict[str, Any]:
    pending = store.pending_batch(connection)
    if pending is not None:
        raise _pending_error(pending)

    candidate = candidate_records(connection, payload.upserts, payload.deletes)
    analysis = validate_candidate(
        connection, candidate, {record.record_number for record in payload.upserts}
    )
    published_before = store.published_revision(connection)
    action = "update" if store.published_records(connection) else "create"

    try:
        with store.transaction(connection):
            # Re-check under the write lock: a concurrent submit may have won.
            pending = store.pending_batch(connection)
            if pending is not None:
                raise _pending_error(pending)
            revision = store.next_revision(connection)
            cursor = connection.execute(
                "INSERT INTO batches(revision, status, operations) VALUES (?, 'pending', ?)",
                (
                    revision,
                    json.dumps(
                        {
                            "upserts": [record.model_dump() for record in payload.upserts],
                            "deletes": payload.deletes,
                        },
                        ensure_ascii=False,
                    ),
                ),
            )
            batch_id = int(cursor.lastrowid)
            _insert_records(connection, batch_id, candidate)

            info: dict[str, Any] = {
                "batch_id": batch_id,
                "revision": revision,
                "action": action,
                "published_before": published_before,
                "upsert_count": len(payload.upserts),
                "delete_count": len(payload.deletes),
                "record_count": len(candidate),
                "analysis": analysis,
            }
            if apply:
                info["applied_at"] = _publish(connection, batch_id, revision)
    except sqlite3.IntegrityError as error:
        pending = store.pending_batch(connection)
        if pending is not None:
            raise _pending_error(pending) from error
        raise
    return info


def _insert_records(connection, batch_id: int, records: list[dict[str, Any]]) -> None:
    connection.executemany(
        "INSERT INTO clap_records(batch_id, record_number, asset_a_id, frame_a, "
        "asset_b_id, frame_b) VALUES (?, ?, ?, ?, ?, ?)",
        [
            (
                batch_id,
                record["record_number"],
                int(record["asset_a_id"]),
                int(record["frame_a"]),
                int(record["asset_b_id"]),
                int(record["frame_b"]),
            )
            for record in records
        ],
    )


def _publish(connection, batch_id: int, revision: int) -> str:
    now = connection.execute(
        "SELECT strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"
    ).fetchone()[0]
    connection.execute(
        "UPDATE batches SET status = 'applied', applied_at = ? WHERE id = ?",
        (now, batch_id),
    )
    connection.execute(
        "UPDATE state SET value = ? WHERE key = 'published_revision'",
        (str(revision),),
    )
    return str(now)


def apply_pending(connection, batch_id: int) -> dict[str, Any]:
    batch = store.find_batch(connection, batch_id)
    if batch is None:
        raise ApiError(404, {"error": "batch_not_found", "message": "no such batch"})
    if batch["status"] != "pending":
        raise ApiError(
            409,
            {
                "error": "batch_not_pending",
                "message": f"batch {batch_id} is {batch['status']}, it cannot be applied",
            },
        )

    candidate = store.batch_records(connection, batch_id)
    analysis = validate_candidate(connection, candidate)
    published_before = store.published_revision(connection)
    with store.transaction(connection):
        applied_at = _publish(connection, batch_id, batch["revision"])
    return {
        "batch_id": batch_id,
        "revision": batch["revision"],
        "published_before": published_before,
        "applied_at": applied_at,
        "analysis": analysis,
    }


def cancel_pending(connection, batch_id: int) -> dict[str, Any]:
    batch = store.find_batch(connection, batch_id)
    if batch is None:
        raise ApiError(404, {"error": "batch_not_found", "message": "no such batch"})
    if batch["status"] != "pending":
        raise ApiError(
            409,
            {
                "error": "batch_not_pending",
                "message": f"batch {batch_id} is {batch['status']}, it cannot be cancelled",
            },
        )
    with store.transaction(connection):
        now = connection.execute(
            "SELECT strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"
        ).fetchone()[0]
        connection.execute(
            "UPDATE batches SET status = 'cancelled', cancelled_at = ? WHERE id = ?",
            (now, batch_id),
        )
    return {"batch_id": batch_id, "revision": batch["revision"], "cancelled_at": str(now)}


def _unaligned_payload(connection, analysis: SyncAnalysis, asset_id: int) -> dict[str, Any]:
    asset = store.find_asset(connection, asset_id)
    return {
        "asset_id": asset_id,
        "asset_name": asset["name"] if asset else None,
        "reason": "no_path_to_master",
        "sync_path_record_numbers": analysis.paths.get(asset_id, []),
    }


def published_analysis(connection) -> tuple[SyncAnalysis, dict[str, Any] | None, int]:
    master = store.master_asset(connection)
    analysis = analyze(
        [Record.from_mapping(record) for record in store.published_records(connection)],
        master_asset_id=master["id"] if master else -1,
        asset_ids=store.all_asset_ids(connection),
    )
    return analysis, master, store.published_revision(connection)


def frame_lookup(connection, asset_id: int, local_frame: int) -> dict[str, Any]:
    """Convert a local frame to the master timeline using published records."""
    asset = store.find_asset(connection, asset_id)
    if asset is None:
        raise ApiError(
            404,
            {"error": "unknown_asset", "message": f"asset {asset_id} is not registered"},
        )

    analysis, master, revision = published_analysis(connection)

    if asset_id not in analysis.offsets:
        raise ApiError(
            409,
            {
                "error": "asset_not_aligned",
                "message": (
                    f"asset {asset['name']!r} has no clapper path to the master; "
                    "its local frame cannot be placed on the master timeline"
                ),
                "asset_id": asset_id,
                "asset_name": asset["name"],
                "local_frame": local_frame,
                "reason": (
                    "master_not_registered" if master is None else "no_path_to_master"
                ),
                "detail": _unaligned_payload(connection, analysis, asset_id),
                "known_offsets": analysis.offsets_payload(),
                "revision": revision,
            },
        )

    if asset["frame_count"] is not None and local_frame >= asset["frame_count"]:
        raise ApiError(
            422,
            {
                "error": "frame_out_of_range",
                "message": f"asset {asset['name']!r} has {asset['frame_count']} frames",
                "asset_id": asset_id,
                "local_frame": local_frame,
                "frame_count": asset["frame_count"],
            },
        )

    offset = analysis.offsets[asset_id]
    master_frame = local_frame + offset
    if master_frame < 0:
        raise ApiError(
            422,
            {
                "error": "frame_before_master_start",
                "message": (
                    "this frame maps to a negative master frame; the master "
                    "timeline starts at frame 0"
                ),
                "asset_id": asset_id,
                "local_frame": local_frame,
                "master_frame": master_frame,
                "offset_frames": offset,
            },
        )

    return {
        "asset_id": asset_id,
        "asset_name": asset["name"],
        "local_frame": local_frame,
        "master_frame": master_frame,
        "offset_frames": offset,
        "sync_path_record_numbers": analysis.paths.get(asset_id, []),
        "revision": revision,
    }
