"""Domain rules: derive the candidate sheet, analyse it, apply it atomically."""

from __future__ import annotations

import json
import sqlite3
from fractions import Fraction
from typing import Any, Iterable, Mapping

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


def _record_to_mapping(record: Any) -> dict[str, Any]:
    """Normalise a ``RecordIn`` pydantic model or a stored operations dict."""
    if isinstance(record, dict):
        return {
            "record_number": str(record["record_number"]),
            "asset_a_id": int(record["asset_a_id"]),
            "frame_a": int(record["frame_a"]),
            "asset_b_id": int(record["asset_b_id"]),
            "frame_b": int(record["frame_b"]),
        }
    return {
        "record_number": str(record.record_number),
        "asset_a_id": int(record.asset_a_id),
        "frame_a": int(record.frame_a),
        "asset_b_id": int(record.asset_b_id),
        "frame_b": int(record.frame_b),
    }


def merge_records(
    existing: Mapping[str, dict[str, Any]],
    upserts: Iterable[Any],
    deletes: Iterable[str],
    *,
    strict_deletes: bool,
) -> list[dict[str, Any]]:
    """Apply a batch's delta (deletes first, then upserts) to a sheet.

    ``existing`` is keyed by ``record_number``.  The merge is the
    concurrency fix: when a batch is published after another batch already
    advanced the effective sheet, its delta is applied to the *new* sheet,
    so records written by the earlier batch and not touched here survive.

    At submission time a delete that is absent from the current sheet is a
    422 ``unknown_record`` (``strict_deletes=True``).  At commit-time rebase
    a delete whose target an intervening batch already removed is a no-op:
    the recorder's intent is already satisfied.
    """
    merged = {number: dict(record) for number, record in existing.items()}
    for number in deletes:
        if number not in merged:
            if strict_deletes:
                raise ApiError(
                    422,
                    {
                        "error": "unknown_record",
                        "message": f"record {number!r} is not in the published sheet",
                        "record_number": number,
                    },
                )
            continue
        del merged[number]
    for record in upserts:
        data = _record_to_mapping(record)
        merged[data["record_number"]] = data
    return [merged[number] for number in sorted(merged)]


def candidate_records(
    connection, upserts: list[Any], deletes: list[str]
) -> list[dict[str, Any]]:
    """Published sheet + upserts − deletes, as the next batch would store it."""
    existing = {record["record_number"]: record for record in store.published_records(connection)}
    return merge_records(existing, upserts, deletes, strict_deletes=True)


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


def _not_pending_error(batch_id: int, batch: dict[str, Any] | None) -> ApiError:
    status = batch["status"] if batch is not None else "missing"
    if status == "cancelled":
        message = f"batch {batch_id} was cancelled; a late apply cannot publish it"
    elif status == "applied":
        message = f"batch {batch_id} was already applied; the duplicate action is ignored"
    else:
        message = f"batch {batch_id} is {status}, it cannot be applied or cancelled"
    return ApiError(
        409,
        {
            "error": "batch_not_pending",
            "message": message,
            "batch_id": batch_id,
            "status": status,
        },
    )


def _now_utc(connection) -> str:
    return str(
        connection.execute(
            "SELECT strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"
        ).fetchone()[0]
    )


def _operations_payload(payload: Any) -> dict[str, Any]:
    return {
        "upserts": [record.model_dump() for record in payload.upserts],
        "deletes": payload.deletes,
    }


def create_batch(connection, payload, apply: bool) -> dict[str, Any]:
    # Fast path: the single-pending rule is enforced before any analysis.
    pending = store.pending_batch(connection)
    if pending is not None:
        raise _pending_error(pending)

    operations = _operations_payload(payload)
    upsert_numbers = {record.record_number for record in payload.upserts}

    # Lock-free parallel verification against the currently effective sheet.
    # Concurrent requests run this analysis at the same time; nothing is
    # written yet, so a contradiction here rejects the whole batch with no
    # trace.  The authoritative re-check happens again inside the publish
    # transaction after rebasing onto the newest sheet.
    candidate = candidate_records(connection, payload.upserts, payload.deletes)
    analysis = validate_candidate(connection, candidate, upsert_numbers)
    published_before = store.published_revision(connection)
    action = "update" if store.published_records(connection) else "create"

    if not apply:
        try:
            with store.transaction(connection):
                # Re-check under the write lock: a concurrent submit may have won.
                pending = store.pending_batch(connection)
                if pending is not None:
                    raise _pending_error(pending)
                revision = store.next_revision(connection)
                cursor = connection.execute(
                    "INSERT INTO batches(revision, base_revision, status, operations) "
                    "VALUES (?, ?, 'pending', ?)",
                    (
                        revision,
                        published_before,
                        json.dumps(operations, ensure_ascii=False),
                    ),
                )
                batch_id = int(cursor.lastrowid)
                _insert_records(connection, batch_id, candidate)
        except sqlite3.IntegrityError as error:
            pending = store.pending_batch(connection)
            if pending is not None:
                raise _pending_error(pending) from error
            raise
        return {
            "batch_id": batch_id,
            "revision": revision,
            "base_revision": published_before,
            "action": action,
            "published_before": published_before,
            "upsert_count": len(payload.upserts),
            "delete_count": len(payload.deletes),
            "record_count": len(candidate),
            "analysis": analysis,
        }

    # Direct publish: the expensive check above ran in parallel with other
    # requests.  Here the writer lock serialises only the short commit.  The
    # delta is rebased onto the sheet that is effective *now* and re-analysed;
    # whichever request reaches the lock first publishes first, and the later
    # one merges the earlier one's untouched records instead of clobbering them.
    try:
        with store.transaction(connection):
            pending = store.pending_batch(connection)
            if pending is not None:
                raise _pending_error(pending)

            current_revision = store.published_revision(connection)
            current_sheet = {
                record["record_number"]: record
                for record in store.published_records(connection, current_revision)
            }
            merged = merge_records(
                current_sheet,
                operations["upserts"],
                operations["deletes"],
                strict_deletes=False,
            )
            merged_analysis = validate_candidate(
                connection, merged, upsert_numbers
            )

            revision = store.next_revision(connection)
            applied_at = _now_utc(connection)
            cursor = connection.execute(
                "INSERT INTO batches(revision, base_revision, status, operations, "
                "applied_at) VALUES (?, ?, 'applied', ?, ?)",
                (
                    revision,
                    current_revision,
                    json.dumps(operations, ensure_ascii=False),
                    applied_at,
                ),
            )
            batch_id = int(cursor.lastrowid)
            _insert_records(connection, batch_id, merged)
            store.set_published_revision(connection, revision)
    except sqlite3.IntegrityError as error:
        pending = store.pending_batch(connection)
        if pending is not None:
            raise _pending_error(pending) from error
        raise

    return {
        "batch_id": batch_id,
        "revision": revision,
        "base_revision": published_before,
        "action": action,
        "published_before": current_revision,
        "upsert_count": len(payload.upserts),
        "delete_count": len(payload.deletes),
        "record_count": len(merged),
        "analysis": merged_analysis,
        "applied_at": applied_at,
        "rebased": current_revision != published_before,
    }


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


def _claim_pending(
    connection, batch_id: int, new_status: str, timestamp: str
) -> bool:
    """CAS a pending batch to ``applied``/``cancelled``.

    The guarded ``WHERE status = 'pending'`` is the only thing that decides
    an apply/cancel race: both actions may have passed their cheap pre-check,
    but only the transaction whose claim matches a row is first to be
    recorded; the other gets ``rowcount == 0`` and is rejected.
    """
    column = "applied_at" if new_status == "applied" else "cancelled_at"
    cursor = connection.execute(
        f"UPDATE batches SET status = ?, {column} = ? "
        "WHERE id = ? AND status = 'pending'",
        (new_status, timestamp, batch_id),
    )
    return cursor.rowcount == 1


def apply_pending(connection, batch_id: int) -> dict[str, Any]:
    batch = store.find_batch(connection, batch_id)
    if batch is None:
        raise ApiError(404, {"error": "batch_not_found", "message": "no such batch"})
    if batch["status"] != "pending":
        # Fast, friendly rejection for the sequential late-apply case
        # (e.g. apply arriving after a successful cancel).  The guarded claim
        # below closes the same race under real concurrency.
        raise _not_pending_error(batch_id, batch)

    upsert_numbers = {
        str(record["record_number"]) for record in batch["operations"]["upserts"]
    }
    published_before = store.published_revision(connection)

    with store.transaction(connection):
        applied_at = _now_utc(connection)
        if not _claim_pending(connection, batch_id, "applied", applied_at):
            raise _not_pending_error(batch_id, store.find_batch(connection, batch_id))

        # Rebase the stored delta onto the sheet that is effective at commit
        # time and re-verify it as a whole.  While a pending batch is open no
        # other submission is accepted, so this normally equals the sheet the
        # batch was previewed against; the merge also makes the claim safe if
        # that invariant ever changes.  A contradiction rolls back the claim
        # (the batch stays pending) and surfaces the original conflict format.
        current_revision = store.published_revision(connection)
        current_sheet = {
            record["record_number"]: record
            for record in store.published_records(connection, current_revision)
        }
        merged = merge_records(
            current_sheet,
            batch["operations"]["upserts"],
            batch["operations"]["deletes"],
            strict_deletes=False,
        )
        analysis = validate_candidate(connection, merged, upsert_numbers)

        store.set_published_revision(connection, batch["revision"])

    return {
        "batch_id": batch_id,
        "revision": batch["revision"],
        "base_revision": batch.get("base_revision", 0),
        "published_before": published_before,
        "applied_at": applied_at,
        "analysis": analysis,
    }


def cancel_pending(connection, batch_id: int) -> dict[str, Any]:
    batch = store.find_batch(connection, batch_id)
    if batch is None:
        raise ApiError(404, {"error": "batch_not_found", "message": "no such batch"})
    if batch["status"] != "pending":
        raise _not_pending_error(batch_id, batch)

    with store.transaction(connection):
        cancelled_at = _now_utc(connection)
        if not _claim_pending(connection, batch_id, "cancelled", cancelled_at):
            # An apply won the race and published the batch; the cancel is the
            # late action and is rejected.  No revision was touched by us.
            raise _not_pending_error(batch_id, store.find_batch(connection, batch_id))
    return {
        "batch_id": batch_id,
        "revision": batch["revision"],
        "cancelled_at": cancelled_at,
    }


def _unaligned_payload(connection, analysis: SyncAnalysis, asset_id: int) -> dict[str, Any]:
    asset = store.find_asset(connection, asset_id)
    return {
        "asset_id": asset_id,
        "asset_name": asset["name"] if asset else None,
        "reason": "no_path_to_master",
        "sync_path_record_numbers": analysis.paths.get(asset_id, []),
    }


def published_analysis(connection) -> tuple[SyncAnalysis, dict[str, Any] | None, int]:
    """Analyse one coherent published sheet.

    The revision, the record rows and the master asset are read inside one
    snapshot transaction, so the returned ``revision`` always labels exactly
    the sheet the offsets and paths were derived from — even when a publish
    commits while the query is running.
    """
    with store.read_snapshot(connection):
        master = store.master_asset(connection)
        revision = store.published_revision(connection)
        records = store.published_records(connection, revision)
        asset_ids = store.all_asset_ids(connection)
    analysis = analyze(
        [Record.from_mapping(record) for record in records],
        master_asset_id=master["id"] if master else -1,
        asset_ids=asset_ids,
    )
    return analysis, master, revision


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
