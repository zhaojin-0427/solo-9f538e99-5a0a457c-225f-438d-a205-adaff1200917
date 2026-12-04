"""FastAPI application: asset registry, clapper batches, frame lookups, /docs."""

from __future__ import annotations

from contextlib import asynccontextmanager
from fractions import Fraction
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Path, Query
from fastapi.responses import JSONResponse

from . import models, service, store

DESCRIPTION = """
**剪辑对时服务** —— 用打板记录把各机位素材的本地帧换算到主时间线。

## 规则

* 每条打板记录写同一拍在两条素材里的帧号：`frame_a + offset_a == frame_b + offset_b`。
* 主素材固定 `offset = 0`，主素材首帧为 **第 0 帧**。
* 打板记录连成的路径决定每条素材的偏移；若两条对时路径给出不同偏移，整批退回。
* 允许一批增删打板记录；批次是增量（upserts + deletes），发布时按最新生效表合并。
* 暂存（待审）批次在核对期间**不影响**查询：查询始终使用已生效（published）的记录。
* 批次生效后，新查询按整批改后的记录换算。连不到主素材的素材查询返回 `409 asset_not_aligned`。

## 并发发布（两位场记同时改板）

* 直接发布（`apply=true`）的批次先各自**并行核对**；发布只在写事务内串行提交，
  并把本批增量**按最新生效表重新合并、重新核对**。
* 两笔都成功时，后发布的一批保留前一批已写入、而本批没有改动的记录；
  若重核发现对时矛盾，仍按原格式返回 `409 sync_conflict`（打板编号 + 帧差），整批不留。
* 待审批次的 `/apply` 与 `/cancel` 用状态条件更新（CAS）竞争：**先入账的一笔生效**，
  另一笔返回 `409 batch_not_pending`；撤销成功后的迟到批准不会发布该批。
* 帧查询在同一个读快照内取版号、打板路径与帧号，三者必定来自同一张生效表。

## 演示顺序

1. `POST /assets` 登记主素材（`is_master: true`）和其他同帧率素材。
2. `POST /batches?apply=true` 提交一批打板记录并立即生效；`apply=false` 只暂存待审，
   之后用 `POST /batches/{id}/apply` 或 `POST /batches/{id}/cancel` 处理。
3. 矛盾批次返回 `409 sync_conflict`，带冲突记录编号与帧差，整批不落库。
4. `GET /assets/{asset_id}/frames/{local_frame}` 查询本地帧在主时间线的帧号。
"""


@asynccontextmanager
async def lifespan(app: FastAPI):
    connection = store.connect()
    store.init_db(connection)
    connection.close()
    yield


app = FastAPI(
    title="Clark — 剪辑对时服务",
    summary="Clapper-board frame synchronisation on SQLite",
    description=DESCRIPTION,
    version="1.0.0",
    lifespan=lifespan,
    openapi_tags=[
        {"name": "assets", "description": "素材登记（主素材 + 同帧率素材）"},
        {"name": "batches", "description": "打板记录批次：整体提交、暂存、生效、撤回"},
        {"name": "frames", "description": "本地帧 → 主时间线帧"},
        {"name": "ops", "description": "健康检查与当前记录版本"},
    ],
)


def get_connection() -> Any:
    """One short-lived SQLite connection per request.

    FastAPI runs sync endpoints in a thread pool, so a request-scoped
    connection avoids sharing a connection between threads. WAL mode plus a
    single writer transaction keeps the published/draft switch atomic.
    """
    connection = store.connect()
    try:
        yield connection
    finally:
        connection.close()


Connection = Annotated[Any, Depends(get_connection)]


@app.exception_handler(service.ApiError)
async def api_error_handler(_request, exc: service.ApiError) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content=exc.detail)


def _record_out(record: dict[str, Any]) -> models.RecordOut:
    return models.RecordOut(
        record_number=record["record_number"],
        asset_a_id=record["asset_a_id"],
        frame_a=record["frame_a"],
        asset_b_id=record["asset_b_id"],
        frame_b=record["frame_b"],
    )


def _fps_json(value: Fraction) -> int | float:
    return int(value) if value.denominator == 1 else float(value)


def _asset_out(asset: dict[str, Any]) -> models.AssetOut:
    return models.AssetOut(
        id=asset["id"],
        name=asset["name"],
        fps=Fraction(asset["fps"]),
        is_master=bool(asset["is_master"]),
        frame_count=asset["frame_count"],
        created_at=asset["created_at"],
    )


def _batch_summary(batch: dict[str, Any]) -> models.BatchSummaryOut:
    operations = batch["operations"]
    return models.BatchSummaryOut(
        batch_id=batch["id"],
        revision=batch["revision"],
        base_revision=batch.get("base_revision", 0),
        status=batch["status"],
        upsert_count=len(operations.get("upserts", [])),
        delete_count=len(operations.get("deletes", [])),
        created_at=batch["created_at"],
        applied_at=batch["applied_at"],
        cancelled_at=batch["cancelled_at"],
    )


@app.get("/health", tags=["ops"], summary="Liveness probe")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/", include_in_schema=False)
def root() -> dict[str, str]:
    return {"docs": "/docs", "openapi": "/openapi.json"}


# ---------------------------------------------------------------- assets


@app.get(
    "/assets",
    tags=["assets"],
    summary="List registered assets",
    response_model=list[models.AssetOut],
)
def list_assets(connection: Connection):
    return [_asset_out(asset) for asset in store.list_assets(connection)]


@app.post(
    "/assets",
    tags=["assets"],
    summary="Register an asset (one master, other footage at the same fps)",
    response_model=models.AssetOut,
    status_code=201,
)
def create_asset(payload: models.AssetCreate, connection: Connection):
    if store.find_asset_by_name(connection, payload.name) is not None:
        raise HTTPException(
            status_code=409,
            detail={
                "error": "asset_exists",
                "message": f"asset {payload.name!r} already exists",
            },
        )

    master = store.master_asset(connection)
    if master is not None:
        master_fps = Fraction(master["fps"])
        if payload.is_master:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "master_exists",
                    "message": f"master asset {master['name']!r} is already registered",
                    "master_asset_id": master["id"],
                },
            )
        if payload.fps != master_fps:
            raise HTTPException(
                status_code=422,
                detail={
                    "error": "fps_mismatch",
                    "message": (
                        f"the master runs at {_fps_json(master_fps)} fps; register "
                        "footage at the same frame rate so offsets stay exact"
                    ),
                    "master_fps": _fps_json(master_fps),
                    "asset_fps": payload.fps_json(),
                },
            )

    with store.transaction(connection):
        cursor = connection.execute(
            "INSERT INTO assets(name, fps, is_master, frame_count) VALUES (?, ?, ?, ?)",
            (
                payload.name,
                str(payload.fps),
                1 if payload.is_master else 0,
                payload.frame_count,
            ),
        )
    return _asset_out(store.find_asset(connection, int(cursor.lastrowid)))


@app.get(
    "/assets/{asset_id}",
    tags=["assets"],
    summary="Get an asset",
    response_model=models.AssetOut,
)
def get_asset(asset_id: Annotated[int, Path(gt=0)], connection: Connection):
    asset = store.find_asset(connection, asset_id)
    if asset is None:
        raise HTTPException(status_code=404, detail={"error": "unknown_asset"})
    return _asset_out(asset)


# --------------------------------------------------------------- batches


@app.get(
    "/batches/current",
    tags=["batches"],
    summary="Published and pending record versions",
    response_model=models.RevisionInfoOut,
)
def current_versions(connection: Connection):
    with store.read_snapshot(connection):
        published = store.applied_batch(connection)
        pending = store.pending_batch(connection)
        published_revision = store.published_revision(connection)
        published_record_count = len(store.published_records(connection, published_revision))
        pending_record_count = (
            len(store.batch_records(connection, pending["id"])) if pending else None
        )
    return models.RevisionInfoOut(
        published_revision=published_revision,
        published_batch_id=published["id"] if published else None,
        published_record_count=published_record_count,
        pending_batch_id=pending["id"] if pending else None,
        pending_revision=pending["revision"] if pending else None,
        pending_record_count=pending_record_count,
    )


@app.get(
    "/batches",
    tags=["batches"],
    summary="List batches",
    response_model=list[models.BatchSummaryOut],
)
def list_batches(connection: Connection):
    return [_batch_summary(batch) for batch in store.list_batches(connection)]


@app.post(
    "/batches",
    tags=["batches"],
    summary="Submit one batch of clapper records (upserts + deletes)",
    status_code=201,
    responses={
        200: {"model": models.BatchPreviewOut, "description": "Stored as pending review"},
        201: {"model": models.BatchAppliedOut, "description": "Analysed and applied atomically"},
        409: {
            "model": models.BatchConflictOut,
            "description": "Whole batch rejected: contradicting paths",
        },
    },
)
def create_batch(
    payload: models.BatchCreate,
    connection: Connection,
    apply: Annotated[
        bool,
        Query(description="Apply immediately after analysis; false stores a pending batch"),
    ] = True,
):
    """Upserts create/replace records by `record_number`; deletes remove them.

    The resulting record set is analysed as a whole. Either every change in the
    batch is stored and (with `apply=true`) published, or none is. A pending
    batch is visible through `GET /batches/{id}` but never used by lookups.
    """
    info = service.create_batch(connection, payload, apply=apply)
    analysis = info["analysis"]

    if not apply:
        lost = service.newly_unaligned(connection, analysis)
        return JSONResponse(
            status_code=200,
            content=models.BatchPreviewOut(
                batch_id=info["batch_id"],
                action=info["action"],
                upserts=payload.upserts,
                deletes=payload.deletes,
                resulting_record_count=info["record_count"],
                removes_alignments=bool(lost),
                newly_unaligned_asset_ids=lost,
                unaligned_asset_ids=sorted(analysis.unaligned_asset_ids),
                offsets=analysis.offsets_payload(),
                sync_paths={str(k): v for k, v in analysis.paths.items()},
            ).model_dump(mode="json"),
        )

    return JSONResponse(
        status_code=201,
        content=models.BatchAppliedOut(
            batch_id=info["batch_id"],
            revision=info["revision"],
            base_revision=info.get("base_revision", info["published_before"]),
            rebased=info.get("rebased", False),
            status="applied",
            published_before=info["published_before"],
            published_revision=info["revision"],
            operation_counts={
                "upserts": info["upsert_count"],
                "deletes": info["delete_count"],
            },
            record_count=info["record_count"],
            offsets=analysis.offsets_payload(),
            unaligned_asset_ids=sorted(analysis.unaligned_asset_ids),
            applied_at=info["applied_at"],
        ).model_dump(mode="json"),
    )


@app.get(
    "/batches/{batch_id}",
    tags=["batches"],
    summary="Get a batch and its stored records",
)
def get_batch(batch_id: Annotated[int, Path(gt=0)], connection: Connection) -> dict[str, Any]:
    batch = store.find_batch(connection, batch_id)
    if batch is None:
        raise HTTPException(status_code=404, detail={"error": "batch_not_found"})
    return {
        **_batch_summary(batch).model_dump(mode="json"),
        "operations": batch["operations"],
        "records": [
            _record_out(record).model_dump(mode="json")
            for record in store.batch_records(connection, batch_id)
        ],
    }


@app.post(
    "/batches/{batch_id}/apply",
    tags=["batches"],
    summary="Apply a pending batch (whole batch, atomically)",
    response_model=models.BatchAppliedOut,
    responses={409: {"model": models.BatchConflictOut}},
)
def apply_batch(batch_id: Annotated[int, Path(gt=0)], connection: Connection):
    batch = store.find_batch(connection, batch_id)
    if batch is None:
        raise HTTPException(status_code=404, detail={"error": "batch_not_found"})
    operations = batch["operations"]
    info = service.apply_pending(connection, batch_id)
    batch = store.find_batch(connection, batch_id)
    return models.BatchAppliedOut(
        batch_id=batch_id,
        revision=info["revision"],
        base_revision=info.get("base_revision", batch.get("base_revision", 0)),
        rebased=False,
        status="applied",
        published_before=info["published_before"],
        published_revision=info["revision"],
        operation_counts={
            "upserts": len(operations.get("upserts", [])),
            "deletes": len(operations.get("deletes", [])),
        },
        record_count=len(store.batch_records(connection, batch_id)),
        offsets=info["analysis"].offsets_payload(),
        unaligned_asset_ids=sorted(info["analysis"].unaligned_asset_ids),
        applied_at=batch["applied_at"],
    )


@app.post(
    "/batches/{batch_id}/cancel",
    tags=["batches"],
    summary="Discard a pending batch",
)
def cancel_batch(
    batch_id: Annotated[int, Path(gt=0)], connection: Connection
) -> dict[str, Any]:
    info = service.cancel_pending(connection, batch_id)
    return {"batch_id": batch_id, "revision": info["revision"], "status": "cancelled"}


@app.get(
    "/records",
    tags=["batches"],
    summary="Published clapper records used by lookups",
    response_model=list[models.RecordOut],
)
def published_records(connection: Connection):
    return [_record_out(record) for record in store.published_records(connection)]


# ---------------------------------------------------------------- frames


@app.get(
    "/assets/{asset_id}/frames/{local_frame}",
    tags=["frames"],
    summary="Map a local frame onto the master timeline (master frame 0 = first frame)",
    response_model=models.FrameQueryOut,
    responses={
        409: {
            "model": models.UnalignedOut,
            "description": "Asset has no clapper path to the master",
        }
    },
)
def lookup_frame(
    asset_id: Annotated[int, Path(gt=0)],
    local_frame: Annotated[int, Path(ge=0, le=100_000_000)],
    connection: Connection,
):
    return service.frame_lookup(connection, asset_id, local_frame)


@app.get(
    "/assets/{asset_id}/offsets",
    tags=["frames"],
    summary="Published offset and clapper path for one asset",
)
def asset_offsets(
    asset_id: Annotated[int, Path(gt=0)], connection: Connection
) -> dict[str, Any]:
    asset = store.find_asset(connection, asset_id)
    if asset is None:
        raise HTTPException(status_code=404, detail={"error": "unknown_asset"})

    analysis, master, revision = service.published_analysis(connection)
    if asset_id not in analysis.offsets:
        return {
            "asset_id": asset_id,
            "asset_name": asset["name"],
            "aligned": False,
            "reason": "master_not_registered" if master is None else "no_path_to_master",
            "revision": revision,
        }
    return {
        "asset_id": asset_id,
        "asset_name": asset["name"],
        "aligned": True,
        "offset_frames": analysis.offsets[asset_id],
        "sync_path_record_numbers": analysis.paths.get(asset_id, []),
        "revision": revision,
    }


def create_app() -> FastAPI:
    return app
