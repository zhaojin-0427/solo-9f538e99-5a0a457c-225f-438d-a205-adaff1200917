"""Request and response models.

Frames are integers and 0-based.  A record states that local frame
``frame_a`` of asset A and local frame ``frame_b`` of asset B show the same
instant.  Assets must share the master frame rate; keeping the analysis in
frames makes offsets exact.
"""

from __future__ import annotations

from fractions import Fraction
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
    WithJsonSchema,
    field_validator,
    model_validator,
)

FrameNumber = Annotated[int, Field(ge=0, le=100_000_000)]


def _positive_fps(value: object) -> Fraction:
    """Accept both 24 and the real-world 23.976, keep an exact rational."""
    if isinstance(value, Fraction):
        fraction = value
    elif isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ValueError("fps must be a number")
    else:
        try:
            fraction = Fraction(str(value)) if isinstance(value, float) else Fraction(value)
        except (ValueError, ZeroDivisionError) as error:
            raise ValueError("fps must be a positive number") from error
    if fraction <= 0:
        raise ValueError("fps must be positive")
    if fraction > 240:
        raise ValueError("fps must not exceed 240")
    return fraction


def _fps_out(fps: Fraction) -> int | float:
    return int(fps) if fps.denominator == 1 else float(fps)


Fps = Annotated[
    Fraction,
    BeforeValidator(_positive_fps),
    PlainSerializer(_fps_out, return_type=int | float),
    WithJsonSchema(
        {
            "type": "number",
            "description": "Frame rate, e.g. 24, 25, 29.97 or 23.976",
        }
    ),
]


class AssetCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: Annotated[str, Field(min_length=1, max_length=200)]
    fps: Fps = Field(description="Frame rate, e.g. 24, 25, 29.97 or 23.976")
    frame_count: Annotated[int, Field(gt=0, le=100_000_000)] | None = None
    is_master: bool = False

    @field_validator("name")
    @classmethod
    def strip_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("name must not be blank")
        return value

    def fps_json(self) -> int | float:
        return _fps_out(self.fps)


class AssetOut(BaseModel):
    id: int
    name: str
    fps: Fps
    is_master: bool
    frame_count: int | None
    created_at: str


class RecordIn(BaseModel):
    """A clapper record for one clap across two assets."""

    model_config = ConfigDict(extra="forbid")

    record_number: Annotated[str, Field(min_length=1, max_length=50)]
    asset_a_id: Annotated[int, Field(gt=0)]
    frame_a: FrameNumber
    asset_b_id: Annotated[int, Field(gt=0)]
    frame_b: FrameNumber

    @field_validator("record_number")
    @classmethod
    def strip_number(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("record_number must not be blank")
        return value

    @field_validator("frame_a", "frame_b", mode="before")
    @classmethod
    def reject_float_frames(cls, value: object) -> object:
        """Frames are whole frames; a value like 12.5 would hide a bad clap."""
        if isinstance(value, float) and not value.is_integer():
            raise ValueError("frame numbers must be whole frames")
        return value

    @model_validator(mode="after")
    def distinct_assets(self) -> "RecordIn":
        if self.asset_a_id == self.asset_b_id:
            raise ValueError("a clapper record needs two distinct assets")
        return self


class RecordOut(BaseModel):
    record_number: str
    asset_a_id: int
    frame_a: int
    asset_b_id: int
    frame_b: int


class BatchCreate(BaseModel):
    """A batch of clapper records: full replacement or a delta.

    ``upserts`` create or replace records by ``record_number``.
    ``deletes`` remove records by ``record_number``.
    The resulting set is analysed as a whole; a contradicting batch is
    rejected as a whole.
    """

    model_config = ConfigDict(extra="forbid")

    upserts: list[RecordIn] = Field(default_factory=list)
    deletes: list[str] = Field(default_factory=list)

    @field_validator("deletes")
    @classmethod
    def strip_deletes(cls, values: list[str]) -> list[str]:
        cleaned = []
        for value in values:
            value = value.strip()
            if not value:
                raise ValueError("delete record numbers must not be blank")
            cleaned.append(value)
        return cleaned

    @model_validator(mode="after")
    def no_overlap(self) -> "BatchCreate":
        upsert_numbers = {record.record_number for record in self.upserts}
        if len(upsert_numbers) != len(self.upserts):
            raise ValueError("record numbers must be unique inside a batch")
        if upsert_numbers & set(self.deletes):
            raise ValueError("a record cannot be both upserted and deleted")
        return self


class BatchPreviewOut(BaseModel):
    batch_id: int
    action: Literal["create", "update"]
    upserts: list[RecordIn]
    deletes: list[str]
    resulting_record_count: int
    removes_alignments: bool
    newly_unaligned_asset_ids: list[int]
    unaligned_asset_ids: list[int]
    offsets: list[dict]
    sync_paths: dict[str, list[str]]


class BatchAppliedOut(BaseModel):
    batch_id: int
    revision: int
    base_revision: int = 0
    rebased: bool = False
    status: Literal["applied"]
    published_before: int
    published_revision: int
    operation_counts: dict[str, int]
    record_count: int
    offsets: list[dict]
    unaligned_asset_ids: list[int]
    applied_at: str


class BatchSummaryOut(BaseModel):
    batch_id: int
    revision: int
    base_revision: int = 0
    status: Literal["pending", "applied", "cancelled"]
    upsert_count: int
    delete_count: int
    created_at: str
    applied_at: str | None
    cancelled_at: str | None


class BatchConflictOut(BaseModel):
    """Whole batch rejected: every listed record participates in a disagreement."""

    error: Literal["sync_conflict"] = "sync_conflict"
    message: str
    conflicting_record_numbers: list[str]
    batch_record_numbers: list[str]
    frame_differences: list[int]
    frame_difference: int
    conflicts: list[dict]


class UnalignedDetail(BaseModel):
    asset_id: int
    reason: Literal["no_path_to_master"]
    sync_path_record_numbers: list[str]


class FrameQueryOut(BaseModel):
    asset_id: int
    asset_name: str
    local_frame: int
    master_frame: int
    offset_frames: int
    sync_path_record_numbers: list[str]
    revision: int


class UnalignedOut(BaseModel):
    error: Literal["asset_not_aligned"] = "asset_not_aligned"
    message: str
    asset_id: int
    asset_name: str
    local_frame: int
    reason: Literal["no_path_to_master", "master_not_registered", "unreachable"]
    detail: UnalignedDetail | None
    known_offsets: list[dict]
    revision: int


class RevisionInfoOut(BaseModel):
    published_revision: int
    published_batch_id: int | None = None
    published_record_count: int
    pending_batch_id: int | None = None
    pending_revision: int | None = None
    pending_record_count: int | None = None
