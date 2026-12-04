"""Frame-offset analysis for clapper-board records.

A clapper record states that two local frames show the same instant::

    frame_a + offset_a == frame_b + offset_b

The master asset is pinned at offset 0, so ``master_frame = local_frame +
offset(asset)``.  Records form a graph; offsets propagate along its edges.
If two paths between an asset and the master imply different offsets the
sheet is contradictory.

Offsets are computed by a deterministic breadth-first walk.  For every edge
that would close a cycle, the tree-path offset is compared with the offset
already established; on disagreement both paths and the frame difference are
reported.  Redundant but agreeing clapper records are accepted — they add
confidence, they do not create a conflict.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable


@dataclass(frozen=True)
class Record:
    record_number: str
    asset_a_id: int
    frame_a: int
    asset_b_id: int
    frame_b: int

    @classmethod
    def from_mapping(cls, row: dict[str, Any]) -> "Record":
        return cls(
            record_number=str(row["record_number"]),
            asset_a_id=int(row["asset_a_id"]),
            frame_a=int(row["frame_a"]),
            asset_b_id=int(row["asset_b_id"]),
            frame_b=int(row["frame_b"]),
        )


@dataclass
class SyncConflict:
    conflicting_record_number: str
    conflicting_path: list[str]
    existing_path: list[str]
    frame_difference: int
    asset_id: int
    implied_offset: int
    existing_offset: int

    def record_numbers(self) -> list[str]:
        seen: list[str] = []
        for number in [
            self.conflicting_record_number,
            *self.existing_path,
            *self.conflicting_path,
        ]:
            if number not in seen:
                seen.append(number)
        return seen

    def as_dict(self) -> dict[str, Any]:
        return {
            "conflicting_record_number": self.conflicting_record_number,
            "existing_path_record_numbers": self.existing_path,
            "conflicting_path_record_numbers": self.conflicting_path,
            "record_numbers": self.record_numbers(),
            "frame_difference": self.frame_difference,
            "asset_id": self.asset_id,
            "implied_offset_frames": self.implied_offset,
            "existing_offset_frames": self.existing_offset,
        }


@dataclass
class SyncAnalysis:
    offsets: dict[int, int] = field(default_factory=dict)
    paths: dict[int, list[str]] = field(default_factory=dict)
    unaligned_asset_ids: list[int] = field(default_factory=list)
    conflicts: list[SyncConflict] = field(default_factory=list)

    @property
    def consistent(self) -> bool:
        return not self.conflicts

    @property
    def fully_aligned(self) -> bool:
        return self.consistent and not self.unaligned_asset_ids

    def conflict_payload(self, batch_numbers: Iterable[str] = ()) -> dict[str, Any]:
        """List every record in a disagreeing path, and which of them this batch wrote."""
        numbers: list[str] = []
        for conflict in self.conflicts:
            for number in conflict.record_numbers():
                if number not in numbers:
                    numbers.append(number)
        batch_numbers = set(batch_numbers)
        return {
            "conflicting_record_numbers": numbers,
            "batch_record_numbers": [n for n in numbers if n in batch_numbers],
            "frame_differences": [c.frame_difference for c in self.conflicts],
            "conflicts": [c.as_dict() for c in self.conflicts],
            "frame_difference": self.conflicts[0].frame_difference,
        }

    def offsets_payload(self) -> list[dict[str, Any]]:
        return [
            {
                "asset_id": asset_id,
                "offset_frames": self.offsets[asset_id],
                "sync_path_record_numbers": self.paths.get(asset_id, []),
            }
            for asset_id in sorted(self.offsets)
        ]


def _components(
    assets: list[int], adjacency: dict[int, list[tuple[int, Record]]]
) -> list[list[int]]:
    remaining = set(assets)
    components: list[list[int]] = []
    for start in sorted(assets):
        if start not in remaining:
            continue
        component: list[int] = []
        stack = [start]
        remaining.discard(start)
        while stack:
            node = stack.pop()
            component.append(node)
            for neighbour, _record in adjacency.get(node, []):
                if neighbour in remaining:
                    remaining.discard(neighbour)
                    stack.append(neighbour)
        components.append(sorted(component))
    return components


def analyze(
    records: Iterable[Record],
    master_asset_id: int,
    asset_ids: Iterable[int],
) -> SyncAnalysis:
    """Compute master offsets and detect contradictory clapper paths.

    Offsets are returned only for assets connected to the master.  Assets in
    another component are listed as unaligned.  Contradictions are looked for
    in every component: a sheet that contradicts itself is invalid even when
    the affected assets never reach the master.
    """
    adjacency: dict[int, list[tuple[int, Record]]] = {}

    for record in sorted(records, key=lambda r: r.record_number):
        adjacency.setdefault(record.asset_a_id, []).append((record.asset_b_id, record))
        adjacency.setdefault(record.asset_b_id, []).append((record.asset_a_id, record))

    for node in adjacency:
        adjacency[node].sort(key=lambda item: (item[1].record_number, item[0]))

    all_assets = sorted(set(asset_ids) | set(adjacency))
    analysis = SyncAnalysis()

    for component in _components(all_assets, adjacency):
        anchor = master_asset_id if master_asset_id in component else component[0]
        offsets: dict[int, int] = {anchor: 0}
        paths: dict[int, list[str]] = {anchor: []}
        processed: set[str] = set()
        queue: list[int] = [anchor]

        while queue:
            node = queue.pop(0)
            for neighbour, record in adjacency.get(node, []):
                if record.record_number in processed:
                    continue
                processed.add(record.record_number)

                if node == record.asset_a_id:
                    frame_node, frame_neighbour = record.frame_a, record.frame_b
                else:
                    frame_node, frame_neighbour = record.frame_b, record.frame_a

                implied = offsets[node] + frame_node - frame_neighbour
                if neighbour not in offsets:
                    offsets[neighbour] = implied
                    paths[neighbour] = paths[node] + [record.record_number]
                    queue.append(neighbour)
                    continue

                difference = implied - offsets[neighbour]
                if difference:
                    analysis.conflicts.append(
                        SyncConflict(
                            conflicting_record_number=record.record_number,
                            conflicting_path=paths[node] + [record.record_number],
                            existing_path=paths[neighbour],
                            frame_difference=abs(difference),
                            asset_id=neighbour,
                            implied_offset=implied,
                            existing_offset=offsets[neighbour],
                        )
                    )

        if master_asset_id in component:
            analysis.offsets = dict(offsets)
            analysis.paths = dict(paths)
        else:
            analysis.unaligned_asset_ids.extend(component)

    analysis.unaligned_asset_ids = sorted(
        set(analysis.unaligned_asset_ids) | (set(all_assets) - set(analysis.offsets))
    )
    return analysis
