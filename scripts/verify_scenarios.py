#!/usr/bin/env python3
"""Live end-to-end verification of the Clark publish-flow fix over HTTP.

Runs the three incident scenarios from the task plus the rebase-conflict
case against a running server (the same process ``docker compose up`` starts):

    python scripts/verify_scenarios.py [base_url] [scenario]

scenario: interleave | cancel_race | storm | rebase_conflict | all (default)

Exit code is non-zero if any check fails.  When CLARK_DB_PATH points at the
server's SQLite file, the storm scenario additionally verifies every frame
answer against the sheet of the exact revision it reports.
"""

from __future__ import annotations

import os
import sqlite3
import sys
import threading
import concurrent.futures as futures
from pathlib import Path

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("BASE_URL", "http://127.0.0.1:8000")
SCENARIO = sys.argv[2] if len(sys.argv) > 2 else "all"
DB_PATH = os.environ.get("CLARK_DB_PATH")

PASS = 0
FAIL = 0


def check(name: str, condition: bool, detail: str = "") -> bool:
    global PASS, FAIL
    if condition:
        PASS += 1
        print(f"  PASS  {name}" + (f"  [{detail}]" if detail else ""))
    else:
        FAIL += 1
        print(f"  FAIL  {name}" + (f"  [{detail}]" if detail else ""))
    return condition


def rec(number, a, fa, b, fb):
    return {
        "record_number": number,
        "asset_a_id": a,
        "frame_a": fa,
        "asset_b_id": b,
        "frame_b": fb,
    }


def post_batch(client, upserts=(), deletes=(), apply=True):
    return client.post(
        "/batches",
        params={"apply": str(apply).lower()},
        json={"upserts": list(upserts), "deletes": list(deletes)},
    )


def register_world(client, extra_cameras=0):
    """Fresh-server world: master id 1, CAM_A id 2, optional extra cameras."""
    master = client.post("/assets", json={"name": "MASTER", "fps": 24, "is_master": True}).json()["id"]
    camera = client.post("/assets", json={"name": "CAM_A", "fps": 24}).json()["id"]
    extras = [
        client.post("/assets", json={"name": f"CAM_{chr(66 + i)}", "fps": 24}).json()["id"]
        for i in range(extra_cameras)
    ]
    r = post_batch(client, upserts=[rec("C01", master, 100, camera, 40)])
    assert r.status_code == 201, r.text
    return master, camera, extras


# ---------------------------------------------------------------------------


def scenario_interleave(client: httpx.Client) -> None:
    print("\n== scenario 1: two recorders' direct corrections interleave ==")
    master, camera, _ = register_world(client)
    n = 6
    barrier = threading.Barrier(n)

    def worker(k):
        barrier.wait(timeout=30)
        r = post_batch(client, upserts=[rec(f"R{k}", master, 1000 + k, camera, 940 + k)])
        return k, r.status_code, r.json()

    with futures.ThreadPoolExecutor(max_workers=n) as pool:
        results = list(pool.map(worker, range(n)))

    check("all six concurrent batches return 201", all(s == 201 for _, s, _ in results),
          str([(k, s) for k, s, _ in results]))
    numbers = {r["record_number"] for r in client.get("/records").json()}
    check("later publish preserves every earlier record",
          numbers == {"C01", *{f"R{k}" for k in range(n)}},
          f"sheet={sorted(numbers)}")
    current = client.get("/batches/current").json()
    check("published revision advanced by exactly six", current["published_revision"] == 7,
          f"rev={current['published_revision']}")
    lookup = client.get(f"/assets/{camera}/frames/0").json()
    check("merged sheet still maps CAM_A frame 0 to master 60",
          lookup.get("master_frame") == 60 and lookup.get("revision") == 7,
          str(lookup))


def scenario_cancel_race(client: httpx.Client) -> None:
    print("\n== scenario 2: cancel succeeds, late apply must not publish; race CAS ==")
    master, camera, _ = register_world(client)

    pending = post_batch(client, upserts=[rec("C01", master, 100, camera, 30)], apply=False)
    check("pending batch stored (200)", pending.status_code == 200, pending.text[:200])
    pid = pending.json()["batch_id"]

    cancel = client.post(f"/batches/{pid}/cancel")
    check("cancel returns 200", cancel.status_code == 200, cancel.text[:200])
    late = client.post(f"/batches/{pid}/apply")
    check("late apply after cancel is 409 batch_not_pending",
          late.status_code == 409 and late.json().get("error") == "batch_not_pending",
          f"{late.status_code} {late.text[:200]}")
    current = client.get("/batches/current").json()
    check("published revision stays 1 after cancelled late apply",
          current["published_revision"] == 1 and current["pending_batch_id"] is None,
          str(current))
    sheet = client.get("/records").json()
    check("published C01 keeps original frame_b=40",
          sheet == [rec("C01", master, 100, camera, 40)], str(sheet))
    lookup = client.get(f"/assets/{camera}/frames/0").json()
    check("lookup still uses offset 60", lookup.get("master_frame") == 60, str(lookup))

    # Concurrent apply vs cancel rounds against fresh pending batches.
    winners = {"apply": 0, "cancel": 0}
    rounds = 10
    for rnd in range(rounds):
        fb = 30 if rnd % 2 else 50
        before_rev = client.get("/batches/current").json()["published_revision"]
        baseline_sheet = {r["record_number"]: r for r in client.get("/records").json()}
        # Against the unfixed code a lost race can leave the published pointer
        # on a cancelled batch and /records empty; default to the bootstrap.
        baseline = int(baseline_sheet.get("C01", {"frame_b": 40})["frame_b"])
        p = post_batch(client, upserts=[rec("C01", master, 100, camera, fb)], apply=False)
        if p.status_code != 200:
            check(f"race round {rnd}: pending creation", False, p.text[:200])
            continue
        pid = p.json()["batch_id"]
        barrier = threading.Barrier(2, timeout=30)
        out: dict[str, tuple[int, dict]] = {}

        def do_apply():
            barrier.wait()
            r = client.post(f"/batches/{pid}/apply")
            out["apply"] = (r.status_code, r.json())

        def do_cancel():
            barrier.wait()
            r = client.post(f"/batches/{pid}/cancel")
            out["cancel"] = (r.status_code, r.json())

        try:
            with futures.ThreadPoolExecutor(max_workers=2) as pool:
                fa = pool.submit(do_apply)
                fc = pool.submit(do_cancel)
                fa.result()
                fc.result()
        except Exception as exc:  # noqa: BLE001 - report and continue the sweep
            check(f"race round {rnd}: workers completed", False, repr(exc))
            continue

        a_status, a_body = out["apply"]
        c_status, c_body = out["cancel"]
        exactly_one = {a_status, c_status} == {200, 409}
        check(f"race round {rnd}: exactly one of apply/cancel wins", exactly_one,
              f"apply={a_status} cancel={c_status}")
        if not exactly_one:
            continue
        detail = client.get(f"/batches/{pid}").json()
        cur = client.get("/batches/current").json()
        look = client.get(f"/assets/{camera}/frames/0").json()
        if a_status == 200:
            winners["apply"] += 1
            ok = (detail["status"] == "applied"
                  and cur["published_revision"] == detail["revision"]
                  and look.get("master_frame") == 100 - fb
                  and look.get("revision") == detail["revision"])
            check(f"race round {rnd}: apply winner state coherent (offset {100 - fb})", ok,
                  f"detail={detail['status']} cur_rev={cur['published_revision']} look={look}")
        else:
            winners["cancel"] += 1
            ok = (detail["status"] == "cancelled"
                  and cur["published_revision"] == before_rev
                  and look.get("master_frame") == 100 - baseline
                  and look.get("revision") == before_rev)
            check(f"race round {rnd}: cancel winner keeps prior sheet (offset {100 - baseline})", ok,
                  f"detail={detail['status']} cur_rev={cur['published_revision']} look={look}")
    print(f"  race winners over {rounds} rounds: {winners}")


def scenario_storm(client: httpx.Client) -> None:
    print("\n== scenario 3: frame queries collide with publishing ==")
    master, camera, _ = register_world(client)
    bodies: list[dict] = []
    errors: list[str] = []
    barrier = threading.Barrier(4, timeout=60)

    def publisher():
        barrier.wait(timeout=60)
        for k in range(40):
            r = post_batch(client, upserts=[rec("C01", master, 100, camera, 40 + (k % 19))])
            if r.status_code != 201:
                errors.append(f"publish {k}: {r.status_code} {r.text[:160]}")

    def query():
        barrier.wait(timeout=60)
        for _ in range(100):
            r = client.get(f"/assets/{camera}/frames/0")
            if r.status_code != 200:
                errors.append(f"query: {r.status_code} {r.text[:160]}")
            else:
                bodies.append(r.json())

    with futures.ThreadPoolExecutor(max_workers=4) as pool:
        workers = [pool.submit(publisher)] + [pool.submit(query) for _ in range(3)]
        for w in workers:
            w.result(timeout=180)

    check("no publish/query errors during storm", not errors, "; ".join(errors[:3]))
    check("240 frame answers collected", len(bodies) == 300 or len(bodies) >= 240, f"n={len(bodies)}")
    arithmetic_ok = all(b["master_frame"] == b["local_frame"] + b["offset_frames"] for b in bodies)
    check("every answer satisfies master = local + offset", arithmetic_ok)
    revisions = sorted({b["revision"] for b in bodies})
    print(f"  observed revisions in answers: {revisions[:3]}...{revisions[-3:]} ({len(revisions)} distinct)")

    if DB_PATH and Path(DB_PATH).exists():
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        try:
            master_id = conn.execute("SELECT id FROM assets WHERE is_master=1").fetchone()[0]
            cam_id = conn.execute("SELECT id FROM assets WHERE name='CAM_A'").fetchone()[0]
            mismatches = 0
            checked = 0
            for body in bodies:
                rev = body["revision"]
                rows = conn.execute(
                    "SELECT r.record_number, r.asset_a_id, r.frame_a, r.asset_b_id, r.frame_b "
                    "FROM clap_records r JOIN batches b ON b.id=r.batch_id "
                    "WHERE b.status='applied' AND b.revision=? ORDER BY r.record_number",
                    (rev,),
                ).fetchall()
                # Inline offset propagation for the single C01 edge world is not
                # enough here; reuse the service analyzer by importing the app.
                app_root = os.environ.get(
                    "CLARK_APP_ROOT", str(Path(__file__).resolve().parents[1])
                )
                sys.path.insert(0, app_root)
                from app.sync import Record, analyze  # noqa: E402
                analysis = analyze([Record.from_mapping(dict(row)) for row in rows],
                                    master_asset_id=master_id,
                                    asset_ids=[r[0] for r in conn.execute("SELECT id FROM assets")])
                checked += 1
                if analysis.offsets.get(cam_id) != body["offset_frames"]:
                    mismatches += 1
                if analysis.paths.get(cam_id) != body["sync_path_record_numbers"]:
                    mismatches += 1
            check(f"all {checked} answers match the sheet of their reported revision",
                  mismatches == 0, f"mismatches={mismatches}")
        finally:
            conn.close()
    else:
        print("  (skip DB revision coherence: set CLARK_DB_PATH to the server db)")


def scenario_rebase_conflict(client: httpx.Client) -> None:
    print("\n== scenario 4: rebase re-check finds contradiction -> original format, whole batch back ==")
    master, camera, extras = register_world(client, extra_cameras=1)
    third = extras[0]  # CAM_B id 3

    batch_a = [
        rec("C02", camera, 300, third, 250),
        rec("C03", third, 100, master, 210),
    ]
    batch_b = [rec("C01", master, 100, camera, 100)]

    before_batches = len(client.get("/batches").json())
    before_rev = client.get("/batches/current").json()["published_revision"]
    barrier = threading.Barrier(2, timeout=30)
    out: dict[str, tuple[int, dict]] = {}

    def post_a():
        barrier.wait(timeout=30)
        r = post_batch(client, upserts=batch_a)
        out["A"] = (r.status_code, r.json())

    def post_b():
        barrier.wait(timeout=30)
        r = post_batch(client, upserts=batch_b)
        out["B"] = (r.status_code, r.json())

    with futures.ThreadPoolExecutor(max_workers=2) as pool:
        fa = pool.submit(post_a)
        fb = pool.submit(post_b)
        fa.result()
        fb.result()

    statuses = {k: v[0] for k, v in out.items()}
    check("one batch published and one rejected with 409",
          sorted(statuses.values()) == [201, 409], str(statuses))
    loser = next(k for k, (s, _) in out.items() if s == 409)
    body = out[loser][1]
    check("conflict error keeps sync_conflict code", body.get("error") == "sync_conflict", str(body)[:200])
    check("reported frame difference is 60", body.get("frame_difference") == 60,
          f"frame_difference={body.get('frame_difference')} diffs={body.get('frame_differences')}")
    numbers = set(body.get("conflicting_record_numbers", []))
    check("conflict reports clapper numbers C01/C02/C03",
          {"C01", "C02", "C03"} <= numbers, f"numbers={sorted(numbers)}")
    check("batch_record_numbers identify this batch's writes in original format",
          body.get("batch_record_numbers") == (["C02", "C03"] if loser == "A" else ["C01"]),
          str(body.get("batch_record_numbers")))

    after_batches = len(client.get("/batches").json())
    after_rev = client.get("/batches/current").json()["published_revision"]
    check("rejected batch left no row (only winner added)", after_batches == before_batches + 1,
          f"before={before_batches} after={after_batches}")
    check("published revision advanced by one", after_rev == before_rev + 1,
          f"{before_rev} -> {after_rev}")


SCENARIOS = {
    "interleave": scenario_interleave,
    "cancel_race": scenario_cancel_race,
    "storm": scenario_storm,
    "rebase_conflict": scenario_rebase_conflict,
}


def main() -> int:
    print(f"Clark live verification against {BASE} (scenario={SCENARIO})")
    try:
        health = httpx.get(f"{BASE}/health", timeout=10)
        check("GET /health is 200", health.status_code == 200, health.text[:100])
        docs = httpx.get(f"{BASE}/docs", timeout=10)
        check("GET /docs is 200 (Swagger UI demo)", docs.status_code == 200, f"{len(docs.text)} bytes")
        spec = httpx.get(f"{BASE}/openapi.json", timeout=10)
        check("GET /openapi.json is 200", spec.status_code == 200)
    except httpx.HTTPError as exc:
        print(f"  FATAL: cannot reach {BASE}: {exc}")
        return 2

    with httpx.Client(base_url=BASE, timeout=60) as client:
        if SCENARIO == "all":
            for fn in SCENARIOS.values():
                fn(client)
        else:
            SCENARIOS[SCENARIO](client)

    print(f"\n==== {PASS} checks passed, {FAIL} failed ====")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
