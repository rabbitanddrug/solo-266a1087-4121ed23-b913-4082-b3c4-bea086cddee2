"""Tests for the pending-persistence admission cap (背压 / 503).

Covers the new behaviour required by the disk-busy scenario:
  * cap counts distinct orders waiting for fsync, the writer included;
  * full cap -> immediate retryable 503, no barcode / WAL record;
  * same order+count retransmit while pending joins the original receipt
    (or gets a 202 accepted-pending hint with Prefer: respond-async);
  * same order with a different count while pending -> 409;
  * GET /v1/claims/{id} reports issued / pending / not_accepted without
    waiting for the disk;
  * client disconnect does not release the slot or cancel the write;
  * restart on the same WAL keeps durable ranges and lets rejected orders
    be claimed again;
  * env / kwarg configuration of the cap.
"""
from __future__ import annotations

import json
import socket
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass

import pytest
import uvicorn
from fastapi.testclient import TestClient

from app.allocator import (
    CapacityExceeded,
    ClaimResult,
    CountConflict,
    PendingJob,
    Allocator,
)
from app.main import create_app
from app.metrics import Metrics
from app.wal import Wal


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def http_request(
    port: int,
    method: str,
    path: str,
    body: dict | None = None,
    headers: dict | None = None,
    timeout: float = 30.0,
) -> tuple[int, object, dict]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", data=data, method=method
    )
    req.add_header("Content-Type", "application/json")
    for key, value in (headers or {}).items():
        req.add_header(key, value)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode()
            headers = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, headers, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode()
        try:
            parsed = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            parsed = {"raw": raw}
        headers = {k.lower(): v for k, v in exc.headers.items()}
        return exc.code, headers, parsed


def wait_for_state(port: int, predicate, timeout: float = 8.0, interval: float = 0.02):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, _, body = http_request(port, "GET", "/v1/state", timeout=2)
            if status == 200:
                last = body
                if predicate(body):
                    return body
        except OSError:
            pass
        time.sleep(interval)
    raise AssertionError(f"state predicate not met; last={last}")


def wait_for_claim_status(port: int, order_id: str, wanted: str, timeout: float = 15.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, _, body = http_request(
                port, "GET", f"/v1/claims/{order_id}", timeout=2
            )
            last = (status, body)
            if status == 200 and body.get("status") == wanted:
                return body
        except OSError:
            pass
        time.sleep(0.02)
    raise AssertionError(f"order {order_id} never reached {wanted}; last={last}")


@dataclass
class LiveServer:
    port: int
    server: uvicorn.Server
    thread: threading.Thread

    def request(self, *args, **kwargs):
        return http_request(self.port, *args, **kwargs)

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=10)


@pytest.fixture
def live(tmp_path):
    handles: list[LiveServer] = []

    def start(name: str = "live", **app_kwargs) -> LiveServer:
        wal_path = str(tmp_path / f"{name}.wal")
        app = create_app(wal_path=wal_path, **app_kwargs)
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()

        config = uvicorn.Config(
            app, host="127.0.0.1", port=port, log_level="error",
            timeout_graceful_shutdown=5,
        )
        server = uvicorn.Server(config)
        thread = threading.Thread(target=server.run, daemon=True, name=f"uvicorn-{name}")
        thread.start()
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                status, _, _ = http_request(port, "GET", "/healthz", timeout=1)
                if status == 200:
                    break
            except OSError:
                pass
            time.sleep(0.02)
        else:  # pragma: no cover
            raise RuntimeError("live uvicorn server failed to start")
        handle = LiveServer(port=port, server=server, thread=thread)
        handles.append(handle)
        return handle

    yield start
    for handle in handles:
        handle.stop()


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def test_cap_config_from_kwargs_and_env(tmp_path, monkeypatch):
    monkeypatch.delenv("MAX_PENDING_CLAIMS", raising=False)
    monkeypatch.delenv("MAX_PENDING", raising=False)
    monkeypatch.delenv("PENDING_LIMIT", raising=False)

    app = create_app(wal_path=str(tmp_path / "a.wal"), max_pending=3)
    assert app.state.allocator.max_pending == 3

    app2 = create_app(wal_path=str(tmp_path / "b.wal"), pending_limit=7)
    assert app2.state.allocator.max_pending == 7

    app3 = create_app(wal_path=str(tmp_path / "c.wal"), max_pending_claims=9)
    assert app3.state.allocator.max_pending == 9

    monkeypatch.setenv("MAX_PENDING_CLAIMS", "11")
    app4 = create_app(wal_path=str(tmp_path / "d.wal"))
    assert app4.state.allocator.max_pending == 11

    monkeypatch.delenv("MAX_PENDING_CLAIMS")
    monkeypatch.setenv("MAX_PENDING", "5")
    app5 = create_app(wal_path=str(tmp_path / "e.wal"))
    assert app5.state.allocator.max_pending == 5

    monkeypatch.delenv("MAX_PENDING")
    app6 = create_app(wal_path=str(tmp_path / "f.wal"))
    assert app6.state.allocator.max_pending == 0  # default: unlimited


def test_state_and_metrics_expose_capacity(tmp_path):
    with TestClient(create_app(wal_path=str(tmp_path / "t.wal"), max_pending=2)) as c:
        st = c.get("/v1/state").json()
        assert st["capacity"] == {
            "max_pending": 2,
            "pending_current": 0,
            "pending_orders": [],
        }
        m = c.get("/metrics").json()
        assert m["pending_limit"] == 2
        assert m["pending_current"] == 0
        assert m["capacity_rejections_total"] == 0

        r = c.post("/admin/pending-capacity", json={"max_pending": 0})
        assert r.json() == {"old_max_pending": 2, "new_max_pending": 0}
        assert c.get("/v1/state").json()["capacity"]["max_pending"] == 0


# ---------------------------------------------------------------------------
# Cap enforcement over real HTTP + real concurrency
# ---------------------------------------------------------------------------

def test_cap_full_returns_immediate_retryable_503_and_never_burns_numbers(live):
    srv = live("cap", max_pending=2, fsync_delay_ms=300)
    n = 6
    barrier = threading.Barrier(n)
    outcomes: list[tuple[int, str, dict, float]] = []
    errors: list[Exception] = []

    def worker(i: int) -> None:
        order = f"CAP-{i}"
        try:
            barrier.wait(timeout=10)
            t0 = time.perf_counter()
            status, headers, body = srv.request(
                "POST", "/v1/claims",
                {"order_id": order, "count": 1, "station": f"ST-{i}"},
                timeout=30,
            )
            ms = (time.perf_counter() - t0) * 1000
            outcomes.append((status, order, body, ms, headers))
        except Exception as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert not errors, errors
    assert len(outcomes) == n
    ok = [o for o in outcomes if o[0] == 200]
    rejected = [o for o in outcomes if o[0] == 503]
    assert len(ok) == 2 and len(rejected) == 4, [(o[0], o[1]) for o in outcomes]

    # Rejections are immediate despite the 300ms slow disk and queued writers.
    for status, order, body, ms, headers in rejected:
        assert ms < 1500, (order, ms)
        detail = body["detail"]
        assert detail["error"] == "capacity_exceeded"
        assert detail["retryable"] is True
        assert detail["limit"] == 2
        assert detail["pending"] == 2
        assert headers.get("retry-after") == "1"

    # The two admitted orders got real contiguous ranges from a fresh WAL.
    ok_ranges = sorted((o[2]["start"], o[2]["end"], o[1]) for o in ok)
    assert {(s, e) for s, e, _ in ok_ranges} == {(1, 1), (2, 2)}

    # Rejected orders were never accepted: query says not_accepted (404).
    for _, order, _, _, _ in rejected:
        status, _, body = srv.request("GET", f"/v1/claims/{order}")
        assert status == 404
        assert body["detail"]["status"] == "not_accepted"

    # Metrics counted exactly the four rejections and two fsyncs so far.
    _, _, metrics = srv.request("GET", "/metrics")
    assert metrics["capacity_rejections_total"] == 4
    assert metrics["fsync_count"] == 2

    # Disk back to normal; stations retry the rejected orders and succeed.
    srv.request("POST", "/admin/fsync-delay", {"ms": 0})
    all_ranges = [(s, e) for s, e, _ in ok_ranges]
    for _, order, _, _, _ in rejected:
        status, _, body = srv.request(
            "POST", "/v1/claims", {"order_id": order, "count": 1}, timeout=10
        )
        assert status == 200, (order, body)
        assert body["replayed"] is False
        all_ranges.append((body["start"], body["end"]))

    all_ranges.sort()
    assert all_ranges == [(i, i) for i in range(1, n + 1)]  # no gap, no overlap
    _, _, metrics = srv.request("GET", "/metrics")
    assert metrics["fsync_count"] == n  # one fsync per distinct order


def test_pending_query_is_nonblocking_and_same_order_joins_original(live):
    srv = live("join", max_pending=4, fsync_delay_ms=400)

    box: dict = {}

    def origin() -> None:
        status, _, body = srv.request(
            "POST", "/v1/claims", {"order_id": "PEND-1", "count": 3, "station": "ST-01"},
            timeout=30,
        )
        box["origin"] = (status, body)

    t = threading.Thread(target=origin)
    t.start()
    wait_for_state(
        srv.port,
        lambda st: any(o["order_id"] == "PEND-1" for o in st["capacity"]["pending_orders"]),
    )

    # Query must return immediately with the pending state, no range yet.
    t0 = time.perf_counter()
    status, _, body = srv.request("GET", "/v1/claims/PEND-1", timeout=5)
    query_ms = (time.perf_counter() - t0) * 1000
    assert status == 200
    assert body["status"] == "pending"
    assert body["state"] == "accepted_pending"
    assert body["count"] == 3
    assert "start" not in body and "end" not in body
    assert query_ms < 1000  # must not wait for the 400ms disk write

    # Changing the piece count while pending -> 409, with pending state.
    status, _, conflict = srv.request(
        "POST", "/v1/claims", {"order_id": "PEND-1", "count": 4}, timeout=5
    )
    assert status == 409
    detail = conflict["detail"]
    assert detail["error"] == "count_conflict"
    assert detail["state"] == "pending"
    assert detail["existing_count"] == 3
    assert detail["requested_count"] == 4
    assert "existing_range" not in detail  # no barcode assigned yet

    # Same order + same count retransmit waits for the original receipt and
    # gets the very same range (deduped, no second WAL write).
    status, _, dup = srv.request(
        "POST", "/v1/claims", {"order_id": "PEND-1", "count": 3}, timeout=15
    )
    assert status == 200, dup
    assert dup["status"] == "issued"
    assert dup["replayed"] is True
    assert (dup["start"], dup["end"], dup["count"]) == (1, 3, 3)

    t.join(timeout=15)
    assert "origin" in box
    origin_status, origin_body = box["origin"]
    assert origin_status == 200
    assert origin_body["replayed"] is False
    assert (origin_body["start"], origin_body["end"]) == (1, 3)
    assert (dup["start"], dup["end"]) == (origin_body["start"], origin_body["end"])

    final = wait_for_claim_status(srv.port, "PEND-1", "issued")
    assert (final["start"], final["end"]) == (1, 3)

    _, _, metrics = srv.request("GET", "/metrics")
    assert metrics["fsync_count"] == 1  # the retransmit never wrote again
    wait_for_state(srv.port, lambda st: st["capacity"]["pending_current"] == 0)


def test_async_hint_header_returns_202_for_pending_duplicate(live):
    srv = live("hint", max_pending=4, fsync_delay_ms=500)

    box: dict = {}

    def origin() -> None:
        status, _, body = srv.request(
            "POST", "/v1/claims", {"order_id": "HINT-1", "count": 2}, timeout=30
        )
        box["origin"] = (status, body)

    t = threading.Thread(target=origin)
    t.start()
    wait_for_state(
        srv.port,
        lambda st: any(o["order_id"] == "HINT-1" for o in st["capacity"]["pending_orders"]),
    )

    status, headers, body = srv.request(
        "POST", "/v1/claims",
        {"order_id": "HINT-1", "count": 2},
        headers={"Prefer": "respond-async"},
        timeout=5,
    )
    assert status == 202, body
    assert body["status"] == "pending"
    assert body["state"] == "accepted_pending"
    assert headers.get("retry-after") == "1"

    t.join(timeout=20)
    assert box["origin"][0] == 200
    assert (box["origin"][1]["start"], box["origin"][1]["end"]) == (1, 2)

    # Once durable, a plain retry is the normal idempotent replay.
    status, _, replay = srv.request(
        "POST", "/v1/claims", {"order_id": "HINT-1", "count": 2}, timeout=5
    )
    assert status == 200 and replay["replayed"] is True
    assert (replay["start"], replay["end"]) == (1, 2)


def test_client_disconnect_keeps_slot_and_write_completes(live):
    srv = live("disconnect", max_pending=1, fsync_delay_ms=500)
    port = srv.port

    # Open a raw connection, send the full claim, then drop the client side.
    body = json.dumps({"order_id": "DISC-1", "count": 2, "station": "ST-GONE"})
    raw = (
        f"POST /v1/claims HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(body.encode())}\r\n"
        f"Connection: close\r\n\r\n{body}"
    ).encode()
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    try:
        sock.sendall(raw)
    finally:
        sock.close()  # station went offline; the server-side write must continue

    # The disconnected order still owns the single slot while pending.
    state = wait_for_state(
        port,
        lambda st: st["capacity"]["pending_current"] >= 1
        and any(o["order_id"] == "DISC-1" for o in st["capacity"]["pending_orders"]),
    )
    assert state["capacity"]["max_pending"] == 1

    pending = wait_for_claim_status(port, "DISC-1", "pending")
    assert pending["station"] == "ST-GONE"

    # Cap is full because the disconnected order is still 待落盘: a brand-new
    # order must be rejected immediately rather than taking a second slot.
    status, _, rejected = srv.request(
        "POST", "/v1/claims", {"order_id": "PROBE-1", "count": 1}, timeout=5
    )
    assert status == 503, rejected
    assert rejected["detail"]["error"] == "capacity_exceeded"

    # The abandoned request still reaches disk and gets its original range.
    issued = wait_for_claim_status(port, "DISC-1", "issued", timeout=20)
    assert (issued["start"], issued["end"], issued["count"]) == (1, 2, 2)

    # Slot released: a new order is accepted and continues right after.
    status, _, after = srv.request(
        "POST", "/v1/claims", {"order_id": "AFTER-1", "count": 1}, timeout=10
    )
    assert status == 200, after
    assert (after["start"], after["end"]) == (3, 3)

    _, _, metrics = srv.request("GET", "/metrics")
    assert metrics["fsync_count"] == 2  # DISC-1 and AFTER-1; PROBE-1 never wrote
    wait_for_state(port, lambda st: st["capacity"]["pending_current"] == 0)


# ---------------------------------------------------------------------------
# Restart with the same WAL ("挂原卷重启")
# ---------------------------------------------------------------------------

def test_restart_same_wal_keeps_durable_ranges_and_rejected_order_reclaims(tmp_path):
    wal = str(tmp_path / "restart.wal")

    with TestClient(create_app(wal_path=wal, max_pending=1)) as c1:
        r = c1.post("/v1/claims", json={"order_id": "KEPT-A", "count": 2})
        assert r.status_code == 200
        assert (r.json()["start"], r.json()["end"]) == (1, 2)
        # An order that was turned away by the cap was never admitted/written.
        assert c1.get("/v1/claims/REJECTED-R").status_code == 404

    # "挂原卷重启": new process/app on the very same WAL file and volume.
    with TestClient(create_app(wal_path=wal, max_pending=1)) as c2:
        got = c2.get("/v1/claims/KEPT-A")
        assert got.status_code == 200
        body = got.json()
        assert body["status"] == "issued"
        assert (body["start"], body["end"], body["count"]) == (1, 2, 2)  # 原号补打

        retry = c2.post("/v1/claims", json={"order_id": "KEPT-A", "count": 2})
        assert retry.status_code == 200 and retry.json()["replayed"] is True
        assert retry.json()["start"] == 1

        # The previously rejected new order can be claimed normally now.
        fresh = c2.post("/v1/claims", json={"order_id": "REJECTED-R", "count": 3})
        assert fresh.status_code == 200
        assert fresh.json()["replayed"] is False
        assert (fresh.json()["start"], fresh.json()["end"]) == (3, 5)

        st = c2.get("/v1/state").json()
        assert st["recovery"]["records_replayed"] == 1
        assert st["capacity"]["pending_current"] == 0


# ---------------------------------------------------------------------------
# Deterministic Allocator-level slot accounting with a gated WAL append
# ---------------------------------------------------------------------------

def test_allocator_slot_lifecycle_dedup_and_pending_conflict(tmp_path, monkeypatch):
    wal = Wal(str(tmp_path / "gated.wal"))
    alloc = Allocator(wal, Metrics(), max_pending=2)
    alloc.recover()

    gate = threading.Event()
    original_append = wal.append

    def gated_append(record: dict) -> float:
        assert gate.wait(timeout=10)
        return original_append(record)

    monkeypatch.setattr(wal, "append", gated_append)

    box: dict[str, object] = {}

    def run(order_id: str, count: int) -> None:
        try:
            box[order_id] = alloc.submit_claim(order_id, count)
        except BaseException as exc:  # captured for assertions
            box[order_id] = exc

    t_a = threading.Thread(target=run, args=("A", 1))
    t_c = threading.Thread(target=run, args=("C", 1))
    t_a.start()
    t_c.start()

    deadline = time.time() + 5
    while alloc.capacity_snapshot()["pending_current"] < 2 and time.time() < deadline:
        time.sleep(0.01)
    assert alloc.capacity_snapshot()["pending_current"] == 2

    # Cap full for a genuinely new order.
    with pytest.raises(CapacityExceeded) as ei:
        alloc.submit_claim("B", 1)
    assert ei.value.limit == 2 and ei.value.pending == 2

    # Same-order retransmit without waiting gets the pending job hint.
    hint = alloc.submit_claim("A", 1, wait_for_original=False)
    assert isinstance(hint, PendingJob) and hint.order_id == "A"

    # Same order, changed count while pending -> 409-class conflict.
    with pytest.raises(CountConflict) as ci:
        alloc.submit_claim("A", 9)
    assert ci.value.state == "pending"
    assert ci.value.existing_count == 1
    assert ci.value.existing_range is None

    gate.set()
    t_a.join(timeout=10)
    t_c.join(timeout=10)
    assert not t_a.is_alive() and not t_c.is_alive()

    ra, rc = box["A"], box["C"]
    assert isinstance(ra, ClaimResult) and isinstance(rc, ClaimResult)
    assert (ra.allocation.start, ra.allocation.end) in {(1, 1), (2, 2)}
    assert (rc.allocation.start, rc.allocation.end) in {(1, 1), (2, 2)}
    assert ra.allocation.start != rc.allocation.start

    # Slots released exactly once each.
    assert alloc.capacity_snapshot()["pending_current"] == 0

    # After durability, the same order is an ordinary idempotent replay.
    replay = alloc.submit_claim("A", 1)
    assert replay.replayed is True
    assert replay.allocation.start == ra.allocation.start  # type: ignore[union-attr]
