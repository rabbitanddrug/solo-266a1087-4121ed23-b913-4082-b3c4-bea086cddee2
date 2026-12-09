#!/usr/bin/env python3
"""Demo 4 — 磁盘忙时的待落盘上限（背压）与三态查号。

完整走一遍任务要求的行为（默认对 http://127.0.0.1:8080 的服务运行，
compose / examples/local_server.sh 已用 MAX_PENDING_CLAIMS=4 配置上限）：

  [1] 读取服务端上限 cap，把 fsync 放慢；
  [2] 同时发起 cap+2 个不同新单：恰好 cap 个被受理并在落盘后拿到 200
      原回执，其余 2 个立即收到可重试 503（Retry-After），且查号 404、
      不占条码；
  [3] 一个在途单：查号立即返回 pending（不等写盘）；同单改片数 -> 409
      （pending 态）；同单同片数重传等原回执，拿到同一个号段（只刷一次盘）；
  [4] 把上限临时调成 1，用裸 socket 发单后立即断线：断线单继续占唯一名额
      （state 可见），新单仍被 503；断线单最终落盘拿号；
  [5] 恢复上限与磁盘速度，重试之前被 503 的单，全部成功；
  [6] 校验本演示所有单号段互不重叠且从演示开始时的 next_start 连续铺满，
      每个单查号都返回同一号段。

运行：python3 examples/demo4_pending_capacity.py
可调环境变量：CAP_DELAY_MS（波次慢盘，默认 400）、HOLD_DELAY_MS（在途
窗口慢盘，默认 500）、CAP_EXTRA（超出上限的并发新单数，默认 2）、
BASE_URL（默认 http://127.0.0.1:8080）。
"""
from __future__ import annotations

import json
import os
import socket
import threading
import time
import urllib.error
import urllib.request
from urllib.parse import urlparse

from common import BASE_URL, http, wait_healthy

WAVE_DELAY_MS = int(os.environ.get("CAP_DELAY_MS", "400"))
HOLD_DELAY_MS = int(os.environ.get("HOLD_DELAY_MS", "500"))
EXTRA = int(os.environ.get("CAP_EXTRA", "2"))


def get_cap_and_next() -> tuple[int, int]:
    status, state = http("GET", "/v1/state", timeout=10)
    assert status == 200, (status, state)
    return int(state["capacity"]["max_pending"]), int(state["next_start"])


def wait_pending_order(order_id: str, timeout_s: float = 8.0) -> dict:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        status, state = http("GET", "/v1/state", timeout=2)
        if status == 200:
            for job in state["capacity"]["pending_orders"]:
                if job["order_id"] == order_id:
                    return job
        time.sleep(0.02)
    raise AssertionError(f"order {order_id} never appeared as pending")


def raw_claim_then_disconnect(port: int, order_id: str, count: int) -> None:
    """Send a complete claim over a raw socket and close immediately,
    simulating a labeling station whose link drops after sending."""
    body = json.dumps({"order_id": order_id, "count": count, "station": "ST-GONE"}).encode()
    request = (
        f"POST /v1/claims HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode() + body
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    try:
        sock.sendall(request)
    finally:
        sock.close()


def wait_issued(order_id: str, timeout_s: float = 20.0) -> dict:
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        status, body = http("GET", f"/v1/claims/{order_id}", timeout=2)
        last = (status, body)
        if status == 200 and body.get("status") == "issued":
            return body
        time.sleep(0.02)
    raise AssertionError(f"order {order_id} never became issued: {last}")


def post_with_headers(order: str, count: int = 1) -> tuple[int, dict, dict, float]:
    """POST a claim and also return response headers (for Retry-After)."""
    data = json.dumps({"order_id": order, "count": count}).encode()
    req = urllib.request.Request(BASE_URL + "/v1/claims", data=data, method="POST")
    req.add_header("Content-Type", "application/json")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read().decode()
            headers = {k.lower(): v for k, v in resp.headers.items()}
            body = json.loads(raw) if raw else {}
            return resp.status, headers, body, (time.perf_counter() - t0) * 1000
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode()
        body = json.loads(raw) if raw else {}
        headers = {k.lower(): v for k, v in exc.headers.items()}
        return exc.code, headers, body, (time.perf_counter() - t0) * 1000


def main() -> None:
    run = str(int(time.time()))
    wait_healthy()

    cap, next_before = get_cap_and_next()
    if cap <= 0:
        print("[1] service has no cap configured; setting a demo cap of 4 via admin")
        status, cfg = http("POST", "/admin/pending-capacity", {"max_pending": 4})
        assert status == 200, (status, cfg)
        cap = 4
    print(f"[1] pending cap = {cap} (distinct orders awaiting fsync, writer included); "
          f"next_start before demo = {next_before}")

    # ---- Phase 2: burst of cap+EXTRA new orders against a slow disk ----
    print(f"[2] slow disk {WAVE_DELAY_MS} ms; fire {cap + EXTRA} new orders at once")
    http("POST", "/admin/fsync-delay", {"ms": WAVE_DELAY_MS})
    orders = [f"D4-W{run}-{i:02d}" for i in range(cap + EXTRA)]
    barrier = threading.Barrier(len(orders))
    wave: list[tuple[str, int, dict, float, dict]] = []

    def wave_worker(i: int) -> None:
        barrier.wait(timeout=15)
        status, headers, body, ms = post_with_headers(orders[i])
        wave.append((orders[i], status, body, ms, headers))

    threads = [threading.Thread(target=wave_worker, args=(i,)) for i in range(len(orders))]
    wall0 = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=90)
    wave_wall_ms = (time.perf_counter() - wall0) * 1000

    accepted = [w for w in wave if w[1] == 200]
    rejected = [w for w in wave if w[1] == 503]
    other = [w for w in wave if w[1] not in (200, 503)]
    assert not other, [(o, s, b) for o, s, b, _, _ in other]
    assert len(accepted) == cap, f"expected {cap} accepted, got {len(accepted)}: {wave}"
    assert len(rejected) == EXTRA, f"expected {EXTRA}x 503, got {len(rejected)}: {wave}"

    ranges: dict[str, tuple[int, int]] = {}
    print(f"    wave wall {wave_wall_ms:.0f} ms; accepted={len(accepted)} rejected={len(rejected)}")
    print(f"    {'order':22} {'status':>6} {'range':>9} {'ms':>9}  note")
    for order, status, body, ms, headers in sorted(wave, key=lambda w: w[0]):
        if status == 200:
            rng = (body["start"], body["end"])
            ranges[order] = rng
            print(f"    {order:22} {status:>6} {rng[0]:>4}-{rng[1]:<4} {ms:>9.1f}  durable receipt")
        else:
            detail = body["detail"]
            assert detail["error"] == "capacity_exceeded", body
            assert detail["retryable"] is True, body
            assert detail["limit"] == cap and detail["pending"] == cap, body
            assert headers.get("retry-after") == "1", headers
            assert ms < 2000, f"503 must be immediate, took {ms:.0f} ms"
            print(f"    {order:22} {status:>6} {'-':>9} {ms:>9.1f}  retryable, no barcode")

    # Rejected orders are not accepted anywhere: query -> 404 not_accepted.
    rejected_orders = [w[0] for w in rejected]
    for order in rejected_orders:
        status, body = http("GET", f"/v1/claims/{order}")
        assert status == 404, (order, status, body)
        assert body["detail"]["status"] == "not_accepted", body
    print("[3] every rejected order returns 404 not_accepted and burned no number")

    # ---- Phase 4: pending query (non-blocking) + dedup + count conflict ----
    print(f"[4] in-flight order P with {HOLD_DELAY_MS} ms slow disk: query / dup / 409")
    http("POST", "/admin/fsync-delay", {"ms": HOLD_DELAY_MS})
    p_order = f"D4-P{run}"
    p_box: dict = {}

    def p_origin() -> None:
        p_box["origin"] = http(
            "POST", "/v1/claims",
            {"order_id": p_order, "count": 3, "station": "ST-P"},
            timeout=30,
        )

    t_p = threading.Thread(target=p_origin)
    t_p.start()
    wait_pending_order(p_order)

    t0 = time.perf_counter()
    q_status, q_body = http("GET", f"/v1/claims/{p_order}", timeout=5)
    q_ms = (time.perf_counter() - t0) * 1000
    assert q_status == 200 and q_body["status"] == "pending", (q_status, q_body)
    assert q_body["state"] == "accepted_pending" and q_body["count"] == 3
    print(f"    GET while writing -> 200 pending in {q_ms:.1f} ms (disk hold {HOLD_DELAY_MS} ms)")

    c_status, c_body = http(
        "POST", "/v1/claims", {"order_id": p_order, "count": 4}, timeout=5
    )
    assert c_status == 409, (c_status, c_body)
    assert c_body["detail"]["state"] == "pending"
    print(f"    same order count 3->4 while pending -> 409 ({c_body['detail']['error']})")

    d_status, d_body = http(
        "POST", "/v1/claims", {"order_id": p_order, "count": 3}, timeout=20
    )
    assert d_status == 200, (d_status, d_body)
    assert d_body["replayed"] is True and d_body["status"] == "issued", d_body
    print(f"    same order/count retransmit waits for original receipt -> "
          f"{d_body['start']}-{d_body['end']} (replayed={d_body['replayed']})")

    t_p.join(timeout=20)
    o_status, o_body = p_box["origin"]
    assert o_status == 200 and o_body["replayed"] is False, (o_status, o_body)
    assert (o_body["start"], o_body["end"]) == (d_body["start"], d_body["end"])
    ranges[p_order] = (o_body["start"], o_body["end"])

    # ---- Phase 5: station disconnect mid-write keeps the slot ----------
    print("[5] shrink cap to 1; raw-socket claim then drop the connection")
    s, cfg = http("POST", "/admin/pending-capacity", {"max_pending": 1})
    assert s == 200 and cfg["new_max_pending"] == 1, (s, cfg)
    parsed = urlparse(BASE_URL)
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    d_order = f"D4-D{run}"
    raw_claim_then_disconnect(port, d_order, 2)
    job = wait_pending_order(d_order)
    assert job["station"] == "ST-GONE"
    print(f"    disconnected {d_order} still occupies the only slot: {job}")

    p_status, p_body = http(
        "POST", "/v1/claims", {"order_id": f"D4-PROBE{run}", "count": 1}, timeout=5
    )
    assert p_status == 503 and p_body["detail"]["error"] == "capacity_exceeded", (p_status, p_body)
    print("    a fresh order while the disconnected write is pending -> 503 (slot kept)")

    issued = wait_issued(d_order)
    assert issued["count"] == 2 and issued["end"] == issued["start"] + 1, issued
    ranges[d_order] = (issued["start"], issued["end"])
    print(f"    disconnected order still persisted -> {issued['start']}-{issued['end']}")

    # Restore the configured cap and normal disk speed.
    http("POST", "/admin/pending-capacity", {"max_pending": cap})
    http("POST", "/admin/fsync-delay", {"ms": 0})

    # ---- Phase 6: stations retry the earlier 503s ---------------------
    print(f"[6] retry the {len(rejected_orders)} earlier 503 orders with normal disk")
    for order in rejected_orders:
        for attempt in range(200):
            status, body = http(
                "POST", "/v1/claims", {"order_id": order, "count": 1}, timeout=30
            )
            if status == 503:
                time.sleep(0.05)
                continue
            assert status == 200, (order, status, body)
            assert body["replayed"] is False
            ranges[order] = (body["start"], body["end"])
            break
        else:  # pragma: no cover
            raise AssertionError(f"{order} never succeeded after retries")
        print(f"    retry {order} -> {ranges[order][0]}-{ranges[order][1]}")

    # ---- Phase 7: global invariants ------------------------------------
    intervals = sorted(ranges.values())
    print(f"[7] verify {len(intervals)} demo ranges disjoint and contiguous from "
          f"next_start={next_before}")
    assert intervals[0][0] == next_before, (intervals, next_before)
    for (s1, e1), (s2, e2) in zip(intervals, intervals[1:]):
        assert e1 < s2, f"overlap: {s1}-{e1} vs {s2}-{e2}"
        assert s2 == e1 + 1, f"gap: {s1}-{e1} vs {s2}-{e2}"
    print("    " + ", ".join(f"{a}-{b}" for a, b in intervals))

    for order, (start, end) in ranges.items():
        status, body = http("GET", f"/v1/claims/{order}")
        assert status == 200 and body["status"] == "issued", (order, status, body)
        assert (body["start"], body["end"]) == (start, end), (order, body, ranges[order])

    _, metrics = http("GET", "/metrics")
    print(f"    metrics: fsync_count={metrics['fsync_count']} "
          f"capacity_rejections_total={metrics['capacity_rejections_total']}")

    print(
        f"PASS demo4: cap={cap}; {len(accepted)} admitted in burst, {len(rejected)} "
        f"immediate 503s retried later; pending query non-blocking; duplicate joined; "
        f"count change 409; disconnect kept slot and write completed; all "
        f"{len(intervals)} ranges contiguous and queryable"
    )


if __name__ == "__main__":
    main()
