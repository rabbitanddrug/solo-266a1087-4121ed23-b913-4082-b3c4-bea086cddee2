#!/usr/bin/env python3
"""Demo 3 — 慢盘下的并发领号：实际刷盘次数 + 各工位等号耗时。

流程：
  1. 通过 /admin/fsync-delay 把 fsync 人为放慢（模拟慢盘）；
  2. N 个打标工位并发领号（各自不同的送检单号）；
  3. 服务端若因“待落盘上限”回 503（可重试），工位按退避重发同一单
     （被拒的单不占条码，重发按新单受理）；
  4. 汇总：/metrics 的实际 fsync 次数、每工位的等锁/等待耗时（wait_ms，
     服务端测量）与端到端耗时（客户端测量），并校验号段互不重叠。

运行：python3 examples/demo3_concurrent_slow_disk.py
可用环境变量 STATIONS（默认 8）、FSYNC_DELAY_MS（默认 80）调整。
"""
import os
import threading
import time

from common import http, wait_healthy

STATIONS = int(os.environ.get("STATIONS", "8"))
DELAY_MS = int(os.environ.get("FSYNC_DELAY_MS", "80"))


def main() -> None:
    run = str(int(time.time()))
    wait_healthy()

    print(f"[1] simulate a slow disk: fsync delay -> {DELAY_MS} ms")
    s, cfg = http("POST", "/admin/fsync-delay", {"ms": DELAY_MS})
    assert s == 200, (s, cfg)
    print(f"    fsync delay: {cfg['old_ms']} ms -> {cfg['new_ms']} ms")

    s, m0 = http("GET", "/metrics")
    assert s == 200

    print(f"[2] {STATIONS} stations claim concurrently (503 -> retry with backoff)")
    results: dict[str, tuple[float, int, dict, int]] = {}
    errors: dict[str, Exception] = {}
    barrier = threading.Barrier(STATIONS)

    def claim_with_retry(order: str, station: str, count: int) -> tuple[int, dict, float, int]:
        attempts = 0
        backoff = 0.02
        while True:
            attempts += 1
            t0 = time.perf_counter()
            status, body = http(
                "POST",
                "/v1/claims",
                {"order_id": order, "count": count, "station": station},
                timeout=120,
            )
            client_ms = (time.perf_counter() - t0) * 1000.0
            # 满额 503：单号未被受理、不占条码，退避后重发同一单。
            if status == 503 and body.get("detail", {}).get("error") == "capacity_exceeded":
                time.sleep(backoff)
                backoff = min(backoff * 2, 0.2)
                continue
            return status, body, client_ms, attempts

    def worker(i: int) -> None:
        station = f"ST-{i + 1:02d}"
        order = f"D3-{run}-{i + 1:02d}"
        try:
            barrier.wait(timeout=15)
            status, body, client_ms, attempts = claim_with_retry(
                order, station, 3 + (i % 4)
            )
            results[station] = (client_ms, status, body, attempts)
        except Exception as exc:  # noqa: BLE001 - report and fail below
            errors[station] = exc

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(STATIONS)]
    wall0 = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=180)
    wall_ms = (time.perf_counter() - wall0) * 1000.0

    s, m1 = http("GET", "/metrics")
    http("POST", "/admin/fsync-delay", {"ms": 0})  # restore

    if errors:
        for station, exc in errors.items():
            print(f"  {station}: ERROR {exc!r}")
        raise SystemExit("FAIL: some stations failed")

    fsyncs = m1["fsync_count"] - m0["fsync_count"]
    rejected = m1.get("capacity_rejections_total", 0) - m0.get("capacity_rejections_total", 0)

    print(
        f"[3] results (wall time {wall_ms:.0f} ms, fsyncs issued: {fsyncs}, "
        f"503 retries rejected at the cap: {rejected})"
    )
    print(f"    {'station':8} {'range':>11} {'wait_ms':>10} {'fsync_ms':>10} {'client_ms':>10} {'tries':>6}")
    intervals = []
    total_tries = 0
    for station in sorted(results):
        client_ms, status, body, attempts = results[station]
        total_tries += attempts
        assert status == 200, (station, status, body)
        assert not body["replayed"], (station, body)
        intervals.append((body["start"], body["end"]))
        print(
            f"    {station:8} {body['start']:>5}-{body['end']:<5} "
            f"{body['wait_ms']:>10.1f} {body['fsync_ms']:>10.1f} {client_ms:>10.1f} "
            f"{attempts:>6}"
        )
    if total_tries > STATIONS:
        print(f"    (stations re-sent retryable 503s; {total_tries - STATIONS} extra POST attempts)")

    print("[4] verify: no two ranges overlap")
    intervals.sort()
    for (s1, e1), (s2, e2) in zip(intervals, intervals[1:]):
        assert e1 < s2, f"overlap: {s1}-{e1} vs {s2}-{e2}"
    print(f"    {len(intervals)} ranges disjoint: "
          + ", ".join(f"{a}-{b}" for a, b in intervals))

    print("[5] verify: one fsync per fresh claim (no batching, none lost)")
    assert fsyncs == STATIONS, f"expected {STATIONS} fsyncs, got {fsyncs}"
    assert m1["fsync_count"] >= m0["fsync_count"]

    print(
        f"PASS demo3: {STATIONS} concurrent claims, {fsyncs} fsyncs, "
        f"{rejected} cap-503s retried successfully, "
        f"wall {wall_ms:.0f} ms (~{DELAY_MS} ms/claim serialized on the slow disk)"
    )


if __name__ == "__main__":
    main()
