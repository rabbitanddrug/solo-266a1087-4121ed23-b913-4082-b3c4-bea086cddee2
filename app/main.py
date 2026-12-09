"""FastAPI service: single-machine barcode-range allocator with WAL durability.

打标工位凭送检单号 + 试片数领一段连续条码：
  - 不同单的号段并发也不重叠（进程内锁串行化，先刷盘后改内存）；
  - 同单重试取回原号段（幂等）；片数变了报 409 冲突（待落盘阶段同样）；
  - 领号先写 WAL 并 fsync，刷盘成功才回执；
  - 待落盘新单数受 ``MAX_PENDING_CLAIMS`` 上限约束（正在写盘的也算，
    每个单号一个名额）：满额时其他新单立即收到可重试的 503，不占条码；
  - 待落盘的同单同片数重传会等原回执（也可用 ``Prefer: respond-async``
    立即得到 202“已受理、稍后重试”）；
  - 查号不等待写盘：200 + ``status=issued/pending``，未受理 404；
  - 崩溃恢复时重放 WAL，末尾半条记录截断忽略、不算领用。
"""
from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .allocator import (
    Allocator,
    CapacityExceeded,
    CountConflict,
    PendingJob,
)
from .metrics import Metrics
from .wal import Wal

# Environment variables accepted for the pending-persistence cap, most
# specific first. docker-compose.yml sets MAX_PENDING_CLAIMS.
_MAX_PENDING_ENV = (
    "MAX_PENDING_CLAIMS",
    "MAX_PENDING",
    "PENDING_LIMIT",
    "MAX_PENDING_WRITES",
)


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    return default if raw is None else raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return default if raw is None else int(raw)


def _env_int_first(names: tuple[str, ...], default: int) -> int:
    for name in names:
        raw = os.environ.get(name)
        if raw is not None and raw.strip() != "":
            return int(raw)
    return default


class ClaimRequest(BaseModel):
    order_id: str = Field(min_length=1, max_length=128, description="送检单号")
    count: int = Field(ge=1, le=1_000_000, description="试片数")
    station: str | None = Field(default=None, max_length=64, description="打标工位号（可选，仅用于统计）")


class FsyncDelayRequest(BaseModel):
    ms: int = Field(ge=0, le=10_000)


class PendingCapacityRequest(BaseModel):
    max_pending: int = Field(ge=0, le=100_000, description="同时待落盘新单上限，0=不限")


def create_app(
    wal_path: str | None = None,
    fsync_delay_ms: int | None = None,
    enable_crash_injection: bool | None = None,
    max_pending: int | None = None,
    # Aliases kept so callers/tests can use the naming they prefer.
    pending_limit: int | None = None,
    max_pending_claims: int | None = None,
) -> FastAPI:
    wal_path = wal_path or os.environ.get("WAL_PATH", os.path.join("data", "allocator.wal"))
    if fsync_delay_ms is None:
        fsync_delay_ms = _env_int("FSYNC_DELAY_MS", 0)
    if enable_crash_injection is None:
        enable_crash_injection = _env_bool("ENABLE_CRASH_INJECTION", False)
    if max_pending is None:
        max_pending = pending_limit if pending_limit is not None else max_pending_claims
    if max_pending is None:
        max_pending = _env_int_first(_MAX_PENDING_ENV, 0)

    metrics = Metrics()
    wal = Wal(wal_path, fsync_delay_ms=fsync_delay_ms)
    allocator = Allocator(wal, metrics, max_pending=max_pending)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.recovery = allocator.recover().as_dict()
        yield
        allocator.close()

    app = FastAPI(title="barcode-allocator", version="1.1.0", lifespan=lifespan)
    app.state.metrics = metrics
    app.state.wal = wal
    app.state.allocator = allocator
    app.state.enable_crash_injection = enable_crash_injection

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"status": "ok"}

    @app.post("/v1/claims")
    def claim(
        req: ClaimRequest,
        x_inject_crash: str | None = Header(default=None),
        prefer: str | None = Header(default=None),
    ):
        t0 = time.perf_counter()
        # ``Prefer: respond-async`` asks for the immediate pending hint when
        # this exact order is already being persisted; the default is to wait
        # for the original receipt (the spec permits either behaviour).
        async_hint = bool(prefer and "respond-async" in prefer.lower())
        try:
            submission = allocator.submit_claim(
                req.order_id, req.count, req.station,
                wait_for_original=not async_hint,
            )
        except CapacityExceeded as exc:
            # Full: reject THIS new order immediately. No range assigned, no
            # WAL record -> the client may retry and take a fresh slot later.
            metrics.record_capacity_rejection()
            raise HTTPException(
                status_code=503,
                headers={"Retry-After": "1"},
                detail={
                    "error": "capacity_exceeded",
                    "message": (
                        f"pending persistence capacity reached "
                        f"({exc.pending}/{exc.limit}); retry the same order"
                    ),
                    "order_id": req.order_id,
                    "limit": exc.limit,
                    "pending": exc.pending,
                    "retryable": True,
                },
            ) from exc
        except CountConflict as exc:
            metrics.record_conflict()
            detail = {
                "error": "count_conflict",
                "order_id": exc.order_id,
                "existing_count": exc.existing_count,
                "requested_count": exc.requested_count,
                "state": exc.state,
            }
            if exc.existing_range is not None:
                detail["existing_range"] = [exc.existing_range[0], exc.existing_range[1]]
            raise HTTPException(status_code=409, detail=detail) from exc

        # A retransmit of an order that is still pending, with the async hint:
        # accept it and tell the station to poll/retry. No second write.
        if isinstance(submission, PendingJob):
            return JSONResponse(
                status_code=202,
                headers={"Retry-After": "1"},
                content={
                    "order_id": submission.order_id,
                    "status": "pending",
                    "state": "accepted_pending",
                    "count": submission.count,
                    "accepted_at": submission.admitted_at,
                    "message": "order accepted and waiting for disk persistence; retry or GET the order status",
                    "retryable": True,
                },
            )

        result = submission
        total_ms = (time.perf_counter() - t0) * 1000.0
        alloc = result.allocation
        if not result.replayed:
            metrics.record_admission()
        metrics.record_claim(
            {
                "ts": time.time(),
                "station": req.station,
                "order_id": alloc.order_id,
                "start": alloc.start,
                "end": alloc.end,
                "count": alloc.count,
                "replayed": result.replayed,
                "status": "issued",
                "wait_ms": round(result.wait_ms, 3),
                "fsync_ms": round(result.fsync_ms, 3),
                "total_ms": round(total_ms, 3),
            }
        )
        if app.state.enable_crash_injection and x_inject_crash == "after-fsync" and not result.replayed:
            # 演示钩子：模拟“刷盘后、回执前断电”。WAL 已持久化，进程直接退出，
            # 响应永远发不出去；客户端稍后重试应取回原号段。仅对首次受理的
            # 新单触发（合并到在途原单的重传不会再次触发）。
            os._exit(1)
        return {
            "order_id": alloc.order_id,
            "start": alloc.start,
            "end": alloc.end,
            "count": alloc.count,
            "status": "issued",
            "replayed": result.replayed,
            "wait_ms": round(result.wait_ms, 3),
            "fsync_ms": round(result.fsync_ms, 3),
            "total_ms": round(total_ms, 3),
        }

    @app.get("/v1/claims/{order_id}")
    def get_claim(order_id: str) -> dict:
        # Never waits for disk I/O: report the order's current state.
        state, obj = allocator.get_status(order_id)
        if state == "issued":
            return {
                "order_id": obj.order_id,
                "start": obj.start,
                "end": obj.end,
                "count": obj.count,
                "status": "issued",
                "state": "range_issued",
            }
        if state == "pending":
            return {
                "order_id": obj.order_id,
                "count": obj.count,
                "station": obj.station,
                "status": "pending",
                "state": "accepted_pending",
                "accepted_at": obj.admitted_at,
                "message": "accepted; WAL persistence in progress, no barcode range yet",
            }
        raise HTTPException(
            status_code=404,
            detail={
                "error": "not_found",
                "order_id": order_id,
                "status": "not_accepted",
            },
        )

    @app.get("/v1/state")
    def state() -> dict:
        snap = allocator.snapshot()
        return {
            "next_start": snap["next_start"],
            "orders_total": len(snap["orders"]),
            "orders": snap["orders"],
            "capacity": allocator.capacity_snapshot(),
            "recovery": getattr(app.state, "recovery", None),
        }

    @app.get("/metrics")
    def get_metrics() -> dict:
        snap = metrics.snapshot()
        cap = allocator.capacity_snapshot()
        snap["wal"] = {"path": wal.path, "fsync_delay_ms": wal.fsync_delay_ms}
        snap["recovery"] = getattr(app.state, "recovery", None)
        snap["capacity"] = cap
        snap["pending_limit"] = cap["max_pending"]
        snap["pending_current"] = cap["pending_current"]
        return snap

    @app.post("/admin/fsync-delay")
    def set_fsync_delay(req: FsyncDelayRequest) -> dict:
        old = wal.fsync_delay_ms
        wal.fsync_delay_ms = req.ms
        return {"old_ms": old, "new_ms": req.ms}

    @app.post("/admin/pending-capacity")
    def set_pending_capacity(req: PendingCapacityRequest) -> dict:
        old = allocator.max_pending
        allocator.set_max_pending(req.max_pending)
        return {"old_max_pending": old, "new_max_pending": req.max_pending}

    return app


app = create_app()
