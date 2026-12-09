"""Core allocation logic: contiguous, non-overlapping barcode ranges.

A range counts as issued if and only if its WAL record is complete and
fsync'd. The in-memory map is just a cache of the WAL, rebuilt on startup.
The threading lock serializes claim() so concurrent stations can never
receive overlapping ranges.

Backpressure (待落盘上限)
------------------------
While the disk is busy, stations pile up new inspection orders and resend
anything without a receipt. ``submit_claim`` admits at most ``max_pending``
distinct orders that are not yet durable (the one currently writing to the
WAL counts as well). Every admitted order owns exactly one slot until its
record is fsync'd; a slot is never released by a client disconnect because
the durable write runs to completion server-side.

  * free slot            -> order is admitted and written; the success
                            receipt is returned only after fsync;
  * cap full, new order  -> ``CapacityExceeded`` (HTTP 503, retryable);
                            no barcode is assigned and nothing is written;
  * same order + count
    already pending      -> the retransmit joins the original job and waits
                            for its receipt (or asks for a pending hint);
  * same order + count
    different while pend -> ``CountConflict`` (HTTP 409).
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

from .metrics import Metrics
from .wal import Wal, scan


@dataclass(frozen=True)
class Allocation:
    order_id: str
    start: int
    count: int

    @property
    def end(self) -> int:
        return self.start + self.count - 1


class CountConflict(Exception):
    """Same inspection order re-claiming with a different piece count.

    Works both for an order that already holds a durable range (``existing``
    is an :class:`Allocation`) and for an order that is only admitted and
    still waiting for its WAL write (``state="pending"``, no range yet).
    """

    def __init__(
        self,
        existing: Allocation | None = None,
        requested_count: int = 0,
        *,
        order_id: str | None = None,
        existing_count: int | None = None,
        existing_range: tuple[int, int] | None = None,
        state: str = "issued",
    ):
        if existing is not None:
            self.order_id = existing.order_id
            self.existing_count = existing.count
            self.existing_range = (existing.start, existing.end)
            # Backwards-compatible view used by the unit tests.
            self.existing = existing
        else:
            self.order_id = order_id or ""
            self.existing_count = (
                existing_count if existing_count is not None else requested_count
            )
            self.existing_range = existing_range
            self.existing = None
        self.requested_count = requested_count
        # "issued" = durable range returned; "pending" = admitted, fsync pending.
        self.state = state
        if self.existing_range is not None:
            where = f"range {self.existing_range[0]}-{self.existing_range[1]}"
        else:
            where = "no range assigned yet (waiting for disk persistence)"
        super().__init__(
            f"order {self.order_id!r} already has {self.existing_count} pieces "
            f"({where}, state={state}); got request for {requested_count}"
        )


class CapacityExceeded(Exception):
    """All pending-persistence slots are occupied.

    The caller (a labeling station) should retry the same new order later;
    the rejected order never touched a barcode or the WAL.
    """

    def __init__(self, limit: int, pending: int):
        self.limit = limit
        self.pending = pending
        super().__init__(
            f"pending write capacity full: {pending}/{limit} new orders "
            "awaiting disk persistence; retry later"
        )


@dataclass
class PendingJob:
    """One admitted order whose WAL record has not been fsync'd yet."""

    order_id: str
    count: int
    station: str | None
    admitted_at: float
    event: threading.Event = field(default_factory=threading.Event)
    result: ClaimResult | None = None
    error: BaseException | None = None


@dataclass(frozen=True)
class ClaimResult:
    allocation: Allocation
    replayed: bool  # True = idempotent replay / deduped retransmit
    wait_ms: float  # time spent waiting for the allocation lock / original job
    fsync_ms: float


@dataclass(frozen=True)
class RecoveryInfo:
    records_replayed: int
    orders: int
    next_start: int
    torn_tail: bool
    truncated_bytes: int
    wal_bytes: int

    def as_dict(self) -> dict:
        return {
            "records_replayed": self.records_replayed,
            "orders": self.orders,
            "next_start": self.next_start,
            "torn_tail": self.torn_tail,
            "truncated_bytes": self.truncated_bytes,
            "wal_bytes": self.wal_bytes,
        }


class Allocator:
    def __init__(
        self,
        wal: Wal,
        metrics: Metrics | None = None,
        max_pending: int = 0,
    ):
        self._wal = wal
        self._metrics = metrics
        # Write serialization: held across range assignment + WAL append +
        # publish so concurrent writers can never interleave numbering.
        self._lock = threading.Lock()
        # Guards the durable in-memory map / next_start for *readers*
        # (GET / state / admission existence checks). Never held across disk
        # I/O, so a query never waits for an in-progress fsync.
        self._state_lock = threading.Lock()
        self._allocations: dict[str, Allocation] = {}
        self._next_start = 1
        self._seq = 0

        # Pending-persistence admission control. ``max_pending <= 0``
        # disables the cap (unlimited), which keeps direct Allocator use and
        # the original test suite unchanged.
        self._max_pending = max(0, int(max_pending))
        self._pending_lock = threading.Lock()
        self._pending: dict[str, PendingJob] = {}
        self._slots_used = 0

    @property
    def max_pending(self) -> int:
        return self._max_pending

    def set_max_pending(self, value: int) -> int:
        """Resize the cap at runtime (admin/demo hook). 0 means unlimited."""
        with self._pending_lock:
            self._max_pending = max(0, int(value))
            return self._max_pending

    def recover(self) -> RecoveryInfo:
        """Rebuild state from the WAL, truncating a torn tail if present."""
        result = scan(self._wal.path)
        with self._state_lock:
            for rec in result.records:
                alloc = Allocation(str(rec["order_id"]), int(rec["start"]), int(rec["count"]))
                self._allocations[alloc.order_id] = alloc
                self._next_start = max(self._next_start, alloc.start + alloc.count)
                self._seq = max(self._seq, int(rec.get("seq", 0)))
        self._wal.open(truncate_to=result.valid_bytes if result.torn_tail else None)
        return RecoveryInfo(
            records_replayed=len(result.records),
            orders=len(self._allocations),
            next_start=self._next_start,
            torn_tail=result.torn_tail,
            truncated_bytes=result.file_bytes - result.valid_bytes,
            wal_bytes=result.file_bytes,
        )

    def claim(self, order_id: str, count: int) -> ClaimResult:
        """Durable allocation for an already-admitted (or uncapped) order.

        Serialized by ``self._lock``: check the durable map, assign the next
        contiguous range, append+fsync the WAL, then publish in memory.
        """
        t0 = time.perf_counter()
        with self._lock:
            wait_ms = (time.perf_counter() - t0) * 1000.0
            existing = self._allocations.get(order_id)
            if existing is not None:
                if existing.count != count:
                    raise CountConflict(existing, count)
                # Idempotent replay: no new write, no fsync needed.
                return ClaimResult(existing, True, wait_ms, 0.0)
            alloc = Allocation(order_id, self._next_start, count)
            self._seq += 1
            record = {
                "seq": self._seq,
                "order_id": order_id,
                "start": alloc.start,
                "count": count,
                "ts": time.time(),
            }
            # Fsync first, then update memory. If append raises, no in-memory
            # state changes and the range is not burned.
            fsync_ms = self._wal.append(record)
            with self._state_lock:
                self._allocations[order_id] = alloc
                self._next_start += count
            if self._metrics is not None:
                self._metrics.record_fsync(fsync_ms)
            return ClaimResult(alloc, False, wait_ms, fsync_ms)

    # ------------------------------------------------------------------
    # Admission-controlled entry point used by the HTTP API
    # ------------------------------------------------------------------

    def capacity_snapshot(self) -> dict:
        """Current pending-slot usage (safe to call from query endpoints)."""
        with self._pending_lock:
            return {
                "max_pending": self._max_pending,
                "pending_current": self._slots_used,
                "pending_orders": [
                    {
                        "order_id": job.order_id,
                        "count": job.count,
                        "station": job.station,
                        "admitted_at": job.admitted_at,
                    }
                    for job in self._pending.values()
                ],
            }

    def get_status(self, order_id: str) -> tuple[str, Allocation | PendingJob | None]:
        """Return ``("issued", Allocation)``, ``("pending", PendingJob)``
        or ``("not_accepted", None)`` without waiting for disk I/O."""
        with self._state_lock:
            alloc = self._allocations.get(order_id)
        if alloc is not None:
            return "issued", alloc
        with self._pending_lock:
            job = self._pending.get(order_id)
        if job is not None:
            return "pending", job
        return "not_accepted", None

    def submit_claim(
        self,
        order_id: str,
        count: int,
        station: str | None = None,
        *,
        wait_for_original: bool = True,
    ) -> ClaimResult | PendingJob:
        """Admit a new order under the pending cap and persist it.

        Returns a :class:`ClaimResult` when a receipt is available (the
        originating request gets its fresh receipt only after fsync; a
        same-order retransmit joins the in-flight job and gets the original
        range marked as replayed).

        If ``wait_for_original=False`` and the order is already pending,
        the :class:`PendingJob` is returned immediately so the caller can
        answer "accepted, retry later" (HTTP 202).

        Raises :class:`CapacityExceeded` when the cap is full and this is a
        genuinely new order, or :class:`CountConflict` for a count mismatch.
        """
        # 1) Durable already? Idempotent replay / conflict, no slot needed.
        #    Uses the state lock only: never blocks on an in-progress fsync.
        with self._state_lock:
            existing = self._allocations.get(order_id)
        if existing is not None:
            if existing.count != count:
                raise CountConflict(existing, count)
            return ClaimResult(existing, True, 0.0, 0.0)

        # 2) Already admitted and still waiting for disk? Attach or conflict.
        with self._pending_lock:
            job = self._pending.get(order_id)
            if job is not None:
                if job.count != count:
                    raise CountConflict(
                        None,
                        count,
                        order_id=order_id,
                        existing_count=job.count,
                        state="pending",
                    )
                joining = True
            else:
                if self._max_pending > 0 and self._slots_used >= self._max_pending:
                    raise CapacityExceeded(self._max_pending, self._slots_used)
                job = PendingJob(
                    order_id=order_id, count=count, station=station,
                    admitted_at=time.time(),
                )
                self._pending[order_id] = job
                self._slots_used += 1
                joining = False

        if joining:
            if not wait_for_original:
                return job
            t0 = time.perf_counter()
            # The originating request always signals the event in finally,
            # including on write failure; client disconnects do not stop it.
            job.event.wait()
            join_wait_ms = (time.perf_counter() - t0) * 1000.0
            if job.error is not None:
                raise job.error
            assert job.result is not None
            return ClaimResult(
                job.result.allocation,
                True,
                join_wait_ms,
                job.result.fsync_ms,
            )

        # 3) This request owns the slot and runs the serialized WAL write.
        #    The slot is released only after the durable outcome is known,
        #    so a disconnect mid-write leaves the order occupying its slot.
        try:
            result = self.claim(order_id, count)
            job.result = result
            return result
        except BaseException as exc:  # propagated to the caller, but always free slot
            job.error = exc
            raise
        finally:
            job.event.set()
            with self._pending_lock:
                self._pending.pop(order_id, None)
                if self._slots_used > 0:
                    self._slots_used -= 1

    def get(self, order_id: str) -> Allocation | None:
        with self._state_lock:
            return self._allocations.get(order_id)

    def snapshot(self) -> dict:
        with self._state_lock:
            return {
                "next_start": self._next_start,
                "orders": {
                    oid: {"start": a.start, "end": a.end, "count": a.count}
                    for oid, a in sorted(self._allocations.items())
                },
            }

    def close(self) -> None:
        self._wal.close()
