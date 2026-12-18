"""One benchmark client: operation parameters, client-side state, retries, recording.

A client is a thread with its own connection, sampler and state:
  cart       the cart it is filling (W3)
  pipeline   orders it placed that are still pending/paid/shipped, oldest first;
             order_status_update moves the oldest one step towards 'delivered'
Rows it inserts take ids from a block no other client uses (base + offset + 1 +
i * stride), above the highest id that existed when the run started.

Latency is measured around the whole operation, retries and their backoff
included: it is the time the caller waited. Operations are attributed to the phase
(warmup or measurement) and to the second in which they complete; operations that
complete after the end of the measurement window are discarded.
"""

from __future__ import annotations

import random
import time
from collections import Counter, deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from .access import HISTORY_LIMIT, Line, Sampler, now_ms
from .histogram import Histogram
from .stores import RETRYABLE, NewOrder, OutOfStock, Store
from .stores.base import CONNECTION, OTHER
from .workloads import MixPicker, Workload

PIPELINE_NEXT = {"pending": "paid", "paid": "shipped", "shipped": "delivered"}
MAX_PIPELINE = 10_000
BACKOFF_BASE_S = 0.001
BACKOFF_CAP_S = 0.050
ERROR_SAMPLES_PER_KIND = 3

OK, ERROR, ABORTED = 0, 1, 2


class IdBlock:
    """Ids base + offset + 1 + i * stride: disjoint across the run's clients."""

    __slots__ = ("next_value", "stride")

    def __init__(self, base: int, offset: int, stride: int) -> None:
        self.next_value = base + offset + 1
        self.stride = stride

    def take(self) -> int:
        value = self.next_value
        self.next_value += self.stride
        return value


@dataclass
class Cart:
    order_id: int
    created_ms: int
    target: int
    lines: list[Line]


@dataclass
class Prepared:
    call: Callable[[], Any]
    finish: Callable[[Any], tuple[int, bool]]   # result -> (rows, found)


# ---- recording -------------------------------------------------------------------------
class OpStats:
    __slots__ = ("hist", "ok", "errors", "aborted", "not_found", "rows", "fallbacks")

    def __init__(self) -> None:
        self.hist = Histogram()
        self.ok = 0
        self.errors = 0
        self.aborted = 0
        self.not_found = 0
        self.rows = 0
        self.fallbacks = 0

    def merge(self, other: OpStats) -> None:
        self.hist.merge(other.hist)
        self.ok += other.ok
        self.errors += other.errors
        self.aborted += other.aborted
        self.not_found += other.not_found
        self.rows += other.rows
        self.fallbacks += other.fallbacks


class SecondStats:
    __slots__ = ("ok", "errors", "aborted", "hist")

    def __init__(self) -> None:
        self.ok = 0
        self.errors = 0
        self.aborted = 0
        self.hist = Histogram()

    def merge(self, other: SecondStats) -> None:
        self.ok += other.ok
        self.errors += other.errors
        self.aborted += other.aborted
        self.hist.merge(other.hist)


@dataclass
class PhaseStats:
    ops: dict[str, OpStats] = field(default_factory=dict)
    events: Counter = field(default_factory=Counter)       # every failed attempt, by kind
    errors: Counter = field(default_factory=Counter)       # operations that finally failed, by kind
    retries: int = 0

    def op(self, name: str) -> OpStats:
        stats = self.ops.get(name)
        if stats is None:
            stats = self.ops[name] = OpStats()
        return stats

    def merge(self, other: PhaseStats) -> None:
        for name, stats in other.ops.items():
            self.op(name).merge(stats)
        self.events.update(other.events)
        self.errors.update(other.errors)
        self.retries += other.retries


@dataclass
class Recorder:
    warmup: PhaseStats = field(default_factory=PhaseStats)
    measure: PhaseStats = field(default_factory=PhaseStats)
    seconds: dict[int, SecondStats] = field(default_factory=dict)  # by second since run start
    discarded: int = 0                                              # completed after the window
    error_samples: dict[str, list[str]] = field(default_factory=dict)

    def second(self, index: int) -> SecondStats:
        stats = self.seconds.get(index)
        if stats is None:
            stats = self.seconds[index] = SecondStats()
        return stats

    def sample_error(self, kind: str, exc: BaseException) -> None:
        samples = self.error_samples.setdefault(kind, [])
        if len(samples) < ERROR_SAMPLES_PER_KIND:
            text = f"{type(exc).__name__}: {exc}"[:300]
            if text not in samples:
                samples.append(text)

    def merge(self, other: Recorder) -> Recorder:
        self.warmup.merge(other.warmup)
        self.measure.merge(other.measure)
        for index, stats in other.seconds.items():
            self.second(index).merge(stats)
        self.discarded += other.discarded
        for kind, samples in other.error_samples.items():
            mine = self.error_samples.setdefault(kind, [])
            for s in samples:
                if len(mine) < ERROR_SAMPLES_PER_KIND and s not in mine:
                    mine.append(s)
        return self


# ---- the client --------------------------------------------------------------------------
class Client:
    def __init__(self, store: Store, sampler: Sampler, workload: Workload, *, order_ids: IdBlock,
                 ledger_ids: IdBlock, max_attempts: int, rng_seed: int) -> None:
        self.store = store
        self.s = sampler
        self.workload = workload
        self.order_ids = order_ids
        self.ledger_ids = ledger_ids
        self.max_attempts = max_attempts
        self.rng = random.Random(rng_seed)
        self.picker = MixPicker(workload)
        self.cart: Cart | None = None
        self.pipeline: deque[tuple[int, int, str]] = deque()

    # ---- parameters ----------------------------------------------------------------------
    def new_order(self, status: str, payment_method: str, n_lines: int | None = None) -> NewOrder:
        lines = self.s.lines(n_lines if n_lines is not None else self.s.item_count())
        return NewOrder(order_id=self.order_ids.take(), user_id=self.s.user_id(), status=status,
                        payment_method=payment_method, address=self.s.address(), created_ms=now_ms(),
                        lines=tuple(lines))

    def _track(self, order_id: int, created_ms: int, status: str) -> None:
        if len(self.pipeline) < MAX_PIPELINE:
            self.pipeline.append((order_id, created_ms, status))

    def prepare(self, op: str) -> Prepared | None:
        """Parameters for `op`, or None when the client has no state for it (use the fallback)."""
        st = self.store
        if op == "product_view":
            pid = self.s.product_id()
            return Prepared(lambda: st.product_view(pid), lambda r: (r, r > 0))
        if op == "user_view":
            uid = self.s.user_id()
            return Prepared(lambda: st.user_view(uid), lambda r: (r, r > 0))
        if op == "order_view":
            oid, created = self.s.recent_order()
            return Prepared(lambda: st.order_view(oid, created), lambda r: (r, r > 0))
        if op == "order_history":
            uid, status, lo, hi = self.s.history_query()
            return Prepared(lambda: st.order_history(uid, status, lo, hi, HISTORY_LIMIT), lambda r: (r, True))
        if op == "cart_view":
            cart = self.cart
            if cart is None:
                return None
            return Prepared(lambda: st.order_view(cart.order_id, cart.created_ms), lambda r: (r, r > 0))
        if op == "product_price_update":
            pid, base = self.s.product()
            price, ts = self.s.new_price(base), now_ms()
            return Prepared(lambda: st.product_price_update(pid, price, ts), lambda r: (r, r > 0))
        if op == "place_order":
            order = self.new_order("pending", self.s.payment_method())

            def placed(_: Any) -> tuple[int, bool]:
                self._track(order.order_id, order.created_ms, "pending")
                return order.item_count, True

            return Prepared(lambda: st.place_order(order), placed)
        if op == "order_status_update":
            if not self.pipeline:
                return None
            oid, created, status = self.pipeline[0]
            nxt, ts = PIPELINE_NEXT[status], now_ms()

            def advanced(r: int) -> tuple[int, bool]:
                self.pipeline.popleft()
                if nxt != "delivered":
                    self._track(oid, created, nxt)
                return r, r > 0

            return Prepared(lambda: st.order_status_update(oid, created, nxt, ts), advanced)
        if op == "cart_update":
            return self._cart_update()
        if op == "stock_receipt":
            pid, qty, lid, ts = self.s.product_id(), self.s.restock_quantity(), self.ledger_ids.take(), now_ms()
            return Prepared(lambda: st.stock_receipt(lid, pid, qty, ts), lambda r: (1, True))
        if op == "checkout":
            order = self.new_order("paid", self.s.payment_method())
            ledger = tuple(self.ledger_ids.take() for _ in order.lines)
            return Prepared(lambda: st.checkout(order, ledger), lambda r: (order.item_count, True))
        raise ValueError(f"unknown operation {op}")

    def _cart_update(self) -> Prepared:
        st, cart = self.store, self.cart
        if cart is None:
            order = self.new_order("cart", "none", n_lines=1)

            def opened(_: Any) -> tuple[int, bool]:
                self.cart = Cart(order.order_id, order.created_ms, self.s.item_count(), list(order.lines))
                return 1, True

            return Prepared(lambda: st.cart_open(order), opened)
        if len(cart.lines) < cart.target:
            line = self.s.line(len(cart.lines) + 1, {x.product_id for x in cart.lines})
            ts = now_ms()

            def added(r: int) -> tuple[int, bool]:
                if r:
                    cart.lines.append(line)
                else:
                    self.cart = None  # the cart is gone: start a new one next time
                return r, r > 0

            return Prepared(lambda: st.cart_add(cart.order_id, cart.created_ms, line, ts), added)
        payment, ts = self.s.payment_method(), now_ms()

        def submitted(r: int) -> tuple[int, bool]:
            self.cart = None
            if r:
                self._track(cart.order_id, cart.created_ms, "pending")
            return r, r > 0

        return Prepared(lambda: st.cart_submit(cart.order_id, cart.created_ms, payment, ts), submitted)

    # ---- execution -----------------------------------------------------------------------
    def execute(self, prep: Prepared, deadline_ns: int, events: list[str], rec: Recorder
                ) -> tuple[int, int, bool, str | None]:
        """Runs with retries. Returns (outcome, rows, found, error kind)."""
        attempt = 0
        while True:
            attempt += 1
            try:
                result = prep.call()
            except OutOfStock:
                return ABORTED, 0, True, None
            except Exception as exc:  # classified below; nothing escapes a client
                kind = self.store.classify(exc)
                events.append(kind)
                rec.sample_error(kind, exc)
                if kind in RETRYABLE and attempt < self.max_attempts and time.monotonic_ns() < deadline_ns:
                    time.sleep(self.rng.uniform(0, min(BACKOFF_CAP_S, BACKOFF_BASE_S * (2 ** attempt))))
                    continue
                if kind in (CONNECTION, OTHER):
                    self._recover()
                return ERROR, 0, False, kind
            rows, found = prep.finish(result)
            return OK, rows, found, None

    def _recover(self) -> None:
        try:
            self.store.reconnect()
        except Exception:
            time.sleep(0.5)  # server unreachable: don't spin; the next operation retries the connect

    def run(self, rec: Recorder, t_start: int, t_measure: int, t_end: int, stop: Callable[[], bool],
            counters: Any = None, slot: int = 0) -> None:
        """The closed loop: issue the next operation as soon as the previous one completes."""
        mix = self.picker
        fallbacks = self.workload.fallbacks
        rand = self.rng.randrange
        mono, perf = time.monotonic_ns, time.perf_counter_ns
        events: list[str] = []
        lead = t_start - mono()
        if lead > 0:  # every client starts on the same tick (all connected before it)
            time.sleep(lead / 1e9)
        while True:
            if mono() >= t_end or stop():
                return
            op = mix(rand(100))
            prep = self.prepare(op)
            fell_back = False
            if prep is None:
                op, fell_back = fallbacks[op], True
                prep = self.prepare(op)
                if prep is None:  # a fallback never depends on state; defensive
                    raise RuntimeError(f"fallback {op} has no parameters")
            events.clear()
            t0 = perf()
            outcome, rows, found, kind = self.execute(prep, t_end, events, rec)
            latency_us = (perf() - t0) // 1000
            done = mono()
            if done >= t_end:
                rec.discarded += 1
                return
            phase = rec.measure if done >= t_measure else rec.warmup
            stats = phase.op(op)
            if fell_back:
                stats.fallbacks += 1
            for ev in events:
                phase.events[ev] += 1
            if len(events) > (1 if outcome == ERROR else 0):
                phase.retries += len(events) - (1 if outcome == ERROR else 0)
            sec = rec.second((done - t_start) // 1_000_000_000)
            if outcome == OK:
                stats.ok += 1
                stats.rows += rows
                if not found:
                    stats.not_found += 1
                stats.hist.record(latency_us)
                sec.ok += 1
                sec.hist.record(latency_us)
            elif outcome == ABORTED:
                stats.aborted += 1
                sec.aborted += 1
            else:
                stats.errors += 1
                phase.errors[kind] += 1
                sec.errors += 1
            if counters is not None:  # live progress: [slot] completed, [slot + 1] failed
                counters[slot + (1 if outcome == ERROR else 0)] += 1
                if outcome == ERROR:
                    counters[slot + 1] += 1
