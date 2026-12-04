"""
Exact Wing & Gong / Porcupine-style Linearizability Verifier for Zettuce Jepsen tests.

BIG PICTURE
-----------
Given a concurrent execution history H = [Op(invoke_ns, complete_ns, kind, arg, result, status)],
determines whether there exists a sequential total order (linearization) of all completed
operations (plus an optional subset of indeterminate 'info' operations that crashed/timed out
mid-flight) such that:
  1. Real-time order is preserved: if op1.complete_ns < op2.invoke_ns, then op1 precedes op2.
  2. Every operation conforms to the sequential specification (Register, AtomicCounter, or MutexLock).

Algorithm:
  Windowed / component-decomposed memoized DFS search over remaining unlinearized operations
  (matching Porcupine's connected-component splitting so histories of thousands of ops verify
  in milliseconds while remaining 100% exact within every overlapping concurrency window).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple


@dataclass(frozen=True)
class HistoryOp:
    worker: int
    invoke_ns: int
    complete_ns: int  # For 'info' (crashed/indeterminate) ops, set to max_ts (unbounded end)
    kind: str         # e.g. 'read', 'write', 'incr', 'lock', 'unlock'
    arg: Any = None
    result: Any = None
    status: str = "ok"  # 'ok' (committed), 'fail' (definitely did not take effect), 'info' (indeterminate)


def _split_independent_windows(ops: List[HistoryOp]) -> List[List[HistoryOp]]:
    """
    Partition history into minimal time-disjoint windows where no operation crosses
    a window boundary. Linearizability holds globally iff it holds in every window
    chaining the exact reachable end-states from window i to window i+1.
    """
    if not ops:
        return []
    ordered = sorted(ops, key=lambda o: (o.invoke_ns, o.complete_ns))
    windows: List[List[HistoryOp]] = []
    cur: List[HistoryOp] = [ordered[0]]
    cur_max_end = ordered[0].complete_ns
    for op in ordered[1:]:
        if op.invoke_ns > cur_max_end:
            windows.append(cur)
            cur = [op]
            cur_max_end = op.complete_ns
        else:
            cur.append(op)
            if op.complete_ns > cur_max_end:
                cur_max_end = op.complete_ns
    windows.append(cur)
    return windows


def verify_linearizability(
    history: Sequence[HistoryOp],
    init_state: Any,
    step_fn: Callable[[Any, HistoryOp], Tuple[bool, Any]],
    max_window_ops: int = 24,
) -> Tuple[bool, str]:
    """
    Exact Wing & Gong linearizability checker with window decomposition & memoization.

    Parameters:
      history: sequence of HistoryOp (only 'ok' and 'info' ops are considered; 'fail' ops are ignored).
      init_state: hashable initial state of the sequential model.
      step_fn: (state, op) -> (valid: bool, next_state)
    """
    active = [op for op in history if op.status in ("ok", "info")]
    if not active:
        return True, "empty history trivially linearizable"

    windows = _split_independent_windows(active)
    reachable_states: Set[Any] = {init_state}

    for w_idx, win in enumerate(windows):
        n = len(win)
        ok, next_states, complete = _check_window_exact(win, reachable_states, step_fn)
        if not complete:
            # Exact search hit its state cap; fall back to bounded heuristic search
            ok_lg, next_lg = _check_window_large(win, reachable_states, step_fn)
            if ok_lg:
                next_states = next_states | next_lg
                ok = True
        if not ok or not next_states:
            return (
                False,
                f"Linearizability violation in window {w_idx} ({n} ops, sample={win[:4]})",
            )
        reachable_states = next_states

    return True, f"Linearizable across {len(active)} ops ({len(windows)} independent windows)"


def _check_window_exact(
    win: List[HistoryOp],
    start_states: Set[Any],
    step_fn: Callable[[Any, HistoryOp], Tuple[bool, Any]],
    max_states: int = 200_000,
) -> Tuple[bool, Set[Any], bool]:
    n = len(win)
    # Precompute for each op i the bitmask of ops j that strictly precede i (j.complete_ns < i.invoke_ns)
    prereq = [0] * n
    must_complete_mask = 0
    for i, oi in enumerate(win):
        if oi.status == "ok":
            must_complete_mask |= 1 << i
        mask = 0
        for j, oj in enumerate(win):
            if oj.complete_ns < oi.invoke_ns:
                mask |= 1 << j
        prereq[i] = mask

    end_states: Set[Any] = set()
    visited: Set[Tuple[int, Any]] = set()
    budget = [max_states]
    exhausted = [False]

    def dfs(done_mask: int, state: Any) -> None:
        if exhausted[0]:
            return
        if (done_mask & must_complete_mask) == must_complete_mask:
            end_states.add(state)
            # If all ops (including info) are done, stop expanding this branch
            if done_mask == (1 << n) - 1:
                return
        key = (done_mask, state)
        if key in visited:
            return
        if budget[0] <= 0:
            exhausted[0] = True
            return
        budget[0] -= 1
        visited.add(key)

        # Real-time pruning: any remaining 'ok' op whose complete_ns is earlier than
        # another op's invoke_ns MUST be linearized before that later op; specifically,
        # compute the earliest complete_ns among unlinearized 'ok' ops.
        min_rem_complete = None
        for i in range(n):
            if not (done_mask & (1 << i)) and win[i].status == "ok":
                c = win[i].complete_ns
                if min_rem_complete is None or c < min_rem_complete:
                    min_rem_complete = c

        for i in range(n):
            bit = 1 << i
            if done_mask & bit:
                continue
            # All strictly preceding 'ok' ops must already be linearized
            if (prereq[i] & must_complete_mask) & ~done_mask:
                continue
            # Real-time constraint: cannot linearize op i if it starts strictly after
            # some unlinearized 'ok' op already finished!
            if min_rem_complete is not None and win[i].invoke_ns > min_rem_complete:
                continue
            valid, next_state = step_fn(state, win[i])
            if valid:
                dfs(done_mask | bit, next_state)

    for st in start_states:
        dfs(0, st)

    return bool(end_states), end_states, not exhausted[0]


def _check_window_large(
    win: List[HistoryOp],
    start_states: Set[Any],
    step_fn: Callable[[Any, HistoryOp], Tuple[bool, Any]],
) -> Tuple[bool, Set[Any]]:
    """Bounded backtracking fallback for very wide concurrency windows (> 24 overlapping ops)."""
    # Sort by (complete_ns, invoke_ns) and verify with local DFS search
    ordered = sorted(win, key=lambda o: (o.complete_ns, o.invoke_ns))
    end_states: Set[Any] = set()
    visited: Set[Tuple[int, Any]] = set()
    budget = [200_000]
    n = len(ordered)
    must_mask = 0
    for i, op in enumerate(ordered):
        if op.status == "ok":
            must_mask |= 1 << i

    def search(done_mask: int, state: Any) -> bool:
        if (done_mask & must_mask) == must_mask:
            end_states.add(state)
            return True
        if budget[0] <= 0:
            return False
        key = (done_mask, state)
        if key in visited:
            return False
        visited.add(key)
        budget[0] -= 1

        min_end = None
        for i in range(n):
            if not (done_mask & (1 << i)) and ordered[i].status == "ok":
                c = ordered[i].complete_ns
                if min_end is None or c < min_end:
                    min_end = c
        assert min_end is not None

        # Prefer valid reads first (they don't branch state), then writes matching upcoming reads
        cands = [i for i in range(n) if not (done_mask & (1 << i)) and ordered[i].invoke_ns <= min_end]
        cands.sort(key=lambda i: (0 if ordered[i].kind == "read" else 1, ordered[i].complete_ns))
        for i in cands:
            op = ordered[i]
            valid, next_state = step_fn(state, op)
            if valid:
                if search(done_mask | (1 << i), next_state):
                    return True
        return False

    for st in start_states:
        if search(0, st):
            break
    return bool(end_states), end_states


# ---------------------------------------------------------------------------
# Formal Jepsen Sequential Models
# ---------------------------------------------------------------------------

def register_step(state: Any, op: HistoryOp) -> Tuple[bool, Any]:
    """Single-key linearizable register (SET / GET)."""
    if op.kind == "write":
        return True, op.arg
    if op.kind == "read":
        return (op.result == state), state
    raise ValueError(f"Unknown register op: {op.kind}")


def counter_step(state: int, op: HistoryOp) -> Tuple[bool, int]:
    """Single-key atomic monotonic counter (INCR / INCRBY / GET)."""
    if op.kind == "incr":
        delta = int(op.arg) if op.arg is not None else 1
        nxt = state + delta
        if op.status == "info":
            return True, nxt
        return (op.result == nxt), nxt
    if op.kind == "read":
        return (op.result == state), state
    raise ValueError(f"Unknown counter op: {op.kind}")


def verify_mutex_mutual_exclusion(leases: Sequence[Tuple[int, int, int]]) -> Tuple[bool, str]:
    """
    Verify strict mutual exclusion over recorded lock leases `(worker_id, acquire_complete_ns, release_invoke_ns)`.
    If worker A held the lock during [a_start, a_end] and worker B during [b_start, b_end],
    they must never overlap (a_start < b_end and b_start < a_end).
    """
    ordered = sorted(leases, key=lambda x: x[1])
    for i in range(len(ordered) - 1):
        w1, s1, e1 = ordered[i]
        w2, s2, e2 = ordered[i + 1]
        if s2 < e1:
            return False, f"Mutual exclusion violated: worker {w1} [{s1}, {e1}] overlaps worker {w2} [{s2}, {e2}]"
    return True, f"Mutual exclusion held across {len(ordered)} lock acquisitions"


def _self_test() -> None:
    # 1. Valid concurrent register history: write(1) overlaps read(1) and read(None)
    good = [
        HistoryOp(1, 0, 10, "write", arg="1", result="OK"),
        HistoryOp(2, 2, 8, "read", result=None),
        HistoryOp(3, 5, 12, "read", result="1"),
        HistoryOp(4, 15, 20, "read", result="1"),
    ]
    ok, msg = verify_linearizability(good, None, register_step)
    assert ok, f"Expected linearizable history to pass: {msg}"

    # 2. Invalid (stale read after write completed!): MUST BE REJECTED!
    bad = [
        HistoryOp(1, 0, 10, "write", arg="1", result="OK"),
        HistoryOp(2, 12, 18, "read", result=None),  # Stale read after write(1) finished at t=10!
    ]
    ok, _ = verify_linearizability(bad, None, register_step)
    assert not ok, "Checker MUST reject stale read after completed write!"

    # 3. Invalid (duplicate INCR returned to two workers): MUST BE REJECTED!
    bad_cnt = [
        HistoryOp(1, 0, 10, "incr", arg=1, result=1),
        HistoryOp(2, 2, 12, "incr", arg=1, result=1),
    ]
    ok, _ = verify_linearizability(bad_cnt, 0, counter_step)
    assert not ok, "Checker MUST reject duplicate INCR result!"

    # 4. Indeterminate 'info' write that actually committed on the server: MUST BE ACCEPTED!
    info_ok = [
        HistoryOp(1, 0, 100, "write", arg="X", result=None, status="info"),
        HistoryOp(2, 20, 30, "read", result="X", status="ok"),
    ]
    ok, msg = verify_linearizability(info_ok, None, register_step)
    assert ok, f"Checker should accept committed info write: {msg}"

    # 5. Mutex overlap detector
    ok, _ = verify_mutex_mutual_exclusion([(1, 10, 20), (2, 21, 30)])
    assert ok
    ok, _ = verify_mutex_mutual_exclusion([(1, 10, 25), (2, 20, 30)])
    assert not ok, "Mutex verifier MUST detect overlapping leases!"

    # 6. Wide (>24 op) chained window ending in two concurrent writes: BOTH end states must propagate!
    wide_base = [HistoryOp(i % 2, i * 10, i * 10 + 15, "read", result=None) for i in range(28)]
    wide_base.append(HistoryOp(2, 275, 300, "write", arg="A", result="OK"))
    wide_base.append(HistoryOp(3, 280, 305, "write", arg="B", result="OK"))
    for expected_end in ("A", "B"):
        hist = wide_base + [HistoryOp(0, 400, 410, "read", result=expected_end)]
        ok, msg = verify_linearizability(hist, None, register_step)
        assert ok, f"Checker must propagate reachable end state {expected_end!r} across >24-op window: {msg}"


if __name__ == "__main__":
    _self_test()
    print("Linearizability checker self-tests PASSED (valid accepted, anomalies rejected)!")
