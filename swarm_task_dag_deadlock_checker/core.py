"""Core topological analysis, cycle extraction, lock conflict detection, and CPM scheduler."""
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple


VALID_LOCK_MODES = ("read", "write", "exclusive")


class DagValidationError(Exception):
    """Raised on malformed DAG input or strict validation failures."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class ResourceLock:
    """Shared resource lock held while executing a swarm task."""

    resource: str
    mode: str = "write"

    def __post_init__(self) -> None:
        if not self.resource or not self.resource.strip():
            raise DagValidationError("EMPTY_RESOURCE", "Lock resource name cannot be empty.")
        if self.mode not in VALID_LOCK_MODES:
            raise DagValidationError(
                "INVALID_LOCK_MODE",
                f"Lock mode '{self.mode}' must be one of {VALID_LOCK_MODES}.",
            )


@dataclass(frozen=True)
class TaskNode:
    """Single task unit assigned to a swarm agent."""

    task_id: str
    agent_id: str
    duration_ms: float
    depends_on: Tuple[str, ...] = ()
    locks: Tuple[ResourceLock, ...] = ()
    handoff_to: Tuple[str, ...] = ()

    def __init__(
        self,
        task_id: str,
        agent_id: str,
        duration_ms: float,
        depends_on: Iterable[str] = (),
        locks: Iterable[ResourceLock] = (),
        handoff_to: Iterable[str] = (),
    ) -> None:
        if not task_id or not task_id.strip():
            raise DagValidationError("EMPTY_TASK_ID", "task_id cannot be empty.")
        if duration_ms < 0:
            raise DagValidationError("NEGATIVE_DURATION", f"Task '{task_id}' has negative duration.")
        object.__setattr__(self, "task_id", task_id.strip())
        object.__setattr__(self, "agent_id", agent_id.strip() if agent_id else "unassigned")
        object.__setattr__(self, "duration_ms", float(duration_ms))
        object.__setattr__(self, "depends_on", tuple(dict.fromkeys(str(d).strip() for d in depends_on if str(d).strip())))
        object.__setattr__(self, "locks", tuple(locks))
        object.__setattr__(self, "handoff_to", tuple(dict.fromkeys(str(h).strip() for h in handoff_to if str(h).strip())))


@dataclass(frozen=True)
class ConflictFinding:
    """Structured finding for cycles, orphan handoffs, lock conflicts, or latency breaches."""

    severity: str
    code: str
    message: str
    tasks: Tuple[str, ...] = ()
    resource: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "severity": self.severity,
            "code": self.code,
            "message": self.message,
            "tasks": list(self.tasks),
            "resource": self.resource,
        }


@dataclass(frozen=True)
class TaskSchedule:
    """CPM timing schedule for a single task."""

    task_id: str
    earliest_start_ms: float
    earliest_finish_ms: float
    latest_start_ms: float
    latest_finish_ms: float
    slack_ms: float
    is_critical: bool

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "earliest_start_ms": round(self.earliest_start_ms, 3),
            "earliest_finish_ms": round(self.earliest_finish_ms, 3),
            "latest_start_ms": round(self.latest_start_ms, 3),
            "latest_finish_ms": round(self.latest_finish_ms, 3),
            "slack_ms": round(self.slack_ms, 3),
            "is_critical": self.is_critical,
        }


@dataclass(frozen=True)
class CriticalPathReport:
    """Critical-path latency summary across the DAG."""

    total_latency_ms: float
    path: Tuple[str, ...]
    schedules: Dict[str, TaskSchedule]
    exceeds_bound: bool
    max_latency_ms: Optional[float]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "total_latency_ms": round(self.total_latency_ms, 3),
            "path": list(self.path),
            "exceeds_bound": self.exceeds_bound,
            "max_latency_ms": self.max_latency_ms,
            "schedules": {k: v.to_dict() for k, v in self.schedules.items()},
        }


@dataclass(frozen=True)
class DagValidationReport:
    """Complete validation output for a swarm task DAG."""

    is_valid: bool
    topological_order: Tuple[str, ...]
    cycles: Tuple[Tuple[str, ...], ...]
    findings: Tuple[ConflictFinding, ...]
    critical_path: Optional[CriticalPathReport]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "is_valid": self.is_valid,
            "topological_order": list(self.topological_order),
            "cycles": [list(c) for c in self.cycles],
            "findings": [f.to_dict() for f in self.findings],
            "critical_path": self.critical_path.to_dict() if self.critical_path else None,
        }


def _build_index(tasks: Iterable[TaskNode]) -> Tuple[Dict[str, TaskNode], List[ConflictFinding]]:
    node_map: Dict[str, TaskNode] = {}
    findings: List[ConflictFinding] = []
    for task in tasks:
        if task.task_id in node_map:
            findings.append(
                ConflictFinding(
                    severity="error",
                    code="DUPLICATE_TASK_ID",
                    message=f"Duplicate task_id '{task.task_id}' detected.",
                    tasks=(task.task_id,),
                )
            )
        else:
            node_map[task.task_id] = task
    return node_map, findings


def find_cycles(node_map: Dict[str, TaskNode]) -> Tuple[List[str], List[Tuple[str, ...]]]:
    """Run Kahn's topological sort and extract deterministic cycle paths if any remain."""
    in_degree: Dict[str, int] = {tid: 0 for tid in node_map}
    children: Dict[str, List[str]] = defaultdict(list)

    for tid, node in node_map.items():
        for dep in node.depends_on:
            if dep in node_map:
                children[dep].append(tid)
                in_degree[tid] += 1

    queue = deque(sorted(tid for tid, deg in in_degree.items() if deg == 0))
    topo_order: List[str] = []
    while queue:
        curr = queue.popleft()
        topo_order.append(curr)
        for nxt in sorted(children[curr]):
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)

    if len(topo_order) == len(node_map):
        return topo_order, []

    # Extract cycles from remaining nodes using 3-color DFS over dependency edges
    remaining = set(node_map.keys()) - set(topo_order)
    state: Dict[str, int] = {}  # 0=unvisited, 1=visiting, 2=done
    stack: List[str] = []
    cycles_set: Set[Tuple[str, ...]] = set()

    def dfs(u: str) -> None:
        state[u] = 1
        stack.append(u)
        for dep in sorted(node_map[u].depends_on):
            if dep not in remaining:
                continue
            st = state.get(dep, 0)
            if st == 0:
                dfs(dep)
            elif st == 1:
                idx = stack.index(dep)
                cyc = tuple(reversed(stack[idx:] + [dep]))
                # Canonicalize cycle rotation (excluding closing node)
                core = cyc[:-1]
                min_i = min(range(len(core)), key=lambda i: core[i])
                canon = core[min_i:] + core[:min_i] + (core[min_i],)
                cycles_set.add(canon)
        stack.pop()
        state[u] = 2

    for tid in sorted(remaining):
        if state.get(tid, 0) == 0:
            dfs(tid)

    return topo_order, sorted(cycles_set)


def _compute_ancestors(node_map: Dict[str, TaskNode], topo_order: List[str]) -> Dict[str, Set[str]]:
    ancestors: Dict[str, Set[str]] = {tid: set() for tid in topo_order}
    for tid in topo_order:
        anc: Set[str] = set()
        for dep in node_map[tid].depends_on:
            if dep in ancestors:
                anc.add(dep)
                anc.update(ancestors[dep])
        ancestors[tid] = anc
    return ancestors


def detect_lock_conflicts(
    node_map: Dict[str, TaskNode],
    topo_order: List[str],
) -> List[ConflictFinding]:
    """Detect concurrent shared-resource lock conflicts among unordered task pairs."""
    ancestors = _compute_ancestors(node_map, topo_order)
    by_resource: Dict[str, List[Tuple[str, ResourceLock]]] = defaultdict(list)
    for tid in topo_order:
        for lock in node_map[tid].locks:
            by_resource[lock.resource].append((tid, lock))

    findings: List[ConflictFinding] = []
    for resource, holders in sorted(by_resource.items()):
        for i in range(len(holders)):
            tid_a, lock_a = holders[i]
            for j in range(i + 1, len(holders)):
                tid_b, lock_b = holders[j]
                if tid_a == tid_b:
                    continue
                # Ordered if one is an ancestor of the other
                if tid_a in ancestors[tid_b] or tid_b in ancestors[tid_a]:
                    continue
                # Read-read locks can run concurrently without conflict
                if lock_a.mode == "read" and lock_b.mode == "read":
                    continue
                findings.append(
                    ConflictFinding(
                        severity="error",
                        code="RESOURCE_LOCK_CONFLICT",
                        message=(
                            f"Concurrent tasks '{tid_a}' ({lock_a.mode}) and '{tid_b}' ({lock_b.mode}) "
                            f"lack a dependency edge while locking '{resource}'."
                        ),
                        tasks=(tid_a, tid_b),
                        resource=resource,
                    )
                )
    return findings


def compute_critical_path(
    node_map: Dict[str, TaskNode],
    topo_order: List[str],
    max_latency_ms: Optional[float] = None,
) -> CriticalPathReport:
    """Compute Critical Path Method (CPM) earliest/latest times, slack, and critical chain."""
    if not topo_order:
        return CriticalPathReport(
            total_latency_ms=0.0,
            path=(),
            schedules={},
            exceeds_bound=False,
            max_latency_ms=max_latency_ms,
        )

    children: Dict[str, List[str]] = defaultdict(list)
    es: Dict[str, float] = {}
    ef: Dict[str, float] = {}
    pred_choice: Dict[str, Optional[str]] = {}

    for tid in topo_order:
        node = node_map[tid]
        best_start = 0.0
        best_pred: Optional[str] = None
        for dep in node.depends_on:
            if dep in ef:
                children[dep].append(tid)
                if ef[dep] > best_start or (ef[dep] == best_start and best_pred is None):
                    best_start = ef[dep]
                    best_pred = dep
        es[tid] = best_start
        ef[tid] = best_start + node.duration_ms
        pred_choice[tid] = best_pred

    total_latency = max(ef.values()) if ef else 0.0
    sink = max(topo_order, key=lambda t: (ef[t], t))

    # Backward pass for latest start/finish
    ls: Dict[str, float] = {}
    lf: Dict[str, float] = {}
    for tid in reversed(topo_order):
        node = node_map[tid]
        if not children[tid]:
            lf[tid] = total_latency
        else:
            lf[tid] = min(ls[ch] for ch in children[tid])
        ls[tid] = lf[tid] - node.duration_ms

    schedules: Dict[str, TaskSchedule] = {}
    for tid in topo_order:
        slack = max(0.0, ls[tid] - es[tid])
        schedules[tid] = TaskSchedule(
            task_id=tid,
            earliest_start_ms=es[tid],
            earliest_finish_ms=ef[tid],
            latest_start_ms=ls[tid],
            latest_finish_ms=lf[tid],
            slack_ms=slack,
            is_critical=slack <= 1e-6,
        )

    # Reconstruct critical path backwards from highest-finish sink
    path_rev: List[str] = []
    curr: Optional[str] = sink
    while curr is not None:
        path_rev.append(curr)
        curr = pred_choice[curr]
    path = tuple(reversed(path_rev))
    exceeds = max_latency_ms is not None and total_latency > max_latency_ms

    return CriticalPathReport(
        total_latency_ms=total_latency,
        path=path,
        schedules=schedules,
        exceeds_bound=exceeds,
        max_latency_ms=max_latency_ms,
    )


def validate_swarm_dag(
    tasks: Iterable[TaskNode],
    max_latency_ms: Optional[float] = None,
    strict: bool = False,
) -> DagValidationReport:
    """Validate a swarm task dependency DAG for cycles, orphans, lock conflicts, and latency bounds."""
    node_map, findings = _build_index(tasks)

    # Check orphaned dependency & handoff references
    for tid, node in sorted(node_map.items()):
        for dep in node.depends_on:
            if dep == tid:
                findings.append(
                    ConflictFinding(
                        severity="error",
                        code="SELF_DEPENDENCY",
                        message=f"Task '{tid}' depends on itself.",
                        tasks=(tid,),
                    )
                )
            elif dep not in node_map:
                findings.append(
                    ConflictFinding(
                        severity="error",
                        code="ORPHAN_DEPENDENCY",
                        message=f"Task '{tid}' depends on missing task '{dep}'.",
                        tasks=(tid, dep),
                    )
                )
        for target in node.handoff_to:
            if target not in node_map:
                findings.append(
                    ConflictFinding(
                        severity="error",
                        code="ORPHAN_HANDOFF",
                        message=f"Task '{tid}' hands off to undefined task '{target}'.",
                        tasks=(tid, target),
                    )
                )
            elif tid not in node_map[target].depends_on:
                findings.append(
                    ConflictFinding(
                        severity="warning",
                        code="UNLINKED_HANDOFF",
                        message=f"Task '{tid}' specifies handoff to '{target}', which does not list '{tid}' in depends_on.",
                        tasks=(tid, target),
                    )
                )

    topo_order, cycles = find_cycles(node_map)
    for cyc in cycles:
        findings.append(
            ConflictFinding(
                severity="error",
                code="DEPENDENCY_CYCLE",
                message=f"Circular dependency detected: {' -> '.join(cyc)}.",
                tasks=cyc,
            )
        )

    cpm: Optional[CriticalPathReport] = None
    if not cycles:
        findings.extend(detect_lock_conflicts(node_map, topo_order))
        cpm = compute_critical_path(node_map, topo_order, max_latency_ms=max_latency_ms)
        if cpm.exceeds_bound:
            findings.append(
                ConflictFinding(
                    severity="error",
                    code="LATENCY_BOUND_EXCEEDED",
                    message=(
                        f"Critical path latency {cpm.total_latency_ms:.1f}ms exceeds SLA bound "
                        f"{max_latency_ms:.1f}ms along {' -> '.join(cpm.path)}."
                    ),
                    tasks=cpm.path,
                )
            )

    has_errors = any(f.severity == "error" for f in findings)
    if strict and has_errors:
        first_err = next(f for f in findings if f.severity == "error")
        raise DagValidationError(first_err.code, first_err.message)

    return DagValidationReport(
        is_valid=not has_errors,
        topological_order=tuple(topo_order),
        cycles=tuple(cycles),
        findings=tuple(findings),
        critical_path=cpm,
    )
