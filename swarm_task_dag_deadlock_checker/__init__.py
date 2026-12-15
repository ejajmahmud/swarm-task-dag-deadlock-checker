"""Swarm Task DAG Deadlock Checker: cycle, orphan, lock-conflict, and CPM latency validator."""
from .core import (
    ConflictFinding,
    CriticalPathReport,
    DagValidationError,
    DagValidationReport,
    ResourceLock,
    TaskNode,
    TaskSchedule,
    compute_critical_path,
    detect_lock_conflicts,
    find_cycles,
    validate_swarm_dag,
)

__version__ = "0.1.0"
__all__ = [
    "ConflictFinding",
    "CriticalPathReport",
    "DagValidationError",
    "DagValidationReport",
    "ResourceLock",
    "TaskNode",
    "TaskSchedule",
    "compute_critical_path",
    "detect_lock_conflicts",
    "find_cycles",
    "validate_swarm_dag",
]
