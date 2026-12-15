"""CLI entrypoint for swarm-task-dag-deadlock-checker."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import DagValidationError, ResourceLock, TaskNode, validate_swarm_dag


DEMO_SPEC: Dict[str, Any] = {
    "max_latency_ms": 900.0,
    "tasks": [
        {
            "task_id": "plan",
            "agent_id": "architect",
            "duration_ms": 150.0,
            "depends_on": [],
            "locks": [{"resource": "docs/spec.md", "mode": "write"}],
            "handoff_to": ["impl_api", "impl_ui"],
        },
        {
            "task_id": "impl_api",
            "agent_id": "backend_agent",
            "duration_ms": 420.0,
            "depends_on": ["plan"],
            "locks": [{"resource": "src/api.py", "mode": "write"}, {"resource": "docs/spec.md", "mode": "read"}],
            "handoff_to": ["verify"],
        },
        {
            "task_id": "impl_ui",
            "agent_id": "frontend_agent",
            "duration_ms": 380.0,
            "depends_on": ["plan"],
            "locks": [{"resource": "src/ui.ts", "mode": "write"}, {"resource": "docs/spec.md", "mode": "read"}],
            "handoff_to": ["verify"],
        },
        {
            "task_id": "verify",
            "agent_id": "qa_agent",
            "duration_ms": 200.0,
            "depends_on": ["impl_api", "impl_ui"],
            "locks": [{"resource": "src/api.py", "mode": "read"}],
            "handoff_to": [],
        },
    ],
}


def _parse_tasks(raw_tasks: List[Dict[str, Any]]) -> List[TaskNode]:
    nodes: List[TaskNode] = []
    for item in raw_tasks:
        locks = [ResourceLock(l["resource"], l.get("mode", "write")) for l in item.get("locks", [])]
        nodes.append(
            TaskNode(
                task_id=item["task_id"],
                agent_id=item.get("agent_id", "worker"),
                duration_ms=float(item.get("duration_ms", 0.0)),
                depends_on=item.get("depends_on", []),
                locks=locks,
                handoff_to=item.get("handoff_to", []),
            )
        )
    return nodes


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="swarm-task-dag-deadlock-checker",
        description="Validate multi-agent task DAGs for cycles, orphan handoffs, lock clashes, and SLA latency.",
    )
    parser.add_argument("--input-file", default=None, help="Path to JSON DAG specification")
    parser.add_argument("--max-latency-ms", type=float, default=None, help="Override critical-path latency bound (ms)")
    parser.add_argument("--strict", action="store_true", help="Raise strict error on validation failures")
    parser.add_argument("--demo", action="store_true", help="Run built-in multi-agent swarm DAG validation demo")
    args = parser.parse_args(argv)

    try:
        if args.input_file:
            payload = json.loads(Path(args.input_file).read_text(encoding="utf-8"))
        elif args.demo or args.input_file is None:
            payload = DEMO_SPEC
        tasks = _parse_tasks(payload.get("tasks", []))
        bound = args.max_latency_ms if args.max_latency_ms is not None else payload.get("max_latency_ms")
        report = validate_swarm_dag(tasks, max_latency_ms=bound, strict=args.strict)
        out = {
            "status": "ok" if report.is_valid else "invalid",
            "report": report.to_dict(),
        }
        print(json.dumps(out, indent=2))
        return 0 if report.is_valid else 1
    except (DagValidationError, KeyError, TypeError, ValueError, OSError) as exc:
        code = getattr(exc, "code", "CLI_INPUT_ERROR")
        print(json.dumps({"status": "error", "code": code, "message": str(exc)}, indent=2), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
