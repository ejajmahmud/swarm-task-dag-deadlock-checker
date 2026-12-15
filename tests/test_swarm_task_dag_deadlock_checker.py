"""Unit tests for swarm_task_dag_deadlock_checker."""
import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout

from swarm_task_dag_deadlock_checker import (
    DagValidationError,
    ResourceLock,
    TaskNode,
    validate_swarm_dag,
)
from swarm_task_dag_deadlock_checker.cli import main


class TestSwarmTaskDagDeadlockChecker(unittest.TestCase):
    def test_valid_dag_and_critical_path(self) -> None:
        tasks = [
            TaskNode("t1", "planner", 100.0, [], [ResourceLock("spec.md", "write")], ["t2", "t3"]),
            TaskNode("t2", "coder_a", 300.0, ["t1"], [ResourceLock("spec.md", "read")], ["t4"]),
            TaskNode("t3", "coder_b", 120.0, ["t1"], [ResourceLock("spec.md", "read")], ["t4"]),
            TaskNode("t4", "tester", 80.0, ["t2", "t3"], []),
        ]
        rep = validate_swarm_dag(tasks, max_latency_ms=500.0)
        self.assertTrue(rep.is_valid)
        self.assertIsNotNone(rep.critical_path)
        assert rep.critical_path is not None
        self.assertEqual(rep.critical_path.total_latency_ms, 480.0)
        self.assertEqual(rep.critical_path.path, ("t1", "t2", "t4"))
        self.assertFalse(rep.critical_path.exceeds_bound)
        self.assertGreater(rep.critical_path.schedules["t3"].slack_ms, 0.0)

    def test_cycle_and_orphan_detection(self) -> None:
        tasks = [
            TaskNode("a", "agent1", 50.0, ["b"]),
            TaskNode("b", "agent2", 50.0, ["a"]),
            TaskNode("c", "agent3", 30.0, ["missing_task"], handoff_to=["ghost_task"]),
        ]
        rep = validate_swarm_dag(tasks)
        self.assertFalse(rep.is_valid)
        codes = {f.code for f in rep.findings}
        self.assertIn("DEPENDENCY_CYCLE", codes)
        self.assertIn("ORPHAN_DEPENDENCY", codes)
        self.assertIn("ORPHAN_HANDOFF", codes)
        self.assertEqual(len(rep.cycles), 1)

    def test_concurrent_write_lock_conflict_and_latency_breach(self) -> None:
        tasks = [
            TaskNode("root", "lead", 100.0),
            TaskNode("branch1", "a1", 400.0, ["root"], [ResourceLock("db/schema.sql", "write")]),
            TaskNode("branch2", "a2", 250.0, ["root"], [ResourceLock("db/schema.sql", "read")]),
        ]
        rep = validate_swarm_dag(tasks, max_latency_ms=450.0)
        self.assertFalse(rep.is_valid)
        codes = {f.code for f in rep.findings}
        self.assertIn("RESOURCE_LOCK_CONFLICT", codes)
        self.assertIn("LATENCY_BOUND_EXCEEDED", codes)
        with self.assertRaises(DagValidationError):
            validate_swarm_dag(tasks, max_latency_ms=450.0, strict=True)

    def test_invalid_node_raises(self) -> None:
        with self.assertRaises(DagValidationError):
            ResourceLock("", "write")
        with self.assertRaises(DagValidationError):
            ResourceLock("file.py", "append")
        with self.assertRaises(DagValidationError):
            TaskNode("bad", "a", -10.0)

    def test_cli_demo_and_strict_failure(self) -> None:
        out = io.StringIO()
        with redirect_stdout(out):
            code = main(["--demo"])
        self.assertEqual(code, 0)
        payload = json.loads(out.getvalue())
        self.assertEqual(payload["status"], "ok")
        self.assertEqual(payload["report"]["critical_path"]["total_latency_ms"], 770.0)

        err = io.StringIO()
        with redirect_stderr(err):
            fail_code = main(["--demo", "--max-latency-ms", "100", "--strict"])
        self.assertEqual(fail_code, 1)


if __name__ == "__main__":
    unittest.main()
