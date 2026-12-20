from __future__ import annotations

from pathlib import Path

import pytest
from langchain_core.messages import AIMessage

from agent_dag_demo.compiler import DAGCompiler
from agent_dag_demo.config import load_agent_catalog, load_workflow
from agent_dag_demo.engine import WorkflowEngine
from agent_dag_demo.schemas import WorkflowSpec
from agent_dag_demo.visualization import DAGProgressTracker, _safe_label

ROOT = Path(__file__).resolve().parents[1]
AGENT_DIR = ROOT / "configs" / "agents"
WORKFLOW_DIR = ROOT / "configs" / "workflows"


class FakeAgent:
    def __init__(self, text: str = "ok"):
        self.text = text
        self.calls = 0

    def invoke(self, payload, config=None):
        self.calls += 1
        text = self.text(self.calls) if callable(self.text) else self.text
        return {"messages": [AIMessage(content=text)]}


def test_all_yaml_configs_are_valid():
    catalog = load_agent_catalog(AGENT_DIR)
    assert {"source_migration", "source_optimization", "performance_tuning"} <= set(catalog)

    for path in WORKFLOW_DIR.glob("*.yaml"):
        workflow = load_workflow(path, catalog)
        assert workflow.entrypoint in workflow.node_map()


def test_unconditional_cycle_is_rejected():
    raw = {
        "name": "bad_cycle",
        "entrypoint": "a",
        "nodes": [
            {"id": "a", "agent_id": "source_migration"},
            {"id": "b", "agent_id": "source_optimization"},
        ],
        "edges": [
            {"source": "a", "target": "b"},
            {"source": "b", "target": "a"},
        ],
    }
    with pytest.raises(Exception, match="循环"):
        WorkflowSpec.model_validate(raw)


def test_successful_node_with_only_failure_route_can_terminate():
    raw = {
        "name": "implicit_success_end",
        "entrypoint": "migrate_cpp",
        "nodes": [
            {"id": "migrate_cpp", "agent_id": "demo_cpp_migration"},
            {"id": "optimize_cpp", "agent_id": "demo_cpp_optimization"},
        ],
        "edges": [
            {
                "source": "migrate_cpp",
                "target": "optimize_cpp",
                "condition": {"on_status": "success"},
            },
            {
                "source": "migrate_cpp",
                "target": "END",
                "condition": {"on_status": "failed"},
            },
            {
                "source": "optimize_cpp",
                "target": "END",
                "condition": {"on_status": "failed"},
            },
        ],
    }
    spec = WorkflowSpec.model_validate(raw)
    agents = {
        "demo_cpp_migration": FakeAgent("migration done"),
        "demo_cpp_optimization": FakeAgent("optimization done"),
    }

    with WorkflowEngine(agents, db_path=":memory:") as engine:
        result = engine.run(
            spec,
            "迁移并优化 C++ 项目",
            thread_id="implicit-success-end",
        )

    assert result.status == "completed"
    assert set(result.outputs) == {"migrate_cpp", "optimize_cpp"}
    assert result.outputs["optimize_cpp"]["status"] == "success"


def test_serial_workflow_runs_and_records_outputs():
    spec = load_workflow(
        WORKFLOW_DIR / "migration_optimization_tuning.yaml",
        load_agent_catalog(AGENT_DIR),
    )
    agents = {
        "source_migration": FakeAgent("migration done"),
        "source_optimization": FakeAgent("optimization done"),
        "performance_tuning": FakeAgent("PERFORMANCE_REGRESSED=FALSE"),
    }

    approvals = []

    def approve(payload):
        approvals.append(payload)
        return {"approved": True, "comment": "ok"}

    with WorkflowEngine(agents, db_path=":memory:") as engine:
        result = engine.run(
            spec,
            "迁移并优化示例服务",
            thread_id="serial-test",
            approval_callback=approve,
        )

    assert result.status == "completed"
    assert approvals[0]["type"] == "workflow_approval"
    assert set(result.outputs) >= {
        "migrate",
        "migration_approval",
        "optimize",
        "tune",
    }
    assert result.outputs["tune"]["status"] == "success"


def test_single_agent_workflow_uses_direct_execution_mode():
    spec = load_workflow(
        WORKFLOW_DIR / "single_cpp_migration.yaml",
        load_agent_catalog(AGENT_DIR),
    )
    cpp_agent = FakeAgent("cpp migration done")

    with WorkflowEngine(
        {"demo_cpp_migration": cpp_agent},
        db_path=":memory:",
    ) as engine:
        result = engine.run(spec, "只做 C++ 迁移", thread_id="single-direct")

    assert result.status == "completed"
    assert result.execution_mode == "direct"
    assert cpp_agent.calls == 1
    assert result.outputs["migrate_cpp"]["output"] == "cpp migration done"


def test_parallel_fanout_and_join():
    spec = load_workflow(
        WORKFLOW_DIR / "parallel_quality_gate.yaml",
        load_agent_catalog(AGENT_DIR),
    )
    agents = {
        "source_migration": FakeAgent("migration done"),
        "static_check": FakeAgent("check done"),
        "test_generation": FakeAgent("tests done"),
    }

    with WorkflowEngine(agents, db_path=":memory:") as engine:
        result = engine.run(
            spec,
            "并行质量门禁",
            thread_id="parallel-test",
            approval_callback=lambda _: {"approved": True},
        )

    assert result.status == "completed"
    assert result.outputs["static_check"]["output"] == "check done"
    assert result.outputs["generate_tests"]["output"] == "tests done"
    assert result.outputs["quality_approval"]["approved"] is True


def test_progress_tracker_records_parallel_nodes(tmp_path):
    spec = load_workflow(
        WORKFLOW_DIR / "parallel_multilang_migration.yaml",
        load_agent_catalog(AGENT_DIR),
    )
    agents = {
        "demo_scan": FakeAgent("scan done"),
        "demo_cpp_migration": FakeAgent("cpp done"),
        "demo_sql_migration": FakeAgent("sql done"),
        "demo_java_migration": FakeAgent("java done"),
        "demo_development": FakeAgent("develop done"),
    }
    tracker = DAGProgressTracker(spec, output_dir=tmp_path, echo=False)

    with WorkflowEngine(agents, db_path=":memory:") as engine:
        result = engine.run(
            spec,
            "并行迁移",
            thread_id="parallel-progress",
            event_callback=tracker,
        )
    tracker.finish(result)

    assert result.status == "completed"
    assert tracker.statuses["migrate_cpp"] == "success"
    assert tracker.statuses["migrate_sql"] == "success"
    assert tracker.statuses["migrate_java"] == "success"
    assert (tmp_path / "final.mmd").exists()
    assert (tmp_path / "final.html").exists()
    mmd = (tmp_path / "final.mmd").read_text(encoding="utf-8")
    assert "migrate_cpp" in mmd
    assert _safe_label("iterations.x < 2") == "iterations.x &lt; 2"


def test_loop_respects_max_visits_and_condition():
    raw = {
        "name": "loop_demo",
        "entrypoint": "optimize",
        "max_recursion": 50,
        "nodes": [
            {
                "id": "optimize",
                "agent_id": "source_optimization",
                "max_visits": 3,
            },
            {
                "id": "tune",
                "agent_id": "performance_tuning",
                "max_visits": 3,
            },
        ],
        "edges": [
            {"source": "optimize", "target": "tune"},
            {
                "source": "tune",
                "target": "optimize",
                "condition": {
                    "expression": (
                        "iterations.optimize < 3 and "
                        "'PERFORMANCE_REGRESSED=TRUE' in outputs.tune.output"
                    )
                },
            },
            {"source": "tune", "target": "END", "default": True},
        ],
    }
    spec = WorkflowSpec.model_validate(raw)

    optimize = FakeAgent("optimized")
    tune = FakeAgent(
        lambda call: "PERFORMANCE_REGRESSED=TRUE" if call < 99 else "FALSE"
    )
    # 始终返回 TRUE，由 iterations.optimize < 3 控制退出。
    tune.text = "PERFORMANCE_REGRESSED=TRUE"

    with WorkflowEngine(
        {
            "source_optimization": optimize,
            "performance_tuning": tune,
        },
        db_path=":memory:",
    ) as engine:
        result = engine.run(spec, "loop", thread_id="loop-test")

    assert result.status == "completed"
    assert optimize.calls == 3
    assert tune.calls == 3
    assert result.outputs["optimize"]["visits"] == 3


def test_interrupt_can_be_resumed_later():
    raw = {
        "name": "approval_only",
        "entrypoint": "gate",
        "nodes": [{"id": "gate", "type": "approval", "message": "please approve"}],
        "edges": [
            {
                "source": "gate",
                "target": "END",
                "condition": {"expression": "outputs.gate.approved == true"},
            },
            {"source": "gate", "target": "END", "default": True},
        ],
    }
    spec = WorkflowSpec.model_validate(raw)

    with WorkflowEngine({}, db_path=":memory:") as engine:
        first = engine.run(spec, "wait", thread_id="resume-test")
        assert first.status == "interrupted"
        assert first.interrupts[0]["message"] == "please approve"

        second = engine.run(
            spec,
            "wait",
            thread_id="resume-test",
            approval_callback=lambda _: {"approved": True, "comment": "later"},
        )

    assert second.status == "completed"
    assert second.outputs["gate"]["approved"] is True
