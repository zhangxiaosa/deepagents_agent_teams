from __future__ import annotations

from pathlib import Path

from agent_dag_demo.code_scan import analyze_code_repository, scan_repository

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_REPOS = ROOT / "demo_workspace" / "sample_repos"
AGENT_IDS = {
    "demo_cpp_migration",
    "demo_cpp_optimization",
    "demo_sql_migration",
    "demo_java_migration",
}


def test_scan_polyglot_workspace_detects_languages_and_agents():
    profile = analyze_code_repository(
        SAMPLE_REPOS,
        available_agent_ids=AGENT_IDS,
    )

    assert profile["exists"] is True
    assert profile["detected_domains"] == ["cpp", "sql", "java"]
    assert profile["domain_evidence"]["cpp"]["file_count"] >= 2
    assert profile["domain_evidence"]["sql"]["file_count"] >= 2
    assert profile["domain_evidence"]["java"]["file_count"] >= 1
    assert {marker["domain"] for marker in profile["markers"]} == {
        "cpp",
        "java",
    }
    assert profile["recommended_agent_ids"] == [
        "demo_cpp_migration",
        "demo_sql_migration",
        "demo_java_migration",
    ]
    assert [stage["agent_id"] for stage in profile["domain_pipelines"]["cpp"]] == [
        "demo_cpp_migration",
        "demo_cpp_optimization",
    ]
    assert [stage["agent_id"] for stage in profile["domain_pipelines"]["java"]] == [
        "demo_java_migration",
    ]
    assert profile["orchestration_hint"]["shape"] == "parallel_domain_pipelines"
    cpp_branch = next(
        branch
        for branch in profile["orchestration_hint"]["branches"]
        if branch["domain"] == "cpp"
    )
    assert cpp_branch["entry_node_id"] == "migrate_cpp"
    assert cpp_branch["terminal_node_id"] == "optimize_cpp"
    assert cpp_branch["edges"] == [
        {"source": "migrate_cpp", "target": "optimize_cpp"}
    ]


def test_scan_single_cpp_project_recommends_migration_then_optimization():
    profile = analyze_code_repository(
        SAMPLE_REPOS / "cpp_order_service",
        available_agent_ids=AGENT_IDS,
    )

    assert profile["detected_domains"] == ["cpp"]
    assert profile["recommended_agent_ids"] == ["demo_cpp_migration"]
    assert profile["pipeline_agent_ids"] == [
        "demo_cpp_migration",
        "demo_cpp_optimization",
    ]
    hint = profile["orchestration_hint"]
    assert hint["shape"] == "sequential_chain"
    assert hint["entrypoint"] == "migrate_cpp"
    assert [node["agent_id"] for node in hint["nodes"]] == [
        "demo_cpp_migration",
        "demo_cpp_optimization",
    ]
    assert hint["edges"] == [
        {"source": "migrate_cpp", "target": "optimize_cpp"}
    ]


def test_java_has_no_optimization_stage_until_configured():
    profile = analyze_code_repository(
        SAMPLE_REPOS / "java_user_service",
        available_agent_ids=AGENT_IDS,
    )

    assert profile["domain_pipelines"]["java"] == [
        {
            "stage": "migrate",
            "node_id": "migrate_java",
            "agent_id": "demo_java_migration",
        }
    ]
    assert profile["orchestration_hint"]["shape"] == "single_node"


def test_missing_path_returns_error_without_raising():
    profile = scan_repository(SAMPLE_REPOS / "not-exists")

    assert profile["exists"] is False
    assert profile["detected_domains"] == []
    assert "不存在" in profile["error"]
