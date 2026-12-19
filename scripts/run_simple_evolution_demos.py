"""运行最简 DAG 演进示例：直连、串行、并行、循环。

使用方式：
    set -a && . ./.env && set +a
    .venv/bin/python scripts/run_simple_evolution_demos.py
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from langchain_openai import ChatOpenAI

from agent_dag_demo.config import load_agent_catalog, load_workflow
from agent_dag_demo.engine import WorkflowEngine, build_agent_resolver

ROOT = Path(__file__).resolve().parents[1]
AGENT_DIR = ROOT / "configs" / "agents"
WORKFLOW_DIR = ROOT / "configs" / "workflows"

DEMOS = [
    (
        "single_cpp_migration.yaml",
        "用户只要求做 C++ 迁移，不执行后续开发和调优。",
        "direct-single-cpp",
    ),
    (
        "simple_migrate_develop_tune.yaml",
        "先迁移，再开发，最后调优。",
        "serial-migrate-develop-tune",
    ),
    (
        "parallel_multilang_migration.yaml",
        "扫描代码仓后，并行执行 C++、SQL、Java 迁移，再汇聚到开发节点。",
        "parallel-multilang-migration",
    ),
    (
        "iterative_tuning_loop.yaml",
        "迁移、开发后，在性能采样和源码修改之间循环，最多两轮。",
        "loop-tuning",
    ),
]


def build_model() -> ChatOpenAI:
    api_key = os.environ.get("OPENAI_API_KEY")
    if not api_key:
        raise RuntimeError("缺少 OPENAI_API_KEY，请先 source .env")

    return ChatOpenAI(
        model=os.environ.get("OPENAI_MODEL", "deepseek-flash"),
        api_key=api_key,
        base_url=os.environ.get("OPENAI_BASE_URL", "https://api.deepseek.com"),
        temperature=0.2,
        timeout=60,
        max_retries=0,
        use_responses_api=False,
    )


def main() -> int:
    catalog = load_agent_catalog(AGENT_DIR)
    model = build_model()
    results: list[dict[str, object]] = []

    for workflow_file, task, thread_id in DEMOS:
        spec = load_workflow(WORKFLOW_DIR / workflow_file, catalog)
        print(f"\n{'=' * 80}")
        print(f"WORKFLOW: {spec.name}")
        print(f"TASK: {task}")
        print(f"{'=' * 80}", flush=True)

        def on_event(node_id: str, update: dict) -> None:
            outputs = update.get("outputs", {}) if isinstance(update, dict) else {}
            node_output = outputs.get(node_id, {}) if isinstance(outputs, dict) else {}
            status = node_output.get("status") or update.get("status") or "update"
            visit = node_output.get("visits")
            suffix = f" (visit={visit})" if visit else ""
            print(f"  -> {node_id}: {status}{suffix}", flush=True)

        resolver = build_agent_resolver(catalog, model=model)
        with WorkflowEngine(resolver, db_path=":memory:") as engine:
            result = engine.run(
                spec,
                task,
                thread_id=thread_id,
                event_callback=on_event,
            )

        item = result.to_dict()
        results.append({"workflow": spec.name, **item})

        print(f"STATUS: {result.status} | MODE: {result.execution_mode}")
        for node_id, node_output in result.outputs.items():
            text = node_output.get("output") or node_output.get("error") or ""
            text = " ".join(str(text).split())
            print(f"\n[{node_id}/{node_output.get('status')}] {text[:700]}")

        if result.interrupts:
            print("\nINTERRUPTS:")
            print(json.dumps(result.interrupts, ensure_ascii=False, indent=2)[:2000])

        if result.status != "completed":
            print(f"\n停止：{spec.name} 未完成，后续示例不再继续。", file=sys.stderr)
            break

    output_path = ROOT / "data" / "simple_evolution_results.json"
    output_path.parent.mkdir(exist_ok=True)
    output_path.write_text(
        json.dumps(results, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(f"\n完整结果已保存: {output_path}")

    return 0 if all(item["status"] == "completed" for item in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
