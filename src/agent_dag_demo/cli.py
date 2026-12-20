"""命令行入口：查看 Agent、校验/生成 DAG、运行并处理审批。"""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from pathlib import Path
from typing import Any

import yaml

from .config import load_agent_catalog, load_workflow
from .engine import WorkflowEngine, build_agent_resolver
from .code_scan import analyze_code_repository
from .planner import plan_workflow
from .schemas import WorkflowSpec
from .visualization import DAGProgressTracker

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_AGENT_DIR = PROJECT_ROOT / "configs" / "agents"
DEFAULT_DB = PROJECT_ROOT / "data" / "checkpoints.db"


def load_dotenv() -> None:
    env_path = PROJECT_ROOT / ".env"
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def print_json(data: Any) -> None:
    print(json.dumps(data, ensure_ascii=False, indent=2, default=str))


def cmd_agents(args: argparse.Namespace) -> int:
    catalog = load_agent_catalog(args.agent_dir)
    rows = [
        {
            "agent_id": spec.agent_id,
            "name": spec.name,
            "tools": spec.tools,
            "interrupt_paths": spec.interrupt_paths,
        }
        for spec in catalog.values()
    ]
    print_json(rows)
    return 0


def cmd_scan(args: argparse.Namespace) -> int:
    catalog = load_agent_catalog(args.agent_dir)
    profile = analyze_code_repository(
        project_path=args.path,
        available_agent_ids=set(catalog),
    )
    print_json(profile)
    return 0 if profile.get("detected_domains") else 2


def cmd_schema(_args: argparse.Namespace) -> int:
    print_json(WorkflowSpec.model_json_schema())
    return 0


def cmd_validate(args: argparse.Namespace) -> int:
    catalog = load_agent_catalog(args.agent_dir) if args.agent_dir else None
    spec = load_workflow(args.workflow, catalog)
    print_json(
        {
            "valid": True,
            "name": spec.name,
            "entrypoint": spec.entrypoint,
            "nodes": len(spec.nodes),
            "edges": len(spec.edges),
        }
    )
    return 0


def cmd_plan(args: argparse.Namespace) -> int:
    catalog = load_agent_catalog(args.agent_dir)
    spec = plan_workflow(args.task, catalog)
    data = spec.model_dump(exclude_none=True)
    text = yaml.safe_dump(data, allow_unicode=True, sort_keys=False)
    if args.output:
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(text, encoding="utf-8")
        print(f"已写入 {output}", file=sys.stderr)
    else:
        print(text)
    return 0


def _approval_callback(payload: dict[str, Any], auto_approve: bool):
    print("\n" + "=" * 72)
    print("工作流中断，等待人工审批：")
    print_json(payload)
    if auto_approve:
        print("--auto-approve 已开启，演示环境自动批准。")
        return {"approved": True, "comment": "auto-approved in demo"}

    answer = input("是否批准？输入 y 批准，其他内容拒绝（可直接输入拒绝原因）: ").strip()
    if answer.lower() in {"y", "yes", "批准", "同意"}:
        comment = input("审批备注（可空）: ").strip()
        return {"approved": True, "comment": comment}
    return {"approved": False, "comment": answer or "用户拒绝"}


def cmd_run(args: argparse.Namespace) -> int:
    catalog = load_agent_catalog(args.agent_dir)
    spec = load_workflow(args.workflow, catalog)
    thread_id = args.thread_id or f"{spec.name}-{uuid.uuid4().hex[:8]}"

    graph_dir = Path(args.graph_dir) / thread_id
    tracker = DAGProgressTracker(
        spec,
        output_dir=graph_dir,
        echo=not args.quiet,
        write_files=not args.no_graph_files,
    )

    resolver = build_agent_resolver(catalog)
    with WorkflowEngine(resolver, db_path=args.db) as engine:
        result = engine.run(
            spec,
            args.task,
            thread_id=thread_id,
            approval_callback=lambda payload: _approval_callback(
                payload, args.auto_approve
            ),
            event_callback=tracker,
        )

    tracker.finish(result)
    if not args.no_graph_files:
        print(f"\nDAG 状态图目录：{graph_dir}")
        print(f"  - 终端状态：{graph_dir / 'latest.txt'}")
        print(f"  - Mermaid：{graph_dir / 'final.mmd'}")
        print(f"  - HTML：{graph_dir / 'final.html'}")

    print("\n运行结果：")
    print_json(result.to_dict())
    if result.status == "interrupted":
        print(
            f"\n工作流仍处于中断状态。使用相同 --thread-id {thread_id} 重新执行 run 可继续恢复。",
            file=sys.stderr,
        )
        return 2
    return 0 if result.status == "completed" else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="agent-dag-demo")
    parser.add_argument(
        "--agent-dir",
        default=str(DEFAULT_AGENT_DIR),
        help="业务 Agent YAML 目录",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("agents", help="列出业务 Agent").set_defaults(func=cmd_agents)

    scan = sub.add_parser("scan", help="扫描代码仓技术栈并定位候选迁移 Agent")
    scan.add_argument("path", nargs="?", default=".", help="项目目录，默认当前目录")
    scan.set_defaults(func=cmd_scan)

    sub.add_parser("schema", help="打印 WorkflowSpec JSON Schema").set_defaults(
        func=cmd_schema
    )

    validate = sub.add_parser("validate", help="校验工作流 YAML")
    validate.add_argument("workflow")
    validate.set_defaults(func=cmd_validate)

    plan = sub.add_parser("plan", help="调用主 Agent 生成工作流 YAML")
    plan.add_argument("task")
    plan.add_argument("-o", "--output")
    plan.set_defaults(func=cmd_plan)

    run = sub.add_parser("run", help="运行工作流 YAML")
    run.add_argument("workflow")
    run.add_argument("--task", required=True)
    run.add_argument("--thread-id")
    run.add_argument("--db", default=str(DEFAULT_DB))
    run.add_argument("--auto-approve", action="store_true")
    run.add_argument("--quiet", action="store_true")
    run.add_argument(
        "--graph-dir",
        default=str(PROJECT_ROOT / "data" / "dag_runs"),
        help="DAG 状态快照输出根目录，按 thread_id 建子目录",
    )
    run.add_argument(
        "--no-graph-files",
        action="store_true",
        help="只在终端打印状态，不写 Mermaid/HTML 快照文件",
    )
    run.set_defaults(func=cmd_run)

    return parser


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
