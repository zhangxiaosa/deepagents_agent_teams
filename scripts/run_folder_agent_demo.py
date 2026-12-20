"""对指定代码仓文件夹执行完整 Demo：扫描 -> Planner 编排 -> DAG 运行 -> 报告落盘。

用法：
    .venv/bin/python scripts/run_folder_agent_demo.py \
        demo_workspace/sample_repos/cpp_order_service

输出目录位于 data/folder_runs/<文件夹名>-<时间戳>/，包含：
- scan.json：确定性代码仓扫描结果；
- planner_messages.json：主 Agent 完整消息与工具调用记录；
- planned_workflow.yaml/json：主 Agent 提交并通过校验的工作流；
- events.jsonl：DAG 节点事件；
- result.json：引擎最终结果；
- report.md/report.html：可读完整报告；
- dag/：实时及最终 Mermaid/HTML 拓扑快照。
"""

from __future__ import annotations

import argparse
import html
import json
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from agent_dag_demo.cli import load_dotenv  # noqa: E402
from agent_dag_demo.code_scan import analyze_code_repository  # noqa: E402
from agent_dag_demo.config import load_agent_catalog  # noqa: E402
from agent_dag_demo.engine import WorkflowEngine, build_agent_resolver  # noqa: E402
from agent_dag_demo.planner import create_planner_agent  # noqa: E402
from agent_dag_demo.streaming import (  # noqa: E402
    STREAM_EVENTS,
    AgentStreamCallback,
    truncate_text,
)
from agent_dag_demo.visualization import DAGProgressTracker  # noqa: E402
from langchain_core.runnables.config import merge_configs  # noqa: E402


def now_slug() -> str:
    return datetime.now().strftime("%Y%m%d-%H%M%S")


def json_safe(value: Any) -> Any:
    return json.loads(json.dumps(value, ensure_ascii=False, default=str))


def write_json(path: Path, value: Any) -> None:
    path.write_text(
        json.dumps(json_safe(value), ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )


def message_to_dict(message: Any) -> dict[str, Any]:
    if hasattr(message, "model_dump"):
        try:
            return message.model_dump(exclude_none=True, mode="json")
        except TypeError:
            return message.model_dump(exclude_none=True)
    return json_safe(message)


def extract_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                text = item.get("text") or item.get("content")
                if text:
                    parts.append(str(text))
            else:
                text = getattr(item, "text", None)
                if text:
                    parts.append(str(text))
        return "\n".join(parts)
    return str(content or "")


def render_message_timeline(messages: list[dict[str, Any]]) -> str:
    lines: list[str] = []
    for index, message in enumerate(messages, start=1):
        role = message.get("type") or message.get("role") or "unknown"
        content = extract_text(message.get("content"))
        tool_calls = message.get("tool_calls") or []
        tool_call_id = message.get("tool_call_id")
        name = message.get("name")

        lines.append(f"### {index}. {role}")
        if name:
            lines.append(f"**name**: `{name}`")
        if tool_call_id:
            lines.append(f"**tool_call_id**: `{tool_call_id}`")
        lines.append("")

        if content:
            lines.append(content)
            lines.append("")

        if tool_calls:
            lines.append("**tool_calls**:")
            lines.append("")
            lines.append("```json")
            lines.append(json.dumps(tool_calls, ensure_ascii=False, indent=2, default=str))
            lines.append("```")
            lines.append("")

    return "\n".join(lines)


def build_report_markdown(
    *,
    target_path: Path,
    task: str,
    started_at: str,
    duration_seconds: float,
    scan: dict[str, Any],
    planner_duration: float,
    planner_messages: list[dict[str, Any]],
    workflow_yaml: str | None,
    workflow_name: str | None,
    run_duration: float | None,
    events: list[dict[str, Any]],
    result: dict[str, Any] | None,
    error: str | None,
    mermaid: str | None,
) -> str:
    detected = ", ".join(scan.get("detected_domains", [])) or "无"
    recommended = ", ".join(scan.get("recommended_agent_ids", [])) or "无"
    pipeline_ids = ", ".join(scan.get("pipeline_agent_ids", [])) or "无"
    status = (result or {}).get("status", "FAILED") if result else "PLANNER_FAILED"
    execution_mode = (result or {}).get("execution_mode", "-") if result else "-"
    thread_id = (result or {}).get("thread_id", "-") if result else "-"

    md = f"""# 文件夹 Agent 运行报告

## 1. 运行概要

| 项目 | 值 |
|---|---|
| 目标文件夹 | `{target_path}` |
| 开始时间 | {started_at} |
| 总耗时 | {duration_seconds:.2f}s |
| Planner 耗时 | {planner_duration:.2f}s |
| DAG 执行耗时 | {f'{run_duration:.2f}s' if run_duration is not None else '-'} |
| 扫描语言域 | {detected} |
| 入口推荐 Agent | {recommended} |
| 完整阶段链 Agent | {pipeline_ids} |
| 工作流名称 | `{workflow_name or '-'}` |
| 执行状态 | **{status}** |
| 执行模式 | `{execution_mode}` |
| thread_id | `{thread_id}` |

## 2. 本次任务输入

```text
{task}
```

## 3. 代码仓扫描结果

```json
{json.dumps(scan, ensure_ascii=False, indent=2, default=str)}
```

## 4. 主 Agent 完整消息记录

以下包含 Human、AI、Tool 消息以及工具调用参数/返回。

{render_message_timeline(planner_messages)}

## 5. Planner 提交的 WorkflowSpec

"""

    if workflow_yaml:
        md += f"```yaml\n{workflow_yaml}\n```\n"
    else:
        md += "主 Agent 未提交通过校验的工作流。\n"

    if error:
        md += f"""

## 6. 错误信息

```text
{error}
```
"""

    if events:
        md += f"""

## {'7' if error else '6'}. DAG 事件轨迹

```json
{json.dumps(events, ensure_ascii=False, indent=2, default=str)}
```
"""

    if result:
        section_no = "8" if error else "7"
        md += f"""

## {section_no}. 最终运行结果

```json
{json.dumps(result, ensure_ascii=False, indent=2, default=str)}
```
"""

    if mermaid:
        section_no = "9" if error else "8"
        md += f"""

## {section_no}. 最终 DAG 拓扑

<div class="mermaid">
{html.escape(mermaid, quote=False)}
</div>
"""

    return md


def markdown_to_html(markdown_text: str, title: str) -> str:
    import markdown

    body = markdown.markdown(
        markdown_text,
        extensions=["tables", "fenced_code", "toc", "sane_lists"],
    )
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{html.escape(title)}</title>
  <script src="https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.min.js"></script>
  <style>
    :root {{ color-scheme: light; }}
    body {{ margin: 0; background: #f6f8fa; color: #1f2328; font: 14px/1.7 -apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif; }}
    main {{ max-width: 1180px; margin: 0 auto; padding: 32px 28px 80px; }}
    h1,h2,h3 {{ line-height: 1.3; }}
    h1 {{ padding-bottom: 12px; border-bottom: 2px solid #d0d7de; }}
    h2 {{ margin-top: 36px; padding-bottom: 8px; border-bottom: 1px solid #d8dee4; }}
    table {{ border-collapse: collapse; width: 100%; background: #fff; }}
    th,td {{ border: 1px solid #d0d7de; padding: 8px 12px; vertical-align: top; }}
    th {{ background: #eef2f6; text-align: left; }}
    pre {{ background: #0d1117; color: #e6edf3; padding: 14px 16px; border-radius: 8px; overflow: auto; }}
    code {{ font-family: ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; font-size: 12.5px; }}
    :not(pre) > code {{ background: rgba(175,184,193,.25); padding: 2px 5px; border-radius: 4px; }}
    .mermaid {{ background: #fff; border: 1px solid #d0d7de; border-radius: 8px; padding: 18px; overflow: auto; }}
  </style>
</head>
<body>
<main>
{body}
</main>
<script>
  mermaid.initialize({{ startOnLoad: true, theme: "default", securityLevel: "loose" }});
</script>
</body>
</html>
"""


def main() -> int:
    parser = argparse.ArgumentParser(description="在指定代码仓文件夹中运行完整 Agent Demo")
    parser.add_argument("path", help="目标代码仓文件夹")
    parser.add_argument("--task", help="覆盖默认任务描述")
    parser.add_argument("--output-root", default=str(PROJECT_ROOT / "data" / "folder_runs"))
    args = parser.parse_args()

    load_dotenv()

    target_path = Path(args.path).expanduser().resolve()
    if not target_path.exists() or not target_path.is_dir():
        raise SystemExit(f"目标文件夹不存在或不是目录: {target_path}")

    started_at = datetime.now().astimezone().isoformat(timespec="seconds")
    overall_start = time.perf_counter()
    output_dir = Path(args.output_root) / f"{target_path.name}-{now_slug()}"
    dag_dir = output_dir / "dag"
    output_dir.mkdir(parents=True, exist_ok=True)

    task = args.task or (
        f"请扫描代码仓目录 {target_path}。这是演示环境：根据扫描结果识别技术栈，"
        "并按对应语言的标准阶段链完成工作流编排与执行；不要设置人工审批节点，"
        "Agent 均使用目录中的演示 Agent。"
    )
    (output_dir / "task.txt").write_text(task, encoding="utf-8")

    print(f"[1/4] 扫描文件夹: {target_path}", flush=True)
    catalog = load_agent_catalog(PROJECT_ROOT / "configs" / "agents")
    scan = analyze_code_repository(target_path, available_agent_ids=set(catalog))
    write_json(output_dir / "scan.json", scan)
    domains_text = ", ".join(scan.get("detected_domains", [])) or "未检测到已知语言域"
    print(f"检测域: {domains_text}", flush=True)

    print("[2/4] 调用主 Planner Agent 编排工作流...", flush=True)
    planner_start = time.perf_counter()
    planner_agent, draft = create_planner_agent(catalog)
    planner_error: str | None = None
    planner_messages: list[dict[str, Any]] = []
    spec = None

    token_line_open = False

    def planner_stream_event(event_name: str, payload: dict[str, Any]) -> None:
        nonlocal token_line_open
        if event_name == "agent_token":
            token = str(payload.get("token") or "")
            if token:
                print(token, end="", flush=True)
                token_line_open = True
            return

        if token_line_open:
            print(flush=True)
            token_line_open = False

        tool = payload.get("tool") or "tool"
        if event_name == "tool_started":
            tool_input = truncate_text(payload.get("input_preview"), 300)
            suffix = f" | {tool_input}" if tool_input else ""
            print(f"  🔧 Planner 调用工具 {tool}{suffix}", flush=True)
        elif event_name == "tool_finished":
            output = truncate_text(payload.get("output_preview"), 300)
            if output:
                print(f"  ↳ {tool} 返回: {output}", flush=True)

    try:
        planner_config = merge_configs(
            {"recursion_limit": 30},
            {
                "callbacks": [
                    AgentStreamCallback(
                        lambda event_name, payload: planner_stream_event(
                            event_name,
                            payload,
                        )
                    )
                ]
            },
        )
        planner_result = planner_agent.invoke(
            {"messages": [{"role": "user", "content": task}]},
            config=planner_config,
        )
        if token_line_open:
            print(flush=True)
        planner_messages = [
            message_to_dict(message)
            for message in planner_result.get("messages", [])
        ]
        spec = draft.spec
    except Exception as exc:  # noqa: BLE001 - 报告中保留完整失败原因
        planner_error = f"{type(exc).__name__}: {exc}"
    finally:
        planner_duration = time.perf_counter() - planner_start
        write_json(output_dir / "planner_messages.json", planner_messages)

    workflow_yaml: str | None = None
    workflow_name: str | None = None
    if spec is not None:
        workflow_name = spec.name
        workflow_dict = spec.model_dump(exclude_none=True)
        workflow_yaml = yaml.safe_dump(workflow_dict, allow_unicode=True, sort_keys=False)
        (output_dir / "planned_workflow.yaml").write_text(workflow_yaml, encoding="utf-8")
        write_json(output_dir / "planned_workflow.json", workflow_dict)
        print(f"Planner 已提交工作流: {spec.name} ({len(spec.nodes)} nodes)", flush=True)
    else:
        planner_error = planner_error or (
            "主 Agent 未通过 submit_workflow 提交有效 WorkflowSpec。"
        )
        print(f"Planner 失败: {planner_error}", flush=True)

    events: list[dict[str, Any]] = []
    result_dict: dict[str, Any] | None = None
    run_duration: float | None = None
    mermaid: str | None = None

    if spec is not None:
        print("[3/4] 执行 DAG...", flush=True)
        tracker = DAGProgressTracker(spec, output_dir=dag_dir, echo=True)

        def event_callback(node_id: str, update: dict[str, Any]) -> None:
            # Token/工具增量只用于终端实时展示；最终文本已在节点结果中落盘，
            # 不把每个 token 写入 events.json，避免事件文件膨胀。
            if str(update.get("event") or "") in STREAM_EVENTS:
                tracker.ingest(node_id, update)
                return

            events.append(
                {
                    "node_id": node_id,
                    "update": json_safe(update),
                }
            )
            tracker.ingest(node_id, update)

        run_start = time.perf_counter()
        try:
            resolver = build_agent_resolver(catalog)
            db_path = output_dir / "checkpoints.db"
            with WorkflowEngine(resolver, db_path=str(db_path)) as engine:
                result = engine.run(
                    spec,
                    task,
                    thread_id=f"folder-{target_path.name}",
                    event_callback=event_callback,
                )
            run_duration = time.perf_counter() - run_start
            tracker.finish(result)
            result_dict = result.to_dict()
            write_json(output_dir / "result.json", result_dict)
            print(f"[4/4] DAG 状态: {result.status} ({result.execution_mode})", flush=True)
        except Exception as exc:  # noqa: BLE001 - 失败也要生成完整报告
            run_duration = time.perf_counter() - run_start
            planner_error = (planner_error or "") + (
                f"\nDAG 执行失败: {type(exc).__name__}: {exc}"
            )
            tracker.render(final=True)
        finally:
            write_json(output_dir / "events.json", events)
            if dag_dir.exists():
                final_mmd = dag_dir / "final.mmd"
                if final_mmd.exists():
                    mermaid = final_mmd.read_text(encoding="utf-8")

    duration = time.perf_counter() - overall_start
    report_md = build_report_markdown(
        target_path=target_path,
        task=task,
        started_at=started_at,
        duration_seconds=duration,
        scan=scan,
        planner_duration=planner_duration,
        planner_messages=planner_messages,
        workflow_yaml=workflow_yaml,
        workflow_name=workflow_name,
        run_duration=run_duration,
        events=events,
        result=result_dict,
        error=planner_error,
        mermaid=mermaid,
    )
    (output_dir / "report.md").write_text(report_md, encoding="utf-8")
    report_html = markdown_to_html(report_md, f"{target_path.name} Agent 运行报告")
    (output_dir / "report.html").write_text(report_html, encoding="utf-8")

    print("\n报告已生成：", flush=True)
    print(f"  {output_dir / 'report.html'}")
    print(f"  {output_dir / 'report.md'}")
    print(f"  {output_dir / 'complete_record.json'}")

    complete_record = {
        "target_path": str(target_path),
        "task": task,
        "started_at": started_at,
        "duration_seconds": duration,
        "scan": scan,
        "planner_duration_seconds": planner_duration,
        "planner_messages": planner_messages,
        "workflow_yaml": workflow_yaml,
        "events": events,
        "run_duration_seconds": run_duration,
        "result": result_dict,
        "error": planner_error,
    }
    write_json(output_dir / "complete_record.json", complete_record)

    if planner_error or not result_dict or result_dict.get("status") != "completed":
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
