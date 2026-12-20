"""DAG 运行拓扑可视化。

根据 WorkflowSpec 和运行事件维护节点状态，输出：
- 终端可读的状态板；
- Mermaid 拓扑源码；
- 可直接用浏览器打开的单文件 HTML 快照；
- JSONL 事件轨迹。

该模块不依赖图执行框架，只消费 engine/compiler 抛出的节点事件。
"""

from __future__ import annotations

import html
import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .schemas import AgentNodeSpec, ApprovalNodeSpec, END as SCHEMA_END, WorkflowSpec
from .streaming import STREAM_EVENTS, truncate_text

STATUS_ICON = {
    "pending": "○",
    "running": "◐",
    "success": "●",
    "failed": "✕",
    "rejected": "⊘",
    "interrupted": "⏸",
    "skipped": "·",
}

STATUS_LABEL = {
    "pending": "PENDING",
    "running": "RUNNING",
    "success": "SUCCESS",
    "failed": "FAILED",
    "rejected": "REJECTED",
    "interrupted": "WAITING_APPROVAL",
    "skipped": "SKIPPED",
}

def _now() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _safe_label(text: Any, max_length: int = 80) -> str:
    value = " ".join(str(text or "").split())
    # Mermaid 边标签使用引号包裹；这里转义 HTML 特殊字符，保留比较运算符和括号语义。
    value = html.escape(value, quote=False).replace('"', "'")
    if len(value) > max_length:
        value = value[: max_length - 3] + "..."
    return value


class DAGProgressTracker:
    """线程安全的 DAG 状态追踪器；并行节点事件可能来自不同工作线程。"""

    def __init__(
        self,
        spec: WorkflowSpec,
        *,
        output_dir: str | Path | None = None,
        echo: bool = True,
        write_files: bool = True,
    ) -> None:
        self.spec = spec
        self.echo = echo
        self.write_files = write_files
        self.statuses: dict[str, str] = {node.id: "pending" for node in spec.nodes}
        self.visits: dict[str, int] = {}
        self.attempts: dict[str, int] = {}
        self.events: list[dict[str, Any]] = []
        self._open_token_lines: set[str] = set()
        self._lock = threading.RLock()
        self._sequence = 0

        self.output_dir = Path(output_dir) if output_dir else None
        if self.output_dir and self.write_files:
            self.output_dir.mkdir(parents=True, exist_ok=True)
            self.event_log = self.output_dir / "events.jsonl"
        else:
            self.event_log = None

        self._record_event("dag_initialized", {"workflow": spec.name})
        self.render(initial=True)

    # ---------- 事件接入 ----------

    def __call__(self, node_id: str, update: dict[str, Any]) -> None:
        self.ingest(node_id, update)

    def ingest(self, node_id: str, update: dict[str, Any]) -> None:
        if not isinstance(update, dict):
            return

        with self._lock:
            event_name = str(update.get("event") or "node_update")

            if event_name in STREAM_EVENTS:
                if self.echo:
                    self._print_stream_event(node_id, event_name, update)
                return

            outputs = update.get("outputs") if isinstance(update.get("outputs"), dict) else {}
            node_output = outputs.get(node_id) if isinstance(outputs, dict) else None

            transition: tuple[str, str, int | None] | None = None

            if event_name == "node_started" or update.get("status") == "running":
                self.statuses[node_id] = "running"
                visits = update.get("visits")
                if isinstance(visits, int):
                    self.visits[node_id] = visits
                self._record_event(
                    "node_started",
                    {"node_id": node_id, "visits": self.visits.get(node_id)},
                )
                transition = ("started", "running", self.visits.get(node_id))

            if isinstance(node_output, dict):
                status = str(node_output.get("status") or "unknown")
                mapped = self._map_status(status)
                self.statuses[node_id] = mapped

                if isinstance(node_output.get("visits"), int):
                    self.visits[node_id] = node_output["visits"]
                if isinstance(node_output.get("attempts"), int):
                    self.attempts[node_id] = node_output["attempts"]

                self._record_event(
                    "node_finished",
                    {
                        "node_id": node_id,
                        "status": mapped,
                        "visits": self.visits.get(node_id),
                        "attempts": self.attempts.get(node_id),
                    },
                )
                transition = ("finished", mapped, self.visits.get(node_id))

            if node_id not in {n.id for n in self.spec.nodes} and node_id.startswith("__"):
                return

            if transition is not None and transition[0] == "finished":
                self._close_token_line(node_id)

            if self.echo and transition is not None:
                self._print_transition(node_id, transition[0], transition[1], transition[2])

            self._write_current_snapshot()

    def mark_interrupted(self, next_nodes: list[str], interrupts: list[dict[str, Any]]) -> None:
        with self._lock:
            for node_id in next_nodes or []:
                if node_id in self.statuses and self.statuses[node_id] in {"running", "pending"}:
                    self.statuses[node_id] = "interrupted"
            self._record_event(
                "workflow_interrupted",
                {"next_nodes": next_nodes, "interrupt_count": len(interrupts)},
            )
            self.render(final=True)

    def finish(self, result: Any) -> None:
        status = getattr(result, "status", None) or (
            result.get("status") if isinstance(result, dict) else "unknown"
        )
        next_nodes = getattr(result, "next_nodes", None) or (
            result.get("next_nodes", []) if isinstance(result, dict) else []
        )

        with self._lock:
            if status == "completed":
                for node_id, node_status in list(self.statuses.items()):
                    if node_status == "pending":
                        self.statuses[node_id] = "skipped"
                event_type = "workflow_completed"
            elif status == "interrupted":
                for node_id in next_nodes or []:
                    if node_id in self.statuses:
                        self.statuses[node_id] = "interrupted"
                event_type = "workflow_interrupted"
            else:
                event_type = "workflow_failed"

            self._record_event(event_type, {"status": status, "next_nodes": next_nodes})
            self.render(final=True)

    @staticmethod
    def _map_status(status: str) -> str:
        if status in {"success", "completed", "approved"}:
            return "success"
        if status in {"failed", "error"}:
            return "failed"
        if status in {"rejected", "denied"}:
            return "rejected"
        if status in {"interrupted", "waiting_approval"}:
            return "interrupted"
        return status

    def _record_event(self, event_type: str, payload: dict[str, Any]) -> None:
        event = {"seq": self._sequence, "time": _now(), "type": event_type, **payload}
        self._sequence += 1
        self.events.append(event)
        if self.event_log is not None:
            with self.event_log.open("a", encoding="utf-8") as f:
                f.write(json.dumps(event, ensure_ascii=False) + "\n")

    # ---------- 渲染 ----------

    def render(self, *, initial: bool = False, final: bool = False) -> None:
        with self._lock:
            board = self.render_board()
            mermaid = self.render_mermaid()

            if self.echo and (initial or final):
                print("\n" + board, flush=True)

            if self.output_dir and self.write_files:
                self._write_files(board, mermaid, final=final)

    def _write_current_snapshot(self) -> None:
        if not (self.output_dir and self.write_files):
            return
        with self._lock:
            self._write_files(self.render_board(), self.render_mermaid(), final=False)

    def _close_token_line(self, node_id: str) -> None:
        if node_id in self._open_token_lines:
            print(flush=True)
            self._open_token_lines.discard(node_id)

    def _print_stream_event(
        self,
        node_id: str,
        event_name: str,
        update: dict[str, Any],
    ) -> None:
        if event_name == "agent_token":
            token = str(update.get("token") or "")
            if token:
                print(token, end="", flush=True)
                self._open_token_lines.add(node_id)
            return

        self._close_token_line(node_id)
        tool = update.get("tool") or "tool"
        if event_name == "tool_started":
            tool_input = truncate_text(update.get("input_preview"), 300)
            suffix = f" | {tool_input}" if tool_input else ""
            print(f"    🔧 调用工具 {tool}{suffix}", flush=True)
        elif event_name == "tool_finished":
            output = truncate_text(update.get("output_preview"), 300)
            if output:
                print(f"    ↳ {tool} 返回: {output}", flush=True)

    def _print_transition(
        self,
        node_id: str,
        event_type: str,
        status: str,
        visits: int | None,
    ) -> None:
        icon = STATUS_ICON.get(status, "?")
        label = STATUS_LABEL.get(status, status.upper())
        visit = f" v{visits}" if visits is not None else ""
        if event_type == "started":
            action = "开始执行"
        elif status == "success":
            action = "执行完成"
        elif status in {"failed", "rejected"}:
            action = "执行异常"
        elif status == "interrupted":
            action = "等待审批"
        else:
            action = "状态更新"
        done = sum(
            1
            for value in self.statuses.values()
            if value in {"success", "failed", "rejected", "skipped"}
        )
        total = len(self.statuses)
        print(
            f"{icon} [{done}/{total}] {node_id} {action}: {label}{visit}",
            flush=True,
        )

        if event_type == "finished" and status == "success":
            waiting = [
                node.id
                for node in self.spec.nodes
                if self.statuses.get(node.id) == "pending"
            ]
            if waiting:
                preview = ", ".join(waiting[:3])
                more = " ..." if len(waiting) > 3 else ""
                print(
                    f"    ↳ 当前完成 {done}/{total}；等待节点: {preview}{more}",
                    flush=True,
                )
            else:
                print(f"    ↳ 全部 {total} 个节点已处理", flush=True)

    def render_board(self) -> str:
        lines = [
            f"DAG: {self.spec.name} | entrypoint={self.spec.entrypoint}",
            "-" * 72,
        ]

        for node in self.spec.nodes:
            status = self.statuses.get(node.id, "pending")
            icon = STATUS_ICON.get(status, "?")
            label = STATUS_LABEL.get(status, status.upper())
            visit = self.visits.get(node.id)
            attempt = self.attempts.get(node.id)
            extra = []
            if visit is not None:
                extra.append(f"visit={visit}")
            if attempt is not None:
                extra.append(f"attempts={attempt}")
            suffix = f" ({', '.join(extra)})" if extra else ""

            if isinstance(node, AgentNodeSpec):
                kind = f"agent={node.agent_id}"
            elif isinstance(node, ApprovalNodeSpec):
                kind = "approval"
            else:
                kind = "node"

            lines.append(f"  {icon} {node.id:<20} {label:<18} {kind}{suffix}")

        edge_lines = self._edge_lines()
        if edge_lines:
            lines.append("")
            lines.append("EDGES:")
            lines.extend(f"  {line}" for line in edge_lines)

        return "\n".join(lines)

    def _edge_lines(self) -> list[str]:
        grouped: dict[str, list[str]] = {}
        for edge in self.spec.edges:
            label = self._edge_label(edge)
            for target in edge.targets():
                text = f"--{label}--> {target}" if label else f"--> {target}"
                grouped.setdefault(edge.source, []).append(text)

        for node in self.spec.nodes:
            if node.id not in grouped:
                grouped[node.id] = ["--> END"]

        result: list[str] = []
        for source in [n.id for n in self.spec.nodes]:
            for target_text in grouped.get(source, []):
                result.append(f"{source} {target_text}")
        return result

    @staticmethod
    def _edge_label(edge: Any) -> str:
        if edge.condition is not None:
            if edge.condition.on_status:
                return _safe_label(f"on_{edge.condition.on_status}", 40)
            if edge.condition.expression:
                return _safe_label(edge.condition.expression, 60)
        if edge.default:
            return "default"
        return ""

    def render_mermaid(self) -> str:
        lines = ["graph TD"]
        lines.append(f'  START(["START"]) --> {self.spec.entrypoint}')

        for node in self.spec.nodes:
            status = self.statuses.get(node.id, "pending")
            visit = self.visits.get(node.id)
            subtitle = self._node_subtitle(node)
            if visit is not None:
                subtitle = f"{subtitle} · v{visit}"
            label = _safe_label(f"{node.id} | {subtitle} | {STATUS_LABEL.get(status, status)}", 120)
            lines.append(f'  {node.id}["{label}"]')

        grouped: dict[str, list[tuple[str, str]]] = {}
        for edge in self.spec.edges:
            label = self._edge_label(edge)
            for target in edge.targets():
                grouped.setdefault(edge.source, []).append((target, label))

        node_ids = {node.id for node in self.spec.nodes}
        for source in node_ids:
            edges = grouped.get(source, [])
            if not edges:
                lines.append(f"  {source} --> END")
                continue
            for target, label in edges:
                if label:
                    lines.append(f'  {source} -->|"{label}"| {target}')
                else:
                    lines.append(f"  {source} --> {target}")

        lines.append('  END(["END"])')

        class_names = set(self.statuses.values()) | {"end"}
        for status in class_names:
            color = self._mermaid_class_style(status)
            lines.append(f"  classDef {status} {color};")

        for node_id, status in self.statuses.items():
            lines.append(f"  class {node_id} {status};")
        lines.append("  class END end;")
        return "\n".join(lines)

    @staticmethod
    def _node_subtitle(node: Any) -> str:
        if isinstance(node, AgentNodeSpec):
            return node.agent_id
        if isinstance(node, ApprovalNodeSpec):
            return "approval"
        return "node"

    @staticmethod
    def _mermaid_class_style(status: str) -> str:
        styles = {
            "pending": "fill:#f3f4f6,stroke:#9ca3af,color:#374151",
            "running": "fill:#dbeafe,stroke:#2563eb,color:#1e3a8a,stroke-width:2px",
            "success": "fill:#dcfce7,stroke:#16a34a,color:#14532d",
            "failed": "fill:#fee2e2,stroke:#dc2626,color:#7f1d1d,stroke-width:2px",
            "rejected": "fill:#ffedd5,stroke:#ea580c,color:#7c2d12",
            "interrupted": "fill:#fef3c7,stroke:#d97706,color:#78350f,stroke-width:2px",
            "skipped": "fill:#f9fafb,stroke:#d1d5db,color:#9ca3af,stroke-dasharray:4 3",
            "end": "fill:#e5e7eb,stroke:#6b7280,color:#111827",
        }
        return styles.get(status, styles["pending"])

    def render_html(self, *, auto_refresh: bool = False) -> str:
        board = html.escape(self.render_board())
        mermaid = self.render_mermaid()
        refresh_meta = (
            '<meta http-equiv="refresh" content="2">' if auto_refresh else ""
        )
        return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  {refresh_meta}
  <title>DAG 运行状态 - {html.escape(self.spec.name)}</title>
  <script src="https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.min.js"></script>
  <style>
    body {{ margin:0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC",sans-serif; background:#f6f8fb; color:#172033; }}
    main {{ max-width:1180px; margin:0 auto; padding:28px; }}
    h1 {{ font-size:24px; margin:0 0 6px; }}
    .meta {{ color:#5d6b82; margin-bottom:20px; }}
    .grid {{ display:grid; grid-template-columns:minmax(0,1fr) 360px; gap:20px; }}
    .card {{ background:#fff; border:1px solid #dfe5ef; border-radius:16px; padding:20px; box-shadow:0 10px 30px rgba(23,32,51,.06); }}
    .board {{ white-space:pre-wrap; font:12px/1.65 ui-monospace,SFMono-Regular,Menlo,monospace; overflow:auto; }}
    .mermaid {{ overflow:auto; }}
    @media (max-width:900px) {{ .grid {{ grid-template-columns:1fr; }} }}
  </style>
</head>
<body>
<main>
  <h1>{html.escape(self.spec.name)}</h1>
  <div class="meta">更新时间：{_now()} · 事件数：{len(self.events)}</div>
  <div class="grid">
    <section class="card"><div class="mermaid">
{mermaid}
    </div></section>
    <aside class="card"><pre class="board">{board}</pre></aside>
  </div>
</main>
<script>
  mermaid.initialize({{ startOnLoad: true, securityLevel: "loose", theme: "default" }});
</script>
</body>
</html>
"""

    def _write_files(self, board: str, mermaid: str, *, final: bool) -> None:
        assert self.output_dir is not None

        latest_mmd = self.output_dir / "latest.mmd"
        latest_html = self.output_dir / "latest.html"
        latest_board = self.output_dir / "latest.txt"

        latest_mmd.write_text(mermaid, encoding="utf-8")
        latest_board.write_text(board, encoding="utf-8")
        # 运行中每 2 秒自动刷新；最终快照不再 refresh。
        latest_html.write_text(
            self.render_html(auto_refresh=not final),
            encoding="utf-8",
        )

        if final:
            final_mmd = self.output_dir / "final.mmd"
            final_html = self.output_dir / "final.html"
            final_mmd.write_text(mermaid, encoding="utf-8")
            final_html.write_text(self.render_html(auto_refresh=False), encoding="utf-8")
