"""DAG 运行引擎：编译、流式执行、中断审批与 checkpoint 恢复。"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from langgraph.types import Command

from .compiler import DAGCompiler
from .config import AgentSpec
from .factory import create_business_agent
from .schemas import AgentNodeSpec, WorkflowSpec
from .state import initial_state

ApprovalCallback = Callable[[dict[str, Any]], dict[str, Any] | bool]
EventCallback = Callable[[str, dict[str, Any]], None]


@dataclass
class WorkflowRunResult:
    status: str
    thread_id: str
    outputs: dict[str, Any] = field(default_factory=dict)
    artifacts: dict[str, Any] = field(default_factory=dict)
    interrupts: list[dict[str, Any]] = field(default_factory=list)
    next_nodes: list[str] = field(default_factory=list)
    execution_mode: str = "dag"

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "thread_id": self.thread_id,
            "execution_mode": self.execution_mode,
            "outputs": self.outputs,
            "artifacts": self.artifacts,
            "interrupts": self.interrupts,
            "next_nodes": self.next_nodes,
        }


class WorkflowEngine:
    def __init__(
        self,
        agent_resolver: Mapping[str, Any] | Callable[[str], Any],
        *,
        db_path: str = ":memory:",
    ):
        self.agent_resolver = agent_resolver
        self.db_path = db_path
        self._cm: Any = None
        self.checkpointer = self._create_checkpointer(db_path)
        self.compiler = DAGCompiler(agent_resolver)

    def _create_checkpointer(self, db_path: str) -> Any:
        if db_path == ":memory:":
            from langgraph.checkpoint.memory import InMemorySaver

            return InMemorySaver()

        from langgraph.checkpoint.sqlite import SqliteSaver

        path = Path(db_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self._cm = SqliteSaver.from_conn_string(str(path))
        return self._cm.__enter__()

    def close(self) -> None:
        if self._cm is not None:
            self._cm.__exit__(None, None, None)
            self._cm = None

    def __enter__(self) -> "WorkflowEngine":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def compile(self, spec: WorkflowSpec):
        return self.compiler.compile(spec, checkpointer=self.checkpointer)

    def run(
        self,
        spec: WorkflowSpec,
        task: str,
        *,
        thread_id: str,
        approval_callback: ApprovalCallback | None = None,
        event_callback: EventCallback | None = None,
        max_resume_rounds: int = 20,
        force_graph: bool = False,
    ) -> WorkflowRunResult:
        is_single_agent = self._is_direct_agent_workflow(spec)

        # 无人工审批回调的单 Agent 任务走直连快路径；需要 interrupt/resume 时仍使用完整图运行时。
        if (
            not force_graph
            and approval_callback is None
            and is_single_agent
        ):
            return self._run_direct_agent(spec, task, thread_id, event_callback)

        graph = self.compile(spec)
        config = {
            "configurable": {"thread_id": thread_id},
            "recursion_limit": spec.max_recursion,
        }

        snapshot = graph.get_state(config)
        if snapshot.next:
            current_input: Any = None
        else:
            current_input = initial_state(task, spec.name)

        for _ in range(max_resume_rounds + 1):
            if current_input is not None:
                self._stream(graph, current_input, config, event_callback)

            snapshot = graph.get_state(config)
            interrupts = self._extract_interrupts(snapshot)

            if not snapshot.next:
                values = snapshot.values or {}
                return WorkflowRunResult(
                    status="completed",
                    thread_id=thread_id,
                    outputs=values.get("outputs", {}),
                    artifacts=values.get("artifacts", {}),
                    next_nodes=[],
                    execution_mode=(
                        "single_node_graph" if is_single_agent else "dag"
                    ),
                )

            if not interrupts:
                # 有 next 但没有 interrupt，通常是等待调度；继续空输入推进由 LangGraph 自身完成。
                current_input = None
                continue

            if approval_callback is None:
                return self._interrupted_result(thread_id, snapshot, interrupts)

            resume_value = self._collect_resume(interrupts, approval_callback)
            current_input = Command(resume=resume_value)

        raise RuntimeError(
            f"超过最大审批恢复轮数 {max_resume_rounds}，可能存在未退出的审批循环。"
        )

    @staticmethod
    def _is_direct_agent_workflow(spec: WorkflowSpec) -> bool:
        return (
            len(spec.nodes) == 1
            and isinstance(spec.nodes[0], AgentNodeSpec)
            and not spec.edges
        )

    def _run_direct_agent(
        self,
        spec: WorkflowSpec,
        task: str,
        thread_id: str,
        event_callback: EventCallback | None,
    ) -> WorkflowRunResult:
        """单 Agent 任务不经过 StateGraph 调度，直接复用节点执行、重试和输出归一化逻辑。"""

        node = spec.nodes[0]
        assert isinstance(node, AgentNodeSpec)

        state = initial_state(task, spec.name)
        config = {"configurable": {"thread_id": thread_id}}

        if event_callback is not None:
            event_callback(
                node.id,
                {"status": "running", "execution_mode": "direct"},
            )

        update = self.compiler._make_agent_node(node, spec)(state, config)

        if event_callback is not None:
            event_callback(node.id, update)

        node_output = update.get("outputs", {}).get(node.id, {})
        status = "completed" if node_output.get("status") == "success" else "failed"

        return WorkflowRunResult(
            status=status,
            thread_id=thread_id,
            outputs=update.get("outputs", {}),
            artifacts=update.get("artifacts", {}),
            next_nodes=[],
            execution_mode="direct",
        )

    def _stream(
        self,
        graph: Any,
        graph_input: Any,
        config: dict[str, Any],
        event_callback: EventCallback | None,
    ) -> None:
        if event_callback is None:
            # 仍然消费流，确保图执行到 interrupt 或结束。
            for _ in graph.stream(graph_input, config, stream_mode="updates"):
                pass
            return

        for chunk in graph.stream(graph_input, config, stream_mode="updates"):
            if isinstance(chunk, dict):
                for node_id, update in chunk.items():
                    safe_update = update if isinstance(update, dict) else {"value": update}
                    event_callback(node_id, safe_update)

    @staticmethod
    def _extract_interrupts(snapshot: Any) -> list[dict[str, Any]]:
        payloads: list[dict[str, Any]] = []
        seen_ids: set[str] = set()

        def add_interrupt(interrupt: Any) -> None:
            interrupt_id = getattr(interrupt, "id", None)
            if interrupt_id and interrupt_id in seen_ids:
                return
            if interrupt_id:
                seen_ids.add(interrupt_id)

            value = getattr(interrupt, "value", interrupt)
            if isinstance(value, dict):
                value = {**value, "_interrupt_id": interrupt_id}
            payloads.append(value)

        for task in getattr(snapshot, "tasks", None) or []:
            for interrupt in getattr(task, "interrupts", None) or []:
                add_interrupt(interrupt)

        # 兼容部分版本将中断写入 state["__interrupt__"] 的情况。
        values = getattr(snapshot, "values", None) or {}
        for interrupt in values.get("__interrupt__", []) or []:
            add_interrupt(interrupt)

        return payloads

    @staticmethod
    def _collect_resume(
        interrupts: list[dict[str, Any]],
        approval_callback: ApprovalCallback,
    ) -> Any:
        if len(interrupts) == 1:
            payload = interrupts[0]
            payload.pop("_interrupt_id", None)
            return approval_callback(payload)

        resume_map: dict[str, Any] = {}
        for payload in interrupts:
            interrupt_id = payload.pop("_interrupt_id", None)
            if not interrupt_id:
                raise RuntimeError("多个 interrupt 同时存在时缺少 interrupt id")
            resume_map[interrupt_id] = approval_callback(payload)
        return resume_map

    @staticmethod
    def _interrupted_result(
        thread_id: str,
        snapshot: Any,
        interrupts: list[dict[str, Any]],
    ) -> WorkflowRunResult:
        values = snapshot.values or {}
        return WorkflowRunResult(
            status="interrupted",
            thread_id=thread_id,
            outputs=values.get("outputs", {}),
            artifacts=values.get("artifacts", {}),
            interrupts=interrupts,
            next_nodes=list(snapshot.next or []),
        )


def build_agent_resolver(
    catalog: Mapping[str, AgentSpec],
    *,
    model: Any = None,
) -> Callable[[str], Any]:
    """按 agent_id 懒创建 DeepAgent，避免启动时初始化全部模型连接。"""

    instances: dict[str, Any] = {}

    def resolve(agent_id: str) -> Any:
        if agent_id not in instances:
            if agent_id not in catalog:
                raise KeyError(f"未注册的 agent_id: {agent_id}")
            instances[agent_id] = create_business_agent(
                catalog[agent_id],
                model=model,
            )
        return instances[agent_id]

    return resolve
