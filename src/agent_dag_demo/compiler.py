"""把 WorkflowSpec 编译为可执行的 LangGraph StateGraph。

支持：
- 普通串行边；
- 同一节点多条无条件边形成的并行 fan-out；
- 条件边、default 边和回边形成的循环；
- Agent 节点重试、访问次数熔断和失败状态路由；
- approval 节点以及业务工具内部 interrupt 的统一恢复。
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Mapping
from typing import Any

from langchain_core.messages import AIMessage, HumanMessage
from langchain_core.runnables import RunnableConfig
from langchain_core.runnables.config import merge_configs
from langgraph.errors import GraphInterrupt
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from .conditions import evaluate_expression, wrap_value
from .schemas import (
    AgentNodeSpec,
    ApprovalNodeSpec,
    EdgeSpec,
    END as SCHEMA_END,
    NodeSpec,
    WorkflowSpec,
)
from .state import WorkflowState
from .streaming import AgentStreamCallback

AgentResolver = Mapping[str, Any] | Callable[[str], Any]
_TEMPLATE_RE = re.compile(r"{{\s*([^{}]+?)\s*}}")


class WorkflowCompilationError(RuntimeError):
    pass


class NodeExecutionError(RuntimeError):
    pass


class DAGCompiler:
    def __init__(self, agent_resolver: AgentResolver):
        self.agent_resolver = agent_resolver
        # 由 WorkflowEngine 按次注入；用于推送 node_started 等流更新之前的状态。
        self.event_callback: Callable[[str, dict[str, Any]], None] | None = None

    def emit_event(self, node_id: str, payload: dict[str, Any]) -> None:
        if self.event_callback is None:
            return
        try:
            self.event_callback(node_id, payload)
        except Exception:  # noqa: BLE001 - 可视化副作用不能中断 DAG 执行
            pass

    def resolve_agent(self, agent_id: str) -> Any:
        if callable(self.agent_resolver) and not isinstance(self.agent_resolver, Mapping):
            return self.agent_resolver(agent_id)
        if isinstance(self.agent_resolver, Mapping) and agent_id in self.agent_resolver:
            return self.agent_resolver[agent_id]
        raise WorkflowCompilationError(f"未找到 agent 实例: {agent_id}")

    def compile(self, spec: WorkflowSpec, checkpointer: Any = None):
        graph = StateGraph(WorkflowState)

        for node in spec.nodes:
            if isinstance(node, AgentNodeSpec):
                graph.add_node(node.id, self._make_agent_node(node, spec))
            elif isinstance(node, ApprovalNodeSpec):
                graph.add_node(node.id, self._make_approval_node(node))
            else:  # pragma: no cover - Pydantic discriminator 已保证
                raise WorkflowCompilationError(f"未知节点类型: {type(node)}")

        graph.add_edge(START, spec.entrypoint)

        grouped: dict[str, list[EdgeSpec]] = {}
        for edge in spec.edges:
            grouped.setdefault(edge.source, []).append(edge)

        node_ids = {node.id for node in spec.nodes}
        for node_id in node_ids:
            edges = grouped.get(node_id, [])
            if not edges:
                graph.add_edge(node_id, END)
                continue

            if len(edges) == 1 and edges[0].condition is None and not edges[0].default:
                graph.add_edge(node_id, self._target(edges[0].targets()[0]))
                continue

            router = self._make_router(node_id, edges)
            graph.add_conditional_edges(node_id, router)

        return graph.compile(checkpointer=checkpointer)

    @staticmethod
    def _target(target: str) -> str:
        return END if target == SCHEMA_END else target

    def _make_router(self, source: str, edges: list[EdgeSpec]):
        unconditional_edges = [
            edge
            for edge in edges
            if edge.condition is None and not edge.default
        ]

        def router(state: WorkflowState) -> str | list[str]:
            context = self._condition_context(state)
            outputs = state.get("outputs", {})

            # 多条无条件边表示并行 fan-out；Schema 已禁止它们与条件路由混用。
            if unconditional_edges:
                targets: list[str] = []
                for edge in unconditional_edges:
                    edge_targets = self._edge_targets(edge)
                    if isinstance(edge_targets, list):
                        targets.extend(edge_targets)
                    else:
                        targets.append(edge_targets)
                return targets if len(targets) > 1 else targets[0]

            actual_status = (
                outputs.get(source, {}) if isinstance(outputs, dict) else {}
            ).get("status")

            for edge in edges:
                condition = edge.condition

                if condition is None:
                    if edge.default:
                        return self._edge_targets(edge)
                    continue

                matched = False
                if condition.on_status is not None:
                    matched = actual_status == condition.on_status
                elif condition.expression is not None:
                    matched = bool(evaluate_expression(condition.expression, context))

                if matched:
                    return self._edge_targets(edge)

            # 节点成功但只显式配置了失败分支时，未命中任何路由即视为到达终态。
            # 失败/拒绝状态仍要求显式分支或 default，避免异常被静默吞掉。
            if actual_status == "success":
                return END

            raise WorkflowCompilationError(
                f"节点 {source!r} 的所有路由条件均未命中，且没有 default 边；"
                "请检查工作流条件或补充兜底分支。"
            )

        return router

    def _edge_targets(self, edge: EdgeSpec) -> str | list[str]:
        targets = [self._target(t) for t in edge.targets()]
        if len(targets) == 1:
            return targets[0]
        return targets

    @staticmethod
    def _condition_context(state: WorkflowState) -> dict[str, Any]:
        return {
            "task": state.get("task", ""),
            "artifacts": wrap_value(state.get("artifacts", {})),
            "outputs": wrap_value(state.get("outputs", {})),
            "iterations": wrap_value(state.get("iterations", {})),
        }

    def _predecessors(self, node_id: str, spec: WorkflowSpec) -> list[str]:
        result: list[str] = []
        for edge in spec.edges:
            if node_id in edge.targets() and edge.source not in result:
                result.append(edge.source)
        return result

    def _make_agent_node(self, node: AgentNodeSpec, spec: WorkflowSpec):
        predecessors = node.input_from or self._predecessors(node.id, spec)

        def agent_node(
            state: WorkflowState,
            config: RunnableConfig,
        ) -> dict[str, Any]:
            iterations = dict(state.get("iterations", {}))
            visits = iterations.get(node.id, 0) + 1
            iterations[node.id] = visits

            if visits > node.max_visits:
                return self._failure_update(
                    node,
                    visits,
                    attempts=0,
                    error=(
                        f"节点 {node.id} 超过 max_visits={node.max_visits}，"
                        "触发循环熔断；请配置 fallback_node 或失败分支。"
                    ),
                )

            self.emit_event(
                node.id,
                {"event": "node_started", "status": "running", "visits": visits},
            )
            prompt = self._build_prompt(node, state, predecessors)
            agent = self.resolve_agent(node.agent_id)
            last_error: Exception | None = None

            for attempt in range(1, node.retry.max_attempts + 1):
                try:
                    stream_callback = AgentStreamCallback(
                        lambda event_name, payload: self.emit_event(
                            node.id,
                            {"event": event_name, **payload},
                        )
                    )
                    run_config = merge_configs(
                        config,
                        {"callbacks": [stream_callback]},
                    )
                    result = agent.invoke(
                        {"messages": [HumanMessage(content=prompt)]},
                        run_config,
                    )
                    output = self._extract_text(result)
                    return {
                        "iterations": {node.id: visits},
                        "messages": [AIMessage(content=output, name=node.id)],
                        "outputs": {
                            node.id: {
                                "node_id": node.id,
                                "agent_id": node.agent_id,
                                "status": "success",
                                "output": output,
                                "attempts": attempt,
                                "visits": visits,
                            }
                        },
                    }
                except GraphInterrupt:
                    # 必须原样抛出，LangGraph 才能保存 interrupt 并在 resume 后恢复。
                    raise
                except Exception as exc:  # noqa: BLE001
                    last_error = exc
                    if not self._should_retry(exc, node):
                        break
                    if attempt < node.retry.max_attempts:
                        delay = node.retry.initial_delay_seconds * (
                            node.retry.backoff_multiplier ** (attempt - 1)
                        )
                        time.sleep(delay)

            return self._failure_update(
                node,
                visits,
                attempts=node.retry.max_attempts,
                error=f"{type(last_error).__name__}: {last_error}",
            )

        return agent_node

    @staticmethod
    def _failure_update(
        node: AgentNodeSpec,
        visits: int,
        attempts: int,
        error: str,
    ) -> dict[str, Any]:
        return {
            "iterations": {node.id: visits},
            "outputs": {
                node.id: {
                    "node_id": node.id,
                    "agent_id": node.agent_id,
                    "status": "failed",
                    "output": "",
                    "error": error,
                    "attempts": attempts,
                    "visits": visits,
                    "fallback_node": node.fallback_node,
                }
            },
        }

    @staticmethod
    def _should_retry(exc: Exception, node: AgentNodeSpec) -> bool:
        allowed = set(node.retry.retry_exceptions)
        if "Exception" in allowed:
            return True
        return any(cls.__name__ in allowed for cls in type(exc).__mro__)

    def _build_prompt(
        self,
        node: AgentNodeSpec,
        state: WorkflowState,
        predecessors: list[str],
    ) -> str:
        context = self._condition_context(state)

        if node.input_template:
            return self._render_template(node.input_template, context)

        lines = [
            f"# 当前业务任务\n{state.get('task', '')}",
            f"\n# 当前节点\n{node.id}（agent_id={node.agent_id}）",
        ]

        outputs = state.get("outputs", {})
        input_ids = predecessors if predecessors else list(outputs.keys())
        if input_ids:
            lines.append("\n# 上游节点输出")
            for upstream_id in input_ids:
                item = outputs.get(upstream_id)
                if not item:
                    continue
                status = item.get("status", "unknown")
                output = item.get("output") or item.get("error") or ""
                lines.append(
                    f"\n## {upstream_id} [status={status}]\n{output}"
                )

        artifacts = state.get("artifacts", {})
        if artifacts:
            lines.append(f"\n# 共享 artifacts\n{artifacts}")

        return "\n".join(lines).strip()

    @staticmethod
    def _render_template(template: str, context: dict[str, Any]) -> str:
        def replace(match: re.Match[str]) -> str:
            expression = match.group(1).strip()
            try:
                value = evaluate_expression(expression, context)
            except Exception:  # noqa: BLE001
                value = None
            return "" if value is None else str(value)

        return _TEMPLATE_RE.sub(replace, template)

    @staticmethod
    def _extract_text(result: Any) -> str:
        if isinstance(result, str):
            return result
        if isinstance(result, dict):
            messages = result.get("messages") or []
            if messages:
                last = messages[-1]
                content = getattr(last, "content", last)
                if isinstance(content, str):
                    return content
                if isinstance(content, list):
                    texts = [
                        block.get("text", "")
                        for block in content
                        if isinstance(block, dict) and block.get("type") == "text"
                    ]
                    return "\n".join(texts).strip()
            if "output" in result:
                return str(result["output"])
        return str(result)

    def _make_approval_node(self, node: ApprovalNodeSpec):
        def approval_node(
            state: WorkflowState,
            config: RunnableConfig,
        ) -> dict[str, Any]:
            self.emit_event(
                node.id,
                {"event": "node_started", "status": "running"},
            )
            payload = {
                "type": "workflow_approval",
                "node_id": node.id,
                "message": node.message,
                "approver_roles": node.approver_roles,
                "task": state.get("task", ""),
                "upstream_outputs": state.get("outputs", {}),
            }
            decision = interrupt(payload)

            if isinstance(decision, bool):
                normalized = {"approved": decision, "comment": ""}
            elif isinstance(decision, dict):
                normalized = {
                    "approved": bool(decision.get("approved", False)),
                    "comment": str(decision.get("comment", "")),
                }
            else:
                normalized = {"approved": False, "comment": str(decision)}

            status = "success" if normalized["approved"] else "rejected"
            return {
                "artifacts": {f"approval:{node.id}": normalized},
                "outputs": {
                    node.id: {
                        "node_id": node.id,
                        "type": "approval",
                        "status": status,
                        "approved": normalized["approved"],
                        "comment": normalized["comment"],
                    }
                },
            }

        return approval_node
