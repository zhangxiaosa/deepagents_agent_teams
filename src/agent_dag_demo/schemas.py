"""业务 Agent YAML 与工作流 DAG 的 Pydantic Schema。

Schema 同时承担三件事：
1. 约束主 Agent 生成的工作流 JSON/YAML；
2. 在加载阶段完成节点、边、可达性、循环退出条件等静态校验；
3. 作为 DAGCompiler 生成 LangGraph StateGraph 的唯一输入模型。
"""

from __future__ import annotations

import re
from typing import Annotated, Any, Literal, Union

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .conditions import validate_expression

NODE_ID_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
RESERVED_NODE_IDS = {"START", "END", "__start__", "__end__"}
END = "END"


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", validate_default=True)


class RetryConfig(StrictModel):
    max_attempts: int = Field(default=3, ge=1, le=10)
    initial_delay_seconds: float = Field(default=1.0, ge=0.0, le=60.0)
    backoff_multiplier: float = Field(default=2.0, ge=1.0, le=10.0)
    # 仅按异常类名匹配；GraphInterrupt 永远不会被重试。
    retry_exceptions: list[str] = Field(default_factory=lambda: ["Exception"])


class AgentNodeSpec(StrictModel):
    id: str
    type: Literal["agent"] = "agent"
    agent_id: str
    description: str | None = None
    input_from: list[str] = Field(default_factory=list)
    input_template: str | None = None
    output_key: str | None = None
    max_visits: int = Field(
        default=10,
        ge=1,
        le=100,
        description="同一节点在一次工作流中最多被激活次数，用于防止无限循环。",
    )
    retry: RetryConfig = Field(default_factory=RetryConfig)
    fallback_node: str | None = None


class ApprovalNodeSpec(StrictModel):
    id: str
    type: Literal["approval"] = "approval"
    message: str
    approver_roles: list[str] = Field(default_factory=list)
    max_visits: int = Field(default=10, ge=1, le=100)


NodeSpec = Annotated[
    Union[AgentNodeSpec, ApprovalNodeSpec],
    Field(discriminator="type"),
]


class ConditionSpec(StrictModel):
    expression: str | None = None
    on_status: Literal["success", "failed", "rejected"] | None = None
    description: str | None = None

    @model_validator(mode="after")
    def validate_condition(self) -> "ConditionSpec":
        if self.expression is None and self.on_status is None:
            raise ValueError("condition 必须配置 expression 或 on_status")
        if self.expression is not None and self.on_status is not None:
            raise ValueError("expression 与 on_status 不能同时配置")
        if self.expression is not None:
            validate_expression(self.expression)
        return self


class EdgeSpec(StrictModel):
    source: str
    target: str | list[str]
    condition: ConditionSpec | None = None
    default: bool = False
    label: str | None = None
    description: str | None = None

    @model_validator(mode="after")
    def validate_edge(self) -> "EdgeSpec":
        targets = self.target if isinstance(self.target, list) else [self.target]
        if not targets or any(not isinstance(t, str) or not t for t in targets):
            raise ValueError("edge.target 必须是非空字符串或字符串列表")
        if self.default and self.condition is not None:
            raise ValueError("default 边不能同时配置 condition")
        return self

    def targets(self) -> list[str]:
        return self.target if isinstance(self.target, list) else [self.target]

    def is_router_edge(self) -> bool:
        return self.condition is not None or self.default


class WorkflowSpec(StrictModel):
    api_version: Literal["dag/v1"] = "dag/v1"
    name: str = Field(min_length=1, max_length=128)
    description: str | None = None
    entrypoint: str
    nodes: list[NodeSpec]
    edges: list[EdgeSpec] = Field(default_factory=list)
    max_recursion: int = Field(default=100, ge=10, le=500)

    @model_validator(mode="before")
    @classmethod
    def infer_node_types(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        nodes = data.get("nodes")
        if not isinstance(nodes, list):
            return data
        for node in nodes:
            if not isinstance(node, dict) or node.get("type"):
                continue
            if "agent_id" in node:
                node["type"] = "agent"
            elif "message" in node:
                node["type"] = "approval"
        return data

    @model_validator(mode="after")
    def validate_workflow(self) -> "WorkflowSpec":
        node_ids = [node.id for node in self.nodes]
        if len(node_ids) != len(set(node_ids)):
            raise ValueError("节点 id 不能重复")

        for node_id in node_ids:
            if not NODE_ID_PATTERN.match(node_id):
                raise ValueError(
                    f"非法节点 id {node_id!r}，需匹配 {NODE_ID_PATTERN.pattern}"
                )
            if node_id in RESERVED_NODE_IDS:
                raise ValueError(f"节点 id {node_id!r} 是保留字")

        node_set = set(node_ids)
        if self.entrypoint not in node_set:
            raise ValueError(f"entrypoint {self.entrypoint!r} 不存在")

        for edge in self.edges:
            if edge.source not in node_set:
                raise ValueError(f"边的 source {edge.source!r} 不存在")
            for target in edge.targets():
                if target != END and target not in node_set:
                    raise ValueError(f"边的 target {target!r} 不存在")

        grouped: dict[str, list[EdgeSpec]] = {}
        for edge in self.edges:
            grouped.setdefault(edge.source, []).append(edge)

        for source, edges in grouped.items():
            default_edges = [e for e in edges if e.default]
            if len(default_edges) > 1:
                raise ValueError(f"节点 {source!r} 存在多条 default 边")

            bare_edges = [
                e for e in edges if e.condition is None and not e.default
            ]
            routed_edges = [e for e in edges if e.is_router_edge()]

            if bare_edges and routed_edges:
                if len(bare_edges) != 1:
                    raise ValueError(
                        f"节点 {source!r} 同时存在多条无条件边和条件边，"
                        "无法判断并行分支与默认分支"
                    )
                # 混合路由时，唯一裸边作为 default；避免 YAML 中必须显式写 default: true。
                bare_edges[0].default = True

            if len(bare_edges) > 1 and routed_edges:
                raise ValueError(
                    f"节点 {source!r} 的多条无条件边表示并行 fan-out，"
                    "不能再与条件路由混用"
                )

        self._validate_reachability(node_set, grouped)
        self._validate_cycles_have_routing(node_set, grouped)
        return self

    def node_map(self) -> dict[str, NodeSpec]:
        return {node.id: node for node in self.nodes}

    def outgoing(self, node_id: str) -> list[EdgeSpec]:
        return [edge for edge in self.edges if edge.source == node_id]

    def adjacency(self) -> dict[str, set[str]]:
        graph: dict[str, set[str]] = {node.id: set() for node in self.nodes}
        for edge in self.edges:
            graph.setdefault(edge.source, set()).update(edge.targets())
        return graph

    def _validate_reachability(
        self, node_set: set[str], grouped: dict[str, list[EdgeSpec]]
    ) -> None:
        seen: set[str] = set()
        stack = [self.entrypoint]
        while stack:
            current = stack.pop()
            if current in seen or current == END:
                continue
            seen.add(current)
            for edge in grouped.get(current, []):
                for target in edge.targets():
                    if target != END and target not in seen:
                        stack.append(target)

        unreachable = node_set - seen
        if unreachable:
            raise ValueError(f"存在从 entrypoint 不可达的节点: {sorted(unreachable)}")

    def _validate_cycles_have_routing(
        self,
        node_set: set[str],
        grouped: dict[str, list[EdgeSpec]],
    ) -> None:
        """所有 SCC 环内至少有一条受控路由边，避免完全无条件的死循环。"""

        graph = self.adjacency()
        index = 0
        indices: dict[str, int] = {}
        lowlink: dict[str, int] = {}
        stack: list[str] = []
        on_stack: set[str] = set()
        sccs: list[set[str]] = []

        def strongconnect(node: str) -> None:
            nonlocal index
            indices[node] = index
            lowlink[node] = index
            index += 1
            stack.append(node)
            on_stack.add(node)

            for target in graph.get(node, set()):
                if target == END:
                    continue
                if target not in indices:
                    strongconnect(target)
                    lowlink[node] = min(lowlink[node], lowlink[target])
                elif target in on_stack:
                    lowlink[node] = min(lowlink[node], indices[target])

            if lowlink[node] == indices[node]:
                component: set[str] = set()
                while True:
                    member = stack.pop()
                    on_stack.remove(member)
                    component.add(member)
                    if member == node:
                        break
                sccs.append(component)

        for node in node_set:
            if node not in indices:
                strongconnect(node)

        for component in sccs:
            has_cycle = len(component) > 1
            if len(component) == 1:
                only = next(iter(component))
                has_cycle = any(
                    target == only
                    for edge in grouped.get(only, [])
                    for target in edge.targets()
                )
            if not has_cycle:
                continue

            internal_controlled = False
            for source in component:
                for edge in grouped.get(source, []):
                    if any(t in component for t in edge.targets()) and (
                        edge.condition is not None or edge.default
                    ):
                        internal_controlled = True
                        break
            if not internal_controlled:
                raise ValueError(
                    f"循环 {sorted(component)} 缺少条件/default 退出或回边，"
                    "可能形成无限循环"
                )


def validate_agent_references(
    workflow: WorkflowSpec,
    available_agent_ids: set[str],
) -> None:
    for node in workflow.nodes:
        if isinstance(node, AgentNodeSpec) and node.agent_id not in available_agent_ids:
            raise ValueError(
                f"节点 {node.id!r} 引用了未注册的 agent_id {node.agent_id!r}；"
                f"可用值: {sorted(available_agent_ids)}"
            )
        if isinstance(node, AgentNodeSpec) and node.fallback_node is not None:
            if node.fallback_node not in workflow.node_map():
                raise ValueError(
                    f"节点 {node.id!r} 的 fallback_node "
                    f"{node.fallback_node!r} 不存在"
                )
