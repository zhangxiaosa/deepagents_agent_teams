"""主规划 Agent：选择业务 Agent 并生成受校验的 WorkflowSpec。

主 Agent 不直接执行业务工作流，只负责：
1. 查看可用业务 Agent；
2. 必要时反复校验 DAG；
3. 通过 submit_workflow 工具提交符合 Schema 的工作流定义。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from deepagents import FilesystemPermission, create_deep_agent
from langchain_core.messages import HumanMessage
from langchain_core.tools import tool

from .config import AgentSpec
from .factory import build_chat_model, extract_message_text
from .schemas import WorkflowSpec, validate_agent_references

PLANNER_SYSTEM_PROMPT = """你是研发效能平台的工作流编排架构师。

你的职责不是直接完成源码迁移、优化或性能调优，而是根据用户目标，从业务 Agent 目录中选择合适的 Agent，
并生成一个可被 LangGraph 引擎执行的 DAG 工作流。

必须遵守：
1. 所有 agent_id 必须来自 list_business_agents 返回的目录，禁止编造。
2. 工作流必须有且仅有一个 entrypoint；节点 id 使用小写字母、数字和下划线。
3. 串行使用普通边；并行使用同一 source 的多条无条件边；循环必须配置明确退出条件和 max_visits。
4. 条件表达式只能访问 task、artifacts、outputs、iterations，禁止函数调用。
5. Agent 失败分支必须显式处理：使用 on_status=failed 的条件边、default 兜底边或 fallback_node。
6. 敏感文件读取、高危发布、生产变更等动作会由运行时 interrupt 交给人类审批，不要假设可以自动批准。
7. 如果用户目标只需要一个业务 Agent（例如仅做 C++ 迁移），提交只包含该 Agent 节点、不包含边的单节点 WorkflowSpec；运行时会直接执行该 Agent，不展示多节点编排过程。
8. 最终必须调用 submit_workflow 提交 WorkflowSpec，不要只在普通回复中输出 JSON。
9. 如果 submit_workflow 返回校验错误，应修正后重新提交，直到成功。

典型研发链路：源码迁移 -> 编译/静态检查 -> 源码优化 -> 性能基准 -> 不达标则回到优化节点，达标后结束。
"""


@dataclass
class WorkflowDraft:
    spec: WorkflowSpec | None = None
    raw: dict[str, Any] | None = None
    validation_errors: list[str] = field(default_factory=list)


def _coerce_workflow_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("```"):
            text = text.strip("`")
            if text.startswith("json"):
                text = text[4:].strip()
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            import yaml

            data = yaml.safe_load(text)
            if isinstance(data, dict):
                return data
            raise ValueError("工作流字符串不是 JSON/YAML 对象")
    raise ValueError("workflow 参数必须是对象或 JSON/YAML 字符串")


def create_planner_agent(
    catalog: dict[str, AgentSpec],
    *,
    model: Any = None,
) -> tuple[Any, WorkflowDraft]:
    draft = WorkflowDraft()

    def catalog_brief() -> list[dict[str, str]]:
        return [
            {
                "agent_id": spec.agent_id,
                "name": spec.name,
                "description": spec.description,
                "tools": ", ".join(spec.tools),
            }
            for spec in catalog.values()
        ]

    @tool
    def list_business_agents() -> str:
        """列出当前 YAML 配置中所有可用于编排的业务 Agent。"""

        return json.dumps(catalog_brief(), ensure_ascii=False, indent=2)

    @tool
    def get_business_agent(agent_id: str) -> str:
        """查看指定业务 Agent 的职责、系统提示词和工具列表。"""

        spec = catalog.get(agent_id)
        if spec is None:
            return f"未找到 agent_id={agent_id}，可用值: {sorted(catalog)}"
        return json.dumps(
            {
                "agent_id": spec.agent_id,
                "name": spec.name,
                "description": spec.description,
                "system_prompt": spec.system_prompt,
                "tools": spec.tools,
                "interrupt_paths": spec.interrupt_paths,
            },
            ensure_ascii=False,
            indent=2,
        )

    def parse_and_validate(workflow: Any) -> tuple[WorkflowSpec | None, list[str]]:
        try:
            raw = _coerce_workflow_dict(workflow)
            spec = WorkflowSpec.model_validate(raw)
            validate_agent_references(spec, set(catalog))
            return spec, []
        except Exception as exc:  # noqa: BLE001 - 校验错误需要返回给模型自我修复
            return None, [str(exc)]

    @tool
    def validate_workflow(workflow: dict[str, Any]) -> str:
        """只校验 DAG 定义但不提交；入参为完整 WorkflowSpec 对象。"""

        spec, errors = parse_and_validate(workflow)
        if errors:
            return "INVALID\n" + "\n".join(errors)
        assert spec is not None
        return f"VALID: workflow={spec.name}, nodes={len(spec.nodes)}, edges={len(spec.edges)}"

    @tool
    def submit_workflow(workflow: dict[str, Any]) -> str:
        """提交最终工作流。入参必须是符合 WorkflowSpec Schema 的完整对象。"""

        spec, errors = parse_and_validate(workflow)
        draft.validation_errors = errors
        if errors or spec is None:
            draft.spec = None
            return "SUBMISSION_REJECTED\n" + "\n".join(errors)

        draft.spec = spec
        draft.raw = workflow if isinstance(workflow, dict) else spec.model_dump()
        return (
            f"SUBMISSION_ACCEPTED: {spec.name} "
            f"({len(spec.nodes)} nodes, {len(spec.edges)} edges)"
        )

    schema_text = json.dumps(
        WorkflowSpec.model_json_schema(),
        ensure_ascii=False,
        indent=2,
    )
    catalog_text = json.dumps(catalog_brief(), ensure_ascii=False, indent=2)
    system_prompt = (
        PLANNER_SYSTEM_PROMPT
        + "\n\n# 已注册业务 Agent\n"
        + catalog_text
        + "\n\n# WorkflowSpec JSON Schema\n"
        + schema_text
    )

    # 规划 Agent 只使用上述编排工具；显式拒绝内置文件读写，避免误操作业务仓库。
    deny_all_fs = FilesystemPermission(
        operations=["read", "write"],
        paths=["/"],
        mode="deny",
    )

    agent = create_deep_agent(
        model=model or build_chat_model(),
        tools=[
            list_business_agents,
            get_business_agent,
            validate_workflow,
            submit_workflow,
        ],
        system_prompt=system_prompt,
        permissions=[deny_all_fs],
        name="workflow_planner",
    )
    return agent, draft


def plan_workflow(
    task: str,
    catalog: dict[str, AgentSpec],
    *,
    model: Any = None,
) -> WorkflowSpec:
    agent, draft = create_planner_agent(catalog, model=model)
    result = agent.invoke({"messages": [HumanMessage(content=task)]})
    if draft.spec is None:
        final_text = extract_message_text(result)
        raise RuntimeError(
            "主 Agent 未通过 submit_workflow 提交有效 DAG。"
            f"最后输出: {final_text[:2000]}"
        )
    return draft.spec
