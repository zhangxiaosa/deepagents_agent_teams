"""LangGraph 全局状态与 reducer。

并行分支可能同时写 artifacts/outputs/iterations，因此不能使用普通覆盖语义，
必须提供 dict 合并 reducer。messages 使用 LangChain 内置 add_messages。
"""

from __future__ import annotations

from typing import Annotated, Any, TypedDict

from langchain_core.messages import BaseMessage
from langgraph.graph.message import add_messages


def merge_dict(left: dict[str, Any] | None, right: dict[str, Any] | None) -> dict[str, Any]:
    merged = dict(left or {})
    for key, value in (right or {}).items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = {**merged[key], **value}
        else:
            merged[key] = value
    return merged


class WorkflowState(TypedDict, total=False):
    workflow_name: str
    task: str
    messages: Annotated[list[BaseMessage], add_messages]
    artifacts: Annotated[dict[str, Any], merge_dict]
    outputs: Annotated[dict[str, dict[str, Any]], merge_dict]
    iterations: Annotated[dict[str, int], merge_dict]


class WorkflowInput(TypedDict, total=False):
    task: str
    artifacts: dict[str, Any]


def initial_state(task: str, workflow_name: str) -> WorkflowState:
    return {
        "workflow_name": workflow_name,
        "task": task,
        "messages": [],
        "artifacts": {},
        "outputs": {},
        "iterations": {},
    }
