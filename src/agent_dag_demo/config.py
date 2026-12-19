"""YAML 配置加载：业务 Agent 目录与工作流定义。"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

from .schemas import WorkflowSpec, validate_agent_references


class AgentSpec(BaseModel):
    agent_id: str
    name: str
    description: str
    system_prompt: str
    model: str | None = None
    tools: list[str] = Field(default_factory=list)
    # 传给 DeepAgents FilesystemPermission，命中后由 HumanInTheLoop 中断。
    interrupt_paths: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)


def _expand_env(value: Any) -> Any:
    if isinstance(value, str):
        return os.path.expandvars(value)
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    return value


def load_yaml(path: str | Path) -> dict[str, Any]:
    path = Path(path)
    with path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    if not isinstance(data, dict):
        raise ValueError(f"YAML 文件 {path} 顶层必须是映射")
    return _expand_env(data)


def load_agent_spec(path: str | Path) -> AgentSpec:
    return AgentSpec.model_validate(load_yaml(path))


def load_agent_catalog(directory: str | Path) -> dict[str, AgentSpec]:
    directory = Path(directory)
    catalog: dict[str, AgentSpec] = {}
    for path in sorted(directory.glob("*.y*ml")):
        spec = load_agent_spec(path)
        if spec.agent_id in catalog:
            raise ValueError(f"重复的 agent_id: {spec.agent_id} ({path})")
        catalog[spec.agent_id] = spec
    if not catalog:
        raise FileNotFoundError(f"目录中没有 Agent YAML: {directory}")
    return catalog


def load_workflow(
    path: str | Path,
    catalog: dict[str, AgentSpec] | None = None,
) -> WorkflowSpec:
    spec = WorkflowSpec.model_validate(load_yaml(path))
    if catalog is not None:
        validate_agent_references(spec, set(catalog))
    return spec
