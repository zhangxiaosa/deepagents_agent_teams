"""根据 AgentSpec 创建 DeepAgents 业务 Agent。"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from deepagents import FilesystemPermission, create_deep_agent
from langchain.chat_models import init_chat_model
from langchain_core.language_models import BaseChatModel
from langchain_openai import ChatOpenAI

from .config import AgentSpec
from .tools import build_tools, workspace_root


def build_chat_model(model_ref: str | None = None) -> BaseChatModel:
    """创建聊天模型。

    - 显式 model_ref 优先，例如 openai:gpt-4.1-mini；
    - 否则读取 OPENAI_MODEL；
    - 配置了 OPENAI_BASE_URL 或使用 deepseek: 前缀时，按 OpenAI Chat
      Completions 兼容协议创建客户端，避免误用 OpenAI Responses API。
    """

    ref = model_ref or os.getenv("OPENAI_MODEL", "openai:gpt-4.1-mini")
    provider, _, model_name = ref.partition(":")
    if not model_name:
        provider, model_name = "openai", provider

    base_url = os.getenv("OPENAI_BASE_URL")
    api_key = os.getenv("OPENAI_API_KEY")

    if base_url or provider == "deepseek":
        return ChatOpenAI(
            model=model_name,
            api_key=api_key,
            base_url=base_url or "https://api.deepseek.com",
            temperature=0.2,
            streaming=True,
            use_responses_api=False,
        )

    return init_chat_model(f"{provider}:{model_name}", temperature=0.2)


def _permission_path(pattern: str) -> str:
    if pattern.startswith("/"):
        return pattern
    root = workspace_root()
    return str((root / pattern).resolve())


def build_filesystem_permissions(spec: AgentSpec) -> list[FilesystemPermission]:
    permissions: list[FilesystemPermission] = []
    for pattern in spec.interrupt_paths:
        permissions.append(
            FilesystemPermission(
                operations=["read", "write"],
                paths=[_permission_path(pattern)],
                mode="interrupt",
            )
        )
    return permissions


def create_business_agent(
    spec: AgentSpec,
    *,
    model: BaseChatModel | None = None,
    checkpointer: Any = None,
):
    """创建单个业务 DeepAgent 编译图。

    注意：业务子图默认不单独配置 checkpointer；人工中断由父 DAG 的
    checkpointer 统一持久化，从而保证 thread_id 级别的恢复语义一致。
    """

    return create_deep_agent(
        model=model or build_chat_model(spec.model),
        tools=build_tools(spec.tools),
        system_prompt=spec.system_prompt,
        permissions=build_filesystem_permissions(spec) or None,
        checkpointer=checkpointer,
        name=spec.agent_id,
    )


def extract_message_text(result: dict[str, Any]) -> str:
    messages = result.get("messages") or []
    if not messages:
        return ""
    content = getattr(messages[-1], "content", messages[-1])
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict) and block.get("type") == "text":
                parts.append(str(block.get("text", "")))
        return "\n".join(parts).strip()
    return str(content)
