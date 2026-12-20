"""Agent 执行过程中的流式事件适配。

业务 Agent 仍通过 LangChain Runnable 接口执行；本模块把模型 token 和工具
调用转换成 DAG 可视化器可消费的轻量事件，不改变 WorkflowSpec 和状态结构。
"""

from __future__ import annotations

import json
from typing import Any, Callable

from langchain_core.callbacks import BaseCallbackHandler

StreamEmit = Callable[[str, dict[str, Any]], None]

STREAM_EVENTS = {
    "agent_token",
    "tool_started",
    "tool_finished",
}


def truncate_text(value: Any, limit: int = 800) -> str:
    if value is None:
        return ""
    text = value if isinstance(value, str) else str(value)
    text = " ".join(text.split())
    if len(text) <= limit:
        return text
    return text[: limit - 3] + "..."


def render_tool_value(value: Any, limit: int = 800) -> str:
    """把工具入参/返回值转成适合终端展示的紧凑文本。"""

    if hasattr(value, "content"):
        value = getattr(value, "content")
    if isinstance(value, (dict, list)):
        try:
            value = json.dumps(value, ensure_ascii=False)
        except TypeError:
            pass
    return truncate_text(value, limit)


def tool_name(serialized: Any = None, kwargs: dict[str, Any] | None = None) -> str:
    kwargs = kwargs or {}
    if kwargs.get("name"):
        return str(kwargs["name"])
    if isinstance(serialized, dict) and serialized.get("name"):
        return str(serialized["name"])
    if isinstance(serialized, str):
        return serialized
    return "tool"


class AgentStreamCallback(BaseCallbackHandler):
    """把单次 Agent 调用中的 token/工具事件转发给 DAG 事件回调。"""

    def __init__(self, emit: StreamEmit):
        super().__init__()
        self._emit = emit

    def on_llm_new_token(self, token: str, **_kwargs: Any) -> None:
        if token:
            self._emit("agent_token", {"token": token})

    def on_tool_start(
        self,
        serialized: dict[str, Any] | None = None,
        input_str: str = "",
        **kwargs: Any,
    ) -> None:
        self._emit(
            "tool_started",
            {
                "tool": tool_name(serialized, kwargs),
                "input_preview": render_tool_value(input_str, 500),
            },
        )

    def on_tool_end(self, output: Any, **kwargs: Any) -> None:
        self._emit(
            "tool_finished",
            {
                "tool": tool_name(None, kwargs),
                "output_preview": render_tool_value(output, 800),
            },
        )
