"""业务 Agent 可复用工具。

敏感文件读取通过 LangGraph interrupt 暂停当前图；用户批准后，
Command(resume={"approved": true}) 会作为 interrupt() 的返回值恢复工具执行。
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from langchain_core.tools import tool
from langgraph.types import interrupt

SENSITIVE_PARTS = {"secrets", "credentials", ".ssh"}
SENSITIVE_SUFFIXES = {".pem", ".key", ".p12", ".pfx"}
SENSITIVE_FILE_NAMES = {".env", "id_rsa", "id_ed25519"}


def workspace_root() -> Path:
    return Path(os.getenv("WORKSPACE_ROOT", "./demo_workspace")).resolve()


def is_sensitive_path(path: str | Path) -> bool:
    normalized = str(path).replace("\\", "/").lower()
    p = Path(normalized)
    return (
        any(part in SENSITIVE_PARTS for part in p.parts)
        or p.suffix.lower() in SENSITIVE_SUFFIXES
        or p.name in SENSITIVE_FILE_NAMES
    )


def resolve_workspace_path(relative_path: str) -> Path:
    root = workspace_root()
    root.mkdir(parents=True, exist_ok=True)
    target = (root / relative_path).resolve()
    if not target.is_relative_to(root):
        raise ValueError(f"路径越界，只允许访问 WORKSPACE_ROOT: {relative_path}")
    return target


def approval_decision(payload: dict[str, Any]) -> dict[str, Any]:
    """统一构造审批中断负载；CLI/前端可按 type 渲染审批卡片。"""

    decision = interrupt(payload)
    if isinstance(decision, bool):
        return {"approved": decision, "comment": ""}
    if isinstance(decision, dict):
        return {
            "approved": bool(decision.get("approved", False)),
            "comment": str(decision.get("comment", "")),
        }
    return {"approved": False, "comment": f"无法识别的审批结果: {decision!r}"}


@tool
def list_source_files(directory: str = ".") -> str:
    """列出工作区内的源码和配置文件。directory 是相对于工作区根目录的路径。"""

    target = resolve_workspace_path(directory)
    if not target.exists():
        return f"目录不存在: {directory}"

    lines: list[str] = []
    for path in sorted(target.rglob("*")):
        if path.is_file() and ".git" not in path.parts:
            lines.append(str(path.relative_to(workspace_root())))
    return "\n".join(lines) if lines else "(空目录)"


@tool
def read_source_file(path: str) -> str:
    """读取文本源码文件；命中敏感路径时必须等待人工批准。"""

    target = resolve_workspace_path(path)
    if not target.exists() or not target.is_file():
        return f"文件不存在: {path}"

    if is_sensitive_path(path):
        decision = approval_decision(
            {
                "type": "sensitive_file_read_approval",
                "path": path,
                "absolute_path": str(target),
                "reason": "该文件位于密钥/凭证/敏感配置路径，Agent 读取前需要人工授权。",
                "actions": ["approve", "deny"],
            }
        )
        if not decision["approved"]:
            raise PermissionError(
                f"用户拒绝读取敏感文件 {path}: {decision.get('comment', '')}"
            )

    return target.read_text(encoding="utf-8", errors="replace")


@tool
def run_migration_check(module: str) -> str:
    """执行源码迁移静态检查（Demo 中返回模拟结果，不执行真实迁移命令）。"""

    return (
        f"[migration-check] module={module}\n"
        "status=PASS_WITH_WARNINGS\n"
        "findings:\n"
        "- deprecated_api_count=3\n"
        "- incompatible_dependency_count=1\n"
        "- suggested_action=replace deprecated imports before optimization"
    )


@tool
def run_performance_benchmark(module: str, iterations: int = 100) -> str:
    """运行性能基准测试（Demo 中返回模拟指标）。"""

    return (
        f"[benchmark] module={module} iterations={iterations}\n"
        "p50_latency_ms=12.4\n"
        "p95_latency_ms=31.8\n"
        "throughput_rps=842.0\n"
        "allocation_rate_mb_s=186.5\n"
        "REGRESSION_CHECK=compare_with_baseline_required"
    )


TOOL_REGISTRY = {
    "list_source_files": list_source_files,
    "read_source_file": read_source_file,
    "run_migration_check": run_migration_check,
    "run_performance_benchmark": run_performance_benchmark,
}


def build_tools(names: list[str]):
    tools = []
    for name in names:
        if name not in TOOL_REGISTRY:
            raise KeyError(
                f"未注册工具 {name!r}，可用工具: {sorted(TOOL_REGISTRY)}"
            )
        tools.append(TOOL_REGISTRY[name])
    return tools
