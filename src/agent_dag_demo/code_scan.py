"""代码仓结构扫描与业务 Agent 定位。

当前版本只做确定性的仓库画像：
- 扫描文件后缀、语言计数、构建文件和顶层目录；
- 识别 C/C++、SQL、Java 等迁移域；
- 将迁移域映射到候选业务 Agent。

不读取源码正文，也不承担复杂自然语言意图识别。后续如果 Agent/Skill 数量增大，
可以在本模块输出的仓库画像之上增加 RAG 或语义匹配层。
"""

from __future__ import annotations

import os
from collections import Counter
from pathlib import Path
from typing import Any

LANGUAGE_BY_EXTENSION: dict[str, str] = {
    ".c": "c",
    ".h": "c_cpp",
    ".cc": "cpp",
    ".cpp": "cpp",
    ".cxx": "cpp",
    ".hpp": "cpp",
    ".hh": "cpp",
    ".hxx": "cpp",
    ".sql": "sql",
    ".ddl": "sql",
    ".dml": "sql",
    ".pks": "sql",
    ".pkb": "sql",
    ".pls": "sql",
    ".java": "java",
    ".kt": "kotlin",
    ".kts": "kotlin",
    ".py": "python",
    ".go": "go",
    ".rs": "rust",
    ".js": "javascript",
    ".ts": "typescript",
}

DOMAIN_BY_LANGUAGE: dict[str, str] = {
    "c": "cpp",
    "cpp": "cpp",
    "c_cpp": "cpp",
    "sql": "sql",
    "java": "java",
    "kotlin": "java",
}

MARKER_DOMAIN: dict[str, str] = {
    "cmakelists.txt": "cpp",
    "makefile": "cpp",
    "conanfile.txt": "cpp",
    "conanfile.py": "cpp",
    "pom.xml": "java",
    "build.gradle": "java",
    "build.gradle.kts": "java",
    "settings.gradle": "java",
    "settings.gradle.kts": "java",
}

DOMAIN_MIGRATION_AGENTS: dict[str, str] = {
    "cpp": "demo_cpp_migration",
    "sql": "demo_sql_migration",
    "java": "demo_java_migration",
}

# 迁移后的语言化处理阶段；未配置的语言只返回迁移节点。
DOMAIN_OPTIMIZATION_AGENTS: dict[str, str] = {
    "cpp": "demo_cpp_optimization",
}

DOMAIN_ORDER = ("cpp", "sql", "java", "python", "kotlin")

SKIP_DIRS = {
    ".git",
    ".hg",
    ".svn",
    ".venv",
    "venv",
    "node_modules",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    ".idea",
    ".vscode",
    "build",
    "dist",
    "target",
    ".gradle",
}

DEFAULT_MAX_FILES = 5000


def resolve_project_path(project_path: str | os.PathLike[str] | None = None) -> Path:
    raw = project_path or os.getenv("PROJECT_SCAN_ROOT") or "."
    return Path(raw).expanduser().resolve()


def _ordered_domains(domains: set[str] | list[str]) -> list[str]:
    unique = set(domains)
    ordered = [domain for domain in DOMAIN_ORDER if domain in unique]
    ordered.extend(sorted(domain for domain in unique if domain not in DOMAIN_ORDER))
    return ordered


def _marker_domain(filename_lower: str) -> str | None:
    for marker, domain in MARKER_DOMAIN.items():
        if marker.startswith("."):
            if filename_lower.endswith(marker):
                return domain
        elif filename_lower == marker:
            return domain
    return None


def scan_repository(
    project_path: str | os.PathLike[str] | None = None,
    *,
    max_files: int = DEFAULT_MAX_FILES,
) -> dict[str, Any]:
    """扫描目录，返回文件类型、语言、构建标记和迁移域证据。"""

    root = resolve_project_path(project_path)
    if not root.exists():
        return {
            "path": str(root),
            "exists": False,
            "error": "项目路径不存在",
            "scanned_files": 0,
            "truncated": False,
            "extension_counts": {},
            "language_counts": {},
            "markers": [],
            "domain_evidence": {},
            "detected_domains": [],
        }

    if not root.is_dir():
        return {
            "path": str(root),
            "exists": True,
            "is_directory": False,
            "error": "project_path 必须是项目目录，而不是文件",
            "scanned_files": 0,
            "truncated": False,
            "extension_counts": {},
            "language_counts": {},
            "markers": [],
            "domain_evidence": {},
            "detected_domains": [],
        }

    extension_counts: Counter[str] = Counter()
    language_counts: Counter[str] = Counter()
    domain_evidence: dict[str, dict[str, Any]] = {}
    markers: list[dict[str, str]] = []
    top_level_dirs: set[str] = set()
    scanned_files = 0
    truncated = False

    for current_dir, dirnames, filenames in os.walk(root):
        dirnames[:] = [name for name in dirnames if name not in SKIP_DIRS]
        current = Path(current_dir)

        try:
            relative_dir = current.relative_to(root)
            if relative_dir.parts:
                top_level_dirs.add(relative_dir.parts[0])
        except ValueError:
            pass

        for filename in filenames:
            if scanned_files >= max_files:
                truncated = True
                break

            path = current / filename
            lower_name = filename.lower()
            suffix = path.suffix.lower()
            scanned_files += 1

            if suffix:
                extension_counts[suffix] += 1

            language = LANGUAGE_BY_EXTENSION.get(suffix)
            if language:
                language_counts[language] += 1
                domain = DOMAIN_BY_LANGUAGE.get(language)
                if domain:
                    evidence = domain_evidence.setdefault(
                        domain,
                        {"file_count": 0, "markers": []},
                    )
                    evidence["file_count"] += 1

            marker_domain = _marker_domain(lower_name)
            if marker_domain:
                relative_path = str(path.relative_to(root))
                markers.append({"path": relative_path, "domain": marker_domain})
                evidence = domain_evidence.setdefault(
                    marker_domain,
                    {"file_count": 0, "markers": []},
                )
                evidence["markers"].append(relative_path)

        if truncated:
            break

    return {
        "path": str(root),
        "exists": True,
        "is_directory": True,
        "scanned_files": scanned_files,
        "truncated": truncated,
        "max_files": max_files,
        "top_level_dirs": sorted(top_level_dirs),
        "extension_counts": dict(extension_counts.most_common()),
        "language_counts": dict(language_counts.most_common()),
        "markers": markers,
        "domain_evidence": domain_evidence,
        "detected_domains": _ordered_domains(domain_evidence.keys()),
    }


def _build_domain_pipeline(
    domain: str,
    available_agent_ids: set[str] | None,
    unavailable_agent_ids: list[str],
) -> list[dict[str, str]]:
    """构造单个语言域的标准处理链，例如 C++ 迁移 -> C++ 优化。"""

    migration_agent_id = DOMAIN_MIGRATION_AGENTS.get(domain)
    if not migration_agent_id:
        return []
    if (
        available_agent_ids is not None
        and migration_agent_id not in available_agent_ids
    ):
        unavailable_agent_ids.append(migration_agent_id)
        return []

    stages = [
        {
            "stage": "migrate",
            "node_id": f"migrate_{domain}",
            "agent_id": migration_agent_id,
        }
    ]

    optimization_agent_id = DOMAIN_OPTIMIZATION_AGENTS.get(domain)
    if optimization_agent_id:
        if (
            available_agent_ids is not None
            and optimization_agent_id not in available_agent_ids
        ):
            unavailable_agent_ids.append(optimization_agent_id)
        else:
            stages.append(
                {
                    "stage": "optimize",
                    "node_id": f"optimize_{domain}",
                    "agent_id": optimization_agent_id,
                }
            )

    return stages


def _pipeline_edges(stages: list[dict[str, str]]) -> list[dict[str, str]]:
    return [
        {"source": current["node_id"], "target": nxt["node_id"]}
        for current, nxt in zip(stages, stages[1:])
    ]


def build_orchestration_hint(
    domains: list[str],
    pipelines: dict[str, list[dict[str, str]]],
) -> dict[str, Any]:
    active_domains = [domain for domain in domains if pipelines.get(domain)]
    if not active_domains:
        return {
            "shape": "unknown",
            "message": "未扫描到已配置迁移 Agent 对应的语言或构建标记。",
        }

    branches = []
    for domain in active_domains:
        stages = pipelines[domain]
        branches.append(
            {
                "domain": domain,
                "entry_node_id": stages[0]["node_id"],
                "terminal_node_id": stages[-1]["node_id"],
                "nodes": stages,
                "edges": _pipeline_edges(stages),
            }
        )

    if len(branches) == 1:
        branch = branches[0]
        if len(branch["nodes"]) == 1:
            return {
                "shape": "single_node",
                "entrypoint": branch["entry_node_id"],
                "nodes": branch["nodes"],
                "edges": [],
            }

        return {
            "shape": "sequential_chain",
            "entrypoint": branch["entry_node_id"],
            "nodes": branch["nodes"],
            "edges": branch["edges"],
            "message": "该语言域存在迁移后的标准串行处理阶段。",
        }

    return {
        "shape": "parallel_domain_pipelines",
        "fanout_after": "scan_or_user_intent",
        "branches": branches,
        "entry_node_ids": [branch["entry_node_id"] for branch in branches],
        "terminal_node_ids": [branch["terminal_node_id"] for branch in branches],
        "message": (
            "多个语言域相互独立时可并行执行各自处理链；例如 C++ 分支为迁移后继续优化，"
            "而 SQL/Java 分支可只执行迁移。是否追加开发、测试或汇聚节点，由主 Agent 结合用户目标决定。"
        ),
    }


def analyze_code_repository(
    project_path: str | os.PathLike[str] | None = None,
    *,
    available_agent_ids: set[str] | None = None,
) -> dict[str, Any]:
    """扫描代码仓并把检测到的迁移域映射为候选 Agent 和语言化处理链。"""

    profile = scan_repository(project_path)
    domains = profile.get("detected_domains", [])

    unavailable_agent_ids: list[str] = []
    pipelines: dict[str, list[dict[str, str]]] = {}
    recommended_agent_ids: list[str] = []

    for domain in domains:
        stages = _build_domain_pipeline(
            domain,
            available_agent_ids,
            unavailable_agent_ids,
        )
        if not stages:
            continue
        pipelines[domain] = stages
        # 入口 Agent 通常是迁移 Agent，保留该字段以兼容“先定位迁移 Agent”的用法。
        recommended_agent_ids.append(stages[0]["agent_id"])

    pipeline_agent_ids = [
        stage["agent_id"]
        for domain in domains
        for stage in pipelines.get(domain, [])
    ]

    profile["recommended_agent_ids"] = recommended_agent_ids
    profile["pipeline_agent_ids"] = pipeline_agent_ids
    profile["domain_pipelines"] = pipelines
    profile["unavailable_agent_ids"] = sorted(set(unavailable_agent_ids))
    profile["orchestration_hint"] = build_orchestration_hint(domains, pipelines)
    return profile
