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

DOMAIN_AGENT_HINTS: dict[str, str] = {
    "cpp": "demo_cpp_migration",
    "sql": "demo_sql_migration",
    "java": "demo_java_migration",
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


def build_orchestration_hint(domains: list[str], agent_ids: list[str]) -> dict[str, Any]:
    if not agent_ids:
        return {
            "shape": "unknown",
            "message": "未扫描到已配置迁移 Agent 对应的语言或构建标记。",
        }

    if len(agent_ids) == 1:
        return {
            "shape": "single_node",
            "entrypoint": "migrate",
            "nodes": [{"id": "migrate", "agent_id": agent_ids[0]}],
            "edges": [],
        }

    branch_nodes = [f"migrate_{domain}" for domain in domains]
    return {
        "shape": "parallel_after_scan",
        "entrypoint": "scan",
        "parallel_agents": agent_ids,
        "branch_node_ids": branch_nodes,
        "join_node": "develop",
        "message": (
            "多个迁移域相互独立时，可在扫描节点后 fan-out 并行执行，"
            "再汇聚到开发或统一校验节点。最终是否全部执行，由主 Agent 结合用户需求决定。"
        ),
    }


def analyze_code_repository(
    project_path: str | os.PathLike[str] | None = None,
    *,
    available_agent_ids: set[str] | None = None,
) -> dict[str, Any]:
    """扫描代码仓并把检测到的迁移域映射为当前目录中的候选 Agent。"""

    profile = scan_repository(project_path)
    domains = profile.get("detected_domains", [])

    recommended_agent_ids: list[str] = []
    unavailable_agent_ids: list[str] = []
    for domain in domains:
        agent_id = DOMAIN_AGENT_HINTS.get(domain)
        if not agent_id:
            continue
        if available_agent_ids is not None and agent_id not in available_agent_ids:
            unavailable_agent_ids.append(agent_id)
            continue
        recommended_agent_ids.append(agent_id)

    profile["recommended_agent_ids"] = recommended_agent_ids
    profile["unavailable_agent_ids"] = unavailable_agent_ids
    profile["orchestration_hint"] = build_orchestration_hint(
        domains,
        recommended_agent_ids,
    )
    return profile
