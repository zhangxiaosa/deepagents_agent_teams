"""把 README.md 构建成单文件 README.html。

用法：
    python scripts/build_readme_html.py

依赖：
    pip install markdown Pygments
"""

from __future__ import annotations

import html
import re
from pathlib import Path

import markdown
from pygments.formatters import HtmlFormatter

ROOT = Path(__file__).resolve().parents[1]
README = ROOT / "README.md"
OUTPUT = ROOT / "README.html"

MERMAID_FENCE_PATTERN = re.compile(r"```mermaid\s*\n(.*?)```", re.DOTALL)

H1_PATTERN = re.compile(r"<h1[^>]*>.*?</h1>", re.DOTALL)


def extract_title(text: str) -> str:
    for line in text.splitlines():
        if line.startswith("# "):
            return line[2:].strip()
    return "DeepAgents Agent Teams"


def stash_mermaid(source: str) -> str:
    """在 Markdown 解析前把 mermaid 代码块替换成原始 HTML 块。"""

    def replace(match: re.Match[str]) -> str:
        diagram = html.escape(match.group(1).strip())
        return f'\n\n<div class="mermaid">\n{diagram}\n</div>\n\n'

    return MERMAID_FENCE_PATTERN.sub(replace, source)


def build() -> Path:
    source = README.read_text(encoding="utf-8")
    title = extract_title(source)
    source = stash_mermaid(source)

    md = markdown.Markdown(
        extensions=[
            "toc",
            "tables",
            "fenced_code",
            "codehilite",
            "sane_lists",
            "attr_list",
        ],
        extension_configs={
            "toc": {"toc_depth": "2-3", "anchorlink": False},
            "codehilite": {"guess_lang": False, "css_class": "codehilite"},
        },
    )
    body = md.convert(source)
    body = H1_PATTERN.sub("", body, count=1)

    pygments_css = HtmlFormatter(style="github-dark").get_style_defs(".codehilite")
    toc = md.toc or ""

    template = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>__TITLE__</title>
  <style>
    :root {
      --bg: #f6f8fb;
      --panel: #ffffff;
      --ink: #172033;
      --muted: #5d6b82;
      --brand: #2457d6;
      --brand-soft: #eaf0ff;
      --border: #dfe5ef;
      --code-bg: #0d1117;
      --shadow: 0 14px 40px rgba(23, 32, 51, 0.08);
    }

    * { box-sizing: border-box; }
    html { scroll-behavior: smooth; }
    body {
      margin: 0;
      background:
        radial-gradient(circle at 12% -10%, rgba(36, 87, 214, 0.12), transparent 34rem),
        var(--bg);
      color: var(--ink);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC",
        "Hiragino Sans GB", "Microsoft YaHei", "Noto Sans CJK SC", sans-serif;
      line-height: 1.72;
      font-size: 15.5px;
    }

    .topbar {
      position: sticky;
      top: 0;
      z-index: 10;
      background: rgba(255, 255, 255, 0.88);
      backdrop-filter: blur(14px);
      border-bottom: 1px solid var(--border);
    }
    .topbar-inner {
      max-width: 1240px;
      margin: 0 auto;
      padding: 14px 28px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 20px;
    }
    .brand {
      font-weight: 800;
      letter-spacing: -0.02em;
      white-space: nowrap;
    }
    .topnav {
      display: flex;
      gap: 18px;
      flex-wrap: wrap;
      font-size: 13.5px;
    }
    .topnav a {
      color: var(--muted);
      text-decoration: none;
    }
    .topnav a:hover { color: var(--brand); }

    .layout {
      max-width: 1240px;
      margin: 0 auto;
      padding: 34px 28px 80px;
      display: grid;
      grid-template-columns: 260px minmax(0, 1fr);
      gap: 28px;
      align-items: start;
    }

    .toc {
      position: sticky;
      top: 72px;
      max-height: calc(100vh - 96px);
      overflow: auto;
      padding: 18px;
      background: rgba(255,255,255,0.72);
      border: 1px solid var(--border);
      border-radius: 16px;
      font-size: 13.5px;
    }
    .toc > .toc-title {
      font-weight: 800;
      margin-bottom: 10px;
      color: var(--ink);
    }
    .toc ul {
      list-style: none;
      padding-left: 14px;
      margin: 6px 0;
    }
    .toc > ul { padding-left: 0; }
    .toc a {
      display: block;
      padding: 4px 0;
      color: var(--muted);
      text-decoration: none;
      border-left: 2px solid transparent;
    }
    .toc a:hover { color: var(--brand); border-left-color: var(--brand); }

    article.content {
      min-width: 0;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 22px;
      box-shadow: var(--shadow);
      padding: 46px 54px 54px;
    }

    .hero {
      margin: -10px 0 34px;
      padding: 30px 32px;
      border-radius: 18px;
      background: linear-gradient(135deg, #173b9c 0%, #2457d6 58%, #4f7cff 100%);
      color: #fff;
    }
    .hero h1 {
      margin: 0 0 10px;
      font-size: clamp(26px, 3vw, 38px);
      line-height: 1.2;
      letter-spacing: -0.03em;
      border: 0;
      padding: 0;
      color: #fff;
    }
    .hero p { margin: 0; color: rgba(255,255,255,0.84); max-width: 820px; }

    h1, h2, h3, h4 {
      color: #101828;
      line-height: 1.3;
      letter-spacing: -0.02em;
    }
    article.content h2 {
      margin: 42px 0 16px;
      padding-top: 24px;
      border-top: 1px solid var(--border);
      font-size: 25px;
    }
    article.content h2:first-of-type { border-top: 0; padding-top: 0; }
    article.content h3 { margin: 28px 0 10px; font-size: 19px; }
    article.content p { margin: 12px 0; }
    article.content a { color: var(--brand); text-decoration: none; }
    article.content a:hover { text-decoration: underline; }
    article.content strong { color: #101828; }

    blockquote {
      margin: 18px 0;
      padding: 12px 18px;
      border-left: 4px solid var(--brand);
      background: var(--brand-soft);
      border-radius: 0 12px 12px 0;
      color: #263755;
    }
    blockquote p { margin: 6px 0; }

    table {
      width: 100%;
      border-collapse: collapse;
      margin: 18px 0;
      display: block;
      overflow-x: auto;
    }
    th, td {
      border: 1px solid var(--border);
      padding: 10px 13px;
      text-align: left;
      vertical-align: top;
    }
    th { background: #f0f4fb; font-weight: 800; }
    tr:nth-child(even) td { background: #fafbfe; }

    code {
      font-family: "JetBrains Mono", "SFMono-Regular", Consolas, "Liberation Mono", monospace;
      font-size: 0.88em;
      background: #eef2f8;
      color: #b4236a;
      padding: 0.16em 0.42em;
      border-radius: 6px;
    }
    pre {
      position: relative;
      margin: 16px 0;
      padding: 18px 20px;
      border-radius: 14px;
      overflow-x: auto;
      background: var(--code-bg);
      border: 1px solid #1f2937;
    }
    pre code {
      background: transparent;
      color: #e6edf3;
      padding: 0;
      font-size: 13px;
      line-height: 1.65;
    }
    .codehilite {
      margin: 16px 0;
      border-radius: 14px;
      overflow: hidden;
    }
    .codehilite pre { margin: 0; border-radius: 0; }
    .copy-button {
      position: absolute;
      top: 10px;
      right: 10px;
      border: 1px solid rgba(255,255,255,0.16);
      background: rgba(255,255,255,0.10);
      color: #e6edf3;
      border-radius: 8px;
      padding: 4px 9px;
      font-size: 12px;
      cursor: pointer;
    }
    .copy-button:hover { background: rgba(255,255,255,0.20); }

    .mermaid {
      margin: 20px 0;
      padding: 22px;
      background: #fbfdff;
      border: 1px solid var(--border);
      border-radius: 16px;
      overflow-x: auto;
      text-align: center;
    }

    ul, ol { padding-left: 24px; }
    li { margin: 6px 0; }
    hr { border: 0; border-top: 1px solid var(--border); margin: 34px 0; }

    @media (max-width: 980px) {
      .layout { grid-template-columns: 1fr; }
      .toc { position: static; max-height: none; }
      article.content { padding: 30px 22px; }
      .topbar-inner { padding: 12px 18px; }
    }
  </style>
  <style>__PYGMENTS_CSS__</style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="brand">DeepAgents Agent Teams</div>
      <nav class="topnav">
        <a href="#" data-heading="总体架构">架构</a>
        <a href="#" data-heading="DAG Schema">DAG Schema</a>
        <a href="#" data-heading="流式问题">流式</a>
        <a href="#" data-heading="失败、重试">审批恢复</a>
        <a href="#" data-heading="本地运行">运行</a>
      </nav>
    </div>
  </header>

  <main class="layout">
    <aside class="toc">
      <div class="toc-title">目录</div>
      __TOC__
    </aside>
    <article class="content">
      <section class="hero">
        <h1>__TITLE__</h1>
        <p>YAML 驱动的 DeepAgents 业务 Agent 工厂、LangGraph DAG 编排、人工审批与断点恢复 Demo。</p>
      </section>
      __CONTENT__
    </article>
  </main>

  <script src="https://fastly.jsdelivr.net/npm/mermaid@11/dist/mermaid.min.js"></script>
  <script>
    document.querySelectorAll(".topnav a[data-heading]").forEach((link) => {
      const keyword = link.dataset.heading;
      const heading = Array.from(document.querySelectorAll("article.content h2"))
        .find((node) => node.textContent.includes(keyword));
      if (heading && heading.id) {
        link.href = "#" + heading.id;
      }
    });

    if (window.mermaid) {
      window.mermaid.initialize({
        startOnLoad: true,
        theme: "base",
        securityLevel: "strict",
        flowchart: { htmlLabels: true, curve: "basis", nodeSpacing: 42, rankSpacing: 52 },
        themeVariables: {
          fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", sans-serif',
          primaryColor: "#eaf0ff",
          primaryBorderColor: "#2457d6",
          primaryTextColor: "#172033",
          lineColor: "#52647d",
          secondaryColor: "#f0f4fb",
          tertiaryColor: "#ffffff"
        }
      });
    }

    document.querySelectorAll("article.content pre").forEach((pre) => {
      if (pre.closest(".mermaid")) return;
      const button = document.createElement("button");
      button.className = "copy-button";
      button.textContent = "复制";
      button.type = "button";
      button.addEventListener("click", async () => {
        const code = pre.querySelector("code");
        const text = code ? code.innerText : pre.innerText;
        try {
          await navigator.clipboard.writeText(text);
          button.textContent = "已复制";
          setTimeout(() => { button.textContent = "复制"; }, 1400);
        } catch (e) {
          button.textContent = "复制失败";
        }
      });
      pre.appendChild(button);
    });
  </script>
</body>
</html>
"""

    rendered = (
        template.replace("__TITLE__", html.escape(title))
        .replace("__PYGMENTS_CSS__", pygments_css)
        .replace("__TOC__", toc)
        .replace("__CONTENT__", body)
    )
    OUTPUT.write_text(rendered, encoding="utf-8")
    return OUTPUT


if __name__ == "__main__":
    output = build()
    print(f"generated: {output}")
