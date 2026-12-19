"""安全的 DAG 条件表达式求值器。

只允许属性访问、下标、常量、布尔运算和比较运算；不允许函数调用、导入或任意表达式执行。
表达式上下文由 WorkflowState 中的只读视图构成，例如：

    outputs.optimize.status == "success"
    iterations.tune < 3 and "'REGRESSED' in outputs.tune.output"
    artifacts.approval.approved == true
"""

from __future__ import annotations

import ast
import operator
from collections.abc import Mapping
from typing import Any

_ALLOWED_NODES = (
    ast.Expression,
    ast.BoolOp,
    ast.UnaryOp,
    ast.Compare,
    ast.Constant,
    ast.Name,
    ast.Attribute,
    ast.Subscript,
    ast.Load,
    ast.And,
    ast.Or,
    ast.Not,
    ast.Eq,
    ast.NotEq,
    ast.Lt,
    ast.LtE,
    ast.Gt,
    ast.GtE,
    ast.In,
    ast.NotIn,
)

_BINARY_OPS = {
    ast.And: all,
    ast.Or: any,
}

_COMPARE_OPS = {
    ast.Eq: operator.eq,
    ast.NotEq: operator.ne,
    ast.Lt: operator.lt,
    ast.LtE: operator.le,
    ast.Gt: operator.gt,
    ast.GtE: operator.ge,
    ast.In: lambda left, right: left in right,
    ast.NotIn: lambda left, right: left not in right,
}


class ConditionEvaluationError(RuntimeError):
    """条件表达式语法或运行时求值错误。"""


class AttrDict(dict):
    """让 dict 同时支持 attr 访问；缺失属性返回 None，便于编写宽松路由表达式。"""

    def __getattr__(self, name: str) -> Any:
        try:
            value = self[name]
        except KeyError:
            return None
        return wrap_value(value)


def wrap_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return AttrDict({str(k): wrap_value(v) for k, v in value.items()})
    if isinstance(value, list | tuple):
        return [wrap_value(v) for v in value]
    return value


def validate_expression(expression: str) -> None:
    """在 YAML 加载阶段校验表达式语法和 AST 白名单。"""

    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError as exc:
        raise ValueError(f"非法条件表达式 {expression!r}: {exc.msg}") from exc

    for node in ast.walk(tree):
        if not isinstance(node, _ALLOWED_NODES):
            raise ValueError(
                f"条件表达式包含不允许的语法 {type(node).__name__}: {expression!r}"
            )


def evaluate_expression(expression: str, context: Mapping[str, Any]) -> Any:
    validate_expression(expression)
    tree = ast.parse(expression, mode="eval")
    try:
        return _eval(tree.body, wrap_value(dict(context)))
    except ConditionEvaluationError:
        raise
    except Exception as exc:  # noqa: BLE001 - 路由错误需要包装成业务异常
        raise ConditionEvaluationError(
            f"条件表达式求值失败: {expression!r}: {exc}"
        ) from exc


def _eval(node: ast.AST, context: AttrDict) -> Any:
    if isinstance(node, ast.Constant):
        return node.value

    if isinstance(node, ast.Name):
        # 兼容 YAML/JSON 风格字面量；标准 Python 的 True/False/None 由 Constant 处理。
        if node.id == "true":
            return True
        if node.id == "false":
            return False
        if node.id in {"null", "None"}:
            return None
        return context.get(node.id)

    if isinstance(node, ast.Attribute):
        value = _eval(node.value, context)
        if value is None:
            return None
        if isinstance(value, Mapping):
            return wrap_value(value).get(node.attr)
        return getattr(value, node.attr, None)

    if isinstance(node, ast.Subscript):
        value = _eval(node.value, context)
        key = _eval(node.slice, context)
        if value is None:
            return None
        try:
            return value[key]
        except (KeyError, IndexError, TypeError):
            return None

    if isinstance(node, ast.BoolOp):
        values = [_eval(v, context) for v in node.values]
        reducer = _BINARY_OPS.get(type(node.op))
        if reducer is None:
            raise ConditionEvaluationError(f"不支持的布尔运算符: {type(node.op).__name__}")
        return reducer(values)

    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        return not _eval(node.operand, context)

    if isinstance(node, ast.Compare):
        left = _eval(node.left, context)
        for op_node, comparator_node in zip(node.ops, node.comparators, strict=True):
            right = _eval(comparator_node, context)
            op = _COMPARE_OPS.get(type(op_node))
            if op is None:
                raise ConditionEvaluationError(
                    f"不支持的比较运算符: {type(op_node).__name__}"
                )
            if not op(left, right):
                return False
            left = right
        return True

    raise ConditionEvaluationError(f"不支持的表达式节点: {type(node).__name__}")
