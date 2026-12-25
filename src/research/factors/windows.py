"""Batch a small, pure subset of window callbacks without calling them on future bars.

Recognize expressions once when registering the function. Unknown syntax,
unavailable source, or unsupported data always use the ordinary slice loop.
Never probe a user's callback with synthetic bars or run its side effects twice.
"""

import ast
import inspect
import operator
from functools import lru_cache
from textwrap import dedent
from tokenize import TokenError
from types import CodeType

import numpy as np
import polars as pl


_ARITHMETIC = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul, ast.Div: operator.truediv}
_REDUCTIONS = {"mean", "max", "min", "sum", "std", "var", "median"}
# Bound the temporary array even for long intraday histories and wide windows.
_BATCH_VALUES = 256 * 1024


class _Unsupported(Exception):
    pass


def _column(node, args):
    match node:
        case ast.Subscript(ast.Name(source), ast.Constant(str(key))) if source in args:
            return ("column", args.index(source), key)
    raise _Unsupported


def _expression(node, args, columns):
    """Lower only column operations, scalar indexing, reductions and arithmetic."""
    def parse(child):
        return _expression(child, args, columns)

    match node:
        case ast.Name(name) if name in columns:
            return columns[name]
        case ast.Constant(value) if type(value) in (float, int) and abs(value) <= 2**53:
            return ("number", value)
        case ast.Subscript(value, ast.Constant(int(index))) if type(index) is int:
            return ("at", parse(value), index)
        case ast.Subscript(value, ast.UnaryOp(ast.USub(), ast.Constant(int(index)))) if type(index) is int:
            return ("at", parse(value), -index)
        case ast.BinOp(left, op, right) if type(op) in _ARITHMETIC:
            return ("math", _ARITHMETIC[type(op)], parse(left), parse(right))
        case ast.Call(ast.Attribute(value, name), [], []) if name in _REDUCTIONS:
            return ("reduce", parse(value), name)
        case _:
            return _column(node, args)


def window_plan(callback):
    """Return a data-only plan for an uncomplicated function, or None."""
    if (not inspect.isfunction(callback) or callback.__closure__ or callback.__defaults__
            or hasattr(callback, "__wrapped__")):
        return None
    return _plan_for_code(callback.__code__)


def batch_threshold(plan):
    """Minimum ready outputs worth batching, chosen once per pure expression.

    A reduction builds a sliding array. An indexed projection can return
    the existing column directly. Count complete windows, never warm-up
    rows or the full upstream history, when applying these thresholds.
    """
    if plan is None:
        return None
    match plan:
        case ("reduce", child, _):
            return 16 if child[0] == "column" else 9
        case ("math", _, left, right):
            return max(4, batch_threshold(left), batch_threshold(right))
        case _:
            return 1


@lru_cache(maxsize=256)
def _plan_for_code(code):
    # Independent accounts import fresh copies of the same source. Only cache
    # immutable code and expressions, never callbacks, module state or prices.
    args = code.co_varnames[:code.co_argcount]
    if len(args) not in (1, 2) or code.co_kwonlyargcount:
        return None
    try:
        tree = ast.parse(dedent(inspect.getsource(code)))
        if len(tree.body) != 1 or not isinstance(tree.body[0], ast.FunctionDef):
            return None
        fn = tree.body[0]
        # The file on disk (or linecache) can differ from an already loaded
        # function. Only optimize if recompilation matches the live body.
        fn.decorator_list = []
        module = compile(tree, code.co_filename, "exec", dont_inherit=True)
        bodies = [c for c in module.co_consts if isinstance(c, CodeType)]
        # Compare literal representations too. Python equality alone treats
        # 1.0 like 1 (an index) and -0.0 like 0.0.
        if (len(bodies) != 1 or repr(bodies[0].co_consts) != repr(code.co_consts)
                or any(getattr(bodies[0], k) != getattr(code, k)
                       for k in ("co_code", "co_names", "co_varnames"))):
            return None
        body = fn.body[1:] if ast.get_docstring(fn) is not None else fn.body
        if not body or not isinstance(body[-1], ast.Return):
            return None
        columns = {}
        for statement in body[:-1]:
            match statement:
                case ast.Assign([ast.Name(name)], value) if name not in args and name not in columns:
                    columns[name] = _column(value, args)
                case _:
                    return None
        plan = _expression(body[-1].value, args, columns)
        # An unused assignment might raise (for example a misspelled column).
        used = {n.id for n in ast.walk(body[-1]) if isinstance(n, ast.Name)}
        if columns.keys() - used:
            return None
        return plan if plan[0] in ("reduce", "at", "math") else None
    except (OSError, TypeError, SyntaxError, TokenError, ValueError, _Unsupported):
        return None


def _reduce(series, n, name):
    # Polars rolling accumulators can retain rounding errors from *expired*
    # prices. Reduce each window independently, matching Series.mean(), etc.
    # Array sums use a different reduction order for wide windows.
    if n > _BATCH_VALUES or (name == "sum" and n >= 128) or (n == 1 and name in ("std", "var")):
        raise _Unsupported
    windows = np.lib.stride_tricks.sliding_window_view(series.to_numpy(), n)
    result = np.empty(len(windows))
    batch = _BATCH_VALUES // n
    for start in range(0, len(windows), batch):
        block = pl.Series(windows[start:start + batch])
        result[start:start + batch] = getattr(block.arr, name)().to_numpy()
    if name == "sum":
        # Series.sum starts from +0.0, including for all-negative-zero windows.
        result[result == 0] = 0.0
    return result


def _evaluate(plan, n, sources):
    """Series are pointwise inputs, ndarrays are one scalar per complete window."""
    def evaluate(child):
        return _evaluate(child, n, sources)

    match plan:
        case ("column", source, key):
            column = sources[source][key]
            if column.dtype != pl.Float64 or column.null_count() or column.n_chunks() != 1:
                raise _Unsupported
            return column
        case ("number", value):
            return value
        case ("math", operation, left, right):
            a, b = evaluate(left), evaluate(right)
            if isinstance(a, pl.Series) or isinstance(b, pl.Series):
                if isinstance(a, np.ndarray) or isinstance(b, np.ndarray):
                    raise _Unsupported
            elif not isinstance(a, np.ndarray) and not isinstance(b, np.ndarray):
                raise _Unsupported
            return operation(a, b)
        case ("reduce" | "at" as action, child, value):
            column = evaluate(child)
            if not isinstance(column, pl.Series):
                raise _Unsupported
            if action == "at":
                if not -n <= value < n:
                    raise _Unsupported
                return column.slice(value % n, len(column) - n + 1).to_numpy()
            return _reduce(column, n, value)


def batch_windows(plan, frame, inputs, n, name):
    """A failed arithmetic precondition must retain Python's original errors."""
    sources = (frame, inputs or {})
    try:
        # A one-row projection already has one result per window. Keep the
        # original Polars buffers instead of slicing and converting twice.
        if n == 1 and plan[0] == "at" and plan[2] in (-1, 0):
            column = _evaluate(plan[1], n, sources)
            return column.alias(name) if isinstance(column, pl.Series) else None
        with np.errstate(divide="raise", invalid="raise", over="raise", under="ignore"):
            result = _evaluate(plan, n, sources)
        if not isinstance(result, np.ndarray):
            return None
        values = pl.Series(name, result)
        if n == 1:
            return values
        return pl.Series(name, [None] * (n - 1), dtype=pl.Float64).append(values)
    except (_Unsupported, ArithmeticError, KeyError, pl.exceptions.ColumnNotFoundError):
        return None
