"""Market-only strategy expressions. Construction reads no observations."""

from dataclasses import dataclass
import math

from ..factors.models import finite_number, positive_integer
from ..strategies.unified import _name


def _no_truth_value(self):
    raise TypeError("Use parentheses and &, | or ~ to combine alpha conditions. "
                    "Python and/or/not and chained comparisons cannot describe a signal.")


@dataclass(frozen=True, slots=True, eq=False)
class _Condition:
    tree: dict

    __bool__ = _no_truth_value

    def __and__(self, other):
        return _Condition(dict(op="and", left=_tree(self), right=_tree(other)))

    def __or__(self, other):
        return _Condition(dict(op="or", left=_tree(self), right=_tree(other)))

    def __invert__(self):
        return _Condition(dict(op="not", operand=_tree(self)))


def _tree(condition):
    if not isinstance(condition, _Condition):
        raise TypeError("Provide a comparison of Alpha values, e.g. Alpha('momentum') > 0.")
    if condition.tree["op"] in ("top_n", "percentile"):
        raise ValueError("Use a ranking as a separate filter and connect it with requires.")
    return condition.tree


@dataclass(frozen=True, slots=True, eq=False)
class Alpha:
    """Reference a named calculation on its own completed-bar clock."""

    id: str
    offset: int = 0

    __bool__ = _no_truth_value

    def __post_init__(self):
        _name(self.id, "Alpha ID")
        if type(self.offset) is not int or self.offset < 0:
            raise ValueError("Alpha offset must be a nonnegative integer.")

    def lag(self, bars=1):
        return Alpha(self.id, self.offset + positive_integer(bars, "lag"))

    def _compare(self, op, other):
        node = dict(op=op, factor=self.id, offset=self.offset)
        if isinstance(other, Alpha):
            node.update(value=other.id, value_offset=other.offset)
        else:
            node["value"] = finite_number(other, "comparison value", minimum=-math.inf)
        return _Condition(node)

    def __gt__(self, other):
        return self._compare("gt", other)

    def __ge__(self, other):
        return self._compare("gte", other)

    def __lt__(self, other):
        return self._compare("lt", other)

    def __le__(self, other):
        return self._compare("lte", other)

    def __eq__(self, other):
        return self._compare("eq", other)

    def __ne__(self, other):
        return self._compare("ne", other)

    def cross_above(self, other):
        return self._compare("cross_above", other)

    def cross_below(self, other):
        return self._compare("cross_below", other)

    def _rank(self, op, value, prefer):
        if prefer not in ("higher", "lower") or self.offset:
            raise ValueError("Rank an unlagged alpha and choose prefer='higher' or 'lower'.")
        weight = dict(factor=self.id, direction=1 if prefer == "higher" else -1)
        return _Condition(dict(op=op, value=value, weights=[weight]))

    def top_n(self, n, *, prefer="higher"):
        return self._rank("top_n", positive_integer(n, "top_n"), prefer)

    def percentile(self, fraction, *, prefer="higher"):
        return self._rank("percentile", fraction, prefer)


def compile_condition(conditions):
    """Return a serializable tree and infer the required history per input."""
    if not conditions or not isinstance(conditions[0], _Condition):
        raise TypeError("Provide an Alpha comparison or ranking.")
    expression, *rest = conditions
    for other in rest:
        expression = expression & other
    tree = expression.tree
    if tree["op"] in ("top_n", "percentile"):
        return tree, [tree["weights"][0]["factor"]]
    history = {}

    def visit(node):
        op = node["op"]
        if op in ("and", "or"):
            visit(node["left"])
            visit(node["right"])
        elif op == "not":
            visit(node["operand"])
        else:
            length = 2 if op in ("cross_above", "cross_below") else 1
            for name, lag in (("factor", "offset"), ("value", "value_offset")):
                alias = node[name]
                if isinstance(alias, str):
                    history[alias] = max(history.get(alias, 0), node[lag] + length)

    visit(tree)
    return dict(op="expression", tree=tree, history=history), list(history)
