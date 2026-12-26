"""Account-local state for Python strategies compiled directly without source files."""

from copy import copy
from functools import cached_property, partial
from io import BytesIO

import cloudpickle

from ..errors import ResearchError


class _CallbackPickler(cloudpickle.CloudPickler):
    """Copy callbacks and their module-local helpers without global pickle registrations."""

    def __init__(self, stream, callbacks):
        super().__init__(stream)
        self.namespaces = set()
        self.cells = {}
        for callback in callbacks:
            if isinstance(callback, partial):
                callback = callback.func
            if hasattr(callback, "__globals__"):
                self.namespaces.add(id(callback.__globals__))

    def _function_reduce(self, fn):
        # Ordinary cloudpickle restores importable functions by name, sharing
        # their original module globals and mutable defaults in the same process.
        if id(fn.__globals__) in self.namespaces:
            return self._dynamic_function_reduce(fn)
        return super()._function_reduce(fn)

    def _function_getnewargs(self, fn):
        # Cloudpickle creates new empty cells for each function, then fills
        # them with the captured values. Preserve aliases for nonlocal writes.
        code, namespace, name, defaults, cells = super()._function_getnewargs(fn)
        if cells:
            cells = tuple(self.cells.setdefault(id(old), new)
                          for old, new in zip(fn.__closure__, cells, strict=True))
        return code, namespace, name, defaults, cells


class _Callbacks:
    """Keep the original payload intact through checkpoint hashing and process transport."""

    def __init__(self, payload):
        self.payload = payload

    @cached_property
    def functions(self):
        return cloudpickle.loads(self.payload)

    def invoke(self, name, ctx):
        return self.functions[name](ctx)


def isolate_callbacks(worker):
    """Copy one account's callbacks together so they retain shared values within the account."""
    rules = getattr(worker, "functions", {})
    functions = {None: worker.entry_policy, **rules}
    payload = BytesIO()
    try:
        _CallbackPickler(payload, functions.values()).dump(functions)
    except Exception as exc:
        raise ResearchError(
            f"Cannot isolate entry policy {worker.entry_policy_id!r}. "
            f"Use serializable callback state or load a file strategy. {exc}"
        ) from exc
    callbacks = _Callbacks(payload.getvalue())
    isolated = copy(worker)
    isolated.entry_policy = partial(callbacks.invoke, None)
    if hasattr(worker, "functions"):
        isolated.functions = {name: partial(callbacks.invoke, name) for name in rules}
    return isolated
