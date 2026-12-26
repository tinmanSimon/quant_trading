"""Authoring API for trusted local alpha and strategy files."""

from copy import deepcopy
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
from inspect import isasyncgenfunction, iscoroutinefunction, isgeneratorfunction, signature

from ..factors import FactorRegistry
from ..factors.models import json_config
from ..strategies.base import positive_integer
from ..strategies.unified import UnifiedStrategy, _DURATIONS, _check_clock, _factor, _name
from .expressions import compile_condition


_ACTION_ROLES = {"buy": "entry", "sell": "exit", "short": "short_entry", "cover": "short_exit"}


def _unique(items, what):
    if not isinstance(items, (tuple, list)):
        raise ValueError(f"{what} must be a list of IDs.")
    keys = [_name(x, what) for x in items]
    if len(set(keys)) != len(keys):
        raise ValueError(f"Duplicate {what}.")
    return keys


def _callback(fn, argument="context", *, inputs=False):
    if not callable(fn) or iscoroutinefunction(fn):
        raise ValueError("Provide a synchronous Python function.")
    try:
        args = (object(), object()) if inputs else (object(),)
        signature(fn).bind(*args)
    except TypeError as exc:
        if inputs:
            raise ValueError(f"{fn.__name__} must accept bars and a mapping of alpha inputs.") from exc
        raise ValueError(f"{fn.__name__} must accept a single {argument} argument.") from exc
    return fn


class AlphaLibrary:
    """Define reusable calculations. No market data is needed at import time."""

    def __init__(self):
        self.registry = FactorRegistry()
        self.definitions = {}

    def add(self, id, calculation, timeframe, lookback=None, *, version="1", description="", config=None):
        if id in self.definitions:
            raise ValueError(f"Duplicate alpha ID {id!r}.")
        item = dict(id=id, name=calculation, timeframe=timeframe, version=version,
                    config={} if config is None else config)
        if lookback is not None:
            item["lookback"] = lookback
        factor, _ = _factor(item, timeframe, self.registry)
        if id == "ticker":
            raise ValueError("Alpha ID 'ticker' is reserved for the universe table.")
        self.definitions[id] = dict(factor, description=str(description))
        return id

    def custom(self, id, timeframe, lookback, *, description="", version="1", vectorized=False,
               depends_on=()):
        """Return one number or None for exactly lookback completed rows.

        The optional second argument contains the same window of each declared
        input. The engine can batch pure expressions without changing the window.
        """
        if type(vectorized) is not bool:
            raise ValueError("Omit vectorized for a window or use @alphas.series for full history.")
        if vectorized:
            raise ValueError(
                f"Alpha {id!r}: vectorized=True used full history. To keep that calculation, "
                f"use @alphas.series({id!r}, {timeframe!r}, warmup={lookback!r}, ...) with the same "
                "function. For a strict window, omit vectorized and return one scalar."
            )
        return self._register(id, timeframe, lookback, description, version, depends_on, series=False)

    def series(self, id, timeframe, *, warmup, description="", version="1", depends_on=()):
        """Advanced API. Return one numeric Polars Series per uninterrupted stretch.

        Warmup is the minimum number of ready rows for the first usable result.
        The whole stretch is visible. Each output must ignore all future rows.
        """
        return self._register(id, timeframe, warmup, description, version, depends_on, series=True)

    def _register(self, id, timeframe, rows, description, version, depends_on, *, series):
        positive_integer(rows, "warmup" if series else "lookback")
        dependencies = _unique(depends_on, "alpha dependency")

        def decorate(fn):
            _callback(fn, "bars", inputs=bool(dependencies))
            if id in self.definitions:
                raise ValueError(f"Duplicate alpha ID {id!r}.")
            kind = f"custom.{id}"
            if series:
                self.registry.register(kind, version, lambda spec: _VectorCalculation(fn))
            else:
                self.registry.register_window(kind, version, fn)
            self.add(id, kind, timeframe, rows, version=version, description=description)
            if dependencies:
                self.definitions[id]["depends_on"] = dependencies
            return fn
        return decorate


@dataclass(frozen=True)
class _VectorCalculation:
    function: object

    def calculate(self, frame, *, inputs=None):
        return self.function(frame, inputs) if inputs else self.function(frame)


@dataclass(frozen=True)
class _EntryPolicy:
    id: str
    alphas: tuple[str, ...]
    implementation: object
    parameters: dict


def _rule_id(rule):
    if callable(rule):
        return getattr(rule, "_strategy_rule_id", rule.__name__)
    return rule


def _prerequisites(requires):
    if not isinstance(requires, (tuple, list)):
        raise ValueError("requires must be a list of filter functions or IDs.")
    return _unique([_rule_id(r) for r in requires], "prerequisite")


class _RuleBuilder:
    """Collect expressions and callbacks before binding a particular alpha library."""

    _allow_mixed = False

    def _rule(self, role, *, alphas=(), requires=(), timeframe=None, history=1, match="all",
              vectorized=False, id=None):
        def decorate(fn):
            if not self._allow_mixed and len(self.functions) != len(self._rules):
                raise ValueError("Use structured expressions or Python callbacks within one strategy.")
            _callback(fn)
            name = _name(fn.__name__ if id is None else id, "Rule ID")
            if any(rule["name"] == name for rule in self._rules):
                raise ValueError(f"Duplicate rule ID {name!r} in {self.id}.")
            if type(vectorized) is not bool:
                raise ValueError("vectorized must be True or False.")
            if vectorized and role != "filter":
                raise ValueError("Only universe filters support vectorized rules.")
            inputs = _unique(alphas, "alpha reference")
            if isinstance(history, dict):
                if set(history) - set(inputs):
                    raise ValueError(f"{name}: history references an undeclared alpha.")
                counts = {key: positive_integer(history.get(key, 1), "history") for key in inputs}
            else:
                counts = dict.fromkeys(inputs, positive_integer(history, "history"))
            row = dict(name=name, role=role, timeframe=timeframe or self.execution_timeframe,
                       depends_on=_prerequisites(requires), match=match,
                       condition=dict(op="python", alphas=inputs, history=counts, vectorized=vectorized))
            self._rules.append(row)
            self.functions[name] = fn
            fn._strategy_rule_id = name
            return fn
        return decorate

    def _expression(self, role, conditions, *, id=None, timeframe=None, requires=()):
        if not self._allow_mixed and self.functions:
            raise ValueError("Use structured expressions or Python callbacks within one strategy.")
        name = _name(id if id is not None else f"{role}_{1 + len(self._rules)}", "Rule ID")
        if any(r["name"] == name for r in self._rules):
            raise ValueError(f"Duplicate rule ID {name!r} in {self.id}.")
        condition, inputs = compile_condition(conditions)
        if role != "filter" and condition["op"] != "expression":
            raise ValueError("Use a ranking as a filter before an action.")
        self._rules.append(dict(name=name, role=role, timeframe=timeframe,
                                depends_on=_prerequisites(requires), match="all",
                                condition=dict(condition, alphas=inputs)))
        return name

    def _resolved_rules(self, definitions):
        rules = deepcopy(self.rules)
        for rule in rules:
            if rule["condition"]["op"] == "python":
                continue
            aliases = rule["condition"].pop("alphas")
            if rule["timeframe"] is None:
                rule["timeframe"] = (min((definitions[a]["timeframe"] for a in aliases), key=_DURATIONS.get)
                                     if rule["role"] == "filter" else self.execution_timeframe)
        return rules


class Strategy(_RuleBuilder):
    """Collect market expressions or named callbacks without loading data."""

    def __init__(self, id, name=None, execution_timeframe=None, *, timeframe=None, mode="signals", version="1",
                 weights=None, selection=None, portfolio=None, **options):
        if timeframe is not None:
            if execution_timeframe is not None:
                raise ValueError("Provide either timeframe or execution_timeframe.")
            execution_timeframe = timeframe
        if name is None:
            name = id
        self.id, self.name = _name(id, "Strategy ID"), _name(name, "Strategy name")
        self.version = _name(version, "Version")
        _check_clock(execution_timeframe, execution_timeframe)
        self.execution_timeframe = execution_timeframe
        self.mode = mode
        self._rules = []
        self._required_filters = {}
        self._entry_policy = None
        self.functions = {}
        self.screen_id = self.screen_file = None
        self.screen_exit_on_failure = False
        self.options = dict(options, mode=mode, selection=selection, weights=weights, portfolio=portfolio)

    def use_screen(self, screen_id, *, screen_file=None, exit_on_failure=False):
        """Require this screen for entries or portfolio selection, returning its filter ID.

        Supply the screen file here or in load_files(), or pass the corresponding
        resolved plan to Catalog.resolve(). Daily screen exits are opt-in.
        """
        if self.screen_id is not None:
            raise ValueError("A strategy can bind one screen. Combine filters in the screen definition.")
        if type(exit_on_failure) is not bool:
            raise ValueError("exit_on_failure must be True or False.")
        self.screen_id = _name(screen_id, "Screen ID")
        self.screen_file = None if screen_file is None else _name(str(screen_file), "Screen file")
        self.screen_exit_on_failure = exit_on_failure
        return f"screen:{self.screen_id}"

    @property
    def rules(self):
        """Resolve shared filters independently of callback declaration order."""
        if not self._required_filters:
            return self._rules
        return [self._with_required_filters(rule) for rule in self._rules]

    def _with_required_filters(self, rule):
        required = self._required_filters.get(rule["role"])
        if not required:
            return rule
        extra = [name for name in rule["depends_on"] if name not in required]
        result = dict(rule, depends_on=required + extra)
        if rule["match"] == "any":
            # Only the extra prerequisites are alternatives.
            if len(extra) < 2:
                result["match"] = "all"
            else:
                result["condition"] = dict(rule["condition"], mandatory=required.copy())
        return result

    def filter(self, *conditions, required_for=None, **kwargs):
        """Structured filters gate all entries by default. Decorators opt in explicitly."""
        if required_for is None:
            required_for = ("buy", "short") if conditions else ()
        if isinstance(required_for, str):
            required_for = [required_for]
        actions = _unique(required_for, "required_for action")
        if set(actions) - _ACTION_ROLES.keys():
            raise ValueError("required_for must name buy, sell, short or cover.")
        if conditions:
            name = self._expression("filter", conditions, **kwargs)
            for action in actions:
                self._required_filters.setdefault(_ACTION_ROLES[action], []).append(name)
            return name
        register = self._rule("filter", **kwargs)

        def decorate(fn):
            register(fn)
            for action in actions:
                self._required_filters.setdefault(_ACTION_ROLES[action], []).append(_rule_id(fn))
            return fn
        return decorate

    def buy_when(self, *conditions, **kwargs):
        return self._expression("entry", conditions, **kwargs)

    def sell_when(self, *conditions, **kwargs):
        return self._expression("exit", conditions, **kwargs)

    def short_when(self, *conditions, **kwargs):
        return self._expression("short_entry", conditions, **kwargs)

    def cover_when(self, *conditions, **kwargs):
        return self._expression("short_exit", conditions, **kwargs)

    def buy(self, **kwargs):
        return self._rule(_ACTION_ROLES["buy"], **kwargs)

    def sell(self, **kwargs):
        return self._rule(_ACTION_ROLES["sell"], **kwargs)

    def short(self, **kwargs):
        return self._rule(_ACTION_ROLES["short"], **kwargs)

    def cover(self, **kwargs):
        return self._rule(_ACTION_ROLES["cover"], **kwargs)

    def position_management(self, **options):
        self.options.update(options)

    def _require_signal_strategy(self):
        if self.mode != "signals" or isinstance(self, _Bound):
            raise ValueError("An entry policy requires a signal strategy with built-in execution.")

    def _set_entry_policy(self, policy):
        if self._entry_policy is not None:
            raise ValueError(f"{self.id}: only one entry policy is allowed. "
                             "Choose prioritize_entries or portfolio_management.")
        self._entry_policy = policy

    def prioritize_entries(self, alpha, *, prefer="higher", top_n=None, max_fills=None):
        """Rank entries by a completed alpha. Limit the shortlist or successful fills separately."""
        from ..portfolio.entries import EntryRanking

        self._require_signal_strategy()
        ranking = EntryRanking(alpha=alpha, prefer=prefer, top_n=top_n, max_fills=max_fills)
        self._set_entry_policy(_EntryPolicy("rank_by_alpha", (alpha,), ranking, ranking.parameters))

    def portfolio_management(self, *, alphas=(), id=None, parameters=None):
        """Choose simultaneous entries with optional, saved scalar settings in ctx.parameters."""
        self._require_signal_strategy()
        inputs = tuple(_unique(alphas, "alpha reference"))
        settings = json_config({} if parameters is None else parameters)
        for key, value in settings.items():
            _name(key, "Entry policy parameter")
            if isinstance(value, (list, dict)):
                raise ValueError("Entry policy parameters must be JSON scalars.")

        def decorate(fn):
            _callback(fn)
            if isgeneratorfunction(fn) or isasyncgenfunction(fn):
                raise ValueError("A portfolio_management callback must return its selection and cannot yield.")
            name = _name(fn.__name__ if id is None else id, "Entry policy ID")
            self._set_entry_policy(_EntryPolicy(name, inputs, fn, settings))
            return fn
        return decorate

    def allocation(self, *, weights, selection=None, **settings):
        """Set portfolio scoring, optional final universe filter and policy settings."""
        self.options.update(weights=weights, selection=_rule_id(selection), portfolio=settings)

    def dependencies(self):
        names = {a for rule in self._rules for a in rule["condition"]["alphas"]}
        if self._entry_policy is not None:
            names.update(self._entry_policy.alphas)
        weights = self.options["weights"]
        if self.mode == "portfolio" and not weights:
            raise ValueError(f"{self.id}: portfolio strategies require explicit alpha weights.")
        for item in weights or ():
            names.add(item["factor"])
        policy = (self.options["portfolio"] or {}).get("portfolio", {})
        if policy.get("name") == "inverse_volatility":
            names.add(policy.get("config", {}).get("volatility_factor", "volatility"))
        return names

    def compile(self, definitions, registry, *, screen=None, exit_on_failure=False):
        factors = [{k: v for k, v in d.items() if k != "description"} for d in definitions.values()]
        options = dict(self.options)
        if self._entry_policy is not None:
            # Keep account policies separate so structured market signals remain shareable.
            options["entry_policy"] = self._entry_policy
        for key in ("selection", "exit_on_screen_failure"):
            if key in options:
                options[key] = _rule_id(options[key])
        options.update(factors=factors, factor_registry=registry, execution_timeframe=self.execution_timeframe)
        if screen is not None:
            from .universe import compose
            functions = dict(self.functions)
            rules = compose(screen, self._resolved_rules(definitions), functions, options, exit_on_failure)
            if functions:
                return Program(functions, rules=rules, **options)
            return StructuredProgram(rules=rules, **options)
        if self.functions or not self._rules:
            return Program(self.functions, rules=self.rules, **options)
        return StructuredProgram(rules=self._resolved_rules(definitions), **options)


class _FileRules:
    """Resolve derived alphas and history requirements for file-based rules."""

    def _prepare_factors(self, factors):
        graph = {f["id"]: f.get("depends_on", []) for f in factors}
        if not any(graph.values()):
            return super()._prepare_factors(factors)
        try:
            order = tuple(TopologicalSorter(graph).static_order())
        except CycleError as exc:
            raise ValueError(f"Alpha dependency cycle: {' -> '.join(exc.args[1])}.") from exc
        missing = set(order) - graph.keys()
        if missing:
            raise ValueError(f"Missing alpha dependencies: {sorted(missing)}.")
        definitions = super()._prepare_factors(
            [{k: v for k, v in f.items() if k != "depends_on"} for f in factors])
        for alias in order:
            inputs = graph[alias]
            if not inputs:
                continue
            tf = definitions[alias]["timeframe"]
            for source in inputs:
                if definitions[source]["timeframe"] != tf:
                    raise ValueError(f"Alpha {alias} and input {source} must use the same timeframe ({tf}).")
            definitions[alias]["depends_on"] = list(inputs)
            self.observations[alias] += max(self.observations[source] for source in inputs) - 1
            self.lookbacks[tf] = max(self.lookbacks[tf], self.observations[alias])
        # Dependencies precede consumers when constructing shared cache keys.
        return {alias: definitions[alias] for alias in order}

    def parse_condition(self, name, condition, factors):
        if condition["op"] not in ("expression", "python"):
            return super().parse_condition(name, condition, factors)
        inputs = condition.get("alphas", list(condition["history"]))
        for alias in inputs:
            tf = factors[alias]["timeframe"]
            required = self.observations[alias] + condition["history"][alias] - 1
            self.lookbacks[tf] = max(self.lookbacks[tf], required)
        return condition, inputs


class StructuredProgram(_FileRules, UnifiedStrategy):
    """Vectorized rules with the same alpha dependencies as file callbacks."""

    name = "structured_rules"
    action_evidence = True
    freeze_membership = True
    entry_policy = entry_policy_id = None
    entry_policy_alphas = ()

    def __init__(self, *, entry_policy=None, **kwargs):
        if entry_policy is not None and kwargs.get("mode", "signals") != "signals":
            raise ValueError("An entry policy requires a signal strategy with built-in execution.")
        super().__init__(**kwargs)
        if entry_policy is not None:
            missing = set(entry_policy.alphas) - self.factor_specs.keys()
            if missing:
                raise ValueError(f"Missing alpha IDs for entry policy {entry_policy.id!r}: {sorted(missing)}.")
            self.entry_policy = entry_policy.implementation
            self.entry_policy_id = entry_policy.id
            self.entry_policy_alphas = entry_policy.alphas
            self.entry_policy_parameters = entry_policy.parameters.copy()
        roles = {r["name"]: r["role"] for r in self.rules}
        for rule in self.rules:
            for dep in rule["depends_on"]:
                if roles[dep] != "filter":
                    raise ValueError(f"{rule['name']}: {dep} must be a filter.")

    @property
    def config(self):
        config = super().config
        if self.entry_policy is not None:
            from ..portfolio.entries import EntryRanking

            config["entry_policy"] = {"id": self.entry_policy_id, "alphas": list(self.entry_policy_alphas)}
            if isinstance(self.entry_policy, EntryRanking):
                config["entry_policy"]["kind"] = "rank_by_alpha"
            if self.entry_policy_parameters:
                config["entry_policy"]["parameters"] = self.entry_policy_parameters.copy()
        return config


class Program(StructuredProgram):
    """Execute arbitrary Python decisions on the live account clock."""

    name = "python_rules"

    def __init__(self, functions, **kwargs):
        self.functions = dict(functions)
        super().__init__(**kwargs)


def entry_policy_for(worker):
    """Only compiled file programs opt in. Other strategies may use this name privately."""
    return worker.entry_policy if isinstance(worker, StructuredProgram) else None


class _Bound(Strategy):
    """Expose a specialized execution hook in a strategy file."""

    def __init__(self, id, name, execution_timeframe, worker, *, alphas=(), version="1"):
        super().__init__(id, name, execution_timeframe, version=version)
        self.worker = worker
        self.ids = _unique(alphas, "alpha reference")

    def dependencies(self):
        return set(self.ids)

    def compile(self, definitions, registry):
        return self.worker(deepcopy(definitions)) if callable(self.worker) else self.worker


class StrategyLibrary:
    def __init__(self):
        self.definitions = {}

    def add(self, strategy):
        if not isinstance(strategy, Strategy):
            raise ValueError("Register a file Strategy definition.")
        if strategy.id in self.definitions:
            raise ValueError(f"Duplicate strategy ID {strategy.id!r}.")
        self.definitions[strategy.id] = strategy
        return strategy

    def create(self, *args, **kwargs):
        return self.add(Strategy(*args, **kwargs))

    def creator(self, setup):
        """Return a factory with the same arguments as create. Run setup before registration."""
        _callback(setup, "strategy")
        if isgeneratorfunction(setup) or isasyncgenfunction(setup):
            raise ValueError("Strategy setup must run immediately and cannot yield.")

        def create(id, name, execution_timeframe, **options):
            strategy = Strategy(id, name, execution_timeframe, **options)
            setup(strategy)
            return self.add(strategy)
        return create

    def bind(self, *args, **kwargs):
        return self.add(_Bound(*args, **kwargs))
