"""Two-file backtesting. Only explicitly selected, trusted local code is imported."""

from copy import deepcopy
from pathlib import Path

from ..strategies import BracketStrategy, PortfolioStrategy, UnifiedStrategy, strategy_spec
from ..strategies.base import Strategy as BaseStrategy
from .discovery import discover_files, import_pair, sources_changed
from .expressions import Alpha
from .library import AlphaLibrary, Strategy, StrategyLibrary
from .universe import resolve_screen

__all__ = ["Alpha", "AlphaLibrary", "Strategy", "StrategyLibrary", "FileStrategy", "discover_files",
           "load_files", "sources_changed"]


class FileStrategy(BaseStrategy):
    """Pin the exact library, executable definition and selected dependencies."""

    name = "file_strategy"

    def __init__(self, catalog, definition, factors, worker, *, screen=None):
        self._project_dir = catalog.project_dir
        self._file_fingerprints = dict(catalog.fingerprints)
        self._screen_fingerprints = dict(screen.fingerprints) if screen else None
        self.strategy_id, self.label = definition.id, definition.name
        self.version = definition.version
        self.execution_timeframe = definition.execution_timeframe
        self.worker = worker
        self.factors = list(factors.values())
        self.rules = []
        if isinstance(worker, UnifiedStrategy):
            if self.execution_timeframe != worker.execution_timeframe:
                raise ValueError(f"{self.strategy_id}: inconsistent execution timeframe.")
            self.lookbacks, self.mode = dict(worker.lookbacks), worker.mode
            for rule in worker.rules:
                self.rules.append(dict(rule, alphas=list(worker.rule_inputs[rule["name"]])))
        elif isinstance(worker, (PortfolioStrategy, BracketStrategy)):
            allowed = getattr(worker, "supported_timeframes", None)
            if allowed and self.execution_timeframe not in allowed:
                raise ValueError(f"{self.strategy_id} supports timeframes {allowed}.")
            if any(f["timeframe"] != self.execution_timeframe for f in self.factors):
                raise ValueError("A specialized single-feed hook can only use its execution timeframe.")
            self.lookbacks = {self.execution_timeframe: worker.lookback}
            self.mode = "custom" if isinstance(worker, PortfolioStrategy) else "signals"
        else:
            raise ValueError(f"{definition.id}: unsupported strategy worker.")
        self.lookback = worker.lookback
        self._config = dict(alpha_file=catalog.alpha_file, strategy_file=catalog.strategy_file,
                            strategy_id=self.strategy_id, label=self.label, mode=self.mode,
                            execution_timeframe=self.execution_timeframe, fingerprints=self._file_fingerprints,
                            factors=self.factors, rules=self.rules, worker=strategy_spec(worker),
                            lookbacks=self.lookbacks)
        if screen:
            self._config.update(screen_id=screen.id, screen_file=screen.screen_file,
                                screen_version=screen.version, screen_timeframe=screen.timeframe,
                                screen_exit_on_failure=worker.exit_on_screen_failure == f"screen:{screen.id}",
                                fingerprints=self._file_fingerprints | self._screen_fingerprints)

    @property
    def config(self):
        return deepcopy(self._config)

    @property
    def has_screen(self):
        return self._screen_fingerprints is not None

    def fresh(self):
        """Give a batch account independent module globals and callback state."""
        config = self._config
        message = f"{config['strategy_file']} · {self.strategy_id} changed. Reload the files before running."
        if (strategy_spec(self.worker) != config["worker"]
                or sources_changed(config["fingerprints"], project_dir=self._project_dir)):
            raise ValueError(message)
        catalog = load_files(config["alpha_file"], config["strategy_file"], project_dir=self._project_dir,
                             expected_fingerprints=self._file_fingerprints)
        screen = None
        if self._screen_fingerprints:
            from ..screening.library import load_screens
            screen = load_screens(config["alpha_file"], config["screen_file"], project_dir=self._project_dir,
                                  expected_fingerprints=self._screen_fingerprints).resolve(config["screen_id"])
        fresh = catalog.resolve(self.strategy_id, screen=screen,
                                exit_on_screen_failure=config.get("screen_exit_on_failure", False))
        if strategy_spec(fresh) != strategy_spec(self):
            raise ValueError(message)
        return fresh


def _resolve_alphas(alpha_file, alphas, references):
    """Include transitive inputs in declaration order, leaving unrelated feeds out."""
    required = set(references)
    pending = list(required)
    while pending:
        alias = pending.pop()
        for source in alphas.get(alias, {}).get("depends_on", ()):
            if source not in required:
                required.add(source)
                pending.append(source)
    missing = required - alphas.keys()
    if missing:
        raise ValueError(f"Missing alpha IDs in {alpha_file}: {sorted(missing)}.")
    return {k: deepcopy(v) for k, v in alphas.items() if k in required}


class Catalog:
    def __init__(self, alpha_file, strategy_file, library, strategies, fingerprints, *,
                 project_dir=None, screen_file=None):
        self.project_dir = Path(project_dir).expanduser().resolve() if project_dir is not None else None
        self.alpha_file, self.strategy_file = str(alpha_file), str(strategy_file)
        self.screen_file = None if screen_file is None else str(screen_file)
        self.fingerprints = fingerprints
        self.alphas = deepcopy(library.definitions)
        self.registry = library.registry
        self._definitions = strategies.definitions
        self.strategies = {k: v.name for k, v in self._definitions.items()}
        self.execution_timeframes = {k: v.execution_timeframe for k, v in self._definitions.items()}
        self.screen_bindings = {k: (v.screen_id, v.screen_file or self.screen_file)
                                for k, v in self._definitions.items() if v.screen_id}

    def resolve(self, strategy_id, *, screen=None, exit_on_screen_failure=False):
        """Validate one strategy. Unrelated alphas do not request feeds or history."""
        if strategy_id not in self.strategies:
            raise ValueError(f"Unknown strategy ID {strategy_id!r} in {self.strategy_file}.")
        definition = self._definitions[strategy_id]
        try:
            screen, exit_on_failure = resolve_screen(self, definition, screen, exit_on_screen_failure)
            required = definition.dependencies()
            options = {}
            if screen:
                # Display-only columns cannot change a backtest's warm-up or eligibility.
                required.update(alias for inputs in screen.rule_inputs.values() for alias in inputs)
                options = dict(screen=screen, exit_on_failure=exit_on_failure)
            factors = _resolve_alphas(self.alpha_file, self.alphas, required)
            worker = definition.compile(factors, self.registry, **options)
            return FileStrategy(self, definition, factors, worker, screen=screen)
        except Exception as exc:
            raise ValueError(f"{self.strategy_file} · {strategy_id}: {exc}") from exc


def load_files(alpha_file, strategy_file, *, project_dir=None, screen_file=None, expected_fingerprints=None):
    """Read fresh definitions from local files, without reading market data."""
    left, right, hashes = import_pair(alpha_file, strategy_file, project_dir=project_dir,
                                     expected_fingerprints=expected_fingerprints)
    alphas = getattr(left, "alphas", None)
    if not isinstance(alphas, AlphaLibrary):
        raise ValueError(f"{alpha_file} must define alphas = AlphaLibrary().")
    strategies = getattr(right, "strategies", None)
    if strategies is None and isinstance(getattr(right, "strategy", None), Strategy):
        strategies = StrategyLibrary()
        strategies.add(right.strategy)
    if not isinstance(strategies, StrategyLibrary) or not strategies.definitions:
        raise ValueError(f"{strategy_file} must define strategies = StrategyLibrary() with at least one strategy.")
    return Catalog(alpha_file, strategy_file, alphas, strategies, hashes, project_dir=project_dir,
                   screen_file=screen_file)
