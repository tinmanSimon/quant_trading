"""Author and load market-only screens with the existing alpha file format."""

from copy import deepcopy

from ..files import AlphaLibrary, _resolve_alphas
from ..files.discovery import discover_screens, import_pair
from ..files.library import _FileRules, _RuleBuilder, _unique
from ..strategies.unified import _MarketGraph, _check_clock, _name

__all__ = ["ScreenLibrary", "discover_screens", "load_screens"]


class _Screen(_RuleBuilder):
    """Collect filters for one decision clock, without importing market data."""

    _allow_mixed = True

    def __init__(self, id, name, timeframe, version):
        self.id = _name(id, "Screen ID")
        self.name = _name(name if name is not None else id, "Screen name")
        self.version = _name(version, "Version")
        _check_clock(timeframe, timeframe)
        self.execution_timeframe = timeframe
        self._rules = []
        self.functions = {}
        self.columns = ()

    @property
    def rules(self):
        return self._rules

    def filter(self, *conditions, **kwargs):
        """Add an Alpha condition or decorate a filter receiving a ScreenContext.

        Use requires=[...] to restrict the input to a ranking or another filter.
        Independent final filters must all pass.
        """
        if conditions:
            return self._expression("filter", conditions, **kwargs)
        return self._rule("filter", **kwargs)

    def show(self, *alpha_ids):
        """Add current values of named alphas to the results in this order."""
        columns = _unique((*self.columns, *alpha_ids), "display alpha")
        reserved = {"ticker", "matched", "reason"}.intersection(columns)
        if reserved:
            raise ValueError(f"Reserved screen result columns: {sorted(reserved)}.")
        self.columns = tuple(columns)
        return self


class ScreenLibrary:
    """Register independent named screens in a trusted local Python file."""

    def __init__(self):
        self.definitions = {}

    def create(self, id, name=None, timeframe="1d", *, version="1"):
        """Create a screen evaluated at each completed bar of timeframe."""
        screen = _Screen(id, name, timeframe, version)
        if screen.id in self.definitions:
            raise ValueError(f"Duplicate screen ID {screen.id!r}.")
        self.definitions[screen.id] = screen
        return screen


class ScreenPlan(_FileRules, _MarketGraph):
    """A resolved filter graph with no order rules or account state."""

    mode = "screen"
    selection = exit_on_screen_failure = None

    def __init__(self, catalog, screen):
        if not screen.rules:
            raise ValueError("Provide at least one screen filter.")
        self.id, self.name, self.version = screen.id, screen.name, screen.version
        self.timeframe = self.execution_timeframe = screen.execution_timeframe
        self.alpha_file, self.screen_file = catalog.alpha_file, catalog.screen_file
        self.fingerprints = dict(catalog.fingerprints)
        self.factor_registry = catalog.registry
        self.functions = dict(screen.functions)
        self.show = screen.columns
        required = {a for rule in screen.rules for a in rule["condition"]["alphas"]}
        definitions = _resolve_alphas(self.alpha_file, catalog.alphas, required.union(self.show))
        factors = [{k: v for k, v in d.items() if k != "description"} for d in definitions.values()]
        self._compile_graph(factors, screen._resolved_rules(definitions))
        self.timeframes = {f["id"]: f["timeframe"] for f in self.factors}
        consumed = {dep for rule in self.rules for dep in rule["depends_on"]}
        self.terminals = tuple(r["name"] for r in self.rules if r["name"] not in consumed)


class ScreenCatalog:
    """A fingerprinted pair of files. Only the selected screen requests inputs."""

    def __init__(self, alpha_file, screen_file, alphas, screens, fingerprints):
        self.alpha_file, self.screen_file = str(alpha_file), str(screen_file)
        self.fingerprints = fingerprints
        self.alphas = deepcopy(alphas.definitions)
        self.registry = alphas.registry
        self._definitions = screens.definitions
        self.screens = {key: screen.name for key, screen in self._definitions.items()}

    def resolve(self, screen_id):
        if screen_id not in self.screens:
            raise ValueError(f"Unknown screen ID {screen_id!r} in {self.screen_file}.")
        try:
            return ScreenPlan(self, self._definitions[screen_id])
        except Exception as exc:
            raise ValueError(f"{self.screen_file} · {screen_id}: {exc}") from exc


def load_screens(alpha_file, screen_file, *, project_dir=None, expected_fingerprints=None):
    """Load trusted definitions, optionally limiting execution to reviewed file versions."""
    left, right, hashes = import_pair(alpha_file, screen_file, project_dir=project_dir, screening=True,
                                      expected_fingerprints=expected_fingerprints)
    alphas, screens = getattr(left, "alphas", None), getattr(right, "screens", None)
    if not isinstance(alphas, AlphaLibrary):
        raise ValueError(f"{alpha_file} must define alphas = AlphaLibrary().")
    if not isinstance(screens, ScreenLibrary) or not screens.definitions:
        raise ValueError(f"{screen_file} must define screens = ScreenLibrary() with at least one screen.")
    return ScreenCatalog(alpha_file, screen_file, alphas, screens, hashes)
