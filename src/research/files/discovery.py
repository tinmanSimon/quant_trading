"""Discover and import selected, trusted local research files.

Discovery never executes scripts. Each import uses fresh source bytes and an
isolated package namespace, without touching sys.path or Python bytecode caches.
Local helpers should use module-level relative imports so that their versions
can be recorded before the simulation starts. This is not a Python sandbox.
"""

from hashlib import sha256
import importlib
import importlib.abc
import importlib.util
from pathlib import Path
import sys
from threading import RLock
from uuid import uuid4

from research.strategies import loader


_LOCK = RLock()


def _roots(project_dir):
    if project_dir is not None:
        root = Path(project_dir).expanduser().resolve()
        return {"examples": root / "examples", "private_strategies": root / "private_strategies"}
    return {
        "examples": Path(__file__).resolve().parents[3] / "examples",
        "private_strategies": loader.project_root() / "private_strategies",
    }


def _location(roots, relative):
    """Reject paths outside each library, including symlinks within it."""
    parts = relative.split("/")
    if parts[0] not in roots or any(not p or p.startswith(".") or "\\" in p for p in parts):
        raise ValueError(f"Invalid backtest source path: {relative!r}.")
    path = roots[parts[0]]
    if path.is_symlink():
        raise ValueError(f"Linked directories are not supported: {path.name}.")
    for part in parts[1:]:
        path /= part
        if path.is_symlink():
            raise ValueError(f"Linked files and directories are not supported: {relative}.")
    return path


def _discover_pair(project_dir, kind, *extra_examples):
    roots = _roots(project_dir)

    def options(kind, *extra_examples):
        result = []
        for name in (f"{kind}.py", *extra_examples):
            example = roots["examples"] / name
            if not example.parent.is_symlink() and not example.is_symlink() and example.is_file():
                result.append(f"examples/{name}")
        folder = roots["private_strategies"] / kind
        if not folder.parent.is_symlink() and not folder.is_symlink() and folder.is_dir():
            for path in sorted(folder.glob("*.py")):
                if (not path.name.startswith((".", "_")) and "." not in path.stem
                        and "\\" not in path.name and not path.is_symlink() and path.is_file()):
                    result.append(f"private_strategies/{kind}/{path.name}")
        return result

    return options("alphas"), options(kind, *extra_examples)


def discover_files(project_dir=None) -> tuple[list[str], list[str]]:
    """Return selectable alpha and strategy paths relative to the project."""
    return _discover_pair(project_dir, "strategies", "generated_strategies.py", "structured_strategies.py",
                          "prioritized_strategies.py")


def discover_screens(project_dir=None) -> tuple[list[str], list[str]]:
    """List selectable alpha and screen files without importing them."""
    return _discover_pair(project_dir, "screens")


def sources_changed(fingerprints, *, project_dir=None) -> bool:
    """Check all imported sources before reusing a loaded pair in a dashboard."""
    roots = _roots(project_dir)
    try:
        for relative, digest in fingerprints.items():
            path = _location(roots, relative)
            if path.suffix != ".py" or sha256(path.read_bytes()).hexdigest() != digest:
                return True
            for parent in Path(relative).parents:
                if parent.parts:
                    init = (parent / "__init__.py").as_posix()
                    if init not in fingerprints and _location(roots, init).is_file():
                        return True
    except (OSError, ValueError):
        return True
    return not fingerprints


class _PairImporter(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    """Serve only modules from a single temporary package, including helpers."""

    def __init__(self, roots, expected_fingerprints=None):
        self.roots = roots
        self.expected = dict(expected_fingerprints) if expected_fingerprints is not None else None
        self.namespace = "_quant_files_" + uuid4().hex
        self.fingerprints = {}

    def find_spec(self, fullname, path=None, target=None):
        if fullname == self.namespace:
            return importlib.util.spec_from_loader(fullname, self, is_package=True)
        if not fullname.startswith(self.namespace + "."):
            return None
        relative = fullname.split(".", 1)[1].replace(".", "/")
        if _location(self.roots, relative).is_dir():
            relative += "/__init__.py"
            package = True
        else:
            relative += ".py"
            package = False
        return importlib.util.spec_from_loader(fullname, self, origin=relative, is_package=package)

    def create_module(self, spec):
        return None

    def exec_module(self, module):
        if module.__name__ == self.namespace:
            return
        relative = module.__spec__.origin
        path = _location(self.roots, relative)
        if not path.is_file():
            if hasattr(module, "__path__"):  # Implicit namespace package
                return
            raise ModuleNotFoundError(f"Missing local module {relative}.", name=module.__name__)
        source = path.read_bytes()
        self.fingerprints[relative] = sha256(source).hexdigest()
        # A background refresh must check the actual bytes about to execute,
        # even if a helper changed after the dashboard checked the files.
        if self.expected is not None and self.expected.get(relative) != self.fingerprints[relative]:
            raise ValueError(f"{relative} changed. Reload and review the files before running.")
        module.__file__ = str(path)
        exec(compile(source, str(path), "exec"), module.__dict__)

    def load(self, relative):
        name = self.namespace + "." + relative[:-3].replace("/", ".")
        try:
            module = importlib.import_module(name)
            if relative not in self.fingerprints:
                raise ValueError("A package shadows the selected file.")
            return module
        except (Exception, SystemExit) as exc:
            raise ValueError(f"Cannot load {relative}: {exc}") from exc


def import_pair(alpha_file, strategy_file, *, project_dir=None, screening=False, expected_fingerprints=None):
    """Import only an explicitly chosen pair and its relative dependencies."""
    alphas, choices = (discover_screens if screening else discover_files)(project_dir)
    alpha, program = str(alpha_file), str(strategy_file)
    if alpha not in alphas:
        raise ValueError(f"Unknown or unavailable alpha file: {alpha!r}.")
    if program not in choices:
        kind = "screen" if screening else "strategy"
        raise ValueError(f"Unknown or unavailable {kind} file: {program!r}.")
    importer = _PairImporter(_roots(project_dir), expected_fingerprints)
    with _LOCK:
        sys.meta_path.insert(0, importer)
        try:
            left = importer.load(alpha)
            # Capture only the library and its dependencies. Two different
            # strategy files can use exactly the same custom calculations.
            from ..factors import FactorRegistry
            registry = getattr(getattr(left, "alphas", None), "registry", None)
            if type(registry) is FactorRegistry:
                registry._pin_file_sources((left.__file__, tuple(sorted(importer.fingerprints.items()))))
            right = importer.load(program)
            fingerprints = dict(sorted(importer.fingerprints.items()))
            if importer.expected is not None and fingerprints != importer.expected:
                raise ValueError("The imported files changed. Reload and review them before running.")
            if sources_changed(fingerprints, project_dir=project_dir):
                raise ValueError("Research files changed during import. Reload the files.")
            return left, right, fingerprints
        finally:
            sys.meta_path.remove(importer)
            for name in tuple(sys.modules):
                if name == importer.namespace or name.startswith(importer.namespace + "."):
                    sys.modules.pop(name, None)
