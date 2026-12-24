"""Source isolation and reload tests for file-based backtesting."""

from hashlib import sha256
import os
from pathlib import Path
import sys

import pytest

from research.files.discovery import discover_files, import_pair, sources_changed


ALPHA = "private_strategies/alphas/technical.py"
STRATEGY = "private_strategies/strategies/trading.py"
HELPER = "private_strategies/_helper.py"


def write(root, relative, code):
    file = root / relative
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(code, encoding="utf-8")
    return file


@pytest.fixture
def project(tmp_path):
    write(tmp_path, ALPHA, "from .._helper import answer\nalphas = [answer()]")
    write(tmp_path, STRATEGY, "from .. import _helper\nstrategies = [_helper.answer()]")
    write(tmp_path, HELPER, "def answer(): return 42")
    return tmp_path


def test_discovery_lists_only_allowed_files_and_executes_nothing(project):
    bomb = "raise AssertionError('Do not execute me')"
    for path in ("examples/alphas.py", "examples/strategies.py", "examples/generated_strategies.py",
                 "examples/other.py",
                 "private_strategies/alphas/_internal.py", "private_strategies/alphas/.hidden.py",
                 "private_strategies/alphas/nested/unlisted.py", "private_strategies/strategies/broken.py"):
        write(project, path, bomb)
    assert discover_files(project) == (
        ["examples/alphas.py", ALPHA],
        ["examples/strategies.py", "examples/generated_strategies.py",
         "private_strategies/strategies/broken.py", STRATEGY],
    )
    left, right, hashes = import_pair(ALPHA, STRATEGY, project_dir=project)
    assert left.alphas == right.strategies == [42]
    assert hashes == {name: sha256((project / name).read_bytes()).hexdigest()
                      for name in (ALPHA, STRATEGY, HELPER)}
    assert not sources_changed(hashes, project_dir=project)
    write(project, "private_strategies/strategies/broken.py", "new = 1")
    assert not sources_changed(hashes, project_dir=project)


def test_same_size_reload_keeps_earlier_snapshot_and_releases_imports(project):
    before_path, before_finders = list(sys.path), list(sys.meta_path)
    write(project, ALPHA, "from .._helper import answer\n")
    first, _, hashes = import_pair(ALPHA, STRATEGY, project_dir=project)
    for name in (HELPER, STRATEGY):
        path = project / name
        stamp = path.stat().st_mtime_ns
        if name == HELPER:
            path.write_text("def answer(): return 63")
        else:
            path.write_text("from .. import _helper\nstrategies = {_helper.answer()}")
        os.utime(path, ns=(stamp, stamp))
        assert sources_changed(hashes, project_dir=project)
        second, strategy, new_hashes = import_pair(ALPHA, STRATEGY, project_dir=project)
        assert hashes[name] != new_hashes[name]
        hashes = new_hashes
        assert first.answer() == 42 and second.answer() == 63
        assert strategy.strategies == ([63] if name == HELPER else {63})
    assert sys.path == before_path and sys.meta_path == before_finders
    assert not any(name.startswith("_quant_files_") for name in sys.modules)


def test_import_failure_recovery_and_missing_sources(project):
    write(project, STRATEGY, "1 / 0")
    with pytest.raises(ValueError, match=r"trading\.py.*division by zero"):
        import_pair(ALPHA, STRATEGY, project_dir=project)
    assert not any(name.startswith("_quant_files_") for name in sys.modules)
    write(project, STRATEGY, "from .._helper import answer")
    _, right, hashes = import_pair(ALPHA, STRATEGY, project_dir=project)
    assert right.answer() == 42
    (project / HELPER).unlink()
    assert sources_changed(hashes, project_dir=project)
    with pytest.raises(ValueError, match=r"technical\.py.*_helper"):
        import_pair(ALPHA, STRATEGY, project_dir=project)


def test_package_initializers_are_tracked(project):
    _, _, hashes = import_pair(ALPHA, STRATEGY, project_dir=project)
    relative = "private_strategies/__init__.py"
    write(project, relative, "value = 1")
    assert sources_changed(hashes, project_dir=project)
    write(project, ALPHA, "from .. import value")
    left, _, hashes = import_pair(ALPHA, STRATEGY, project_dir=project)
    assert left.value == 1 and relative in hashes
    assert not sources_changed(hashes, project_dir=project)


def test_validate_both_paths_before_loading_either(project):
    write(project, ALPHA, "raise AssertionError('must not run')")
    with pytest.raises(ValueError, match="unavailable strategy"):
        import_pair(ALPHA, ALPHA, project_dir=project)
    for path in (project / ALPHA, "private_strategies/strategies/../alphas/technical.py",
                 HELPER, "private_strategies/strategies/trading.py", "../alphas.py"):
        with pytest.raises(ValueError, match="unavailable alpha"):
            import_pair(path, STRATEGY, project_dir=project)


def test_symlinks_are_excluded_for_files_folders_and_helpers(project):
    linked = project / "private_strategies/alphas/linked.py"
    linked.symlink_to(project / ALPHA)
    assert discover_files(project) == ([ALPHA], [STRATEGY])
    (project / HELPER).unlink()
    (project / HELPER).symlink_to(project / STRATEGY)
    with pytest.raises(ValueError, match="Linked files"):
        import_pair(ALPHA, STRATEGY, project_dir=project)
    outside = project / "another"
    (project / "private_strategies").rename(outside)
    (project / "private_strategies").symlink_to(outside, target_is_directory=True)
    assert discover_files(project) == ([], [])


def test_examples_and_namespace_packages_with_explicit_root(tmp_path):
    write(tmp_path, "examples/alphas.py", "from .helper import Count")
    write(tmp_path, "examples/helper.py", "from dataclasses import dataclass\n@dataclass\nclass Count:\n    n: int")
    write(tmp_path, "examples/strategies.py", "from .alphas import Count")
    alpha, strategy, hashes = import_pair(Path("examples/alphas.py"), "examples/strategies.py", project_dir=tmp_path)
    assert alpha.Count is strategy.Count
    assert alpha.Count(42).n == 42
    assert sorted(hashes) == ["examples/alphas.py", "examples/helper.py", "examples/strategies.py"]
