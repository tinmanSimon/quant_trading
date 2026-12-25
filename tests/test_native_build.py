"""Use a tiny test ABI so loader and fallback tests don't depend on engine internals."""

from concurrent.futures import ThreadPoolExecutor
import os
import shutil
import subprocess
import sys
from unittest.mock import patch

import pytest

from research.backtesting import native_build as build


_COMPILER = pytest.mark.skipif(
    sys.platform != "linux" or not shutil.which("g++", path=os.defpath),
    reason="Optional native build requires system g++ on Linux",
)


@pytest.fixture
def paths(monkeypatch, tmp_path):
    source, cache = tmp_path / "source", tmp_path / "cache"
    source.mkdir()
    (source / "test.hpp").write_text("#define ANSWER 42\n")
    (source / "engine.cpp").write_text(
        '#include "test.hpp"\n'
        'extern "C" int qt_engine_version() noexcept { return 1; }\n'
        'extern "C" int answer() noexcept { return ANSWER; }\n'
    )
    monkeypatch.setattr(build, "_SOURCE", source)
    monkeypatch.setattr(build, "_cache_dir", lambda: cache)
    yield source, cache
    build._load.cache_clear()


@_COMPILER
def test_cache_key_tracks_headers_and_builds_once_across_workers(paths):
    source, cache = paths
    before = build.source_fingerprint()
    with patch.object(build, "_compile", wraps=build._compile) as compile_engine:
        with ThreadPoolExecutor(max_workers=4) as threads:
            libraries = list(threads.map(lambda _: build.load_library(), range(4)))
        assert all(lib is not None and lib.answer() == 42 for lib in libraries)
        assert compile_engine.call_count == 1
        assert cache.stat().st_mode & 0o077 == 0
        build._load.cache_clear()
        assert build.load_library().answer() == 42
        assert compile_engine.call_count == 1
        (source / "test.hpp").write_text("#define ANSWER 43\n")
        assert build.source_fingerprint() != before
        assert build.load_library().answer() == 43
        assert compile_engine.call_count == 2
        assert build.load_error() is None


@_COMPILER
def test_corrupt_artifact_rebuilt_and_redirected_library_refused(paths):
    _, cache = paths
    assert build.load_library().answer() == 42
    binary, = cache.glob("*.so")
    # Never overwrite the pages mapped by an earlier call.
    binary.unlink()
    binary.write_bytes(b"damaged")
    build._load.cache_clear()
    with patch.object(build, "_compile", wraps=build._compile) as compile_engine:
        assert build.load_library().answer() == 42
        assert compile_engine.call_count == 1
    binary.unlink()
    binary.symlink_to(cache.parent / "other.so")
    build._load.cache_clear()
    assert build.load_library() is None
    assert "unsafe" in build.load_error()
    assert not (cache.parent / "other.so").exists()


@_COMPILER
@pytest.mark.parametrize("source_text, reason", [
    ("invalid C++", "compilation failed"),
    ('extern "C" int qt_engine_version() noexcept { return 2; }', "ABI"),
    ('extern "C" int other() noexcept { return 1; }', "qt_engine_version"),
])
def test_bad_build_or_incompatible_abi_falls_back(paths, source_text, reason):
    source, cache = paths
    (source / "engine.cpp").write_text(source_text)
    assert build.load_library() is None
    assert reason in build.load_error()
    assert not list(cache.glob(".build-*"))


def test_missing_source_and_compiler_preserve_python_path(paths, monkeypatch):
    source, cache = paths
    (source / "engine.cpp").unlink()
    assert build.source_fingerprint() == "unavailable"
    monkeypatch.setattr(build.sys, "platform", "linux")
    monkeypatch.setattr(build.shutil, "which", lambda *a, **k: None)
    assert build.load_library() is None
    assert "g++" in build.load_error()
    assert not cache.exists()


def test_unsupported_platform_skips_compiler(paths, monkeypatch):
    _, cache = paths
    monkeypatch.setattr(build.sys, "platform", "win32")
    assert build.load_library() is None
    assert "Linux" in build.load_error()
    assert not cache.exists()


@_COMPILER
def test_insecure_cache_and_timeout_do_not_block_other_backtests(paths, monkeypatch):
    import fcntl

    source, cache = paths
    cache.symlink_to(source, target_is_directory=True)
    assert build.load_library() is None
    assert not list(source.glob("*.so"))
    cache.unlink()
    cache.mkdir()
    cache.chmod(0o755)
    assert build.load_library() is None
    assert "private" in build.load_error()
    cache.chmod(0o700)
    monkeypatch.setattr(build, "_TIMEOUT", 0)
    fd = os.open(cache, os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        assert build.load_library() is None
        assert "waiting" in build.load_error()
    finally:
        os.close(fd)
    with patch.object(build.subprocess, "run", side_effect=subprocess.TimeoutExpired("g++", 0)):
        assert build.load_library() is None
        assert "timed out" in build.load_error()
        assert not list(cache.iterdir())


@_COMPILER
def test_incompatible_toolchain_does_not_repeat_failed_compilations(paths):
    source, _ = paths
    original = (source / "engine.cpp").read_text()
    (source / "engine.cpp").write_text("invalid C++")
    with patch.object(build, "_compile", wraps=build._compile) as compile_engine:
        for _ in range(3):
            assert build.load_library() is None
            assert "compilation failed" in build.load_error()
        assert compile_engine.call_count == 1
        (source / "engine.cpp").write_text(original)
        assert build.load_library().answer() == 42
        assert compile_engine.call_count == 2
