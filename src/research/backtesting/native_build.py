"""Build the optional local C++ engine from the installed package, never a saved run."""

import ctypes
from functools import lru_cache
from hashlib import sha256
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import local
import time


_SOURCE = Path(__file__).with_name("native")
_FLAGS = ("-std=c++17", "-O3", "-shared", "-fPIC")
_ABI = 1
_TIMEOUT = 30
_diagnostics = local()


def _sources():
    files = (_SOURCE / "engine.cpp", *sorted(_SOURCE.glob("*.hpp")))
    if _SOURCE.is_symlink() or any(p.is_symlink() or not p.is_file() for p in files):
        raise OSError("Native engine source is missing or redirected.")
    return tuple((p.name, p.read_bytes()) for p in files)


def _digest(sources):
    digest = sha256()
    for name, content in sources:
        digest.update(name.encode() + b"\0" + sha256(content).digest())
    return digest.hexdigest()


def source_fingerprint() -> str:
    """Include the C++ implementation in engine and checkpoint identities."""
    try:
        return _digest(_sources())
    except OSError:
        return "unavailable"


def _cache_dir():
    # Keep compiled code in a fixed private, disposable directory. User data,
    # run archives, TMPDIR and the working directory never select the library.
    return Path("/tmp") / f"quant-trading-native-{os.geteuid()}"


def _verified(path, checksum):
    complete = True
    for file in (path, checksum):
        try:
            info = file.lstat()
        except FileNotFoundError:
            complete = False
            continue
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
            raise OSError("Refusing an unsafe native engine cache file.")
    return complete and checksum.read_bytes() == sha256(path.read_bytes()).digest()


def _compile(compiler, sources, path, checksum):
    # Compile precisely the bytes fingerprinted above. No shell, external
    # include paths, user compiler options or network dependencies.
    with TemporaryDirectory(prefix=".build-", dir=path.parent) as work:
        staging = Path(work)
        for name, content in sources:
            (staging / name).write_bytes(content)
        result = subprocess.run(
            [compiler, *_FLAGS, "engine.cpp", "-o", "engine.so"], cwd=work,
            env={"PATH": os.defpath, "LC_ALL": "C", "TMPDIR": work},
            capture_output=True, timeout=_TIMEOUT,
        )
        if result.returncode:
            detail = result.stderr.decode(errors="replace").strip()[:500]
            raise OSError(f"Native engine compilation failed ({result.returncode}): {detail}")
        binary = staging / "engine.so"
        receipt = staging / "checksum"
        receipt.write_bytes(sha256(binary.read_bytes()).digest())
        binary.replace(path)
        receipt.replace(checksum)


@lru_cache(maxsize=1)
def _load(directory, compiler, toolchain, sources):
    import fcntl  # Only available on Unix. Other platforms use Python.

    identity = (_ABI, _FLAGS, os.uname().machine, compiler, toolchain, _digest(sources))
    key = sha256(repr(identity).encode()).hexdigest()
    path = directory / f"{key}.so"
    checksum = directory / f"{key}.sha256"
    directory.mkdir(mode=0o700, exist_ok=True)
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise OSError("Native engine cache must be private and owned by the current user.")
        # Concurrent workers build once and only see complete artifacts.
        deadline = time.monotonic() + _TIMEOUT
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise OSError("Timed out waiting for the native engine build.") from None
                time.sleep(0.05)
        if not _verified(path, checksum):
            try:
                _compile(compiler, sources, path, checksum)
            except (OSError, subprocess.SubprocessError) as error:
                # Cache compiler failures alongside successes. One incompatible
                # toolchain should cost one attempted build per worker.
                return str(error)
        lib = ctypes.CDLL(str(path))
        lib.qt_engine_version.argtypes = []
        lib.qt_engine_version.restype = ctypes.c_int
        if lib.qt_engine_version() != _ABI:
            raise OSError("Incompatible native engine ABI.")
        return lib
    finally:
        os.close(fd)


def load_library() -> ctypes.CDLL | None:
    """Return a version-checked handle or leave the Python engine available."""
    _diagnostics.error = None
    try:
        if sys.platform != "linux":
            raise OSError("The native engine currently requires Linux.")
        compiler = shutil.which("g++", path=os.defpath)
        if not compiler:
            raise OSError("The native engine requires a system g++ with C++17 support.")
        info = os.stat(compiler)
        toolchain = (info.st_ino, info.st_size, info.st_mtime_ns)
        result = _load(_cache_dir(), compiler, toolchain, _sources())
        if isinstance(result, str):
            _diagnostics.error = result
            return None
        return result
    except (OSError, ImportError, AttributeError, subprocess.SubprocessError) as error:
        _diagnostics.error = str(error)
        return None


def load_error() -> str | None:
    """Explain a failed load on this thread without starting another build."""
    return getattr(_diagnostics, "error", None)
