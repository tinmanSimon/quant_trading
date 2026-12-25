"""Path construction keeps vendor identifiers out of filesystem syntax."""

import os
from pathlib import Path
import stat
from urllib.parse import quote

from ..exceptions import DataIntegrityError
from ..models import DataRequest


def relative_path(request: DataRequest, layer: str, dataset_id: str, year: int) -> Path:
    parts = [layer]
    for name in ("dataset", "provider", "symbol", "timeframe"):
        parts.append(f"{name}={quote(getattr(request, name), safe='')}")
    # Year is the first bar's year. Catalog bounds handle batches crossing years.
    return Path(*parts) / f"year={year}" / f"{dataset_id}.parquet"


def contained_path(root: Path, relative: str | Path) -> Path:
    relative = Path(relative)
    resolved = (root / relative).resolve()
    if relative.is_absolute() or not resolved.is_relative_to(root):
        raise DataIntegrityError(f"Path escapes data root: {relative}")
    return resolved


def contained_files(root: Path, relatives):
    """Check shared directories once per locked batch, never across reads.

    A real directory chain beneath an already resolved root needs no
    additional path resolution. For links and noncanonical paths use the
    ordinary containment check, including links on ancestor directories.
    """
    base = str(root)
    canonical = root.resolve() == root
    directories = set()
    for relative in relatives:
        parts = relative.split("/")
        plain = canonical and not any(p in ("", ".", "..") for p in parts)
        try:
            if plain:
                parent = base
                for part in parts[:-1]:
                    parent = os.path.join(parent, part)
                    if parent not in directories:
                        if not stat.S_ISDIR(os.lstat(parent).st_mode):
                            break
                        directories.add(parent)
                else:
                    filename = os.path.join(parent, parts[-1])
                    if stat.S_ISREG(os.lstat(filename).st_mode):
                        yield Path(filename)
                        continue
        except FileNotFoundError as error:
            raise DataIntegrityError(f"Cataloged data file is missing: {root / relative}") from error
        path = contained_path(root, relative)
        if not path.is_file():
            raise DataIntegrityError(f"Cataloged data file is missing: {path}")
        yield path
