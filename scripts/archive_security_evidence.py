"""Preserve a portable copy of a security review and its supplemental raw replies.

Only files admitted by the review's checksums and the publication manifest
are included. Original vendor revisions stay in the local catalog. No cache,
credentials or unrelated provider responses are copied.
"""
from argparse import ArgumentParser
import csv
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile, ZipInfo


def payloads(review, raw, publication):
    def checked(folder, name, fingerprint):
        if "/" in name or "\\" in name or name in (".", ".."):
            raise ValueError(f"Unexpected evidence path {name}.")
        data = (folder / name).read_bytes()
        if sha256(data).hexdigest() != fingerprint:
            raise ValueError(f"Evidence changed in {name}.")
        return data

    audit = review / "audit-summary.json"
    baseline = review / "preservation-before.json"
    receipts = {p.name: sha256(p.read_bytes()).hexdigest() for p in (audit, baseline)}
    fingerprint = sha256((json.dumps(receipts, indent=2, sort_keys=True) + "\n").encode()).hexdigest()
    info = json.loads((publication / "published.json").read_text())
    if fingerprint != info["evidence"]:
        raise ValueError("The admission ledger and evidence have different hashes.")
    for name, digest in receipts.items():
        yield "review/" + name, checked(review, name, digest)
    for name, digest in json.loads(audit.read_text())["sha256"].items():
        yield "review/" + name, checked(review, name, digest)
    yield "raw/before.csv", checked(raw, "before.csv", json.loads(baseline.read_text())["baseline_sha256"])
    with (review / "native.csv").open(newline="", encoding="utf-8-sig") as stream:
        for record in csv.DictReader(stream):
            name = record["file"]
            yield "raw/native-evidence/" + name, checked(raw / "native-evidence", name, record["sha256"])
    for name, digest in info["sha256"].items():
        yield "publication/" + name, checked(publication, name, digest)
    yield "publication/inputs.csv", checked(publication, "inputs.csv", info["inputs_sha256"])
    yield "publication/published.json", (publication / "published.json").read_bytes()


def archive(review, raw, publication, data_dir):
    info = json.loads((publication / "published.json").read_text())
    digest = info["master"]
    if len(digest) != 64 or set(digest) - set("0123456789abcdef"):
        raise ValueError("Invalid security master name.")
    folder = data_dir / "metadata" / "security_masters" / "evidence"
    folder.mkdir(exist_ok=True, parents=True)
    target = folder / f"{digest}.zip"
    files = {}
    existing = target.exists()
    handle = None
    if not existing:
        handle = tempfile.NamedTemporaryFile(dir=folder, prefix=".evidence-", delete=False)
        handle.close()
    try:
        path = target if existing else Path(handle.name)
        with ZipFile(path, "r" if existing else "w") as store:
            for name, body in payloads(review, raw, publication):
                if name in files:
                    raise ValueError(f"Duplicate evidence {name}.")
                files[name] = sha256(body).digest()
                if not existing:
                    entry = ZipInfo(name)
                    entry.compress_type = ZIP_STORED if name.endswith(".parquet") else ZIP_DEFLATED
                    store.writestr(entry, body)
        with ZipFile(path) as check:
            if check.namelist() != list(files):
                raise ValueError("Archive contents differ from the evidence manifest.")
            for name, key in files.items():
                if sha256(check.read(name)).digest() != key:
                    raise ValueError(f"Evidence verification failed for {name}.")
        checksum = sha256()
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                checksum.update(block)
        if not existing:
            os.link(path, target)
        return dict(path=str(target), sha256=checksum.hexdigest(), files=len(files), size=target.stat().st_size)
    finally:
        if handle:
            os.unlink(handle.name)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--review", type=Path, required=True)
    parser.add_argument("--raw", type=Path, required=True)
    parser.add_argument("--publication", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()
    print(json.dumps(archive(**vars(args)), indent=2))
