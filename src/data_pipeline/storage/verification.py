"""One screen refresh's evidence for reusing immutable catalog and schema checks."""

from dataclasses import dataclass
from hashlib import sha256
import json

from .models import StoredDataset
from .recipes import _PREFIX, _shared, decode


@dataclass(frozen=True, slots=True)
class _Revision:
    digest: bytes
    item: StoredDataset
    shared_recipe: bool


class SourceVerification:
    """Compare live catalog rows to a previously verified batch of revisions.

    A row digest only saves decoding work. Selection, index/lineage checks,
    recipe integrity and physical file verification still run on every call.
    Resolved paths and open handles never enter a receipt.
    """

    def __init__(self, previous):
        self.previous = previous
        self.decoded = {}
        self.verified = {}
        self.recipes = set()

    def begin_batch(self):
        # A writer could have changed the recipe between lock acquisitions.
        self.recipes.clear()

    def decode(self, connection, key, text, active, pipeline_id):
        digest = sha256(text.encode()).digest()
        row = self.decoded.get(key) or self.previous.get(key)
        if (row is None or row.digest != digest or row.item.active != active
                or row.item.pipeline_id != pipeline_id):
            item = decode(connection, text, active=active, pipeline_id=pipeline_id)
            shared = bool(pipeline_id) and json.loads(text)["processors_json"].startswith(_PREFIX)
            row = _Revision(digest, item, shared)
        elif row.shared_recipe and pipeline_id not in self.recipes:
            # Compact catalog rows refer to separate immutable recipes.
            _shared(connection, pipeline_id)
        if row.shared_recipe:
            self.recipes.add(pipeline_id)
        self.decoded[key] = row
        return row.item

    def schema_verified(self, item):
        prior = self.previous.get(item.dataset_id)
        return prior is not None and prior.item is item

    def record(self, items):
        for item in items:
            row = self.decoded[item.dataset_id]
            if row.item is not item:
                raise ValueError("Verified revision does not match the current catalog selection.")
            self.verified[item.dataset_id] = row

    def token(self, item, *, pinned):
        # A pinned revision can retire without changing its prices.
        row = self.verified[item.dataset_id]
        return item.first_timestamp, (row.digest, pinned or item.active)
