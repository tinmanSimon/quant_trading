"""Identify local, date-bounded Massive histories by their source revision."""

from .exceptions import ProcessingError
from .security_master import raw_master_id


LOCAL_IDENTITY_PREFIX = "massive-local-identity-v1:"


def original_revision(item):
    """Local aliases are identified by provenance, never by a ticker suffix."""
    version = getattr(getattr(item, "quality", None), "provider_version", None)
    if item.request.provider == "massive" and version and version.startswith(LOCAL_IDENTITY_PREFIX):
        return version[len(LOCAL_IDENTITY_PREFIX):]
    return None


def require_vendor_tickers(items):
    for item in items:
        if raw_master_id(item):
            raise ProcessingError(
                f"{item.request.symbol} is a permanent security ID. Use the saved security history "
                "pipeline with the matching master for this revision."
            )
        if original_revision(item) is not None:
            raise ProcessingError(
                f"{item.request.symbol} is a local security name. Load the saved pipeline "
                "or import a verified snapshot for the separated histories before adjusting prices."
            )


def verify_security_inputs(parents, snapshot):
    """Prevent reusing a later ticker mapping with an earlier revision of the bars."""
    if snapshot is None:
        return
    for parent in parents:
        if raw_master_id(parent) != snapshot.security_master:
            raise ProcessingError(
                f"{parent.request.symbol} and the adjustment snapshot use different security histories. "
                "Load the snapshot saved for these inputs."
            )
