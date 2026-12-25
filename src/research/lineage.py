"""Narrow validator access to processor definitions and raw timestamp evidence."""


def validation_source(pipeline, item):
    resolve = getattr(pipeline, "_validation_source", None)
    return resolve(item) if resolve else item


def parent_timestamps(pipeline, source_id, parent_id):
    resolve = getattr(pipeline, "_parent_timestamps", None)
    if resolve:
        return resolve(source_id, parent_id)
    parent = pipeline.get_metadata(parent_id)
    return parent, pipeline.read_dataset(parent_id)["timestamp"] if parent.layer == "raw" else None
