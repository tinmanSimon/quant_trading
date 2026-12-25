"""Bound result payloads and reuse catalog metadata during parameter editing."""

import polars as pl

from data_pipeline import DataQuery


def _stamp(path):
    try:
        stat = path.stat()
        return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
    except FileNotFoundError:
        return None


def catalog_revision(research):
    """Cheap dashboard scheduling hint. Source validation happens at execution."""
    path = research.pipeline.store.catalog_path
    return str(path), _stamp(path), _stamp(path.with_suffix(path.suffix + '.wal'))


def local_datasets(research, layer, state):
    """UI discovery cache only; every backtest still does fresh preflight."""
    identity = (layer, catalog_revision(research))
    cached = state.get('backtest-catalog-cache')
    if cached is None or cached[0] != identity:
        items = research.pipeline.list_datasets(DataQuery(layer=layer))
        state['backtest-catalog-cache'] = (identity, items)
        return items
    return cached[1]


def table_height(frame):
    if isinstance(frame, pl.LazyFrame):
        return frame.select(pl.len()).collect(engine="streaming").item()
    return frame.height


def table_slice(frame, first, count):
    page = frame.slice(first, count)
    return page.collect(engine="streaming") if isinstance(page, pl.LazyFrame) else page


def paged_table(ui, frame, *, key, label, column_config=None, page_size=500, transform=None,
                preceding=0, empty_caption=None, height=None):
    """Slice before calculating display columns and return only the displayed page."""
    if height is None:
        height = table_height(frame)
    if not height and empty_caption:
        ui.caption(empty_caption)
        return
    page = 1
    if height > page_size:
        pages = (height + page_size - 1) // page_size
        page = ui.number_input(f'{label} page', min_value=1, max_value=pages, value=1, step=1, key=key)
        first = (page - 1) * page_size
        ui.caption(f'Rows {first + 1:,}–{min(first + page_size, height):,} of {height:,}. All rows are saved in the run.')
    first = (page - 1) * page_size
    # Period returns at a page boundary use the preceding valuation.
    before = min(first, preceding)
    shown = table_slice(frame, first - before, page_size + before)
    if transform is not None:
        shown = transform(shown)
    displayed = shown.slice(before)
    ui.dataframe(displayed, hide_index=True,
                 **({'column_config': column_config} if column_config is not None else {}))
    return displayed
