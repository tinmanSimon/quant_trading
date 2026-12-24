from types import SimpleNamespace

import polars as pl

from dashboard.backtest_tables import local_datasets, paged_table
from research import Research
from test_dashboard_processed_backtest import _source, _open, _small_strategy


def test_parameter_edit_does_not_rerun_or_redraw_old_results(tmp_path, monkeypatch):
    import dashboard.pages.backtest as page
    research = Research(tmp_path / 'data', tmp_path / 'runs')
    _source(research)
    app = _open(monkeypatch, research)
    _small_strategy(app)
    counts = {'run': 0, 'render': 0, 'catalog': 0}
    run, show, discover = research.backtest, page._show_result, research.pipeline.list_datasets

    def running(*args, **kwargs):
        counts['run'] += 1
        return run(*args, **kwargs)

    def showing(*args, **kwargs):
        counts['render'] += 1
        return show(*args, **kwargs)

    def discovery(*args, **kwargs):
        counts['catalog'] += 1
        return discover(*args, **kwargs)

    monkeypatch.setattr(research, 'backtest', running)
    monkeypatch.setattr(page, '_show_result', showing)
    monkeypatch.setattr(research.pipeline, 'list_datasets', discovery)
    next(b for b in app.button if b.label == 'Validate all data and run').click().run()
    assert not app.exception and not app.error
    saved_id = app.session_state['backtest-run'].run_id
    before = dict(counts)
    # Change a valid alpha lookback in the file after a completed run.
    from research.strategies import loader
    path = loader.project_root() / "private_strategies/alphas/test.py"
    path.write_text(path.read_text().replace('"1d", 2)', '"1d", 3)'))
    app.button(key="backtest-reload-files").click().run()
    assert not app.exception and not app.error
    assert counts == before
    assert 'backtest-run' not in app.session_state
    assert any('previous result is available in Saved runs' in message.value for message in app.info)
    assert research.load_run(saved_id).run_id == saved_id
    assert not app.get('plotly_chart')


def test_manifest_is_only_rendered_on_request(tmp_path, monkeypatch):
    research = Research(tmp_path / 'data', tmp_path / 'runs')
    _source(research)
    app = _open(monkeypatch, research)
    _small_strategy(app)
    next(b for b in app.button if b.label == 'Validate all data and run').click().run()
    # Small metrics JSON is present; the full manifest isn't serialized yet.
    assert len(app.json) == 1
    next(c for c in app.checkbox if c.label == 'Show full manifest').check().run()
    assert not app.exception and not app.error
    assert len(app.json) == 2


def test_catalog_cache_refreshes_on_catalog_wal_and_store_changes(tmp_path):
    path = tmp_path / 'catalog.duckdb'
    path.write_bytes(b'one')
    calls = []
    def discover(query):
        calls.append(query.layer)
        return [len(calls)]
    research = SimpleNamespace(pipeline=SimpleNamespace(store=SimpleNamespace(catalog_path=path), list_datasets=discover))
    state = {}
    assert local_datasets(research, 'raw', state) == [1]
    assert local_datasets(research, 'raw', state) == [1]
    path.write_bytes(b'two revision')
    assert local_datasets(research, 'raw', state) == [2]
    path.with_suffix('.duckdb.wal').write_bytes(b'pending transaction')
    assert local_datasets(research, 'raw', state) == [3]
    assert local_datasets(research, 'processed', state) == [4]


def test_large_tables_send_only_the_selected_page():
    class UI:
        def number_input(self, *args, **kwargs):
            return 3
        def caption(self, text):
            self.text = text
        def dataframe(self, frame, **kwargs):
            self.frame = frame
    ui = UI()
    source = pl.DataFrame({'value': range(1201)})
    paged_table(ui, source, key='example', label='Orders')
    assert ui.frame.height == 201
    assert ui.frame['value'][0] == 1000
    assert source.height == 1201
