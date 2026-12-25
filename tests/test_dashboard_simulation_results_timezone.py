"""Portfolio displays use market time while the ledger retains UTC instants."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from streamlit.testing.v1 import AppTest

from dashboard.components import simulation_results
from research.simulation import Run, Simulator
from test_dashboard_historic_simulation import _APP, _check, page, workspace


def test_growth_distinguishes_the_repeated_hour(monkeypatch):
    start = datetime(2024, 11, 3, 5, 30, tzinfo=UTC)
    run = Run("fold", "raw", "yahoo", (), start, start, Decimal(10000), Decimal(10000))
    run.record(start)
    run.advance(start + timedelta(hours=1), [])
    figures = []
    monkeypatch.setattr(simulation_results, "display_zone", lambda: ZoneInfo("America/New_York"))
    monkeypatch.setattr(simulation_results.st, "plotly_chart", lambda fig, **kwargs: figures.append(fig))
    simulation_results.growth(run)
    trace = figures[0].data[0]
    axis = figures[0].layout.xaxis
    assert trace.x[1] - trace.x[0] == 3_600_000
    assert trace.text == ("2024-11-03 01:30:00 EDT", "2024-11-03 01:30:00 EST")
    assert "%{text}" in trace.hovertemplate
    assert list(axis.tickvals) == sorted(set(axis.tickvals))
    assert axis.ticktext[0].endswith("01:30:00 EDT") and axis.ticktext[-1].endswith("01:30:00 EST")


def test_archived_ledgers_and_exports_show_local_instants(workspace, monkeypatch):
    simulator = Simulator(workspace)
    start = datetime(2024, 1, 5, 14, 29, 53, tzinfo=UTC)
    run = simulator.start(start=start, layer="raw", provider="yahoo", tickers=["ABC"])
    run = simulator.place(run, symbol="ABC", quantity=1, side="buy", limit=104)
    run = simulator.finish(simulator.advance(run, 1, "day"))
    downloads = {}

    def capture(label, data, **kwargs):
        downloads[label] = data

    monkeypatch.setattr(simulation_results.st, "download_button", capture)
    app = page(_check(AppTest.from_string(_APP, default_timeout=20).run()), "Historic simulation")
    history = next(df.value for df in app.dataframe if "Final value" in df.value)
    assert history["Start"][0] == "2024-01-05 09:29:53 EST"
    assert history["End"][0] == "2024-01-06 09:29:53 EST"
    assert "2024-01-05 09:29:53 EST" in app.selectbox(key="simulation-result").options[0]
    orders = next(df.value for df in app.dataframe if "Submitted" in df.value)
    assert orders["Submitted"][0] == "2024-01-05 09:29:53 EST"
    assert orders["Placed"][0] == "2024-01-05 09:30:00 EST"
    assert orders["Filled"][0] == "2024-01-05 16:00:00 EST"
    for ledger in ("positions", "orders", "trades", "account"):
        assert "2024-01-05 16:00:00 EST" in downloads[f"Download {ledger} CSV"]()
    _check(app.selectbox(key="simulation-timezone").set_value("UTC").run())
    assert "2024-01-05 14:29:53 UTC" in app.selectbox(key="simulation-result").options[0]
    assert "2024-01-05 21:00:00 UTC" in downloads["Download trades CSV"]()
    assert simulator.result(run.run_id) == run


def test_saved_research_distinguishes_session_dates_from_instants():
    midnight = "2024-01-05T00:00:00+00:00"
    zone = ZoneInfo("America/New_York")
    assert simulation_results._research_time(midnight, zone, "1d") == "2024-01-05"
    assert simulation_results._research_time(midnight, zone, "1h") == "2024-01-04 19:00:00 EST"
    assert simulation_results._research_time(midnight, zone) == "2024-01-04 19:00:00 EST"
