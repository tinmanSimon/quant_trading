"""Exercise the actual Streamlit form callbacks, run switch and chart in headless Chrome."""

from datetime import timedelta
from decimal import Decimal
import http.client
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

import polars as pl
import pytest

from data_pipeline import DataRequest
from research import Research
from research.simulation import Simulator
from test_dashboard_chart_browser import _run_browser_document


_JOURNEY = r"""
(async () => {
    const output = document.createElement('pre');
    output.id = 'result';
    output.textContent = 'PENDING';
    document.body.appendChild(output);
    const button = (name, root = document) => [...root.querySelectorAll('button')]
        .find(e => e.innerText.trim().endsWith(name));
    const label = name => [...document.querySelectorAll('label')].find(e => e.innerText.trim() === name);
    const has = text => document.body.innerText.includes(text);
    const pause = ms => new Promise(resolve => setTimeout(resolve, ms));
    const ready = () => !document.querySelector('[data-test-script-state="running"]');
    async function until(fn, message) {
        const deadline = performance.now() + 12000;
        while (performance.now() < deadline) {
            if (document.querySelector('[data-testid="stException"]')) break;
            if (ready() && fn()) return;
            await pause(80);
        }
        throw new Error(message + ' / ' + document.body.innerText.slice(-1600));
    }
    async function start() {
        await until(() => label("All tickers"), "No universe control");
        label("All tickers").querySelector("input").click();
        await until(() => button("Start new simulation") && !button("Start new simulation").disabled, "No start button");
        button("Start new simulation").click();
        await until(() => button("Place order") && !has("All tickers"), "Did not enter simulation");
    }
    async function nativeClick(element) {
        element.scrollIntoView({block: "center", behavior: "instant"});
        await new Promise(requestAnimationFrame);
        const box = element.getBoundingClientRect();
        window.__testClick = {x: box.x + box.width / 2, y: box.y + box.height / 2};
        await until(() => !window.__testClick, "Native click was not delivered");
    }
    async function checkMarketControls() {
        const main = document.querySelector('[data-testid="stMain"]');
        const widget = key => main.querySelector(".st-key-browse-" + key);
        function sameRow(...elements) {
            const boxes = elements.map(element => element.getBoundingClientRect());
            return Math.max(...boxes.map(b => b.top)) < Math.min(...boxes.map(b => b.bottom))
                && boxes.every((box, i) => !i || box.left >= boxes[i - 1].right - 1);
        }
        if (widget("search") || main.querySelector('input[aria-label="Find a ticker"]'))
            throw new Error("The separate ticker search is still displayed");
        if (!sameRow(widget("layer"), widget("symbol"), widget("series")))
            throw new Error("Source controls are not in one row");
        const dates = main.querySelectorAll('[data-testid="stDateInput"]');
        if (dates.length !== 2 || !sameRow(...dates, widget("timezone")))
            throw new Error("Dates and timezone are not in one row");
        const help = widget("symbol").querySelector('[data-testid="stTooltipIcon"] button');
        if (!help) throw new Error("The ticker selector has no help icon");
        help.dispatchEvent(new PointerEvent("pointerover", {bubbles: true, pointerType: "mouse"}));
        await until(() => document.querySelector('[data-testid="stTooltipContent"]')?.innerText.trim(),
            "Hovering over the ticker help did not show an explanation");
        help.dispatchEvent(new PointerEvent("pointerout", {bubbles: true, pointerType: "mouse"}));
        const sources = widget("sources").querySelector("button");
        sources.click();
        await until(() => document.querySelector(".st-key-browse-provider")?.getBoundingClientRect().height > 0
                        && label("One exact revision"), "Source and revision controls did not open");
        sources.click();
    }
    async function checkChartLayout(chart, axes) {
        await until(() => axes.every(name => {
            const axis = chart._fullLayout?.[name];
            const top = chart.getBoundingClientRect().top + axis?._offset;
            return top >= 0 && axis._length > 0 && top + axis._length <= innerHeight + 1;
        }), "A market chart panel is outside the viewport");
        await until(() => {
            const title = chart.querySelector(".g-x" + axes.length + "title");
            return title && title.getBoundingClientRect().bottom <= innerHeight;
        }, "The time axis is cut off below the last chart panel");
        if (chart.parentElement.innerText.includes("Unable to draw the chart"))
            throw new Error("The market chart reported a rendering failure");
        for (const below of [button("Reload analyses"), button("Add logic"),
                             document.querySelector(".st-key-browse-metadata-open")]) {
            if (!below || below.getBoundingClientRect().top < chart.getBoundingClientRect().bottom - 1)
                throw new Error("Chart settings or metadata are missing or above the price chart");
        }
    }
    async function advanceFromChart() {
        const chart = () => document.querySelector(".js-plotly-plot");
        const candles = () => chart()?.data?.find(trace => trace.type === "candlestick");
        const obv = () => chart()?.data?.find(trace => trace.name === "OBV");
        label("Market data").click();
        await until(() => candles()?.close.length === 3 && button("Add logic"), "Missing first session bars");
        await checkMarketControls();
        await checkChartLayout(chart(), ["yaxis", "yaxis2"]);
        button("Add logic").click();
        await until(() => has("Unapplied changes"), "Could not add on-balance volume");
        // Two separate instances exercise the minimum height of stacked panels
        // on a short laptop screen without needing another warm-up period.
        button("Add logic").click();
        await until(() => has("2. On-balance volume"), "Could not add the second panel");
        button("Apply").click();
        await until(() => obv()?.y.join() === "1,2,1", "Incorrect initial indicator");
        await checkChartLayout(chart(), ["yaxis", "yaxis2", "yaxis3", "yaxis4"]);
        await Plotly.relayout(chart(), {"xaxis.range": [0.5, 2.5]});
        await until(() => chart().layout.xaxis.range[0] === 0.5, "Could not zoom to two candles");
        chart().scrollIntoView({block: "start", behavior: "instant"});
        const chartTop = chart().getBoundingClientRect().top;
        const sidebar = document.querySelector('[data-testid="stSidebar"]');
        const shortcut = button("Advance time", sidebar);
        if (!shortcut || !(label("Saved runs").compareDocumentPosition(shortcut) & Node.DOCUMENT_POSITION_FOLLOWING))
            throw new Error("Missing shortcut below the navigation menu");
        shortcut.click();
        await until(() => sidebar.innerText.includes("2024-01-04 09:30:00 EST") && candles()?.close.length === 6
            && candles().close.at(-1) === 195.78 && chart().layout.xaxis.range.join() === "3.5,5.5",
            "The chart did not follow the clock to the latest completed candle");
        await until(() => obv()?.y.join() === "1,2,1,2,3,2" && obv().x.at(-1) === 5,
            "The applied indicator did not refresh with the candles");
        if (!label("Market data").querySelector("input").checked) throw new Error("Advancing switched pages");
        const bounds = chart().getBoundingClientRect();
        if (bounds.top >= innerHeight || bounds.bottom <= 0) throw new Error("The chart scrolled out of view");
        if (Math.abs(bounds.top - chartTop) > 2) throw new Error("Advancing reset the chart scroll position");
        await nativeClick(document.querySelector('.st-key-browse-timezone button[aria-haspopup="listbox"]'));
        const utc = () => [...document.querySelectorAll('[role="option"]')].find(e => e.innerText.trim() === "UTC");
        await until(utc, "UTC was not offered as a chart timezone");
        await nativeClick(utc());
        await until(() => sidebar.innerText.includes("2024-01-04 14:30:00 UTC")
            && chart()?.layout?.meta?.bar_labels?.[0] === "2024-01-02T14:30:00"
            && candles()?.close.length === 6 && obv()?.y.join() === "1,2,1,2,3,2",
            "Changing the chart timezone did not update both clocks and preserve the visible data");
        label("Historic simulation").click();
        await until(() => button("Place order") && has("Trades (2)"), "Could not return to the same account");
    }
    try {
        await until(() => label("Historic simulation"), "Missing dashboard navigation");
        label("Historic simulation").click();
        await start();
        if (label("Fetch") || label("Delete data")) throw new Error("Unscoped navigation is still visible");
        for (const [label, value] of [["Shares", "1.12500001"], ["Limit price", "190"]]) {
            const input = document.querySelector('input[aria-label="' + label + '"]');
            input.focus();
            Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set.call(input, value);
            input.dispatchEvent(new Event('input', {bubbles: true}));
            input.blur();
        }
        await pause(100);
        button("Place order").click();
        await until(() => has("Order #1 queued") && button("Cancel order"), "Limit was not queued");
        button("Advance time", document.querySelector('[data-testid="stMain"]')).click();
        await until(() => has("2 new fills") && has("Trades (2)") && !button("Cancel order"), "No fills on advance");
        await advanceFromChart();
        const replacement = [...document.querySelectorAll('summary')].find(e => e.innerText.includes("Start another"));
        replacement.click();
        await start();
        await until(() => has("Previous simulation saved") && has("Trades (0)"), "Replacement reused the old account");
        button("End simulation").click();
        await until(() => has("Past simulations") && label("Fetch") && !button("Advance time")
                    && document.querySelector(".js-plotly-plot"),
                    "History did not open");
        output.textContent = "PASS";
    } catch (error) {
        output.textContent = "FAIL: " + error.stack;
    }
})();
"""


@pytest.mark.browser
@pytest.mark.parametrize("viewport", [(1280, 720), (1440, 1050)])
def test_historic_trading_journey(tmp_path, sample_ohlcv_frame, viewport):
    base = Research(tmp_path / "data", tmp_path / "runs")
    start = sample_ohlcv_frame["timestamp"][0]
    # The third session has opened, but none of its bars should appear yet.
    sessions = [sample_ohlcv_frame.with_columns(
        pl.col("timestamp").dt.offset_by(f"{day}d"), pl.col("open", "high", "low", "close") + 10 * day,
        volume=pl.lit(1.0),
    ) for day in range(3)]
    request = DataRequest("AAPL", start, start + timedelta(days=3), timeframe="1h")
    base.pipeline.ingest_frame(request, pl.concat(sessions))
    app = tmp_path / "trading.py"
    app.write_text(
        "from pathlib import Path\nfrom dashboard import app, workspace\n"
        "from research.analysis.scripting import discovery\nfrom research.strategies import loader\n"
        "discovery.project_root = loader.project_root = lambda: Path.cwd()\n"
        # Use a real built-in with no warmup and a deterministic initial choice.
        "from dashboard.market_data import analysis_controls\n"
        "from research.analysis import LogicRegistry\n"
        "from research.analysis.builtins.indicators import OBVLogic\n"
        "registry = LogicRegistry()\nregistry.register_class(OBVLogic)\n"
        "analysis_controls.discover_logics = lambda: registry\n"
        "workspace.DEFAULT_DIRECTORY = Path.cwd() / 'workspaces'\napp.main()\n"
    )
    with socket.socket() as available:
        available.bind(("127.0.0.1", 0))
        port = available.getsockname()[1]
    env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1] / "src"))
    with (tmp_path / "streamlit.log").open("w+") as log:
        process = subprocess.Popen([
            sys.executable, "-m", "streamlit", "run", str(app), "--server.headless=true",
            "--server.address=127.0.0.1", f"--server.port={port}", "--browser.gatherUsageStats=false",
        ], cwd=tmp_path, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(150):
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
                try:
                    conn.request("GET", "/_stcore/health")
                    if conn.getresponse().status == 200:
                        break
                except OSError:
                    time.sleep(.1)
                finally:
                    conn.close()
            else:
                log.seek(0)
                pytest.fail(log.read())
            _run_browser_document(tmp_path, url=f"http://127.0.0.1:{port}", browser_js=_JOURNEY,
                                  screenshot_path=tmp_path / "history.png", timeout_seconds=60, native_clicks=True,
                                  viewport=viewport)
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
    sim = Simulator(base)
    assert not sim.active()
    assert [r["fills"] for r in sim.history()] == [0, 2]
    prior = sim.result(sim.history()[1]["run_id"])
    assert prior.start == start and prior.now == start + timedelta(days=2)
    assert [t.quantity for t in prior.trades] == [1, Decimal("0.12500001")]
    assert prior.orders[0].quantity == Decimal("1.12500001")
