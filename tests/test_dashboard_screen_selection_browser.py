"""Use real grid clicks to check the ordering of Streamlit's original row indices."""

import pytest

from research import Research
from test_dashboard_chart_streamlit import _run_streamlit_browser
from test_screen_history_master import _raw
from test_security_histories import Listing, SecurityMaster, day


_APP = """
from pathlib import Path
import polars as pl
import streamlit as st
from dashboard.components.screen_history import selectable_report
from dashboard.pages.market_data import _data_page
from dashboard.state import workspace
from research import Research

st.set_page_config(layout="wide")
workspace.DEFAULT_DIRECTORY = Path("test-workspace")
if st.sidebar.radio("Navigate", ["Screening", "Market data"], key="dashboard-page") == "Screening":
    frame = pl.DataFrame({"ticker": ["ALF", "BAY", "CAT", "DAY", "EEL"],
                          "avg_liquidity_1d": [200., 100., 400., 500., 300.]})
    symbols = ["SID_" + str(i) * 32 for i in range(1, 6)]
    with st.tabs(["Matches", "Nonmatches"])[0]:
        selectable_report(frame, symbols, dict(layer="raw", provider="massive"), "screen-manual", "daily")
else:
    _data_page(Research())
"""

_INTERACTIONS = r"""
(async () => {
    const result = document.createElement('pre');
    result.id = 'result';
    result.textContent = 'PENDING';
    document.body.appendChild(result);
    async function until(fn, message) {
        const deadline = performance.now() + 10000;
        while (performance.now() < deadline) {
            if (fn()) return;
            await new Promise(resolve => setTimeout(resolve, 50));
        }
        throw new Error(message + ' / ' + document.body.innerText.slice(-800));
    }
    const grid = () => document.querySelector('[data-testid="data-grid-canvas"]');
    const send = () => document.querySelector('.st-key-screen-manual-market button');
    async function click(el, x, y, shift = false) {
        const b = el.getBoundingClientRect();
        window.__testClick = {x: b.x + x, y: b.y + y, modifiers: shift ? 8 : 0};
        await until(() => !window.__testClick, 'Click not delivered');
    }
    async function select(row, count, shift = false) {
        const height = grid().getBoundingClientRect().height / 6;
        await click(grid(), 17, height * (row + 0.5), shift);
        await until(() => document.body.innerText.includes(count + ' of 5 selected')
            && send()?.disabled === (count === 0), 'Unexpected selection after clicking row ' + row);
    }
    try {
        await until(() => grid()?.width && send()?.disabled, 'Missing selection controls');
        await click(grid(), grid().getBoundingClientRect().width * 0.75, 17);
        await until(() => grid().querySelector('tbody td')?.textContent === 'BAY', 'Liquidity sort failed');
        await select(0, 5);
        await select(0, 0);
        await select(1, 1);
        await select(4, 4, true);
        await select(2, 3);
        send().click();
        const picker = () => document.querySelector('.st-key-browse-symbol button[aria-haspopup="listbox"]');
        await until(() => picker() && document.querySelector('.js-plotly-plot'), 'Market data did not open');
        const chart = document.querySelector('.js-plotly-plot');
        if (!chart.layout.title.text.includes('BAY') || document.body.innerText.includes('SID_'))
            throw new Error('Wrong chart title or visible security ID');
        await click(picker(), 12, 12);
        const options = () => [...document.querySelectorAll('[role="listbox"][aria-label="Ticker"] [role="option"]')];
        await until(() => options().map(el => el.textContent.trim()).join(',') === 'BAY,EEL,CAT,ALF,DAY',
                    'Unexpected ticker order');
        const marked = options().filter(el => getComputedStyle(el.querySelector('[data-item-hl]'), '::after')
            .content.includes('from screening'));
        if (marked.map(el => el.textContent.trim()).join(',') !== 'BAY,EEL,CAT')
            throw new Error('Highlights do not match selected rows');
        result.textContent = 'PASS';
    } catch (error) {
        result.textContent = 'FAIL ' + error.message;
    }
})();
"""


@pytest.mark.browser
def test_sorted_shift_range_select_all_and_market_highlight_order(tmp_path):
    research = Research(tmp_path / "data", tmp_path / "runs")
    master = SecurityMaster(tuple(Listing("SID_" + str(i) * 32, symbol, day(2), day(4), "stocks")
                                  for i, symbol in enumerate(("ALF", "BAY", "CAT", "DAY", "EEL"), 1)), "a" * 64)
    for symbol in master.by_id:
        _raw(research, master, symbol, [2, 3, 4])
    app = tmp_path / "screen.py"
    app.write_text(_APP)
    _run_streamlit_browser(tmp_path, app, _INTERACTIONS, native_clicks=True, viewport=(1460, 1000))
