"""One-off local browser evidence for the two Process data selectors.

Use the project's isolated Chrome runner. Only read data and temporary workspace
state. No fetch, save or processing button is pressed in this check.
"""
from pathlib import Path
import sys
import json

import pytest

root=Path(__file__).resolve().parent
repo=root.parents[1]
sys.path.insert(0,str(repo/'tests'))
from test_dashboard_chart_streamlit import _run_streamlit_browser

@pytest.mark.browser
@pytest.mark.parametrize('permanent',[True,False])
def test_local_snapshot_selection(tmp_path,permanent,monkeypatch):
    monkeypatch.setenv('STREAMLIT_SERVER_FILE_WATCHER_TYPE','none')
    live=json.loads((root/'live-build.json').read_text())
    key=live['snapshot'] if permanent else json.loads((root/'prior-snapshots.json').read_text())[1]['checksum']
    assert key[:12]==('9be574eb8603' if permanent else 'd708fcbe2e34')
    app=tmp_path/'process_snapshot.py'
    inputs={'process-provider':'massive','process-timeframe':'15m','process-permanent-ids':permanent,
            'process-paste-tickers':True,
            'process-ticker-list':'AACI_2025, XRPN' if permanent else 'AACI_2025'}
    selection={'process-snapshot':key}
    if permanent:selection['process-snapshot-pipeline']=live['feeds']['4h']['pipeline_id']
    app.write_text(f"""
from pathlib import Path
import streamlit as st
from research import Research
from data_pipeline.storage.validation_cache import ValidationCache
from data_pipeline.corporate_actions.providers import MassiveActionProvider
import dashboard.state.workspace as workspace
from dashboard.pages.processing import processing_page,processing_memory
st.set_page_config(page_title="Quant research",layout="wide")
def local_only(*a,**kw):
    raise RuntimeError('No vendor calls in this check')
MassiveActionProvider.fetch=local_only
base=Path.cwd()
workspace.DEFAULT_DIRECTORY=base/'workspaces'
app=Research({str(repo/'data')!r},base/'runs')
app.pipeline.store.lock_timeout=60
app.pipeline.store.validation_cache=ValidationCache(base/'cache')
if not st.session_state.get('seeded'):
    m=processing_memory(app)
    assert m.path.is_relative_to(base)
    m.values['widgets'].update({inputs!r})
    st.session_state.update({selection!r})
    st.session_state.seeded=True
processing_page(app)
""")
    browser=r"""
(() => {
    const done = document.createElement('span');
    done.id = 'result'; done.hidden = true; done.textContent = 'PENDING';
    document.body.appendChild(done);
    async function check() {
        const deadline = Date.now()+60000;
        while (Date.now()<deadline) {
            const lines = document.body.textContent;
            const button=[...document.querySelectorAll('button')].find(el=>el.textContent.trim()==='Load snapshot pipeline');
            const values=[...document.querySelectorAll('input[role="combobox"]')].map(e=>e.value);
            if (button && values.some(v=>v.startsWith('snapshot KEY')) && lines.includes('Use permanent security IDs') &&
                lines.includes('Saved corporate-action snapshot') && lines.includes('Pipeline for this snapshot')) {
                const toggle=document.querySelector('input[aria-label="Use permanent security IDs"]');
                const input=toggle?.closest('label');
                if (!input || toggle.checked !== EXPECTED) throw Error('Wrong checkbox state');
                if (EXPECTED && !lines.includes('Each security ID is processed once')) throw Error('Wrong history caption');
                if (!lines.includes('1 active raw batch ·')) throw Error('Wrong batch count');
                if (!values.includes('massive') || !values.includes('15m')) throw Error('Unexpected raw inputs');
                if (EXPECTED && !values.some(v=>v.includes('71eb686bae5a'))) throw Error('Wrong 4h pipeline');
                await new Promise(resolve=>setTimeout(resolve,700));
                if (button.disabled) throw Error('The saved pipeline is unavailable');
                done.textContent='PASS';
                return;
            }
            await new Promise(resolve=>setTimeout(resolve,100));
        }
        throw Error('Missing selection');
    }
    check().catch(err=>done.textContent=String(err));
})();
""".replace('KEY',key[:12]).replace('EXPECTED',json.dumps(permanent))
    shot=tmp_path/'process.png'
    _run_streamlit_browser(tmp_path,app,browser,screenshot_path=shot,timeout_seconds=75,viewport=(1100,1430))
    assert shot.stat().st_size>10000
    (root/('process-data-'+key[:12]+'.png')).write_bytes(shot.read_bytes())

