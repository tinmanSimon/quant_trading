"""Exercise the actual dashboard with temporary preferences and no provider calls."""
from pathlib import Path
import json
from tempfile import TemporaryDirectory
import sys
from time import monotonic
from streamlit.testing.v1 import AppTest
from inventory import build_data,root,read_csv

def verify(tf,preview):
    if '--diagnose' in sys.argv:
        import faulthandler
        faulthandler.dump_traceback_later(35,repeat=True)
    job=json.loads((root/'rebuild/summary.json').read_text())
    key=job['snapshot']
    selected=job['feeds'][tf]['pipeline_id']
    source='1d' if tf=='1d' else '15m'
    old='d708fcbe2e34'
    with TemporaryDirectory() as temp:
        code=f"""
import streamlit as st
from pathlib import Path
import dashboard.state.workspace as workspace
from research import Research
from data_pipeline.storage.validation_cache import ValidationCache
from data_pipeline.corporate_actions.providers import MassiveActionProvider
from dashboard.pages.processing import processing_page,processing_memory
def forbid(*args,**kwargs):raise RuntimeError('Unexpected provider request')
MassiveActionProvider.fetch=forbid
base=Path({temp!r})
workspace.DEFAULT_DIRECTORY=base/'workspaces'
app=Research({str(build_data.resolve())!r},base/'runs')
app.pipeline.store.lock_timeout=30
app.pipeline.store.validation_cache=ValidationCache(base/'cache')
if not st.session_state.get('seeded'):
    m=processing_memory(app)
    assert m.path.is_relative_to(base)
    m.values['widgets'].update({{'process-provider':'massive','process-timeframe':{source!r},
        'process-paste-tickers':True,'process-ticker-list':'AACI_2025,XRPN,AACI_2025'}})
    st.session_state.seeded=True
processing_page(app)
"""
        started=monotonic()
        ui=AppTest.from_string(code,default_timeout=300)
        def run():
            ui.run()
            err=[str(b.value)[:295] for b in [*ui.exception,*ui.error]]
            print(round(monotonic()-started,1),err,'warnings',[str(b.value)[:117] for b in ui.warning][:4],flush=True)
            assert not err
        run()
        assert ui.checkbox(key='process-permanent-ids').value
        assert ui.selectbox(key='process-snapshot').value==key
        opts=ui.selectbox(key='process-snapshot-pipeline')
        print('Snapshot',key[:12],opts.options,flush=True)
        assert any('1 security from 2 unique names' in b.value for b in ui.caption)
        opts.set_value(selected)
        ui.button(key='process-load-snapshot').click()
        run()
        assert any(selected in b.value for b in ui.caption),[b.value[:103] for b in ui.caption][-10:]
        assert any(key[:12] in b.value for b in ui.caption)
        if preview:
            next(b for b in ui.button if b.label=='Preview processing').click()
            run()
            assert any('SID_A15592AF673F4B2090C177D3ACBDABE1' in x.value for x in ui.markdown)
            assert any('full selected input' in x.value for x in ui.caption)
        result=dict(snapshot=key,permanent_ids=True,source=source,tf=tf,pipeline=selected,options=opts.options,preview=preview)
        if '--large' in sys.argv:
            names=[r['ticker'] for r in read_csv(root/'tickers-2940-final.csv')]
            ui.text_area(key='process-ticker-list').set_value(','.join(names))
            run()
            selected_ids={s for n in read_csv(root/'tickers-2940-final.csv') for s in n['security_ids'].split(' | ')}
            expected=len(selected_ids & {r['symbol'] for r in read_csv(root/f'rebuild/{tf}-verified.csv')})
            count=next(b.value for b in ui.caption if 'unique names' in b.value)
            print(count,flush=True)
            assert f'{expected:,} securities from 2,940 unique names' in count
            result['bulk']=count
        if '--legacy' in sys.argv:
            # Work from a clean widget list so a pinned ID pipeline cannot be
            # left loaded on an older vendor source in the temporary session.
            legacy_code=code.replace("workspace.DEFAULT_DIRECTORY=base/'workspaces'", "workspace.DEFAULT_DIRECTORY=base/'legacy'")
            ui=AppTest.from_string(legacy_code.replace('process-paste-tickers\':True', "process-permanent-ids':False,'process-paste-tickers':True"),default_timeout=240)
            run()
            choices=ui.selectbox(key='process-snapshot').options
            assert any(old in choice for choice in choices)
            assert all(key[:12] not in choice for choice in choices)
            result['preserved_snapshot']=old
        out='live' if build_data.resolve()==Path('data').resolve() else 'stage'
        (root/f'ui-{out}-{tf}.json').write_text(json.dumps(result,indent=2)+'\n')
        print('Checked',out,tf,flush=True)
if __name__=='__main__':verify(sys.argv[1],'--preview' in sys.argv)

