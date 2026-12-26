"""Use the dashboard's actual selectors and a temporary, two-bar strategy across AACI -> XRPN."""
from pathlib import Path
from tempfile import TemporaryDirectory
from streamlit.testing.v1 import AppTest
from inventory import build_data,root
import json

def verify():
    pipeline=json.loads((root/'rebuild/summary.json').read_text())
    pid=pipeline['feeds']['1d']['pipeline_id']
    sid='SID_A15592AF673F4B2090C177D3ACBDABE1'
    with TemporaryDirectory() as temp:
        base=Path(temp)
        for folder in ('alphas','strategies'):
            (base/'private_strategies'/folder).mkdir(parents=True)
        (base/'private_strategies/alphas/test.py').write_text("""
from research import AlphaLibrary
alphas = AlphaLibrary()
alphas.add("distance", "sma_distance", "1d", 2)
""")
        (base/'private_strategies/strategies/test.py').write_text("""
from research import StrategyLibrary
strategies = StrategyLibrary()
strategy = strategies.create("check", "Hold across a symbol change", "1d", allow_overnight=True)
@strategy.buy(alphas=["distance"])
def enter(ctx):
    return ctx.alpha("distance") > -1
@strategy.sell(alphas=["distance"])
def sell(ctx):
    return ctx.alpha("distance") < -1
""")
        code=f"""
import streamlit as st
from datetime import date
from pathlib import Path
from research.strategies import loader
base=Path({temp!r})
loader.project_root=lambda:base
from research import Research
from data_pipeline.storage.validation_cache import ValidationCache
import dashboard.state.workspace as workspace
workspace.DEFAULT_DIRECTORY=base/'workspaces'
from dashboard.pages.backtest import _backtest_page,backtest_memory
app=Research({str(build_data.resolve())!r},base/'runs')
app.pipeline.store.lock_timeout=35
app.pipeline.store.validation_cache=ValidationCache(base/'cache')
if not st.session_state.get('seeded'):
    m=backtest_memory(app)
    assert m.path.is_relative_to(base)
    m.values['widgets'].update({{'backtest-layer':'processed','backtest-provider':'massive',
        'backtest-research-mode':'adjusted_price','backtest-start':date(2025,10,24),'backtest-end':date(2025,11,6),
        'backtest-separate-pipelines':True, 'backtest-pipeline-massive-1d':{pid!r},
        'backtest-paste-tickers':True,'backtest-ticker-list':'AACI_2025,XRPN',
        'backtest-alpha-file':'private_strategies/alphas/test.py',
        'backtest-strategy-file':'private_strategies/strategies/test.py',
        'backtest-strategy-source':'files'}})
    st.session_state.seeded=True
_backtest_page(app)
"""
        ui=AppTest.from_string(code,default_timeout=240)
        def run():
            ui.run()
            err=[str(b.value)[:318] for b in [*ui.exception,*ui.error]]
            print('Errors',err,'warnings',[str(b.value)[:147] for b in ui.warning][:4],flush=True)
            print('Selections',[(x.key,str(x.value)[:36]) for x in ui.selectbox][:11],flush=True)
            assert not err
        run()
        assert ui.radio(key='backtest-layer').value=='processed' and ui.radio(key='backtest-research-mode').value=='adjusted_price'
        choices=ui.selectbox(key='backtest-pipeline-massive-1d')
        assert choices.value==pid
        assert any(pipeline['snapshot'][:12] in o and 'Permanent IDs' in o for o in choices.options)
        assert any('2 names resolved to 1 distinct holding' in box.value for box in ui.caption)
        button=ui.button(key='backtest-submit')
        assert not button.disabled
        button.click()
        run()
        result=ui.session_state['backtest-run']
        m=result.manifest
        assert m['tickers']==[sid] and m['corporate_action_adjustment']['snapshot_checksum']==pipeline['snapshot']
        open_positions=result.results[0].open_positions.to_dicts()
        assert len(open_positions)==1 and open_positions[0]['symbol']==sid
        assert abs(open_positions[0]['last_price']-10.26)<1e-10
        assert [p['ticker'] for p in m['security_history'][sid]]==['AACI','XRPN']
        out='live' if build_data.resolve()==Path('data').resolve() else 'stage'
        checked=dict(snapshot=pipeline['snapshot'],pipeline=pid,names=['AACI_2025','XRPN'],positions=open_positions,history=m['security_history'][sid])
        (root/f'ui-{out}-backtest.json').write_text(json.dumps(checked,indent=2,default=str)+'\n')
        print('Checked',out,'Backtest',open_positions)
if __name__=='__main__':verify()
