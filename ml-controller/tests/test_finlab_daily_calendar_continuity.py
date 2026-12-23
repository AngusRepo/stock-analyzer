import importlib.util,sys,types
from pathlib import Path
from urllib.parse import parse_qs,urlparse
import pandas as pd
import polars as pl
import pytest
from services.finlab_canonical_materializer import materialize_finlab_canonical_outputs,build_source_sessions

ROOT=Path(__file__).resolve().parents[2]

def load_tool(monkeypatch):
    spec=importlib.util.spec_from_file_location('finlab_calendar_continuity_tool',ROOT/'tools/finlab_v4_remote_backfill.py')
    tool=importlib.util.module_from_spec(spec);monkeypatch.setitem(sys.modules,spec.name,tool);spec.loader.exec_module(tool)
    return tool

def load_rights_tool():
    spec=importlib.util.spec_from_file_location('finlab_rights_adjustment_fake',ROOT/'tools/finlab_rights_adjustment.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module

def _fake_official_2026_08_json_get(url,*,label,timeout=30.0):
    parsed=urlparse(url)
    query=parse_qs(parsed.query)
    if 'type=MS' in url:
        day=query['date'][0]
        return {'stat':'OK','date':day,'tables':[{'fields':['類型','整體市場','股票'],'data':[['上漲','90','60'],['下跌','90','40']]}]}
    if parsed.hostname=='www.twse.com.tw' and 'MI_5MINS_HIST' in parsed.path:
        return {
            'date':'20260801',
            'stat':'OK',
            'data':[
                ['115/08/19','22000','22100','21900','22050'],
                ['115/08/20','22050','22150','22000','22100'],
                ['115/08/21','22100','22250','22050','22200'],
            ],
        }
    if parsed.hostname=='www.tpex.org.tw' and 'indexInfo/inx' in parsed.path:
        rows=[
            ['2026/08/19','260','262','259','261'],
            ['2026/08/20','261','263','260','262'],
            ['2026/08/21','262','264','261','263'],
        ]
        return {'date':'20260801','tables':[{'fields':['日期'],'totalCount':len(rows),'data':rows}]}
    raise AssertionError(f'unexpected official url in test: {url} (label={label})')

def test_real_daily_collector_keeps_full_calendar_before_single_date_slice(monkeypatch,tmp_path):
    tool=load_tool(monkeypatch)
    source=pd.DataFrame({str(i):[10.,11.,12.] for i in range(100)},index=pd.to_datetime(['2026-08-19','2026-08-20','2026-08-21']))
    announcement=load_rights_tool().no_rights_announcement()
    monkeypatch.setitem(sys.modules,'finlab',types.SimpleNamespace(data=types.SimpleNamespace(get=lambda key:announcement if key=='dividend_announcement' else source),login=lambda *args:None))
    monkeypatch.delenv('FINLAB_OFFICIAL_HISTORY_CACHE_PREFIX',raising=False)
    monkeypatch.setattr(tool,'login_finlab_sdk',lambda *args:None)
    monkeypatch.setattr(tool,'d1_counts',lambda start,keys=None:{})
    monkeypatch.setattr(tool,'CORE_SPECS',[tool.CORE_SPECS[0]])
    monkeypatch.setattr(tool,'official_json_get',_fake_official_2026_08_json_get)
    monkeypatch.setattr(tool.time,'sleep',lambda seconds:None)
    from services import training_us_capture,training_us_credit_capture
    monkeypatch.setattr(training_us_capture,'write_us_quote_capture',lambda **kw:None)
    monkeypatch.setattr(training_us_credit_capture,'write_us_credit_capture_soft',lambda **kw:None)
    tool.materialize_specs(years=3,run_dir=tmp_path,lanes=['daily_price'],source_start_date='2026-08-21',source_end_date='2026-08-21',generated_at='2026-08-21T14:00:00Z')
    raw=pl.read_parquet(tmp_path/'raw/daily_price/close.parquet')
    assert raw.height==1,'native daily prices remain bounded, not a full price backfill'
    sessions=build_source_sessions(tmp_path,run_id='native21',observed_at='2026-08-21T14:00:00Z',end_date='2026-08-21')
    assert [r['session_date'] for r in sessions]==['2026-08-19','2026-08-20','2026-08-21']
    assert all(r['positive_close_count']==100 for r in sessions)
    assert len(build_source_sessions(tmp_path,run_id='native21',observed_at='now',end_date='2026-08-20'))==2

def test_source_calendar_is_written_before_prices_and_ops_ack(monkeypatch,tmp_path):
    tool=load_tool(monkeypatch)
    lane=tmp_path/'raw/daily_price';lane.mkdir(parents=True)
    pl.DataFrame({'date':['2026-08-20'],**{str(i):[10.] for i in range(100)}}).write_parquet(lane/'close.parquet')
    calls=[]
    def write(statements,**kwargs):
        calls.append((kwargs.get('domain','legacy'),[s[0] for s in statements]))
        return {'total':len(statements),'success_count':len(statements),'error_count':0,'changes_total':len(statements)}
    monkeypatch.setattr(tool,'market_domain_active',lambda:True)
    monkeypatch.setattr(tool,'d1_batch_execute',write)
    monkeypatch.setattr(tool,'controller_d1_batch_execute',write)
    monkeypatch.setattr(tool,'ops_d1_batch_execute',lambda stmts,**kwargs:write(stmts,domain='ops'))
    tool.materialize_canonical_to_d1({'run_id':'native','artifact_root':str(tmp_path),'generated_at':'2026-08-20T14:00:00Z'},start_date='2026-08-20',end_date='2026-08-20',datasets=['canonical_market_daily'])
    market=next(sqls for domain,sqls in calls if domain=='market')
    assert 'INTO finlab_source_sessions_v1' in market[0]
    assert any('INTO canonical_market_daily' in sql for sql in market[1:])
    assert calls[-1][0]=='ops'


@pytest.mark.parametrize('url,host',[
    ('https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS_HIST?date=20260801&response=json','www.twse.com.tw'),
    ('https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL','openapi.twse.com.tw'),
    ('https://www.tpex.org.tw/www/indexInfo/inx?date=2026/08/01&response=json','www.tpex.org.tw'),
    ('https://mops.twse.com.tw/mops/web/t05sr01_1','mops.twse.com.tw'),
    ('https://mopsov.twse.com.tw/mops/web/ajax_t59sb09','mopsov.twse.com.tw'),
    ('https://mopsfin.twse.com.tw/opendata/t187ap45_L.csv','mopsfin.twse.com.tw'),
])
def test_autouse_guard_blocks_official_sites_across_urllib_socket_and_httpx(monkeypatch,url,host):
    import re
    import socket
    import urllib.request
    import httpx
    expected=f'^{re.escape(f"official_site_access_in_test:{host}")}$'
    with pytest.raises(pytest.fail.Exception,match=expected):
        urllib.request.urlopen(url,timeout=1)
    with pytest.raises(pytest.fail.Exception,match=expected):
        socket.getaddrinfo(host,443)
    with pytest.raises(pytest.fail.Exception,match=expected):
        socket.create_connection((host,443),timeout=1)
    with pytest.raises(pytest.fail.Exception,match=expected):
        httpx.get(url,timeout=1)
    tool=load_tool(monkeypatch)
    with pytest.raises(pytest.fail.Exception,match=expected):
        tool.official_json_get(url,label='guard_probe',timeout=1)


def test_autouse_guard_allows_localhost_and_mocked_fetch():
    import http.server
    import socket
    import threading
    import urllib.request
    import httpx

    assert socket.getaddrinfo('127.0.0.1',0)
    assert socket.getaddrinfo('localhost',80)

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'ok')
        def log_message(self,*args):
            pass

    server=http.server.HTTPServer(('127.0.0.1',0),_Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True)
    thread.start()
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{server.server_port}/health',timeout=2) as resp:
            assert resp.read()==b'ok'
    finally:
        server.shutdown()
        server.server_close()

    transport=httpx.MockTransport(lambda req:httpx.Response(200,json={'stat':'OK'}))
    with httpx.Client(transport=transport) as client:
        resp=client.get('https://www.tpex.org.tw/www/indexInfo/inx?date=2026/08/01&response=json')
        assert resp.json()=={'stat':'OK'}
