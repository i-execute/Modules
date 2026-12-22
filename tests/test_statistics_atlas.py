import asyncio
import json
from pathlib import Path
import shutil
import subprocess
import time

import pytest
from test_statistics import NOW, PATH, ROOT_ROUTER, FULLSCREEN_JS, REVIEW_GUARD_JS, run, stats


def test_guard_accepts_real_sparse_backend_payload_but_rejects_malformed_before_render():
    node=shutil.which('node')
    if not node: pytest.skip('Node required to execute the shipped UI validation')
    async def scenario(m):
        data=m._payload(); assert len(data['series'])>1 and max(data['months']) == 0
        js='''
const d=JSON.parse(process.argv[1]),copy=()=>JSON.parse(JSON.stringify(d));
if(!reviewSnapshot(d))throw Error('fresh real zero-activity report rejected');
for(const change of [x=>{x.series=[]},x=>{x.series[0]=[1]},x=>{x.heat=[[]]},x=>{x.top.cmd=[['hello', -2]]},
 x=>{x.start='2026-02-31'}, x=>{x.totals.messages='100'},x=>{x.series[0][0]=Infinity},
 x=>{x.months[0]=0.5},x=>{x.heat[0][0]=1e99},x=>{x.series[0][0]=0.5},x=>{x.accountDate={}}]) {
 let x=copy();change(x);if(reviewSnapshot(x)!==null)throw Error('malformed report was used');
}
let x=copy();delete x.top;delete x.chats;delete x.packs;delete x.stickers;delete x.account;delete x.disabled;delete x.undated;
x.totals.ms=12.55;const ok=reviewSnapshot(x);if(!ok||ok.top.cmd.length||ok.chats.groups.length||ok.disabled.length)throw Error('legacy sparse optional sections');
if('top' in x||'account' in x)throw Error('source snapshot was mutated');
x=copy();x.series=[[0,0]];x.end=x.start;if(!reviewSnapshot(x))throw Error('1-day snapshot should be valid');
x=copy();x.series.pop();if(reviewSnapshot(x)!==null)throw Error('truncated series accepted');
x=copy();x.start=x.year+'-02-01';if(reviewSnapshot(x)!==null)throw Error('series origin unverified');
x=copy();x.year=2024;x.start='2024-01-01';x.end='2024-12-31';x.best=null;x.series=Array.from({length:366},()=>[0,0]);
if(!reviewSnapshot(x))throw Error('valid leap year rejected');x.series.pop();if(reviewSnapshot(x)!==null)throw Error('leap day omitted');
x.year=2026;x.start='2026-01-01';x.end='2026-12-31';if(!reviewSnapshot(x))throw Error('valid nonleap year rejected');
'''
        subprocess.run([node,'-e',REVIEW_GUARD_JS+js,json.dumps(data)],check=True)
    run(scenario)


def test_production_bundle_validates_before_appending_private_data():
    files={k:(PATH.parent/'Storage/Statistics/WEB'/k).read_bytes() for k in stats.WEB_FILES}
    html=stats.Statistics._bundle(files)
    checked = html.index('if(!checked)return failure(true)')
    identity = html.index('if(recapAccountHint()!==requestHint)return failure(false)', checked)
    rendered = html.index('render(checked)', identity)
    assert checked < identity < rendered < html.index('protectResumedReport(checked,requestHint)', rendered)
    assert 'function reviewSnapshot(d)' in html
    assert 'function done(error,data)' in html
    assert "if(error||!data)return failure(Boolean(error))" in html
    assert FULLSCREEN_JS in html
    assert html.count("Serverless.call('Feroku_Statistics'") == 1
    assert html.count('https://telegram.org/js/telegram-web-app.js') == 1
    assert 'https://fonts.googleapis.com' not in html and 'sendBeacon' not in html


def test_calendar_all_non_disabled_greys_have_wcag_aa_text_contrast():
    assets={k:(PATH.parent/'Storage/Statistics/WEB'/k).read_bytes() for k in stats.WEB_FILES}
    html=stats.Statistics._bundle(assets)
    assert "b.style.color=tone>=118?'#000':'#fff'" in html
    for tone in range(28,235):
        channel=tone/255
        luminance=channel/12.92 if channel<=.04045 else ((channel+.055)/1.055)**2.4
        ratio=(luminance+.05)/.05 if tone>=118 else 1.05/(luminance+.05)
        assert ratio>=4.5


def test_real_cloud_panel_upgrades_352_static_once_and_keeps_source_private(tmp_path):
    from hashlib import sha256
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    files = {k: (PATH.parent / 'Storage/Statistics/WEB' / k).read_bytes() for k in stats.WEB_FILES}
    current = stats.Statistics._bundle(files)
    calls = []

    async def scenario(m):
        m.inline = SimpleNamespace(bot_id=12, bot_username='ExampleBot', bot=AsyncMock())
        m.config['TGCLOUD_TOKEN'] = 'app123:synthetic-test-secret'
        m.config['MINI_APP_LINK'] = 'https://t.me/ExampleBot/existing_root'
        m._telegram_url_status = AsyncMock(return_value='verified')
        m._healthy = AsyncMock(return_value=True)
        m._web = AsyncMock(return_value=stats.Statistics._assemble(files))
        m._edit = AsyncMock()
        m._data['recap_sync'] = [*m._sync_key(NOW)[:-1], 'studio-mono-forge-v3']
        old_hash = sha256(b'prior 3.5.2 release').hexdigest()
        assert old_hash != sha256(current.encode()).hexdigest()
        redirect = {"from": "/unrelated-page", "to": "/help", "status": 302}

        async def cli(root, *args):
            calls.append(args)
            if args == ('fetch',):
                (root / '.tgcloud').mkdir()
                (root / '.tgcloud/static.json').write_text(json.dumps({
                    'manifest': {'index.html': {'hash': stats.ROOT_HASH},
                                 'Feroku/Statistics/index.html': {'hash': old_hash},
                                 'Feroku/Statistics/health/index.html': {'hash': sha256(stats.HEALTH.encode()).hexdigest()}},
                    'config': {'redirects':[redirect]},
                }))
            elif args == ('push', 'tgcloud/endpoints/Feroku_Statistics.js', 'dist'):
                assert (root / 'dist/Feroku/Statistics/index.html').read_text() == current
                assert (root / 'dist/index.html').read_text() == ROOT_ROUTER
                assert (root / 'dist/Feroku/Statistics/health/index.html').read_text() == stats.HEALTH
                assert redirect in json.loads((root / 'tgcloud.jsonc').read_text())['static']['redirects']
                endpoint = (root / 'tgcloud/endpoints/Feroku_Statistics.js').read_text()
                assert f'ctx.initData?.user?.id !== {m._owner}' in endpoint
                assert 'app123:synthetic-test-secret' not in (current + endpoint)
                assert '"totals":' not in current
            else:
                pytest.fail(f'unexpected mock operation: {args!r}')

        m._cli = cli
        for _ in range(2):
            await m._cloud(stats._Panel(1,77), 'year')
            button=m._edit.await_args.kwargs['reply_markup'][0][0]
            assert button['url'] == 'https://t.me/ExampleBot/existing_root?startapp=statistics&mode=fullscreen'
        assert [x[0] for x in calls] == ['fetch', 'push']
        assert m._data['recap_sync'] == m._sync_key(NOW)
        m.inline.bot.send_message.assert_not_awaited()

    run(scenario)


def test_review_graph_help_is_explicit_about_directions_and_observed_zero():
    files = {k: (PATH.parent / 'Storage/Statistics/WEB' / k).read_bytes() for k in stats.WEB_FILES}
    html = stats.Statistics._bundle(files)
    assert 'if(d.previous!=null)add' in html
    assert "tr('отправлено ','sent ')+fmt(data[n][0])" in html
    assert "tr('получено ','received ')+fmt(data[n][1])" in html
    assert 'No dated sends' in html and 'No sends with a recorded time.' in html
    assert 'No timestamped messages.' not in html


@pytest.mark.parametrize('layout', ['archive', 'standalone', 'incomplete', 'corrupted'])
def test_local_install_and_checked_fallback_cache(layout, tmp_path, monkeypatch):
    from unittest.mock import Mock
    originals = {k: (PATH.parent / 'Storage/Statistics/WEB' / k).read_bytes() for k in stats.WEB_FILES}
    expected = stats.Statistics._bundle(originals)
    fake_file = tmp_path / 'installed' / 'Statistics.py'
    fake_file.parent.mkdir()
    folder = fake_file.parent / 'Storage/Statistics/WEB'
    if layout != 'standalone':
        folder.mkdir(parents=True)
        for k, body in originals.items():
            if layout == 'incomplete' and k == 'winter.js': continue
            (folder/k).write_bytes(b'invalid' if layout=='corrupted' and k=='style.css' else body)
    monkeypatch.setattr(stats, '__file__', str(fake_file))
    urls = []
    class Fixture:
        def __init__(self, value=None, **options): self.value=value
        async def __aenter__(self): return self
        async def __aexit__(self, *_): pass
        def get(self, url):
            assert url.startswith(stats.WEB_URL)
            name=url.removeprefix(stats.WEB_URL); assert name in originals
            urls.append(name)
            return Fixture(originals[name])
        def raise_for_status(self): pass
        async def read(self): return self.value
    monkeypatch.setattr(stats.aiohttp, 'TCPConnector', Mock())
    monkeypatch.setattr(stats.aiohttp, 'ClientSession', Fixture)
    async def scenario(m):
        assert (await m._web())["index.html"]==expected
        assert sorted(urls)==([] if layout=='archive' else sorted(originals))
        monkeypatch.setattr(stats.aiohttp, 'ClientSession', Mock(side_effect=AssertionError("unexpected network on cache hit")))
        if (folder/'story.js').exists():(folder/'story.js').unlink()
        assert (await m._web())["index.html"]==expected
    run(scenario)


def test_integrity_failure_never_caches_or_pushes_even_from_fallback(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock, Mock
    originals={k:(PATH.parent/'Storage/Statistics/WEB'/k).read_bytes() for k in stats.WEB_FILES}
    monkeypatch.setattr(stats,'__file__',str(tmp_path/'Statistics.py'))
    corrupt=True
    class Resp:
        def __init__(self,k):self.k=k
        async def __aenter__(self):return self
        async def __aexit__(self,*_):pass
        def raise_for_status(self):pass
        async def read(self):
            return b'wrong file' if corrupt and self.k=='story.js' else originals[self.k]
    class Offline:
        def __init__(self,**kw):pass
        async def __aenter__(self):return self
        async def __aexit__(self,*_):pass
        def get(self,url):return Resp(url.removeprefix(stats.WEB_URL))
    monkeypatch.setattr(stats.aiohttp,'TCPConnector',Mock())
    monkeypatch.setattr(stats.aiohttp,'ClientSession',Offline)
    async def scenario(m):
        nonlocal corrupt
        m._cli=AsyncMock()
        with pytest.raises(ValueError,match='Invalid Statistics assets'):await m._publish('year')
        assert not getattr(m,'_web_cache',None)
        m._cli.assert_not_awaited()
        corrupt=False
        assert (await m._web())["index.html"]==stats.Statistics._bundle(originals)
    run(scenario)


@pytest.mark.parametrize('day, expected', [
    ('2025-12-01', 132), ('2025-12-31', 232), ('2026-01-10', 232), ('2024-12-01', 7),
])
def test_previous_calendar_period_includes_leap_day_and_identical_cutoff(day, expected):
    from datetime import datetime
    async def scenario(m):
        m._now=lambda:datetime.fromisoformat(day).replace(hour=14,tzinfo=m._tz())
        m._data['since']='2023-01-01'
        m._data['days']={
            '2023-01-15': {'messages':2}, '2023-11-29': {'messages':5}, '2023-12-02': {'messages':37},
            '2024-01-03': {'messages':2}, '2024-02-29': {'messages':123}, '2024-12-01': {'messages':7},
            '2024-12-02': {'messages':20}, '2024-12-31': {'messages':80},
        }
        m._data['legacy']['year']=['2025-01-01', {'messages':1000}]
        d=m._payload()
        assert d['previous']==expected
        m._data['since']=str(d['year']-1)+'-01-02'
        assert m._payload()['previous'] is None
        m._data['since']='2020-01-01';m._data['days']={}
        assert m._payload()['previous']==0
    run(scenario)


def test_decorative_canvas_ignores_zero_dimension_resize_without_overwriting_backing_store():
    node = shutil.which('node')
    if not node:
        pytest.skip('Node required to execute the shipped decorative renderer')
    files = {k: (PATH.parent / 'Storage/Statistics/WEB' / k).read_bytes() for k in stats.WEB_FILES}
    html = stats.Statistics._bundle(files)
    source = html[html.index('function winter('):].split('</script>',1)[0]
    harness = r"""
const assert=require('node:assert/strict');
const canvas={width:320,height:568,clientWidth:320,clientHeight:0,getContext:()=>({}),addEventListener(){}};
const cache={width:320,height:568,getContext:()=>({})}, toggle={setAttribute(){}};
const document={createElement:()=>cache,addEventListener(){}},matchMedia=()=>({matches:true,addEventListener(){}});
let callback, cancel=0; const cancelAnimationFrame=()=>{cancel++}, devicePixelRatio=1;
class ResizeObserver{constructor(fn){callback=fn}observe(){}}
class IntersectionObserver{constructor(){}observe(){}}
winter(canvas,toggle);callback();
canvas.clientWidth=0;canvas.clientHeight=568;callback();
assert.equal(cancel,2);assert.equal(cache.width,320);assert.equal(cache.height,568);
assert.equal(canvas.width,320);assert.equal(canvas.height,568);
"""
    subprocess.run([node,'-e',source+'\n'+harness],check=True,capture_output=True,text=True)
