import io
import shutil
import subprocess
from collections import Counter
from pathlib import Path
from unittest.mock import patch
from PIL import Image, ImageChops, ImageDraw
import pytest
from test_statistics import POSTCARD_JS, run, stats


def trace(m, k, r):
    strings, rectangles, bboxes = [], [], []
    original_text, original_rectangle = ImageDraw.ImageDraw.text, ImageDraw.ImageDraw.rectangle
    def text(draw, at, s, *args, **kw):
        bounds = draw.textbbox(at, s, font=kw['font'], anchor=kw.get('anchor'))
        assert 0 <= bounds[0] <= bounds[2] <= 1200 and 0 <= bounds[1] <= bounds[3] <= 820, (s,bounds)
        for saved in bboxes:
            assert max(bounds[0], saved[0]) >= min(bounds[2], saved[2]) or max(bounds[1], saved[1]) >= min(bounds[3], saved[3]), (s, bounds, saved)
        strings.append((s, at, kw['font'].size));bboxes.append(bounds)
        return original_text(draw, at, s, *args, **kw)
    def rect(draw, xy, *args, **kw):
        rectangles.append((xy,kw));return original_rectangle(draw,xy,*args,**kw)
    with patch.object(ImageDraw.ImageDraw,'text',text), patch.object(ImageDraw.ImageDraw,'rectangle',rect):
        o=m._draw(k,r)
    with Image.open(o) as im:
        a,b,c=im.split()
        assert im.format=='PNG' and im.size==(1200,820)
        assert not ImageChops.difference(a,b).getbbox() and not ImageChops.difference(a,c).getbbox()
    return strings,rectangles


def test_overview_series_use_common_denominator_and_different_marks():
    async def scenario(m):
        r=m._report('year');r['totals']['messages']=75;r['totals']['incoming']=25
        labels,marks=trace(m,'overview',r)
        assert {'75%','25%'}.issubset({n for n,_,_ in labels})
        actual=[(xy,props) for xy,props in marks if xy[0]==342]
        assert [xy[2]-xy[0]+1 for xy,_ in actual]==[417,139]
        assert 'fill' in actual[0][1] and 'outline' in actual[1][1]
        r['totals']['messages']=0;r['totals']['incoming']=0
        labels,marks=trace(m,'overview',r)
        assert m.strings['nodata'] in [v for v,_,_ in labels]
        assert not [xy for xy,_ in marks if xy[0]==342]
    run(scenario)


def test_timeline_uses_calendar_months_and_skips_unobserved_prefix():
    async def scenario(m):
        m._data['since']='2024-02-01'
        r=m._report('year')
        r.update(start='2024-01-01',end='2024-03-31', series=[0]*91)
        r['series'][59]=12;r['series'][60]=8;r['series'][90]=2
        labels,marks=trace(m,'chart',r);txt=[l for l,_,_ in labels]
        assert 'Feb' in txt and 'Mar' in txt and 'Jan' not in txt
        assert 'Peak: 12' in txt
        bars=[xy for xy,kw in marks if xy[3]==652]
        assert len(bars)==2 and [652-xy[1]+1 for xy in bars]==[142,118]
        r['series'][0]=1
        assert 'Jan' in [l for l,_,_ in trace(m,'chart',r)[0]]
    run(scenario)


def test_incoming_only_before_since_and_unknown_interior_are_not_false_zero():
    async def scenario(m):
        m._data['since']='2024-03-01'
        m._data['days']['2024-01-02']={'incoming':4}
        r=m._report('year');r.update(start='2024-01-01',end='2024-03-31', series=[0]*91)
        r['series'][60]=9
        txt=[l for l,_,_ in trace(m,'chart',r)[0]]
        assert {'Jan','Feb','Mar','× not observed','Peak: 9'}<=set(txt)
        m._data['days'].clear();r.update(start='2024-02-01',end='2024-02-28', series=[0]*28)
        txt=[l for l,_,_ in trace(m,'chart',r)[0]]
        assert 'No observed dates' in txt and 'Peak: 0' not in txt
        m._data['since']='2024-02-01'
        txt=[l for l,_,_ in trace(m,'chart',r)[0]]
        assert {'No dated sends in this period','Peak: 0'}<=set(txt)
    run(scenario)


def test_multiyear_month_labels_identify_the_year_only_when_needed():
    async def scenario(m):
        m._data['since']='2024-01-01'
        r=m._report('year');r.update(start='2024-01-01',end='2025-01-31', series=[0]*397)
        r['series'][0]=3; r['series'][-1]=6
        txt=[l for l,_,_ in trace(m,'chart',r)[0]]
        assert {'Jan 2024','Jan 2025','Peak: 6'}<=set(txt)
        r['end']='2024-12-31';r['series']=r['series'][:366]
        txt=[l for l,_,_ in trace(m,'chart',r)[0]]
        assert {'Jan','Dec','Peak: 3'}<=set(txt) and 'Jan 2024' not in txt
    run(scenario)


def test_wrapped_uses_actual_weekdays_and_record_scopes():
    async def scenario(m):
        r=m._report('year');r.update(start='2024-02-29',end='2024-03-06',series=[8,0,9,0,0,0,1])
        r['totals']['best']='2022-10-19 · 100';r['totals']['messages']=18
        labels,_=trace(m,'wrapped',r)
        positions={round((x-70)/152):v for v,(x,y),_ in labels if y==512}
        assert positions=={0:'0',1:'0',2:'1',3:'8',4:'0',5:'9',6:'0'}
        assert 'Days with sends: 3' in [l for l,_,_ in labels]
        txt=[l for l,_,_ in trace(m,'records',r)[0]]
        assert {'2024-03-02','2022-10-19','100','9'}<=set(txt)
    run(scenario)


def test_poster_will_not_reveal_dialog_labels_and_keeps_real_rtl_letters():
    async def scenario(m):
        r=m._report('year')
        incoming_name='إحصاء\u202e1234\u202c'
        r['ranks']['cmd']=Counter({incoming_name:3500})
        r['ranks']['chat']=Counter({'private-identifier':100})
        labels,_=trace(m,'commands',r);assert 'إحصاء1234' in [s for s,_,_ in labels]
        assert all('\u202e' not in s for s,_,_ in labels)
        assert 'private-identifier' not in repr(trace(m,'dialogs',r))
    run(scenario)


def test_calendar_export_and_retry_in_offline_js_runtime():
    node=shutil.which('node')
    if not node:pytest.skip('Node unavailable')
    path=Path(__file__).with_name('postcard-contract36.cjs')
    subprocess.run([node,str(path)],input=POSTCARD_JS,text=True,check=True)
