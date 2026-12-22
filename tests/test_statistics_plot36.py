import os
import shutil
import subprocess
from pathlib import Path
import pytest
from test_statistics import stats


def _html():
    root = Path(stats.__file__).parent / "Storage/Statistics/WEB"
    return stats.Statistics._bundle({k: (root / k).read_bytes() for k in stats.WEB_FILES})


@pytest.mark.parametrize("zone", ["UTC", "Pacific/Kiritimati", "America/New_York", "Australia/Lord_Howe"])
def test_real_day_coverage_helper_keeps_known_zero_and_prior_dated_imports(zone):
    node = shutil.which("node")
    if not node:
        pytest.skip("Node is required for JavaScript")
    html = _html()
    functions = html[html.index("function chartStart("):html.index("function messages(d,v)")]
    script = functions + """
const assert=require('node:assert/strict');
const d={start:'2024-01-01',since:'2024-02-29'};
const from=chartStart(d);
assert.equal(from,59);
assert.equal(chartSeen([0,0],58,from),false);
assert.equal(chartSeen([0,1],3,from),true);
assert.equal(chartSeen([7,0],2,from),true);
assert.equal(chartSeen([0,0],59,from),true);
assert.equal(chartSeen([0,0],60,from),true);
assert.equal(chartSeen(undefined,61,from),false);
assert.equal(chartStart({start:'2024-01-01',since:'2025-01-01'}),366);
"""
    subprocess.run([node, "-e", script], env={**os.environ,"TZ":zone},check=True)


def test_pinned_bundle_exposes_trustworthy_chart_and_keyboard_contract():
    html = _html()
    story = html[html.index("function chartStart("):html.index("function dialogues(")]
    for text in ("Days you sent messages", "chartSeen(", "No observations", "No timed sends",
                 "Outside report period", "stroke-dasharray", "aria-valuetext"):
        assert text in story
    assert "const height=7+55*n/max" not in story
    assert "polygon points=" not in story
    assert "data.length===1?180" in story
