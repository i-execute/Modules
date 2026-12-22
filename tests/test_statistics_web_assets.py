import ast
import hashlib

import pytest

from test_statistics import PATH, WEB, stats


@pytest.mark.parametrize("filename", stats.WEB_FILES)
def test_every_web_asset_is_covered_by_release_integrity(filename):
    assets = {name: (WEB / name).read_bytes() for name in stats.WEB_FILES}
    assets[filename] += b" "
    with pytest.raises(ValueError, match="Invalid Statistics assets"):
        stats.Statistics._assemble(assets)


def test_web_markup_and_executable_sources_are_not_embedded_in_python():
    tree = ast.parse(PATH.read_text(encoding="utf-8"))
    fragments = ("<script", "<style", "<!doctype", "export default function", "function mountYearAtlas(",
                 "function postcard(", "function reviewSnapshot(", "ctx.initData?.user")
    strings = [n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str)]
    assert not any(fragment in value for fragment in fragments for value in strings)
    assert all((WEB / name).is_file() for name in stats.WEB_FILES)
    router = (WEB / "router.html").read_bytes()
    assert hashlib.sha256(router).hexdigest() == stats.ROOT_HASH
    assert (WEB / "health.txt").read_text(encoding="utf-8") == stats.HEALTH
