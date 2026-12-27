import ast
import os
import re
import secrets
import shutil
import stat
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TWIN = (ROOT / "Twin.py").read_text(encoding="utf-8")
MODULES = sorted(p for p in ROOT.glob("*.py") if "def _reset_tmp(" in p.read_text())


@pytest.mark.parametrize("module", MODULES, ids=lambda p: p.stem)
def test_module_tmp_lifecycle(module, tmp_path):
    source = module.read_text()
    assert f'path = f"/tmp/{module.stem}-{{uid}}"' in source
    tree = ast.parse(source.replace('f"/tmp/', f'f"{tmp_path}/'))
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == module.stem)
    methods = {n.name: ast.unparse(n) for n in cls.body if isinstance(n, ast.AsyncFunctionDef)}
    for hook in ("client_ready", "on_unload"):
        assert "await asyncio.to_thread(_reset_tmp, self._tmp_uid)" in methods[hook]
    assert "client.tg_id" in methods["client_ready"] or "getattr(client, 'tg_id'" in methods["client_ready"]
    tree.body = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in {"_reset_tmp", "_tmp_file", "_tmp_job", "_warn_deleted"}]
    scope = dict(os=os, shutil=shutil, secrets=secrets)
    exec(compile(tree, str(module), "exec"), scope)
    reset = scope["_reset_tmp"]
    for uid in (0, -1, None, "../", True):
        with pytest.raises(ValueError):
            reset(uid)
    root = Path(reset(10))
    inode = root.stat().st_ino
    assert root == tmp_path / f"{module.stem}-10"
    assert stat.S_IMODE(root.stat().st_mode) == 0o700
    sibling = Path(reset(11))
    marker = sibling / "keep"
    marker.write_text("owner 11")
    (root / ".hidden").touch()
    (root / "link").symlink_to(sibling)
    (root / "broken").symlink_to(root / "absent")
    nested = root / "nested"
    nested.mkdir()
    (nested / "link").symlink_to(sibling)
    (nested / "data").touch()
    if "_tmp_file" in scope:
        filename = scope["_tmp_file"]
        first = Path(filename(root, "../../report.txt"))
        assert first.parent == root and re.fullmatch("report_[0-9a-f]{6}", first.stem)
        first.touch()
        assert first != Path(filename(root, "report.txt"))
    if "_tmp_job" in scope:
        assert Path(scope["_tmp_job"](root)).parent == root
    reset(10)
    assert root.stat().st_ino == inode and not list(root.iterdir())
    root.rmdir()
    root.symlink_to(sibling)
    with pytest.raises(OSError):
        reset(10)
    assert marker.read_text() == "owner 11"


def test_no_unscoped_temporary_files():
    for path in ROOT.glob("*.py"):
        text = path.read_text()
        assert not re.search(r"tempfile\.(?:gettempdir|mktemp|mkdtemp)\(", text), path
        if "/tmp/" in text:
            assert path in MODULES
        if "tempfile." in text:
            for call in ast.walk(ast.parse(text)):
                if isinstance(call, ast.Call) and ast.unparse(call.func).startswith("tempfile."):
                    assert any(kw.arg == "dir" and not (isinstance(kw.value, ast.Constant) and kw.value.value is None) for kw in call.keywords), path


def test_twin_texts_are_flat_and_framed():
    tree = ast.parse(TWIN)
    cls = [n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Twin"][0]
    strings = {}
    for node in cls.body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "strings":
            strings = {k.value: ast.literal_eval(v) for k, v in zip(node.value.keys, node.value.values)}
    assert strings
    for key, value in strings.items():
        assert "\n\n" not in value, key
    framed = [k for k, v in strings.items() if "<blockquote>" in v]
    for key in ("main_menu", "session_menu", "settings_menu", "online_menu"):
        assert key in framed
    assert "<b>Twin</b> |" in strings["main_menu"]
