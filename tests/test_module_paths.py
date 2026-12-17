from __future__ import annotations

import ast
import os
import stat
import tempfile
import textwrap
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
MDD = (ROOT / "MetaDataDumper.py").read_text(encoding="utf-8")
TWIN = (ROOT / "Twin.py").read_text(encoding="utf-8")

DATA_DIR_METHODS = (
    "_data_uid",
    "_data_dir_candidates",
    "_prepare_dir",
    "_resolve_data_dir",
    "_data_dir",
    "_workdir",
)


def _data_dir_class():
    lines = MDD.split("\n")
    tree = ast.parse(MDD)
    bodies = []
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name in DATA_DIR_METHODS:
            start = min([node.lineno] + [d.lineno for d in node.decorator_list])
            bodies.append(textwrap.dedent("\n".join(lines[start - 1 : node.end_lineno])))
    assert len(bodies) == len(DATA_DIR_METHODS)
    namespace = {"os": os, "stat": stat, "tempfile": tempfile}
    source = "class Probe:\n" + textwrap.indent("\n\n".join(bodies), "    ")
    source += "\n    DATA_DIR_NAME = 'MetaDataDumper'\n"
    exec(source, namespace)
    return namespace["Probe"]


@pytest.fixture(autouse=True)
def isolated_paths(monkeypatch, tmp_path):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    for key in ("HOME", "XDG_CACHE_HOME", "XDG_RUNTIME_DIR"):
        monkeypatch.setenv(key, str(tmp_path / key))


def _probe(monkeypatch, getuid=None):
    factory = _data_dir_class()
    instance = factory()
    instance._tg_id = 7610246474
    if getuid is not None:
        monkeypatch.setattr(os, "getuid", getuid)
    return instance


def test_data_dir_survives_missing_tmpdir(tmp_path, monkeypatch):
    monkeypatch.setenv("TMPDIR", str(tmp_path / "missing"))
    instance = _probe(monkeypatch)
    path = instance._data_dir
    assert isinstance(path, str)
    assert path
    assert os.path.isdir(path)


def test_directory_owned_by_someone_else_is_skipped(tmp_path, monkeypatch):
    foreign = tmp_path / "MetaDataDumper-7610246474"
    foreign.mkdir(mode=0o700)
    os.chmod(foreign, 0o500)
    real_uid = foreign.stat().st_uid

    instance = _probe(monkeypatch, getuid=lambda: real_uid + 1)
    path = instance._data_dir
    assert path != str(foreign)
    assert os.path.isdir(path)
    assert os.access(path, os.W_OK | os.X_OK)


def test_exhausted_search_falls_back_to_a_temp_directory(tmp_path, monkeypatch):
    blocked = tmp_path / "blocked"
    blocked.touch()
    instance = _probe(monkeypatch)
    monkeypatch.setattr(
        instance,
        "_data_dir_candidates",
        lambda uid: iter([str(blocked / "a"), str(blocked / "b")]),
        raising=False,
    )
    path = instance._data_dir
    assert os.path.isdir(path)
    assert os.path.dirname(path) == os.path.realpath(tempfile.gettempdir()) or path.startswith(
        tempfile.gettempdir()
    )
    assert instance._data_dir_reason == "temporary directory"


def test_missing_workdir_reports_failure_reason(monkeypatch):
    instance = _probe(monkeypatch)
    monkeypatch.setattr(instance, "_data_dir_candidates", lambda uid: iter([]), raising=False)

    def denied(prefix=""):
        raise OSError("no usable temporary directory")

    monkeypatch.setattr(tempfile, "mkdtemp", denied)
    monkeypatch.setattr(os, "access", lambda path, mode: False)
    assert instance._data_dir == ""
    assert instance._workdir() == ""
    assert instance._data_dir_reason
    assert "no usable temporary directory" in instance._data_dir_reason


def test_missing_account_uses_common_data_dir(tmp_path, monkeypatch):
    instance = _probe(monkeypatch)
    instance._tg_id = None
    path = instance._data_dir
    assert path
    assert instance._workdir()
    assert instance._data_uid() == "common"
    assert MDD.count('"no_data_dir": (') == 2
    assert "if not self._workdir():" in MDD


def test_registration_pass_can_walk_every_attribute(tmp_path, monkeypatch):
    factory = _data_dir_class()
    instance = factory()
    instance._tg_id = 7610246474
    instance.strings = {"no_data_dir": "<b>No working directory</b>\n<blockquote>{reason}</blockquote>"}

    def _s(self, key, **kwargs):
        return self.strings[key].format(**kwargs)

    def _esc(value):
        return value

    instance._s = _s.__get__(instance, type(instance))
    instance._esc = _esc

    def hostile(*args, **kwargs):
        raise PermissionError(13, "Permission denied", "/tmp/MetaDataDumper/7610246474")

    monkeypatch.setattr(os, "makedirs", hostile)
    for name in dir(instance):
        getattr(instance, name)


def test_cleanup_step_survives_a_missing_directory(tmp_path, monkeypatch):
    instance = _probe(monkeypatch)
    monkeypatch.setattr(instance.__class__, "_data_dir", property(lambda self: ""), raising=False)
    assert instance._workdir() == ""
    assert "for name in (os.listdir(workdir) if workdir else []):" in MDD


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
