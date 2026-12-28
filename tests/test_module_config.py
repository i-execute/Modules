import ast
import asyncio
import importlib.util
import re
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

ROOT = Path(__file__).resolve().parents[1]


def load(name):
    pytest.importorskip("feroku.loader")
    spec = importlib.util.spec_from_file_location(f"feroku.Modules.{name}", ROOT / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("path", sorted(ROOT.glob("*.py")), ids=lambda path: path.stem)
def test_module_config_keys(path):
    declared = []
    used = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Call):
            func = ast.unparse(node.func)
            if func == "loader.ModuleConfig" and node.args:
                if isinstance(node.args[0], ast.Constant):
                    declared.extend(ast.literal_eval(key) for key in node.args[::3])
                else:
                    declared.extend(ast.literal_eval(entry.args[0]) for entry in node.args)
            elif isinstance(node.func, ast.Attribute) and ast.unparse(node.func.value) == "self.config":
                used.add(ast.literal_eval(node.args[0]))
            elif path.stem == "TW" and func in {"self._state", "self._toggle_button"}:
                used.add(ast.literal_eval(node.args[0]))
            elif path.stem == "DepInvoice" and func == "self._get_invoice_text":
                used.add("INVOICE_" + ast.literal_eval(node.args[0]).upper())
        if isinstance(node, ast.Subscript) and ast.unparse(node.value) == "self.config":
            if isinstance(node.slice, ast.Constant):
                used.add(node.slice.value)
            else:
                assert path.stem in {"TW", "DepInvoice"}, ast.unparse(node)
    assert len(declared) == len(set(declared))
    assert not [key for key in declared if not re.fullmatch(r"[A-Z][A-Z0-9]*(_[A-Z0-9]+)*", key)]
    assert set(declared) == used


def test_invoice_config_fields():
    instance = load("DepInvoice").DepInvoice()
    for field in ("title", "description"):
        instance.config["INVOICE_" + field.upper()] = field + " {stars}"
        assert instance._get_invoice_text(field, 3) == field + " 3"


def test_tw_config_callbacks():
    instance = load("TW").TW()
    instance._edit_rich = AsyncMock()
    instance._authorized_input = Mock(return_value=True)
    instance._log_event = AsyncMock()
    instance._panel_text = Mock(return_value="panel")
    toggles = [b for row in instance._main_markup() for b in row if b.get("callback") == instance._cb_toggle]
    assert {b["args"][0] for b in toggles} == {"NOTIFY_TAGS", "PM_AUTOREAD"}
    for button in toggles:
        key, = button["args"]
        before = instance.config[key]
        asyncio.run(button["callback"](AsyncMock(), key))
        assert instance.config[key] is not before


def test_info_quote_media(monkeypatch):
    module = load("FInfo")
    instance = module.FInfo()
    instance.config["RICH_MODE"] = False
    instance.config["CUSTOM_MESSAGE"] = "test"
    url = "https://example.com/image.jpg"
    instance.config["BANNER_URL"] = url
    monkeypatch.setattr(module.utils, "answer", AsyncMock())
    monkeypatch.setattr(module.utils, "get_placeholders", AsyncMock(return_value={}))
    send = AsyncMock()
    monkeypatch.setattr(module.utils, "answer_with_media_fallback", send)
    for enabled in (False, True):
        instance.config["QUOTE_MEDIA"] = enabled
        asyncio.run(instance.info(Mock()))
        media = send.await_args.kwargs["file"]
        if enabled:
            assert isinstance(media, module.InputMediaWebPage) and media.url == url
        else:
            assert media == url
