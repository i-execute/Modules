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


def test_finfo_telethon_templates(monkeypatch):
    module = load("FInfo")
    instance = module.FInfo()
    instance.get_prefix = lambda: "<&"
    send = AsyncMock()
    monkeypatch.setattr(module.utils, "answer", AsyncMock())
    monkeypatch.setattr(module.utils, "answer_with_media_fallback", send)

    async def verify():
        await instance.client_ready()
        try:
            expected = module.telethon.__version__
            layer = str(module.telethon.tl.alltlobjects.LAYER)
            for strings in (instance.strings, instance.strings_ru):
                instance.strings = strings
                for rich in (True, False):
                    instance.config["RICH_MODE"] = rich
                    await instance.info(Mock())
                    result = send.await_args.kwargs["rich_message"] if rich else send.await_args.args[1]
                    assert "Telethon" in result and expected in result and "HTL" not in result
                    assert "&lt;&amp;" in result and not re.search(r"\{\w+\}", result)
                    if rich:
                        assert layer in result
            instance.config["CUSTOM_MESSAGE"] = "{htl_ver}|{telethon_version}|{layer}"
            await instance.info(Mock())
            assert send.await_args.args[1] == f"{expected}|{expected}|{layer}"
        finally:
            await instance.on_unload()

    asyncio.run(verify())


def test_finfo_placeholder_audit():
    from types import SimpleNamespace

    module = load("FInfo")
    tl = module.telethon.tl.types
    instance = module.FInfo()
    instance.get_prefix = lambda: "."
    instance._client = AsyncMock()
    instance._client.feroku_me = tl.User(123, first_name="A & B", premium=True)
    instance._client.session = SimpleNamespace(dc_id=4)
    instance._client.return_value = SimpleNamespace(balance=tl.StarsAmount(12, 340000000))
    instance._fetch_json = AsyncMock(return_value=None)
    instance._fetch_text = AsyncMock(return_value=None)

    async def verify():
        definitions = instance._placeholder_definitions()
        values = {key: await callback({}) for key, callback, _ in definitions}
        assert len(values) == len(definitions)
        assert all(isinstance(value, str) for value in values.values())
        assert values["amount_stars"] == "12.34"
        assert values["name"] == "A &amp; B"
        instance._client.get_me.assert_not_awaited()
        assert values["dollars_in_rub"] == values["btc_in_rub"] == instance.strings["no_val"]
        instance._git_info = AsyncMock(return_value={})
        assert await instance.get_upd() == instance.strings["no_val"]
        instance._git_info.return_value = {"ahead": 0, "behind": 4}
        assert await instance.get_upd() == instance.strings["behind"].format(count=4)

    asyncio.run(verify())


def test_finfo_external_data():
    module = load("FInfo")
    instance = module.FInfo()

    async def verify():
        instance._fetch_json = AsyncMock(side_effect=[
            {"rates": {"RUB": 100, "EUR": 0.8, "CNY": "bad"}},
            {"nano": {"rub": 40}, "bitcoin": None},
        ])
        assert await instance.get_euros_in_rub() == "125.00 ₽"
        assert await instance.get_xno_in_rub() == "40.00 ₽"
        assert await instance.get_yuan_in_rub() == instance.strings["no_val"]
        instance._fetch_json = AsyncMock(return_value={"current_condition": [], "data": []})
        assert await instance.get_weather() == instance.strings["no_val"]
        assert await instance.get_pressure() == instance.strings["no_val"]
        assert await instance.get_cat_fact() == instance.strings["no_val"]
        instance._fetch_json.return_value = {"text": "A <b> & B"}
        assert await instance.get_random_fact() == "A &lt;b&gt; &amp; B"

    asyncio.run(verify())


def test_finfo_unique_registry():
    module = load("FInfo")
    definitions = module.FInfo()._placeholder_definitions()
    assert len(definitions) == len({callback for _, callback, _ in definitions}) == 83
    names = {name for name, _, _ in definitions}
    assert not names.intersection({"pfx", "ver", "py_ver", "htl_ver", "branch", "bio_description"})
    assert {"prefix", "version", "python_version", "telethon_version", "git_branch", "bio"} <= names


def test_finfo_distinct_placeholders():
    from types import SimpleNamespace
    module = load("FInfo")
    instance = module.FInfo()
    tl = module.telethon.tl.types

    async def verify():
        instance._fetch_json = AsyncMock(return_value={"success": True, "ip": "192.0.2.1", "city": "A & B",
                                                       "country": "Test", "connection": {"isp": "Demo"}})
        assert await instance.get_ip_info() == "192.0.2.1 · A &amp; B · Test · Demo"
        instance._fetch_json.return_value = {"current_condition": [{"weatherCode": "113"}]}
        instance._client = AsyncMock()
        instance._client.feroku_me = tl.User(123, premium=False)
        assert await instance.get_weather_emoji() == instance.strings["weather_clear"]
        instance._client.assert_not_awaited()
        instance._client.feroku_me.premium = True
        attr = tl.DocumentAttributeCustomEmoji(module.lookup("BLACK SUN WITH RAYS"), tl.InputStickerSetEmpty())
        instance._client.side_effect = [tl.EmojiList(1, [12]), [SimpleNamespace(id=12, attributes=[attr])]]
        assert 'emoji-id="12"' in await instance.get_weather_emoji()
        instance._fetch_json.return_value = {"current_condition": [{"weatherCode": "143"}]}
        instance._client.side_effect = [tl.EmojiList(1, [])]
        assert await instance.get_weather_emoji() == instance.strings["weather_fog"]
        for strings in (instance.strings, instance.strings_ru):
            instance.strings = strings
            assert await instance.get_joke() in strings["jokes"].splitlines()
            assert await instance.get_affirmation() in strings["affirmations"].splitlines()

    asyncio.run(verify())
