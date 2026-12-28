import ast
import asyncio
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest


async def _answer_stub(message, text):
    return message


def _module():
    path = Path(__file__).resolve().parents[1] / "MiniAppDumper.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    tree.body = [node for node in tree.body if not isinstance(node, (ast.Import, ast.ImportFrom))]
    loader = SimpleNamespace(
        Module=object,
        tds=lambda cls: cls,
        command=lambda **_: lambda func: func,
        ModuleConfig=lambda entry: {entry.option: entry.default},
        ConfigValue=lambda option, default, doc, validator: SimpleNamespace(
            option=option, default=default, doc=doc, validator=validator
        ),
        validators=SimpleNamespace(Integer=lambda **bounds: bounds),
    )
    scope = {
        "loader": loader,
        "logging": logging,
        "User": SimpleNamespace,
        "Message": SimpleNamespace,
        "InlineCall": SimpleNamespace,
        "utils": SimpleNamespace(answer=AsyncMock(side_effect=_answer_stub), escape_html=lambda text: text),
    }
    exec(compile(tree, str(path), "exec"), scope)
    scope["loading_text"] = scope["MiniAppDumper"].strings["loading"]
    return scope


def test_scan_config_default_and_validator():
    scope = _module()
    entry = None

    def module_config(config_value):
        nonlocal entry
        entry = config_value
        return {entry.option: entry.default}

    scope["loader"].ModuleConfig = module_config
    module = scope["MiniAppDumper"]()
    assert module.config["SCAN_LIMIT"] == 30
    assert entry.validator == {"minimum": 1, "maximum": 300}


@pytest.mark.parametrize(("setting", "expected"), [(30, 30), (1, 1), (300, 300), (0, 30)])
def test_scan_limit_controls_history_and_empty_result(setting, expected):
    scope = _module()
    module = scope["MiniAppDumper"]()
    module.config["SCAN_LIMIT"] = setting
    ent = SimpleNamespace(bot=True, id=1)
    message = SimpleNamespace(chat_id=1, get_reply_message=AsyncMock(return_value=None))
    limits = []

    async def iter_messages(entity, *, limit):
        assert entity is ent
        limits.append(limit)
        for item in ():
            yield item

    module._client = SimpleNamespace(
        get_entity=AsyncMock(return_value=ent), iter_messages=iter_messages
    )
    module._menu_button = AsyncMock(return_value=None)
    asyncio.run(module.mad(message))
    assert limits == [expected]
    assert scope["utils"].answer.await_count == 2
    assert scope["utils"].answer.await_args_list[0].args[1] == scope["loading_text"]
    assert f"last {expected} messages" in scope["utils"].answer.await_args_list[1].args[1]


def test_reply_with_url_does_not_scan_history():
    scope = _module()
    module = scope["MiniAppDumper"]()
    ent = SimpleNamespace(bot=True, id=1)
    button = SimpleNamespace(text="App", url="https://example.test/app")
    reply = SimpleNamespace(
        reply_markup=SimpleNamespace(rows=[SimpleNamespace(buttons=[button])]),
        get_sender=AsyncMock(return_value=ent),
    )
    message = SimpleNamespace(get_reply_message=AsyncMock(return_value=reply))
    module._menu_button = AsyncMock(return_value=None)
    module._scan_buttons = AsyncMock()
    module.inline = SimpleNamespace(form=AsyncMock())
    module._form_rich = module.inline.form
    asyncio.run(module.mad(message))
    module._scan_buttons.assert_not_awaited()
    module.inline.form.assert_awaited_once()
    assert button.url in module.inline.form.await_args.kwargs["text"]
