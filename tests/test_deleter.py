import ast
import asyncio
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest


@pytest.fixture
def command():
    path = Path(__file__).resolve().parents[1] / "Deleter.py"
    tree = ast.parse(path.read_text())
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Deleter")
    cls.bases = []
    cls.decorator_list = []
    cls.body = [
        n
        for n in cls.body
        if isinstance(n, ast.AsyncFunctionDef)
        and (n.name.startswith("_delete_") or n.name in {"_del_impl", "_cb_wipe_confirm"})
    ]
    for method in cls.body:
        method.decorator_list = []
    tree.body = [cls]
    utils = SimpleNamespace(get_args_raw=lambda msg: msg.args, answer=AsyncMock())
    env = dict(
        InlineCall=object,
        datetime=datetime,
        timezone=timezone,
        timedelta=timedelta,
        Message=object,
        User=SimpleNamespace,
        utils=utils,
        logger=logging.getLogger(),
    )
    exec(compile(tree, str(path), "exec"), env)
    mod = env["Deleter"]()
    mod.config = {"TIMEZONE_OFFSET": 0}
    mod.strings = {k: k for k in ("no_reply", "no_count", "no_user", "main_menu", "error")}
    mod.inline = AsyncMock()
    mod._edit_rich = lambda call, *args, **kwargs: call.edit(*args, **kwargs)
    mod._form_rich = mod.inline.form
    mod._main_markup = lambda: []
    mod._topic_from_message = lambda msg: None
    mod._bulk_delete = AsyncMock(return_value=(1, 0))
    msg = SimpleNamespace(
        id=10,
        chat_id=22,
        is_reply=True,
        reply_to_msg_id=5,
        date=datetime.now(timezone.utc),
        client=AsyncMock(),
        delete=AsyncMock(),
    )
    msg.client.get_entity.return_value = SimpleNamespace(id=17)
    return mod, msg, utils


@pytest.mark.parametrize("args", ["after", "before", "now", "today", "1", "@test", "test"])
@pytest.mark.parametrize("retry", [False, True])
def test_command_deleted_before_history(command, args, retry):
    mod, msg, utils = command
    msg.args = args
    if retry:
        msg.delete.side_effect = RuntimeError()

    async def history(**kwargs):
        msg.delete.assert_awaited_once()
        for mid in (10, 4, 3):
            yield SimpleNamespace(id=mid, date=msg.date)

    msg.client.iter_messages = history
    asyncio.run(mod._del_impl(msg))
    expected = [4] if args == "1" else [4, 3]
    mod._bulk_delete.assert_awaited_once_with(msg.client, 22, ([10] if retry else []) + expected)


@pytest.mark.parametrize("args", ["after", "before", "0", "@missing", "", "unknown"])
def test_preserve_answer_and_form(command, args):
    mod, msg, utils = command
    msg.args = args
    msg.is_reply = False
    msg.client.get_entity.side_effect = ValueError()
    asyncio.run(mod._del_impl(msg))
    msg.delete.assert_not_awaited()
    mod._bulk_delete.assert_not_awaited()
    if args in ("", "unknown"):
        mod.inline.form.assert_awaited_once()
    else:
        utils.answer.assert_awaited_once()


@pytest.mark.parametrize("args", ["me", "me -f"])
def test_delete_before_chat_lookup(command, args):
    mod, msg, utils = command
    msg.args = args

    async def lookup(message):
        message.delete.assert_awaited_once()
        return "chat"

    mod._get_chat_name = lookup
    mod._delete_me_simple = AsyncMock()
    mod._delete_me_and_leave = AsyncMock()
    asyncio.run(mod._del_impl(msg))
    msg.delete.assert_awaited_once()


@pytest.mark.parametrize("target,topic", [(None, 42), (99, None)])
def test_confirmation_limits_topic_to_original_chat(command, target, topic):
    mod, _, utils = command
    utils.escape_html = str
    mod.strings.update(
        fetching_chat="loading",
        scope_topic="topic {topic_id}",
        scope_chat="chat",
        wipe_confirm="{scope}",
        btn_wipe_run="run",
        btn_input_chat_id="select",
        prompt_chat_id="id",
        btn_cancel="cancel",
    )
    mod._cb_wipe_execute = AsyncMock()
    mod._ih_wipe_chat_id = AsyncMock()
    mod._cb_main_menu = AsyncMock()
    chat = target or 22
    mod._get_chat_info = AsyncMock(return_value=(None, "title", chat, "group"))
    call = SimpleNamespace(form={"chat": 22, "top_msg_id": 42}, edit=AsyncMock())
    asyncio.run(mod._cb_wipe_confirm(call, target_chat=target))
    mod._get_chat_info.assert_awaited_once_with(chat)
    assert call.edit.await_args.args == ("topic 42" if topic else "chat",)
    assert call.edit.await_args.kwargs["reply_markup"][0][0]["args"] == (chat, topic)
    mod._cb_wipe_execute.assert_not_awaited()
