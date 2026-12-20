import asyncio
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

tl = pytest.importorskip("telethon.tl.types")
pytest.importorskip("feroku.loader")
spec = importlib.util.spec_from_file_location("feroku.Modules.FA", Path(__file__).resolve().parents[1] / "FA.py")
fa = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fa)


async def setup():
    module = fa.FA()
    chat = tl.Channel(42, "Test", tl.ChatPhotoEmpty(), None, megagroup=True, creator=True)
    user = tl.User(77, first_name="A & B")
    client = AsyncMock()
    client.get_me.return_value = tl.User(1)
    client.get_entity.side_effect = lambda value, **kw: chat if value == -1000000000042 else user
    client.get_permissions.return_value = SimpleNamespace(is_admin=False, is_creator=False)
    db = Mock()
    db.get.side_effect = lambda key, name, default: {"77": 10} if key == "FAD" else default
    await module.client_ready(client, db)
    db.set.assert_called_once_with("FA", "swmute", {"77": 10})
    module.inline = SimpleNamespace(form=AsyncMock())
    return module, chat


@pytest.mark.parametrize("arg", ["", "a", "a @example", "77 a"])
def test_promote_flow(monkeypatch, arg):
    async def scenario():
        m, chat = await setup()
        monkeypatch.setattr(fa.utils, "get_args_raw", lambda _: arg)
        message = SimpleNamespace(chat_id=-1000000000042, is_private=False,
                                  get_reply_message=AsyncMock(return_value=SimpleNamespace(sender_id=77)))
        await m.promote(message)
        form = m.inline.form.return_value
        assert m.inline.form.await_args.kwargs["force_me"]
        form.sender_id = 1
        assert "A &amp; B" in form.edit.await_args.args[0]
        rows = form.edit.await_args.kwargs["reply_markup"]
        if not arg:
            assert [len(row[0]["args"][-1]) for row in rows[:3]] == [1, 3, 5]
            button = rows[1][0]
        else:
            assert all(b.get("callback") != m._grant for row in rows for b in row)
            button = rows[0][0]
        await button["callback"](form, *button["args"])
        rows = form.edit.await_args.kwargs["reply_markup"]
        grant = next(b for row in rows for b in row if b.get("callback") == m._grant)
        form.sender_id = 3
        await m._grant(form, *grant["args"])
        m._client.assert_not_awaited()
        form.sender_id = 1
        await m._grant(form, *grant["args"])
        req = m._client.await_args.args[0]
        assert isinstance(req, fa.EditAdminRequest)
        assert req.user_id.id == 77 and req.admin_rights.delete_messages
        assert bool(req.admin_rights.ban_users) == (not arg)
        assert not req.admin_rights.add_admins and bytes(req.admin_rights)
        assert req.channel == message.chat_id
        m._client.reset_mock()
        chat.creator = False
        chat.admin_rights = tl.ChatAdminRights(add_admins=True, pin_messages=True)
        await m._grant(form, *grant["args"])
        m._client.assert_not_awaited()
        chat.creator = True
        m._client.get_permissions.return_value.is_admin = True
        await m._grant(form, *grant["args"])
        m._client.assert_not_awaited()

    asyncio.run(scenario())
