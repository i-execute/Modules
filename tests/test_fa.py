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
    module.inline._rich_controls = True
    module._edit_rich = lambda call, text, **kw: call.edit(rich_message=module._rich_message(text), **kw)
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
        assert "A &amp; B" in form.edit.await_args.kwargs["rich_message"].html
        rows = form.edit.await_args.kwargs["reply_markup"]
        if not arg:
            assert [len(row[0]["args"][4]) for row in rows[:3]] == [1, 3, 5]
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


@pytest.mark.parametrize("language", ["en", "ru"])
def test_promote_custom_title(language):
    async def scenario():
        m, chat = await setup()
        assert not hasattr(m, "rights")
        if language == "ru":
            m.strings = m.strings_ru
        call = AsyncMock()
        call.sender_id = 1
        allowed, error = await m._grantable(-1000000000042, 77)
        assert not error
        _, rows = m._promotion(-1000000000042, 77, "User", allowed, None)
        custom = rows[-2][0]
        await custom["callback"](call, *custom["args"])

        def buttons():
            return [b for row in call.edit.await_args.kwargs["reply_markup"] for b in row]

        first = buttons()[0]
        assert first["style"] == "danger" and first["text"].endswith("нельзя" if language == "ru" else "false")
        await first["callback"](call, *first["args"])
        assert buttons()[0]["style"] == "success"
        assert buttons()[0]["text"].endswith("можно" if language == "ru" else "true")
        edit = next(b for b in buttons() if "input" in b)
        call.sender_id = 5
        call.edit.reset_mock()
        await edit["handler"](call, "Unauthorized", *edit["args"])
        call.edit.assert_not_awaited()
        call.sender_id = 1
        await edit["handler"](call, "x" * 17, *edit["args"])
        assert m.strings["title_error"] in call.edit.await_args.kwargs["rich_message"].html
        await edit["handler"](call, "A & B", *edit["args"])
        assert "A &amp; B" in call.edit.await_args.kwargs["rich_message"].html
        toggle = buttons()[1]
        await toggle["callback"](call, *toggle["args"])
        grant = next(b for b in buttons() if b.get("callback") == m._grant)
        await grant["callback"](call, *grant["args"])
        request = m._client.await_args.args[0]
        assert request.rank == "A & B" and request.admin_rights.delete_messages and request.admin_rights.ban_users

    asyncio.run(scenario())

def test_full_admin_includes_group_rights_without_anonymity():
    async def scenario():
        module, _ = await setup()
        chat_id = -1000000000042
        allowed, error = await module._grantable(chat_id, 77)
        assert not error
        rights = tl.ChatAdminRights()
        expected = {
            "manage_ranks", "post_stories", "edit_stories",
            "delete_stories", "manage_welcome_messages",
        }
        assert {name for name in expected if hasattr(rights, name)} <= set(allowed)
        assert "anonymous" not in allowed
        _, rows = module._promotion(chat_id, 77, "User", allowed, None)
        full = next(b for row in rows for b in row if b["text"] == module.strings["full_admin"])
        call = AsyncMock()
        call.sender_id = 1
        await full["callback"](call, *full["args"])
        rows = call.edit.await_args.kwargs["reply_markup"]
        grant = next(b for row in rows for b in row if b.get("callback") == module._grant)
        await grant["callback"](call, *grant["args"])
        request = module._client.await_args.args[0]
        assert isinstance(request, fa.EditAdminRequest)
        assert request.admin_rights.anonymous is False
        assert all(getattr(request.admin_rights, name) for name in allowed)
        assert request.channel == chat_id and request.user_id.id == 77
        request.channel = tl.InputChannel(42, 0)
        request.user_id = tl.InputUser(77, 0)
        assert bytes(request)

    asyncio.run(scenario())
