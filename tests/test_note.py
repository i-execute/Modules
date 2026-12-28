import ast
import asyncio
from itertools import count
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, call

import pytest


@pytest.fixture
def module():
    path = Path(__file__).resolve().parents[1] / "Note.py"
    tree = ast.parse(path.read_text())
    tree.body = [
        node
        for node in tree.body
        if not isinstance(node, ast.ImportFrom) or node.module == "copy"
    ]
    loader = NS(
        Module=object,
        tds=lambda cls: cls,
        command=lambda **kw: lambda f: f,
        ConfigValue=lambda k, v, d: (k, v),
        ModuleConfig=lambda *pairs: dict(pairs),
    )
    tokens = count()
    utils = NS(
        rand=lambda size: str(next(tokens)),
        get_args_raw=lambda m: m.args,
        answer=AsyncMock(),
    )
    env = dict(
        loader=loader,
        utils=utils,
        MessageMediaWebPage=type("WebPage", (), {}),
        errors=NS(FloodWaitError=TimeoutError),
    )
    exec(compile(tree, str(path), "exec"), env)
    mod = env["Note"]()
    mod.config["FOLDERS"] = {"global": {}}
    mod._asset_channel = 1
    mod._storage_topic = NS(id=55)
    mod._client = AsyncMock()
    mod.inline = AsyncMock()
    mod._edit_rich = lambda call, *args, **kwargs: call.edit(*args, **kwargs)
    mod._form_rich = mod.inline.form
    mod.get_prefix = lambda: "."
    mod.answer = utils.answer
    return mod


def media(mid, group=None):
    return NS(chat_id=22, id=mid, grouped_id=group, media=str(mid))


def open_menu(mod, reply=None, args=""):
    message = NS(
        args=args,
        is_private=True,
        chat_id=22,
        get_reply_message=AsyncMock(return_value=reply),
        delete=AsyncMock(),
    )
    asyncio.run(mod.note(message))
    return message


def press(mod, label, value=None):
    form = mod.inline.form.await_args.kwargs
    cb = form.setdefault("test_call", AsyncMock())
    view = cb.edit.await_args.kwargs if cb.edit.await_count else form
    buttons = [b for row in view["reply_markup"] for b in row]
    chosen = next((b for b in buttons if b["text"] == label), None)
    assert chosen, [b["text"] for b in buttons]
    if value is None:
        asyncio.run(chosen["callback"](cb, *chosen["args"]))
    else:
        asyncio.run(chosen["handler"](cb, value, *chosen["args"]))
    return cb


def test_create_append_and_send(module):
    m = module
    m._client.get_messages.return_value = media(1)
    m._client.send_file.return_value = NS(id=11)
    open_menu(m, media(1))
    press(m, "New album", "   ")
    assert not m._total_notes()
    cb = press(m, "New album", "A & B")
    assert "A &amp; B" in cb.edit.await_args.args[0]
    m._client.get_messages.return_value = media(2, 7)
    m._get_album_messages = AsyncMock(return_value=[media(2, 7), media(3, 7)])
    m._client.send_file.return_value = [NS(id=12), NS(id=13)]
    open_menu(m, media(2, 7))
    press(m, "New album", "A & B")
    press(m, "Add to existing")
    press(m, "A & B · global")
    assert m._folders()["global"]["A & B"] == [[11], [12, 13]]
    m._client.send_file.reset_mock()
    m._get_messages_from_storage = AsyncMock(
        side_effect=lambda ids: [media(i) for i in ids]
    )
    msg = open_menu(m, args="A & B")
    assert m._client.send_file.await_args_list == [
        call(22, "11", reply_to=None),
        call(22, ["12", "13"], reply_to=None),
    ]
    msg.delete.assert_awaited_once()


def test_shared_ids_and_confirmation(module):
    m = module
    m._folders().update(global_copy={}, global_other={})
    m._folders()["global"]["mix"] = [[3, 4], 5]
    open_menu(m)
    press(m, "mix · global")
    press(m, "Manage album")
    press(m, "Copy to folder")
    press(m, "global_copy")
    press(m, "Manage album")
    press(m, "Group 1 · Files: 2")
    press(m, "File 1")
    press(m, "Delete file")
    press(m, "Cancel")
    assert m._folders()["global_copy"]["mix"] == [[3, 4], 5]
    press(m, "Delete file")
    press(m, "Delete")
    assert m._folders()["global_copy"]["mix"] == [[4], 5]
    press(m, "Manage album")
    press(m, "Delete album")
    press(m, "Delete")
    m._client.delete_messages.assert_not_awaited()
    press(m, "mix · global")
    press(m, "Manage album")
    press(m, "Group 2 · Files: 1")
    press(m, "Delete group")
    press(m, "Delete")
    m._client.delete_messages.assert_awaited_once_with(-1001, [5], revoke=True)


def test_separate_sources_and_stale_buttons(module):
    m = module
    m._client.get_messages.side_effect = lambda chat, ids: media(ids)
    m._client.send_file.side_effect = lambda chat, file, **kw: NS(id=int(file))
    open_menu(m, media(1))
    first = m.inline.form.await_args.kwargs["reply_markup"][0][0]
    open_menu(m, media(2))
    cb = AsyncMock()
    asyncio.run(first["handler"](cb, "one", *first["args"]))
    asyncio.run(first["handler"](cb, "again", *first["args"]))
    cb.answer.assert_awaited_once()
    press(m, "New album", "two")
    press(m, "New album", "two")
    assert m._folders()["global"] == {"one": [[1]], "two": [[2]]}


def test_missing_files_and_forum(module):
    m = module
    m._folders()["global"] = {"partial": [[1], [2]], "empty": [[2]]}
    m._get_messages_from_storage = AsyncMock(
        side_effect=lambda ids: [media(i) if i != 2 else None for i in ids]
    )
    open_menu(m, args="partial")
    m._client.send_file.assert_not_awaited()
    open_menu(m)
    press(m, "Folders")
    press(m, "Check storage")
    press(m, "Remove empty albums")
    press(m, "Delete")
    assert list(m._folders()["global"]) == ["partial"]
    asyncio.run(m._send_note_to([1, [3]], 22, reply_id=10, topic_id=9, is_forum=True))
    assert m._client.send_file.await_args_list == [
        call(22, "1", reply_to=10),
        call(22, "3", reply_to=9),
    ]


def test_folder_navigation_and_legacy_names(module):
    m = module
    m._folders()["global"].update({str(i): [i] for i in range(1, 9)})
    m.config["NOTES"] = {"1": [42]}
    assert m._migrated()
    assert m._folders()["global"]["1 (2)"] == [42]
    open_menu(m)
    press(m, "Next")
    press(m, "8 · global")
    press(m, "Back")
    press(m, "Previous")
    press(m, "Folders")
    press(m, "New folder", "Work")
    press(m, "Rename", "Home")
    press(m, "Delete folder")
    press(m, "Delete")
    assert list(m._folders()) == ["global"]
    open_menu(m, media(10), "create one")
    assert not m._client.send_file.called
    assert "create one" not in m._folders()["global"]


def test_deleted_source_and_duplicate_names(module):
    m = module
    m._folders().update(a={"pic": [1]}, b={"pic": [2]})
    open_menu(m, args="pic")
    m._client.send_file.assert_not_awaited()
    press(m, "pic · b")
    open_menu(m, media(1))
    m._client.get_messages.return_value = None
    press(m, "New album", "gone")
    assert "gone" not in m._folders()["global"]
    m._client.send_file.assert_not_awaited()


def test_russian_input_and_failed_upload(module):
    from string import Formatter

    m = module
    assert set(m.strings) - {"name"} == set(m.strings_ru)
    for key, text in m.strings_ru.items():
        assert [x[1] for x in Formatter().parse(text) if x[1]] == [
            x[1] for x in Formatter().parse(m.strings[key]) if x[1]
        ]
    m.strings = m.strings_ru
    m._client.get_messages.return_value = media(1)
    m._client.send_file.side_effect = RuntimeError()
    open_menu(m, media(1))
    cb = press(m, "Новый альбом", "Видео")
    assert m.strings["error"] in cb.edit.await_args.args[0]
    assert not m._total_notes()
    m._client.send_file.side_effect = None
    m._client.send_file.return_value = NS(id=3)
    press(m, "Новый альбом", "Видео")
    assert m._folders()["global"]["Видео"] == [[3]]
    press(m, "Закрыть")
    assert not m._menus


def test_stale_confirmation_and_busy(module):
    m = module
    m._folders()["global"]["song"] = [[1]]
    open_menu(m)
    press(m, "song · global")
    press(m, "Manage album")
    cb = press(m, "Delete album")
    menu = next(iter(m._menus.values()))
    menu["busy"] = True
    press(m, "Delete")
    cb.answer.assert_awaited_once_with(m.strings["busy"])
    menu["busy"] = False
    m._folders()["global"]["song"].append([2])
    m._save_folders()
    press(m, "Delete")
    assert m._folders()["global"]["song"] == [[1], [2]]
    m._client.delete_messages.assert_not_awaited()
    assert m.strings["changed"] in cb.edit.await_args.args[0]


def test_partial_upload_cleanup(module):
    m = module
    m._get_album_messages = AsyncMock(return_value=[media(1, 7), media(2, 7)])
    m._client.get_messages.return_value = media(1, 7)
    m._client.send_file.return_value = [NS(id=42)]
    open_menu(m, media(1, 7))
    press(m, "New album", "partial")
    assert not m._total_notes()
    m._client.delete_messages.assert_awaited_once_with(-1001, [42], revoke=True)
