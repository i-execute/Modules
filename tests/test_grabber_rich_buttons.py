import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import AsyncMock, Mock

from telethon import Button
from telethon.tl import functions, types as tl


ROOT = Path(__file__).resolve().parents[1]


def methods(*names):
    path = ROOT / "Grabber.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    module = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "Grabber")
    nodes = [node for node in module.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names]
    namespace = {"tl": tl, "functions": functions, "logger": Mock()}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), namespace)
    return namespace


class GrabberRichButtonTests(TestCase):
    def test_real_and_legacy_buttons(self):
        data = methods("_button_data")["_button_data"]
        button = Button.inline("Video", data=b"menu:video:42")
        self.assertEqual(data(button), b"menu:video:42")
        self.assertEqual(data(SimpleNamespace(data=b"legacy")), b"legacy")
        rich = tl.PageButton(tl.TextPlain(button.text), tl.InlineButtonTypeCallback(data(button)))
        self.assertTrue(bytes(rich))

    def test_analysis_message_id_fallback(self):
        async def scenario():
            send = methods("_send_bot_panel")["_send_bot_panel"]
            bot = AsyncMock()
            bot.get_input_entity.return_value = tl.InputPeerUser(10, 20)
            bot._parse_message_text.return_value = ("Analyzing", [])
            bot._get_response_message = Mock(return_value=None)
            bot.get_messages.return_value = SimpleNamespace(id=73)
            bot.side_effect = lambda request: SimpleNamespace(
                updates=[tl.UpdateMessageID(id=73, random_id=request.random_id)]
            )
            module = SimpleNamespace(_bot=bot, _rich_menu=lambda text: tl.InputRichMessageHTML(text))
            result = await send(module, 10, "Analyzing", 4, None)
            self.assertEqual(result.id, 73)
            bot.get_messages.assert_awaited_once_with(10, ids=73)

        asyncio.run(scenario())

    def test_analysis_error_reports_stage_without_secret(self):
        path = ROOT / "Grabber.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        method = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "_analysis_error")
        logger = Mock()
        namespace = {"logger": logger}
        exec(compile(ast.Module(body=[method], type_ignores=[]), str(path), "exec"), namespace)
        try:
            raise ValueError("https://example.com/?token=private-value")
        except ValueError as exc:
            namespace["_analysis_error"]("preview", exc)
        args = logger.error.call_args.args
        rendered = args[0] % args[1:]
        self.assertIn("preview", rendered)
        self.assertIn("ValueError", rendered)
        self.assertNotIn("stack=", rendered)
        self.assertNotIn("private-value", rendered)
        self.assertNotIn("https://", rendered)

    def test_analysis_menu_edits_without_empty_inline_keyboard(self):
        import io
        from types import MethodType

        async def scenario(with_photo):
            namespace = methods("_button_data", "_rich_status", "_edit_with_preview", "_edit_bot_panel", "_edit_rich_status", "_safe_delete", "_load_preview")
            namespace.update({
                "asyncio": asyncio,
                "EditMessageRequest": functions.messages.EditMessageRequest,
                "io": io,
                "_fetch_og_image": AsyncMock(return_value="https://example.com/image.jpg" if with_photo else None),
                "_download_url": AsyncMock(return_value=b"image"),
                "normalize_cover": lambda image, force_jpeg: image,
                "_analysis_error": Mock(),
                "MessageNotModifiedError": type("MessageNotModifiedError", (Exception,), {}),
                "escape_attribute": __import__("html").escape,
            })
            bot = AsyncMock()
            bot.get_input_entity.return_value = tl.InputPeerUser(10, 20)
            bot._parse_message_text.return_value = ("Title\nDetails", [])
            bot.upload_file.return_value = tl.InputFile(1, 1, "preview.jpg", "checksum")
            photo = SimpleNamespace(id=55, access_hash=66, file_reference=b"ref")
            bot.side_effect = lambda request: SimpleNamespace(photo=photo) if isinstance(
                request, functions.messages.UploadMediaRequest
            ) else True
            module = SimpleNamespace(_bot=bot, _button_data=namespace["_button_data"], strings={"cancelled": "Cancelled"}, _fetch_tasks={}, _panel_photos={}, _previews={}, _preview_views={}, _rich_menu=tl.InputRichMessageHTML)
            module._load_preview = MethodType(namespace["_load_preview"], module)
            module._edit_bot_panel = MethodType(namespace["_edit_bot_panel"], module)
            module._rich_status = MethodType(namespace["_rich_status"], module)
            buttons = [[Button.inline("Video", data=b"menu:video:42")]]
            await namespace["_edit_with_preview"](module, 10, 73, "Title", buttons, "https://example.com")
            request = bot.await_args.args[0]
            self.assertIsInstance(request, functions.messages.EditMessageRequest)
            self.assertIsNone(request.reply_markup)
            self.assertIsInstance(request.rich_message, tl.InputRichMessage)
            self.assertIsInstance(request.rich_message.blocks[-2], tl.PageBlockBlockquote)
            self.assertIsInstance(request.rich_message.blocks[-1], tl.PageBlockButtonRow)
            self.assertEqual(request.rich_message.blocks[-1].buttons[0].type.data, b"menu:video:42")
            self.assertFalse(request.rich_message.photos)
            bot.upload_file.assert_not_awaited()
            await module._previews[10, 73]
            self.assertTrue(bytes(request))
            target = SimpleNamespace(chat_id=10, message_id=73)
            await namespace["_edit_bot_panel"](module, target, "Quality", buttons)
            menu = bot.await_args.args[0].rich_message
            self.assertEqual("tg://photo?id=preview" in menu.html, with_photo)
            self.assertEqual(bool(menu.files), with_photo)
            await namespace["_edit_rich_status"](module, 10, 73, "Progress")
            progress = bot.await_args.args[0].rich_message
            self.assertEqual(bool(progress.photos), with_photo)
            if with_photo:
                self.assertEqual(progress.blocks[0].photo_id, 55)
                bot.upload_file.assert_awaited_once()
            await namespace["_edit_rich_status"](module, 11, 73, "Other")
            self.assertFalse(bot.await_args.args[0].rich_message.photos)
            await namespace["_safe_delete"](module, 10, 73)
            self.assertFalse(module._panel_photos)

        asyncio.run(scenario(False))
        asyncio.run(scenario(True))

    def test_cancel_reaps_writers_before_cleanup(self):
        import json
        import os
        import shutil
        import signal
        import sys
        import tempfile
        from unittest.mock import patch

        async def scenario(root):
            namespace = methods("_fetch_media", "_clean_workdir")
            namespace.update(asyncio=asyncio, shutil=shutil, json=json, os=os, signal=signal, sys=sys)
            module = SimpleNamespace(_downloads={}, _make_progress_hook=Mock(), _make_pp_hook=Mock())
            spawn = asyncio.create_subprocess_exec

            async def writer(*args, **kwargs):
                code = "import json,sys,time; path=json.load(sys.stdin)[1]['outtmpl']; f=open(path,'wb'); f.write(bytes(65536)); f.flush(); time.sleep(60)"
                return await spawn(sys.executable, "-c", code, **kwargs)

            paths = [root / str(i) / "media.mp4.part" for i in range(3)]
            for path in paths:
                path.parent.mkdir()
            with patch.object(asyncio, "create_subprocess_exec", writer):
                tasks = [asyncio.create_task(namespace["_fetch_media"](module, i, "url", {"outtmpl": str(path)}, True, None)) for i, path in enumerate(paths)]
                try:
                    for _ in range(200):
                        if all(path.exists() and path.stat().st_size for path in paths):
                            break
                        await asyncio.sleep(0.025)
                    self.assertTrue(all(path.exists() for path in paths))
                    processes = list(module._downloads.values())
                    self.assertEqual(len(processes), 3)
                finally:
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
            self.assertFalse(module._downloads)
            self.assertTrue(all(proc.returncode is not None for proc in processes))
            for path in paths:
                namespace["_clean_workdir"](module, path.parent)
                self.assertFalse(path.parent.exists())

        with tempfile.TemporaryDirectory() as folder:
            asyncio.run(scenario(Path(folder)))

    def test_connection_preserves_workers(self):
        scope = methods("_check_connection", "_resize_workers")
        scope.update(asyncio=asyncio)
        bot = SimpleNamespace(is_connected=Mock(return_value=False), connect=AsyncMock(), get_me=AsyncMock(return_value=True))
        mod = SimpleNamespace(_running=True, _bot=bot, _start_locked=AsyncMock(), _active_worker_count=2)
        asyncio.run(scope["_check_connection"](mod))
        bot.connect.assert_awaited_once()
        bot.is_connected.return_value = True
        bot.get_me.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            asyncio.run(scope["_check_connection"](mod))
        mod._start_locked.assert_not_awaited()
        asyncio.run(scope["_resize_workers"](mod))

    def test_upload_boundaries(self):
        import time

        async def relay(send, refresh):
            return await send()

        scope = methods("_send_or_forward")
        scope.update(time=time, _retry_topic_send=relay)
        doc = SimpleNamespace(id=1, access_hash=2, file_reference=b"file")
        bot = SimpleNamespace(send_file=AsyncMock(), get_messages=AsyncMock(return_value=SimpleNamespace(media=SimpleNamespace(document=doc))))
        client = SimpleNamespace(get_me=AsyncMock(return_value=SimpleNamespace(premium=True)), send_file=AsyncMock())
        mod = SimpleNamespace(_bot=bot, _client=client, _get_setting=lambda key: 4000, _make_upload_callback=Mock(),
                              _send_bot_panel=AsyncMock(), _log_to_topic=AsyncMock(), _refresh_grabber_topic=AsyncMock(),
                              _grabber_topic_id=5, _db=Mock(), strings=dict(log_large="relay", too_large_over_limit="limit", too_large_no_premium="premium"))
        mod._db.get.return_value = 22

        def send(size):
            return asyncio.run(scope["_send_or_forward"](mod, 1, 2, "file", "", [], size, 7, False))

        send(2000)
        client.send_file.assert_not_awaited()
        for size in (2000 + 1 / 1048576, 4000):
            send(size)
            self.assertIsInstance(bot.send_file.await_args.args[1], tl.InputDocument)
            self.assertEqual(bot.send_file.await_args.kwargs["reply_to"], 7)
        self.assertIsNone(send(4000 + 1 / 1048576))
        self.assertIsNone(send(4097))
        client.get_me.return_value.premium = False
        self.assertIsNone(send(2001))
        self.assertEqual(client.send_file.await_count, 2)
        self.assertEqual(bot.send_file.await_count, 3)

    def test_analysis_reuse(self):
        async def run():
            scope = methods("_get_info")
            scope.update(asyncio=asyncio)
            extract = Mock(return_value={"title": "clip"})
            mod = SimpleNamespace(_analysis_cache={}, _running=True, _executor=None, _yt_extract_info=extract,
                                  _get_setting=lambda key: False)
            for _ in range(3):
                await scope["_get_info"](mod, "url")
            extract.assert_called_once_with("url")
            mod._analysis_cache["url", None] = (0, {})
            await scope["_get_info"](mod, "url")
            self.assertEqual(extract.call_count, 2)

        asyncio.run(run())
