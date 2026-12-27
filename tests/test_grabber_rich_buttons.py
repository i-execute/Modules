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

    def test_analysis_error_reports_location_without_secret(self):
        import os
        import traceback

        path = ROOT / "Grabber.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        method = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "_analysis_error")
        logger = Mock()
        namespace = {"traceback": traceback, "os": os, "logger": logger}
        exec(compile(ast.Module(body=[method], type_ignores=[]), str(path), "exec"), namespace)
        try:
            raise ValueError("https://example.com/?token=private-value")
        except ValueError as exc:
            namespace["_analysis_error"]("abc123", "preview", exc)
        args = logger.error.call_args.args
        rendered = args[0] % args[1:]
        self.assertIn("analysis=abc123", rendered)
        self.assertIn("stage=preview", rendered)
        self.assertIn("ValueError", rendered)
        self.assertIn("test_grabber_rich_buttons.py", rendered)
        self.assertNotIn("private-value", rendered)
        self.assertNotIn("https://", rendered)
