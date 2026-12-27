import ast
import asyncio
import logging
import re
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import AsyncMock


ROOT = Path(__file__).resolve().parents[1]
MODULES = (
    "AntiAccessHash", "AntiLogin", "Deleter", "DepInvoice", "Grabber", "HoyoClaimer",
    "InlineDL", "Logger", "Note", "RaidProtection", "Robber", "STALKER", "ServerBox",
    "TW", "WebDeployer", "XRay",
)


class Value:
    def __init__(self, *args, **kwargs):
        self.args = args
        self.__dict__.update(kwargs)


class Types:
    InputMediaPhotoExternal = Value
    InputPhoto = Value
    InputRichFilePhoto = Value
    InputRichMessageHTML = Value
    InputReplyToMessage = Value


class Client:
    def __init__(self, fail_photo=False):
        self.fail_photo = fail_photo
        self.requests = []
        self.get_input_entity = AsyncMock(return_value="peer")
        self._parse_message_text = AsyncMock(return_value=("Hello", []))

    async def __call__(self, request):
        self.requests.append(request)
        if isinstance(request, Upload):
            if self.fail_photo:
                raise ValueError("unavailable")
            return SimpleNamespace(photo=SimpleNamespace(id=1, access_hash=2, file_reference=b"a"))
        return request


class Upload(Value):
    pass


class Send(Value):
    pass


class RichTopicTests(TestCase):
    def test_topic_photo_upload_and_fallback(self):
        async def verify(path, fail):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            fn = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == "_send_rich_topic")
            namespace = {
                "_topic_types": Types,
                "_topic_functions": SimpleNamespace(messages=SimpleNamespace(UploadMediaRequest=Upload, SendMessageRequest=Send)),
                "logger": logging.getLogger("topic-test"),
                "re": re,
            }
            helper = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "_rich_html")
            exec(compile(ast.Module(body=[helper, fn], type_ignores=[]), str(path), "exec"), namespace)
            client = Client(fail)
            result = await namespace["_send_rich_topic"](client, "chat", 19, "<blockquote>Title</blockquote>\n\n<blockquote>Body\nLine</blockquote>\n<pre><code>FIRST\nSECOND</code></pre>", "https://example.test/a.jpg", True)
            self.assertIsInstance(result, Send, path.name)
            self.assertEqual(result.reply_to.args, (19,))
            self.assertTrue(result.no_webpage)
            self.assertIn("<pre><code>FIRST\nSECOND</code></pre>", result.rich_message.args[0])
            self.assertTrue(result.silent)
            self.assertNotIn("<br><br>", result.rich_message.args[0])
            self.assertIn("</blockquote><blockquote>Body<br>Line</blockquote>", result.rich_message.args[0])
            self.assertEqual(bool(result.rich_message.files), not fail)
            self.assertEqual("tg://photo?id=ptopic" in result.rich_message.args[0], not fail)

        for name in MODULES:
            with self.subTest(module=name):
                asyncio.run(verify(ROOT / f"{name}.py", False))
                asyncio.run(verify(ROOT / f"{name}.py", True))

    def test_rich_spacing_and_code(self):
        for path in ROOT.glob("*.py"):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in tree.body:
                if not isinstance(node, ast.FunctionDef) or node.name != "_rich_html":
                    continue
                namespace = {"re": re}
                exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)
                render = namespace["_rich_html"]
                code = "<pre><code>first\n    second\n\nthird</code></pre>"
                with self.subTest(module=path.name):
                    self.assertEqual(render("<b>Title</b>\n\nOne\nTwo"), "<b>Title</b><blockquote>One<br>Two</blockquote>")
                    self.assertEqual(render("<blockquote>A</blockquote>\n\nB\n" + code), "<blockquote>A</blockquote>B" + code)
