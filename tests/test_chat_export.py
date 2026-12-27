import ast
import json
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace as NS
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock

from telethon.tl import types


class ChatExportTests(IsolatedAsyncioTestCase):
    def setUp(self):
        path = Path(__file__).resolve().parents[1] / "ChatExport.py"
        tree = ast.parse(path.read_text())
        tree.body = [node for node in tree.body if not isinstance(node, ast.ImportFrom) or not node.level]
        env = dict(__name__="chat_export_test", loader=NS(Module=object, tds=lambda cls: cls, command=lambda **kw: lambda f: f),
                   utils=NS(get_args_raw=lambda m: m.args, answer=AsyncMock()))
        exec(compile(tree, str(path), "exec"), env)
        self.mod = env["ChatExport"]()
        self.mod.get_prefix = lambda: "."

    async def test_range(self):
        self.mod._run = AsyncMock()
        self.mod._form_rich = AsyncMock()
        msg = NS(args="after", chat_id=-5, id=90, reply_to_msg_id=25, reply_to=NS(forum_topic=True, reply_to_top_id=10))
        await self.mod.exp(msg)
        self.mod._run.assert_awaited_once_with(msg, -5, None, 90, 10, 25)
        self.mod._form_rich.assert_not_awaited()
        msg.args = "12"
        await self.mod.exp(msg)
        here, other = self.mod._form_rich.await_args.kwargs["reply_markup"][0]
        await here["callback"]("call", *here["args"])
        self.mod._run.assert_awaited_with("call", -5, 12, 90, 10)
        await other["handler"]("call", "-100345", *other["args"])
        self.mod._run.assert_awaited_with("call", -100345, 12, 90, origin=-5)

    async def test_archive(self):
        now = datetime.now(timezone.utc)
        photo = types.Photo(777, 5, b"private", now, [], 2)
        doc = types.Document(888, 6, b"private", now, "video/webm", 12, 2, [
            types.DocumentAttributeSticker("x", types.InputStickerSetEmpty())
        ])
        async def messages(*args, **kwargs):
            for i in (3, 2, 1):
                media = types.MessageMediaPhoto(photo=photo) if i != 3 else types.MessageMediaDocument(document=doc)
                yield NS(id=i, message="A & B", grouped_id=2**60, sender_id=4, date=now, media=media,
                         to_dict=lambda: {"media": media.to_dict(), "extra": b"data"})
        async def download(item, file):
            file.write(str(item.id).encode())

        self.mod._client = NS(iter_messages=messages, download_media=AsyncMock(side_effect=download))
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "test.zip"
            result = await self.mod._build(None, -5, {}, work, path, AsyncMock())
            self.assertEqual(result, (3, 2, 0))
            with zipfile.ZipFile(path) as archive:
                rows = json.loads(archive.read("messages.json"))["messages"]
                self.assertEqual([row["id"] for row in rows], [1, 2, 3])
                self.assertEqual(rows[1]["album_id"], str(2**60))
                self.assertEqual(archive.read("stickers/888.webm"), b"888")
                self.assertEqual(rows[0]["files"], rows[1]["files"])
                self.assertIn(b"photos/777.jpg", archive.read("messages.txt"))
                self.assertNotIn(b"access_hash", archive.read("messages.json"))
