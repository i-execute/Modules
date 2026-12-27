import ast
import html
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase


ROOT = Path(__file__).resolve().parents[1]


class InlineDLControlTests(TestCase):
    def test_callback_and_url_on_current_and_legacy_buttons(self):
        path = ROOT / "InlineDL.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        module = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "InlineDL")
        method = next(node for node in module.body if isinstance(node, ast.FunctionDef) and node.name == "_rich_controls")
        namespace = {"html_lib": html}
        exec(compile(ast.Module(body=[method], type_ignores=[]), str(path), "exec"), namespace)
        render = namespace["_rich_controls"]
        nested = SimpleNamespace(text="Download & save", type=SimpleNamespace(data=b"abc-123"))
        old = SimpleNamespace(text="Legacy", data=b"old-456")
        link = SimpleNamespace(text="Open", type=SimpleNamespace(url="https://example.com/?a=1&b=2"))
        markup = SimpleNamespace(rows=[SimpleNamespace(buttons=[nested, old, link])])
        result = render(None, markup)
        self.assertIn('data="abc-123"', result)
        self.assertIn('data="old-456"', result)
        self.assertIn("Download &amp; save", result)
        self.assertIn('url="https://example.com/?a=1&amp;b=2"', result)

    def test_selected_result_contains_feedback_anchor(self):
        import re

        path = ROOT / "InlineDL.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        module = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "InlineDL")
        method = next(node for node in module.body if isinstance(node, ast.FunctionDef) and node.name == "_make_article")

        class Value:
            def __init__(self, *args, **kwargs):
                self.args = args
                self.__dict__.update(kwargs)

        class AnchorRow(Value):
            pass

        types = SimpleNamespace(KeyboardInlineButton=Value, InlineButtonTypeCallback=Value,
                                ReplyInlineMarkup=Value, KeyboardInlineButtonRow=AnchorRow)
        helper = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "_rich_html")
        namespace = {"re": re, "_topic_types": types, "InputBotInlineMessageRichMessage": Value,
                     "InputRichMessageHTML": Value, "InputBotInlineResult": Value,
                     "BANNER": "https://example.com/image.jpg", "JPG_RE": re.compile(r"\.jpg$")}
        exec(compile(ast.Module(body=[helper, method], type_ignores=[]), str(path), "exec"), namespace)
        instance = SimpleNamespace(_rich_controls=lambda value: "<tg-button>Download</tg-button>",
                                   _web_doc=lambda url, mime: url)
        result = namespace["_make_article"](instance, "idl|123|v0|0", "Video", "Description", "Starting")
        self.assertIsInstance(result.send_message.reply_markup.args[0][0], AnchorRow)
        self.assertIn("<tg-button>Download</tg-button>", result.send_message.args[0].args[0])
        hint = namespace["_make_article"](instance, "hint", "Hint", "Description", "Hint")
        self.assertIsNone(hint.send_message.reply_markup)

    def test_media_result_uses_rich_blocks_and_callbacks(self):
        import re

        path = ROOT / "InlineDL.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        module = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "InlineDL")
        method = next(node for node in module.body if isinstance(node, ast.FunctionDef) and node.name == "_rich_media_result")

        class Value:
            def __init__(self, *args, **kwargs):
                self.args = args
                self.__dict__.update(kwargs)

        class Photo(Value):
            pass

        class Document(Value):
            pass

        class VideoBlock(Value):
            pass

        class ButtonRow(Value):
            pass

        names = ("PageCaption TextEmpty TextPlain TextBold TextUrl PageBlockBlockquote "
                 "PageBlockPreformatted PageBlockParagraph InlineButtonTypeCallback "
                 "InlineButtonTypeUrl PageButton InputRichMessage").split()
        types = SimpleNamespace(**{name: Value for name in names})
        types.InputMediaPhoto = Photo
        types.InputMediaDocument = Document
        types.PageBlockVideo = VideoBlock
        types.PageBlockButtonRow = ButtonRow
        namespace = {"_topic_types": types, "re": re, "html_lib": html}
        exec(compile(ast.Module(body=[method], type_ignores=[]), str(path), "exec"), namespace)
        file = Document(id=SimpleNamespace(id=42))
        button = SimpleNamespace(text="MP3", type=SimpleNamespace(data=b"again"))
        markup = SimpleNamespace(rows=[SimpleNamespace(buttons=[button])])
        result = namespace["_rich_media_result"](
            None, '<blockquote><b><a href="https://example.com">Clip</a></b></blockquote>'
            '\n<pre><code>1 MB</code></pre>', file, markup, "v0",
        )
        self.assertIsInstance(result.args[0][0], VideoBlock)
        self.assertIsInstance(result.args[0][-1], ButtonRow)
        self.assertEqual(result.documents, [file.id])
        self.assertEqual(result.args[0][-1].args[0][0].args[1].args[0], b"again")

    def test_real_telethon_constructors_and_serialization(self):
        import re
        from telethon.extensions import BinaryReader
        from telethon.tl import types

        path = ROOT / "InlineDL.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        module = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "InlineDL")
        methods = [node for node in module.body if isinstance(node, ast.FunctionDef)
                   and node.name in {"_make_article", "_rich_media_result"}]
        namespace = {"_topic_types": types, "InputBotInlineMessageRichMessage": types.InputBotInlineMessageRichMessage,
                     "InputRichMessageHTML": types.InputRichMessageHTML, "InputBotInlineResult": types.InputBotInlineResult,
                     "BANNER": "https://example.com/image.jpg", "JPG_RE": re.compile(r"\.jpg$"),
                     "html_lib": html, "re": re}
        methods.append(next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "_rich_html"))
        exec(compile(ast.Module(body=methods, type_ignores=[]), str(path), "exec"), namespace)
        instance = SimpleNamespace(_rich_controls=lambda value: "<tg-button>Download</tg-button>",
                                   _web_doc=lambda url, mime: types.InputWebDocument(url, 0, mime, []))
        article = namespace["_make_article"](instance, "idl|123|v0|0", "Video", "Description", "Starting")
        with BinaryReader(bytes(article)) as reader:
            parsed = reader.tgread_object()
        self.assertIsInstance(parsed.send_message.reply_markup.rows[0], types.KeyboardInlineButtonRow)
        document = types.InputDocument(id=42, access_hash=100, file_reference=b"test")
        media = types.InputMediaDocument(id=document)
        button = types.KeyboardInlineButton("MP3", types.InlineButtonTypeCallback(b"again"))
        markup = types.ReplyInlineMarkup([types.KeyboardInlineButtonRow([button])])
        rich = namespace["_rich_media_result"](
            None, '<blockquote><b><a href="https://example.com">Clip</a></b></blockquote>'
            '\n<pre><code>1 MB</code></pre>', media, markup, "v0",
        )
        with BinaryReader(bytes(rich)) as reader:
            parsed = reader.tgread_object()
        self.assertIsInstance(parsed.blocks[0], types.PageBlockVideo)
        self.assertIsInstance(parsed.blocks[-1], types.PageBlockButtonRow)
        self.assertEqual(parsed.documents[0].id, 42)
        self.assertEqual(parsed.blocks[-1].buttons[0].type.data, b"again")
