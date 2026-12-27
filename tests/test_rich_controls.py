import ast
import asyncio
import html
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import AsyncMock

from telethon.tl import types
from telethon.tl.functions.messages import EditInlineBotMessageRequest


ROOT = Path(__file__).resolve().parents[1]
MODULES = sorted(path.stem for path in ROOT.glob("*.py") if "async def _edit_rich(" in path.read_text())


class Client:
    def __init__(self):
        self.session = SimpleNamespace(dc_id=2)
        self.requests = []

    async def __call__(self, request):
        self.requests.append(request)


class RichControlTests(TestCase):
    def test_rich_controls_preserve_callbacks_and_input(self):
        async def verify(path):
            tree = ast.parse(path.read_text(encoding='utf-8'))
            cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and any(ast.unparse(base) == 'loader.Module' for base in node.bases))
            methods = [node for node in cls.body if getattr(node, 'name', '') in ('_edit_rich', '_form_rich')]
            namespace = {
                'escape_attribute': html.escape,
                'InputRichMessageHTML': types.InputRichMessageHTML,
                'EditInlineBotMessageRequest': EditInlineBotMessageRequest,
                'rich_types': types,
                'tl': types,
            }
            exec(compile(ast.Module(body=methods, type_ignores=[]), str(path), 'exec'), namespace)
            unit = {'inline_message_id': types.InputBotInlineMessageID(2, 1, 3)}
            client = Client()
            def prepare(rows):
                for row in rows:
                    for button in row:
                        if 'callback' in button:
                            button['_callback_data'] = 'callback-token'
                        if 'input' in button:
                            button['_switch_query'] = 'input-token'
                return True
            manager = SimpleNamespace(_units={'unit': unit}, _bot_client=client, _custom_map={},
                                      _normalize_markup=lambda value: value,
                                      _prepare_buttons=prepare)
            module = SimpleNamespace(inline=manager, strings={'name': 'Test'},
                                     _rich_message=lambda value: SimpleNamespace(html=value))
            form = SimpleNamespace(unit_id='unit', inline_message_id=unit['inline_message_id'])
            callback = lambda: None
            rows = [[{'text': 'A & B', 'callback': callback},
                     {'text': 'Input', 'input': 'value', 'handler': callback}],
                    [{'text': '<Link>', 'url': 'https://example.test/?x=1&y="2"'}]]
            manager._rich_controls = True
            manager.form = AsyncMock(return_value=form)
            opened = await namespace['_form_rich'](module, text='<b>Title</b>', reply_markup=rows)
            self.assertIs(opened, form)
            self.assertTrue(manager.form.await_args.kwargs['rich_controls'])
            self.assertEqual(manager.form.await_args.kwargs['reply_markup'], rows)
            await namespace['_edit_rich'](module, form, '<b>Title</b>', reply_markup=rows)
            request = client.requests[-1]
            markup = request.rich_message.html
            self.assertTrue(bytes(request))
            self.assertIn('&lt;Link&gt;', markup)
            self.assertIn('x=1&amp;y=&quot;2&quot;', markup)
            self.assertIn('type="callback_data" data="callback-token"', markup)
            self.assertIn('A &amp; B', markup)
            self.assertIn('type="switch_inline_query_current_chat" query="input-token "', markup)
            self.assertIsNone(getattr(request, 'reply_markup', None))
            self.assertEqual(unit['buttons'][0][0]['callback'], callback)
            self.assertEqual(unit['buttons'][0][1]['handler'], callback)
            await namespace['_edit_rich'](module, form, '<b>Done</b>', reply_markup=[])
            self.assertEqual(unit['buttons'], [])
            self.assertNotIn('<tg-button', client.requests[-1].rich_message.html)

        for name in MODULES:
            with self.subTest(module=name):
                asyncio.run(verify(ROOT / f'{name}.py'))

    def test_module_button_bindings(self):
        for path in sorted(ROOT.glob("*.py")):
            with self.subTest(module=path.name):
                source = path.read_text(encoding="utf-8")
                compile(source, str(path), "exec")
                tree = ast.parse(source)
                self.assertNotIn("ReplyInlineMarkup([])", source)
                for cls in tree.body:
                    if not isinstance(cls, ast.ClassDef):
                        continue
                    methods = {n.name: n for n in cls.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
                    for node in ast.walk(cls):
                        if not isinstance(node, ast.Dict):
                            continue
                        fields = {k.value: v for k, v in zip(node.keys, node.values) if isinstance(k, ast.Constant)}
                        if "text" not in fields:
                            continue
                        for kind in ("handler", "callback"):
                            target = fields.get(kind)
                            if not isinstance(target, ast.Attribute) or ast.unparse(target.value) != "self":
                                continue
                            location = f"{path.name}:{node.lineno} {target.attr}"
                            self.assertIn(target.attr, methods, location)
                            method = methods[target.attr]
                            args = fields.get("args", ast.Tuple(elts=[]))
                            if "kwargs" in fields or not isinstance(args, (ast.Tuple, ast.List)):
                                continue
                            if any(isinstance(arg, ast.Starred) for arg in args.elts):
                                continue
                            static = any(ast.unparse(d) == "staticmethod" for d in method.decorator_list)
                            count = len(args.elts) + 2 + (kind == "handler") - static
                            params = method.args
                            self.assertGreaterEqual(count, len(params.args) - len(params.defaults), location)
                            if not params.vararg:
                                self.assertLessEqual(count, len(params.args), location)

    def test_note_folder_navigation(self):
        path = ROOT / "Note.py"
        tree = ast.parse(path.read_text())
        tree.body = [node for node in tree.body if not isinstance(node, ast.ImportFrom) or not node.level]
        env = {
            "__name__": "note_test",
            "loader": SimpleNamespace(
                Module=object, tds=lambda cls: cls, command=lambda **kwargs: lambda func: func,
                ConfigValue=lambda key, value, description: (key, value),
                ModuleConfig=lambda *pairs: dict(pairs),
            ),
            "utils": SimpleNamespace(rand=lambda size: "token", get_args_raw=lambda message: ""),
        }
        exec(compile(tree, str(path), "exec"), env)

        async def verify(russian, native):
            note = env["Note"]()
            if russian:
                note.strings = {**note.strings, **note.strings_ru}
            note.config["FOLDERS"] = {"global": {}}
            note._storage_topic = note._asset_channel = 1
            note.get_prefix = lambda: "."
            bot = Client()
            unit = {"inline_message_id": types.InputBotInlineMessageID(2, 1, 3)}
            call = SimpleNamespace(unit_id="panel", inline_message_id=unit["inline_message_id"],
                                   answer=AsyncMock(), delete=AsyncMock())

            def prepare(rows):
                for i, button in enumerate(b for row in rows for b in row):
                    button["_switch_query" if "input" in button else "_callback_data"] = f"token{i}"
                return True

            async def form(**kwargs):
                self.assertEqual(kwargs.get("rich_controls", False), native)
                unit["buttons"] = kwargs["reply_markup"]
                prepare(unit["buttons"])
                return call

            note.inline = SimpleNamespace(form=form, _units={"panel": unit}, _bot_client=bot,
                                          _custom_map={}, _prepare_buttons=prepare, _normalize_markup=lambda rows: rows)
            if native:
                note.inline._rich_controls = True

            async def press(key, value=None):
                button = next(b for row in unit["buttons"] for b in row if b["text"] == note.strings[key])
                if value is None:
                    await button["callback"](call, *button["args"])
                else:
                    await button["handler"](call, value, *button["args"])

            await note.note(SimpleNamespace(is_private=True, chat_id=1, get_reply_message=AsyncMock(return_value=None)))
            await press("folders")
            self.assertIn("switch_inline_query_current_chat", bot.requests[-1].rich_message.html)
            await press("new_folder", "A & <B>")
            self.assertIn("A &amp; &lt;B&gt;", bot.requests[-1].rich_message.html)
            await press("back")
            await press("back")
            await press("close")
            call.delete.assert_awaited_once()
            self.assertFalse(note._menus)
            self.assertEqual(len(bot.requests), 4 if native else 5)
            for request in bot.requests:
                self.assertIsNone(request.reply_markup)
                self.assertIn('type="callback_data"', request.rich_message.html)
                self.assertTrue(bytes(request))

        for russian in (False, True):
            for native in (False, True):
                with self.subTest(russian=russian, native=native):
                    asyncio.run(verify(russian, native))

    def test_uploader_pages_and_statistics_navigation(self):
        import re
        import secrets
        from unittest.mock import Mock

        def load_panel(name, names, constants):
            tree = ast.parse((ROOT / f"{name}.py").read_text())
            cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == name)
            cls.bases = []
            cls.decorator_list = []
            cls.body = [node for node in cls.body if getattr(node, "name", "") in names or
                        isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) in ("strings", "strings_ru")]
            tree.body = [node for node in tree.body if isinstance(node, ast.Assign)
                         and ast.unparse(node.targets[0]) in constants or getattr(node, "name", "") in ("_format_bytes", "_escape")]
            tree.body.append(cls)
            ns = dict(tl=types, re=re, secrets=secrets, unescape=html.unescape)
            exec(compile(tree, name, "exec"), ns)
            return ns[name](), ns

        for russian in (False, True):
            upload, ns = load_panel("Uploader", {"_show_hosts", "_s", "_fail_rows"}, {"PROVIDERS"})
            stats, _ = load_panel("Statistics", {"_button", "_markup", "_rich_view", "_rich_label", "_rich_text", "_rich_button"}, {"ICONS", "PERIODS"})
            if russian:
                for panel in (upload, stats):
                    panel.strings = {**panel.strings, **panel.strings_ru}
            upload._cb_upload = upload._cb_back = upload._cb_close = Mock()
            upload.get_prefix = lambda: "."
            upload._edit_rich = AsyncMock()
            hosts = []
            for page in (0, 1):
                asyncio.run(upload._show_hosts(None, "id", "A & B", 1024, page))
                edit = upload._edit_rich.await_args
                self.assertIn("A &amp; B", edit.args[1])
                self.assertIn(f"{page + 1}/2", edit.args[1])
                rows = edit.kwargs["reply_markup"]
                self.assertEqual(list(map(len, rows)), [2, 2, 2])
                hosts.extend(button["args"][1] for row in rows[:2] for button in row)
                self.assertIn(("id", 1 - page), [button["args"] for button in rows[-1]])
                self.assertEqual(upload._fail_rows("id", page)[0][0]["args"], ("id", page))
            self.assertEqual(hosts, list(ns["PROVIDERS"]))
            stats._page, stats._close, stats._history = Mock(), Mock(), Mock()
            for stats._premium in (False, True):
                rows = stats._markup("overview", "week")
                rich, actions = stats._rich_view("<b>Statistics</b>\nToday", rows)
                self.assertTrue(bytes(rich))
                tables = [block for block in rich.blocks if isinstance(block, types.PageBlockTable)]
                self.assertEqual([len(row.cells) for table in tables for row in table.rows], [4, 4, 4])
                self.assertTrue(tables[0].rows[0].cells[1].header)
                self.assertEqual(len(actions), 12)

    def test_info_answer_types(self):
        import re
        path = ROOT / "Info.py"
        tree = ast.parse(path.read_text())
        cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "Info")
        helper = next(node for node in tree.body if getattr(node, "name", "") == "_rich_html")
        method = next(node for node in cls.body if getattr(node, "name", "") == "_answer_rich")
        method.decorator_list = []
        utils = SimpleNamespace(answer=AsyncMock())
        env = dict(tl=types, re=re, utils=utils)
        exec(compile(ast.Module(body=[helper, method], type_ignores=[]), str(path), "exec"), env)
        inline = SimpleNamespace(form=AsyncMock())
        client = SimpleNamespace(loader=SimpleNamespace(inline=inline), feroku_me=SimpleNamespace(premium=True),
                                 edit_rich_message=AsyncMock())
        message = SimpleNamespace(client=client, peer_id=123, out=True, via_bot_id=None, fwd_from=None)
        text = "<b>Name</b>\n<blockquote>A &amp; B</blockquote>"
        asyncio.run(env["_answer_rich"](message, text))
        markup = utils.answer.await_args.kwargs["rich_message"]
        self.assertIsInstance(markup, str)
        self.assertIn("A &amp; B", markup.replace("\r\n", "\n"))
        for premium in (True, False):
            client.feroku_me.premium = premium
            asyncio.run(env["_answer_rich"](message, text, types.InputPhoto(1, 2, b"photo")))
            send = client.edit_rich_message if premium else inline.form
            rich = send.await_args.kwargs["rich_message"]
            self.assertTrue(bytes(rich))
            self.assertEqual(len(rich.files), 1)
            self.assertIn("tg://photo?id=pavatar", rich.html)
