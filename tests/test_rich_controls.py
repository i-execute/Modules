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
