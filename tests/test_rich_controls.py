import ast
import asyncio
import html
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import AsyncMock


ROOT = Path(__file__).resolve().parents[1]
MODULES = (
    'AntiAccessHash AntiLogin AutoAvka Chunker CoverEditor Deleter EmojiClone FA Gift '
    'Grabber Gift2Sticker HoyoClaimer KeyKeeper MetaDataDumper OnlineKeeper PackDumper ProxyScanner '
    'QRAuthDumper SQLDumper MiniAppDumper Pic2Emoji NetTester Note RaidProtection Robber Rofls ShorBot StickerClone Stories TeleScan Token Twin Uploader VKCalls '
    'Session SwiftQR WebDeployer XRay YNDXMusic SCMusic YTMusic SessionKiller TW'
).split()


class Value:
    def __init__(self, *args, **kwargs):
        self.args = args
        self.__dict__.update(kwargs)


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
            method = next(node for node in cls.body if isinstance(node, ast.AsyncFunctionDef) and node.name == '_edit_rich')
            namespace = {
                'escape_attribute': html.escape,
                'InputRichMessageHTML': Value,
                'EditInlineBotMessageRequest': Value,
                'rich_types': SimpleNamespace(ReplyInlineMarkup=Value),
            }
            exec(compile(ast.Module(body=[method], type_ignores=[]), str(path), 'exec'), namespace)
            unit = {'inline_message_id': SimpleNamespace(dc_id=2)}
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
                     {'text': 'Input', 'input': 'value'}]]
            await namespace['_edit_rich'](module, form, '<b>Title</b>', reply_markup=rows)
            request = client.requests[-1]
            markup = request.rich_message.args[0]
            self.assertIn('type="callback_data" data="callback-token"', markup)
            self.assertIn('A &amp; B', markup)
            self.assertIn('type="switch_inline_query_current_chat" query="input-token "', markup)
            self.assertEqual(request.reply_markup.args, ([],))
            self.assertEqual(unit['buttons'][0][0]['callback'], callback)

        for name in MODULES:
            with self.subTest(module=name):
                asyncio.run(verify(ROOT / f'{name}.py'))
