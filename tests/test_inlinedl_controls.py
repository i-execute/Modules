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
