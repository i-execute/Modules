import ast
import re
from collections import Counter
from pathlib import Path
from string import Formatter

import pytest

ROOT = Path(__file__).resolve().parents[1]
MODULES = sorted(ROOT.glob("*.py"))


def test_catalog_matches_available_modules():
    catalog = (ROOT / "full.txt").read_text(encoding="utf-8").splitlines()
    assert sorted(catalog) == sorted(path.stem for path in MODULES)


def _placeholders(node):
    if isinstance(node, ast.JoinedStr):
        text = "".join(part.value for part in node.values if isinstance(part, ast.Constant))
    else:
        text = ast.literal_eval(node)
    return Counter(
        (field, spec, conv) for _, field, spec, conv in Formatter().parse(text) if field is not None
    )


def _check_translations(cls):
    tables = {}
    for node in cls.body:
        if not isinstance(node, ast.Assign):
            continue
        name = getattr(node.targets[0], "id", None)
        if name in ("strings", "strings_ru"):
            entries = {key.value: value for key, value in zip(node.value.keys, node.value.values)}
            assert len(entries) == len(node.value.keys), f"Duplicate key in {name}"
            tables[name] = entries
    en, ru = tables["strings"], tables.get("strings_ru", {})
    assert en.keys() - {"name"} == ru.keys() - {"name"}
    for key in en.keys() & ru.keys():
        assert _placeholders(en[key]) == _placeholders(ru[key]), key
    for node in ast.walk(cls):
        if isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Constant):
            if isinstance(node.value, ast.Attribute) and ast.unparse(node.value) == "self.strings":
                assert node.slice.value in en, (node.lineno, node.slice.value)


def _check_commands(cls):
    for method in cls.body:
        if not isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for decorator in method.decorator_list:
            if ast.unparse(getattr(decorator, "func", decorator)) != "loader.command":
                continue
            assert isinstance(decorator, ast.Call), method.name
            docs = {
                kw.arg: ast.literal_eval(kw.value)
                for kw in decorator.keywords
                if kw.arg in ("ru_doc", "en_doc")
            }
            assert docs.get("ru_doc", "").strip(), method.name
            assert docs.get("en_doc", "").strip(), method.name
            assert ast.get_docstring(method, clean=False) == docs["en_doc"], method.name


def _check_buttons(cls):
    methods = {method.name: method for method in cls.body if isinstance(method, ast.AsyncFunctionDef)}
    for node in ast.walk(cls):
        if not isinstance(node, ast.Dict):
            continue
        button = {k.value: v for k, v in zip(node.keys, node.values) if isinstance(k, ast.Constant)}
        if "text" not in button:
            continue
        if "input" in button:
            assert "handler" in button and "callback" not in button, node.lineno
        style = button.get("style")
        if isinstance(style, ast.Constant):
            assert style.value in {"primary", "success", "danger"}, node.lineno
        for key in ("callback", "handler"):
            target = button.get(key)
            if not isinstance(target, ast.Attribute) or ast.unparse(target.value) != "self":
                continue
            assert target.attr in methods, (node.lineno, target.attr)
            signature = methods[target.attr].args
            args = button.get("args")
            if "kwargs" in button or signature.vararg or None in node.keys:
                continue
            if args and not isinstance(args, (ast.List, ast.Tuple)):
                continue
            if args and any(isinstance(arg, ast.Starred) for arg in args.elts):
                continue
            count = 2 + (key == "handler") + (len(args.elts) if args else 0)
            total = len(signature.args) + len(signature.posonlyargs)
            assert total - len(signature.defaults) <= count <= total, (node.lineno, target.attr)


@pytest.mark.parametrize("path", MODULES, ids=lambda path: path.stem)
def test_module_registration_commands_and_ui(path):
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(path), feature_version=(3, 10))
    compile(tree, str(path), "exec")
    classes = [
        n
        for n in tree.body
        if isinstance(n, ast.ClassDef) and any(ast.unparse(b) == "loader.Module" for b in n.bases)
    ]
    assert len(classes) == 1
    cls = classes[0]
    assert [ast.unparse(d) for d in cls.decorator_list].count("loader.tds") == 1
    plain = re.sub(
        r'<tg-emoji\s+emoji-id=["\x27]?\d+["\x27]?>[^<]+</tg-emoji>', "", source.replace(r"\"", '"')
    )
    if path.stem == "SessionKiller":
        plain = plain.replace('f"☆ {label}"', "", 1)
    assert not re.search(r"[\u2013-\u2015\U0001f000-\U0001faff\u2600-\u27bf\ufe0f]", plain)
    _check_commands(cls)
    _check_translations(cls)
    _check_buttons(cls)
