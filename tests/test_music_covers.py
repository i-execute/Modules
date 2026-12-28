import ast
import asyncio
import textwrap
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

ROOT = Path(__file__).resolve().parents[1]
MUSIC = {
    name: (ROOT / name).read_text(encoding="utf-8") for name in ("YNDXMusic.py", "YTMusic.py", "SCMusic.py")
}


@pytest.mark.parametrize("name", ("YTMusic.py", "SCMusic.py"))
def test_music_modules_carry_no_upload_host(name):
    text = MUSIC[name]
    assert "UPLOAD_PROVIDER" not in text
    assert "UPLOAD_PROVIDERS" not in text
    assert "x0.at" not in text
    assert "uguu.se" not in text
    assert "pomf.lain.la" not in text
    assert "_upload_via" not in text
    assert "_parse_upload_url" not in text


def test_yandex_cover_is_passed_as_a_jpeg_upload():
    text = MUSIC["YNDXMusic.py"]
    assert "def cover_photo(data: bytes):" in text
    assert 'buf.name = "cover.jpg"' in text
    values = [
        line.split("=", 1)[1].strip()
        for line in text.split("\n")
        if line.strip().startswith(("edit_kwargs[", "form_kwargs[", "photo = cover_photo("))
        and ('"photo"]' in line.strip() or "cover_photo(" in line.strip())
    ]
    assert values
    assert any("cover_photo(" in value for value in values)


@pytest.mark.parametrize("name", ("YTMusic.py", "SCMusic.py"))
def test_other_music_modules_still_use_a_remote_url(name):
    text = MUSIC[name]
    assert "cover_photo" not in text
    for line in text.split("\n"):
        stripped = line.strip()
        if stripped.startswith(("edit_kwargs[", "form_kwargs[")) and '"photo"]' in stripped:
            value = stripped.split("=", 1)[1].strip()
            assert value.isidentifier(), stripped


@pytest.mark.parametrize("name", ("YNDXMusic.py", "YTMusic.py", "SCMusic.py"))
def test_no_cover_is_fetched_from_a_file_host(name):
    text = MUSIC[name]
    tree = ast.parse(text)
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and "cover" in node.name:
            chunk = ast.get_source_segment(text, node) or ""
            assert "_upload" not in chunk, node.name


@pytest.mark.parametrize("name", sorted(MUSIC))
@pytest.mark.parametrize("mode", ["present", "missing", "edit_failed", "no_form"])
def test_cover_is_optional_and_applied_after_form_creation(name, mode):
    tree = ast.parse(MUSIC[name])
    import io
    from telethon.tl import types
    from telethon.tl.functions.messages import UploadMediaRequest

    methods = [node for node in ast.walk(tree) if isinstance(node, ast.AsyncFunctionDef)
               and node.name in ("_safe_form", "_safe_edit")]
    scope = dict(_log=Mock(), music_tl=types, MusicUploadMediaRequest=UploadMediaRequest, io=io)
    exec(compile(ast.Module(body=methods, type_ignores=[]), name, "exec"), scope)
    form = Mock() if mode != "no_form" else None
    bot = AsyncMock(return_value=SimpleNamespace(photo=types.InputPhoto(1, 2, b"photo")))
    owner = SimpleNamespace(_form_rich=AsyncMock(return_value=form), _edit_rich=AsyncMock(),
                            _client=SimpleNamespace(tg_id=1), inline=SimpleNamespace(_bot_client=bot),
                            _rich_track=types.InputRichMessageHTML)
    owner._safe_edit = scope["_safe_edit"].__get__(owner)
    if mode == "edit_failed":
        owner._edit_rich.side_effect = [RuntimeError("edit failed"), True]
    kwargs = {"text": "track", "reply_markup": [[{"text": "play"}]]}
    photo = None if mode == "missing" else b"cover"
    result = asyncio.run(scope["_safe_form"](owner, photo=photo, **kwargs))
    owner._form_rich.assert_awaited_once_with(**kwargs)
    assert result is form
    if mode in ("missing", "no_form"):
        owner._edit_rich.assert_not_awaited()
        bot.upload_file.assert_not_awaited()
    else:
        bot.upload_file.assert_awaited_once()
        edit = owner._edit_rich.await_args_list[0]
        assert edit.args == (form, "track")
        assert edit.kwargs["reply_markup"] == kwargs["reply_markup"]
        assert bytes(edit.kwargs["rich"]) and edit.kwargs["rich"].files
        if mode == "edit_failed":
            assert not owner._edit_rich.await_args.kwargs["rich"].files


@pytest.mark.parametrize(
    "name,getter,tail",
    (
        ("YTMusic.py", "_yts_get_cover", "_best_thumb_url"),
        ("SCMusic.py", "_scs_get_cover", "_big_artwork"),
        ("YNDXMusic.py", "_yms_get_cover", "_cover_bytes"),
    ),
)
def test_cover_getter_never_talks_to_a_file_host(name, getter, tail):
    tree = ast.parse(MUSIC[name])
    body = None
    for node in ast.walk(tree):
        if isinstance(node, ast.AsyncFunctionDef) and node.name == getter:
            body = node
    assert body is not None, getter
    source = ast.get_source_segment(MUSIC[name], body) or ""
    assert tail in source
    assert "_upload" not in source
    assert "x0.at" not in source


def test_image_is_recognised_by_telegram_before_it_is_sent():
    yndx = MUSIC["YNDXMusic.py"]
    assert 'buf.name = "cover.jpg"' in yndx

    tree = ast.parse(MUSIC["YTMusic.py"])
    thumbs = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_best_thumb_url"
    ][0]
    thumbs_source = ast.get_source_segment(MUSIC["YTMusic.py"], thumbs) or ""
    assert ".jpg" in thumbs_source

    sc = MUSIC["SCMusic.py"]
    assert '"-t500x500.jpg"' in sc

    for name in ("YNDXMusic.py", "YTMusic.py", "SCMusic.py"):
        for line in MUSIC[name].split("\n"):
            if '"photo"] =' in line:
                assert "avatars" not in line, (name, line)


def test_cover_object_looks_like_an_image_to_telethon():
    import io
    import re as _re

    source = MUSIC["YNDXMusic.py"]
    lines = source.split("\n")
    body = None
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.FunctionDef) and node.name == "cover_photo":
            body = textwrap.dedent("\n".join(lines[node.lineno - 1 : node.end_lineno]))
    assert body
    namespace = {"io": io}
    exec(body, namespace)
    cover = namespace["cover_photo"](b"\xff\xd8\xff" + b"0" * 300)
    assert isinstance(cover, io.BytesIO)
    assert _re.match(r"\.(png|jpe?g)$", "." + cover.name.rsplit(".", 1)[-1], _re.IGNORECASE)
    assert namespace["cover_photo"](b"") is None


def test_yandex_module_uploads_only_tracks():
    text = MUSIC["YNDXMusic.py"]
    tree = ast.parse(text)
    providers = None
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == "UPLOAD_PROVIDERS" for t in node.targets
        ):
            providers = set(ast.literal_eval(node.value))
    assert providers == {"x0.at", "uguu.se", "pomf.lain.la"}
    assert '"UPLOAD_PROVIDER"' in text
    assert "YMT_UPLOAD_URL" not in text
    callers = [
        node.name
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and any(
            isinstance(inner, ast.Call)
            and isinstance(inner.func, ast.Name)
            and inner.func.id == "_upload_audio"
            for inner in ast.walk(node)
        )
    ]
    assert callers
