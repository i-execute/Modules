import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, call

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _method(module, name):
    path = ROOT / f"{module}.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    (method,) = [
        node for node in ast.walk(tree) if isinstance(node, ast.AsyncFunctionDef) and node.name == name
    ]
    scope = {"asyncio": asyncio}
    exec(compile(ast.Module(body=[method], type_ignores=[]), str(path), "exec"), scope)
    return scope[name]


@pytest.mark.parametrize("failed", [False, True], ids=["empty", "unavailable"])
def test_stories_distinguishes_empty_albums_from_load_failure(failed):
    form = AsyncMock()

    async def load():
        form.edit.assert_awaited_once_with("loading", reply_markup=[])
        if failed:
            raise OSError()
        return []

    owner = SimpleNamespace(
        _edit_rich=lambda call, *args, **kwargs: call.edit(*args, **kwargs),
        strings={"loading_albums": "loading", "albums_failed": "failed", "btn_back": "back"},
        _get_albums=load,
        _cb_main_menu=AsyncMock(),
    )
    result = asyncio.run(_method("Stories", "_load_menu_albums")(owner, form))
    if failed:
        assert result is None
        assert form.edit.await_args.args == ("failed",)
        assert form.edit.await_args.kwargs["reply_markup"][0][0]["callback"] == owner._cb_main_menu
    else:
        assert result == []
        assert form.edit.await_args_list == [call("loading", reply_markup=[])]


def test_sticker_conversion_runs_outside_event_loop():
    import threading

    main = threading.get_ident()

    def encode(data, mime, size):
        assert threading.get_ident() != main
        assert (data, mime, size) == (b"input", "video/mp4", 512)
        return b"output"

    owner = SimpleNamespace(_encode_webm=encode)
    assert asyncio.run(_method("StickerClone", "_to_webm")(owner, b"input", "video/mp4")) == b"output"
