import html
import ast
import asyncio
import re
import secrets
import mimetypes
import os
import time
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from PIL import Image, ImageOps


def _namespace():
    path = Path(__file__).resolve().parents[1] / "InlineDL.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    functions = {"_save_photo", "_retry_topic_send", "_fmt_elapsed"}
    methods = {"_process", "_deliver", "_disk_job"}
    body = [node for node in tree.body if getattr(node, "name", None) in functions]
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "InlineDL")
    cls.body = [node for node in cls.body if getattr(node, "name", None) in methods]
    cls.bases = []
    cls.decorator_list = []
    scope = {
        "asyncio": asyncio, "html_lib": html, "secrets": secrets, "mimetypes": mimetypes, "os": os, "time": time,
        "Image": Image, "ImageOps": ImageOps, "BytesIO": BytesIO, "MB": 1024**2, "BOT_LIMIT": 2000 * 1024**2,
        "_pick_thumb": lambda entry: None,
        "utils": SimpleNamespace(escape_html=lambda value: value),
        "tl_utils": SimpleNamespace(get_input_media=lambda media: media),
        "functions": SimpleNamespace(messages=SimpleNamespace(UploadMediaRequest=SimpleNamespace)),
        "InputMediaUploadedPhoto": type("UploadedPhoto", (SimpleNamespace,), {}),
        "InputMediaUploadedDocument": type("UploadedDocument", (SimpleNamespace,), {}),
        "InputPeerSelf": SimpleNamespace,
        "DocumentAttributeFilename": lambda name: SimpleNamespace(file_name=name),
    }
    exec(compile(ast.Module(body=body + [cls], type_ignores=[]), str(path), "exec"), scope)
    return scope


def _image(fmt):
    stream = BytesIO()
    Image.new("RGB", (40, 30), "blue").save(stream, format=fmt)
    return stream.getvalue()


@pytest.mark.parametrize(("fmt", "raw_ext"), [("JPEG", ".jpg"), ("PNG", ".png"), ("WEBP", ".webp")])
@pytest.mark.parametrize("raw", [False, True])
def test_download_naming_and_inline_media_type(tmp_path, fmt, raw_ext, raw):
    scope = _namespace()
    data = _image(fmt)
    scope["download_image"] = AsyncMock(return_value=data)
    probe = scope["InlineDL"]()
    probe.config = {"DIRECT_LIMIT_MB": 1}
    probe.strings = {"caption": "{title} | {info}"}
    probe._resolve_entry = AsyncMock(return_value={"thumbnail": "https://example.test/a.b.c"})
    probe._after_markup = lambda job: None
    probe._asset_channel = lambda: None
    probe._upload_cb = lambda job: None
    bot = AsyncMock(return_value="media")
    probe._bot = lambda: bot
    job = {
        "dir": str(tmp_path), "mode": "raw" if raw else "photo", "title": "Фото.с.точками.png",
        "url": "https://example.test/a", "user": 1, "st": {}, "t0": time.time(),
    }
    caption, media, _ = asyncio.run(probe._process(job))
    assert job["title"] in caption
    assert media == "media"
    path = Path(bot.upload_file.await_args.args[0])
    assert re.fullmatch(r"photo_[0-9a-f]{6}", path.stem)
    assert path.suffix == (raw_ext if raw else ".jpg")
    assert path.parent == tmp_path
    upload = bot.await_args.args[0].media
    if raw:
        assert path.read_bytes() == data
        assert isinstance(upload, scope["InputMediaUploadedDocument"])
        assert upload.force_file is True
        assert upload.attributes[0].file_name == path.name
        assert upload.mime_type == Image.MIME[fmt]
    else:
        assert isinstance(upload, scope["InputMediaUploadedPhoto"])
        with Image.open(path) as image:
            assert image.format == "JPEG"
            image.load()


@pytest.mark.parametrize("raw", [False, True])
def test_photo_delivery_through_topic_keeps_mode(tmp_path, raw):
    scope = _namespace()
    path = tmp_path / "597691a.jpg"
    path.write_bytes(_image("JPEG"))
    probe = scope["InlineDL"]()
    probe.config = {"DIRECT_LIMIT_MB": 0}
    probe._check_size = lambda size: "channel"
    probe._ensure_topic = AsyncMock(return_value=4)
    probe._topic_id = 4
    probe._upload_cb = lambda job: None
    bot = AsyncMock()
    bot.send_file.return_value = SimpleNamespace(media="media")
    probe._bot = lambda: bot
    media = asyncio.run(probe._deliver(
        {"st": {}}, str(path), [], None, "image/jpeg", raw, "caption", photo=not raw,
    ))
    assert media == "media"
    assert bot.send_file.await_args.kwargs["force_document"] is raw
    assert bot.send_file.await_args.kwargs["supports_streaming"] is False
    assert bot.send_file.await_args.args == ("channel", str(path))
