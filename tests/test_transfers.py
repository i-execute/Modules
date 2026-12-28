import ast
import asyncio
import importlib.util
import os
import secrets
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parents[1]


def uploader():
    pytest.importorskip("feroku.loader")
    spec = importlib.util.spec_from_file_location("feroku.Modules.Uploader", ROOT / "Uploader.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    instance = mod.Uploader()
    instance._edit_rich = lambda call, text, **kw: call.edit(text, **kw)
    instance._form_rich = lambda **kw: instance.inline.form(**kw)
    instance.get_prefix = lambda: "."
    return instance, next(iter(mod.PROVIDERS))


def test_kill_during_spawn(tmp_path, monkeypatch):
    async def scenario():
        module, host = uploader()
        form = AsyncMock()
        path = tmp_path / "test.bin"
        path.write_bytes(b"test")
        module._pending_files["one"] = (str(path), path.name, "file", 4, 0)
        module._make_curl_args = lambda *_: [sys.executable, "-c", "import time;time.sleep(30)"]
        start = asyncio.create_subprocess_exec
        started = asyncio.Event()
        release = asyncio.Event()
        children = []

        async def spawn(*args, **kwargs):
            proc = await start(*args, **kwargs)
            children.append(proc)
            started.set()
            await release.wait()
            return proc

        monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
        await module._cb_upload(form, "one", host)
        await asyncio.wait_for(started.wait(), 3)
        task = module._jobs["one"]
        await module._cb_upload(form, "one", host)
        await module._cb_kill(form, "one", "old")
        assert module._jobs["one"] is task and not task.done()
        kill = asyncio.create_task(module._cb_kill(form, "one", task.get_name()))
        await asyncio.sleep(0)
        await module._cb_kill(form, "one", task.get_name())
        release.set()
        await asyncio.wait_for(kill, 3)
        assert len(children) == 1 and children[0].returncode is not None
        assert task.cancelled() and not module._jobs and not module._pending_files
        assert not path.exists()
        assert form.edit.await_count == 2
        assert not (asyncio.all_tasks() - {asyncio.current_task()})

    asyncio.run(scenario())


def test_unload_during_download(tmp_path):
    async def scenario():
        module, _ = uploader()
        module._tmp = str(tmp_path)
        ready = asyncio.Event()
        paths = []

        async def fetch(path):
            paths.append(Path(path))
            paths[0].write_bytes(b"partial")
            ready.set()
            await asyncio.Event().wait()

        module._launch("a", module._download_flow, AsyncMock(), "file", "file", fetch, "a")
        await asyncio.wait_for(ready.wait(), 2)
        await module.on_unload()
        assert paths[0].parent == tmp_path and not paths[0].exists()
        assert not module._jobs and not module._pending_files

    asyncio.run(scenario())


def grabber():
    tree = ast.parse((ROOT / "Grabber.py").read_text())
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "Grabber")
    names = {"_build_format_string", "_get_audio_info_ffprobe", "_check_video_audio", "_fetch_media"}
    cls.body = [node for node in cls.body if getattr(node, "name", "") in names]
    cls.decorator_list = cls.bases = []
    tree.body = [cls]
    namespace = {"os": os}
    exec(compile(tree, "Grabber.py", "exec"), namespace)
    module = namespace["Grabber"]()
    module.strings = {"no_audio": "no audio", "media_missing": "missing"}
    return module


@pytest.mark.skipif(not all(map(shutil.which, ("ffmpeg", "ffprobe"))), reason="requires FFmpeg")
def test_grabber_audio(tmp_path):
    module = grabber()
    video = str(tmp_path / "video.mp4")
    combined = str(tmp_path / "combined.mp4")
    ffmpeg = ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=s=128x72:d=1"]
    subprocess.run([*ffmpeg, "-c:v", "mpeg4", video], check=True)
    with pytest.raises(RuntimeError, match="no audio"):
        module._check_video_audio(video)
    subprocess.run([*ffmpeg, "-f", "lavfi", "-i", "sine=d=1", "-c:v", "mpeg4", "-c:a", "mp3", combined], check=True)
    result = module._check_video_audio(combined)
    assert module._get_audio_info_ffprobe(result)["codec"] == "aac"
    assert module._get_audio_info_ffprobe(result)["duration"] > 0.9


def test_ymt_file_flag(tmp_path):
    tree = ast.parse((ROOT / "YNDXMusic.py").read_text())
    body = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == "_tmp_job":
            body.append(node)
        if isinstance(node, ast.ClassDef) and node.name in ("YNDXMusic", "YMApiClient"):
            node.bases = []
            node.decorator_list = []
            node.body = [f for f in node.body if getattr(f, "name", "") in {"_mk_tmp_dir", "ymt", "track_artist", "track_title"}]
            for f in node.body:
                if f.name == "ymt":
                    f.decorator_list = []
            body.append(node)
    tree.body = body
    utils = SimpleNamespace(get_args_raw=lambda msg: msg.message.split()[1], answer=AsyncMock())
    scope = dict(os=os, shutil=shutil, secrets=secrets, Message=object, utils=utils)
    exec(compile(tree, "YNDXMusic.py", "exec"), scope)
    module = scope["YNDXMusic"]()
    module.strings = {"fetching": "fetch", "downloading": "download", "uploading": "upload"}
    module._now_track_id = None
    module.get_prefix = lambda: "."
    module._tmp = str(tmp_path)
    module._ensure_ym = AsyncMock(return_value=True)
    module._get_now_playing_track = AsyncMock(return_value={"playable_id": "1", "track": SimpleNamespace(title="test", artists=[])})
    module._prepare_track_file = AsyncMock(return_value=({}, None))
    module._send_audio = AsyncMock(return_value=True)
    module._is_forum_chat = AsyncMock(return_value=False)
    message = AsyncMock()
    message.chat_id = 5
    message.message = ".ymt f"
    asyncio.run(module.ymt(message))
    assert module._prepare_track_file.await_args.kwargs["with_cover"]
    module._send_audio.assert_awaited_once_with(5, {}, reply_to=None)
    assert not list(tmp_path.iterdir())
