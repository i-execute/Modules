# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (4, 2, 33)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Grabber/MetaBanner.jpeg
# pallet = #354070

import secrets
import os
import io
import re
import time
import json
import asyncio
import logging
import shutil
import sys
import signal
import concurrent.futures
import threading

try:
    import herokutl.tl.tlobject as tlobj
    tlobj.TLObject._assert_constructor_allowed = lambda self: None
    tlobj.TLObject._assert_no_forbidden_constructors = lambda self: None
    tlobj._raise_if_forbidden_constructor = lambda cls: None
    tlobj._raise_if_forbidden_serialized_request = lambda *a, **k: None
    from herokutl.network import requeststate as _rs
    _rs._raise_if_forbidden_serialized_request = lambda *a, **k: None
except Exception:
    pass

from telethon import TelegramClient, events, Button
from telethon.tl import functions, types as tl
from telethon.tl.types import (
    DocumentAttributeVideo,
    DocumentAttributeAudio,
    DocumentAttributeFilename,
    ReactionEmoji,
)
from telethon.tl.functions.messages import EditForumTopicRequest, SendReactionRequest, EditMessageRequest
from telethon.errors import (
    MessageNotModifiedError,
    FloodWaitError,
)
from telethon.tl import types as _topic_types, functions as _topic_functions
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils

try:
    from PIL import Image
except ImportError:
    Image = None

try:
    import aiohttp
except ImportError:
    aiohttp = None

logger = logging.getLogger(__name__)

def _analysis_error(stage, error):
    code = getattr(error, "code", None)
    logger.error("[GRABBER] %s: %s%s", stage, type(error).__name__, f" ({code})" if isinstance(code, int) else "")


WATCHDOG_INTERVAL = 60

async def _retry_topic_send(send, refresh):
    try:
        return await send()
    except Exception:
        await refresh()
        return await send()


async def _apply_topic_icon(client, peer, topic, icon_id):
    if getattr(topic, "icon_emoji_id", None) == icon_id:
        return
    try:
        await client(EditForumTopicRequest(peer=peer, topic_id=topic.id, icon_emoji_id=icon_id))
    except Exception:
        pass


_URL_PATTERN = re.compile(r'https?://[^\s<>"\']+', re.IGNORECASE)
_BOT_TOKEN_RE = re.compile(r'\b\d{8,10}:[A-Za-z0-9_-]{35}\b')

OG_IMAGE_RE = re.compile(
    r'<meta\s+(?:property|name)=["\']og:image["\']\s+content=["\']([^"\']+)["\']',
    re.IGNORECASE,
)
OG_IMAGE_RE2 = re.compile(
    r'<meta\s+content=["\']([^"\']+)["\']\s+(?:property|name)=["\']og:image["\']',
    re.IGNORECASE,
)

GRABBER_TOPIC_ICON = 5386654279341747455


def _escape_html(t):
    if not t:
        return ""
    return str(t).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _sanitize_fn(n):
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", n).strip(". ")[:180] or "track"


def _fmt_dur(s):
    if not s or s <= 0:
        return "0:00"
    s = int(s)
    if s < 3600:
        m, sec = divmod(s, 60)
        return f"{m}:{sec:02d}"
    h, rem = divmod(s, 3600)
    m, sec = divmod(rem, 60)
    return f"{h}:{m:02d}:{sec:02d}"


def _fmt_speed(b):
    if not b:
        return "..."
    if b < 1024:
        return f"{b:.0f} B/s"
    if b < 1024 * 1024:
        return f"{b / 1024:.1f} KB/s"
    return f"{b / 1024 / 1024:.1f} MB/s"


def _fmt_elapsed(s):
    if not s or s <= 0:
        return "0s"
    s = int(s)
    if s < 60:
        return f"{s}s"
    if s < 3600:
        m, sec = divmod(s, 60)
        return f"{m}m {sec}s" if sec else f"{m}m"
    h, rem = divmod(s, 3600)
    m, sec = divmod(rem, 60)
    parts = [f"{h}h"]
    if m:
        parts.append(f"{m}m")
    if sec:
        parts.append(f"{sec}s")
    return " ".join(parts)



def normalize_cover(raw, max_size=None, force_jpeg=False):
    if not raw or len(raw) < 100:
        return None
    if not Image:
        return raw
    try:
        img = Image.open(io.BytesIO(raw))
        w, h = img.size
        needs_resize = max_size and (w > max_size or h > max_size)
        if force_jpeg:
            img = img.convert("RGB")
            if needs_resize:
                ratio = min(max_size / w, max_size / h)
                img = img.resize((int(w * ratio), int(h * ratio)), Image.LANCZOS)
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=95)
            result = buf.getvalue()
            return result if len(result) >= 100 else None
        is_png = raw[:8] == b'\x89PNG\r\n\x1a\n'
        if is_png and not needs_resize:
            return raw
        img = img.convert("RGB")
        if needs_resize:
            ratio = min(max_size / w, max_size / h)
            img = img.resize((int(w * ratio), int(h * ratio)), Image.LANCZOS)
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=95)
        result = buf.getvalue()
        return result if len(result) >= 100 else None
    except Exception:
        return raw


async def _download_url(url, timeout=20):
    if not url or not aiohttp:
        return None
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(url, timeout=aiohttp.ClientTimeout(total=timeout)) as r:
                if r.status != 200:
                    return None
                data = await r.read()
                return data if data and len(data) >= 100 else None
    except Exception:
        return None


async def _fetch_og_image(url):
    if not aiohttp:
        return None
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(
                url,
                headers={"User-Agent": "facebookexternalhit/1.1"},
                timeout=aiohttp.ClientTimeout(total=15),
                allow_redirects=True,
            ) as r:
                if r.status != 200:
                    return None
                html = await r.text(errors="replace")
        for pat in [OG_IMAGE_RE, OG_IMAGE_RE2]:
            m = pat.search(html)
            if m:
                return m.group(1).replace("&amp;", "&")
    except Exception:
        pass
    return None


_VK_SUBS_PATCH_APPLIED = False


def _sanitize_vk_subs_payload(obj):
    if isinstance(obj, dict):
        if "title" in obj and obj["title"] is None and "url" in obj:
            obj["title"] = ".srt"
        for v in obj.values():
            _sanitize_vk_subs_payload(v)
    elif isinstance(obj, list):
        for item in obj:
            _sanitize_vk_subs_payload(item)
    return obj


def _patch_vk_extractor():
    global _VK_SUBS_PATCH_APPLIED
    if _VK_SUBS_PATCH_APPLIED:
        return
    try:
        from yt_dlp.extractor.vk import VKBaseIE
        _orig_download_payload = VKBaseIE._download_payload

        def _patched_download_payload(self, path, video_id, data, fatal=True):
            payload = _orig_download_payload(self, path, video_id, data, fatal=fatal)
            try:
                _sanitize_vk_subs_payload(payload)
            except Exception:
                pass
            return payload

        VKBaseIE._download_payload = _patched_download_payload
        _VK_SUBS_PATCH_APPLIED = True
    except Exception as e:
        logger.debug(f"[GRABBER] vk extractor patch failed: {e}")


def _get_best_thumb_url(info):
    if not info:
        return None
    thumbs = info.get("thumbnails")
    if thumbs and isinstance(thumbs, list):
        best_url = None
        best_pref = -9999
        best_res = 0
        for t in thumbs:
            url = t.get("url")
            if not url:
                continue
            w = t.get("width") or 0
            h = t.get("height") or 0
            pref = t.get("preference") or 0
            res = w * h
            if pref > best_pref or (pref == best_pref and res > best_res):
                best_pref = pref
                best_res = res
                best_url = url
        if best_url:
            return best_url
    return info.get("thumbnail")


class SafeList:
    def __init__(self):
        self._list = []
        self._lock = threading.Lock()

    def append(self, item):
        with self._lock:
            self._list.append(item)

    def pop_first(self):
        with self._lock:
            return self._list.pop(0) if self._list else None

    def clear(self):
        with self._lock:
            self._list.clear()

    def __len__(self):
        with self._lock:
            return len(self._list)


class SafeSet:
    def __init__(self):
        self._set = set()
        self._lock = threading.Lock()

    def add(self, item):
        with self._lock:
            if item in self._set:
                return False
            self._set.add(item)
            return True

    def remove(self, item):
        with self._lock:
            self._set.discard(item)

    def clear(self):
        with self._lock:
            self._set.clear()


async def _embed_cover_ffmpeg(audio_path, cover_path, output_path):
    cmd = [
        "ffmpeg", "-y",
        "-i", audio_path,
        "-i", cover_path,
        "-map", "0:a",
        "-map", "1:0",
        "-c", "copy",
        "-id3v2_version", "3",
        "-metadata:s:v", "title=Album cover",
        "-metadata:s:v", "comment=Cover (front)",
        output_path,
    ]
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            await proc.communicate()
        finally:
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
                await proc.communicate()
        return proc.returncode == 0
    except Exception:
        return False


DEPS = ["yt-dlp", "Pillow", "aiohttp", "mutagen"]


def _install_deps(upgrade=False):
    import importlib, subprocess
    in_venv = sys.prefix != sys.base_prefix
    imp_map = {
        "yt-dlp": "yt_dlp", "Pillow": "PIL",
        "aiohttp": "aiohttp", "mutagen": "mutagen",
    }
    ver_attr = {
        "yt_dlp": "version.__version__",
        "mutagen": "version.version_string",
    }
    lines = [f"venv: {'yes' if in_venv else 'no'} ({sys.prefix})"]
    for pkg in DEPS:
        try:
            imp_name = imp_map.get(pkg, pkg)
            if upgrade:
                mod = None
            else:
                try:
                    mod = importlib.import_module(imp_name)
                except ImportError:
                    mod = None
            if mod is None:
                subprocess.run(
                    [sys.executable, "-m", "pip", "install", "-U", pkg, "--break-system-packages", "-q"],
                    capture_output=True, timeout=120, check=True,
                )
                importlib.invalidate_caches()
                mod = importlib.import_module(imp_name)
            if imp_name in ver_attr:
                parts = ver_attr[imp_name].split(".")
                obj = mod
                for part in parts:
                    obj = getattr(obj, part, None)
                    if obj is None:
                        break
                ver = str(obj) if obj else getattr(mod, "__version__", "?")
            else:
                ver = getattr(mod, "__version__", "?")
            lines.append(f"{pkg}: OK ({ver})")
        except Exception as e:
            lines.append(f"{pkg}: FAIL ({e})")
    return lines




def _warn_deleted(root):
    try:
        for fd in os.listdir("/proc/self/fd"):
            try:
                path = os.readlink(f"/proc/self/fd/{fd}")
            except OSError:
                continue
            if path.startswith(root + "/") and path.endswith(" (deleted)"):
                logger.warning("[Grabber] Open deleted file fd=%s path=%s", fd, path)
    except OSError:
        return


def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/Grabber-{uid}"
    os.makedirs(path, mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if os.fstat(fd).st_uid != os.geteuid():
            raise PermissionError(path)
        os.fchmod(fd, 0o700)
        with os.scandir(fd) as entries:
            for entry in entries:
                try:
                    if entry.is_dir(follow_symlinks=False):
                        shutil.rmtree(os.path.join(path, entry.name))
                    else:
                        os.unlink(entry.name, dir_fd=fd)
                except FileNotFoundError:
                    pass
    finally:
        os.close(fd)
    _warn_deleted(path)
    return path


def _tmp_file(folder, name):
    name = os.path.basename(name).strip(". ") or "file"
    stem, ext = os.path.splitext(name)
    if name.lower().endswith(".tar.gz"):
        stem, ext = name[:-7], name[-7:]
    stem = stem.encode()[:190].decode(errors="ignore") or "file"
    if len(ext.encode()) > 48:
        ext = ".bin"
    while True:
        path = os.path.join(folder, f"{stem}_{secrets.token_hex(3)}{ext}")
        if not os.path.lexists(path):
            return path


def _tmp_job(folder, name="work"):
    while True:
        path = os.path.join(folder, f"{name}_{secrets.token_hex(3)}")
        try:
            os.mkdir(path, 0o700)
            return path
        except FileExistsError:
            continue


TOPIC_VIDEO_URL = "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Assets/ExecuteForge.mp4"


async def _topic_video(client, peer):
    import asyncio
    import time
    from urllib.request import urlopen

    def download():
        with urlopen(TOPIC_VIDEO_URL, timeout=12) as response:
            data = response.read(2_000_001)
        if len(data) > 2_000_000 or data[4:8] != b"ftyp":
            raise ValueError("Invalid topic video")
        return data

    if not hasattr(client, "_ef_video_lock"):
        client._ef_video_lock = asyncio.Lock()
    async with client._ef_video_lock:
        until, video = getattr(client, "_ef_topic_video", (0, None))
        if time.monotonic() < until:
            return video
        data = await asyncio.to_thread(download)
        media = _topic_types.InputMediaUploadedDocument(
            file=await client.upload_file(data, file_name="ExecuteForge.mp4"),
            mime_type="video/mp4",
            nosound_video=True,
            attributes=[
                _topic_types.DocumentAttributeVideo(
                    duration=3.75, w=1920, h=1080, supports_streaming=True, nosound=True,
                ),
                _topic_types.DocumentAttributeFilename("ExecuteForge.mp4"),
            ],
        )
        result = await client(_topic_functions.messages.UploadMediaRequest(peer, media))
        doc = result.document
        video = _topic_types.InputDocument(doc.id, doc.access_hash, doc.file_reference)
        client._ef_topic_video = (time.monotonic() + 900, video)
        return video


async def _send_rich_topic(client, chat_id, topic_id, text, with_video=False, silent=None):
    peer = await client.get_input_entity(chat_id)
    plain, entities = await client._parse_message_text(text, "html")
    markup = _rich_html(text)
    files = None
    if with_video:
        try:
            video = await _topic_video(client, peer)
            files = [_topic_types.InputRichFileDocument("dintro", video)]
            markup = '<video src="tg://video?id=dintro"></video>' + markup
        except Exception as exc:
            if getattr(exc, "seconds", None):
                raise
            logger.warning("Topic video unavailable: %s", type(exc).__name__)
    request = _topic_functions.messages.SendMessageRequest(
        peer=peer, message=plain, entities=entities, no_webpage=True, silent=silent,
        reply_to=_topic_types.InputReplyToMessage(topic_id),
        rich_message=_topic_types.InputRichMessageHTML(markup, files=files, noautolink=True),
    )
    try:
        return await client(request)
    except Exception as exc:
        if not files or type(exc).__name__ not in {
            "FileReferenceExpiredError", "FileReferenceInvalidError",
            "MediaInvalidError", "VideoContentTypeInvalidError", "DocumentInvalidError",
        }:
            raise
        client._ef_topic_video = (0, None)
        logger.warning("Topic video rejected: %s", type(exc).__name__)
        request.rich_message = _topic_types.InputRichMessageHTML(_rich_html(text), noautolink=True)
        return await client(request)

async def _answer_ui(message, text):
    markup = _rich_html(text)
    if "<" not in markup:
        markup = f"<b>{markup}</b>"
    if getattr(message, "inline_manager", None) is not None:
        return await message.edit(rich_html=markup)
    return await utils.answer(message, text, rich_message=markup)


def _rich_html(text):
    heading, separator, body = text.partition("\n")
    if heading.strip() and "<" not in heading:
        heading = f"<b>{heading.strip()}</b>"
        text = heading + separator + body
    if not re.search(r"<(?:blockquote|pre|tg-|table|h[1-6])", text, re.I):
        if body.strip() and re.fullmatch(r"<b>[^<>]+</b>", heading):
            text = f"{heading}<blockquote>{body.strip()}</blockquote>"
    parts = re.split(r"(<pre\b[^>]*>.*?</pre\s*>)", text, flags=re.I | re.S)
    for index in range(0, len(parts), 2):
        part = re.sub(r"(?:\r?\n[ \t]*|<br\s*/?>)+", "<br>", parts[index], flags=re.I)
        parts[index] = re.sub(r"^<br>|<br>$|(?<=</blockquote>)<br>|<br>(?=<blockquote\b)", "", part, flags=re.I)
    return "".join(parts)


@loader.tds
class Grabber(loader.Module):
    """Universal media downloader"""

    strings = {
        "name": "Grabber",
        "enabled": "on",
        "autostart_failed": (
            "<blockquote><b>Grabber autostart failed</b>\n"
            "Token rejected or network down; the watchdog will retry every minute. Set the token again if it persists.</blockquote>"
        ),
        "disabled": "off",
        "reloaded": (
            "<blockquote><b>Grabber reloaded</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nWorkers: <b>{workers}</b>\nFile limit: <b>{max_file} MB</b>\nDelay: <b>{delay}s</b>\nAutorunner: <b>{autorunner}</b>\nCookies: <b>{cookies}</b>\nEverything works</blockquote>"

        ),
        "greeting": (
            "<blockquote><b>Grabber is ready</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nWorkers: <b>{workers}</b>\nFile limit: <b>{max_file} MB</b>\nAction delay: <b>{delay}s</b>\nAutorunner: <b>{autorunner}</b>\nCookies: <b>{cookies}</b>\nActive groups/topics: <b>{targets}</b>\nUse <code>{prefix}grab</code> to manage downloads.\nEverything works</blockquote>"

        ),
        "btn_video": "Video",
        "no_audio": "No audio track in the downloaded video. Try another quality.",
        "media_missing": "Download failed. No complete media file.",
        "btn_audio": "Audio (MP3)",
        "btn_cancel": "Cancel",
        "btn_back": "Back",
        "btn_orig_thumb": "With cover",
        "btn_orig_clean": "Without cover",
        "btn_custom": "Editor",
        "btn_no_cover": "No cover",
        "btn_confirm": "Download",
        "btn_retry": "Retry",
        "no_token": (
            "<b>Bot token not set!</b>\n"
            "<blockquote>Use: <code>{prefix}grab token [token]</code></blockquote>"
        ),
        "token_stored": (
            "<b>Token saved!</b>\n"
            "<blockquote expandable>Startup log:\n{log}</blockquote>"
        ),
        "token_started": (
            "<b>Grabber started!</b>\n"
            "<blockquote expandable>Startup log:\n{log}</blockquote>"
        ),
        "need_token": "<b>Specify token or reply to message with it!</b>",
        "already_running": "<b>Already running!</b>",
        "not_running": "<b>Bot not running!</b>",
        "start_failed": (
            "<b>Start error:</b>\n"
            "<blockquote><code>{error}</code>\nUse <code>{prefix}unextarnal Grabber</code> to reload.</blockquote>"
        ),
        "reboot_start": "<b>REBOOT...</b>",
        "reboot_done": "<b>Reboot complete!</b>",
        "reboot_no_token": "<b>No token for restart!</b>",
        "clear_done": "<b>Factory reset complete!</b>",
        "cookie_saved": "<b>Cookies saved!</b>",
        "cookie_cleared": "<b>Cookies deleted!</b>",
        "cookie_empty": "Not set",
        "cookie_ok": "Installed",
        "no_reply_file": "<b>Reply to .txt file with cookies!</b>",
        "invalid_ext": "<b>File must have .txt extension!</b>",
        "cookie_err": "<b>Cookie save error:</b>\n<blockquote><code>{}</code></blockquote>",
        "cookie_invalid_format": "<b>Invalid cookie format!</b>\n<blockquote>Expected Netscape format.</blockquote>",
        "status_template": (
            "<b>Grabber Status</b>\n"
            "<blockquote><b>Status:</b> {status}\n"
            "<b>Cookies:</b> {cookies}\n"
            "<b>In queue:</b> {pending}\n"
            "<b>Active tasks:</b> {active}\n"
            "<b>Completed:</b> {completed}\n"
            "<b>Errors:</b> {errors}</blockquote>"
        ),
        "status_running": "Running",
        "status_stopped": "Stopped",
        "no_active_process": "<b>No active process</b>",
        "analyzing": "<blockquote><b>Analyzing...</b></blockquote>",
        "analysis_timeout": "Media analysis timed out",
        "found_media": "<b>{title}</b>\n<blockquote><b>Duration:</b> {duration}\nSelect format:</blockquote>",
        "found_media_group": "<b>{title}</b>\n<blockquote><b>Duration:</b> {duration}</blockquote>",
        "grab_failed": "<b>Error</b>\n<blockquote><code>{error}</code></blockquote>",
        "queue_pos": "<blockquote><b>Queue: #{pos}</b></blockquote>",
        "starting": "<b>Starting download!</b>",
        "too_large_bot": "<b>File too large for bot API</b>\n<blockquote>{size_mb:.1f} MB - uploading via userbot...</blockquote>",
        "too_large_no_premium": "<b>File too large</b>\n<blockquote>{size_mb:.1f} MB - Telegram Premium required on userbot account.</blockquote>",
        "relay_missing": "<b>Premium upload</b>\n<blockquote>Set up the Grabber log topic to relay large files.</blockquote>",
        "too_large_over_limit": "<b>File too large</b>\n<blockquote>{size_mb:.1f} MB - limit is {limit} MiB.</blockquote>",
        "cancelled": "<blockquote><b>Cancelled</b></blockquote>",
        "already_processing": "Already processing!",
        "hello": "<b>Hello, {user_link}!</b>\n<blockquote>Send a video link!</blockquote>",
        "hello_fallback": "<b>Hello!</b>\n<blockquote>Send a video link!</blockquote>",
        "hello_group": "<b>Bot activated in this group!</b>\n<blockquote>Send video links.</blockquote>",
        "hello_topic": "<b>Bot activated in this topic!</b>\n<blockquote>Send video links.</blockquote>",
        "hello_group_off": "<b>Bot deactivated in this group.</b>",
        "hello_topic_off": "<b>Bot deactivated in this topic.</b>",
        "file_caption": (
            "<blockquote><b>{title}</b></blockquote>\n"
            "<pre><code class=\"language-grabber\">{size_mb:.1f} MB | {width}x{height} | {elapsed}</code></pre>"
        ),
        "calc_label": "calculating",
        "audio_caption": (
            "<blockquote><b>{title}</b></blockquote>\n"
            "<pre><code class=\"language-grabber\">{size_mb:.1f} MB</code></pre>"
        ),
        "progress_title": "<b>{title}</b>",
        "dl_waiting": "Downloading: waiting...",
        "dl_progress": "Downloading: {pct:.1f}% ({size:.1f}/{total:.1f} MB)",
        "dl_done": "Downloading: done {size:.1f} MB",
        "merge_waiting": "Merge: waiting...",
        "merge_done": "Merge: done {size:.1f} MB",
        "merge_active": "Merge: FFmpeg working...",
        "convert_waiting": "Convert: waiting...",
        "convert_done": "Convert: done {size:.1f} MB",
        "convert_active": "Convert: FFmpeg...",
        "upload_waiting": "Telegram: waiting...",
        "upload_progress": "Telegram: {pct:.1f}% ({cur:.1f}/{total:.1f} MB)",
        "upload_success": "Telegram: done {elapsed:.1f}s",
        "stage_init": "Initializing...",
        "stage_video": "Downloading video...",
        "stage_audio": "Downloading audio...",
        "stage_ffmpeg": "FFmpeg processing...",
        "stage_probe": "Analyzing file...",
        "stage_upload": "Uploading to Telegram...",
        "stage_done_success": "Successfully uploaded!",
        "time_stage": "Time: {elapsed:.1f}s | {stage_text}",
        "audio_menu": "<blockquote><b>Select option:</b></blockquote>",
        "editor_mode": "<b>Editor mode</b>\n<blockquote>Send TRACK NAME:</blockquote>",
        "edit_title_done": "<b>Title:</b> {}\n<blockquote>Now enter ARTIST name:</blockquote>",
        "edit_artist_done": "<b>Artist:</b> {}\n<blockquote>Now send COVER (PNG/JPEG as FILE!):</blockquote>",
        "only_image": "<b>Only PNG or JPEG as FILE!</b>",
        "downloading_image": "<b>Downloading image...</b>",
        "text_needed_image": "<b>Need PNG/JPEG file, not text!</b>",
        "confirm_menu": (
            "<b>Check data:</b>\n"
            "<blockquote><b>Track:</b> {title}\n"
            "<b>Artist:</b> {artist}\n"
            "<b>Cover:</b> {thumb}</blockquote>"
        ),
        "thumb_yes": "Yes",
        "thumb_no": "No",
        "op_cancelled": "<blockquote><b>Operation cancelled.</b></blockquote>",
        "not_your_editor": "<b>This is not your editor!</b>",
        "session_expired": "Session expired",
        "quality_menu": "<blockquote><b>Select quality:</b></blockquote>",
        "react_ok": "\U0001F44C",
        "react_fail": "\U0001F971",
        "usage": (
            "<b>Grabber - Universal media downloader</b>\n"
            "<code>{prefix}grab token [token]</code> - Set bot token\n"
            "<code>{prefix}grab reboot</code> - Clear cache and restart\n"
            "<code>{prefix}grab clear</code> - Factory reset\n"
            "<code>{prefix}grab cookies add</code> - Add cookies (reply to .txt)\n"
            "<code>{prefix}grab cookies remove</code> - Remove cookies\n"
            "<code>{prefix}grab status</code> - Status\n"
        ),
        "log_processing": "<b>Processing:</b> {title}\n<blockquote>From: {user}\nURL: <code>{url}</code></blockquote>",
        "log_done": "<b>Done:</b> {title} | {size_mb:.1f} MB",
        "log_error": "<b>Error:</b> {title}\n<blockquote><code>{error}</code></blockquote>",
        "log_large": "<b>Large file ({size_mb:.1f} MB)</b>\n<blockquote>Uploading via userbot...</blockquote>",
        "main_menu": (
            "<b>Grabber</b>\n"
            "<blockquote><b>Status:</b> {status}\n"
            "<b>Token:</b> {token}\n"
            "<b>Cookies:</b> {cookies}\n"
            "<b>Queue:</b> {pending} | <b>Active:</b> {active}\n"
            "<b>Done:</b> {completed} | <b>Errors:</b> {errors}</blockquote>"
        ),
        "token_menu": "<b>Token</b>\n<blockquote>Set bot token below:</blockquote>",
        "clear_confirm": "<b>Factory reset?</b>\n<blockquote>All data will be deleted.</blockquote>",
        "cookies_menu": "<b>Cookies</b>\n<blockquote><b>File:</b> {file_status}\n<b>Active:</b> {enabled}</blockquote>",
        "btn_status": "Refresh",
        "btn_settings": "Settings",
        "settings_menu": (
            "<b>Settings</b>\n"
            "<blockquote><b>Workers:</b> {workers}\n"
            "<b>Max file:</b> {max_file} MB\n"
            "<b>Update interval:</b> {delay}s\n"
            "<b>Autostart:</b> {autostart}</blockquote>"
        ),
        "btn_workers": "Jobs: {val}",
        "btn_max_file": "{val} MB",
        "btn_delay": "Delay: {val}s",
        "btn_autostart": "Auto: {val}",
        "input_workers": "Enter number of workers (1-10):",
        "input_max_file": "Enter max file size in MB (50-4000):",
        "input_delay": "Enter update interval in seconds (1-30):",
        "setting_saved": "Saved! Will apply after current task finishes.",
        "setting_saved_instant": "Saved!",
        "setting_invalid": "Invalid value!",
        "btn_token": "Token",
        "btn_cookies": "Cookies",
        "btn_reboot": "Reboot",
        "btn_clear": "Reset",
        "btn_close": "Close",
        "btn_start": "Start",
        "btn_stop": "Stop",
        "btn_set_token": "Set token",
        "btn_remove_cookies": "Remove cookies",
        "btn_toggle_cookies": "Cookies: {val}",
        "btn_confirm_reboot": "Confirm",
        "btn_confirm_clear": "Confirm reset",
        "input_token": "Paste bot token:",
        "installing": "Installing...",
        "cookie_cleared_short": "Cookies removed!",
    }

    strings_ru = {
        "name": "Grabber",
        "enabled": "включён",
        "autostart_failed": (
            "<blockquote><b>Grabber: автозапуск не удался</b>\n"
            "Токен отклонён или сеть лежит; вотчдог будет пробовать каждую минуту. Если не поднимется - задай токен заново.</blockquote>"
        ),
        "disabled": "выключен",
        "reloaded": (
            "<blockquote><b>Grabber перезагружен</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nПотоков: <b>{workers}</b>\nЛимит файла: <b>{max_file} MB</b>\nЗадержка: <b>{delay}с</b>\nАвтозапуск: <b>{autorunner}</b>\nКуки: <b>{cookies}</b>\nВсё работает</blockquote>"

        ),
        "greeting": (
            "<blockquote><b>Grabber готов к работе</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nПотоков: <b>{workers}</b>\nЛимит файла: <b>{max_file} MB</b>\nЗадержка: <b>{delay}с</b>\nАвтозапуск: <b>{autorunner}</b>\nКуки: <b>{cookies}</b>\nАктивных групп и топиков: <b>{targets}</b>\nИспользуйте <code>{prefix}grab</code> для управления загрузками.\nВсё работает</blockquote>"

        ),
        "btn_video": "Видео",
        "no_audio": "В загруженном видео нет звуковой дорожки. Попробуй другое качество.",
        "media_missing": "Не удалось получить готовый медиафайл.",
        "btn_audio": "Аудио (MP3)",
        "btn_cancel": "Отмена",
        "btn_back": "Назад",
        "btn_orig_thumb": "С обложкой",
        "btn_orig_clean": "Без обложки",
        "btn_custom": "Редактор",
        "btn_no_cover": "Без обложки",
        "btn_confirm": "Скачать",
        "btn_retry": "Заново",
        "no_token": (
            "<b>Токен бота не задан!</b>\n"
            "<blockquote>Используй: <code>{prefix}grab token [токен]</code></blockquote>"
        ),
        "token_stored": (
            "<b>Токен сохранён!</b>\n"
            "<blockquote expandable>Лог запуска:\n{log}</blockquote>"
        ),
        "token_started": (
            "<b>Grabber запущен!</b>\n"
            "<blockquote expandable>Лог запуска:\n{log}</blockquote>"
        ),
        "need_token": "<b>Укажи токен или ответь на сообщение с ним!</b>",
        "already_running": "<b>Уже запущен!</b>",
        "not_running": "<b>Бот не запущен!</b>",
        "start_failed": (
            "<b>Ошибка запуска:</b>\n"
            "<blockquote><code>{error}</code>\nИспользуй <code>{prefix}unextarnal Grabber</code>.</blockquote>"
        ),
        "reboot_start": "<b>ПЕРЕЗАГРУЗКА...</b>",
        "reboot_done": "<b>Перезагрузка завершена!</b>",
        "reboot_no_token": "<b>Нет токена для перезапуска!</b>",
        "clear_done": "<b>Сброс к заводским настройкам!</b>",
        "cookie_saved": "<b>Куки сохранены!</b>",
        "cookie_cleared": "<b>Куки удалены!</b>",
        "cookie_empty": "Не установлены",
        "cookie_ok": "Установлены",
        "no_reply_file": "<b>Ответь на .txt файл с куки!</b>",
        "invalid_ext": "<b>Файл должен иметь расширение .txt!</b>",
        "cookie_err": "<b>Ошибка сохранения куки:</b>\n<blockquote><code>{}</code></blockquote>",
        "cookie_invalid_format": "<b>Неверный формат куки!</b>\n<blockquote>Ожидается формат Netscape.</blockquote>",
        "status_template": (
            "<b>Статус Grabber</b>\n"
            "<blockquote><b>Статус:</b> {status}\n"
            "<b>Куки:</b> {cookies}\n"
            "<b>В очереди:</b> {pending}\n"
            "<b>Активно задач:</b> {active}\n"
            "<b>Завершено:</b> {completed}\n"
            "<b>Ошибки:</b> {errors}</blockquote>"
        ),
        "status_running": "Работает",
        "status_stopped": "Остановлен",
        "no_active_process": "<b>Нет активного процесса</b>",
        "analyzing": "<blockquote><b>Анализ...</b></blockquote>",
        "analysis_timeout": "Время анализа медиа истекло",
        "found_media": "<b>{title}</b>\n<blockquote><b>Длительность:</b> {duration}\nВыберите формат:</blockquote>",
        "found_media_group": "<b>{title}</b>\n<blockquote><b>Длительность:</b> {duration}</blockquote>",
        "grab_failed": "<b>Ошибка</b>\n<blockquote><code>{error}</code></blockquote>",
        "queue_pos": "<blockquote><b>Очередь: #{pos}</b></blockquote>",
        "starting": "<b>Начинаю загрузку!</b>",
        "too_large_bot": "<b>Файл слишком большой для bot API</b>\n<blockquote>{size_mb:.1f} МБ - загружаю через юзербот...</blockquote>",
        "too_large_no_premium": "<b>Файл слишком большой</b>\n<blockquote>{size_mb:.1f} МБ - нужен Telegram Premium на аккаунте юзербота.</blockquote>",
        "relay_missing": "<b>Загрузка через Premium</b>\n<blockquote>Настройте топик логов Grabber для передачи больших файлов.</blockquote>",
        "too_large_over_limit": "<b>Файл слишком большой</b>\n<blockquote>{size_mb:.1f} МБ - лимит {limit} МиБ.</blockquote>",
        "cancelled": "<blockquote><b>Отменено</b></blockquote>",
        "already_processing": "Уже обрабатывается!",
        "hello": "<b>Привет, {user_link}!</b>\n<blockquote>Отправь ссылку на видео!</blockquote>",
        "hello_fallback": "<b>Привет!</b>\n<blockquote>Отправь ссылку на видео!</blockquote>",
        "hello_group": "<b>Бот активирован в этой группе!</b>\n<blockquote>Отправляйте ссылки на видео.</blockquote>",
        "hello_topic": "<b>Бот активирован в этом топике!</b>\n<blockquote>Отправляйте ссылки на видео.</blockquote>",
        "hello_group_off": "<b>Бот деактивирован в этой группе.</b>",
        "hello_topic_off": "<b>Бот деактивирован в этом топике.</b>",
        "file_caption": (
            "<blockquote><b>{title}</b></blockquote>\n"
            "<pre><code class=\"language-grabber\">{size_mb:.1f} MB | {width}x{height} | {elapsed}</code></pre>"
        ),
        "calc_label": "вычисление",
        "audio_caption": (
            "<blockquote><b>{title}</b></blockquote>\n"
            "<pre><code class=\"language-grabber\">{size_mb:.1f} MB</code></pre>"
        ),
        "progress_title": "<b>{title}</b>",
        "dl_waiting": "Загрузка: ожидание...",
        "dl_progress": "Загрузка: {pct:.1f}% ({size:.1f}/{total:.1f} МБ)",
        "dl_done": "Загружено {size:.1f} МБ",
        "merge_waiting": "Слияние: ожидание...",
        "merge_done": "Слияние: готово {size:.1f} MB",
        "merge_active": "Слияние: FFmpeg работает...",
        "convert_waiting": "Конвертация: ожидание...",
        "convert_done": "Конвертация: готово {size:.1f} MB",
        "convert_active": "Конвертация: FFmpeg...",
        "upload_waiting": "Telegram: ожидание...",
        "upload_progress": "Telegram: {pct:.1f}% ({cur:.1f}/{total:.1f} MB)",
        "upload_success": "Telegram: готово {elapsed:.1f}с",
        "stage_init": "Инициализация...",
        "stage_video": "Загрузка видео...",
        "stage_audio": "Загрузка аудио...",
        "stage_ffmpeg": "Обработка FFmpeg...",
        "stage_probe": "Анализ файла...",
        "stage_upload": "Загрузка в Telegram...",
        "stage_done_success": "Успешно загружено!",
        "time_stage": "Время: {elapsed:.1f}с | {stage_text}",
        "audio_menu": "<blockquote><b>Выберите вариант:</b></blockquote>",
        "editor_mode": "<b>Режим редактора</b>\n<blockquote>Отправьте НАЗВАНИЕ ТРЕКА:</blockquote>",
        "edit_title_done": "<b>Название:</b> {}\n<blockquote>Теперь введите ИМЯ АРТИСТА:</blockquote>",
        "edit_artist_done": "<b>Артист:</b> {}\n<blockquote>Теперь отправьте ОБЛОЖКУ (PNG/JPEG как ФАЙЛ!):</blockquote>",
        "only_image": "<b>Только PNG или JPEG как ФАЙЛ!</b>",
        "downloading_image": "<b>Загрузка изображения...</b>",
        "text_needed_image": "<b>Нужен PNG/JPEG файл, не текст!</b>",
        "confirm_menu": (
            "<b>Проверьте данные:</b>\n"
            "<blockquote><b>Трек:</b> {title}\n"
            "<b>Артист:</b> {artist}\n"
            "<b>Обложка:</b> {thumb}</blockquote>"
        ),
        "thumb_yes": "Да",
        "thumb_no": "Нет",
        "op_cancelled": "<blockquote><b>Операция отменена.</b></blockquote>",
        "not_your_editor": "<b>Это не ваш редактор!</b>",
        "session_expired": "Сессия истекла",
        "quality_menu": "<blockquote><b>Выберите качество:</b></blockquote>",
        "react_ok": "\U0001F44C",
        "react_fail": "\U0001F971",
        "usage": (
            "<b>Grabber - Универсальный загрузчик медиа</b>\n"
            "<code>{prefix}grab token [токен]</code> - Установить токен бота\n"
            "<code>{prefix}grab reboot</code> - Очистить кеш и перезапустить\n"
            "<code>{prefix}grab clear</code> - Сброс к заводским\n"
            "<code>{prefix}grab cookies add</code> - Добавить куки (реплай на .txt)\n"
            "<code>{prefix}grab cookies remove</code> - Удалить куки\n"
            "<code>{prefix}grab status</code> - Статус\n"
        ),
        "log_processing": "<b>Обработка:</b> {title}\n<blockquote>От: {user}\nURL: <code>{url}</code></blockquote>",
        "log_done": "<b>Готово:</b> {title} | {size_mb:.1f} MB",
        "log_error": "<b>Ошибка:</b> {title}\n<blockquote><code>{error}</code></blockquote>",
        "log_large": "<b>Большой файл ({size_mb:.1f} МБ)</b>\n<blockquote>Загружаю через юзербот...</blockquote>",
        "main_menu": (
            "<b>Grabber</b>\n"
            "<blockquote><b>Статус:</b> {status}\n"
            "<b>Токен:</b> {token}\n"
            "<b>Куки:</b> {cookies}\n"
            "<b>Очередь:</b> {pending} | <b>Активно:</b> {active}\n"
            "<b>Готово:</b> {completed} | <b>Ошибки:</b> {errors}</blockquote>"
        ),
        "token_menu": "<b>Токен</b>\n<blockquote>Введи токен бота:</blockquote>",
        "cookies_menu": "<b>Куки</b>\n<blockquote><b>Файл:</b> {file_status}\n<b>Активны:</b> {enabled}</blockquote>",
        "clear_confirm": "<b>Сброс к заводским?</b>\n<blockquote>Все данные будут удалены.</blockquote>",
        "btn_status": "Обновить",
        "btn_settings": "Настройки",
        "settings_menu": (
            "<b>Настройки</b>\n"
            "<blockquote><b>Воркеры:</b> {workers}\n"
            "<b>Макс. файл:</b> {max_file} МБ\n"
            "<b>Интервал обновления:</b> {delay}с\n"
            "<b>Автозапуск:</b> {autostart}</blockquote>"
        ),
        "btn_workers": "Потоки: {val}",
        "btn_max_file": "{val} МБ",
        "btn_delay": "Пауза: {val}с",
        "btn_autostart": "Авто: {val}",
        "input_workers": "Введи количество воркеров (1-10):",
        "input_max_file": "Макс. размер файла в МБ",
        "input_delay": "Введи интервал обновления в секундах (1-30):",
        "setting_saved": "Сохранено! Применится после завершения текущей задачи.",
        "setting_saved_instant": "Сохранено!",
        "setting_invalid": "Недопустимое значение!",
        "btn_token": "Токен",
        "btn_cookies": "Куки",
        "btn_reboot": "Перезагрузка",
        "btn_clear": "Сброс",
        "btn_close": "Закрыть",
        "btn_start": "Старт",
        "btn_stop": "Стоп",
        "btn_set_token": "Установить токен",
        "btn_remove_cookies": "Удалить куки",
        "btn_toggle_cookies": "Куки: {val}",
        "btn_confirm_reboot": "Подтвердить",
        "btn_confirm_clear": "Подтвердить сброс",
        "input_token": "Вставьте токен бота:",
        "installing": "Установка...",
        "cookie_cleared_short": "Куки удалены!",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "BOT_TOKEN",
                "",
                "Bot token for Grabber",
                validator=loader.validators.Hidden(),
            ),
            loader.ConfigValue(
                "ACTIVE_GROUPS",
                [],
                "Groups where bot is active (managed automatically)",
                validator=loader.validators.Series(loader.validators.Integer()),
            ),
            loader.ConfigValue(
                "ACTIVE_TOPICS",
                {},
                "Topics where bot is active (managed automatically)",
            ),
        )

        self._settings_defaults = {
            "AUTORUNNER": False,
            "MAX_FILE_MB": 4000,
            "MAX_WORKERS": 1,
            "ACTION_DELAY": 3,
            "COOKIES_ENABLED": True,
        }

        self._bot = None
        self._running = False
        self._download_queue = asyncio.Queue()
        self._queue_items = SafeList()
        self._processed_buttons = SafeSet()
        self._worker_tasks = []
        self._stats = {"completed": 0, "errors": 0}

        self._root = None
        self._cache_dir = None
        self._session_dir = None
        self._cookie_dir = None
        self._cookie_path = None

        self._manual_stop = False
        self._lock = asyncio.Lock()
        self._edit_lock = asyncio.Lock()
        self._executor = concurrent.futures.ThreadPoolExecutor(max_workers=4)
        self._active_worker_count = 0

        self._edit_state = {}
        self._active_groups = set()
        self._active_topics = {}

        self._current_downloads = {}
        self._panel_photos = {}
        self._previews = {}
        self._preview_views = {}
        self._downloads = {}
        self._fetch_tasks = {}
        self._analysis_cache = {}
        self._requesters = {}
        self._grabber_topic_id = None
        self._watchdog_task = None

    def _get_setting(self, key):
        val = self._db.get("Grabber", f"setting_{key}", None)
        if val is None:
            return self._settings_defaults[key]
        return val

    def _set_setting(self, key, value):
        self._db.set("Grabber", f"setting_{key}", value)

    async def _apply_settings_now(self):
        async with self._lock:
            await self._resize_workers()

    async def _resize_workers(self):
        if not self._running or self._active_worker_count or not self._download_queue.empty():
            return
        num_workers = max(1, self._get_setting("MAX_WORKERS"))
        current_workers = len(self._worker_tasks)
        if num_workers == current_workers:
            return
        workers = tuple(self._worker_tasks)
        for task in workers:
            task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        self._worker_tasks.clear()
        try:
            self._executor.shutdown(wait=False)
        except Exception:
            pass
        self._executor = concurrent.futures.ThreadPoolExecutor(max_workers=num_workers)
        self._worker_tasks = [asyncio.create_task(self._queue_worker()) for _ in range(num_workers)]

    async def _apply_settings_deferred_or_now(self):
        if self._active_worker_count == 0:
            await self._apply_settings_now()

    def _empty_progress(self):
        return {
            "active": False, "title": "", "start_time": 0, "is_audio_only": False,
            "dl_percent": 0.0, "dl_size": 0.0, "dl_total": 0.0, "dl_speed_bytes": 0.0, "dl_done": False,
            "ffmpeg_active": False, "ffmpeg_done": False,
            "upload_started": False, "upload_elapsed": 0.0,
            "upload_current": 0.0, "upload_total": 0.0, "upload_speed": "N/A",
            "final_size": 0.0, "stage": "init",
        }

    def _get_elapsed(self, task_id):
        start = self._current_downloads.get(task_id, {}).get("start_time", 0)
        return time.time() - start if start > 0 else 0.0

    def _build_status_message(self, task_id):
        d = self._current_downloads.get(task_id, self._empty_progress())
        stage = d.get("stage", "init")
        is_audio = d.get("is_audio_only", False)
        title = _escape_html(d.get("title", "Unknown")[:80])
        elapsed = self._get_elapsed(task_id)

        inner = []

        if d.get("dl_done"):
            dl_display = d.get("final_size") or d.get("dl_total") or d.get("dl_size", 0)
            inner.append(self.strings["dl_done"].format(size=dl_display))
        elif d.get("dl_percent", 0) > 0 or d.get("dl_size", 0) > 0:
            pct = d.get("dl_percent", 0)
            sz = d.get("dl_size", 0)
            total = d.get("dl_total", 0)
            inner.append(self.strings["dl_progress"].format(pct=pct, size=sz, total=total if total > 0 else sz))
        else:
            inner.append(self.strings["dl_waiting"])

        if not is_audio:
            if d.get("ffmpeg_done"):
                inner.append(self.strings["merge_done"].format(size=d.get("final_size", 0)))
            elif d.get("ffmpeg_active") or stage == "ffmpeg":
                inner.append(self.strings["merge_active"])
            else:
                inner.append(self.strings["merge_waiting"])
        else:
            if d.get("ffmpeg_done"):
                inner.append(self.strings["convert_done"].format(size=d.get("final_size", 0)))
            elif d.get("ffmpeg_active") or stage == "ffmpeg":
                inner.append(self.strings["convert_active"])
            else:
                inner.append(self.strings["convert_waiting"])

        if stage == "done":
            inner.append(self.strings["upload_success"].format(elapsed=d.get("upload_elapsed", 0)))
        elif stage == "upload" or d.get("upload_started"):
            cur = d.get("upload_current", 0.0)
            total = d.get("upload_total", 0.0)
            pct = (cur / total * 100) if total > 0 else 0.0
            inner.append(self.strings["upload_progress"].format(
                pct=pct, cur=cur, total=total if total > 0 else cur))
        else:
            inner.append(self.strings["upload_waiting"])

        if stage in ("ffmpeg", "probe"):
            speed_str = "N/A"
        elif stage == "upload" or d.get("upload_started"):
            speed_str = d.get("upload_speed", "N/A")
        else:
            speed_str = _fmt_speed(d.get("dl_speed_bytes", 0))

        inner.append(self.strings["time_stage"].format(elapsed=elapsed, stage_text=f"Speed: {speed_str}"))

        title_block = f"<b>{title}</b>"
        details = f"<blockquote>{chr(10).join(inner)}</blockquote>"
        return f"{title_block}\n{details}"
    def _make_progress_hook(self, task_id):
        def _hook(d):
            dl = self._current_downloads.get(task_id)
            if not dl:
                return
            status = d.get("status")
            base = dl.get("_dl_base_mb", 0.0)
            if status == "downloading":
                total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
                downloaded = d.get("downloaded_bytes", 0)
                speed = d.get("speed") or 0
                cur_total_mb = total / 1024 / 1024 if total > 0 else 0
                dl["dl_size"] = base + downloaded / 1024 / 1024
                dl["dl_total"] = base + cur_total_mb if cur_total_mb else dl["dl_size"]
                dl["dl_percent"] = (dl["dl_size"] / dl["dl_total"] * 100) if dl["dl_total"] > 0 else 0
                dl["dl_speed_bytes"] = speed
                dl["stage"] = "dl"
                dl["active"] = True
            elif status == "finished":
                total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
                size_mb = total / 1024 / 1024
                new_base = base + size_mb if size_mb > 0 else base
                dl["_dl_base_mb"] = new_base
                dl["dl_size"] = new_base
                dl["dl_total"] = new_base
                dl["dl_percent"] = 100.0
        return _hook

    def _make_pp_hook(self, task_id):
        def _hook(d):
            dl = self._current_downloads.get(task_id)
            if not dl:
                return
            if d.get("status") == "started":
                dl["dl_done"] = True
                dl["ffmpeg_active"] = True
                dl["stage"] = "ffmpeg"
            elif d.get("status") == "finished":
                dl["ffmpeg_done"] = True
                dl["ffmpeg_active"] = False
        return _hook

    def _extract_url(self, text):
        if not text:
            return None
        m = _URL_PATTERN.search(text)
        return m.group(0) if m else None

    def _extract_bot_token(self, text):
        if not text:
            return None
        m = _BOT_TOKEN_RE.search(text)
        return m.group(0) if m else None

    def _get_topic_id(self, event):
        reply_to = getattr(event, "reply_to", None)
        if reply_to:
            return getattr(reply_to, "reply_to_top_id", None) or getattr(reply_to, "reply_to_msg_id", None)
        return None

    def _ensure_root(self):
        if self._root:
            os.makedirs(self._root, exist_ok=True)

    def _ensure_cache(self):
        if self._cache_dir:
            os.makedirs(self._cache_dir, exist_ok=True)

    def _ensure_session(self):
        if self._session_dir:
            os.makedirs(self._session_dir, exist_ok=True)

    def _ensure_cookies(self):
        if self._cookie_dir:
            os.makedirs(self._cookie_dir, exist_ok=True)

    def _is_forum(self, chat):
        return getattr(chat, "forum", False)

    def _make_workdir(self):
        self._ensure_cache()
        return _tmp_job(self._cache_dir, "job")

    def _clean_workdir(self, path):
        if path and os.path.exists(path):
            try:
                shutil.rmtree(path)
            except Exception:
                pass

    def _clean_cache(self):
        if self._cache_dir and os.path.exists(self._cache_dir):
            try:
                shutil.rmtree(self._cache_dir)
            except Exception:
                pass

        if self._cache_dir:
            _warn_deleted(os.path.dirname(self._cache_dir))

    def _clean_session(self):
        if self._session_dir and os.path.exists(self._session_dir):
            try:
                shutil.rmtree(self._session_dir)
            except Exception:
                pass

    def _clean_cookies(self):
        if self._cookie_dir and os.path.exists(self._cookie_dir):
            try:
                shutil.rmtree(self._cookie_dir)
            except Exception:
                pass
        self._db.set("Grabber", "cookies_content", None)

    def _clean_all(self):
        self._clean_cache()
        self._clean_session()
        self._clean_cookies()
        self.config["BOT_TOKEN"] = ""
        self._set_setting("AUTORUNNER", False)
        self.config["ACTIVE_GROUPS"] = []
        self.config["ACTIVE_TOPICS"] = {}
        self._active_groups.clear()
        self._active_topics.clear()

    def _save_active_groups(self):
        self.config["ACTIVE_GROUPS"] = list(self._active_groups)

    def _save_active_topics(self):
        self.config["ACTIVE_TOPICS"] = {str(k): list(v) for k, v in self._active_topics.items()}

    def _load_active_groups(self):
        saved = self.config.get("ACTIVE_GROUPS") or []
        self._active_groups = set(saved)

    def _load_active_topics(self):
        saved = self.config.get("ACTIVE_TOPICS") or {}
        if isinstance(saved, dict):
            self._active_topics = {int(k): set(v) for k, v in saved.items()}
        else:
            self._active_topics = {}

    def _validate_cookies(self, content):
        if not content:
            return False
        lower = content.lower()
        return "# netscape" in lower or "youtube.com" in lower or "TRUE" in content

    def _format_duration(self, seconds):
        if not seconds:
            return "N/A"
        return _fmt_dur(seconds)

    async def _get_grabber_topic_id(self, fresh=False):
        try:
            if not fresh:
                tid = await utils.get_topic_id(self._db, "Grabber")
                if tid:
                    return tid
            asset_channel = self._db.get("feroku.forums", "channel_id", None) or self._db.get("heroku.forums", "channel_id", None)
            if not asset_channel:
                return None
            topic = await utils.asset_forum_topic(
                self._client, self._db, asset_channel,
                "Grabber", description="Grabber downloads log.",
                icon_emoji_id=GRABBER_TOPIC_ICON,
            )
            await _apply_topic_icon(self._client, asset_channel, topic, GRABBER_TOPIC_ICON)
            return topic.id if topic else None
        except Exception as e:
            logger.error(f"[GRABBER] topic init failed: {e}")
            return None

    async def _refresh_grabber_topic(self):
        self._grabber_topic_id = await self._get_grabber_topic_id(fresh=True)

    async def _log_to_topic(self, text):
        if not self._grabber_topic_id:
            return
        asset_channel = self._db.get("feroku.forums", "channel_id", None) or self._db.get("heroku.forums", "channel_id", None)
        if not asset_channel:
            return
        try:
            await _retry_topic_send(
                lambda: _send_rich_topic(self.inline.bot.client, int(f"-100{asset_channel}"), self._grabber_topic_id, text),
                self._refresh_grabber_topic,
            )
        except Exception:
            pass

    async def client_ready(self, client, db):
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)
        self._client = client
        self._db = db

        self._root = self._tmp
        self._cache_dir = os.path.join(self._root, "cache")
        self._session_dir = os.path.join(self._root, "session")
        self._cookie_dir = os.path.join(self._root, "cookies")
        self._session_file = _tmp_file(self._session_dir, "grabber_bot.session")
        self._cookie_path = _tmp_file(self._cookie_dir, "cookies.txt")

        self._clean_cache()
        os.makedirs(self._cache_dir, exist_ok=True)
        os.makedirs(self._session_dir, exist_ok=True)
        os.makedirs(self._cookie_dir, exist_ok=True)

        self._load_active_groups()
        self._load_active_topics()

        saved_cookies = self._db.get("Grabber", "cookies_content")
        if saved_cookies:
            try:
                self._ensure_cookies()
                with open(self._cookie_path, "w", encoding="utf-8") as f:
                    f.write(saved_cookies)
            except Exception:
                pass


        loop = asyncio.get_event_loop()
        await loop.run_in_executor(self._executor, _install_deps)
        await loop.run_in_executor(self._executor, _patch_vk_extractor)
        autostart_ok = True
        if self._get_setting("AUTORUNNER") and self.config["BOT_TOKEN"]:
            autostart_ok = await self._autostart()
        if self._watchdog_task is None or self._watchdog_task.done():
            self._watchdog_task = asyncio.ensure_future(self._bot_watchdog())
        self._grabber_topic_id = await self._get_grabber_topic_id()

        if self._grabber_topic_id:
            asset_channel = self._db.get("feroku.forums", "channel_id", None) or self._db.get("heroku.forums", "channel_id", None)
            if asset_channel:
                chat_id = int(f"-100{asset_channel}")
                if not autostart_ok:
                    try:
                        await _send_rich_topic(self.inline.bot.client, chat_id, self._grabber_topic_id, self.strings["autostart_failed"])
                    except Exception:
                        pass
                greeting_key = f"grabber_greeted_{asset_channel}_{self._grabber_topic_id}"
                already_greeted = self.get(greeting_key, False)
                autorunner = self._get_setting("AUTORUNNER")
                cookies = self._get_setting("COOKIES_ENABLED") and os.path.exists(self._cookie_path)
                values = {
                    "version": ".".join(map(str, __version__)),
                    "workers": self._get_setting("MAX_WORKERS"),
                    "max_file": self._get_setting("MAX_FILE_MB"),
                    "delay": self._get_setting("ACTION_DELAY"),
                    "autorunner": self.strings["enabled" if autorunner else "disabled"],
                    "cookies": self.strings["enabled" if cookies else "disabled"],
                    "targets": len(self._active_groups) + sum(len(topics) for topics in self._active_topics.values()),
                    "prefix": self.get_prefix(),
                }
                if already_greeted:
                    await self._send_lifecycle(chat_id, self.strings["reloaded"].format(**values))
                else:
                    if await self._send_lifecycle(
                        chat_id,
                        self.strings["greeting"].format(**values),
                    ):
                        self.set(greeting_key, True)


    async def _send_lifecycle(self, chat_id, text):
        try:
            await _retry_topic_send(
                lambda: _send_rich_topic(self.inline.bot.client, chat_id, self._grabber_topic_id, text, with_video=True),
                self._refresh_grabber_topic,
            )
        except Exception as exc:
            logger.warning("Topic notification failed: %s", type(exc).__name__)
        else:
            return True

    async def _check_deps(self):
        deps = {"yt-dlp": "yt_dlp",
                "Pillow": "PIL", "aiohttp": "aiohttp", "mutagen": "mutagen"}
        lines = []
        for pkg, imp in deps.items():
            try:
                __import__(imp)
                lines.append(f"{pkg}: OK")
            except ImportError:
                lines.append(f"{pkg}: FAIL")
        for name in ["ffmpeg", "ffprobe"]:
            try:
                proc = await asyncio.create_subprocess_shell(
                    f"{name} -version",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                await proc.communicate()
                lines.append(f"{name}: {'OK' if proc.returncode == 0 else 'FAIL'}")
            except Exception:
                lines.append(f"{name}: FAIL")
        return "\n".join(lines)

    async def _install_and_check(self):
        loop = asyncio.get_event_loop()
        dep_lines = await loop.run_in_executor(self._executor, _install_deps, True)
        for name in ["ffmpeg", "ffprobe"]:
            try:
                proc = await asyncio.create_subprocess_shell(
                    f"{name} -version", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
                await proc.communicate()
                dep_lines.append(f"{name}: {'OK' if proc.returncode == 0 else 'FAIL'}")
            except Exception:
                dep_lines.append(f"{name}: FAIL")
        dep_lines.reverse()
        return "\n".join(dep_lines)


    async def _create_backup(self):
        data = {
            "version": 4,
            "created": time.strftime("%Y-%m-%d %H:%M:%S"),
            "bot": {"BOT_TOKEN": self.config["BOT_TOKEN"]},
            "settings": {
                "AUTORUNNER": self._get_setting("AUTORUNNER"),
                "MAX_FILE_MB": self._get_setting("MAX_FILE_MB"),
                "MAX_WORKERS": self._get_setting("MAX_WORKERS"),
                "ACTION_DELAY": self._get_setting("ACTION_DELAY"),
            },
            "groups": {
                "active_groups": list(self._active_groups),
                "active_topics": {str(k): list(v) for k, v in self._active_topics.items()},
            },
        }
        backup_path = _tmp_file(self._cache_dir, "Grabber_backup.json")
        self._ensure_cache()
        with open(backup_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        return backup_path

    async def _restore_from_backup(self, raw_content):
        try:
            data = json.loads(raw_content)
            bot_data = data.get("bot", {})
            settings = data.get("settings", {})
            groups = data.get("groups", {})
            if bot_data.get("BOT_TOKEN"):
                self.config["BOT_TOKEN"] = bot_data["BOT_TOKEN"]
            for k, t in [("AUTORUNNER", bool), ("MAX_FILE_MB", int),
                          ("MAX_WORKERS", int), ("ACTION_DELAY", int)]:
                if k in settings:
                    self._set_setting(k, t(settings[k]))
            if "active_groups" in groups:
                self._active_groups = set(groups["active_groups"])
                self._save_active_groups()
            if "active_topics" in groups:
                self._active_topics = {int(k): set(v) for k, v in groups["active_topics"].items()}
                self._save_active_topics()
            return True
        except Exception as e:
            return False, str(e)

    def _fmt_main_menu(self):
        st = self.strings["status_running"] if self._running else self.strings["status_stopped"]
        cookies_st = (
            self.strings["cookie_ok"]
            if self._cookie_path and os.path.exists(self._cookie_path)
            else self.strings["cookie_empty"]
        )
        has_token = bool(self.config["BOT_TOKEN"])
        return self.strings["main_menu"].format(
            status=st,
            token="+" if has_token else "-",
            cookies=cookies_st,
            pending=len(self._queue_items),
            active=len(self._current_downloads),
            completed=self._stats["completed"],
            errors=self._stats["errors"],
        )

    def _get_main_markup(self):
        if self._running:
            start_stop = {"text": self.strings["btn_stop"], "callback": self._cb_stop, "style": "danger"}
        else:
            start_stop = {"text": self.strings["btn_start"], "callback": self._cb_start, "style": "success"}
        return [
            [
                {"text": self.strings["btn_status"], "callback": self._cb_status, "style": "primary"},
                {"text": self.strings["btn_token"], "callback": self._cb_token_menu, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_cookies"], "callback": self._cb_cookies_menu, "style": "primary"},
                {"text": self.strings["btn_settings"], "callback": self._cb_settings_menu, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_reboot"], "callback": self._cb_reboot, "style": "primary"},
                start_stop,
            ],
            [
                {"text": self.strings["btn_clear"], "callback": self._cb_clear_confirm, "style": "danger"},
                {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
            ],
        ]

    @staticmethod
    def _rich_menu(text):
        markup = _rich_html(text)
        return tl.InputRichMessageHTML(markup, noautolink=True)

    async def _edit_panel(self, call, text, **kwargs):
        return await self._edit_rich(call, text, **kwargs)

    @loader.command(ru_doc="Управление Grabber", en_doc="Grabber management")
    async def grab(self, message):
        """Grabber management"""
        reply = await message.get_reply_message()
        token = None
        if reply:
            try:
                reply_text = reply.text
            except Exception:
                reply_text = None
            if reply_text:
                token = self._extract_bot_token(reply_text)
        if token:
            await self._do_set_token_msg(message, token)
            return
        text = self._fmt_main_menu()
        await self._form_rich(
            text=text,
            message=message,
            reply_markup=self._get_main_markup(),
            silent=True,
        )

    @loader.command(ru_doc="Добавить куки (реплай на .txt)", en_doc="Add cookies (reply to .txt file)")
    async def cookie(self, message):
        """Add cookies (reply to .txt file)"""
        reply = await message.get_reply_message()
        if not reply or not reply.media:
            await _answer_ui(message, self.strings["no_reply_file"])
            return
        fname = getattr(reply.file, "name", "") or ""
        if not fname.endswith(".txt"):
            await _answer_ui(message, self.strings["invalid_ext"])
            return
        try:
            self._ensure_root()
            temp_path = _tmp_file(self._root, "temp_cookies.txt")
            dl = await reply.download_media(file=temp_path)
            with open(dl, "r", encoding="utf-8") as f:
                cookie_content = f.read()
            if not self._validate_cookies(cookie_content):
                os.remove(dl)
                await _answer_ui(message, self.strings["cookie_invalid_format"])
                return
            self._db.set("Grabber", "cookies_content", cookie_content)
            os.makedirs(self._cookie_dir, exist_ok=True)
            with open(self._cookie_path, "w", encoding="utf-8") as f:
                f.write(cookie_content)
            os.remove(dl)
            await _answer_ui(message, self.strings["cookie_saved"])
            await self._create_backup()
        except Exception as e:
            await _answer_ui(message, self.strings["cookie_err"].format(escape_attribute(str(e))))

    async def _do_set_token_msg(self, message, token: str):
        msg = await _answer_ui(message, self.strings["installing"])
        if isinstance(msg, list):
            msg = msg[0]
        dep_log = await self._install_and_check()
        self.config["BOT_TOKEN"] = token
        prefix = self.get_prefix()
        try:
            await self._launch(token)
            bot_me = await self._bot.get_me()
            connect_line = f"bot: @{bot_me.username} ({bot_me.id}): OK"
            self._set_setting("AUTORUNNER", True)
            await self._create_backup()
            full_log = connect_line + "\n" + dep_log
            await self._safe_edit(msg, self.strings["token_started"].format(
                log=_escape_html(full_log[-3700:])))
        except Exception as e:
            await self._safe_edit(msg, self.strings["start_failed"].format(
                error=escape_attribute(str(e)[:200]), prefix=prefix))

    async def _cb_status(self, call):
        await self._edit_panel(
            call,
            text=self._fmt_main_menu(),
            reply_markup=self._get_main_markup(),
        )

    async def _cb_token_menu(self, call):
        await self._edit_panel(
            call,
            text=self.strings["token_menu"],
            reply_markup=[
                [
                    {"text": self.strings["btn_set_token"], "input": self.strings["input_token"], "handler": self._cb_set_token, "style": "success"},
                    {"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "danger"},
                ],
            ],
        )

    async def _cb_set_token(self, call, token_input: str):
        token = self._extract_bot_token(token_input.strip())
        if not token:
            await call.answer(self.strings["need_token"], show_alert=True)
            return
        await self._edit_panel(call, text=self.strings["installing"])
        dep_log = await self._install_and_check()
        self.config["BOT_TOKEN"] = token
        prefix = self.get_prefix()
        try:
            await self._launch(token)
            bot_me = await self._bot.get_me()
            connect_line = f"bot: @{bot_me.username} ({bot_me.id}): OK"
            self._set_setting("AUTORUNNER", True)
            await self._create_backup()
            full_log = connect_line + "\n" + dep_log
            await self._edit_panel(
                call,
                text=self.strings["token_started"].format(log=_escape_html(full_log[-3700:])),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "primary"}]],
            )
        except Exception as e:
            await self._edit_panel(
                call,
                text=self.strings["start_failed"].format(error=escape_attribute(str(e)[:200]), prefix=prefix),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "danger"}]],
            )

    async def _cb_cookies_menu(self, call):
        has_cookies = bool(self._cookie_path and os.path.exists(self._cookie_path))
        enabled = self._get_setting("COOKIES_ENABLED") if has_cookies else False
        file_status = self.strings["cookie_ok"] if has_cookies else self.strings["cookie_empty"]
        enabled_str = "On" if enabled else "Off"
        markup = []
        if has_cookies:
            markup.append([
                {"text": self.strings["btn_toggle_cookies"].format(val=enabled_str),
                 "callback": self._cb_toggle_cookies, "style": "success" if enabled else "danger"},
            ])
            markup.append([
                {"text": self.strings["btn_remove_cookies"], "callback": self._cb_remove_cookies, "style": "danger"},
            ])
        markup.append([
            {"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "danger"},
        ])
        await self._edit_panel(
            call,
            text=self.strings["cookies_menu"].format(
                file_status=file_status,
                enabled="On" if enabled else "Off",
            ),
            reply_markup=markup,
        )

    async def _cb_toggle_cookies(self, call):
        current = self._get_setting("COOKIES_ENABLED")
        self._set_setting("COOKIES_ENABLED", not current)
        await self._cb_cookies_menu(call)

    async def _cb_remove_cookies(self, call):
        self._clean_cookies()
        self._set_setting("COOKIES_ENABLED", False)
        os.makedirs(self._cookie_dir, exist_ok=True)
        await call.answer(self.strings["cookie_cleared_short"], show_alert=True)
        await self._cb_cookies_menu(call)

    def _fmt_settings_menu(self):
        return self.strings["settings_menu"].format(
            workers=self._get_setting("MAX_WORKERS"),
            max_file=self._get_setting("MAX_FILE_MB"),
            delay=self._get_setting("ACTION_DELAY"),
            autostart="On" if self._get_setting("AUTORUNNER") else "Off",
        )

    def _get_settings_markup(self):
        autostart_val = "On" if self._get_setting("AUTORUNNER") else "Off"
        return [
            [
                {"text": self.strings["btn_workers"].format(val=self._get_setting("MAX_WORKERS")),
                 "input": self.strings["input_workers"], "handler": self._cb_set_workers, "style": "primary"},
                {"text": self.strings["btn_max_file"].format(val=self._get_setting("MAX_FILE_MB")),
                 "input": self.strings["input_max_file"], "handler": self._cb_set_max_file, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_delay"].format(val=self._get_setting("ACTION_DELAY")),
                 "input": self.strings["input_delay"], "handler": self._cb_set_delay, "style": "primary"},
                {"text": self.strings["btn_autostart"].format(val=autostart_val),
                 "callback": self._cb_toggle_autostart, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "danger"},
            ],
        ]

    async def _cb_settings_menu(self, call):
        await self._edit_panel(
            call,
            text=self._fmt_settings_menu(),
            reply_markup=self._get_settings_markup(),
        )

    async def _cb_set_workers(self, call, value: str):
        try:
            v = int(value.strip())
            if not (1 <= v <= 10):
                raise ValueError
        except ValueError:
            await call.answer(self.strings["setting_invalid"], show_alert=True)
            return
        self._set_setting("MAX_WORKERS", v)
        is_busy = self._active_worker_count > 0
        await self._apply_settings_deferred_or_now()
        msg = self.strings["setting_saved"] if is_busy else self.strings["setting_saved_instant"]
        await call.answer(msg)
        await self._edit_panel(call, text=self._fmt_settings_menu(), reply_markup=self._get_settings_markup())

    async def _cb_set_max_file(self, call, value: str):
        try:
            v = int(value.strip())
            if not (50 <= v <= 4000):
                raise ValueError
        except ValueError:
            await call.answer(self.strings["setting_invalid"], show_alert=True)
            return
        self._set_setting("MAX_FILE_MB", v)
        await call.answer(self.strings["setting_saved_instant"])
        await self._edit_panel(call, text=self._fmt_settings_menu(), reply_markup=self._get_settings_markup())

    async def _cb_set_delay(self, call, value: str):
        try:
            v = int(value.strip())
            if not (1 <= v <= 30):
                raise ValueError
        except ValueError:
            await call.answer(self.strings["setting_invalid"], show_alert=True)
            return
        self._set_setting("ACTION_DELAY", v)
        await call.answer(self.strings["setting_saved_instant"])
        await self._edit_panel(call, text=self._fmt_settings_menu(), reply_markup=self._get_settings_markup())

    async def _cb_toggle_autostart(self, call):
        current = self._get_setting("AUTORUNNER")
        self._set_setting("AUTORUNNER", not current)
        await call.answer(self.strings["setting_saved_instant"])
        await self._edit_panel(call, text=self._fmt_settings_menu(), reply_markup=self._get_settings_markup())

    async def _cb_reboot(self, call):
        await self._edit_panel(
            call,
            text=self.strings["reboot_start"],
            reply_markup=[
                [
                    {"text": self.strings["btn_confirm_reboot"], "callback": self._cb_do_reboot, "style": "danger"},
                    {"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "primary"},
                ],
            ],
        )

    async def _cb_do_reboot(self, call):
        await self._edit_panel(call, text=self.strings["reboot_start"])
        await self._shutdown()
        self._clean_cache()
        self._clean_session()
        os.makedirs(self._cache_dir, exist_ok=True)
        os.makedirs(self._session_dir, exist_ok=True)
        self._stats = {"completed": 0, "errors": 0}
        self._queue_items.clear()
        self._processed_buttons.clear()
        self._edit_state.clear()
        self._download_queue = asyncio.Queue()
        self._current_downloads.clear()
        self._panel_photos.clear()
        await self._install_and_check()
        tkn = self.config["BOT_TOKEN"]
        prefix = self.get_prefix()
        if tkn:
            try:
                await self._launch(tkn)
                self._set_setting("AUTORUNNER", True)
                await self._edit_panel(
                    call,
                    text=self.strings["reboot_done"],
                    reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "success"}]],
                )
            except Exception as e:
                await self._edit_panel(
                    call,
                    text=self.strings["start_failed"].format(error=escape_attribute(str(e)[:200]), prefix=prefix),
                    reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "danger"}]],
                )
        else:
            await self._edit_panel(
                call,
                text=self.strings["reboot_no_token"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "danger"}]],
            )

    async def _cb_clear_confirm(self, call):
        await self._edit_panel(
            call,
            text=self.strings["clear_confirm"],
            reply_markup=[
                [
                    {"text": self.strings["btn_confirm_clear"], "callback": self._cb_do_clear, "style": "danger"},
                    {"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "primary"},
                ],
            ],
        )

    async def _cb_do_clear(self, call):
        await self._shutdown()
        self._clean_all()
        os.makedirs(self._cache_dir, exist_ok=True)
        os.makedirs(self._session_dir, exist_ok=True)
        os.makedirs(self._cookie_dir, exist_ok=True)
        self._stats = {"completed": 0, "errors": 0}
        self._queue_items.clear()
        self._processed_buttons.clear()
        self._edit_state.clear()
        self._download_queue = asyncio.Queue()
        self._current_downloads.clear()
        self._panel_photos.clear()
        await self._edit_panel(
            call,
            text=self.strings["clear_done"],
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "success"}]],
        )

    async def _cb_start(self, call):
        tkn = self.config["BOT_TOKEN"]
        if not tkn:
            await call.answer(self.strings["need_token"], show_alert=True)
            return
        await self._edit_panel(call, text=self.strings["installing"])
        prefix = self.get_prefix()
        try:
            await self._launch(tkn)
            self._set_setting("AUTORUNNER", True)
        except Exception as e:
            await self._edit_panel(
                call,
                text=self.strings["start_failed"].format(error=escape_attribute(str(e)[:200]), prefix=prefix),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_back_main, "style": "danger"}]],
            )
            return
        await self._edit_panel(call, text=self._fmt_main_menu(), reply_markup=self._get_main_markup())

    async def _cb_stop(self, call):
        await self._shutdown()
        await self._edit_panel(call, text=self._fmt_main_menu(), reply_markup=self._get_main_markup())

    async def _cb_back_main(self, call):
        await self._edit_panel(
            call,
            text=self._fmt_main_menu(),
            reply_markup=self._get_main_markup(),
        )

    async def _cb_close(self, call):
        await call.delete()

    async def _autostart(self) -> bool:
        for attempt in range(2):
            try:
                await self._launch(self.config["BOT_TOKEN"])
                return True
            except Exception as e:
                logger.error(f"[GRABBER] Autorunner attempt {attempt + 1} failed: {e}")
                await asyncio.sleep(3)
        return False

    async def _bot_watchdog(self):
        try:
            while True:
                await asyncio.sleep(WATCHDOG_INTERVAL)
                if not self._get_setting("AUTORUNNER") or not self.config["BOT_TOKEN"]:
                    continue
                try:
                    async with self._lock:
                        if not self._manual_stop:
                            await self._check_connection()
                except Exception as exc:
                    logger.warning("[GRABBER] Connection check failed: %s", type(exc).__name__)
        except asyncio.CancelledError:
            pass

    async def _check_connection(self):
        if self._running and self._bot is not None:
            if not self._bot.is_connected():
                await asyncio.wait_for(self._bot.connect(), timeout=30)
            if await asyncio.wait_for(self._bot.get_me(), timeout=15):
                return
        await self._start_locked(self.config["BOT_TOKEN"])

    async def _launch(self, tkn):
        async with self._lock:
            self._manual_stop = False
            await self._start_locked(tkn)

    async def _start_locked(self, tkn):
        await self._shutdown_locked()
        try:
            await self._start_bot(tkn)
        except BaseException:
            await self._shutdown_locked()
            raise

    async def _start_bot(self, tkn):
        os.makedirs(self._session_dir, exist_ok=True)
        num_workers = max(1, self._get_setting("MAX_WORKERS"))
        try:
            self._executor.shutdown(wait=False)
        except Exception:
            pass
        self._executor = concurrent.futures.ThreadPoolExecutor(max_workers=num_workers)
        self._ensure_session()
        sess_file = self._session_file
        for ext in ["", "-journal", "-wal", "-shm"]:
            path = sess_file + ext
            if os.path.exists(path):
                try:
                    os.remove(path)
                except Exception:
                    pass
        self._bot = TelegramClient(
            sess_file,
            api_id=self._client.api_id,
            api_hash=self._client.api_hash,
            connection_retries=3,
            retry_delay=1,
            request_retries=3,
        )
        await self._bot.start(bot_token=tkn)

        asset_channel = self._db.get("feroku.forums", "channel_id", None) or self._db.get("heroku.forums", "channel_id", None)
        if asset_channel:
            try:
                me = await self._client.get_me()
                if getattr(me, "premium", False):
                    from telethon.tl.functions.channels import InviteToChannelRequest, EditAdminRequest
                    from telethon.tl.types import ChatAdminRights
                    from telethon.errors import UserAlreadyParticipantError
                    log_chat = await self._client.get_entity(int(f"-100{asset_channel}"))
                    bot_me = await self._bot.get_me()
                    bot_username = f"@{bot_me.username}"
                    try:
                        await self._client(InviteToChannelRequest(log_chat, [bot_username]))
                    except UserAlreadyParticipantError:
                        pass
                    except Exception:
                        pass
                    try:
                        await self._client(EditAdminRequest(
                            log_chat, bot_username,
                            ChatAdminRights(post_messages=True, edit_messages=True, delete_messages=True),
                            rank="Grabber",
                        ))
                    except Exception:
                        pass
            except Exception as e:
                logger.debug(f"[GRABBER] Bot invite to log group failed: {e}")

        self._bot.add_event_handler(self._h_start, events.NewMessage(pattern="/start"))
        self._bot.add_event_handler(self._h_msg, events.NewMessage())
        self._bot.add_event_handler(self._h_btn, events.CallbackQuery())
        num_workers = max(1, self._get_setting("MAX_WORKERS"))
        bot_me = await self._bot.get_me()
        self._running = True
        self._worker_tasks = [asyncio.create_task(self._queue_worker()) for _ in range(num_workers)]
        logger.info(f"[GRABBER] Started as @{bot_me.username}, workers={num_workers}")

    async def _shutdown(self):
        async with self._lock:
            self._manual_stop = True
            await self._shutdown_locked()

    async def _shutdown_locked(self):
        self._running = False
        self._analysis_cache.clear()
        previews = tuple(self._previews.values())
        for task in previews:
            task.cancel()
        await asyncio.gather(*previews, return_exceptions=True)
        self._previews.clear()
        self._preview_views.clear()
        workers = tuple(self._worker_tasks)
        for task in workers:
            task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        self._worker_tasks.clear()
        if self._bot:
            try:
                self._bot.remove_event_handler(self._h_start)
                self._bot.remove_event_handler(self._h_msg)
                self._bot.remove_event_handler(self._h_btn)
            except Exception:
                pass
            try:
                await self._bot.disconnect()
            except Exception:
                pass
            self._bot = None
        while not self._download_queue.empty():
            pending = self._download_queue.get_nowait()
            self._requesters.pop(pending[0], None)
            self._clean_workdir(pending[5])
            self._download_queue.task_done()
        self._download_queue = asyncio.Queue()
        self._queue_items.clear()
        self._processed_buttons.clear()
        self._edit_state.clear()
        self._current_downloads.clear()
        self._panel_photos.clear()

    async def _queue_worker(self):
        while self._running:
            try:
                task = await self._download_queue.get()

                (task_id, chat_id, msg_id, url, mode, workdir,
                 info, meta_dict, reply_to_topic, orig_msg_id) = task
                self._queue_items.pop_first()
                title = (info.get("title") or "Unknown")[:100]

                try:
                    self._active_worker_count += 1
                    completed = await self._process_download(
                        task_id, chat_id, msg_id, url, mode,
                        workdir, info, meta_dict, reply_to_topic, orig_msg_id,
                    )
                    if completed:
                        self._stats["completed"] += 1
                except Exception as e:
                    self._stats["errors"] += 1
                    err_text = str(e)[:150]
                    try:
                        await self._edit_rich_status(
                            chat_id, msg_id,
                            self.strings["grab_failed"].format(error=_escape_html(err_text)),
                        )
                    except Exception:
                        pass
                    await self._log_to_topic(self.strings["log_error"].format(
                        title=_escape_html(title[:60]), error=_escape_html(err_text)))
                finally:
                    self._active_worker_count = max(0, self._active_worker_count - 1)
                    self._panel_photos.pop((chat_id, msg_id), None)
                    self._requesters.pop(task_id, None)
                    self._current_downloads.pop(task_id, None)
                    self._clean_workdir(workdir)
                    self._download_queue.task_done()
                    if self._active_worker_count == 0:
                        asyncio.ensure_future(self._apply_settings_now())

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[GRABBER] Worker error: {e}")
                await asyncio.sleep(1)

    async def _edit_progress(self, task_id, chat_id, msg_id):
        dl = self._current_downloads.get(task_id)
        if not dl:
            return
        text = self._build_status_message(task_id)
        try:
            await self._edit_rich_status(chat_id, msg_id, text)
        except Exception:
            pass

    async def _safe_edit(self, target, text):
        for attempt in range(3):
            try:
                await _answer_ui(target, text)
                return True
            except MessageNotModifiedError:
                return True
            except FloodWaitError as e:
                await asyncio.sleep(min(e.seconds, 5))
            except Exception:
                if attempt < 2:
                    await asyncio.sleep(0.5)
        return False

    async def _safe_delete(self, chat_id, msg_id):
        task = self._previews.get((chat_id, msg_id))
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        try:
            if self._bot:
                await self._bot.delete_messages(chat_id, msg_id)
        except Exception:
            pass
        finally:
            self._panel_photos.pop((chat_id, msg_id), None)

    async def _try_delete_orig(self, chat_id, orig_msg_id):
        if not orig_msg_id:
            return
        try:
            if self._bot:
                await self._bot.delete_messages(chat_id, orig_msg_id)
        except Exception:
            pass

    async def _set_reaction(self, event, emoticon):
        try:
            peer = await event.get_input_chat()
            await self._bot(SendReactionRequest(
                peer=peer, msg_id=event.id,
                reaction=[ReactionEmoji(emoticon=emoticon)],
            ))
        except Exception:
            pass

    def _panel_topic(self, ev):
        if getattr(getattr(ev, "reply_to", None), "forum_topic", False):
            return self._get_topic_id(ev)
        return None

    async def _h_start(self, ev):
        if not self._running:
            return
        if ev.is_private:
            try:
                user = await self._bot.get_entity(ev.sender_id)
                name = (
                    f"{getattr(user, 'first_name', '') or ''} "
                    f"{getattr(user, 'last_name', '') or ''}"
                ).strip() or "friend"
                user_link = f'<a href="tg://user?id={ev.sender_id}">{_escape_html(name)}</a>'
                await self._send_bot_panel(ev.chat_id, self.strings["hello"].format(user_link=user_link), reply_to=ev.id, topic_id=self._panel_topic(ev))
            except Exception:
                await self._send_bot_panel(ev.chat_id, self.strings["hello_fallback"], reply_to=ev.id, topic_id=self._panel_topic(ev))
        else:
            chat_id = ev.chat_id
            topic_id = self._get_topic_id(ev)
            try:
                chat = await self._bot.get_entity(chat_id)
                is_forum = self._is_forum(chat)
            except Exception:
                is_forum = False

            if is_forum and topic_id:
                if chat_id in self._active_topics and topic_id in self._active_topics.get(chat_id, set()):
                    self._active_topics[chat_id].discard(topic_id)
                    if not self._active_topics[chat_id]:
                        del self._active_topics[chat_id]
                    self._save_active_topics()
                    await self._send_bot_panel(ev.chat_id, self.strings["hello_topic_off"], reply_to=ev.id, topic_id=self._panel_topic(ev))
                else:
                    if chat_id not in self._active_topics:
                        self._active_topics[chat_id] = set()
                    self._active_topics[chat_id].add(topic_id)
                    self._save_active_topics()
                    await self._send_bot_panel(ev.chat_id, self.strings["hello_topic"], reply_to=ev.id, topic_id=self._panel_topic(ev))
            else:
                if chat_id in self._active_groups:
                    self._active_groups.discard(chat_id)
                    self._save_active_groups()
                    await self._send_bot_panel(ev.chat_id, self.strings["hello_group_off"], reply_to=ev.id, topic_id=self._panel_topic(ev))
                else:
                    self._active_groups.add(chat_id)
                    self._save_active_groups()
                    await self._send_bot_panel(ev.chat_id, self.strings["hello_group"], reply_to=ev.id, topic_id=self._panel_topic(ev))

    async def _h_msg(self, ev):
        if not self._running or not self._bot:
            return
        if ev.text and ev.text.startswith("/"):
            return

        user_id = ev.sender_id
        chat_id = ev.chat_id
        is_private = ev.is_private

        if is_private and user_id in self._edit_state:
            await self._handle_editor_input(ev)
            return

        text = ev.text or ""

        if is_private:
            if not text:
                return
            link = self._extract_url(text)
            if not link:
                await self._set_reaction(ev, self.strings["react_fail"])
                return
        else:
            chat_id = ev.chat_id
            topic_id = self._get_topic_id(ev)
            try:
                chat = await self._bot.get_entity(chat_id)
                is_forum = self._is_forum(chat)
            except Exception:
                is_forum = False
            if is_forum:
                if chat_id not in self._active_topics:
                    return
                if topic_id not in self._active_topics.get(chat_id, set()):
                    return
            else:
                if chat_id not in self._active_groups:
                    return
            if not text:
                return
            link = self._extract_url(text)
            if not link:
                return

        await self._set_reaction(ev, self.strings["react_ok"])
        topic_id = self._get_topic_id(ev) if not is_private else None
        try:
            msg = await self._send_bot_panel(chat_id, self.strings["analyzing"], ev.id, topic_id)
        except Exception as exc:
            _analysis_error("send_status", exc)
            return
        if not msg:
            return

        try:
            info = await self._get_info(link)
            title = (info.get("title") or "Media")[:120]
            duration = info.get("duration", 0) or 0
            duration_str = self._format_duration(duration)

            if is_private:
                buttons = [
                    [
                        Button.inline(self.strings["btn_video"], data=f"menu:video:{ev.id}"),
                        Button.inline(self.strings["btn_audio"], data=f"menu:audio:{ev.id}"),
                    ],
                    [Button.inline(self.strings["btn_cancel"], data=f"g:cancel:{ev.id}")],
                ]
                t = self.strings["found_media"].format(title=_escape_html(title), duration=duration_str)
            else:
                buttons = [
                    [
                        Button.inline(self.strings["btn_video"], data=f"menu:video:{ev.id}:{topic_id or 0}"),
                        Button.inline(self.strings["btn_cancel"], data=f"g:cancel:{ev.id}"),
                    ],
                ]
                t = self.strings["found_media_group"].format(title=_escape_html(title), duration=duration_str)

            await self._edit_with_preview(chat_id, msg.id, t, buttons, link)
        except Exception as exc:
            _analysis_error("analysis_or_menu", exc)
            try:
                reason = self.strings["analysis_timeout"] if isinstance(exc, TimeoutError) else type(exc).__name__
                await self._edit_bot_panel(msg, self.strings["grab_failed"].format(error=_escape_html(reason)))
            except Exception as edit_error:
                _analysis_error("display_error", edit_error)

    async def _send_bot_panel(self, chat_id, text, reply_to=None, topic_id=None):
        bot = self._bot
        peer = await bot.get_input_entity(chat_id)
        plain, entities = await bot._parse_message_text(text, "html")
        reply = tl.InputReplyToMessage(reply_to or topic_id, top_msg_id=topic_id) if reply_to or topic_id else None
        request = functions.messages.SendMessageRequest(
            peer, plain, no_webpage=True, entities=entities, reply_to=reply,
            rich_message=self._rich_menu(text),
        )
        result = await bot(request)
        message = bot._get_response_message(request, result, peer)
        if message is not None:
            return message
        for update in getattr(result, "updates", ()):
            if isinstance(update, tl.UpdateMessageID) and update.random_id == request.random_id:
                return await bot.get_messages(chat_id, ids=update.id)
        logger.error("Grabber: Telegram did not return the analysis message")
        return None

    @staticmethod
    def _button_data(button):
        data = getattr(getattr(button, "type", button), "data", None)
        if isinstance(data, str):
            return data.encode("utf-8")
        if isinstance(data, bytes):
            return data
        raise ValueError(f"Unsupported callback button: {type(button).__name__}")

    async def _edit_bot_panel(self, target, text, buttons=None):
        msg_id = getattr(target, "message_id", None) or target.id
        key = (target.chat_id, msg_id)
        if key in self._previews:
            self._preview_views[key] = (target, text, buttons)
        peer = await self._bot.get_input_entity(target.chat_id)
        plain, entities = await self._bot._parse_message_text(text, "html")
        controls = [button for row in (buttons or []) for button in row]
        rows = []
        offset = 0
        while offset < len(controls):
            remaining = len(controls) - offset
            width = 2 if remaining == 4 else min(3, remaining)
            group = controls[offset:offset + width]
            items = []
            for button in group:
                data = self._button_data(button).decode("utf-8")
                items.append(
                    f'<tg-button type="callback_data" data="{escape_attribute(data, quote=True)}">'
                    f'{escape_attribute(button.text)}</tg-button>'
                )
            rows.append('<tg-button-row align="center">' + "".join(items) + "</tg-button-row>")
            offset += width
        markup = self._rich_menu(text).html + "".join(rows)
        photo = self._panel_photos.get((target.chat_id, msg_id))
        files = None
        if photo:
            files = [tl.InputRichFilePhoto("preview", photo)]
            markup = '<figure><img src="tg://photo?id=preview"></figure>' + markup
        rich = tl.InputRichMessageHTML(markup, files=files, noautolink=True)
        await self._bot(EditMessageRequest(
            peer, msg_id, message=plain, entities=entities,
            rich_message=rich,
        ))

    async def _rich_status(self, text):
        plain, entities = await self._bot._parse_message_text(text, "html")
        title, _, body = plain.partition("\n")
        blocks = [tl.PageBlockHeading3(tl.TextPlain(title))]
        details = "\n".join(line for line in body.splitlines() if line.strip())
        if details:
            blocks.append(tl.PageBlockBlockquote(tl.TextPlain(details), tl.TextEmpty()))
        return plain, entities, blocks

    async def _edit_rich_status(self, chat_id, msg_id, text):
        key = (chat_id, msg_id)
        if key in self._previews:
            self._preview_views[key] = (None, text, None)
        peer = await self._bot.get_input_entity(chat_id)
        plain, entities, blocks = await self._rich_status(text)
        if text == self.strings["cancelled"]:
            blocks = [tl.PageBlockBlockquote(tl.TextPlain(plain), tl.TextEmpty())]
        if (chat_id, msg_id) in self._fetch_tasks:
            cancel = tl.PageButton(tl.TextPlain(self.strings["btn_cancel"]), tl.InlineButtonTypeCallback(b"g:abort"))
            blocks.append(tl.PageBlockButtonRow([cancel], align_center=True))
        photo = self._panel_photos.get((chat_id, msg_id))
        if photo:
            blocks.insert(0, tl.PageBlockPhoto(photo.id, tl.PageCaption(tl.TextEmpty(), tl.TextEmpty())))
        await self._bot(EditMessageRequest(
            peer, msg_id, message=plain, entities=entities,
            rich_message=tl.InputRichMessage(blocks, photos=[photo] if photo else None, noautolink=True),
        ))

    async def _edit_with_preview(self, chat_id, msg_id, text, buttons, url):
        peer = await self._bot.get_input_entity(chat_id)
        plain, entities, blocks = await self._rich_status(text)
        controls = [
            tl.PageButton(tl.TextPlain(button.text), tl.InlineButtonTypeCallback(self._button_data(button)))
            for row in buttons for button in row
        ]
        if controls:
            blocks.append(tl.PageBlockButtonRow(controls, align_center=True))
        key = (chat_id, msg_id)
        await self._bot(EditMessageRequest(
            peer, msg_id, message=plain, entities=entities,
            rich_message=tl.InputRichMessage(blocks, noautolink=True),
        ))
        self._preview_views[key] = (None, text, buttons)
        if key in self._previews:
            return
        self._previews[key] = asyncio.create_task(self._load_preview(key, peer, url))

    async def _load_preview(self, key, peer, url):
        from types import SimpleNamespace

        try:
            image_url = await _fetch_og_image(url)
            image = await _download_url(image_url, timeout=15) if image_url else None
            cover = await asyncio.to_thread(normalize_cover, image, force_jpeg=True) if image else None
            if not cover:
                return
            with io.BytesIO(cover) as buffer:
                file = await self._bot.upload_file(buffer, file_name="preview.jpg")
            result = await self._bot(functions.messages.UploadMediaRequest(peer, tl.InputMediaUploadedPhoto(file)))
            photo = result.photo
            if len(self._panel_photos) >= 1024:
                self._panel_photos.pop(next(iter(self._panel_photos)))
            self._panel_photos[key] = tl.InputPhoto(photo.id, photo.access_hash, photo.file_reference)
            target, text, buttons = self._preview_views[key]
            if target is None and buttons is None:
                await self._edit_rich_status(*key, text)
            else:
                target = target or SimpleNamespace(chat_id=key[0], id=key[1])
                await self._edit_bot_panel(target, text, buttons)
        except MessageNotModifiedError:
            pass
        except Exception as exc:
            self._panel_photos.pop(key, None)
            _analysis_error("preview", exc)
        finally:
            self._previews.pop(key, None)
            self._preview_views.pop(key, None)

    async def _h_btn(self, ev):
        if not self._running or not self._bot:
            return
        data = ev.data.decode()
        parts = data.split(":")
        if len(parts) < 2:
            return

        prefix = parts[0]
        action = parts[1]
        is_private = ev.is_private
        current_topic_id = self._get_topic_id(ev) if not is_private else None

        if prefix == "g" and action == "abort":
            active = self._fetch_tasks.get((ev.chat_id, ev.message_id))
            if active and ev.sender_id in (self._tmp_uid, self._requesters.get(active[0])):
                if not active[1].done() and not getattr(active[1], "cancelling", lambda: False)():
                    active[1].cancel()
            await ev.answer()
            return

        if prefix == "g" and action == "cancel":
            self._processed_buttons.add((ev.chat_id, ev.message_id))
            try:
                await self._edit_bot_panel(ev, self.strings["cancelled"])
                self._panel_photos.pop((ev.chat_id, ev.message_id), None)
            except Exception:
                pass
            return

        if prefix == "menu":
            orig_id = int(parts[2]) if len(parts) > 2 else 0
            stored_topic_id = int(parts[3]) if len(parts) > 3 and parts[3] != "0" else None
            topic_id = stored_topic_id or current_topic_id
            try:
                orig = await self._bot.get_messages(ev.chat_id, ids=orig_id)
                if not orig or not orig.text:
                    return
                link = self._extract_url(orig.text)
                if not link:
                    return
            except Exception:
                return

            if action == "video":
                try:
                    info = await self._get_info(link)
                    available = self._get_available_formats(info)
                except Exception:
                    available = [720, 480, 360]
                buttons = [
                    [Button.inline(f"{h}p", data=f"dl:video:{h}:{orig_id}:{topic_id or 0}")]
                    for h in available
                ]
                buttons.append([Button.inline(self.strings["btn_back"], data=f"back:main:{orig_id}:{topic_id or 0}")])
                try:
                    await self._edit_bot_panel(ev, self.strings["quality_menu"], buttons=buttons)
                except Exception:
                    pass

            elif action == "audio":
                if not is_private:
                    return
                buttons = [
                    [
                        Button.inline(self.strings["btn_orig_thumb"], data=f"dl:audio:thumb:{orig_id}"),
                        Button.inline(self.strings["btn_orig_clean"], data=f"dl:audio:clean:{orig_id}"),
                    ],
                    [
                        Button.inline(self.strings["btn_custom"], data=f"edit:start:{orig_id}:{ev.sender_id}"),
                        Button.inline(self.strings["btn_back"], data=f"back:main:{orig_id}:0"),
                    ],
                ]
                try:
                    await self._edit_bot_panel(ev, self.strings["audio_menu"], buttons=buttons)
                except Exception:
                    pass
            return

        if prefix == "back":
            orig_id = int(parts[2]) if len(parts) > 2 else 0
            stored_topic_id = int(parts[3]) if len(parts) > 3 and parts[3] != "0" else None
            topic_id = stored_topic_id or current_topic_id
            try:
                orig = await self._bot.get_messages(ev.chat_id, ids=orig_id)
                if not orig or not orig.text:
                    return
                link = self._extract_url(orig.text)
                if not link:
                    return
                info = await self._get_info(link)
            except Exception:
                return
            title = (info.get("title") or "Media")[:120]
            duration_str = self._format_duration(info.get("duration", 0) or 0)
            if is_private:
                buttons = [
                    [
                        Button.inline(self.strings["btn_video"], data=f"menu:video:{orig_id}"),
                        Button.inline(self.strings["btn_audio"], data=f"menu:audio:{orig_id}"),
                    ],
                    [Button.inline(self.strings["btn_cancel"], data=f"g:cancel:{orig_id}")],
                ]
                t = self.strings["found_media"].format(title=_escape_html(title), duration=duration_str)
            else:
                buttons = [
                    [
                        Button.inline(self.strings["btn_video"], data=f"menu:video:{orig_id}:{topic_id or 0}"),
                        Button.inline(self.strings["btn_cancel"], data=f"g:cancel:{orig_id}"),
                    ],
                ]
                t = self.strings["found_media_group"].format(title=_escape_html(title), duration=duration_str)
            try:
                if (ev.chat_id, ev.message_id) in self._panel_photos:
                    await self._edit_bot_panel(ev, t, buttons)
                else:
                    await self._edit_with_preview(ev.chat_id, ev.message_id, t, buttons, link)
            except Exception:
                pass
            return

        if prefix == "edit":
            if not is_private:
                return
            if action == "start":
                orig_id = int(parts[2]) if len(parts) > 2 else 0
                owner_id = int(parts[3]) if len(parts) > 3 else ev.sender_id
                try:
                    orig = await self._bot.get_messages(ev.chat_id, ids=orig_id)
                    if not orig or not orig.text:
                        return
                    link = self._extract_url(orig.text)
                    if not link:
                        return
                except Exception:
                    return
                async with self._edit_lock:
                    self._edit_state[ev.sender_id] = {
                        "step": "waiting_title", "url": link,
                        "msg_event": ev, "orig_id": orig_id, "owner_id": owner_id,
                        "custom_title": None, "custom_artist": None, "custom_thumb": None,
                    }
                try:
                    await self._edit_bot_panel(ev, self.strings["editor_mode"],
                                  buttons=[[Button.inline(self.strings["btn_cancel"], data=f"edit:cancel:{ev.sender_id}")]])
                except Exception:
                    pass

            elif action == "cancel":
                target_id = int(parts[2]) if len(parts) > 2 else ev.sender_id
                if ev.sender_id != target_id:
                    await ev.answer(self.strings["not_your_editor"], alert=True)
                    return
                async with self._edit_lock:
                    if target_id in self._edit_state:
                        state = self._edit_state[target_id]
                        if state.get("custom_thumb"):
                            self._clean_workdir(os.path.dirname(state["custom_thumb"]))
                        del self._edit_state[target_id]
                try:
                    await self._edit_bot_panel(ev, self.strings["op_cancelled"], buttons=None)
                    self._panel_photos.pop((ev.chat_id, ev.message_id), None)
                except Exception:
                    pass

            elif action == "skipthumb":
                target_id = int(parts[2]) if len(parts) > 2 else ev.sender_id
                if ev.sender_id != target_id:
                    await ev.answer(self.strings["not_your_editor"], alert=True)
                    return
                async with self._edit_lock:
                    if target_id in self._edit_state:
                        self._edit_state[target_id]["step"] = "confirm"
                        state = self._edit_state[target_id]
                        await self._show_confirmation(ev, state, target_id)

            elif action == "confirm":
                target_id = int(parts[2]) if len(parts) > 2 else ev.sender_id
                if ev.sender_id != target_id:
                    await ev.answer(self.strings["not_your_editor"], alert=True)
                    return
                async with self._edit_lock:
                    if target_id not in self._edit_state:
                        await ev.answer(self.strings["session_expired"], alert=True)
                        return
                    state = self._edit_state[target_id]
                    url = state["url"]
                    meta_dict = {
                        "title": state.get("custom_title"),
                        "artist": state.get("custom_artist"),
                        "thumb_path": state.get("custom_thumb"),
                    }
                    del self._edit_state[target_id]
                await self._queue_download(ev, url, "mp3", meta_dict, None)

            elif action == "retry":
                target_id = int(parts[2]) if len(parts) > 2 else ev.sender_id
                if ev.sender_id != target_id:
                    await ev.answer(self.strings["not_your_editor"], alert=True)
                    return
                async with self._edit_lock:
                    if target_id in self._edit_state:
                        state = self._edit_state[target_id]
                        if state.get("custom_thumb"):
                            self._clean_workdir(os.path.dirname(state["custom_thumb"]))
                        state.update({"step": "waiting_title", "custom_title": None,
                                      "custom_artist": None, "custom_thumb": None})
                try:
                    await self._edit_bot_panel(ev, self.strings["editor_mode"],
                                  buttons=[[Button.inline(self.strings["btn_cancel"], data=f"edit:cancel:{target_id}")]])
                except Exception:
                    pass
            return

        if prefix == "dl":
            button_key = (ev.chat_id, ev.message_id)
            if not self._processed_buttons.add(button_key):
                await ev.answer(self.strings["already_processing"], alert=True)
                return
            media_type = parts[1]
            param = parts[2] if len(parts) > 2 else None
            orig_id = int(parts[3]) if len(parts) > 3 else 0
            stored_topic_id = int(parts[4]) if len(parts) > 4 and parts[4] != "0" else None
            topic_id = stored_topic_id or current_topic_id
            try:
                orig = await self._bot.get_messages(ev.chat_id, ids=orig_id)
                if not orig or not orig.text:
                    return
                link = self._extract_url(orig.text)
                if not link:
                    return
            except Exception:
                return
            meta_dict = None
            if media_type == "video":
                mode = param
            elif media_type == "audio":
                if not is_private:
                    return
                mode = "mp3"
                if param == "thumb":
                    meta_dict = {"use_yt_thumb": True}
            else:
                return
            await self._queue_download(ev, link, mode, meta_dict, topic_id, orig_id=orig_id)

    async def _handle_editor_input(self, ev):
        user_id = ev.sender_id
        state = self._edit_state.get(user_id)
        if not state:
            return
        msg = state.get("msg_event")
        step = state.get("step")

        if step == "waiting_thumb":
            if ev.document:
                mime = getattr(ev.document, "mime_type", "") or ""
                if mime in ("image/png", "image/jpeg"):
                    try:
                        await ev.delete()
                    except Exception:
                        pass
                    dl_msg = await self._send_bot_panel(ev.chat_id, self.strings["downloading_image"], topic_id=self._panel_topic(ev))
                    temp_dir = _tmp_job(self._cache_dir, "thumb")
                    try:
                        downloaded = await ev.download_media(file=temp_dir)
                        if downloaded and os.path.exists(downloaded):
                            async with self._edit_lock:
                                state["custom_thumb"] = downloaded
                                state["step"] = "confirm"
                            await dl_msg.delete()
                            await self._show_confirmation(msg, state, user_id)
                    except Exception:
                        try:
                            await dl_msg.delete()
                        except Exception:
                            pass
                        self._clean_workdir(temp_dir)
                    return
                else:
                    await self._send_bot_panel(ev.chat_id, self.strings["only_image"], topic_id=self._panel_topic(ev))
                    return
            elif ev.photo:
                await self._send_bot_panel(ev.chat_id, self.strings["only_image"], topic_id=self._panel_topic(ev))
                return
            elif ev.text and not ev.text.startswith("/"):
                await self._send_bot_panel(ev.chat_id, self.strings["text_needed_image"], topic_id=self._panel_topic(ev))
                return
            return

        if not ev.text:
            return
        try:
            await ev.delete()
        except Exception:
            pass

        if step == "waiting_title":
            async with self._edit_lock:
                state["custom_title"] = ev.text
                state["step"] = "waiting_artist"
            await self._edit_bot_panel(
                msg,
                self.strings["edit_title_done"].format(_escape_html(ev.text)),
                buttons=[[Button.inline(self.strings["btn_cancel"], data=f"edit:cancel:{user_id}")]],
            )
        elif step == "waiting_artist":
            async with self._edit_lock:
                state["custom_artist"] = ev.text
                state["step"] = "waiting_thumb"
            await self._edit_bot_panel(
                msg,
                self.strings["edit_artist_done"].format(_escape_html(ev.text)),
                buttons=[
                    [
                        Button.inline(self.strings["btn_no_cover"], data=f"edit:skipthumb:{user_id}"),
                        Button.inline(self.strings["btn_cancel"], data=f"edit:cancel:{user_id}"),
                    ],
                ],
            )

    async def _show_confirmation(self, msg, state, user_id):
        title = _escape_html(state.get("custom_title", "Unknown"))
        artist = _escape_html(state.get("custom_artist", "Unknown"))
        has_thumb = self.strings["thumb_yes"] if state.get("custom_thumb") else self.strings["thumb_no"]
        await self._edit_bot_panel(
            msg,
            self.strings["confirm_menu"].format(title=title, artist=artist, thumb=has_thumb),
            buttons=[
                [
                    Button.inline(self.strings["btn_confirm"], data=f"edit:confirm:{user_id}"),
                    Button.inline(self.strings["btn_retry"], data=f"edit:retry:{user_id}"),
                    Button.inline(self.strings["btn_cancel"], data=f"edit:cancel:{user_id}"),
                ],
            ],
        )

    async def _queue_download(self, ev, url, mode, meta_dict=None, topic_id=None, orig_id=None):
        try:
            info = await self._get_info(url)
        except Exception as e:
            try:
                await self._edit_bot_panel(ev, self.strings["grab_failed"].format(error=_escape_html(str(e)[:1024])))
            except Exception:
                pass
            return

        if not self._running:
            return
        workdir = self._make_workdir()
        title = (info.get("title") or "Media")[:50]
        task_id = f"{ev.chat_id}_{ev.message_id}_{int(time.time() * 1000)}"
        self._requesters[task_id] = ev.sender_id
        self._queue_items.append({"title": title, "url": url})

        num_workers = max(1, self._get_setting("MAX_WORKERS"))
        all_workers_busy = self._active_worker_count >= num_workers

        if all_workers_busy:
            pending = len(self._queue_items)
            try:
                await self._edit_bot_panel(ev, self.strings["queue_pos"].format(pos=pending))
            except Exception:
                pass
        else:
            dl = self._empty_progress()
            dl.update({
                "active": True, "title": title,
                "start_time": time.time(), "stage": "init",
                "is_audio_only": mode == "mp3",
            })
            self._current_downloads[task_id] = dl
            await self._edit_progress(task_id, ev.chat_id, ev.message_id)

        await self._download_queue.put(
            (task_id, ev.chat_id, ev.message_id, url, mode, workdir, info, meta_dict, topic_id, orig_id)
        )

    def _yt_extract_info(self, url):
        try:
            import yt_dlp
            _patch_vk_extractor()
            opts = {
                "quiet": True,
                "no_warnings": True,
                "socket_timeout": 30,
                "skip_download": True,
            }
            if os.path.exists(self._cookie_path) and self._get_setting("COOKIES_ENABLED"):
                opts["cookiefile"] = self._cookie_path
            with yt_dlp.YoutubeDL(opts) as ydl:
                return ydl.extract_info(url, download=False)
        except Exception as e:
            return None, str(e)

    async def _get_info(self, url):
        loop = asyncio.get_running_loop()
        cookies = self._get_setting("COOKIES_ENABLED")
        cookie_stamp = os.stat(self._cookie_path).st_mtime_ns if cookies and os.path.exists(self._cookie_path) else None
        key = (url, cookie_stamp)
        cached = self._analysis_cache.get(key)
        if cached and cached[0] > loop.time():
            return cached[1]
        try:
            result = await asyncio.wait_for(
                loop.run_in_executor(self._executor, self._yt_extract_info, url), timeout=90,
            )
        except asyncio.TimeoutError as exc:
            raise TimeoutError(self.strings["analysis_timeout"]) from exc
        if isinstance(result, tuple):
            _, err = result
            raise Exception(err[:1024])
        if result is None:
            raise Exception("Could not extract media info")
        if self._running:
            if len(self._analysis_cache) >= 16:
                self._analysis_cache.pop(next(iter(self._analysis_cache)))
            self._analysis_cache[key] = (loop.time() + 60, result)
        return result

    def _get_available_formats(self, info):
        formats = info.get("formats", [])
        heights = set()
        for fmt in formats:
            h = fmt.get("height")
            vcodec = fmt.get("vcodec", "none")
            if h and vcodec != "none":
                heights.add(h)
        standard = [2160, 1440, 1080, 720, 480, 360, 240, 144]
        available = sorted([h for h in standard if h in heights], reverse=True)
        return available or [720, 480, 360]

    @staticmethod
    def _build_format_string(height):
        return (
            f"bestvideo[height<=?{height}][vcodec^=avc1]+bestaudio[ext=m4a]"
            f"/bestvideo[height<=?{height}]+bestaudio"
            f"/best[height<=?{height}][ext=mp4]/best[height<=?{height}]"
        )

    def _check_video_audio(self, filepath):
        import subprocess

        audio = self._get_audio_info_ffprobe(filepath)
        if not audio:
            raise RuntimeError(self.strings["no_audio"])
        if audio["codec"] == "aac" and filepath.lower().endswith(".mp4"):
            return filepath
        output = os.path.splitext(filepath)[0] + ".telegram.mp4"
        subprocess.run(
            ["ffmpeg", "-nostdin", "-y", "-v", "error", "-i", filepath,
             "-map", "0:v:0", "-map", "0:a:0", "-c:v", "copy", "-c:a", "aac",
             "-b:a", "192k", "-movflags", "+faststart", output],
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=300, check=True,
        )
        if not self._get_audio_info_ffprobe(output):
            raise RuntimeError(self.strings["no_audio"])
        os.replace(output, filepath)
        return filepath

    async def _fetch_media(self, task_id, url, options, is_audio, height):
        options.update(nopart=True, keepvideo=False, noplaylist=True, socket_timeout=25,
                       skip_unavailable_fragments=False, ignoreerrors=False)
        if is_audio:
            options.update(
                format="bestaudio/best",
                postprocessors=[{"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": "320"}],
            )
        else:
            options.update(
                format=self._build_format_string(height),
                merge_output_format="mp4",
                postprocessors=[{"key": "FFmpegVideoConvertor", "preferedformat": "mp4"}],
            )
        worker = r"""
import json, sys, yt_dlp
url, options = json.load(sys.stdin)
out = []
def report(kind, data):
    fields = ("status", "total_bytes", "total_bytes_estimate", "downloaded_bytes", "speed")
    print(json.dumps([kind, {k: data[k] for k in fields if k in data}]), flush=True)
options.update(progress_hooks=[lambda d: report("dl", d)], postprocessor_hooks=[lambda d: report("pp", d)], post_hooks=[out.append])
with yt_dlp.YoutubeDL(options) as client:
    if client.download([url]) or len(out) != 1:
        sys.exit(1)
print(json.dumps(["file", out[0]]), flush=True)
"""
        spawn = asyncio.create_task(asyncio.create_subprocess_exec(
            sys.executable, "-c", worker, start_new_session=True,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        ))
        try:
            proc = await asyncio.shield(spawn)
        except asyncio.CancelledError:
            proc = await spawn
            proc.stdin.close()
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
            await proc.wait()
            raise
        self._downloads[task_id] = proc
        path = None
        try:
            proc.stdin.write(json.dumps([url, options]).encode())
            proc.stdin.close()
            hooks = {"dl": self._make_progress_hook(task_id), "pp": self._make_pp_hook(task_id)}
            async for line in proc.stdout:
                try:
                    kind, value = json.loads(line)
                except (ValueError, TypeError):
                    continue
                if kind == "file":
                    path = value
                elif kind in hooks:
                    hooks[kind](value)
            if await proc.wait() or not path or not os.path.isfile(path):
                raise RuntimeError(self.strings["media_missing"])
        finally:
            if proc.returncode is None:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                await proc.stdout.read()
                await proc.wait()
            self._downloads.pop(task_id, None)
        if is_audio:
            return path
        check = asyncio.create_task(asyncio.to_thread(self._check_video_audio, path))
        try:
            return await asyncio.shield(check)
        finally:
            await asyncio.gather(check, return_exceptions=True)

    async def _progress_loop(self, task_id, chat_id, msg_id, done_event):
        delay = max(1, self._get_setting("ACTION_DELAY"))
        while not done_event.is_set():
            try:
                await asyncio.sleep(delay)
                if not done_event.is_set():
                    await self._edit_progress(task_id, chat_id, msg_id)
            except asyncio.CancelledError:
                break
            except Exception:
                pass

    async def _upload_progress_loop(self, task_id, chat_id, msg_id, start_time):
        delay = max(1, self._get_setting("ACTION_DELAY"))
        while True:
            try:
                await asyncio.sleep(delay)
                dl = self._current_downloads.get(task_id)
                if dl:
                    dl["upload_elapsed"] = time.time() - start_time
                await self._edit_progress(task_id, chat_id, msg_id)
            except asyncio.CancelledError:
                break
            except Exception:
                pass

    def _make_upload_callback(self, task_id, start_time):
        def _cb(current, total):
            dl = self._current_downloads.get(task_id)
            if not dl:
                return
            cur_mb = current / 1024 / 1024
            total_mb = total / 1024 / 1024 if total else cur_mb
            elapsed = time.time() - start_time
            speed_bytes = current / elapsed if elapsed > 0 else 0
            dl["upload_current"] = cur_mb
            dl["upload_total"] = total_mb
            dl["upload_speed"] = _fmt_speed(speed_bytes)
            dl["upload_elapsed"] = elapsed
        return _cb

    async def _finalize_caption_elapsed(self, sent_msg, chat_id, final_caption):
        if not sent_msg:
            return
        try:
            await self._bot.edit_message(
                chat_id, sent_msg.id, final_caption, parse_mode="html",
            )
        except MessageNotModifiedError:
            pass
        except Exception as e:
            logger.error(f"[GRABBER] caption finalize failed: {e}")

    async def _send_or_forward(
        self, task_id, chat_id, filepath, caption, attrs,
        filesize, reply_to_topic, is_audio, send_thumb=None,
    ):
        BOT_LIMIT = 2000.0
        limit = min(4000, self._get_setting("MAX_FILE_MB"))

        upload_start = time.time()
        cb = self._make_upload_callback(task_id, upload_start)

        if filesize > limit:
            await self._send_bot_panel(
                chat_id, self.strings["too_large_over_limit"].format(size_mb=filesize, limit=limit),
                topic_id=reply_to_topic,
            )
            return None

        if filesize <= BOT_LIMIT:
            sent_msg = await self._bot.send_file(
                chat_id, filepath,
                caption=caption, parse_mode="html",
                force_document=False, supports_streaming=(not is_audio),
                attributes=attrs, thumb=send_thumb, reply_to=reply_to_topic,
                progress_callback=cb,
            )
            return sent_msg

        me = await self._client.get_me()
        if not getattr(me, "premium", False):
            await self._send_bot_panel(
                chat_id, self.strings["too_large_no_premium"].format(size_mb=filesize),
                topic_id=reply_to_topic,
            )
            return None

        asset_channel = self._db.get("feroku.forums", "channel_id", None) or self._db.get("heroku.forums", "channel_id", None)
        if not asset_channel or not self._grabber_topic_id:
            await self._send_bot_panel(
                chat_id, self.strings["relay_missing"],
                topic_id=reply_to_topic,
            )
            return None

        await self._log_to_topic(self.strings["log_large"].format(size_mb=filesize))
        log_chat_id = int(f"-100{asset_channel}")

        sent = await _retry_topic_send(
            lambda: self._client.send_file(
                log_chat_id,
                filepath,
                caption=caption,
                parse_mode="html",
                force_document=False,
                supports_streaming=(not is_audio),
                attributes=attrs,
                reply_to=self._grabber_topic_id,
                progress_callback=cb,
            ),
            self._refresh_grabber_topic,
        )

        from telethon.tl.types import InputDocument
        bot_msg = await self._bot.get_messages(log_chat_id, ids=sent.id)
        doc = bot_msg.media.document
        input_doc = InputDocument(
            id=doc.id,
            access_hash=doc.access_hash,
            file_reference=doc.file_reference,
        )
        sent_msg = await self._bot.send_file(
            chat_id, input_doc,
            caption=caption, parse_mode="html",
            force_document=False, supports_streaming=(not is_audio),
            attributes=attrs, reply_to=reply_to_topic,
        )
        return sent_msg

    async def _process_download(
        self,
        task_id,
        chat_id,
        msg_id,
        url,
        mode,
        workdir,
        info,
        meta_dict=None,
        reply_to_topic=None,
        orig_msg_id=None,
    ):
        if not self._bot or not self._running:
            return

        title = (info.get("title") or "media")[:100]
        orig_width = info.get("width", 0) or 0
        orig_height = info.get("height", 0) or 0
        orig_duration = info.get("duration", 0) or 0
        is_audio = mode == "mp3"

        task_start = time.time()
        if task_id not in self._current_downloads:
            dl = self._empty_progress()
            self._current_downloads[task_id] = dl
        else:
            dl = self._current_downloads[task_id]
        dl.update({
            "active": True, "title": title,
            "start_time": task_start, "stage": "init",
            "is_audio_only": is_audio,
        })

        await self._log_to_topic(self.strings["log_processing"].format(
            title=_escape_html(title[:60]),
            user=str(chat_id),
            url=url[:120],
        ))

        safe_title = re.sub(r'[\\/*?:"<>|]', "", title).replace(" ", "_")[:50]
        base_opts = {"quiet": True, "no_warnings": True, "restrictfilenames": True}
        if os.path.exists(self._cookie_path) and self._get_setting("COOKIES_ENABLED"):
            base_opts["cookiefile"] = self._cookie_path

        base_opts.update(
            outtmpl=_tmp_file(workdir, "media.%(ext)s"),
        )
        done = asyncio.Event()
        progress = asyncio.create_task(self._progress_loop(task_id, chat_id, msg_id, done))
        fetch = asyncio.create_task(self._fetch_media(task_id, url, base_opts, is_audio, None if is_audio else int(mode)))
        self._fetch_tasks[chat_id, msg_id] = (task_id, fetch)
        try:
            await self._edit_progress(task_id, chat_id, msg_id)
            try:
                filepath = await asyncio.shield(fetch)
            except asyncio.CancelledError:
                if not fetch.cancelled() or not self._running:
                    raise
                filepath = None
        finally:
            self._fetch_tasks.pop((chat_id, msg_id), None)
            if not fetch.done() and not getattr(fetch, "cancelling", lambda: False)():
                fetch.cancel()
            await asyncio.gather(fetch, return_exceptions=True)
            done.set()
            progress.cancel()
            await asyncio.gather(progress, return_exceptions=True)

        if not filepath:
            await self._edit_rich_status(chat_id, msg_id, self.strings["cancelled"])
            return
        filesize = os.path.getsize(filepath) / (1024 * 1024)
        dl["dl_done"] = True
        dl["final_size"] = filesize
        dl["ffmpeg_done"] = True
        dl["video_done"] = True
        dl["audio_done"] = True

        send_thumb = None
        final_title = title
        final_artist = info.get("uploader", "Unknown") or "Unknown"

        if is_audio and meta_dict:
            if meta_dict.get("title"):
                final_title = meta_dict["title"]
            if meta_dict.get("artist"):
                final_artist = meta_dict["artist"]
            if meta_dict.get("thumb_path") and os.path.exists(meta_dict["thumb_path"]):
                thumb_path = meta_dict["thumb_path"]
                try:
                    with open(thumb_path, "rb") as f:
                        raw_thumb = f.read()
                    norm = normalize_cover(raw_thumb, force_jpeg=True)
                    if norm:
                        norm_path = _tmp_file(workdir, "norm_cover.jpg")
                        with open(norm_path, "wb") as f:
                            f.write(norm)
                        thumb_path = norm_path
                except Exception:
                    pass
                temp_out = _tmp_file(workdir, "with_cover.mp3")
                ok = await _embed_cover_ffmpeg(filepath, thumb_path, temp_out)
                if ok and os.path.exists(temp_out):
                    os.remove(filepath)
                    os.rename(temp_out, filepath)
                    filesize = os.path.getsize(filepath) / (1024 * 1024)
                send_thumb = thumb_path
            elif meta_dict.get("use_yt_thumb"):
                thumb_url = _get_best_thumb_url(info)
                if thumb_url:
                    raw = await _download_url(thumb_url, timeout=15)
                    if raw:
                        cover_data = normalize_cover(raw, force_jpeg=True)
                        if cover_data:
                            thumb_path = _tmp_file(workdir, "yt_cover.jpg")
                            with open(thumb_path, "wb") as f:
                                f.write(cover_data)
                            temp_out = _tmp_file(workdir, "with_yt_cover.mp3")
                            ok = await _embed_cover_ffmpeg(filepath, thumb_path, temp_out)
                            if ok and os.path.exists(temp_out):
                                os.remove(filepath)
                                os.rename(temp_out, filepath)
                                filesize = os.path.getsize(filepath) / (1024 * 1024)
                            send_thumb = thumb_path

        dl["stage"] = "probe"
        await self._edit_progress(task_id, chat_id, msg_id)

        real_width, real_height, real_duration = orig_width, orig_height, orig_duration
        if not is_audio:
            probe = await asyncio.to_thread(self._get_video_info_ffprobe, filepath)
            if probe:
                real_width = probe["width"]
                real_height = probe["height"]
                if probe["duration"] > 0:
                    real_duration = probe["duration"]
        else:
            probe = await asyncio.to_thread(self._get_audio_info_ffprobe, filepath)
            if probe and probe["duration"] > 0:
                real_duration = probe["duration"]

        dl["stage"] = "upload"
        dl["upload_started"] = True
        upload_start = time.time()
        await self._edit_progress(task_id, chat_id, msg_id)

        fname = (safe_title or "media") + os.path.splitext(filepath)[1]
        attrs = [DocumentAttributeFilename(file_name=fname)]
        if not is_audio:
            attrs.append(DocumentAttributeVideo(
                duration=int(real_duration), w=int(real_width), h=int(real_height),
                supports_streaming=True,
            ))
            caption = self.strings["file_caption"].format(
                title=_escape_html(final_title[:120]),
                size_mb=filesize, width=real_width, height=real_height, elapsed=self.strings["calc_label"],
            )
        else:
            attrs.append(DocumentAttributeAudio(
                duration=int(real_duration),
                title=final_title[:64],
                performer=final_artist[:64],
            ))
            caption = self.strings["audio_caption"].format(
                title=_escape_html(final_title[:120]),
                size_mb=filesize,
            )

        up_loop = asyncio.create_task(self._upload_progress_loop(task_id, chat_id, msg_id, upload_start))
        try:
            sent_msg = await self._send_or_forward(
                task_id, chat_id, filepath, caption, attrs,
                filesize, reply_to_topic, is_audio, send_thumb=send_thumb,
            )
        finally:
            up_loop.cancel()
            await asyncio.gather(up_loop, return_exceptions=True)

        if not sent_msg:
            self._stats["errors"] += 1
            await self._safe_delete(chat_id, msg_id)
            return False

        if not is_audio:
            final_caption = self.strings["file_caption"].format(
                title=_escape_html(final_title[:120]),
                size_mb=filesize, width=real_width, height=real_height,
                elapsed=_fmt_elapsed(time.time() - task_start),
            )
            await self._finalize_caption_elapsed(sent_msg, chat_id, final_caption)

        await self._log_to_topic(self.strings["log_done"].format(
            title=_escape_html(title[:60]), size_mb=filesize, elapsed=_fmt_elapsed(time.time()-task_start)))
        upload_elapsed = time.time() - upload_start
        dl["upload_elapsed"] = upload_elapsed
        dl["stage"] = "done"
        await self._edit_progress(task_id, chat_id, msg_id)
        await asyncio.sleep(3)
        await self._safe_delete(chat_id, msg_id)
        await self._try_delete_orig(chat_id, orig_msg_id)
        return True

    def _get_video_info_ffprobe(self, filepath):
        try:
            import json as _json
            import subprocess as _sp
            cmd = [
                "ffprobe", "-v", "error", "-select_streams", "v:0",
                "-show_entries", "stream=width,height,duration,codec_name",
                "-of", "json", filepath,
            ]
            result = _sp.run(cmd, capture_output=True, text=True, timeout=30)
            if result.returncode == 0:
                streams = _json.loads(result.stdout).get("streams", [])
                if streams:
                    s = streams[0]
                    return {
                        "width": int(s.get("width", 0)),
                        "height": int(s.get("height", 0)),
                        "duration": float(s["duration"]) if s.get("duration") not in (None, "N/A", "") else 0,
                        "codec": s.get("codec_name", "unknown"),
                    }
        except Exception:
            pass
        return None

    def _get_audio_info_ffprobe(self, filepath):
        try:
            import json as _json
            import subprocess as _sp
            cmd = [
                "ffprobe", "-v", "error", "-select_streams", "a:0",
                "-show_entries", "stream=duration,codec_name",
                "-of", "json", filepath,
            ]
            result = _sp.run(cmd, capture_output=True, text=True, timeout=30)
            if result.returncode == 0:
                streams = _json.loads(result.stdout).get("streams", [])
                if streams:
                    s = streams[0]
                    return {
                        "duration": float(s["duration"]) if s.get("duration") not in (None, "N/A", "") else 0,
                        "codec": s.get("codec_name", "unknown"),
                    }
        except Exception:
            pass
        return None

    async def on_unload(self):
        try:
            logger.info("[GRABBER] Unloading...")
            task = self._watchdog_task
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except BaseException:
                    pass
            await self._shutdown()
            try:
                await asyncio.wait_for(asyncio.to_thread(self._executor.shutdown, wait=True, cancel_futures=True), 30)
            except asyncio.TimeoutError:
                logger.warning("[Grabber] Executor still active, skipping temporary directory reset")
                return
            self._clean_cache()
            if getattr(self, "_tmp_uid", None):
                await asyncio.to_thread(_reset_tmp, self._tmp_uid)
        finally:
            logger.info("[GRABBER] Unloaded")

    def _rich_message(self, text):
        return self._rich_menu(text)

    async def _edit_rich(self, call, text, **kwargs):
        manager = self.inline
        unit = manager._units.get(call.unit_id)
        if unit is None:
            return False
        rows = [[dict(button) for button in row] for row in manager._normalize_markup(kwargs.get("reply_markup") or [])]
        if manager._prepare_buttons(rows) is None:
            raise ValueError("Invalid button markup")
        controls = []
        for row in rows:
            buttons = []
            for button in row:
                if "callback" in button:
                    kind, key, value = "callback_data", "data", button["_callback_data"]
                elif "input" in button:
                    kind, key, value = "switch_inline_query_current_chat", "query", button["_switch_query"] + " "
                elif "url" in button:
                    kind, key, value = "url", "url", button["url"]
                else:
                    raise ValueError("Unsupported button")
                style = button.get("style")
                style_attr = f' style="{style}"' if style in {"primary", "success", "danger"} else ""
                buttons.append(
                    f'<tg-button type="{kind}"{style_attr} {key}="{escape_attribute(str(value), quote=True)}">'
                    f'{escape_attribute(str(button["text"]))}</tg-button>'
                )
            for offset in range(0, len(buttons), 8):
                controls.append('<tg-button-row align="center">' + "".join(buttons[offset:offset + 8]) + "</tg-button-row>")
        rich = tl.InputRichMessageHTML(self._rich_message(text).html + "".join(controls), noautolink=True)
        inline_id = unit.get("inline_message_id") or call.inline_message_id
        if isinstance(inline_id, str):
            message_id, peer, dc_id, access_hash = telethon_utils.resolve_inline_message_id(inline_id)
            if isinstance(peer, rich_types.PeerUser):
                owner_id = peer.user_id
            elif isinstance(peer, rich_types.PeerChannel):
                owner_id = peer.channel_id
            elif isinstance(peer, rich_types.PeerChat):
                owner_id = peer.chat_id
            else:
                raise ValueError("Invalid inline message peer")
            inline_id = rich_types.InputBotInlineMessageID64(dc_id, owner_id, message_id, access_hash)
        bot = manager._bot_client
        request = EditInlineBotMessageRequest(
            id=inline_id, message=self.strings["name"], no_webpage=True,
            rich_message=rich,
        )
        if inline_id.dc_id == bot.session.dc_id:
            await bot(request)
        else:
            sender = await bot._borrow_exported_sender(inline_id.dc_id)
            try:
                await bot._call(sender, request)
            finally:
                await bot._return_exported_sender(sender)
        for old_row in manager._normalize_markup(unit.get("buttons") or []):
            for old_button in old_row:
                callback_data = old_button.get("_callback_data")
                if callback_data:
                    manager._custom_map.pop(callback_data, None)
        unit["buttons"] = rows
        return call

    async def _form_rich(self, *, text, **kwargs):
        rows = kwargs.pop("reply_markup", [])
        rich = self._rich_message(text)
        if hasattr(self.inline, "_rich_controls") and not getattr(rich, "files", None):
            return await self.inline.form(
                text=text, rich_message=rich.html, rich_controls=True, reply_markup=rows, **kwargs,
            )
        form = await self.inline.form(text=text, rich_message=rich, reply_markup=rows, **kwargs)
        if form:
            await self._edit_rich(form, text, reply_markup=rows)
        return form
