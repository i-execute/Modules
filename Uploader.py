# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 7, 0)
# meta developer: I_execute.t.me
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Uploader/MetaBanner.jpeg
# pallet = #32537e

import os
from urllib.parse import quote
import json
import asyncio
import logging
import time
import tarfile
import shutil
import re
import secrets
import threading

from telethon.tl.types import MessageMediaWebPage

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

MAX_FILE_SIZE = 512 * 1024 * 1024

UA = "Mozilla/5.0 (X11; Linux x86_64; rv:109.0) Gecko/20100101 Firefox/115.0"

PROVIDERS = {
    "tmpfiles": {"label": "tmpfiles.org", "btn": "btn_tmpfiles"},
    "gofile": {"label": "gofile.io", "btn": "btn_gofile"},
    "filebin": {"label": "filebin.net", "btn": "btn_filebin"},
    "qurl": {"label": "qurl.sh", "btn": "btn_qurl"},
    "pomf": {"label": "pomf.lain.la", "btn": "btn_pomf"},
    "quax": {"label": "qu.ax", "btn": "btn_quax"},
}


QUAX_EXTENSIONS = frozenset("jpg jpeg png gif webp avif svg mp4 mov wmv mpeg mpg webm zip rar 7z tar gz pdf txt".split())


def _available(host, filename, size):
    ext = filename.rpartition(".")[2].lower()
    if host == "quax":
        return size <= 256_000_000 and ext in QUAX_EXTENSIONS
    if host == "pomf":
        return ext not in {"py", "zip"}
    if host == "tmpfiles":
        return size <= 100_000_000
    if host == "qurl":
        return size <= 500_000_000
    return host in PROVIDERS


def _parse_url(host, text):
    text = (text or "").strip()
    if not text:
        return None
    if host in {"filebin", "qurl"}:
        try:
            data = json.loads(text)
            if host == "qurl":
                url = data["url"]
                return url if url.startswith("https://qurl.sh/") else None
            bin_id = data["bin"]["id"]
            filename = data["file"]["filename"]
            if re.fullmatch(r"[a-f0-9]{28}", bin_id) and filename:
                return f"https://filebin.net/{bin_id}/{quote(filename, safe='')}"
        except (ValueError, KeyError, TypeError, AttributeError):
            return None
        return None
    if host == "tmpfiles":
        try:
            url = json.loads(text)["data"]["url"]
        except Exception:
            return None
        url = url.replace("http://", "https://", 1)
        return url if url.startswith("https://tmpfiles.org/") else None
    if host == "gofile":
        try:
            data = json.loads(text)
            url = data["data"]["downloadPage"]
        except Exception:
            return None
        return url if url.startswith("http") else None
    if host == "quax":
        try:
            files = json.loads(text)["files"]
            url = files[0]["url"]
        except Exception:
            return None
        return url if url.startswith("http") else None
    first = text.splitlines()[0].strip()
    if first.startswith("http") and " " not in first:
        return first
    return None


def _remove_file(path):
    if not path:
        return
    try:
        os.remove(path)
    except Exception:
        pass


def _safe_name(filename):
    safe = re.sub(r"[^\w.\-]", "_", filename, flags=re.UNICODE)
    return safe[-120:] or "file"


def _escape(text):
    if not text:
        return ""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _format_bytes(b):
    if b < 1024:
        return f"{b} B"
    if b < 1024 * 1024:
        return f"{b / 1024:.1f} KB"
    if b < 1024 * 1024 * 1024:
        return f"{b / (1024 * 1024):.1f} MB"
    return f"{b / (1024 * 1024 * 1024):.2f} GB"


def _format_time(seconds):
    m, s = divmod(int(seconds), 60)
    ms = int((seconds - int(seconds)) * 100)
    if m > 0:
        return f"{m}:{s:02d}.{ms:02d}"
    return f"{s}.{ms:02d}s"


def _detect_type(name):
    if not name:
        return "unknown"
    ext = name.rsplit(".", 1)[-1].lower() if "." in name else ""
    types = {
        "png": "image/png",
        "jpg": "image/jpeg",
        "jpeg": "image/jpeg",
        "heif": "image/heif",
        "heic": "image/heic",
        "gif": "image/gif",
        "webp": "image/webp",
        "bmp": "image/bmp",
        "svg": "image/svg+xml",
        "mp4": "video/mp4",
        "mov": "video/quicktime",
        "avi": "video/x-msvideo",
        "mkv": "video/x-matroska",
        "webm": "video/webm",
        "mp3": "audio/mpeg",
        "wav": "audio/wav",
        "ogg": "audio/ogg",
        "flac": "audio/flac",
        "aac": "audio/aac",
        "py": "text/x-python",
        "sh": "text/x-shellscript",
        "go": "text/x-go",
        "swift": "text/x-swift",
        "ts": "text/typescript",
        "tsx": "text/typescript",
        "jsx": "text/javascript",
        "java": "text/x-java",
        "kt": "text/x-kotlin",
        "c": "text/x-c",
        "h": "text/x-c",
        "cpp": "text/x-c++",
        "hpp": "text/x-c++",
        "cs": "text/x-csharp",
        "rb": "text/x-ruby",
        "php": "text/x-php",
        "rs": "text/x-rust",
        "lua": "text/x-lua",
        "dart": "text/x-dart",
        "sql": "text/x-sql",
        "r": "text/x-r",
        "scala": "text/x-scala",
        "pl": "text/x-perl",
        "txt": "text/plain",
        "json": "application/json",
        "xml": "text/xml",
        "html": "text/html",
        "css": "text/css",
        "js": "text/javascript",
        "md": "text/markdown",
        "csv": "text/csv",
        "log": "text/plain",
        "cfg": "text/plain",
        "ini": "text/plain",
        "yaml": "text/yaml",
        "yml": "text/yaml",
        "toml": "application/toml",
        "zip": "application/zip",
        "skill": "application/zip",
        "rar": "application/x-rar",
        "7z": "application/x-7z-compressed",
        "tar": "application/x-tar",
        "gz": "application/gzip",
        "apk": "application/vnd.android.package-archive",
        "ipa": "application/octet-stream",
        "pdf": "application/pdf",
        "doc": "application/msword",
        "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xls": "application/vnd.ms-excel",
        "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "tgs": "application/x-tgsticker",
        "gia": "application/octet-stream",
        "gil": "application/octet-stream",
    }
    return types.get(ext, f"file/{ext}" if ext else "unknown")


ALLOWED_EXTENSIONS = {
    "png", "jpg", "jpeg", "heif", "heic", "gif", "webp", "bmp", "svg",
    "mp4", "mov", "avi", "mkv", "webm",
    "mp3", "wav", "ogg", "flac", "aac",
    "py", "sh", "go", "swift", "ts", "tsx", "jsx", "java", "kt",
    "c", "h", "cpp", "hpp", "cs", "rb", "php", "rs", "lua", "dart",
    "sql", "r", "scala", "pl",
    "txt", "json", "xml", "html", "css", "js", "md", "csv",
    "log", "cfg", "ini", "yaml", "yml", "toml",
    "zip", "rar", "7z", "tar", "gz", "skill",
    "apk", "ipa", "pdf", "doc", "docx", "xls", "xlsx", "pptx",
    "tgs", "gia", "gil",
}



def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/Uploader-{uid}"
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
class Uploader(loader.Module):
    """Upload files to tmpfiles.org, gofile.io, filebin.net, qurl.sh, pomf.lain.la or qu.ax"""

    strings = {
        "name": "Uploader",
        "help": (
            "<b>Uploader</b>\n"
            "<blockquote>"
            "<code>{prefix}upl</code> - reply to photo/video/file/album to upload"
            "</blockquote>\n"
            "<b>Supported formats:</b>\n"
            "<blockquote>"
            "Images: png, jpeg, jpg, heif, heic, gif, webp, bmp, svg\n"
            "Video: mp4, mov, avi, mkv, webm\n"
            "Audio: mp3, wav, ogg, flac, aac\n"
            "Text: py, sh, go, swift, ts, tsx, jsx, java, kt, c, h, cpp, hpp, cs, rb, php, rs, lua, dart, sql, r, scala, pl, txt, json, xml, html, css, js, md, csv, log, cfg, ini, yaml, yml, toml\n"
            "Archives: zip, rar, 7z, tar, gz, skill\n"
            "Docs: pdf, doc, docx, xls, xlsx, pptx\n"
            "Other: apk, ipa, tgs, gia, gil"
            "</blockquote>"
        ),
        "no_reply": (
            "<b>No reply</b>\n"
            "<blockquote>Reply to a photo, video or file</blockquote>"
        ),
        "unsupported": (
            "<b>Unsupported format</b>\n"
            "<blockquote>"
            "Use <code>{prefix}upl</code> without args to see supported formats"
            "</blockquote>"
        ),
        "too_large": (
            "<b>File too large</b>\n"
            "<blockquote>"
            "Max allowed size: 512 MB\n"
            "File size: <code>{size}</code>"
            "</blockquote>"
        ),
        "downloading": (
            "<b>Downloading</b>\n"
            "<blockquote><code>{time}</code></blockquote>"
        ),
        "choose_host": "<b>Choose a host</b>\n<blockquote><code>{name}</code> · {size}</blockquote>",
        "btn_copy": "Copy",
        "uploading": (
            "<b>Uploading to {host}</b>\n"
            "<blockquote><code>{time}</code></blockquote>"
        ),
        "done": "<b>Uploaded</b> · {host} · {total_time}\n<blockquote><a href=\"{url}\">{name}</a>\n{size} · <code>{type}</code>\nDownload {dl_time} · Upload {ul_time}</blockquote>{link}",
        "rejected": "File rejected. Try another host.",
        "upload_fail": (
            "<b>Upload failed</b>\n"
            "<blockquote><code>{error}</code></blockquote>"
        ),
        "download_fail": (
            "<b>Download failed</b>\n"
            "<blockquote><code>{error}</code></blockquote>"
        ),
        "killed": "<b>Upload cancelled</b>",
        "missing": "File or curl not found",
        "timeout": "Upload timed out",
        "kill_stale": "Transfer is already finished or cancelled",
        "album_choose": (
            "<b>Album detected</b>\n"
            "<blockquote>Files in album: <code>{count}</code></blockquote>\n"
            "<b>What to upload?</b>"
        ),
        "btn_album_all": "Whole album (.tar.gz)",
        "btn_album_one": "Only replied",
        "btn_close": "Close",
        "expired": "Local copy expired. Run {prefix}upl again.",
        "btn_back": "Back",
        "btn_tmpfiles": "tmpfiles.org (1h)",
        "btn_gofile": "gofile.io",
        "btn_filebin": "filebin.net",
        "btn_qurl": "qurl.sh (24h)",
        "btn_pomf": "pomf.lain.la",
        "btn_quax": "qu.ax",
        "btn_kill": "Kill",
    }

    strings_ru = {
        "help": (
            "<b>Uploader</b>\n"
            "<blockquote>"
            "<code>{prefix}upl</code> - реплай на фото/видео/файл/альбом для загрузки"
            "</blockquote>\n"
            "<b>Поддерживаемые форматы:</b>\n"
            "<blockquote>"
            "Изображения: png, jpeg, jpg, heif, heic, gif, webp, bmp, svg\n"
            "Видео: mp4, mov, avi, mkv, webm\n"
            "Аудио: mp3, wav, ogg, flac, aac\n"
            "Текст: py, sh, go, swift, ts, tsx, jsx, java, kt, c, h, cpp, hpp, cs, rb, php, rs, lua, dart, sql, r, scala, pl, txt, json, xml, html, css, js, md, csv, log, cfg, ini, yaml, yml, toml\n"
            "Архивы: zip, rar, 7z, tar, gz, skill\n"
            "Документы: pdf, doc, docx, xls, xlsx, pptx\n"
            "Другое: apk, ipa, tgs, gia, gil"
            "</blockquote>"
        ),
        "no_reply": (
            "<b>Нет реплая</b>\n"
            "<blockquote>Ответьте на фото, видео или файл</blockquote>"
        ),
        "unsupported": (
            "<b>Неподдерживаемый формат</b>\n"
            "<blockquote>"
            "Используйте <code>{prefix}upl</code> без аргументов для списка форматов"
            "</blockquote>"
        ),
        "too_large": (
            "<b>Файл слишком большой</b>\n"
            "<blockquote>"
            "Максимальный размер: 512 МБ\n"
            "Размер файла: <code>{size}</code>"
            "</blockquote>"
        ),
        "downloading": (
            "<b>Скачивание</b>\n"
            "<blockquote><code>{time}</code></blockquote>"
        ),
        "choose_host": "<b>Выберите хостинг</b>\n<blockquote><code>{name}</code> · {size}</blockquote>",
        "btn_copy": "Скопировать",
        "uploading": (
            "<b>Загрузка на {host}</b>\n"
            "<blockquote><code>{time}</code></blockquote>"
        ),
        "done": "<b>Загружено</b> · {host} · {total_time}\n<blockquote><a href=\"{url}\">{name}</a>\n{size} · <code>{type}</code>\nСкачано за {dl_time} · Загружено за {ul_time}</blockquote>{link}",
        "rejected": "Файл отклонён. Выберите другой хостинг.",
        "upload_fail": (
            "<b>Ошибка загрузки</b>\n"
            "<blockquote><code>{error}</code></blockquote>"
        ),
        "download_fail": (
            "<b>Ошибка скачивания</b>\n"
            "<blockquote><code>{error}</code></blockquote>"
        ),
        "killed": "<b>Загрузка отменена</b>",
        "missing": "Не найден файл или curl",
        "timeout": "Истекло время загрузки",
        "kill_stale": "Загрузка уже завершена или отменена",
        "album_choose": (
            "<b>Обнаружен альбом</b>\n"
            "<blockquote>Файлов в альбоме: <code>{count}</code></blockquote>\n"
            "<b>Что загрузить?</b>"
        ),
        "btn_album_all": "Весь альбом (.tar.gz)",
        "btn_album_one": "Только реплай",
        "btn_close": "Закрыть",
        "expired": "Локальная копия удалена. Повторите {prefix}upl.",
        "btn_back": "Назад",
        "btn_tmpfiles": "tmpfiles.org (1h)",
        "btn_gofile": "gofile.io",
        "btn_filebin": "filebin.net",
        "btn_qurl": "qurl.sh (24h)",
        "btn_pomf": "pomf.lain.la",
        "btn_quax": "qu.ax",
        "btn_kill": "Kill",
    }

    def __init__(self):
        self._jobs = {}
        self._stopping = set()
        self._pending_files = {}
        self._expiry = {}
        self._albums = {}

    def _s(self, key, **kwargs):
        prefix = self.get_prefix()
        text = self.strings.get(key, "")
        try:
            return text.format(prefix=prefix, **kwargs)
        except (KeyError, IndexError):
            return text

    def _get_filename(self, media):
        attrs = getattr(media, "attributes", []) or []
        for attr in attrs:
            name = getattr(attr, "file_name", None)
            if name:
                return name
        if hasattr(media, "mime_type"):
            mime = media.mime_type or ""
            ext_map = {
                "image/png": "file.png",
                "image/jpeg": "file.jpg",
                "image/heif": "file.heif",
                "image/heic": "file.heic",
                "image/gif": "file.gif",
                "image/webp": "file.webp",
                "image/bmp": "file.bmp",
                "image/svg+xml": "file.svg",
                "video/mp4": "file.mp4",
                "video/quicktime": "file.mov",
                "video/x-msvideo": "file.avi",
                "video/x-matroska": "file.mkv",
                "video/webm": "file.webm",
                "audio/mpeg": "file.mp3",
                "audio/wav": "file.wav",
                "audio/x-wav": "file.wav",
                "audio/ogg": "file.ogg",
                "audio/flac": "file.flac",
                "audio/aac": "file.aac",
                "text/x-python": "file.py",
                "text/x-shellscript": "file.sh",
                "text/plain": "file.txt",
                "application/json": "file.json",
                "text/xml": "file.xml",
                "text/html": "file.html",
                "text/css": "file.css",
                "text/javascript": "file.js",
                "text/markdown": "file.md",
                "text/csv": "file.csv",
                "application/zip": "file.zip",
                "application/x-rar": "file.rar",
                "application/x-7z-compressed": "file.7z",
                "application/x-tar": "file.tar",
                "application/gzip": "file.gz",
                "application/pdf": "file.pdf",
                "application/vnd.android.package-archive": "file.apk",
                "application/x-tgsticker": "file.tgs",
            }
            if mime in ext_map:
                return ext_map[mime]
        return "file"

    def _get_extension(self, filename):
        if "." in filename:
            return filename.rsplit(".", 1)[-1].lower()
        return ""

    def _get_file_size(self, media):
        doc = getattr(media, "document", None)
        if doc and hasattr(doc, "size"):
            return doc.size
        if hasattr(media, "size") and isinstance(getattr(media, "size"), int):
            return media.size
        photo = getattr(media, "photo", None)
        if photo:
            sizes = getattr(photo, "sizes", []) or []
            for s in reversed(sizes):
                sz = getattr(s, "size", None)
                if isinstance(sz, int) and sz > 0:
                    return sz
        return None

    def _make_curl_args(self, host, tmp_path):
        args = [
            "curl", "-sSL", "--connect-timeout", "12", "--max-time", "120",
            "-A", UA, "-w", "\n%{http_code}",
        ]
        if host == "filebin":
            name = quote(os.path.basename(tmp_path), safe="")
            endpoint = f"https://filebin.net/{secrets.token_hex(14)}/{name}"
            return args + ["-H", "Content-Type: application/octet-stream", "--data-binary", f"@{tmp_path}", endpoint]
        if host == "qurl":
            return args + [
                "-H", "X-Format: json", "-H", "X-TTL: 1d", "-H", "X-Downloads: 100",
                "-T", tmp_path, "https://qurl.sh/" + quote(os.path.basename(tmp_path), safe=""),
            ]
        field, endpoint = {
            "tmpfiles": ("file", "https://tmpfiles.org/api/v1/upload"),
            "gofile": ("file", "https://upload.gofile.io/uploadfile"),
            "pomf": ("files[]", "https://pomf.lain.la/upload.php?output=text"),
            "quax": ("files[]", "https://qu.ax/upload.php"),
        }[host]
        return args + ["-F", f"{field}=@{tmp_path}", endpoint]

    def _cancel_expiry(self, uid):
        handle = self._expiry.pop(uid, None)
        if handle:
            handle.cancel()

    def _keep_file(self, uid):
        self._cancel_expiry(uid)
        self._expiry[uid] = asyncio.get_running_loop().call_later(900, self._discard, uid)

    def _discard(self, uid):
        self._cancel_expiry(uid)
        self._albums.pop(uid, None)
        data = self._pending_files.pop(uid, None)
        if data:
            _remove_file(data[0])

    async def _stop(self, uid):
        task = self._jobs.get(uid)
        if task:
            if uid not in self._stopping:
                self._stopping.add(uid)
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            if self._jobs.get(uid) is task:
                self._jobs.pop(uid)
            self._stopping.discard(uid)
        self._discard(uid)

    async def on_unload(self):
        try:
            await asyncio.gather(*(self._stop(uid) for uid in set(self._jobs) | set(self._pending_files)))
            self._albums.clear()
        finally:
            if getattr(self, "_tmp_uid", None):
                await asyncio.to_thread(_reset_tmp, self._tmp_uid)

    async def _cb_close(self, call: InlineCall, uid=None):
        if uid is not None:
            await self._stop(uid)
        await call.delete()

    async def _cb_kill(self, call: InlineCall, uid, run):
        task = self._jobs.get(uid)
        if uid in self._stopping or not task or task.done() or task.get_name() != run:
            await call.answer(self._s("kill_stale"))
            return
        await self._stop(uid)
        await self._edit_rich(call, self._s("killed"), reply_markup=self._close_rows())

    def _launch(self, uid, operation, *args):
        if uid in self._jobs or uid in self._stopping:
            return

        self._cancel_expiry(uid)

        async def execute():
            try:
                await operation(*args)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._discard(uid)
                logger.warning("Uploader transfer failed: %s", type(exc).__name__)
            finally:
                self._jobs.pop(uid, None)
                if uid in self._pending_files and uid not in self._stopping:
                    self._keep_file(uid)

        self._jobs[uid] = asyncio.create_task(execute(), name=secrets.token_hex(12))

    async def _transfer(self, form, uid, operation, host=None):
        start = time.monotonic()
        buttons = [[{
            "text": self.strings["btn_kill"], "callback": self._cb_kill,
            "args": (uid, asyncio.current_task().get_name()), "style": "danger",
        }]]

        async def update():
            elapsed = _format_time(time.monotonic() - start)
            text = self._s("uploading", host=host, time=elapsed) if host else self._s("downloading", time=elapsed)
            return await self._edit_rich(form, text, reply_markup=buttons)

        async def timer():
            while True:
                await asyncio.sleep(1.7)
                try:
                    await update()
                except Exception:
                    return

        if await update() is False or uid in self._stopping:
            self._discard(uid)
            raise asyncio.CancelledError
        progress = asyncio.create_task(timer())
        try:
            result = await operation()
            if uid in self._stopping:
                raise asyncio.CancelledError
            return result, time.monotonic() - start
        finally:
            progress.cancel()
            await asyncio.gather(progress, return_exceptions=True)

    async def _show_hosts(self, call, uid, filename, size):
        buttons = [
            {"text": self.strings[prov["btn"]], "callback": self._cb_upload, "args": (uid, key)}
            for key, prov in PROVIDERS.items()
            if _available(key, filename, size)
        ]
        rows = [buttons[i:i + 2] for i in range(0, len(buttons), 2)]
        rows.append([{"text": self.strings["btn_close"], "callback": self._cb_close, "args": (uid,), "style": "danger"}])
        await self._edit_rich(
            call, self._s("choose_host", name=_escape(filename), size=_format_bytes(size)),
            reply_markup=rows,
        )

    def _return_rows(self, uid):
        return [[
            {"text": self.strings["btn_back"], "callback": self._cb_back, "args": (uid,)},
            {"text": self.strings["btn_close"], "callback": self._cb_close, "args": (uid,), "style": "danger"},
        ]]

    async def _cb_back(self, call: InlineCall, uid):
        if uid in self._jobs or uid in self._stopping:
            return
        data = self._pending_files.get(uid)
        if not data or not os.path.isfile(data[0]):
            self._discard(uid)
            await call.answer(self._s("expired"), show_alert=True)
            return
        self._keep_file(uid)
        await self._show_hosts(call, uid, data[1], data[3])

    async def _cb_upload(self, call: InlineCall, uid, host):
        data = self._pending_files.get(uid)
        if not data:
            await call.answer(self._s("expired"), show_alert=True)
        elif _available(host, data[1], data[3]):
            self._launch(uid, self._do_upload, call, uid, *data, host)

    async def _curl(self, host, path):
        launch = asyncio.create_task(asyncio.create_subprocess_exec(
            *self._make_curl_args(host, path), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        ))
        proc = None
        try:
            proc = await asyncio.shield(launch)
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=130)
        finally:
            if proc is None and not launch.cancelled():
                proc = await launch
            if proc is not None and proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
                await proc.communicate()
        response, _, status = out.decode("utf-8", errors="replace").rpartition("\n")
        if proc.returncode == 28:
            raise asyncio.TimeoutError
        if proc.returncode:
            raise ValueError(f"curl {proc.returncode}")
        if not status.startswith("2"):
            reason = ""
            if status in {"400", "413", "415", "422"} or "File not permitted" in response:
                reason = " · " + self._s("rejected")
            raise ValueError(f"HTTP {status}{reason}")
        url = _parse_url(host, response)
        if not url or not re.fullmatch(r'https://[^\s<>"]+', url):
            raise ValueError(f"HTTP {status} · {self._s('rejected')}")
        return url

    async def _do_upload(self, form, uid, tmp_path, filename, file_type, file_size, dl_elapsed, host):
        try:
            if not os.path.isfile(tmp_path):
                raise FileNotFoundError(tmp_path)
            url, elapsed = await self._transfer(
                form, uid, lambda: self._curl(host, tmp_path), PROVIDERS[host]["label"]
            )
        except FileNotFoundError:
            self._discard(uid)
            await self._edit_rich(form, self._s("upload_fail", error=self._s("missing")), reply_markup=self._close_rows())
            return
        except Exception as exc:
            reason = self._s("timeout") if isinstance(exc, asyncio.TimeoutError) else _escape(str(exc)[:300])
            error = f"{PROVIDERS[host]['label']} · .{_escape(self._get_extension(filename))} · {reason}"
            await self._edit_rich(form, self._s("upload_fail", error=error), reply_markup=self._return_rows(uid))
            return
        rows = self._return_rows(uid)
        link = ""
        if len(url) <= 256:
            rows[0].insert(1, {"text": self.strings["btn_copy"], "copy": url})
        else:
            link = f"\n<code>{_escape(url)}</code>"
        await self._edit_rich(form, self._s(
            "done", url=escape_attribute(url), name=_escape(filename), type=_escape(file_type),
            host=_escape(PROVIDERS[host]["label"]), link=link,
            size=_format_bytes(file_size), dl_time=_format_time(dl_elapsed), ul_time=_format_time(elapsed),
            total_time=_format_time(dl_elapsed + elapsed),
        ), reply_markup=rows)

    async def _get_album_messages(self, chat_id, message_id, grouped_id):
        album_messages = []
        async for msg in self._client.iter_messages(chat_id, max_id=message_id + 15, limit=30):
            if msg.grouped_id == grouped_id and msg.media and not isinstance(msg.media, MessageMediaWebPage):
                album_messages.append(msg)
        return sorted(album_messages, key=lambda m: m.id)

    def _close_rows(self):
        return [[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]]

    async def _reject(self, text, message=None, call=None):
        if call is not None:
            await self._edit_rich(call, text, reply_markup=self._close_rows())
            return
        await self._form_rich(
            text=text,
            message=message,
            reply_markup=self._close_rows(),
            silent=True,
        )

    async def _build_archive(self, album, tmp_path):
        work = _tmp_job(self._tmp, "album")
        try:
            names = []
            for i, m in enumerate(album, 1):
                if m.photo:
                    name = "photo.jpg"
                else:
                    media = m.media
                    name = self._get_filename(getattr(media, "document", None) or media)
                name = f"{i:02d}_{os.path.basename(name)}"
                path = _tmp_file(work, name)
                await m.download_media(file=path)
                names.append((name, path))

            stop = threading.Event()

            class Reader:
                def __init__(self, source):
                    self.source = source

                def read(self, size):
                    if stop.is_set():
                        raise InterruptedError
                    return self.source.read(size)

            def _pack():
                with tarfile.open(tmp_path, "w:gz") as tar:
                    for n, path in names:
                        with open(path, "rb") as source:
                            tar.addfile(tar.gettarinfo(fileobj=source, arcname=n), Reader(source))

            worker = asyncio.create_task(asyncio.to_thread(_pack))
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError:
                stop.set()
                await asyncio.gather(worker, return_exceptions=True)
                raise
        finally:
            shutil.rmtree(work, ignore_errors=True)

    async def _download_flow(self, form, filename, file_type, fetch, uid):
        tmp_path = _tmp_file(self._tmp, _safe_name(filename))
        try:
            _, elapsed = await self._transfer(form, uid, lambda: fetch(tmp_path))
            size = os.path.getsize(tmp_path)
            if size > MAX_FILE_SIZE:
                await self._edit_rich(form, self._s("too_large", size=_format_bytes(size)), reply_markup=self._close_rows())
                return
            self._pending_files[uid] = (tmp_path, filename, file_type, size, elapsed)
            await self._show_hosts(form, uid, filename, size)
        except Exception as exc:
            self._pending_files.pop(uid, None)
            await self._edit_rich(form, self._s("download_fail", error=_escape(str(exc)[:300])), reply_markup=self._close_rows())
        finally:
            if uid not in self._pending_files:
                _remove_file(tmp_path)

    async def _process_single(self, reply, message=None, call=None):
        media = reply.media
        doc = getattr(media, "document", None) or media
        filename = self._get_filename(doc)
        ext = self._get_extension(filename)

        if hasattr(media, "photo") or type(media).__name__ == "MessageMediaPhoto":
            ext = "jpg"
            filename = "photo.jpg"

        if ext not in ALLOWED_EXTENSIONS:
            await self._reject(self._s("unsupported"), message, call)
            return

        file_size_meta = self._get_file_size(media)
        if file_size_meta is not None and file_size_meta > MAX_FILE_SIZE:
            await self._reject(self._s("too_large", size=_format_bytes(file_size_meta)), message, call)
            return

        file_type = _detect_type(filename)

        uid = secrets.token_hex(12)
        form = call or await self._form_rich(
            text=self._s("downloading", time="0.00s"), message=message, silent=True, force_me=True,
            reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "args": (uid,)}]],
        )
        if not form:
            return

        async def _fetch(path):
            await reply.download_media(file=path)

        self._launch(uid, self._download_flow, form, filename, file_type, _fetch, uid)

    async def _process_album(self, album, call):
        total = 0
        for m in album:
            size = self._get_file_size(m.media)
            if size:
                total += size
        if total > MAX_FILE_SIZE:
            await self._reject(self._s("too_large", size=_format_bytes(total)), call=call)
            return

        async def _fetch(path):
            await self._build_archive(album, path)

        uid = secrets.token_hex(12)
        self._launch(uid, self._download_flow, call, "album.tar.gz", _detect_type("album.tar.gz"), _fetch, uid)

    async def _cb_album_all(self, call: InlineCall, uid):
        data = self._albums.pop(uid, None)
        if not data:
            await self._reject(self._s("upload_fail", error="album not found"), call=call)
            return
        await self._process_album(data[1], call)

    async def _cb_album_one(self, call: InlineCall, uid):
        data = self._albums.pop(uid, None)
        if not data:
            await self._reject(self._s("upload_fail", error="album not found"), call=call)
            return
        await self._process_single(data[0], call=call)

    @loader.command(
        ru_doc="Реплай на фото/видео/файл/альбом - загрузить на tmpfiles.org, gofile.io, filebin.net, qurl.sh, pomf.lain.la или qu.ax",
        en_doc="Reply to photo/video/file/album - upload to tmpfiles.org, gofile.io, filebin.net, qurl.sh, pomf.lain.la or qu.ax",
    )
    async def upl(self, message):
        """Reply to photo/video/file/album - upload to tmpfiles.org, gofile.io, filebin.net, qurl.sh, pomf.lain.la or qu.ax"""
        reply = await message.get_reply_message()

        if not reply or not reply.media:
            await self._reject(self._s("no_reply"), message)
            return

        if reply.grouped_id:
            try:
                album = await self._get_album_messages(reply.chat_id, reply.id, reply.grouped_id)
            except Exception:
                album = []
            if len(album) > 1:
                uid = secrets.token_hex(12)
                self._albums[uid] = (reply, album)
                await self._form_rich(
                    text=self._s("album_choose", count=len(album)),
                    message=message,
                    reply_markup=[
                        [
                            {
                                "text": self.strings["btn_album_all"],
                                "callback": self._cb_album_all,
                                "args": (uid,),
                                "style": "primary",
                            },
                            {
                                "text": self.strings["btn_album_one"],
                                "callback": self._cb_album_one,
                                "args": (uid,),
                                "style": "primary",
                            },
                        ],
                        [{"text": self.strings["btn_close"], "callback": self._cb_close, "args": (uid,), "style": "danger"}],
                    ],
                    silent=True, force_me=True,
                )
                return

        await self._process_single(reply, message=message)

    async def client_ready(self, client, db):
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)

    @staticmethod
    def _rich_message(text):
        return InputRichMessageHTML(_rich_html(text), noautolink=True)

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
                elif "copy" in button:
                    kind, key, value = "copy_text", "text", button["copy"]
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
        rich = InputRichMessageHTML(self._rich_message(text).html + "".join(controls), noautolink=True)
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
