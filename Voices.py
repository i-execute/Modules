# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 0, 12)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Voices/MetaBanner.jpeg
# pallet = #455989

import secrets
import os
import io
import logging
import asyncio
import shutil
import mimetypes

from telethon.tl.types import Message, DocumentAttributeAudio
from .. import loader, utils

logger = logging.getLogger(__name__)

E_GEAR = '<tg-emoji emoji-id=5258511597898340942>😵</tg-emoji>'
E_MIC = '<tg-emoji emoji-id=5255888339248125403>😎</tg-emoji>'
E_ERR = '<tg-emoji emoji-id=5258084738278658226>😠</tg-emoji>'


def _log(tag: str, msg: str):
    logger.info(f"[Voices][{tag}] {msg}")


def _get_ext(reply) -> str:
    try:
        doc = getattr(reply.media, "document", None)
        if doc and doc.mime_type:
            ext = mimetypes.guess_extension(doc.mime_type)
            if ext:
                return ext.lstrip(".")
    except Exception:
        pass
    if reply.video or reply.video_note:
        return "mp4"
    if reply.audio:
        return "mp3"
    if reply.voice:
        return "ogg"
    return "bin"



def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/Voices-{uid}"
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
    import re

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
class Voices(loader.Module):
    """Convert video/video note to voice message"""

    strings = {
        "name": "Voices",
        "no_reply": "<b>Reply to a video or video note</b>",
        "no_reply_prem": f"{E_ERR} <b>Reply to a video or video note</b>",
        "processing": "<b>Processing...</b>",
        "processing_prem": f"{E_GEAR} <b>Processing...</b>",
        "converting": "<b>Converting to voice...</b>",
        "converting_prem": f"{E_GEAR} <b>Converting to voice...</b>",
        "uploading": "<b>Uploading voice message...</b>",
        "uploading_prem": f"{E_GEAR} <b>Uploading voice message...</b>",
        "error": "<b>Error:</b> {msg}",
        "error_prem": f"{E_ERR} <b>Error:</b> {{msg}}",
        "download_error": "<b>Failed to download media</b>",
        "download_error_prem": f"{E_ERR} <b>Failed to download media</b>",
        "convert_error": "<b>Conversion failed</b>",
        "convert_error_prem": f"{E_ERR} <b>Conversion failed</b>",
    }

    strings_ru = {
        "no_reply": "<b>Ответь на видео или кружок</b>",
        "no_reply_prem": f"{E_ERR} <b>Ответь на видео или кружок</b>",
        "processing": "<b>Обработка...</b>",
        "processing_prem": f"{E_GEAR} <b>Обработка...</b>",
        "converting": "<b>Конвертирую в голосовое...</b>",
        "converting_prem": f"{E_GEAR} <b>Конвертирую в голосовое...</b>",
        "uploading": "<b>Загружаю голосовое сообщение...</b>",
        "uploading_prem": f"{E_GEAR} <b>Загружаю голосовое сообщение...</b>",
        "error": "<b>Ошибка:</b> {msg}",
        "error_prem": f"{E_ERR} <b>Ошибка:</b> {{msg}}",
        "download_error": "<b>Не удалось скачать медиа</b>",
        "download_error_prem": f"{E_ERR} <b>Не удалось скачать медиа</b>",
        "convert_error": "<b>Ошибка конвертации</b>",
        "convert_error_prem": f"{E_ERR} <b>Ошибка конвертации</b>",
    }

    def __init__(self):
        self._tmp = None
        self._me_id = None
        self._premium = None

    def _mk_tmp_dir(self):
        if not self._tmp:
            return None
        os.makedirs(self._tmp, exist_ok=True)
        return self._tmp

    async def _send_ui(self, chat_id, text, reply_to=None):
        markup = _rich_html(text)
        if getattr(getattr(self._client, "feroku_me", None), "premium", False):
            return await self._client.send_rich_message(chat_id, html=markup, reply_to=reply_to)
        if chat_id == "me":
            chat_id = self._client.tg_id
        return await self.inline.form(message=chat_id, text=text, rich_message=markup, reply_to=reply_to, silent=True)

    async def client_ready(self, client, db):
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)
        self._client = client
        self._db = db
        me = await client.get_me()
        self._me_id = me.id
        self._premium = getattr(me, "premium", False)

    async def on_unload(self):
        if getattr(self, "_tmp_uid", None):
            await asyncio.to_thread(_reset_tmp, self._tmp_uid)

    def _s(self, key, **kwargs):
        if self._premium:
            prem_key = f"{key}_prem"
            try:
                val = self.strings(prem_key)
                if val and "Unknown string" not in val:
                    return val.format(**kwargs) if kwargs else val
            except Exception:
                pass
        base = self.strings(key)
        return base.format(**kwargs) if kwargs else base

    async def _is_forum_chat(self, message):
        try:
            chat = await message.get_chat()
            return getattr(chat, "forum", False)
        except Exception:
            return False

    def _get_topic_id(self, message):
        reply_to = getattr(message, "reply_to", None)
        if reply_to:
            top_id = getattr(reply_to, "reply_to_top_id", None)
            if top_id:
                return top_id
            msg_id = getattr(reply_to, "reply_to_msg_id", None)
            if msg_id and getattr(reply_to, "forum_topic", False):
                return msg_id
        return None

    async def _convert_to_voice(self, input_path: str, output_path: str) -> bool:
        try:
            proc = await asyncio.create_subprocess_exec(
                "ffmpeg",
                "-hide_banner",
                "-loglevel", "error",
                "-y",
                "-i", input_path,
                "-vn",
                "-ac", "1",
                "-c:a", "libopus",
                "-b:a", "64k",
                output_path,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=120)

            if proc.returncode != 0:
                _log("CONVERT", f"ffmpeg failed: {stderr.decode()}")
                return False

            if not os.path.exists(output_path) or os.path.getsize(output_path) == 0:
                _log("CONVERT", "Output file is empty or does not exist")
                return False

            return True
        except asyncio.TimeoutError:
            _log("CONVERT", "Conversion timeout")
            return False
        except FileNotFoundError:
            _log("CONVERT", "ffmpeg not found")
            return False
        except Exception as e:
            _log("CONVERT", f"Exception: {e}")
            return False

    async def _get_audio_duration(self, filepath: str) -> int:
        try:
            proc = await asyncio.create_subprocess_exec(
                "ffprobe",
                "-v", "error",
                "-show_entries", "format=duration",
                "-of", "default=noprint_wrappers=1:nokey=1",
                filepath,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=10)
            return int(float(stdout.decode().strip()))
        except Exception:
            return 0

    async def _safe_edit(self, msg, text: str):
        try:
            await utils.answer(msg, rich_message=_rich_html(text))
        except Exception:
            pass

    @loader.command(
        ru_doc="Конвертировать видео/кружок/аудио в голосовое (реплай)",
        en_doc="Convert video/circle/audio to voice (reply)",
    )
    async def vtv(self, message: Message):
        """Convert video/circle/audio to voice (reply)"""
        reply = await message.get_reply_message()

        if not reply or not (reply.video or reply.video_note or reply.voice or reply.audio):
            await utils.answer(message, rich_message=_rich_html(self._s("no_reply")))
            return

        is_forum = await self._is_forum_chat(message)
        topic_id = self._get_topic_id(message) if is_forum else None

        progress = self._s("processing")
        status = await utils.answer(
            message, progress,
            rich_message=_rich_html(progress),
        ) or message

        work_dir = _tmp_job(self._mk_tmp_dir())
        ext = _get_ext(reply)
        input_file = _tmp_file(work_dir, f"input.{ext}")
        output_file = _tmp_file(work_dir, "voice.ogg")

        try:
            try:
                path = await reply.download_media(input_file)
                if not path:
                    raise RuntimeError("download_media returned None")
                input_file = path
            except Exception as e:
                _log("DOWNLOAD", f"Failed: {e}")
                await self._safe_edit(status, self._s("download_error"))
                return

            if not os.path.exists(input_file) or os.path.getsize(input_file) == 0:
                await self._safe_edit(status, self._s("download_error"))
                return

            await self._safe_edit(status, self._s("converting"))

            if not await self._convert_to_voice(input_file, output_file):
                await self._safe_edit(status, self._s("convert_error"))
                return

            duration = await self._get_audio_duration(output_file)

            await self._safe_edit(status, self._s("uploading"))

            with open(output_file, "rb") as f:
                voice_buf = io.BytesIO(f.read())
            voice_buf.name = "voice.ogg"

            try:
                await status.delete()
            except Exception:
                pass

            await self._client.send_file(
                message.chat_id,
                voice_buf,
                voice_note=True,
                attributes=[
                    DocumentAttributeAudio(
                        duration=duration,
                        voice=True,
                    )
                ],
                reply_to=topic_id if (is_forum and topic_id) else None,
            )

            _log("VTV", f"Voice sent: {duration}s")

        except Exception as e:
            _log("VTV", f"Error: {e}")
            try:
                await self._send_ui(message.chat_id, self._s("error", msg=utils.escape_html(str(e)[:200])), reply_to=topic_id if (is_forum and topic_id) else None)
            except Exception:
                pass
        finally:
            if os.path.exists(work_dir):
                shutil.rmtree(work_dir, ignore_errors=True)
