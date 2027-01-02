__version__ = (1, 1, 3)
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/ChatExport/MetaBanner.jpeg
# pallet = #2e5385

import asyncio
import base64
import json
import mimetypes
import os
import re
import secrets
import shutil
import time
import zipfile
from html import escape as escape_attribute
from pathlib import Path

from rlottie_python import LottieAnimation
from PIL import Image
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest, GetCustomEmojiDocumentsRequest
from telethon.tl.types import InputRichMessageHTML
from .. import loader, utils


def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/ChatExport-{uid}"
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


def _json_value(value):
    if isinstance(value, bytes):
        return {"base64": base64.b64encode(value).decode()}
    if isinstance(value, dict):
        return {k: _json_value(v) for k, v in value.items() if k not in ("access_hash", "file_reference") and v is not None}
    if isinstance(value, (list, tuple)):
        return [_json_value(v) for v in value]
    if isinstance(value, int) and not isinstance(value, bool) and abs(value) >= 2**53:
        return str(value)
    return value


def _attachments(value):
    if isinstance(value, (rich_types.Photo, rich_types.Document)):
        yield value
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _attachments(item)
    elif hasattr(value, "to_dict"):
        for key, child in vars(value).items():
            if not key.startswith("_"):
                yield from _attachments(child)


def _file_kind(item):
    if isinstance(item, rich_types.Photo):
        return "photos", ".jpg"
    mime = item.mime_type or ""
    attrs = {type(a).__name__: a for a in item.attributes}
    name = getattr(attrs.get("DocumentAttributeFilename"), "file_name", "")
    ext = Path(name).suffix.lower()
    if not re.fullmatch(r"\.[a-z0-9]{1,12}", ext):
        ext = mimetypes.guess_extension(mime) or ".bin"
    if "DocumentAttributeSticker" in attrs or "DocumentAttributeCustomEmoji" in attrs:
        return "stickers", {"application/x-tgsticker": ".tgs", "video/webm": ".webm", "image/webp": ".webp"}.get(mime, ext)
    if getattr(attrs.get("DocumentAttributeAudio"), "voice", False):
        return "voice", ".ogg"
    if getattr(attrs.get("DocumentAttributeVideo"), "round_message", False):
        return "video_notes", ext
    if "DocumentAttributeAnimated" in attrs or mime == "image/gif":
        return "animations", ext
    return {"video": "videos", "audio": "audio", "image": "images"}.get(mime.split("/")[0], "documents"), ext


async def _disk(fn, *args):
    task = asyncio.create_task(asyncio.to_thread(fn, *args))
    try:
        return await asyncio.shield(task)
    finally:
        await asyncio.gather(task, return_exceptions=True)


def _archive_file(archive, item, path):
    folder, ext = _file_kind(item)
    if folder == "stickers" and ext == ".tgs":
        animation = LottieAnimation.from_tgs(path)
        frames = max(1, animation.lottie_animation_get_totalframe())
        with animation.render_pillow_frame(frame_num=frames // 2) as image:
            image.save(path + ".png", "PNG")
        path, ext = path + ".png", ".png"
    elif folder == "stickers" and ext == ".webp":
        try:
            with Image.open(path) as image:
                if not getattr(image, "is_animated", False):
                    image.save(path + ".png", "PNG")
                    path, ext = path + ".png", ".png"
        except OSError:
            pass
    member = f"{folder}/{item.id}{ext}"
    archive.write(path, member)
    return member


def _finish(archive, spool, offsets, work, chat_id):
    index = _tmp_file(work, "messages.json")
    text = _tmp_file(work, "messages.txt")
    with open(index, "w", encoding="utf-8") as out, open(text, "w", encoding="utf-8") as plain:
        out.write('{"chat_id":' + str(chat_id) + ',"messages":[')
        for i, offset in enumerate(reversed(offsets)):
            spool.seek(offset)
            line = spool.readline().decode()
            row = json.loads(line)
            out.write(("," if i else "") + line)
            plain.write(f'[{row["date"]}] #{row["id"]} · {row["sender_id"]}\n')
            if row["album_id"]:
                plain.write(f'album: {row["album_id"]}\n')
            if row["reply_to"]:
                plain.write(f'reply: {row["reply_to"]}\n')
            plain.write((row["text"] or row["type"]) + "\n")
            for ref in row["files"]:
                plain.write(f'{ref["id"]}: {ref["path"] or ref["error"]}\n')
            plain.write("\n")
        out.write("]}")
    for source, name in ((index, "messages.json"), (text, "messages.txt")):
        archive.write(source, name, compress_type=zipfile.ZIP_DEFLATED)


@loader.tds
class ChatExport(loader.Module):
    """Export chat history and attachments to ZIP."""

    strings = {
        "name": "ChatExport",
        "count": "Message count",
        "prompt": "Enter a positive number of messages",
        "choose": "Last <b>{}</b> messages · ZIP will be posted here",

        "here": "Current chat",
        "other": "Other chat",
        "input": "Chat ID or @username",
        "close": "Close",
        "usage": "Use <code>{0}exp 100</code> or reply with <code>{0}exp after</code>",
        "working": "Messages · <b>{}</b>\nFiles · <b>{}</b> · {}",
        "sending": "Sending ZIP to this chat",
        "done": "ZIP sent · <b>{}</b> messages · <b>{}</b> files",
        "missing": "Unavailable attachments: <b>{}</b>",
        "empty": "No messages in this range",
        "error": "Export failed · <code>{}</code>",
        "busy": "An export is already running",
        "private": "Export unavailable for protected chats",
        "large": "ZIP exceeds Telegram's file limit. Choose fewer messages.",
    }
    strings_ru = {
        "count": "Количество сообщений",
        "prompt": "Введите целое число сообщений больше нуля",
        "choose": "Последние сообщения · <b>{}</b>\nZIP будет отправлен в этот чат",

        "here": "Текущий чат",
        "other": "Другой чат",
        "input": "ID чата или @username",
        "close": "Закрыть",
        "usage": "Используйте <code>{0}exp 100</code> или ответьте на сообщение командой <code>{0}exp after</code>",
        "working": "Сообщения · <b>{}</b>\nФайлы · <b>{}</b> · {}",
        "sending": "Отправляю ZIP в этот чат",
        "done": "ZIP отправлен · сообщений <b>{}</b> · файлов <b>{}</b>",
        "missing": "Недоступных вложений: <b>{}</b>",
        "empty": "В этом диапазоне нет сообщений",
        "error": "Ошибка экспорта · <code>{}</code>",
        "busy": "Экспорт уже выполняется",
        "private": "В этом чате запрещено сохранение материалов",
        "large": "ZIP превышает лимит Telegram. Выберите меньше сообщений.",
    }

    async def client_ready(self, client, db):
        self._client = client
        me = await client.get_me()
        self._tmp_uid = getattr(client, "tg_id", None) or me.id
        self._limit = (4000 if getattr(me, "premium", False) else 2000) * 1024**2
        self._active = None
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)

    async def on_unload(self):
        if self._active:
            self._active.cancel()
            await asyncio.gather(self._active, return_exceptions=True)
        await asyncio.to_thread(_reset_tmp, self._tmp_uid)

    def _text(self, key, *args):
        return "<b>ChatExport</b>\n<blockquote>" + self.strings[key].format(*args) + "</blockquote>"

    @loader.command(
        ru_doc="Экспортировать последние N сообщений или сообщения после реплая в ZIP",
        en_doc="Export the last N messages or messages after a reply to ZIP",
    )
    async def exp(self, message):
        """Export the last N messages or messages after a reply to ZIP"""
        arg = utils.get_args_raw(message).strip().lower()
        reply = getattr(message, "reply_to", None)
        topic = None
        if getattr(reply, "forum_topic", False):
            topic = reply.reply_to_top_id or message.reply_to_msg_id
        after = arg == "after"
        if after and message.reply_to_msg_id:
            return await self._run(message, message.chat_id, None, message.id, topic, message.reply_to_msg_id)
        if arg and not re.fullmatch(r"[1-9][0-9]{0,8}", arg):
            return await utils.answer(message, rich_message=_rich_html(self._text("usage", escape_attribute(self.get_prefix()))))
        count = int(arg) if arg else None
        await self._form_rich(
            text=self._text("choose", count) if count else self._text("prompt"),
            message=message, force_me=True, silent=True,
            reply_markup=self._rows(message.chat_id, message.id, topic, count),
        )

    def _rows(self, origin, before, topic, count=None):
        rows = []
        if count:
            rows.append([
                {"text": self.strings["here"], "callback": self._current, "args": (origin, count, before, topic), "style": "primary"},
                {"text": self.strings["other"], "input": self.strings["input"], "handler": self._other, "args": (count, origin, before, topic)},
            ])
        rows.append([
            {"text": self.strings["count"], "input": self.strings["prompt"], "handler": self._count, "args": (origin, before, topic)},
            {"text": self.strings["close"], "action": "close", "style": "danger"},
        ])
        return rows

    async def _count(self, call, value, origin, before, topic):
        value = value.strip()
        count = int(value) if re.fullmatch(r"[1-9][0-9]{0,8}", value) else None
        text = self._text("choose", count) if count else self._text("prompt")
        await self._edit_rich(call, text, reply_markup=self._rows(origin, before, topic, count))

    async def _current(self, call, chat, count, before, topic):
        await self._run(call, chat, count, before, topic)

    async def _other(self, call, value, count, origin, before, topic):
        value = value.strip()
        target = int(value) if re.fullmatch(r"-?\d{1,20}", value) else value
        await self._run(call, target, count, before, topic, origin=origin)

    async def _run(self, target, chat, count, before, topic=None, after=0, origin=None):
        async def status(text, final=False):
            if after:
                await utils.answer(target, rich_message=_rich_html(text))
            else:
                rows = [[{"text": self.strings["close"], "action": "close"}]] if final else []
                await self._edit_rich(target, text, reply_markup=rows)

        if self._active:
            if after:
                await status(self._text("busy"))
            else:
                await target.answer(self.strings["busy"])
            return
        self._active = asyncio.current_task()
        work = None
        try:
            await status(self._text("working", f"0 / {count}" if count else "0", 0, "0 MB"))
            entity = await self._client.get_entity(chat)
            if getattr(entity, "noforwards", False):
                return await status(self._text("private"), True)
            cid = telethon_utils.get_peer_id(entity)
            opts = {"limit": count, "min_id": after}
            if origin is None or cid == origin:
                opts["max_id"] = before
                if topic:
                    opts["reply_to"] = topic
            work = _tmp_job(self._tmp)
            path = _tmp_file(work, "ChatExport.zip")
            total, files, missing = await self._build(entity, cid, opts, work, path, status)
            if not total:
                return await status(self._text("empty"), True)
            if os.path.getsize(path) > self._limit:
                return await status(self._text("large"), True)
            await status(self._text("sending"))
            text = self._text("done", total, files)
            if missing:
                text += "\n" + self.strings["missing"].format(missing)
            await self._client.send_file(origin if origin is not None else chat, path, reply_to=topic, caption=text, parse_mode="html", force_document=True)
            await status(text, True)
        except Exception as exc:
            await status(self._text("error", type(exc).__name__), True)
        finally:
            try:
                if work:
                    await _disk(shutil.rmtree, work, True)
            finally:
                self._active = None

    async def _build(self, entity, cid, opts, work, path, status):
        offsets = []
        stored = {}
        missing = 0
        last = time.monotonic()
        emoji = {}
        with zipfile.ZipFile(path, "w") as archive, open(_tmp_file(work, "index.jsonl"), "w+b") as spool:
            async def progress(current=0, total=0):
                nonlocal last
                if time.monotonic() - last < 3:
                    return
                last = time.monotonic()
                limit = opts.get("limit")
                collected = f"{len(offsets)} / {limit}" if limit else str(len(offsets))
                size = (archive.fp.tell() + current) / 1024**2
                try:
                    await status(self._text("working", collected, len(stored), f"{size:.1f} MB"))
                except Exception:
                    pass

            async for msg in self._client.iter_messages(entity, **opts):
                await progress()
                raw = msg.to_dict()
                rich = getattr(msg, "rich_message", None) or getattr(getattr(msg, "media", None), "rich_message", None)
                text = getattr(msg, "message", "") or ""
                if rich:
                    try:
                        from ..utils.rich import to_text
                        text = to_text(rich, sep="\n") or text
                    except Exception:
                        pass
                row = {
                    "id": msg.id, "date": msg.date.isoformat(), "sender_id": msg.sender_id,
                    "reply_to": getattr(msg, "reply_to_msg_id", None),
                    "album_id": str(msg.grouped_id) if getattr(msg, "grouped_id", None) else None,
                    "text": text, "type": (raw.get("action") or raw.get("media") or raw).get("_"),
                    "files": [], "telegram": _json_value(raw),
                }
                sources = [getattr(msg, key, None) for key in ("media", "action", "rich_message", "reply_to")]
                ids = {e.document_id for e in getattr(msg, "entities", None) or [] if isinstance(e, rich_types.MessageEntityCustomEmoji)}
                unknown = list(ids - emoji.keys())
                for start in range(0, len(unknown), 100):
                    try:
                        docs = await self._client(GetCustomEmojiDocumentsRequest(unknown[start:start + 100]))
                        emoji.update((d.id, d) for d in docs if isinstance(d, rich_types.Document))
                    except Exception:
                        break
                sources.extend(emoji[i] for i in ids if i in emoji)
                for i in ids - emoji.keys():
                    row["files"].append({"id": str(i), "path": None, "error": "EmojiUnavailable"})
                    missing += 1
                seen = set()
                for item in _attachments(sources):
                    key = (type(item).__name__, item.id)
                    if key in seen:
                        continue
                    seen.add(key)
                    ref = {"id": str(item.id), "path": stored.get(key)}
                    if not ref["path"]:
                        temp = _tmp_file(work, "attachment.bin")
                        try:
                            with open(temp, "wb") as stream:
                                await self._client.download_media(item, file=stream, progress_callback=progress)
                                if not stream.tell():
                                    raise ValueError("Empty attachment")
                            ref["path"] = await _disk(_archive_file, archive, item, temp)
                            stored[key] = ref["path"]
                        except OSError:
                            raise
                        except Exception as exc:
                            ref["error"] = type(exc).__name__
                            missing += 1
                        finally:
                            Path(temp).unlink(missing_ok=True)
                            Path(temp + ".png").unlink(missing_ok=True)
                    row["files"].append(ref)
                offsets.append(spool.tell())
                spool.write((json.dumps(row, ensure_ascii=False, default=str) + "\n").encode())
            await _disk(_finish, archive, spool, offsets, work, cid)
        return len(offsets), len(stored), missing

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
