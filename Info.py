# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (2, 2, 6)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Info/MetaBanner.jpeg
# pallet = #2d355b

from telethon.tl.types import User, Channel, Message, InputPhotoFileLocation, InputMediaWebPage
from telethon.tl.functions.photos import GetUserPhotosRequest
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.messages import GetFullChatRequest
from telethon import functions
from telethon.tl import types as tl
from .. import loader, utils
import secrets
import shutil
import os
import re
import io
import json
import logging
import asyncio

import aiohttp
from PIL import Image

logger = logging.getLogger(__name__)

UPLOAD_UA = "Mozilla/5.0 (X11; Linux x86_64; rv:109.0) Gecko/20100101 Firefox/115.0"

UPLOAD_PROVIDERS = {
    "x0.at": {
        "url": "https://x0.at",
        "field": "file",
        "extra": {},
    },
    "uguu.se": {
        "url": "https://uguu.se/upload?output=text",
        "field": "files[]",
        "extra": {},
    },
    "pomf.lain.la": {
        "url": "https://pomf.lain.la/upload.php",
        "field": "files[]",
        "extra": {},
    },
}


def _parse_upload_url(text: str, base: str = "") -> str:
    text = (text or "").strip()
    if not text:
        return ""
    try:
        data = json.loads(text)
    except Exception:
        first = text.splitlines()[0].strip()
        return first if first.startswith("http") and " " not in first else ""
    queue = [data]
    while queue:
        item = queue.pop(0)
        if isinstance(item, dict):
            for key in ("url", "src", "link"):
                value = item.get(key)
                if isinstance(value, str):
                    return base + value if value.startswith("/") else value
            queue += list(item.values())
        elif isinstance(item, list):
            queue += item
    return ""


async def _upload_via(provider: str, data: bytes, filename: str, content_type: str, timeout: int = 60) -> str:
    cfg = UPLOAD_PROVIDERS.get(provider) or UPLOAD_PROVIDERS["x0.at"]
    try:
        form = aiohttp.FormData()
        for key, value in cfg["extra"].items():
            form.add_field(key, value)
        form.add_field(cfg["field"], data, filename=filename, content_type=content_type)
        async with aiohttp.ClientSession(headers={"User-Agent": UPLOAD_UA}) as s:
            async with s.post(
                cfg["url"],
                data=form,
                timeout=aiohttp.ClientTimeout(total=timeout),
            ) as r:
                text = await r.text()
                url = _parse_upload_url(text, cfg.get("base", ""))
                if url:
                    return url
                logger.warning("Upload to %s failed: HTTP %s: %s", provider, r.status, text.strip()[:120])
    except Exception as e:
        logger.warning("Upload to %s failed: %s: %s", provider, type(e).__name__, e)
    return ""


def _normalize_to_jpeg(raw: bytes, max_size: int = 1200) -> bytes:
    try:
        img = Image.open(io.BytesIO(raw)).convert("RGB")
        w, h = img.size
        if w > max_size or h > max_size:
            ratio = min(max_size / w, max_size / h)
            img = img.resize((int(w * ratio), int(h * ratio)), Image.LANCZOS)
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=95)
        return buf.getvalue()
    except Exception:
        return raw



def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/Info-{uid}"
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
class Info(loader.Module):
    """Get information about users and chats"""

    strings = {
        "name": "Info",
        "prem_user_full": (
            "<blockquote><b>┌ [</b><tg-emoji emoji-id=\"5389032763510795246\">🔝</tg-emoji><b>] Name:</b> {name}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388774932329046135\">🤟</tg-emoji><b>] Username:</b> {username}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388679588350046235\">📀</tg-emoji><b>] User ID:</b> <code>{user_id}</code>\n"
            "<b>└ [</b><tg-emoji emoji-id=\"5388796802302519353\">🪙</tg-emoji><b>] DC:</b> {dc}</blockquote>"
        ),
        "prem_user_no_dc": (
            "<blockquote><b>┌ [</b><tg-emoji emoji-id=\"5389032763510795246\">🔝</tg-emoji><b>] Name:</b> {name}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388774932329046135\">🤟</tg-emoji><b>] Username:</b> {username}\n"
            "<b>└ [</b><tg-emoji emoji-id=\"5388679588350046235\">📀</tg-emoji><b>] User ID:</b> <code>{user_id}</code></blockquote>"
        ),
        "prem_chat_full": (
            "<blockquote><b>┌ [</b><tg-emoji emoji-id=\"5389032763510795246\">🔝</tg-emoji><b>] Name:</b> {name}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388774932329046135\">🤟</tg-emoji><b>] Username:</b> {username}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388679588350046235\">📀</tg-emoji><b>] Chat ID:</b> <code>{chat_id}</code>\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5389084839989261645\">🌡</tg-emoji><b>] Type:</b> {type}\n"
            "<b>└ [</b><tg-emoji emoji-id=\"5388796802302519353\">🪙</tg-emoji><b>] DC:</b> {dc}</blockquote>"
        ),
        "prem_chat_no_dc": (
            "<blockquote><b>┌ [</b><tg-emoji emoji-id=\"5389032763510795246\">🔝</tg-emoji><b>] Name:</b> {name}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388774932329046135\">🤟</tg-emoji><b>] Username:</b> {username}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388679588350046235\">📀</tg-emoji><b>] Chat ID:</b> <code>{chat_id}</code>\n"
            "<b>└ [</b><tg-emoji emoji-id=\"5389084839989261645\">🌡</tg-emoji><b>] Type:</b> {type}</blockquote>"
        ),
        "noprem_user_full": (
            "<blockquote><b>┌[ Name:</b> {name} <b>]</b>\n"
            "├<b>[ Username:</b> {username} <b>]</b>\n"
            "├<b>[ User ID:</b> <code>{user_id}</code> <b>]</b>\n"
            "<b>└[ DC:</b> {dc} <b>]</b></blockquote>"
        ),
        "noprem_user_no_dc": (
            "<blockquote><b>┌[ Name:</b> {name} <b>]</b>\n"
            "├<b>[ Username:</b> {username} <b>]</b>\n"
            "<b>└[ User ID:</b> <code>{user_id}</code> <b>]</b></blockquote>"
        ),
        "noprem_chat_full": (
            "<blockquote><b>┌[ Name:</b> {name} <b>]</b>\n"
            "├<b>[ Username:</b> {username} <b>]</b>\n"
            "├<b>[ Chat ID:</b> <code>{chat_id}</code> <b>]</b>\n"
            "├<b>[ Type:</b> {type} <b>]</b>\n"
            "<b>└[ DC:</b> {dc} <b>]</b></blockquote>"
        ),
        "noprem_chat_no_dc": (
            "<blockquote><b>┌[ Name:</b> {name} <b>]</b>\n"
            "├<b>[ Username:</b> {username} <b>]</b>\n"
            "├<b>[ Chat ID:</b> <code>{chat_id}</code> <b>]</b>\n"
            "<b>└[ Type:</b> {type} <b>]</b></blockquote>"
        ),
        "error_reply": "<tg-emoji emoji-id=\"5388808454548793544\">😵</tg-emoji><b> Error: </b>No reply or invalid username",
        "no_photo_msg": "<tg-emoji emoji-id=\"5388808454548793544\">😵</tg-emoji><b> Error: </b>User hid avatar or blocked you",
        "no_chat_photo": "<tg-emoji emoji-id=\"5388808454548793544\">😵</tg-emoji><b> Error: </b>Chat has no avatar",
        "not_a_chat": "<tg-emoji emoji-id=\"5388808454548793544\">😵</tg-emoji><b> Error: </b>This command only works in groups and channels",
        "error_reply_noprem": "<b>Error:</b> No reply or invalid username",
        "no_photo_msg_noprem": "<b>Error:</b> User hid avatar or blocked you",
        "no_chat_photo_noprem": "<b>Error:</b> Chat has no avatar",
        "not_a_chat_noprem": "<b>Error:</b> This command only works in groups and channels",
        "type_channel": "Channel",
        "type_supergroup": "Supergroup",
        "type_group": "Group",
        "fetching": "<b>Fetching data...</b>",
        "cfg_upload_provider": "File hosting used to upload the avatar for the link preview",
    }

    strings_ru = {
        "prem_user_full": (
            "<blockquote><b>┌ [</b><tg-emoji emoji-id=\"5389032763510795246\">🔝</tg-emoji><b>] Name:</b> {name}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388774932329046135\">🤟</tg-emoji><b>] Username:</b> {username}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388679588350046235\">📀</tg-emoji><b>] User ID:</b> <code>{user_id}</code>\n"
            "<b>└ [</b><tg-emoji emoji-id=\"5388796802302519353\">🪙</tg-emoji><b>] DC:</b> {dc}</blockquote>"
        ),
        "prem_user_no_dc": (
            "<blockquote><b>┌ [</b><tg-emoji emoji-id=\"5389032763510795246\">🔝</tg-emoji><b>] Name:</b> {name}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388774932329046135\">🤟</tg-emoji><b>] Username:</b> {username}\n"
            "<b>└ [</b><tg-emoji emoji-id=\"5388679588350046235\">📀</tg-emoji><b>] User ID:</b> <code>{user_id}</code></blockquote>"
        ),
        "prem_chat_full": (
            "<blockquote><b>┌ [</b><tg-emoji emoji-id=\"5389032763510795246\">🔝</tg-emoji><b>] Name:</b> {name}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388774932329046135\">🤟</tg-emoji><b>] Username:</b> {username}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388679588350046235\">📀</tg-emoji><b>] Chat ID:</b> <code>{chat_id}</code>\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5389084839989261645\">🌡</tg-emoji><b>] Type:</b> {type}\n"
            "<b>└ [</b><tg-emoji emoji-id=\"5388796802302519353\">🪙</tg-emoji><b>] DC:</b> {dc}</blockquote>"
        ),
        "prem_chat_no_dc": (
            "<blockquote><b>┌ [</b><tg-emoji emoji-id=\"5389032763510795246\">🔝</tg-emoji><b>] Name:</b> {name}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388774932329046135\">🤟</tg-emoji><b>] Username:</b> {username}\n"
            "├ <b>[</b><tg-emoji emoji-id=\"5388679588350046235\">📀</tg-emoji><b>] Chat ID:</b> <code>{chat_id}</code>\n"
            "<b>└ [</b><tg-emoji emoji-id=\"5389084839989261645\">🌡</tg-emoji><b>] Type:</b> {type}</blockquote>"
        ),
        "noprem_user_full": (
            "<blockquote><b>┌[ Name:</b> {name} <b>]</b>\n"
            "├<b>[ Username:</b> {username} <b>]</b>\n"
            "├<b>[ User ID:</b> <code>{user_id}</code> <b>]</b>\n"
            "<b>└[ DC:</b> {dc} <b>]</b></blockquote>"
        ),
        "noprem_user_no_dc": (
            "<blockquote><b>┌[ Name:</b> {name} <b>]</b>\n"
            "├<b>[ Username:</b> {username} <b>]</b>\n"
            "<b>└[ User ID:</b> <code>{user_id}</code> <b>]</b></blockquote>"
        ),
        "noprem_chat_full": (
            "<blockquote><b>┌[ Name:</b> {name} <b>]</b>\n"
            "├<b>[ Username:</b> {username} <b>]</b>\n"
            "├<b>[ Chat ID:</b> <code>{chat_id}</code> <b>]</b>\n"
            "├<b>[ Type:</b> {type} <b>]</b>\n"
            "<b>└[ DC:</b> {dc} <b>]</b></blockquote>"
        ),
        "noprem_chat_no_dc": (
            "<blockquote><b>┌[ Name:</b> {name} <b>]</b>\n"
            "├<b>[ Username:</b> {username} <b>]</b>\n"
            "├<b>[ Chat ID:</b> <code>{chat_id}</code> <b>]</b>\n"
            "<b>└[ Type:</b> {type} <b>]</b></blockquote>"
        ),
        "error_reply": "<tg-emoji emoji-id=\"5388808454548793544\">😵</tg-emoji><b> Error: </b>Нет реплая или некорректный юзернейм",
        "no_photo_msg": "<tg-emoji emoji-id=\"5388808454548793544\">😵</tg-emoji><b> Error: </b>Пользователь скрыл аватарку или заблокировал тебя",
        "no_chat_photo": "<tg-emoji emoji-id=\"5388808454548793544\">😵</tg-emoji><b> Error: </b>У чата нет аватарки",
        "not_a_chat": "<tg-emoji emoji-id=\"5388808454548793544\">😵</tg-emoji><b> Error: </b>Эта команда работает только в группах и каналах",
        "error_reply_noprem": "<b>Error:</b> Нет реплая или некорректный юзернейм",
        "no_photo_msg_noprem": "<b>Error:</b> Пользователь скрыл аватарку или заблокировал тебя",
        "no_chat_photo_noprem": "<b>Error:</b> У чата нет аватарки",
        "not_a_chat_noprem": "<b>Error:</b> Эта команда работает только в группах и каналах",
        "type_channel": "Канал",
        "type_supergroup": "Супергруппа",
        "type_group": "Группа",
        "fetching": "<b>Получаю данные...</b>",
        "cfg_upload_provider": "Файлообменник для загрузки аватарки в превью ссылки",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "UPLOAD_PROVIDER",
                "x0.at",
                lambda: self.strings("cfg_upload_provider"),
                validator=loader.validators.Choice(list(UPLOAD_PROVIDERS)),
            ),
        )
        self._premium_status = None

    async def _check_premium(self, client):
        if self._premium_status is None:
            me = await client.get_me()
            self._premium_status = getattr(me, "premium", False)
        return self._premium_status

    def _get_error_string(self, key, is_premium):
        if is_premium:
            return self.strings(key)
        return self.strings(f"{key}_noprem")

    def _get_username(self, entity):
        if hasattr(entity, "username") and entity.username:
            return entity.username
        if hasattr(entity, "usernames") and entity.usernames:
            for u in entity.usernames:
                if getattr(u, "active", False):
                    return u.username
            return entity.usernames[0].username
        return None

    def _get_dc(self, entity):
        photo = getattr(entity, "photo", None)
        if photo:
            return getattr(photo, "dc_id", None)
        return None

    def _has_video_avatar(self, entity):
        photo = getattr(entity, "photo", None)
        if photo:
            return getattr(photo, "has_video", False)
        return False

    def _get_topic_id(self, message: Message):
        reply_to = getattr(message, "reply_to", None)
        if reply_to:
            return getattr(reply_to, "reply_to_top_id", None) or getattr(
                reply_to, "reply_to_msg_id", None
            )
        return None

    def _pick_best_video_size(self, video_sizes):
        best = None
        for vs in video_sizes:
            if hasattr(vs, "type") and vs.type == "u":
                return vs
            if best is None:
                best = vs
        return best if best else video_sizes[-1]

    async def _download_video_from_photo(self, client, photo_obj):
        video_sizes = getattr(photo_obj, "video_sizes", None)
        if not video_sizes:
            return None
        best = self._pick_best_video_size(video_sizes)
        location = InputPhotoFileLocation(
            id=photo_obj.id,
            access_hash=photo_obj.access_hash,
            file_reference=photo_obj.file_reference,
            thumb_size=best.type,
        )
        path = _tmp_file(self._tmp, "video.mp4")
        try:
            await client.download_file(location, path)
            if os.path.exists(path) and os.path.getsize(path) > 0:
                return path
            if os.path.exists(path):
                os.remove(path)
            return None
        except Exception:
            if os.path.exists(path):
                try:
                    os.remove(path)
                except Exception:
                    pass
            return None

    async def _get_user_profile_video(self, client, user):
        try:
            result = await client(
                GetUserPhotosRequest(user_id=user, offset=0, max_id=0, limit=1)
            )
            if not result.photos:
                return None
            return await self._download_video_from_photo(client, result.photos[0])
        except Exception:
            return None

    async def _get_chat_profile_video(self, client, chat):
        try:
            if isinstance(chat, Channel):
                full = await client(GetFullChannelRequest(channel=chat))
            else:
                full = await client(GetFullChatRequest(chat_id=chat.id))
            chat_photo = getattr(full.full_chat, "chat_photo", None)
            if not chat_photo:
                return None
            return await self._download_video_from_photo(client, chat_photo)
        except Exception:
            return None

    async def _get_avatar(self, client, entity):
        try:
            is_video = self._has_video_avatar(entity)
            if is_video:
                if isinstance(entity, User):
                    path = await self._get_user_profile_video(client, entity)
                else:
                    path = await self._get_chat_profile_video(client, entity)
                if path:
                    return path, True
                return None, False
            else:
                result = await client.download_profile_photo(entity, download_big=True)
                if result:
                    return result, False
                return None, False
        except Exception:
            return None, False

    async def _get_target_user(self, message, username=None):
        if username:
            try:
                return await message.client.get_entity(username)
            except Exception:
                return None
        elif message.is_reply:
            reply = await message.get_reply_message()
            if reply and reply.sender_id:
                try:
                    return await message.client.get_entity(reply.sender_id)
                except Exception:
                    return None
        return None

    def _format_info(self, key, **fields):
        template = self.strings(key)
        if not fields.get("username"):
            template = "\n".join(
                line for line in template.split("\n") if "{username}" not in line
            )
        return template.format(**fields)

    def _build_user_info_text(self, user, is_premium):
        first = user.first_name or ""
        last = user.last_name or ""
        name = f"{first} {last}".strip()
        display_name = utils.escape_html(name)
        username = self._get_username(user)
        if username and username.strip():
            username_text = f"<u>@{utils.escape_html(username)}</u>"
        else:
            username_text = ""
            display_name = f'<a href="tg://user?id={user.id}">{display_name}</a>'
        dc = self._get_dc(user)
        prefix = "prem" if is_premium else "noprem"
        suffix = "_full" if dc else "_no_dc"
        key = f"{prefix}_user{suffix}"
        return self._format_info(
            key,
            name=display_name,
            username=username_text,
            user_id=user.id,
            dc=dc,
        )

    def _build_chat_info_text(self, chat, is_premium):
        name = utils.escape_html(chat.title or "")
        username = self._get_username(chat)
        if username and username.strip():
            username_text = f"<u>@{utils.escape_html(username)}</u>"
        else:
            username_text = ""
        if isinstance(chat, Channel):
            if chat.megagroup:
                chat_type = self.strings("type_supergroup")
            else:
                chat_type = self.strings("type_channel")
        else:
            chat_type = self.strings("type_group")
        dc = self._get_dc(chat)
        prefix = "prem" if is_premium else "noprem"
        suffix = "_full" if dc else "_no_dc"
        key = f"{prefix}_chat{suffix}"
        return self._format_info(
            key,
            name=name,
            username=username_text,
            chat_id=chat.id,
            type=chat_type,
            dc=dc,
        )

    async def _cleanup_file(self, path):
        if isinstance(path, str) and os.path.exists(path):
            try:
                await asyncio.to_thread(os.remove, path)
            except Exception:
                pass

    @staticmethod
    async def _answer_rich(message, text, photo=None):
        markup = _rich_html(text)
        if photo is None:
            if getattr(message, "inline_manager", None) is not None:
                return await message.edit(rich_html=markup)
            return await utils.answer(message, text, rich_message=markup)
        rich = tl.InputRichMessageHTML(
            '<figure><img src="tg://photo?id=pavatar"></figure>' + markup,
            files=[tl.InputRichFilePhoto("pavatar", photo)], noautolink=True,
        )
        if getattr(message, "inline_manager", None) is not None:
            return await message.edit(rich_message=rich)
        if getattr(getattr(message.client, "feroku_me", None), "premium", False) and message.out and not message.via_bot_id and not message.fwd_from:
            return await message.client.edit_rich_message(message.peer_id, message, rich_message=rich)
        return await message.client.loader.inline.form(text=text, message=message, rich_message=rich, silent=True)

    async def _send_photo_rich(self, message, text, avatar_path):
        direct = (not getattr(message, "inline_manager", None) and getattr(getattr(message.client, "feroku_me", None), "premium", False)
                  and message.out and not message.via_bot_id and not message.fwd_from)
        bot = message.client if direct else self.inline._bot_client
        if not bot:
            return False
        peer = await bot.get_input_entity(self._tmp_uid)
        with open(avatar_path, "rb") as source:
            data = await asyncio.to_thread(source.read)
        data = await asyncio.to_thread(_normalize_to_jpeg, data)
        with io.BytesIO(data) as buffer:
            upload = await bot.upload_file(buffer, file_name="avatar.jpg")
        result = await bot(functions.messages.UploadMediaRequest(peer, tl.InputMediaUploadedPhoto(upload)))
        photo = result.photo
        ref = tl.InputPhoto(photo.id, photo.access_hash, photo.file_reference)
        return bool(await self._answer_rich(message, text, ref))

    async def _send_preview(self, message: Message, status, text, avatar_path, is_video=False):
        if not is_video:
            try:
                if await self._send_photo_rich(status, text, avatar_path):
                    return
            except Exception as exc:
                logger.debug("Info Rich avatar: %s", type(exc).__name__)
        if getattr(status, "inline_manager", None) is not None:
            await status.delete()
        media_url = ""
        try:
            with open(avatar_path, "rb") as f:
                raw = f.read()
            if is_video:
                media_url = await _upload_via(
                    self.config["UPLOAD_PROVIDER"], raw, "avatar.mp4", "video/mp4"
                )
            else:
                media_url = await _upload_via(
                    self.config["UPLOAD_PROVIDER"], _normalize_to_jpeg(raw), "avatar.jpg", "image/jpeg"
                )
        except Exception:
            logger.exception("Failed to prepare avatar")
        if media_url:
            try:
                await message.client(
                    functions.messages.GetWebPageRequest(url=media_url, hash=0)
                )
            except Exception:
                pass
            await asyncio.sleep(1)
            try:
                await utils.answer(
                    message,
                    text,
                    file=InputMediaWebPage(media_url, optional=True),
                    parse_mode="HTML",
                    link_preview=True,
                    invert_media=True,
                )
                return
            except Exception:
                logger.exception("Failed to attach link preview")
        extra = {"supports_streaming": True, "attributes": []} if is_video else {}
        await message.client.send_file(
            message.chat_id,
            avatar_path,
            caption=text,
            reply_to=message.reply_to_msg_id or self._get_topic_id(message),
            parse_mode="HTML",
            **extra,
        )
        await message.delete()

    @loader.command(
        ru_doc="Инфо о пользователе (+ для аватарки)",
        en_doc="User info (+ for avatar)",
    )
    async def who(self, message: Message):
        """User info (+ for avatar)"""
        args = utils.get_args_raw(message) or ""
        msg = await self._answer_rich(message, self.strings("fetching"))
        with_photo = "+" in args
        clean_args = args.replace("+", "").strip()
        is_premium = await self._check_premium(message.client)
        username = int(clean_args) if re.fullmatch(r"-?[0-9]{1,20}", clean_args) else clean_args
        user = await self._get_target_user(message, username)
        if not isinstance(user, User):
            await self._answer_rich(msg, self._get_error_string("error_reply", is_premium))
            return
        text = self._build_user_info_text(user, is_premium)
        if not with_photo:
            await self._answer_rich(msg, text)
            return
        avatar, is_video = await self._get_avatar(message.client, user)
        if not avatar:
            await self._answer_rich(msg, self._get_error_string("no_photo_msg", is_premium))
            return
        try:
            await self._send_preview(message, msg, text, avatar, is_video)
        finally:
            await self._cleanup_file(avatar)

    @loader.command(
        ru_doc="Инфо о группе/канале (+ для аватарки)",
        en_doc="Group/channel info (+ for avatar)",
    )
    async def where(self, message: Message):
        """Group/channel info (+ for avatar)"""
        args = utils.get_args_raw(message) or ""
        msg = await self._answer_rich(message, self.strings("fetching"))
        with_photo = "+" in args
        is_premium = await self._check_premium(message.client)
        chat = await message.get_chat()
        if isinstance(chat, User):
            await self._answer_rich(msg, self._get_error_string("not_a_chat", is_premium))
            return
        text = self._build_chat_info_text(chat, is_premium)
        if not with_photo:
            await self._answer_rich(msg, text)
            return
        avatar, is_video = await self._get_avatar(message.client, chat)
        if not avatar:
            await self._answer_rich(msg, self._get_error_string("no_chat_photo", is_premium))
            return
        try:
            await self._send_preview(message, msg, text, avatar, is_video)
        finally:
            await self._cleanup_file(avatar)

    async def client_ready(self, client, db):
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)

    async def on_unload(self):
        if getattr(self, "_tmp_uid", None):
            await asyncio.to_thread(_reset_tmp, self._tmp_uid)
