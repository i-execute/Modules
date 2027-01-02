# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 1, 15)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/AntiAccessHash/MetaBanner.jpeg
# pallet = #32427a

import logging
import re

from telethon.tl.functions.channels import CreateChannelRequest, EditAdminRequest, EditBannedRequest
from telethon.tl.functions.messages import EditForumTopicRequest, ExportChatInviteRequest
from telethon.tl.types import (
    ChatAdminRights,
    ChatBannedRights,
    Message,
    MessageActionChatAddUser,
    MessageActionChatJoinedByLink,
    MessageService,
    PeerChannel,
    PeerUser,
    UpdateNewChannelMessage,
)

from telethon.tl.types import InputRichMessageHTML
from telethon.tl import types as _topic_types, functions as _topic_functions
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

TOPIC_ICON = 5386654279341747455

GROUP_TITLE = "AntiAccessHash"
GROUP_ABOUT = "Helper group: banning a user here exposes their profile through the group log"

BAN_RIGHTS = dict(
    view_messages=True, send_messages=True, send_media=True, send_stickers=True,
    send_gifs=True, send_games=True, send_inline=True, send_polls=True, embed_link_previews=True,
)
FULL_ADMIN = dict(
    change_info=True, post_messages=True, edit_messages=True, delete_messages=True,
    ban_users=True, invite_users=True, pin_messages=True, add_admins=True,
    anonymous=True, manage_call=True, manage_topics=True, other=True,
)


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
class AntiAccessHash(loader.Module):
    """Expose profiles of unresolvable users via the supergroup ban trick"""

    strings = {
        "name": "AntiAccessHash",
        "no_reply": "<blockquote><b>Reply to a message of the target user</b></blockquote>",
        "no_target": "<blockquote><b>Could not resolve the replied user</b></blockquote>",
        "form": (
            "<blockquote><b>AntiAccessHash</b>\n"
            "Target: {user}\n"
            "Resolve bans the target in a helper supergroup, which exposes their profile. "
            "Give access sends this user an invite link in PM; once they join the group, "
            "they get full admin with the AAS title automatically.</blockquote>"
        ),
        "btn_resolve": "Resolve user",
        "btn_access": "Give access",
        "btn_close": "Close",
        "btn_back": "Back",
        "st_group": "<blockquote><b>Preparing the helper group...</b></blockquote>",
        "st_ban": "<blockquote><b>Banning the target...</b></blockquote>",
        "st_invite": "<blockquote><b>Exporting the invite link...</b></blockquote>",
        "st_pm": "<blockquote><b>Sending the link to PM...</b></blockquote>",
        "resolved": (
            "<blockquote><b>User resolved</b>\n"
            "{user}\n"
            "Profile: <a href='tg://user?id={uid}'>open</a>\n"
            "Banned in: <b>{group}</b></blockquote>"
        ),
        "access_waiting": (
            "<blockquote><b>Access pending</b>\n"
            "Invite link sent to {guest} in PM\n"
            "Waiting for the join into <b>{group}</b>; "
            "full admin with the AAS title follows automatically.</blockquote>"
        ),
        "fail": (
            "<blockquote><b>Failed</b>\n"
            "Error: <code>{error}</code></blockquote>"
        ),
        "pm_invite": (
            "Access link: {link}\n"
            "Join the group; full admin rights follow automatically."
        ),
        "pm_granted": "You now have full admin with the AAS title in the group.",
        "log_resolved": (
            "<blockquote><b>User resolved</b></blockquote>\n"
            "<blockquote>{user}\n"
            "Banned in: {group}</blockquote>"
        ),
        "log_access": (
            "<blockquote><b>Access granted</b></blockquote>\n"
            "<blockquote>Guest: {guest}\n"
            "Group: {group}\n"
            "Target visible in Recent Actions</blockquote>"
        ),
        "reloaded": (
            "<blockquote><b>AntiAccessHash reloaded</b></blockquote>\n"
            "<blockquote>Version: <b>{version}</b>\n"
            "Resolved: <b>{resolved}</b>\n"
            "Access granted: <b>{granted}</b>\n"
            "Everything works</blockquote>"
        ),
        "greeting": (
            "<blockquote><b>AntiAccessHash is ready</b></blockquote>\n"
            "<blockquote>Version: <b>{version}</b>\n"
            "Reply with <code>{prefix}aah</code> to a user's message to pick an action.\n"
            "Everything works</blockquote>"
        ),
    }

    strings_ru = {
        "no_reply": "<blockquote><b>Ответь на сообщение целевого пользователя</b></blockquote>",
        "no_target": "<blockquote><b>Не удалось резолвить пользователя из реплая</b></blockquote>",
        "form": (
            "<blockquote><b>AntiAccessHash</b>\n"
            "Цель: {user}\n"
            "Ресолв банит цель в служебной супергруппе, и её профиль становится видимым. "
            "Дать доступ шлёт этому пользователю инвайт-ссылку в ЛС; как только он зайдёт "
            "в группу, получит фулл-админку с тайтлом AAS автоматически.</blockquote>"
        ),
        "btn_resolve": "Ресолвить",
        "btn_access": "Дать доступ",
        "btn_close": "Закрыть",
        "btn_back": "Назад",
        "st_group": "<blockquote><b>Подготавливаю служебную группу...</b></blockquote>",
        "st_ban": "<blockquote><b>Баню цель...</b></blockquote>",
        "st_invite": "<blockquote><b>Экспортирую инвайт-ссылку...</b></blockquote>",
        "st_pm": "<blockquote><b>Отправляю ссылку в ЛС...</b></blockquote>",
        "resolved": (
            "<blockquote><b>Пользователь резолвнут</b>\n"
            "{user}\n"
            "Профиль: <a href='tg://user?id={uid}'>открыть</a>\n"
            "Забанен в: <b>{group}</b></blockquote>"
        ),
        "access_waiting": (
            "<blockquote><b>Ожидаю вход</b>\n"
            "Инвайт-ссылка отправлена пользователю {guest} в ЛС\n"
            "Жду входа в <b>{group}</b>; "
            "фулл-админка с тайтлом AAS выдастся автоматически.</blockquote>"
        ),
        "fail": (
            "<blockquote><b>Не удалось</b>\n"
            "Ошибка: <code>{error}</code></blockquote>"
        ),
        "pm_invite": (
            "Ссылка для доступа: {link}\n"
            "Зайди в группу; фулл-админка выдастся автоматически."
        ),
        "pm_granted": "Тебе выдана фулл-админка с тайтлом AAS в группе.",
        "log_resolved": (
            "<blockquote><b>Пользователь резолвнут</b></blockquote>\n"
            "<blockquote>{user}\n"
            "Забанен в: {group}</blockquote>"
        ),
        "log_access": (
            "<blockquote><b>Доступ выдан</b></blockquote>\n"
            "<blockquote>Гость: {guest}\n"
            "Группа: {group}\n"
            "Цель видна в Недавних действиях</blockquote>"
        ),
        "reloaded": (
            "<blockquote><b>AntiAccessHash перезагружен</b></blockquote>\n"
            "<blockquote>Версия: <b>{version}</b>\n"
            "Резолвов: <b>{resolved}</b>\n"
            "Доступов выдано: <b>{granted}</b>\n"
            "Всё работает</blockquote>"
        ),
        "greeting": (
            "<blockquote><b>AntiAccessHash готов к работе</b></blockquote>\n"
            "<blockquote>Версия: <b>{version}</b>\n"
            "Ответь <code>{prefix}aah</code> на сообщение пользователя и выбери действие.\n"
            "Всё работает</blockquote>"
        ),
    }

    def __init__(self):
        self._topic = None
        self._asset_channel = None
        self._access_target = None

    async def _send_ui(self, chat_id, text, reply_to=None):
        markup = _rich_html(text)
        if getattr(getattr(self._client, "feroku_me", None), "premium", False):
            return await self._client.send_rich_message(chat_id, html=markup, reply_to=reply_to)
        if chat_id == "me":
            chat_id = self._client.tg_id
        return await self.inline.form(message=chat_id, text=text, rich_message=markup, reply_to=reply_to, silent=True)

    async def client_ready(self, client, db):
        self._client = client
        self._db = db
        self._asset_channel = db.get("feroku.forums", "channel_id", None) or db.get("heroku.forums", "channel_id", None)
        if not self._asset_channel:
            logger.warning("[AntiAccessHash] forum channel_id not found in DB, module works without topic logs")
            return
        try:
            self._topic = await utils.asset_forum_topic(
                self._client,
                self._db,
                self._asset_channel,
                "AntiAccessHash",
                description="AntiAccessHash log: resolve and access-grant events.",
                icon_emoji_id=TOPIC_ICON,
            )
            await _apply_topic_icon(self._client, self._asset_channel, self._topic, TOPIC_ICON)
        except Exception as e:
            logger.error("[AntiAccessHash] Failed to create/get forum topic: %s", e)
            return

        chat_id = int(f"-100{self._asset_channel}")
        greeting_key = f"aah_greeted_{self._asset_channel}_{self._topic.id}"
        already_greeted = self.get(greeting_key, False)
        stats = self.get("stats", {}) or {}
        values = {
            "version": ".".join(map(str, __version__)),
            "resolved": int(stats.get("resolved", 0)),
            "granted": int(stats.get("granted", 0)),
            "prefix": self.get_prefix(),
        }
        if already_greeted:
            await self._send_lifecycle(chat_id, self.strings["reloaded"].format(**values))
        else:
            if await self._send_lifecycle(chat_id, self.strings["greeting"].format(**values)):
                self.set(greeting_key, True)

    def _stats(self):
        return dict(self.get("stats", {}) or {})

    def _bump_stat(self, key):
        st = self._stats()
        st[key] = int(st.get(key, 0)) + 1
        self.set("stats", st)

    def _ulink(self, ent) -> str:
        uid = getattr(ent, "id", None)
        first = getattr(ent, "first_name", None) or ""
        last = getattr(ent, "last_name", None) or ""
        name = f"{first} {last}".strip() or getattr(ent, "title", None) or str(uid or "?")
        return f"<a href='tg://user?id={uid}'>{utils.escape_html(name)}</a> <code>{uid}</code>"

    async def _call_with_rights(self, req_builder, rights_cls, rights):
        rights = dict(rights)
        last = None
        for _ in range(4):
            try:
                return await self._client(req_builder(rights_cls(**rights)))
            except TypeError as e:
                m = re.search(r"keyword argument '(\w+)'", str(e))
                if m and m.group(1) in rights and m.group(1) != "until_date":
                    rights.pop(m.group(1))
                    last = e
                    continue
                raise
        raise last or TypeError("rights kwargs unsupported")

    async def _ensure_group(self):
        gid = self.get("group_id", None)
        if gid:
            try:
                ent = await self._client.get_entity(int(gid))
                if getattr(ent, "megagroup", False):
                    return ent
            except Exception:
                pass
        result = await self._client(CreateChannelRequest(
            title=GROUP_TITLE,
            about=GROUP_ABOUT,
            megagroup=True,
        ))
        chat = result.chats[0]
        self.set("group_id", int(f"-100{chat.id}"))
        return chat

    async def _ban_in_group(self, chat, uid: int):
        await self._call_with_rights(
            lambda r: EditBannedRequest(channel=chat, participant=uid, banned_rights=r),
            ChatBannedRights,
            dict(BAN_RIGHTS, until_date=0),
        )

    async def _grant_admin(self, gid: int, uid: int):
        await self._call_with_rights(
            lambda r: EditAdminRequest(channel=gid, user_id=uid, admin_rights=r, rank="AAS"),
            ChatAdminRights,
            FULL_ADMIN,
        )

    @loader.command(
        ru_doc="Реплай на юзера: резолв профиля через бан в супергруппе",
        en_doc="Reply to a user: expose their profile via the supergroup ban trick",
    )
    async def aah(self, message: Message):
        """Reply to a user: expose their profile via the supergroup ban trick"""
        reply = await message.get_reply_message()
        if not reply or not getattr(reply, "sender_id", None):
            await _answer_ui(message, self.strings["no_reply"])
            return
        try:
            target = await reply.get_sender() or await self._client.get_entity(reply.sender_id)
        except Exception:
            target = None
        if not target or not getattr(target, "id", None):
            await _answer_ui(message, self.strings["no_target"])
            return
        self._access_target = target.id
        await self._form_rich(
            text=self.strings["form"].format(user=self._ulink(target)),
            message=message,
            reply_markup=[
                [
                    {"text": self.strings["btn_resolve"], "callback": self._cb_resolve, "args": (target.id,), "style": "primary"},
                    {"text": self.strings["btn_access"], "callback": self._cb_access, "args": (target.id,), "style": "success"},
                ],
                [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}],
            ],
        )

    def _back_markup(self):
        return [[{"text": self.strings["btn_back"], "callback": self._cb_back, "style": "primary"}]]

    async def _cb_back(self, call: InlineCall):
        uid = self._access_target
        try:
            ent = await self._client.get_entity(uid)
        except Exception:
            ent = None
        user_text = self._ulink(ent) if ent else f"<code>{uid}</code>"
        await self._edit_rich(
            call,
            text=self.strings["form"].format(user=user_text),
            reply_markup=[
                [
                    {"text": self.strings["btn_resolve"], "callback": self._cb_resolve, "args": (uid,), "style": "primary"},
                    {"text": self.strings["btn_access"], "callback": self._cb_access, "args": (uid,), "style": "success"},
                ],
                [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}],
            ],
        )

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    async def _cb_resolve(self, call: InlineCall, uid: int):
        await self._edit_rich(call, text=self.strings["st_group"])
        try:
            chat = await self._ensure_group()
            await self._edit_rich(call, text=self.strings["st_ban"])
            await self._ban_in_group(chat, uid)
            try:
                target = await self._client.get_entity(uid)
            except Exception:
                target = None
            user_text = self._ulink(target) if target else f"<code>{uid}</code>"
            self._bump_stat("resolved")
            group_title = utils.escape_html(getattr(chat, "title", None) or GROUP_TITLE)
            await self._send_log(self.strings["log_resolved"].format(user=user_text, group=group_title))
            await self._edit_rich(
                call,
                text=self.strings["resolved"].format(user=user_text, uid=uid, group=group_title),
                reply_markup=self._back_markup(),
            )
        except Exception as e:
            await self._edit_rich(
                call,
                text=self.strings["fail"].format(error=utils.escape_html(str(e)[:200])),
                reply_markup=self._back_markup(),
            )

    async def _cb_access(self, call: InlineCall, uid: int):
        await self._edit_rich(call, text=self.strings["st_group"])
        try:
            chat = await self._ensure_group()
            await self._edit_rich(call, text=self.strings["st_invite"])
            invite = await self._client(ExportChatInviteRequest(peer=chat))
            link = invite.link
            await self._edit_rich(call, text=self.strings["st_pm"])
            await self._send_ui(uid, self.strings["pm_invite"].format(link=link))
            pending = dict(self.get("pending", {}) or {})
            pending[str(chat.id)] = {"guest": uid}
            self.set("pending", pending)
            group_title = utils.escape_html(getattr(chat, "title", None) or GROUP_TITLE)
            try:
                guest = await self._client.get_entity(uid)
                guest_text = self._ulink(guest)
            except Exception:
                guest_text = f"<code>{uid}</code>"
            await self._edit_rich(
                call,
                text=self.strings["access_waiting"].format(guest=guest_text, group=group_title),
                reply_markup=self._back_markup(),
            )
        except Exception as e:
            await self._edit_rich(
                call,
                text=self.strings["fail"].format(error=utils.escape_html(str(e)[:200])),
                reply_markup=self._back_markup(),
            )

    @loader.raw_handler(UpdateNewChannelMessage)
    async def aah_join_raw(self, update):
        try:
            msg = getattr(update, "message", None)
            if not isinstance(msg, MessageService) or getattr(msg, "out", False):
                return
            pending = dict(self.get("pending", {}) or {})
            if not pending:
                return
            peer = getattr(msg, "peer_id", None)
            if not isinstance(peer, PeerChannel):
                return
            entry = pending.get(str(peer.channel_id))
            if not entry:
                return
            action = getattr(msg, "action", None)
            joined = None
            if isinstance(action, MessageActionChatJoinedByLink):
                frm = getattr(msg, "from_id", None)
                if isinstance(frm, PeerUser):
                    joined = frm.user_id
            elif isinstance(action, MessageActionChatAddUser):
                users = getattr(action, "users", None) or []
                joined = users[0] if users else None
            if not joined or joined != entry.get("guest"):
                return
            pending.pop(str(peer.channel_id))
            self.set("pending", pending)
            gid = int(f"-100{peer.channel_id}")
            try:
                await self._grant_admin(gid, int(joined))
            except Exception as e:
                logger.error("[AntiAccessHash] Failed to grant admin: %s", e)
                await self._send_log(self.strings["fail"].format(error=utils.escape_html(str(e)[:200])))
                return
            self._bump_stat("granted")
            try:
                await self._send_ui(int(joined), self.strings["pm_granted"])
            except Exception:
                pass
            try:
                guest = await self._client.get_entity(int(joined))
                guest_text = self._ulink(guest)
            except Exception:
                guest_text = f"<code>{joined}</code>"
            group_title = GROUP_TITLE
            try:
                chat = await self._client.get_entity(gid)
                group_title = utils.escape_html(getattr(chat, "title", None) or GROUP_TITLE)
            except Exception:
                pass
            await self._send_log(self.strings["log_access"].format(guest=guest_text, group=group_title))
        except Exception as e:
            logger.error("[AntiAccessHash] Raw handler error: %s", e)

    async def _refresh_topic(self):
        self._topic = await utils.asset_forum_topic(
            self._client,
            self._db,
            self._asset_channel,
            "AntiAccessHash",
            description="AntiAccessHash log: resolve and access-grant events.",
            icon_emoji_id=TOPIC_ICON,
        )
        await _apply_topic_icon(self._client, self._asset_channel, self._topic, TOPIC_ICON)

    async def _send_lifecycle(self, chat_id, text):
        try:
            await _retry_topic_send(
                lambda: _send_rich_topic(self.inline.bot.client, chat_id, self._topic.id, text, with_video=True),
                self._refresh_topic,
            )
        except Exception as exc:
            logger.warning("Topic notification failed: %s", type(exc).__name__)
        else:
            return True

    async def _send_log(self, text: str):
        if not self._topic or not self._asset_channel:
            return
        try:
            await _retry_topic_send(
                lambda: _send_rich_topic(self.inline.bot.client, int(f"-100{self._asset_channel}"), self._topic.id, text),
                self._refresh_topic,
            )
        except Exception as e:
            logger.error("[AntiAccessHash] Failed to send log to topic: %s", e)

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
