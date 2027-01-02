# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (2, 0, 15)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/TW/MetaBanner.jpeg
# pallet = #594f83

import html
import logging
import re

from telethon.tl.functions.messages import EditForumTopicRequest
from telethon.tl.types import InputRichMessageHTML, Message

from telethon.tl import types as _topic_types, functions as _topic_functions
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils

logger = logging.getLogger("TW")

TOPIC_ICON_ID = 5386654279341747455
TAG_RE = re.compile(r"<[^>]+>")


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
class TW(loader.Module):
    strings = {
        "name": "TW",
        "_cls_doc": "Tag watcher and private-message auto-read with inline controls",
        "_cmd_doc_tw": "Open Tag Watcher controls",
        "_cfg_doc_notify_tags": "Send mention notifications",
        "_cfg_doc_pm_autoread": "Auto-read private messages",
        "_cfg_doc_ignore_chats": "Chat IDs to ignore",
        "_cfg_doc_blacklist_chats": "Chat IDs not to notify",
        "_cfg_doc_ignore_users": "User IDs to ignore",
        "_cfg_doc_blacklist_users": "User IDs not to notify",
        "_cfg_doc_custom_notif_text": "Custom HTML. Fields: {title}, {chat_id}, {name}, {user_id}, {msg_content}, {reply_content}, {link}",
        "panel": (
            "<b>Tag Watcher</b>\n"
            "<blockquote>"
            "Mentions: <b>{mentions}</b>\n"
            "Auto-read DMs: <b>{pm}</b></blockquote>"
        ),
        "on_label": "ON",
        "off_label": "OFF",
        "toggle_notify_tags": "Tag watcher",
        "toggle_pm_autoread": "Auto-read DMs",
        "btn_close": "Close",
        "greeting": (
            "<blockquote><b>TW is ready</b></blockquote>\n<blockquote>Mentions: <b>{mentions}</b>\nAuto-read DMs: <b>{pm}</b>\n<b>Settings:</b> <code>{prefix}tw</code>\nEverything works</blockquote>"

        ),
        "reloaded": (
            "<blockquote><b>TW reloaded</b></blockquote>\n<blockquote>Mentions: <b>{mentions}</b>\nAuto-read DMs: <b>{pm}</b>\nEverything works</blockquote>"

        ),
        "log_header": "LOG",
        "log_toggle": "<b>Switch</b>: {name} -> {state}",
        "mentioned": (
            "<blockquote><b>MENTION</b>\n"
            "<b>From:</b> <a href='tg://user?id={user_id}'>{name}</a> [<code>{user_id}</code>]\n"
            "<b>In chat:</b> {title} [<code>{chat_id}</code>]{chat_uname}\n"
            "{reply_content}"
            "<b>Text:</b> {msg_content}\n"
            "<a href='{link}'>Open message</a></blockquote>"
        ),
        "reply_content": "<b>Reply on:</b> {reply_content}\n",
        "no_message_content": "Empty message text",
        "topic_description": "Tag Watcher lifecycle messages, event log and notifications",
    }

    strings_ru = {
        "name": "TW",
        "_cls_doc": "Уведомления об упоминаниях и авто-прочтение личных сообщений",
        "_cmd_doc_tw": "Открыть панель управления Tag Watcher",
        "_cfg_doc_notify_tags": "Отправлять уведомления об упоминаниях",
        "_cfg_doc_pm_autoread": "Автоматически читать личные сообщения",
        "_cfg_doc_ignore_chats": "ID игнорируемых чатов",
        "_cfg_doc_blacklist_chats": "ID чатов без уведомлений",
        "_cfg_doc_ignore_users": "ID игнорируемых пользователей",
        "_cfg_doc_blacklist_users": "ID пользователей без уведомлений",
        "_cfg_doc_custom_notif_text": "Пользовательский HTML. Поля: {title}, {chat_id}, {name}, {user_id}, {msg_content}, {reply_content}, {link}",
        "panel": (
            "<b>Tag Watcher</b>\n"
            "<blockquote>"
            "Упоминания: <b>{mentions}</b>\n"
            "Авто-прочтение ЛС: <b>{pm}</b></blockquote>"
        ),
        "on_label": "ВКЛ",
        "off_label": "ВЫКЛ",
        "toggle_notify_tags": "Тэгвотчер",
        "toggle_pm_autoread": "Авторид ЛС",
        "btn_close": "Закрыть",
        "greeting": (
            "<blockquote><b>TW готов к работе</b></blockquote>\n<blockquote>Упоминания: <b>{mentions}</b>\nАвто-прочтение ЛС: <b>{pm}</b>\n<b>Настройки:</b> <code>{prefix}tw</code>\nВсё работает</blockquote>"

        ),
        "reloaded": (
            "<blockquote><b>TW перезагружен</b></blockquote>\n<blockquote>Упоминания: <b>{mentions}</b>\nАвто-прочтение ЛС: <b>{pm}</b>\nВсё работает</blockquote>"

        ),
        "log_header": "ЛОГ",
        "log_toggle": "<b>Переключатель</b>: {name} -> {state}",
        "mentioned": (
            "<blockquote><b>ВАС УПОМЯНУЛИ</b>\n"
            "<b>От кого:</b> <a href='tg://user?id={user_id}'>{name}</a> [<code>{user_id}</code>]\n"
            "<b>В чате:</b> {title} [<code>{chat_id}</code>]{chat_uname}\n"
            "{reply_content}"
            "<b>Текст:</b> {msg_content}\n"
            "<a href='{link}'>Открыть сообщение</a></blockquote>"
        ),
        "reply_content": "<b>Ответ на:</b> {reply_content}\n",
        "no_message_content": "Пустой текст сообщения",
        "topic_description": "Сообщения о запуске, журнал событий и уведомления Tag Watcher",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue("NOTIFY_TAGS", True, lambda: self.strings["_cfg_doc_notify_tags"], validator=loader.validators.Boolean()),
            loader.ConfigValue("PM_AUTOREAD", False, lambda: self.strings["_cfg_doc_pm_autoread"], validator=loader.validators.Boolean()),
            loader.ConfigValue("IGNORE_CHATS", [], lambda: self.strings["_cfg_doc_ignore_chats"], validator=loader.validators.Series(validator=loader.validators.TelegramID())),
            loader.ConfigValue("BLACKLIST_CHATS", [], lambda: self.strings["_cfg_doc_blacklist_chats"], validator=loader.validators.Series(validator=loader.validators.TelegramID())),
            loader.ConfigValue("IGNORE_USERS", [], lambda: self.strings["_cfg_doc_ignore_users"], validator=loader.validators.Series(validator=loader.validators.TelegramID())),
            loader.ConfigValue("BLACKLIST_USERS", [], lambda: self.strings["_cfg_doc_blacklist_users"], validator=loader.validators.Series(validator=loader.validators.TelegramID())),
            loader.ConfigValue("CUSTOM_NOTIF_TEXT", None, lambda: self.strings["_cfg_doc_custom_notif_text"], validator=loader.validators.Union(loader.validators.String(), loader.validators.NoneType())),
        )
        self._asset_channel = None
        self._notif_topic = None
        self._owner_id = None

    async def client_ready(self, client, db):
        self._client = client
        self._db = db
        owner = await client.get_me()
        self._owner_id = getattr(owner, "id", None)
        self._asset_channel = db.get("feroku.forums", "channel_id", None) or db.get("heroku.forums", "channel_id", None)
        if not self._asset_channel:
            logger.warning("TW: Feroku content channel is not configured; lifecycle topic is unavailable")
            return
        try:
            self._notif_topic = await utils.asset_forum_topic(
                client,
                db,
                self._asset_channel,
                "TW",
                description=self.strings["topic_description"],
                icon_emoji_id=TOPIC_ICON_ID,
            )
            await self._apply_topic_icon()
        except Exception:
            logger.exception("TW: failed to create or find the notification topic")
            return
        chat_id = self._asset_chat_id()
        greeted_key = f"tw_greeted_{self._asset_channel}_{self._notif_topic.id}"
        values = {
            "prefix": utils.escape_html(self.get_prefix()),
            "mentions": self._state("NOTIFY_TAGS"),
            "pm": self._state("PM_AUTOREAD"),
        }
        if self.get(greeted_key, False):
            await self._send_lifecycle(chat_id, self.strings["reloaded"].format(**values))
        else:
            if await self._send_lifecycle(chat_id, self.strings["greeting"].format(**values)):
                self.set(greeted_key, True)

    def _asset_entity_id(self):
        value = str(abs(int(self._asset_channel)))
        if value.startswith("100") and len(value) > 12:
            return int(value[3:])
        return int(value)

    def _asset_chat_id(self):
        return int(f"-100{self._asset_entity_id()}")

    async def _apply_topic_icon(self):
        if not self._notif_topic or getattr(self._notif_topic, "icon_emoji_id", None) == TOPIC_ICON_ID:
            return
        try:
            await self._client(EditForumTopicRequest(peer=self._asset_channel, topic_id=self._notif_topic.id, icon_emoji_id=TOPIC_ICON_ID))
        except Exception:
            logger.debug("TW: could not update the topic icon", exc_info=True)

    async def _refresh_topic(self):
        self._notif_topic = await utils.asset_forum_topic(
            self._client,
            self._db,
            self._asset_channel,
            "TW",
            description=self.strings["topic_description"],
            icon_emoji_id=TOPIC_ICON_ID,
        )
        await self._apply_topic_icon()

    async def _send_topic_rich(self, chat_id, text, *, with_video=False, silent=None):
        return await _send_rich_topic(
            self.inline.bot.client, chat_id, self._notif_topic.id, text, with_video, silent
        )

    async def _send_lifecycle(self, chat_id, text):
        if not self._notif_topic or not getattr(self.inline, "bot", None):
            return
        try:
            try:
                await self._send_topic_rich(chat_id, text, with_video=True)
            except Exception:
                await self._refresh_topic()
                await self._send_topic_rich(chat_id, text, with_video=True)
        except Exception:
            logger.exception("TW: failed to send a lifecycle message")
        else:
            return True

    def _state(self, key):
        return self.strings["on_label"] if self.config[key] else self.strings["off_label"]

    def _panel_text(self):
        return self.strings["panel"].format(
            mentions=self._state("NOTIFY_TAGS"),
            pm=self._state("PM_AUTOREAD"),
        )

    def _toggle_button(self, key, label_key):
        state = bool(self.config[key])
        return {
            "text": f"{self.strings[label_key]}: {self.strings['on_label'] if state else self.strings['off_label']}",
            "callback": self._cb_toggle,
            "args": (key,),
            "style": "success" if state else "danger",
        }

    def _main_markup(self):
        return [
            [
                self._toggle_button("NOTIFY_TAGS", "toggle_notify_tags"),
                self._toggle_button("PM_AUTOREAD", "toggle_pm_autoread"),
            ],
            [{"text": self.strings["btn_close"], "action": "close", "style": "primary"}],
        ]

    def _log_safe(self, raw):
        text = html.escape(str(raw), quote=True)
        text = text.lstrip("@")
        text = re.sub(r"https?://\S+", lambda m: m.group(0).split("//", 1)[1], text)
        return text

    async def _log_event(self, event_text):
        logger.info(f"TW: {TAG_RE.sub('', event_text)}")
        if not self._asset_channel or not self._notif_topic or not getattr(self.inline, "bot", None):
            return
        try:
            text = f"<blockquote><b>{self.strings['log_header']}</b>\n{event_text}</blockquote>"
            await self._send_topic_rich(self._asset_chat_id(), text, silent=True)
        except Exception:
            logger.debug("TW: failed to write the event log", exc_info=True)

    def _authorized_input(self, call):
        user = getattr(call, "from_user", None)
        user_id = getattr(user, "id", None) or getattr(call, "sender_id", None)
        return user_id == self._owner_id

    async def _cb_toggle(self, call, key):
        if not self._authorized_input(call):
            return
        allowed = {
            "NOTIFY_TAGS": "toggle_notify_tags",
            "PM_AUTOREAD": "toggle_pm_autoread",
        }
        if key not in allowed:
            return
        turning_on = not bool(self.config[key])
        what = self.strings[allowed[key]]
        self.config[key] = turning_on
        await self._edit_rich(call, self._panel_text(), reply_markup=self._main_markup())
        await self._log_event(
            self.strings["log_toggle"].format(
                name=self._log_safe(what),
                state=self.strings["on_label"] if turning_on else self.strings["off_label"],
            )
        )

    def _rich_panel(self):
        return InputRichMessageHTML(_rich_html(self._panel_text()), noautolink=True)

    @loader.command(ru_doc="Открыть панель управления Tag Watcher", en_doc="Open Tag Watcher controls")
    async def tw(self, message: Message):
        """Open Tag Watcher controls"""
        await self._form_rich(text=self._panel_text(), message=message, reply_markup=self._main_markup(), silent=True)

    @loader.watcher("only_pm")
    async def pm_reader(self, message: Message):
        if not self.config["PM_AUTOREAD"] or message.out:
            return
        chat = await message.get_chat()
        if (
            not chat
            or getattr(chat, "bot", False)
            or chat.id in self.config["IGNORE_USERS"]
            or chat.id in self.config["IGNORE_CHATS"]
        ):
            return
        try:
            await self._client.send_read_acknowledge(chat.id, message, clear_mentions=True)
        except Exception:
            logger.exception("TW: failed to auto-read a private message")

    @loader.watcher("mention", "no_pm")
    async def inform(self, message: Message):
        if not self.config["NOTIFY_TAGS"]:
            return
        chat_id = utils.get_chat_id(message)
        sender = await utils.get_user(message)
        sender_id = getattr(sender, "id", None)
        if chat_id in self.config["IGNORE_CHATS"] or sender_id in self.config["IGNORE_USERS"]:
            return
        try:
            await self._client.send_read_acknowledge(message.chat_id, message, clear_mentions=True)
        except Exception:
            logger.debug("TW: failed to acknowledge a mention", exc_info=True)
        if (
            not sender
            or chat_id in self.config["BLACKLIST_CHATS"]
            or sender_id in self.config["BLACKLIST_USERS"]
            or (self._notif_topic and chat_id == self._asset_entity_id() and getattr(message, "reply_to_msg_id", None) == self._notif_topic.id)
        ):
            return
        if not self._asset_channel or not self._notif_topic or not getattr(self.inline, "bot", None):
            return
        try:
            text = await self._render_notification(message, sender)
            await self._send_topic_rich(self._asset_chat_id(), text)
        except Exception:
            logger.exception("TW: failed to send a mention notification")

    async def _render_notification(self, message, sender):
        chat = await message.get_chat()
        title = getattr(chat, "title", None) or getattr(chat, "first_name", None) or "Unknown chat"
        name = " ".join(filter(None, (getattr(sender, "first_name", None), getattr(sender, "last_name", None)))) or getattr(sender, "title", None) or "Unknown"
        content = message.message or self.strings["no_message_content"]
        reply_content = ""
        if message.is_reply:
            reply = await message.get_reply_message()
            if reply:
                reply_content = reply.message or self.strings["no_message_content"]
        text = self.config["CUSTOM_NOTIF_TEXT"] or self.strings["mentioned"]
        chat_uname = getattr(chat, "username", None)
        values = {
            "title": html.escape(str(title), quote=True),
            "chat_id": html.escape(str(utils.get_chat_id(message)), quote=True),
            "chat_uname": f" [<code>{html.escape(str(chat_uname), quote=True)}</code>]" if chat_uname else "",
            "name": html.escape(str(name), quote=True),
            "user_id": int(sender.id),
            "msg_content": html.escape(str(content), quote=True),
            "reply_content": self.strings["reply_content"].format(reply_content=html.escape(str(reply_content), quote=True)) if reply_content else "",
            "link": html.escape(self._message_link(message, chat), quote=True),
        }
        try:
            return text.format(**values)
        except (KeyError, ValueError, IndexError):
            logger.warning("TW: invalid custom notification template; using the default")
            return self.strings["mentioned"].format(**values)

    def _message_link(self, message, chat):
        username = getattr(chat, "username", None)
        message_id = getattr(message, "id", None)
        reply_to = getattr(message, "reply_to", None)
        topic_id = None
        if reply_to and getattr(reply_to, "forum_topic", False):
            topic_id = getattr(reply_to, "reply_to_top_id", None) or getattr(reply_to, "reply_to_msg_id", None)
        if username:
            if topic_id:
                return f"https://t.me/{username}/{topic_id}/{message_id}"
            return f"https://t.me/{username}/{message_id}"
        raw_id = str(abs(int(utils.get_chat_id(message))))
        if raw_id.startswith("100") and len(raw_id) > 12:
            raw_id = raw_id[3:]
        if topic_id:
            return f"https://t.me/c/{raw_id}/{topic_id}/{message_id}"
        return f"https://t.me/c/{raw_id}/{message_id}"

    def _rich_message(self, text):
        return InputRichMessageHTML(_rich_html(text), noautolink=True)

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
