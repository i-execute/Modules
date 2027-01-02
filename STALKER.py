# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 0, 14)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/STALKER/MetaBanner.jpeg
# pallet = #455989

import asyncio
import logging
import time

from herokutl.tl.types import (
    PeerUser,
    PeerChat,
    PeerChannel,
    UpdateUserTyping,
    UpdateChatUserTyping,
    UpdateChannelUserTyping,
    SendMessageCancelAction,
    Channel,
)

from telethon.tl.functions.messages import EditForumTopicRequest

import re
from telethon.tl import types as _topic_types, functions as _topic_functions
from .. import loader, utils


logger = logging.getLogger(__name__)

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


CANCEL_TIMEOUT = 20
CANCEL_GRACE = 5
CHECK_INTERVAL = 2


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
class STALKER(loader.Module):
    """Detects users who started typing but never sent anything"""

    strings = {
        "name": "STALKER",
        "reloaded": "<blockquote><b>STALKER reloaded</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nSilence timeout: <b>{timeout} seconds</b>\nEverything works</blockquote>",
        "greeting": "<blockquote><b>STALKER is ready</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nA typing session is reported after <b>{timeout} seconds</b> of silence.\nEverything works</blockquote>",
        "log_entry": (
            "<blockquote><b>Stopped typing</b>\n"
            "<b>From:</b> {from_name}\n"
            "{from_uname}"
            "<b>Chat:</b> {chat_name}\n"
            "{chat_uname}"
            "<b>Typed for {duration}s, then stayed silent for {timeout} sec. The message was never sent.</blockquote>"
        ),
    }

    strings_ru = {
        "reloaded": "<blockquote><b>STALKER перезагружен</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nТаймаут молчания: <b>{timeout} сек.</b>\nВсё работает</blockquote>",
        "greeting": "<blockquote><b>STALKER готов к работе</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nУведомление придёт, если пользователь не отправит сообщение в течение <b>{timeout} сек.</b> после набора.\nВсё работает</blockquote>",
        "log_entry": (
            "<blockquote><b>Передумал писать</b>\n"
            "<b>От:</b> {from_name}\n"
            "{from_uname}"
            "<b>Чат:</b> {chat_name}\n"
            "{chat_uname}"
            "Печатал(а) {duration}с, затем молчание {timeout}сек. Сообщение так и не пришло</blockquote>"
        ),
    }

    def __init__(self):
        self._owner = None
        self._logger_topic = None
        self._asset_channel = None
        self._typing_state = {}
        self._checker_task = None

    def _escape(self, text):
        if not text:
            return ""
        return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    def _get_username(self, entity):
        if hasattr(entity, "username") and entity.username:
            return entity.username
        if hasattr(entity, "usernames") and entity.usernames:
            for uname_obj in entity.usernames:
                if getattr(uname_obj, "active", False):
                    return uname_obj.username
        return None

    def _format_username_row(self, entity):
        username = self._get_username(entity)
        if not username:
            return ""
        return f"@{username}\n"

    def _get_display_name(self, entity):
        if isinstance(entity, Channel):
            return self._escape(getattr(entity, "title", None) or "Channel")
        first = getattr(entity, "first_name", "") or ""
        last = getattr(entity, "last_name", "") or ""
        return self._escape(f"{first} {last}".strip() or "User")

    def _peer_key(self, peer):
        if isinstance(peer, PeerUser):
            return ("user", peer.user_id)
        if isinstance(peer, PeerChat):
            return ("chat", peer.chat_id)
        if isinstance(peer, PeerChannel):
            return ("channel", peer.channel_id)
        return None

    async def _send_with_flood_wait(self, coro_func, *args, **kwargs):
        max_retries = 5
        for attempt in range(max_retries):
            try:
                return await coro_func(*args, **kwargs)
            except Exception as e:
                error_str = str(e).lower()
                if "flood" in error_str:
                    await asyncio.sleep(5)
                    continue
                raise
        return None

    async def _send_log(self, text: str):
        if not self._logger_topic or not self._asset_channel:
            return
        try:
            await self._send_topic_rich(int(f"-100{self._asset_channel}"), text)
        except Exception as e:
            logger.error(f"[STALKER] Failed to send log: {e}")

    async def client_ready(self):
        self._owner = await self._client.get_me()
        self._asset_channel = self._db.get("feroku.forums", "channel_id", None) or self._db.get("heroku.forums", "channel_id", None)

        if not self._asset_channel:
            logger.warning("[STALKER] forum channel_id not found in DB, logging will be disabled.")
            return

        try:
            self._logger_topic = await utils.asset_forum_topic(
                self._client,
                self._db,
                self._asset_channel,
                "STALKER",
                description="Users who started typing but changed their mind.",
                icon_emoji_id=5386654279341747455,
            )
            await _apply_topic_icon(self._client, self._asset_channel, self._logger_topic, 5386654279341747455)
        except Exception as e:
            logger.error(f"[STALKER] Failed to create/get forum topic: {e}")
            return


        self._checker_task = asyncio.ensure_future(self._checker_loop())
        chat_id = int(f"-100{self._asset_channel}")
        greeting_key = f"stalker_greeted_{self._asset_channel}_{self._logger_topic.id}"
        already_greeted = self.get(greeting_key, False)
        values = {
            "version": ".".join(map(str, __version__)),
            "timeout": CANCEL_TIMEOUT,
        }
        if already_greeted:
            await self._send_lifecycle(chat_id, self.strings["reloaded"].format(**values))
        else:
            if await self._send_lifecycle(
                chat_id,
                self.strings["greeting"].format(**values),
            ):
                self.set(greeting_key, True)

    async def _refresh_stalker_topic(self):
        self._logger_topic = await utils.asset_forum_topic(
            self._client,
            self._db,
            self._asset_channel,
            "STALKER",
            description="Users who started typing but changed their mind.",
            icon_emoji_id=5386654279341747455,
        )
        await _apply_topic_icon(self._client, self._asset_channel, self._logger_topic, 5386654279341747455)

    async def _send_lifecycle(self, chat_id, text):
        try:
            await self._send_topic_rich(chat_id, text, with_video=True)
        except Exception as exc:
            logger.error("[STALKER] Failed to send greeting: %s", type(exc).__name__)
        else:
            return True

    async def _send_topic_rich(self, chat_id, text, with_video=False):
        return await _retry_topic_send(
            lambda: self._send_with_flood_wait(
                _send_rich_topic, self.inline.bot.client, chat_id, self._logger_topic.id, text, with_video
            ),
            self._refresh_stalker_topic,
        )

    async def on_unload(self):
        if self._checker_task:
            self._checker_task.cancel()

    @loader.raw_handler(UpdateUserTyping, UpdateChatUserTyping, UpdateChannelUserTyping)
    async def typing_handler(self, update):
        try:
            if not self._logger_topic or not self._asset_channel:
                return

            if isinstance(update, UpdateUserTyping):
                chat_key = ("user", update.user_id)
                user_id = update.user_id
            elif isinstance(update, UpdateChatUserTyping):
                key = self._peer_key(update.from_id) if hasattr(update, "from_id") else None
                if key is None or key[0] != "user":
                    return
                user_id = key[1]
                chat_key = ("chat", update.chat_id)
            elif isinstance(update, UpdateChannelUserTyping):
                key = self._peer_key(update.from_id) if hasattr(update, "from_id") else None
                if key is None or key[0] != "user":
                    return
                user_id = key[1]
                chat_key = ("channel", update.channel_id)
            else:
                return

            if user_id == self._owner.id:
                return

            now = time.time()
            state_key = (chat_key, user_id)
            is_cancel = isinstance(getattr(update, "action", None), SendMessageCancelAction)

            if state_key not in self._typing_state:
                if is_cancel:
                    return
                self._typing_state[state_key] = {
                    "first_ts": now,
                    "last_ts": now,
                    "cancelled_ts": None,
                }
            else:
                state = self._typing_state[state_key]
                state["last_ts"] = now
                state["cancelled_ts"] = now if is_cancel else None
        except Exception as e:
            logger.error(f"[STALKER] typing_handler error: {e}")

    @loader.watcher()
    async def watcher(self, message):
        try:
            if not self._logger_topic or not self._asset_channel:
                return

            sender_id = getattr(message, "sender_id", None)
            if sender_id is None:
                return

            for state_key in list(self._typing_state.keys()):
                chat_key, user_id = state_key
                if user_id == sender_id:
                    if chat_key[0] == "user" and isinstance(message.peer_id, PeerUser):
                        del self._typing_state[state_key]
                    elif chat_key[0] == "chat" and isinstance(message.peer_id, PeerChat) and chat_key[1] == message.peer_id.chat_id:
                        del self._typing_state[state_key]
                    elif chat_key[0] == "channel" and isinstance(message.peer_id, PeerChannel) and chat_key[1] == message.peer_id.channel_id:
                        del self._typing_state[state_key]
        except Exception as e:
            logger.error(f"[STALKER] watcher error: {e}")

    async def _checker_loop(self):
        while True:
            try:
                await asyncio.sleep(CHECK_INTERVAL)
                now = time.time()

                for state_key, ts in list(self._typing_state.items()):
                    timed_out = now - ts["last_ts"] >= CANCEL_TIMEOUT
                    explicitly_cancelled = (
                        ts.get("cancelled_ts") is not None
                        and now - ts["cancelled_ts"] >= CANCEL_GRACE
                    )
                    if timed_out or explicitly_cancelled:
                        chat_key, user_id = state_key
                        del self._typing_state[state_key]
                        asyncio.ensure_future(self._trigger(chat_key, user_id, ts))
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[STALKER] checker_loop error: {e}")

    async def _resolve_safe(self, peer):
        """Resolve entity without crashing on uncached peers; returns None on failure"""
        try:
            return await self._client.get_entity(peer)
        except Exception:
            pass
        try:
            raw_id = (
                getattr(peer, "user_id", None)
                or getattr(peer, "chat_id", None)
                or getattr(peer, "channel_id", None)
            )
            if raw_id is not None:
                return await self._client.get_entity(raw_id)
        except Exception:
            pass
        return None

    async def _trigger(self, chat_key, user_id, ts):
        try:
            sender = await self._resolve_safe(PeerUser(user_id))
            from_name = self._get_display_name(sender) if sender else f"id {user_id}"
            from_uname = self._format_username_row(sender) if sender else ""

            kind, chat_id = chat_key
            if kind == "user":
                chat = sender
                chat_name = from_name
                chat_uname = ""
            else:
                if kind == "chat":
                    chat = await self._resolve_safe(PeerChat(chat_id))
                else:
                    chat = await self._resolve_safe(PeerChannel(chat_id))
                chat_name = self._get_display_name(chat) if chat else f"chat {chat_id}"
                chat_uname = self._format_username_row(chat) if chat else ""

            duration = max(int(ts["last_ts"] - ts["first_ts"]), 0)

            log_text = self.strings["log_entry"].format(
                from_name=from_name,
                from_uname=from_uname,
                chat_name=chat_name,
                chat_uname=chat_uname,
                duration=duration,
                timeout=CANCEL_TIMEOUT,
            )

            await self._send_log(log_text)
        except Exception as e:
            logger.error(f"[STALKER] trigger error: {e}")
