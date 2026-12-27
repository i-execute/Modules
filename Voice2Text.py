# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 0, 4)
# meta developer: Execute_forge.t.me

import asyncio
import html
import logging

from telethon import functions
from telethon.tl.types import DocumentAttributeAudio, DocumentAttributeVideo, MessageMediaDocument, Message

from telethon.tl.types import InputRichMessageHTML
from .. import loader, utils

logger = logging.getLogger("Voice2Text")

POLL_STEP = 1.5
POLL_LIMIT = 24


def _rich_html(text):
    import re

    if not re.search(r"<(?:blockquote|pre|tg-|table|h[1-6])", text, re.I):
        heading, _, body = text.partition("\n")
        if body.strip() and re.fullmatch(r"<b>[^<>]+</b>", heading):
            text = f"{heading}<blockquote>{body.strip()}</blockquote>"
    parts = re.split(r"(<pre\b[^>]*>.*?</pre\s*>)", text, flags=re.I | re.S)
    for index in range(0, len(parts), 2):
        part = re.sub(r"(?:\r?\n[ \t]*|<br\s*/?>)+", "<br>", parts[index], flags=re.I)
        parts[index] = re.sub(r"^<br>|<br>$|(?<=</blockquote>)<br>|<br>(?=<blockquote\b)", "", part, flags=re.I)
    return "".join(parts)


@loader.tds
class Voice2Text(loader.Module):
    strings = {
        "name": "Voice2Text",
        "_cls_doc": "Transcribe voice and round video messages with the built-in premium engine",
        "_cmd_doc_vtt": "Reply to a voice or round video message - transcribe it. Premium accounts only",
        "premium_only": (
            "<b>Telegram Premium required</b>\n"
            "<blockquote>Voice transcription is a premium account feature.</blockquote>"
        ),
        "need_reply": (
            "<b>No media</b>\n"
            "<blockquote>Reply to a voice or round video message first.</blockquote>"
        ),
        "wrong_media": (
            "<b>Nothing to transcribe</b>\n"
            "<blockquote>The reply contains neither a voice message nor a round video.</blockquote>"
        ),
        "working": "<b>Voice2Text</b>\n<blockquote>Transcribing, please wait...</blockquote>",
        "result": "<b>Voice2Text</b>\n<blockquote expandable>{text}</blockquote>",
        "empty_result": "<b>Voice2Text</b>\n<blockquote>The engine returned an empty transcript.</blockquote>",
        "timed_out": "<b>Voice2Text</b>\n<blockquote>Transcription took too long. Try again in a moment.</blockquote>",
        "failed": "<b>Voice2Text</b>\n<blockquote>Failed: <code>{error}</code></blockquote>",
    }

    strings_ru = {
        "name": "Voice2Text",
        "_cls_doc": "Расшифровка голосовых и кружков встроенным премиум-движком",
        "_cmd_doc_vtt": "Реплай на голосовое или кружок - расшифровать. Только для премиум-аккаунтов",
        "premium_only": (
            "<b>Нужен Telegram Premium</b>\n"
            "<blockquote>Расшифровка голосовых - функция премиум-аккаунтов.</blockquote>"
        ),
        "need_reply": (
            "<b>Нет медиа</b>\n"
            "<blockquote>Сначала ответьте на голосовое или кружок.</blockquote>"
        ),
        "wrong_media": (
            "<b>Нечего расшифровывать</b>\n"
            "<blockquote>В ответе нет ни голосового, ни кружка.</blockquote>"
        ),
        "working": "<b>Voice2Text</b>\n<blockquote>Расшифровываю, подождите...</blockquote>",
        "result": "<b>Voice2Text</b>\n<blockquote expandable>{text}</blockquote>",
        "empty_result": "<b>Voice2Text</b>\n<blockquote>Движок вернул пустую расшифровку.</blockquote>",
        "timed_out": "<b>Voice2Text</b>\n<blockquote>Расшифровка затянулась. Попробуйте чуть позже.</blockquote>",
        "failed": "<b>Voice2Text</b>\n<blockquote>Ошибка: <code>{error}</code></blockquote>",
    }

    async def client_ready(self, client, db):
        self._client = client
        self._db = db

    def _pick_media_type(self, msg):
        media = getattr(msg, "media", None)
        doc = getattr(media, "document", None) if isinstance(media, MessageMediaDocument) else None
        if doc is None:
            return None
        for a in doc.attributes or []:
            if isinstance(a, DocumentAttributeAudio) and a.voice:
                return "voice"
            if isinstance(a, DocumentAttributeVideo) and getattr(a, "round_message", False):
                return "round"
        return None

    async def _transcribe_msg(self, reply):
        peer = await self._client.get_input_entity(utils.get_chat_id(reply))
        try:
            req_cls = functions.account.TranscribeAudioRequest
        except AttributeError:
            req_cls = functions.messages.TranscribeAudioRequest
        for _ in range(POLL_LIMIT):
            resp = await self._client(req_cls(peer=peer, msg_id=reply.id))
            text = getattr(resp, "text", "") or ""
            if text.strip() and not getattr(resp, "pending", False):
                return text.strip()
            if not getattr(resp, "pending", False) and text.strip():
                return text.strip()
            await asyncio.sleep(POLL_STEP)
        return None

    @loader.command(
        ru_doc="Реплай на голосовое или кружок - расшифровать премиум-движком. Доступно только премиум-аккаунтам",
        en_doc="Reply to a voice or round video message - transcribe it with the premium engine. Premium accounts only",
    )
    async def vtt(self, message: Message):
        """Reply to a voice or round video message - transcribe it with the premium engine. Premium accounts only"""
        me = await self._client.get_me()
        if not getattr(me, "premium", False):
            await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["premium_only"]), noautolink=True))
            return
        reply = await message.get_reply_message()
        if not reply or not reply.media:
            await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["need_reply"]), noautolink=True))
            return
        if not self._pick_media_type(reply):
            await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["wrong_media"]), noautolink=True))
            return
        progress = self.strings["working"]
        message = await utils.answer(
            message, progress,
            rich_message=InputRichMessageHTML(_rich_html(progress), noautolink=True),
        ) or message
        try:
            text = await self._transcribe_msg(reply)
        except Exception as e:
            logger.exception("[V2T] transcribe failed")
            await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["failed"].format(error=html.escape(str(e)[:300], quote=True))), noautolink=True))
            return
        if text is None:
            await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["timed_out"]), noautolink=True))
            return
        if not text:
            await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["empty_result"]), noautolink=True))
            return
        await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["result"].format(text=html.escape(text))), noautolink=True))
