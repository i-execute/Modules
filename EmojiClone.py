# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 2, 10)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/EmojiClone/MetaBanner.jpeg
# pallet = #4a538d

import asyncio
import io
import logging
import random
import re
import sys

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils
from ..inline.types import InlineCall

DEPS = ["Pillow"]

ADDEMOJI_RE = re.compile(r'^https://t\.me/addemoji/([A-Za-z0-9_]+)$')

PACKS_PER_PAGE = 5


def _install_deps():
    import importlib
    import subprocess

    imp_map = {"Pillow": "PIL"}
    for pkg in DEPS:
        try:
            imp_name = imp_map.get(pkg, pkg)
            try:
                importlib.import_module(imp_name)
            except ImportError:
                subprocess.run(
                    [sys.executable, "-m", "pip", "install", "-U", pkg, "--break-system-packages", "-q"],
                    capture_output=True, timeout=120, check=True,
                )
                importlib.invalidate_caches()
                importlib.import_module(imp_name)
        except Exception as e:
            logger.error(f"[EmojiClone] dep install {pkg}: {e}")


logger = logging.getLogger(__name__)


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
class EmojiClone(loader.Module):
    """Emoji pack cloner"""

    strings = {
        "name": "EmojiClone",
        "state_menu": (
            "<b>EmojiClone</b>\n"
            "<blockquote>Source pack: {source_status}\n"
            "New pack link: {short_status}\n"
            "Pack name: {name_status}</blockquote>"
        ),
        "btn_set_source": "Source pack",
        "btn_set_short": "New Pack Link",
        "btn_set_name": "Pack Name",
        "btn_start": "Start Copy",
        "btn_back": "Back",
        "btn_close": "Close",
        "btn_retry": "Retry",
        "input_source": "Send source emoji pack link:",
        "input_short": "Send new pack link - must be free:",
        "input_name": "Send the name for the new emoji pack:",
        "source_set": (
            "<b>Source Pack Set</b>\n"
            "<blockquote>{link}\n"
            "Emoji: {count}</blockquote>"
        ),
        "source_invalid_format": (
            "<b>Invalid Format</b>\n"
            "<blockquote>Link must start with https://t.me/addemoji/\n"
            "Example: https://t.me/addemoji/MyPack</blockquote>"
        ),
        "source_invalid_resolve": (
            "<b>Pack Not Found</b>\n"
            "<blockquote>Could not find emoji pack at this link.\n"
            "Make sure the link is correct and the pack exists.</blockquote>"
        ),
        "short_set": (
            "<b>New Pack Link Set</b>\n"
            "<blockquote>{link}</blockquote>"
        ),
        "short_invalid_format": (
            "<b>Invalid Format</b>\n"
            "<blockquote>Link must start with https://t.me/addemoji/\n"
            "Example: https://t.me/addemoji/MyNewPack</blockquote>"
        ),
        "short_occupied": (
            "<b>Link Already Taken</b>\n"
            "<blockquote>This short name is already in use.\n"
            "Choose a different link.</blockquote>"
        ),
        "name_set": (
            "<b>Pack Name Set</b>\n"
            "<blockquote>{name}</blockquote>"
        ),
        "no_source": (
            "<b>No Source Pack</b>\n"
            "<blockquote>Set the source pack link first</blockquote>"
        ),
        "no_short": (
            "<b>No New Pack Link</b>\n"
            "<blockquote>Set the new pack link first</blockquote>"
        ),
        "no_name": (
            "<b>No Pack Name</b>\n"
            "<blockquote>Set the pack name first</blockquote>"
        ),
        "copying": (
            "<b>Copying</b>\n"
            "<blockquote>Progress: {current}/{total}\n"
            "Pack: {name}</blockquote>"
        ),
        "floodwait": "\n<blockquote>Got floodwait, waiting {wait} + {rand} seconds</blockquote>",
        "source_not_emoji": (
            "<b>Not an Emoji Pack</b>\n"
            "<blockquote>This link points to a sticker pack. Use Stickerclone for sticker packs.</blockquote>"
        ),
        "done": (
            "<b>Done</b>\n"
            "<blockquote>Pack: <b>{name}</b>\n"
            "Emoji: {count}</blockquote>\n"
            "<blockquote><a href='https://t.me/addemoji/{short}'>Open pack</a></blockquote>"
        ),
        "done_partial": (
            "<b>Done with errors</b>\n"
            "<blockquote>Pack: <b>{name}</b>\n"
            "Copied: {copied}/{total}\n"
            "Failed: {failed}</blockquote>\n"
            "<blockquote><a href='https://t.me/addemoji/{short}'>Open pack</a></blockquote>"
        ),
        "copy_failed": (
            "<b>Copy Failed</b>\n"
            "<blockquote>Could not copy any emoji.\n"
            "Errors: {failed}</blockquote>"
        ),
        "error": (
            "<b>Error</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
        "no_reply_emoji": (
            "<b>No Custom Emoji</b>\n"
            "<blockquote>Reply to a message containing a custom emoji</blockquote>"
        ),
        "status_not_set": "Not set",
        "checking": "Checking...",
        "btn_left": "<",
        "btn_right": ">",
        "eadd_no_packs": (
            "<b>No Packs Found</b>\n"
            "<blockquote>You have not created any emoji packs yet.</blockquote>"
        ),
        "eadd_list": (
            "<b>Eadd - Choose Target Pack</b>\n"
            "<blockquote>Page {page}/{total_pages}\n"
            "Total packs: {total}</blockquote>"
        ),
        "eadd_pack_detail": (
            "<b>Eadd - Pack Selected</b>\n"
            "<blockquote>{title}\n"
            "<a href='https://t.me/addemoji/{short}'>{short}</a>\n"
            "Emoji: {count}</blockquote>"
        ),
        "eadd_btn_select": "Add Here",
        "eadd_input_source": "Send source emoji pack link (https://t.me/addemoji/PackName):",
        "eadd_ask_source": (
            "<b>Target Pack: {title}</b>\n"
            "<blockquote>Send the source emoji pack link to resolve emoji from.</blockquote>"
        ),
        "eadd_source_set": (
            "<b>Source Pack Resolved</b>\n"
            "<blockquote>{link}\n"
            "Emoji: {count}</blockquote>\n"
            "Now send the emoji ID to add."
        ),
        "eadd_btn_id": "Emoji ID",
        "eadd_input_id": "Send the numeric emoji document ID from the resolved source pack:",
        "eadd_id_invalid": (
            "<b>Invalid ID</b>\n"
            "<blockquote>Emoji ID must be a number.</blockquote>"
        ),
        "eadd_id_not_found": (
            "<b>Emoji Not Found</b>\n"
            "<blockquote>No emoji with ID {id} in the resolved source pack.</blockquote>"
        ),
        "eadd_adding": (
            "<b>Adding Emoji</b>\n"
            "<blockquote>Please wait...</blockquote>"
        ),
        "eadd_done": (
            "<b>Emoji Added</b>\n"
            "<blockquote>Pack: <b>{title}</b>\n"
            "Emoji ID: {id}</blockquote>\n"
            "<blockquote><a href='https://t.me/addemoji/{short}'>Open pack</a></blockquote>"
        ),
        "eadd_done_reply": (
            "<b>Emoji Added</b>\n"
            "<blockquote>Pack: <b>{title}</b></blockquote>\n"
            "<blockquote><a href='https://t.me/addemoji/{short}'>Open pack</a></blockquote>"
        ),
        "eadd_fail": (
            "<b>Add Failed</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
    }

    strings_ru = {
        "state_menu": (
            "<b>EmojiClone</b>\n"
            "<blockquote>Исходный пак: {source_status}\n"
            "Ссылка нового пака: {short_status}\n"
            "Название пака: {name_status}</blockquote>"
        ),
        "btn_set_source": "Исходный пак",
        "btn_set_short": "Ссылка нового пака",
        "btn_set_name": "Название пака",
        "btn_start": "Копировать",
        "btn_back": "Назад",
        "btn_close": "Закрыть",
        "btn_retry": "Повторить",
        "input_source": "Отправьте ссылку на исходный пак:",
        "input_short": "Отправьте ссылку для нового пака:",
        "input_name": "Отправьте название для нового эмодзи-пака:",
        "source_set": (
            "<b>Исходный пак задан</b>\n"
            "<blockquote>{link}\n"
            "Эмодзи: {count}</blockquote>"
        ),
        "source_invalid_format": (
            "<b>Неверный формат</b>\n"
            "<blockquote>Ссылка должна начинаться с https://t.me/addemoji/\n"
            "Пример: https://t.me/addemoji/MyPack</blockquote>"
        ),
        "source_invalid_resolve": (
            "<b>Пак не найден</b>\n"
            "<blockquote>Не удалось найти эмодзи-пак по этой ссылке.\n"
            "Убедитесь что ссылка правильная и пак существует.</blockquote>"
        ),
        "short_set": (
            "<b>Ссылка нового пака задана</b>\n"
            "<blockquote>{link}</blockquote>"
        ),
        "short_invalid_format": (
            "<b>Неверный формат</b>\n"
            "<blockquote>Ссылка должна начинаться с https://t.me/addemoji/\n"
            "Пример: https://t.me/addemoji/MyNewPack</blockquote>"
        ),
        "short_occupied": (
            "<b>Ссылка занята</b>\n"
            "<blockquote>Это короткое имя уже используется.\n"
            "Выберите другую ссылку.</blockquote>"
        ),
        "name_set": (
            "<b>Название задано</b>\n"
            "<blockquote>{name}</blockquote>"
        ),
        "no_source": (
            "<b>Нет исходного пака</b>\n"
            "<blockquote>Сначала укажите ссылку на исходный пак</blockquote>"
        ),
        "no_short": (
            "<b>Нет ссылки нового пака</b>\n"
            "<blockquote>Сначала укажите ссылку для нового пака</blockquote>"
        ),
        "no_name": (
            "<b>Нет названия</b>\n"
            "<blockquote>Сначала укажите название пака</blockquote>"
        ),
        "copying": (
            "<b>Копирование</b>\n"
            "<blockquote>Прогресс: {current}/{total}\n"
            "Пак: {name}</blockquote>"
        ),
        "floodwait": "\n<blockquote>Словил флудвейт, жду {wait} + {rand} секунд</blockquote>",
        "source_not_emoji": (
            "<b>Это не эмодзи-пак</b>\n"
            "<blockquote>По ссылке стикерпак. Для стикерпаков используйте Stickerclone.</blockquote>"
        ),
        "done": (
            "<b>Готово</b>\n"
            "<blockquote>Пак: <b>{name}</b>\n"
            "Эмодзи: {count}</blockquote>\n"
            "<blockquote><a href='https://t.me/addemoji/{short}'>Открыть пак</a></blockquote>"
        ),
        "done_partial": (
            "<b>Готово с ошибками</b>\n"
            "<blockquote>Пак: <b>{name}</b>\n"
            "Скопировано: {copied}/{total}\n"
            "Ошибок: {failed}</blockquote>\n"
            "<blockquote><a href='https://t.me/addemoji/{short}'>Открыть пак</a></blockquote>"
        ),
        "copy_failed": (
            "<b>Ошибка копирования</b>\n"
            "<blockquote>Не удалось скопировать ни одного эмодзи.\n"
            "Ошибок: {failed}</blockquote>"
        ),
        "error": (
            "<b>Ошибка</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
        "no_reply_emoji": (
            "<b>Нет кастомного эмодзи</b>\n"
            "<blockquote>Ответьте на сообщение с кастомным эмодзи</blockquote>"
        ),
        "status_not_set": "Не задано",
        "checking": "Проверяем...",
        "btn_left": "<",
        "btn_right": ">",
        "eadd_no_packs": (
            "<b>Паки не найдены</b>\n"
            "<blockquote>У вас пока нет созданных эмодзи-паков.</blockquote>"
        ),
        "eadd_list": (
            "<b>Eadd - Выбор пака</b>\n"
            "<blockquote>Страница {page}/{total_pages}\n"
            "Всего паков: {total}</blockquote>"
        ),
        "eadd_pack_detail": (
            "<b>Eadd - Пак выбран</b>\n"
            "<blockquote>{title}\n"
            "<a href='https://t.me/addemoji/{short}'>{short}</a>\n"
            "Эмодзи: {count}</blockquote>"
        ),
        "eadd_btn_select": "Добавить сюда",
        "eadd_input_source": "Отправьте ссылку на исходный пак (https://t.me/addemoji/PackName):",
        "eadd_ask_source": (
            "<b>Целевой пак: {title}</b>\n"
            "<blockquote>Отправьте ссылку на исходный эмодзи-пак для получения эмодзи.</blockquote>"
        ),
        "eadd_source_set": (
            "<b>Исходный пак получен</b>\n"
            "<blockquote>{link}\n"
            "Эмодзи: {count}</blockquote>\n"
            "Теперь отправьте ID эмодзи для добавления."
        ),
        "eadd_btn_id": "ID эмодзи",
        "eadd_input_id": "Отправьте числовой ID эмодзи из полученного исходного пака:",
        "eadd_id_invalid": (
            "<b>Неверный ID</b>\n"
            "<blockquote>ID эмодзи должен быть числом.</blockquote>"
        ),
        "eadd_id_not_found": (
            "<b>Эмодзи не найден</b>\n"
            "<blockquote>Эмодзи с ID {id} не найден в полученном исходном паке.</blockquote>"
        ),
        "eadd_adding": (
            "<b>Добавление эмодзи</b>\n"
            "<blockquote>Пожалуйста, подождите...</blockquote>"
        ),
        "eadd_done": (
            "<b>Эмодзи добавлен</b>\n"
            "<blockquote>Пак: <b>{title}</b>\n"
            "ID эмодзи: {id}</blockquote>\n"
            "<blockquote><a href='https://t.me/addemoji/{short}'>Открыть пак</a></blockquote>"
        ),
        "eadd_done_reply": (
            "<b>Эмодзи добавлен</b>\n"
            "<blockquote>Пак: <b>{title}</b></blockquote>\n"
            "<blockquote><a href='https://t.me/addemoji/{short}'>Открыть пак</a></blockquote>"
        ),
        "eadd_fail": (
            "<b>Ошибка добавления</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
    }

    def __init__(self):
        self._state = {
            "source_link": None,
            "source_short": None,
            "source_documents": None,
            "new_short": None,
            "name": None,
        }
        self._eadd_state = {
            "packs": [],
            "page": 0,
            "target_short": None,
            "target_title": None,
            "target_count": None,
            "source_link": None,
            "source_documents": None,
            "reply_doc": None,
        }

    async def client_ready(self, client, db):
        self._client = client
        await asyncio.to_thread(_install_deps)

    def _get_emoji_alt(self, doc) -> str:
        try:
            from telethon.tl.types import DocumentAttributeCustomEmoji, DocumentAttributeSticker
            for attr in doc.attributes:
                if isinstance(attr, (DocumentAttributeCustomEmoji, DocumentAttributeSticker)):
                    return attr.alt or "\u2b50"
        except Exception:
            pass
        return "\u2b50"

    def _extract_reply_emoji_doc_id(self, message) -> int | None:
        from telethon.tl.types import MessageEntityCustomEmoji
        if not message:
            return None
        entities = getattr(message, "entities", None) or []
        for ent in entities:
            if isinstance(ent, MessageEntityCustomEmoji):
                return ent.document_id
        return None

    async def _resolve_doc_by_id(self, document_id: int):
        from telethon.tl.functions.messages import GetCustomEmojiDocumentsRequest
        try:
            docs = await self._client(GetCustomEmojiDocumentsRequest(document_id=[document_id]))
            if docs:
                return docs[0]
        except Exception as e:
            logger.error(f"[EmojiClone] _resolve_doc_by_id {document_id}: {e}")
        return None

    async def _with_floodwait(self, func, call, text):
        from telethon.errors import FloodWaitError
        while True:
            try:
                return await func()
            except FloodWaitError as e:
                wait = e.seconds
                extra = random.randint(1, 10)
                logger.info(f"[EmojiClone] FloodWait {wait}s, sleeping {wait + extra}s")
                try:
                    await self._edit_rich(call, text + self.strings["floodwait"].format(wait=wait, rand=extra))
                except Exception:
                    pass
                await asyncio.sleep(wait + extra)

    async def _upload_emoji_doc(self, doc):
        from telethon.errors import FloodWaitError
        from telethon.tl.functions.messages import UploadMediaRequest
        from telethon.tl.types import (
            InputPeerSelf,
            InputMediaUploadedDocument,
            DocumentAttributeFilename,
            DocumentAttributeCustomEmoji,
            InputStickerSetEmpty,
            InputDocument,
        )
        try:
            buf = io.BytesIO()
            await self._client.download_file(doc, buf)
            raw = buf.getvalue()
            mime = doc.mime_type or "application/x-tgsticker"
            alt = self._get_emoji_alt(doc)

            if mime == "application/x-tgsticker":
                fname = "emoji.tgs"
            elif mime == "video/webm":
                fname = "emoji.webm"
            else:
                fname = "emoji.webp"

            file_buf = io.BytesIO(raw)
            file_buf.name = fname
            uploaded = await self._client.upload_file(file_buf)

            media = InputMediaUploadedDocument(
                file=uploaded,
                mime_type=mime,
                attributes=[
                    DocumentAttributeFilename(file_name=fname),
                    DocumentAttributeCustomEmoji(
                        alt=alt,
                        stickerset=InputStickerSetEmpty(),
                        free=False,
                        text_color=False,
                    ),
                ],
            )

            result = await self._client(UploadMediaRequest(peer=InputPeerSelf(), media=media))
            d = result.document
            return InputDocument(d.id, d.access_hash, d.file_reference), alt

        except FloodWaitError:
            raise
        except Exception as e:
            logger.error(f"[EmojiClone] _upload_emoji_doc: {e}")
            return None, None

    async def _copy_one(self, doc, short_name, title, create):
        from telethon.tl.functions.stickers import CreateStickerSetRequest, AddStickerToSetRequest
        from telethon.tl.types import InputStickerSetShortName, InputStickerSetItem, InputUserSelf

        input_doc, alt = await self._upload_emoji_doc(doc)
        if input_doc is None:
            return False
        item = InputStickerSetItem(document=input_doc, emoji=alt)
        if create:
            await self._client(CreateStickerSetRequest(
                user_id=InputUserSelf(),
                title=title,
                short_name=short_name,
                stickers=[item],
                emojis=True,
            ))
        else:
            await self._client(AddStickerToSetRequest(
                stickerset=InputStickerSetShortName(short_name=short_name),
                sticker=item,
            ))
        return True

    async def _get_own_packs(self, emojis: bool):
        from telethon.tl.functions.messages import GetMyStickersRequest
        packs = []
        seen = set()
        offset_id = 0
        for _ in range(50):
            result = await self._client(GetMyStickersRequest(offset_id=offset_id, limit=100))
            sets = [item.set for item in result.sets if item.set.id not in seen]
            if not sets:
                break
            for pack in sets:
                seen.add(pack.id)
                if bool(getattr(pack, "emojis", False)) == emojis:
                    packs.append(pack)
            offset_id = sets[-1].id
            if len(seen) >= (getattr(result, "count", 0) or 0):
                break
        return packs

    async def _try_resolve_pack(self, short_name: str):
        from telethon.tl.functions.messages import GetStickerSetRequest
        from telethon.tl.types import InputStickerSetShortName
        try:
            result = await self._client(GetStickerSetRequest(
                stickerset=InputStickerSetShortName(short_name=short_name),
                hash=random.randint(-2147483647, 2147483647),
            ))
            return result
        except Exception as e:
            logger.info(f"[EmojiClone] _try_resolve_pack '{short_name}': {e}")
            return None

    def _extract_short_name(self, link: str):
        m = ADDEMOJI_RE.match(link.strip())
        if m:
            return m.group(1)
        return None

    def _format_state_menu(self):
        s = self._state
        source_status = s["source_link"] if s["source_link"] else self.strings["status_not_set"]
        short_status = f"https://t.me/addemoji/{s['new_short']}" if s["new_short"] else self.strings["status_not_set"]
        name_status = s["name"] if s["name"] else self.strings["status_not_set"]
        return self.strings["state_menu"].format(
            source_status=source_status,
            short_status=short_status,
            name_status=name_status,
        )

    def _get_state_markup(self):
        return [
            [
                {"text": self.strings["btn_set_source"], "input": self.strings["input_source"], "handler": self._cb_set_source, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_set_short"], "input": self.strings["input_short"], "handler": self._cb_set_short, "style": "primary"},
                {"text": self.strings["btn_set_name"], "input": self.strings["input_name"], "handler": self._cb_set_name, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_start"], "callback": self._cb_start, "style": "success"},
                {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
            ],
        ]

    def _format_eadd_list(self):
        s = self._eadd_state
        packs = s["packs"]
        page = s["page"]
        total = len(packs)
        total_pages = max(1, (total + PACKS_PER_PAGE - 1) // PACKS_PER_PAGE)
        return self.strings["eadd_list"].format(
            page=page + 1,
            total_pages=total_pages,
            total=total,
        )

    def _get_eadd_list_markup(self):
        s = self._eadd_state
        packs = s["packs"]
        page = s["page"]
        total = len(packs)
        total_pages = max(1, (total + PACKS_PER_PAGE - 1) // PACKS_PER_PAGE)

        start = page * PACKS_PER_PAGE
        end = min(start + PACKS_PER_PAGE, total)
        page_packs = packs[start:end]

        pack_buttons = []
        for i, pack in enumerate(page_packs):
            pack_buttons.append({
                "text": pack.title[:32],
                "callback": self._cb_eadd_pack_btn,
                "args": (start + i,),
                "style": "primary",
            })

        rows = [[b] for b in pack_buttons]

        nav_row = []
        if page > 0:
            nav_row.append({"text": self.strings["btn_left"], "callback": self._cb_eadd_page_left, "style": "primary"})
        if page < total_pages - 1:
            nav_row.append({"text": self.strings["btn_right"], "callback": self._cb_eadd_page_right, "style": "primary"})
        if nav_row:
            rows.append(nav_row)

        rows.append([{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}])
        return rows

    async def _cb_state_menu(self, call: InlineCall):
        await self._edit_rich(call, self._format_state_menu(), reply_markup=self._get_state_markup())

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    async def _cb_set_source(self, call: InlineCall, query: str):
        link = query.strip()
        short_name = self._extract_short_name(link)

        if not short_name:
            await self._edit_rich(
                call,
                self.strings["source_invalid_format"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["input_source"], "handler": self._cb_set_source, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"},
                    ],
                ],
            )
            return

        await self._edit_rich(call, self.strings["checking"])
        result = await self._try_resolve_pack(short_name)

        if not result or not result.documents:
            await self._edit_rich(
                call,
                self.strings["source_invalid_resolve"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["input_source"], "handler": self._cb_set_source, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"},
                    ],
                ],
            )
            return

        if not getattr(result.set, "emojis", False):
            await self._edit_rich(
                call,
                self.strings["source_not_emoji"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["input_source"], "handler": self._cb_set_source, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"},
                    ],
                ],
            )
            return

        self._state["source_link"] = link
        self._state["source_short"] = short_name
        self._state["source_documents"] = result.documents

        await self._edit_rich(
            call,
            self.strings["source_set"].format(link=link, count=len(result.documents)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
        )

    async def _cb_set_short(self, call: InlineCall, query: str):
        link = query.strip()
        short_name = self._extract_short_name(link)

        if not short_name:
            await self._edit_rich(
                call,
                self.strings["short_invalid_format"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["input_short"], "handler": self._cb_set_short, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"},
                    ],
                ],
            )
            return

        await self._edit_rich(call, self.strings["checking"])
        result = await self._try_resolve_pack(short_name)

        if result is not None:
            await self._edit_rich(
                call,
                self.strings["short_occupied"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["input_short"], "handler": self._cb_set_short, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"},
                    ],
                ],
            )
            return

        self._state["new_short"] = short_name

        await self._edit_rich(
            call,
            self.strings["short_set"].format(link=link),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
        )

    async def _cb_set_name(self, call: InlineCall, query: str):
        name = query.strip()
        self._state["name"] = name if name else None
        await self._edit_rich(
            call,
            self.strings["name_set"].format(name=name),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
        )

    async def _cb_start(self, call: InlineCall):
        if not self._state["source_documents"]:
            await self._edit_rich(
                call,
                self.strings["no_source"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
            )
            return

        if not self._state["new_short"]:
            await self._edit_rich(
                call,
                self.strings["no_short"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
            )
            return

        if not self._state["name"]:
            await self._edit_rich(
                call,
                self.strings["no_name"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
            )
            return

        from telethon.tl.functions.messages import UninstallStickerSetRequest
        from telethon.tl.types import InputStickerSetShortName
        from telethon.errors.rpcerrorlist import PackShortNameOccupiedError

        documents = self._state["source_documents"]
        pack_title = self._state["name"]
        short_name = self._state["new_short"]
        total = len(documents)

        pack_created = False
        copied = 0
        failed = 0

        for i, doc in enumerate(documents, 1):
            text = self.strings["copying"].format(current=i, total=total, name=pack_title)
            try:
                await self._edit_rich(call, text)
            except Exception:
                pass

            try:
                ok = await self._with_floodwait(
                    lambda: self._copy_one(doc, short_name, pack_title, not pack_created),
                    call,
                    text,
                )
            except PackShortNameOccupiedError:
                await self._edit_rich(
                    call,
                    self.strings["short_occupied"],
                    reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
                )
                return
            except Exception as e:
                logger.error(f"[EmojiClone] add emoji {i}/{total}: {e}")
                failed += 1
                continue

            if not ok:
                failed += 1
                continue
            pack_created = True
            copied += 1

        if not pack_created:
            await self._edit_rich(
                call,
                self.strings["copy_failed"].format(failed=failed),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
            )
            return

        try:
            await self._client(UninstallStickerSetRequest(
                stickerset=InputStickerSetShortName(short_name=short_name)
            ))
        except Exception:
            pass

        self._state = {
            "source_link": None,
            "source_short": None,
            "source_documents": None,
            "new_short": None,
            "name": None,
        }

        if failed == 0:
            await self._edit_rich(
                call,
                self.strings["done"].format(name=pack_title, count=copied, short=short_name),
                reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
            )
        else:
            await self._edit_rich(
                call,
                self.strings["done_partial"].format(
                    name=pack_title, copied=copied, total=total, failed=failed, short=short_name
                ),
                reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
            )

    async def _cb_eadd_page_left(self, call: InlineCall):
        s = self._eadd_state
        if s["page"] <= 0:
            await call.answer()
            return
        s["page"] -= 1
        await self._edit_rich(call, self._format_eadd_list(), reply_markup=self._get_eadd_list_markup())

    async def _cb_eadd_page_right(self, call: InlineCall):
        s = self._eadd_state
        total = len(s["packs"])
        total_pages = max(1, (total + PACKS_PER_PAGE - 1) // PACKS_PER_PAGE)
        if s["page"] >= total_pages - 1:
            await call.answer()
            return
        s["page"] += 1
        await self._edit_rich(call, self._format_eadd_list(), reply_markup=self._get_eadd_list_markup())

    async def _cb_eadd_pack_btn(self, call: InlineCall, pack_index: int):
        s = self._eadd_state
        pack = s["packs"][pack_index]
        await self._edit_rich(
            call,
            self.strings["eadd_pack_detail"].format(
                title=utils.escape_html(pack.title),
                short=pack.short_name,
                count=pack.count,
            ),
            reply_markup=[
                [
                    {"text": self.strings["eadd_btn_select"], "callback": self._cb_eadd_confirm_select, "args": (pack_index,), "style": "success"},
                    {"text": self.strings["btn_back"], "callback": self._cb_eadd_back_list, "style": "danger"},
                ],
            ],
        )

    async def _cb_eadd_back_list(self, call: InlineCall):
        await self._edit_rich(call, self._format_eadd_list(), reply_markup=self._get_eadd_list_markup())

    async def _cb_eadd_confirm_select(self, call: InlineCall, pack_index: int):
        s = self._eadd_state
        pack = s["packs"][pack_index]
        s["target_short"] = pack.short_name
        s["target_title"] = utils.escape_html(pack.title)
        s["target_count"] = pack.count
        logger.info(f"[EmojiClone] eadd target selected: {pack.short_name}")

        reply_doc = s.get("reply_doc")
        if reply_doc is not None:
            await self._eadd_do_add_reply(call, reply_doc)
            return

        await self._edit_rich(
            call,
            self.strings["eadd_ask_source"].format(title=pack.title),
            reply_markup=[
                [
                    {"text": self.strings["btn_set_source"], "input": self.strings["eadd_input_source"], "handler": self._cb_eadd_set_source, "style": "primary"},
                    {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                ],
            ],
        )

    async def _eadd_do_add_reply(self, call: InlineCall, doc):
        s = self._eadd_state
        target_short = s["target_short"]
        target_title = s["target_title"]
        text = self.strings["eadd_adding"]

        await self._edit_rich(call, text)

        try:
            ok = await self._with_floodwait(
                lambda: self._copy_one(doc, target_short, target_title, False),
                call,
                text,
            )
            if not ok:
                raise Exception("upload failed")
        except Exception as e:
            logger.error(f"[EmojiClone] eadd reply add error: {e}")
            await self._edit_rich(
                call,
                self.strings["eadd_fail"].format(error=escape_attribute(str(e))),
                reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
            )
            return

        logger.info(f"[EmojiClone] eadd reply: added emoji {doc.id} to {target_short}")
        s["reply_doc"] = None

        await self._edit_rich(
            call,
            self.strings["eadd_done_reply"].format(title=target_title, short=target_short),
            reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
        )

    async def _cb_eadd_set_source(self, call: InlineCall, query: str):
        link = query.strip()
        short_name = self._extract_short_name(link)

        if not short_name:
            await self._edit_rich(
                call,
                self.strings["source_invalid_format"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["eadd_input_source"], "handler": self._cb_eadd_set_source, "style": "primary"},
                        {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                    ],
                ],
            )
            return

        await self._edit_rich(call, self.strings["checking"])
        result = await self._try_resolve_pack(short_name)

        if not result or not result.documents:
            await self._edit_rich(
                call,
                self.strings["source_invalid_resolve"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["eadd_input_source"], "handler": self._cb_eadd_set_source, "style": "primary"},
                        {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                    ],
                ],
            )
            return

        if not getattr(result.set, "emojis", False):
            await self._edit_rich(
                call,
                self.strings["source_not_emoji"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["eadd_input_source"], "handler": self._cb_eadd_set_source, "style": "primary"},
                        {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                    ],
                ],
            )
            return

        s = self._eadd_state
        s["source_link"] = link
        s["source_documents"] = {doc.id: doc for doc in result.documents}
        logger.info(f"[EmojiClone] eadd source resolved: {short_name}, {len(result.documents)} emoji")

        await self._edit_rich(
            call,
            self.strings["eadd_source_set"].format(link=link, count=len(result.documents)),
            reply_markup=[
                [
                    {"text": self.strings["eadd_btn_id"], "input": self.strings["eadd_input_id"], "handler": self._cb_eadd_set_id, "style": "primary"},
                    {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                ],
            ],
        )

    async def _cb_eadd_set_id(self, call: InlineCall, query: str):
        s = self._eadd_state
        raw_id = query.strip()

        try:
            emoji_id = int(raw_id)
        except ValueError:
            await self._edit_rich(
                call,
                self.strings["eadd_id_invalid"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["eadd_input_id"], "handler": self._cb_eadd_set_id, "style": "primary"},
                        {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                    ],
                ],
            )
            return

        doc = (s["source_documents"] or {}).get(emoji_id)
        if not doc:
            await self._edit_rich(
                call,
                self.strings["eadd_id_not_found"].format(id=emoji_id),
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["eadd_input_id"], "handler": self._cb_eadd_set_id, "style": "primary"},
                        {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                    ],
                ],
            )
            return

        target_short = s["target_short"]
        text = self.strings["eadd_adding"]
        await self._edit_rich(call, text)

        try:
            ok = await self._with_floodwait(
                lambda: self._copy_one(doc, target_short, s["target_title"], False),
                call,
                text,
            )
            if not ok:
                raise Exception("upload failed")
        except Exception as e:
            logger.error(f"[EmojiClone] eadd add error: {e}")
            await self._edit_rich(
                call,
                self.strings["eadd_fail"].format(error=escape_attribute(str(e))),
                reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
            )
            return

        logger.info(f"[EmojiClone] eadd: added emoji {emoji_id} to {target_short}")

        await self._edit_rich(
            call,
            self.strings["eadd_done"].format(title=s["target_title"], id=emoji_id, short=target_short),
            reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
        )

    @loader.command(
        ru_doc="Открыть меню клонирования эмодзи-пака",
        en_doc="Open emoji pack cloner menu",
    )
    async def eclone(self, message):
        """Open emoji pack cloner menu"""
        await self._form_rich(
            text=self._format_state_menu(),
            message=message,
            reply_markup=self._get_state_markup(),
            silent=True,
        )

    @loader.command(
        ru_doc="Добавить эмодзи в свой пак - без реплая открывает меню выбора пака и исходника, в реплай на эмодзи добавляет напрямую",
        en_doc="Add emoji to your own pack - without reply opens pack and source menu, reply to a custom emoji adds it directly",
    )
    async def eadd(self, message):
        """Add emoji to your own pack - without reply opens pack and source menu, reply to a custom emoji adds it directly"""
        reply = await message.get_reply_message()
        reply_doc = None

        if reply:
            doc_id = self._extract_reply_emoji_doc_id(reply)
            if doc_id is not None:
                reply_doc = await self._resolve_doc_by_id(doc_id)
                if reply_doc:
                    logger.info(f"[EmojiClone] eadd reply emoji doc_id={doc_id} resolved")
                else:
                    logger.warning(f"[EmojiClone] eadd reply emoji doc_id={doc_id} resolve failed")

        packs = await self._get_own_packs(emojis=True)
        logger.info(f"[EmojiClone] eadd: {len(packs)} own emoji packs found, reply_doc={'yes' if reply_doc else 'no'}")

        self._eadd_state = {
            "packs": packs,
            "page": 0,
            "target_short": None,
            "target_title": None,
            "target_count": None,
            "source_link": None,
            "source_documents": None,
            "reply_doc": reply_doc,
        }

        if not packs:
            await self._form_rich(
                text=self.strings["eadd_no_packs"],
                message=message,
                reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
                silent=True,
            )
            return

        await self._form_rich(
            text=self._format_eadd_list(),
            message=message,
            reply_markup=self._get_eadd_list_markup(),
            silent=True,
        )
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
