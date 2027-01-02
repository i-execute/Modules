# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 1, 10)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Gift2Sticker/MetaBanner.jpeg
# pallet = #32537e

from telethon.tl.types import Message
from telethon.tl.functions.payments import GetUniqueStarGiftRequest, GetSavedStarGiftsRequest, GetStarGiftsRequest
from telethon.tl.functions.payments import GetPaymentFormRequest
from telethon.tl.types import TextWithEntities
from telethon.tl.types import InputInvoiceStarGift
import io
import re
import asyncio

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader
from ..inline.types import InlineCall

NFT_LINK_PATTERN = re.compile(r'(?:https?://)?(?:t\.me/nft/)?([A-Za-z][\w-]+-\d+)$')
GIFT_ID_PATTERN = re.compile(r'^\d{19}$')


def _escape(text):
    if not text:
        return ""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _parse_nft_slug(text):
    text = text.strip()
    m = NFT_LINK_PATTERN.match(text)
    if m:
        return m.group(1)
    if re.match(r'^[A-Za-z][\w-]+-\d+$', text):
        return text
    return None


def _is_custom_emoji_doc(doc):
    from telethon.tl.types import DocumentAttributeCustomEmoji
    for attr in getattr(doc, 'attributes', []):
        if isinstance(attr, DocumentAttributeCustomEmoji):
            return True
    return False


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
class Gift2Sticker(loader.Module):
    """Convert NFT gift link to sticker"""

    strings = {
        "name": "Gift2Sticker",

        "main_menu": (
            "<b>Gift2Sticker</b>\n"
            "<blockquote>Choose input method</blockquote>"
        ),

        "loading": "<b>Loading...</b>",

        "sending_progress": (
            "<b>Sending stickers</b>\n"
            "<blockquote>{current}/{total} sent</blockquote>"
        ),

        "done": (
            "<b>Done</b>\n"
            "<blockquote>{sent} sticker(s) sent</blockquote>"
        ),

        "gift_info": (
            "<b>NFT Gift: {title}</b>\n"
            "<blockquote>"
            "Slug: {slug}\n"
            "Model: {model}\n"
            "Pattern: {pattern}\n"
            "Backdrop: {backdrop}"
            "</blockquote>"
        ),

        "hidden_gift_info": (
            "<b>Hidden Gift</b>\n"
            "<blockquote>"
            "ID: <code>{id}</code>\n"
            "Price: {stars} stars"
            "</blockquote>"
        ),

        "err_no_arg": (
            "<b>Error</b>\n"
            "<blockquote>Provide a gift link or slug</blockquote>"
        ),

        "err_invalid_link": (
            "<b>Error</b>\n"
            "<blockquote>Invalid gift link or slug</blockquote>"
        ),

        "err_not_found": (
            "<b>Error</b>\n"
            "<blockquote>Gift not found</blockquote>"
        ),

        "err_no_sticker": (
            "<b>Error</b>\n"
            "<blockquote>No sticker found for this gift</blockquote>"
        ),

        "err_send_failed": (
            "<b>Error</b>\n"
            "<blockquote>Failed to send sticker</blockquote>"
        ),

        "err_no_gifts": (
            "<b>Error</b>\n"
            "<blockquote>No gifts found</blockquote>"
        ),

        "err_invalid_index": (
            "<b>Error</b>\n"
            "<blockquote>Invalid index. Valid range: 0-{max}</blockquote>"
        ),

        "err_invalid_id": (
            "<b>Error</b>\n"
            "<blockquote>Invalid gift ID (must be 19 digits)</blockquote>"
        ),

        "err_user_not_found": (
            "<b>Error</b>\n"
            "<blockquote>User not found</blockquote>"
        ),

        "err_no_saved_gifts": (
            "<b>Error</b>\n"
            "<blockquote>User has no saved gifts</blockquote>"
        ),

        "stopped": (
            "<b>Stopped</b>\n"
            "<blockquote>{sent} sticker(s) sent</blockquote>"
        ),

        "btn_input_nft_link": "NFT link",
        "input_nft_link": "Enter NFT link or slug:",
        "btn_input_index": "Index",
        "input_index": "Enter gift index:",
        "btn_input_gift_id": "Gift ID",
        "input_gift_id": "Enter gift ID:",
        "btn_input_username": "User",
        "input_username": "Enter username or ID:",

        "btn_nft_link": "NFT Link",
        "btn_index": "Index",
        "btn_gift_id": "Gift ID",
        "btn_from_profile": "From Profile",
        "btn_back": "Back",
        "btn_kill": "Kill",
        "btn_new_sticker": "New Sticker",
        "btn_close": "Close",
    }

    strings_ru = {
        "main_menu": (
            "<b>Gift2Sticker</b>\n"
            "<blockquote>Выберите способ ввода</blockquote>"
        ),

        "loading": "<b>Загрузка...</b>",

        "sending_progress": (
            "<b>Отправка стикеров</b>\n"
            "<blockquote>Отправлено {current}/{total}</blockquote>"
        ),

        "done": (
            "<b>Готово</b>\n"
            "<blockquote>Отправлено {sent} стикер(ов)</blockquote>"
        ),

        "gift_info": (
            "<b>NFT подарок: {title}</b>\n"
            "<blockquote>"
            "Slug: {slug}\n"
            "Модель: {model}\n"
            "Паттерн: {pattern}\n"
            "Фон: {backdrop}"
            "</blockquote>"
        ),

        "hidden_gift_info": (
            "<b>Скрытый подарок</b>\n"
            "<blockquote>"
            "ID: <code>{id}</code>\n"
            "Цена: {stars} звезд"
            "</blockquote>"
        ),

        "err_no_arg": (
            "<b>Ошибка</b>\n"
            "<blockquote>Укажите ссылку или slug подарка</blockquote>"
        ),

        "err_invalid_link": (
            "<b>Ошибка</b>\n"
            "<blockquote>Неверная ссылка или slug подарка</blockquote>"
        ),

        "err_not_found": (
            "<b>Ошибка</b>\n"
            "<blockquote>Подарок не найден</blockquote>"
        ),

        "err_no_sticker": (
            "<b>Ошибка</b>\n"
            "<blockquote>Стикер для этого подарка не найден</blockquote>"
        ),

        "err_send_failed": (
            "<b>Ошибка</b>\n"
            "<blockquote>Не удалось отправить стикер</blockquote>"
        ),

        "err_no_gifts": (
            "<b>Ошибка</b>\n"
            "<blockquote>Подарки не найдены</blockquote>"
        ),

        "err_invalid_index": (
            "<b>Ошибка</b>\n"
            "<blockquote>Неверный индекс. Допустимый диапазон: 0-{max}</blockquote>"
        ),

        "err_invalid_id": (
            "<b>Ошибка</b>\n"
            "<blockquote>Неверный ID подарка (должен быть 19 цифр)</blockquote>"
        ),

        "err_user_not_found": (
            "<b>Ошибка</b>\n"
            "<blockquote>Пользователь не найден</blockquote>"
        ),

        "err_no_saved_gifts": (
            "<b>Ошибка</b>\n"
            "<blockquote>У пользователя нет сохранённых подарков</blockquote>"
        ),

        "stopped": (
            "<b>Остановлено</b>\n"
            "<blockquote>Отправлено {sent} стикер(ов)</blockquote>"
        ),

        "btn_input_nft_link": "Ссылка NFT",
        "input_nft_link": "Введите NFT ссылку или slug:",
        "btn_input_index": "Индекс",
        "input_index": "Введите индекс подарка:",
        "btn_input_gift_id": "ID подарка",
        "input_gift_id": "Введите ID подарка:",
        "btn_input_username": "Пользователь",
        "input_username": "Введите username или ID:",

        "btn_nft_link": "NFT Link",
        "btn_index": "Index",
        "btn_gift_id": "Gift ID",
        "btn_from_profile": "From Profile",
        "btn_back": "Назад",
        "btn_kill": "Стоп",
        "btn_new_sticker": "Новый стикер",
        "btn_close": "Закрыть",
    }

    def __init__(self):
        self._kill_flag = False
        self._chat_id = None
        self._reply_id = None

    async def client_ready(self, client, db):
        self._client = client

    def _main_menu_markup(self):
        return [
            [
                {"text": self.strings["btn_nft_link"], "callback": self._cb_nft_link, "style": "primary"},
                {"text": self.strings["btn_index"], "callback": self._cb_index, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_gift_id"], "callback": self._cb_gift_id, "style": "primary"},
                {"text": self.strings["btn_from_profile"], "callback": self._cb_from_profile, "style": "primary"},
            ],
        ]

    async def _cb_main_menu(self, call: InlineCall):
        self._kill_flag = False
        await self._edit_rich(
            call,
            self.strings["main_menu"],
            reply_markup=self._main_menu_markup(),
        )

    async def _cb_nft_link(self, call: InlineCall):
        await self._edit_rich(
            call,
            self.strings["main_menu"],
            reply_markup=[
                [
                    {"text": self.strings["btn_input_nft_link"], "input": self.strings["input_nft_link"], "handler": self._handle_nft_link, "style": "primary"},
                    {"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"},
                ],
            ],
        )

    async def _cb_index(self, call: InlineCall):
        await self._edit_rich(
            call,
            self.strings["main_menu"],
            reply_markup=[
                [
                    {"text": self.strings["btn_input_index"], "input": self.strings["input_index"], "handler": self._handle_index, "style": "primary"},
                    {"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"},
                ],
            ],
        )

    async def _cb_gift_id(self, call: InlineCall):
        await self._edit_rich(
            call,
            self.strings["main_menu"],
            reply_markup=[
                [
                    {"text": self.strings["btn_input_gift_id"], "input": self.strings["input_gift_id"], "handler": self._handle_gift_id, "style": "primary"},
                    {"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"},
                ],
            ],
        )

    async def _cb_from_profile(self, call: InlineCall):
        await self._edit_rich(
            call,
            self.strings["main_menu"],
            reply_markup=[
                [
                    {"text": self.strings["btn_input_username"], "input": self.strings["input_username"], "handler": self._handle_from_profile, "style": "primary"},
                    {"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"},
                ],
            ],
        )

    async def _cb_kill(self, call: InlineCall):
        self._kill_flag = True
        await call.answer("Stopping...")

    def _done_markup(self):
        return [
            [
                {"text": self.strings["btn_new_sticker"], "callback": self._cb_main_menu, "style": "success"},
                {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
            ],
        ]

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    async def _send_sticker_doc(self, chat_id, doc, reply_id=None):
        from telethon.tl.types import (
            DocumentAttributeCustomEmoji,
            DocumentAttributeImageSize,
            DocumentAttributeSticker,
            InputStickerSetEmpty,
        )

        is_ce = _is_custom_emoji_doc(doc)

        if not is_ce:
            try:
                data = await self._client.download_media(doc, bytes)
                if not data:
                    return False
                f = io.BytesIO(data)
                f.name = "sticker.tgs"
                await self._client.send_file(chat_id, f, reply_to=reply_id)
                return True
            except Exception:
                return False

        try:
            data = await self._client.download_media(doc, bytes)
            if not data:
                return False

            f = io.BytesIO(data)
            f.name = "sticker.tgs"

            alt_emoji = ""
            for attr in getattr(doc, 'attributes', []):
                if isinstance(attr, DocumentAttributeCustomEmoji):
                    alt_emoji = getattr(attr, 'alt', '') or ''

            attrs = [
                DocumentAttributeImageSize(w=512, h=512),
                DocumentAttributeSticker(
                    alt=alt_emoji or '',
                    stickerset=InputStickerSetEmpty(),
                    mask=None,
                    mask_coords=None,
                ),
            ]

            await self._client.send_file(
                chat_id, f,
                reply_to=reply_id,
                attributes=attrs,
                force_document=False,
            )
            return True
        except Exception:
            try:
                data = await self._client.download_media(doc, bytes)
                if data:
                    f = io.BytesIO(data)
                    f.name = "sticker.tgs"
                    await self._client.send_file(
                        chat_id, f,
                        reply_to=reply_id,
                        force_document=True,
                    )
                    return True
            except Exception:
                pass
            return False

    async def _fetch_all_saved_gifts(self, peer):
        all_gifts = []
        offset = ""
        while True:
            try:
                r = await self._client(GetSavedStarGiftsRequest(peer=peer, offset=offset, limit=10))
                if not r.gifts:
                    break
                all_gifts.extend(r.gifts)
                if len(r.gifts) < 10:
                    break
                offset = getattr(r, 'next_offset', "") or ""
                if not offset:
                    break
                await asyncio.sleep(0.3)
            except Exception:
                break
        return all_gifts

    async def _handle_nft_link(self, call: InlineCall, value: str):
        value = value.strip()
        slug = _parse_nft_slug(value)
        if not slug:
            await self._edit_rich(
                call,
                self.strings["err_invalid_link"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        try:
            r = await self._client(GetUniqueStarGiftRequest(slug=slug))
            gift = r.gift if hasattr(r, 'gift') else r
        except Exception:
            await self._edit_rich(
                call,
                self.strings["err_not_found"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        model_name = "?"
        pattern_name = "?"
        backdrop_name = "?"
        model_doc = None

        for attr in (getattr(gift, 'attributes', None) or []):
            atype = type(attr).__name__
            if atype == "StarGiftAttributeModel":
                model_name = getattr(attr, 'name', '?')
                model_doc = getattr(attr, 'document', None)
            elif atype == "StarGiftAttributePattern":
                pattern_name = getattr(attr, 'name', '?')
            elif atype == "StarGiftAttributeBackdrop":
                backdrop_name = getattr(attr, 'name', '?')

        if not model_doc:
            await self._edit_rich(
                call,
                self.strings["err_no_sticker"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        self._kill_flag = False
        await self._edit_rich(
            call,
            self.strings["sending_progress"].format(current=0, total=1),
            reply_markup=[[{"text": self.strings["btn_kill"], "callback": self._cb_kill, "style": "danger"}]],
        )

        ok = await self._send_sticker_doc(self._chat_id, model_doc, self._reply_id)

        if not ok:
            await self._edit_rich(
                call,
                self.strings["err_send_failed"],
                reply_markup=self._done_markup(),
            )
            return

        await self._edit_rich(
            call,
            self.strings["gift_info"].format(
                title=_escape(getattr(gift, 'title', '?')),
                slug=_escape(slug),
                model=_escape(model_name),
                pattern=_escape(pattern_name),
                backdrop=_escape(backdrop_name),
            ),
            reply_markup=self._done_markup(),
        )

    async def _handle_index(self, call: InlineCall, value: str):
        value = value.strip()
        try:
            idx = int(value)
        except ValueError:
            await self._edit_rich(
                call,
                self.strings["err_invalid_index"].format(max="?"),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        try:
            result = await self._client(GetStarGiftsRequest(hash=0))
            gifts = result.gifts
        except Exception:
            await self._edit_rich(
                call,
                self.strings["err_no_gifts"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        if not gifts:
            await self._edit_rich(
                call,
                self.strings["err_no_gifts"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        max_idx = len(gifts) - 1
        if idx < 0 or idx > max_idx:
            await self._edit_rich(
                call,
                self.strings["err_invalid_index"].format(max=max_idx),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        selected = gifts[idx]
        sticker = getattr(selected, 'sticker', None)
        if not sticker:
            await self._edit_rich(
                call,
                self.strings["err_no_sticker"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        self._kill_flag = False
        await self._edit_rich(
            call,
            self.strings["sending_progress"].format(current=0, total=1),
            reply_markup=[[{"text": self.strings["btn_kill"], "callback": self._cb_kill, "style": "danger"}]],
        )

        ok = await self._send_sticker_doc(self._chat_id, sticker, self._reply_id)

        if not ok:
            await self._edit_rich(
                call,
                self.strings["err_send_failed"],
                reply_markup=self._done_markup(),
            )
            return

        await self._edit_rich(
            call,
            self.strings["done"].format(sent=1),
            reply_markup=self._done_markup(),
        )

    async def _handle_gift_id(self, call: InlineCall, value: str):
        value = value.strip()
        if not GIFT_ID_PATTERN.match(value):
            await self._edit_rich(
                call,
                self.strings["err_invalid_id"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        gift_id = int(value)
        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        try:
            result = await self._client(GetStarGiftsRequest(hash=0))
            gifts = result.gifts or []
        except Exception:
            gifts = []

        sticker = None
        for g in gifts:
            if g.id == gift_id:
                sticker = getattr(g, 'sticker', None)
                break

        if sticker:
            self._kill_flag = False
            await self._edit_rich(
                call,
                self.strings["sending_progress"].format(current=0, total=1),
                reply_markup=[[{"text": self.strings["btn_kill"], "callback": self._cb_kill, "style": "danger"}]],
            )
            ok = await self._send_sticker_doc(self._chat_id, sticker, self._reply_id)
            if not ok:
                await self._edit_rich(
                    call,
                    self.strings["err_send_failed"],
                    reply_markup=self._done_markup(),
                )
                return
            await self._edit_rich(
                call,
                self.strings["done"].format(sent=1),
                reply_markup=self._done_markup(),
            )
            return

        try:
            me_input = await self._client.get_input_entity(self._client._self_id)
            inv = InputInvoiceStarGift(me_input, gift_id, message=TextWithEntities("", []))
            form = await self._client(GetPaymentFormRequest(inv))
            price = None
            if hasattr(form, 'invoice') and form.invoice and form.invoice.prices:
                price = form.invoice.prices[0].amount
            await self._edit_rich(
                call,
                self.strings["hidden_gift_info"].format(id=gift_id, stars=price if price is not None else "?"),
                reply_markup=self._done_markup(),
            )
            return
        except Exception as e:
            err = str(e)
            if "STARGIFT_INVALID" in err:
                await self._edit_rich(
                    call,
                    self.strings["err_not_found"],
                    reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
                )
                return

        await self._edit_rich(
            call,
            self.strings["err_not_found"],
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
        )

    async def _handle_from_profile(self, call: InlineCall, value: str):
        value = value.strip()
        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        try:
            target = int(value) if value.lstrip("-").isdigit() else value
            entity = await self._client.get_entity(target)
        except Exception:
            await self._edit_rich(
                call,
                self.strings["err_user_not_found"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        try:
            peer = await self._client.get_input_entity(entity.id)
        except Exception:
            await self._edit_rich(
                call,
                self.strings["err_user_not_found"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        all_saved = await self._fetch_all_saved_gifts(peer)

        if not all_saved:
            await self._edit_rich(
                call,
                self.strings["err_no_saved_gifts"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        seen_ids = set()
        to_send = []

        for sg in all_saved:
            gift = sg.gift
            gtype = type(gift).__name__
            gid = getattr(gift, 'id', None)

            if gid in seen_ids:
                continue
            seen_ids.add(gid)
            to_send.append((gtype, gift))

        if not to_send:
            await self._edit_rich(
                call,
                self.strings["err_no_saved_gifts"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]],
            )
            return

        total = len(to_send)
        self._kill_flag = False

        await self._edit_rich(
            call,
            self.strings["sending_progress"].format(current=0, total=total),
            reply_markup=[[{"text": self.strings["btn_kill"], "callback": self._cb_kill, "style": "danger"}]],
        )

        sent = 0

        for gtype, gift in to_send:
            if self._kill_flag:
                await self._edit_rich(
                    call,
                    self.strings["stopped"].format(sent=sent),
                    reply_markup=self._done_markup(),
                )
                self._kill_flag = False
                return

            if gtype == "StarGiftUnique":
                slug = getattr(gift, 'slug', None)
                if not slug:
                    continue
                try:
                    r = await self._client(GetUniqueStarGiftRequest(slug=slug))
                    g = r.gift if hasattr(r, 'gift') else r
                    for attr in (getattr(g, 'attributes', None) or []):
                        if type(attr).__name__ == "StarGiftAttributeModel":
                            doc = getattr(attr, 'document', None)
                            if doc:
                                ok = await self._send_sticker_doc(self._chat_id, doc, self._reply_id)
                                if ok:
                                    sent += 1
                            break
                except Exception:
                    pass
            else:
                sticker = getattr(gift, 'sticker', None)
                if sticker:
                    ok = await self._send_sticker_doc(self._chat_id, sticker, self._reply_id)
                    if ok:
                        sent += 1

            await self._edit_rich(
                call,
                self.strings["sending_progress"].format(current=sent, total=total),
                reply_markup=[[{"text": self.strings["btn_kill"], "callback": self._cb_kill, "style": "danger"}]],
            )

            if sent % 5 == 0 and sent > 0:
                await asyncio.sleep(1)
            else:
                await asyncio.sleep(0.3)

        await self._edit_rich(
            call,
            self.strings["done"].format(sent=sent),
            reply_markup=self._done_markup(),
        )

    @loader.command(
        ru_doc="Конвертировать NFT подарок в стикер",
        en_doc="Convert NFT gift to sticker",
    )
    async def gts(self, message: Message):
        """Convert NFT gift to sticker"""
        self._kill_flag = False
        self._chat_id = message.chat_id

        try:
            reply = await message.get_reply_message()
            self._reply_id = reply.id if reply else None
        except Exception:
            self._reply_id = None

        await self._form_rich(
            text=self.strings["main_menu"],
            message=message,
            reply_markup=self._main_menu_markup(),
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
