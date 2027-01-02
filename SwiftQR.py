# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 0, 11)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/SwiftQR/MetaBanner.jpeg
# pallet = #354070

import logging
import io
import sys
import subprocess

logger = logging.getLogger(__name__)

DEPS = ["qrcode", "Pillow", "pyzbar"]


def _install_deps():
    import importlib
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
        except Exception:
            pass


_install_deps()

try:
    import qrcode
    import qrcode.image.pil
    QRCODE_OK = True
except ImportError:
    qrcode = None
    QRCODE_OK = False

try:
    from PIL import Image
    PIL_OK = True
except ImportError:
    Image = None
    PIL_OK = False

try:
    from pyzbar.pyzbar import decode as pyzbar_decode
    PYZBAR_OK = True
except ImportError:
    pyzbar_decode = None
    PYZBAR_OK = False

from telethon.tl import types as tl
from telethon.tl.functions.messages import UploadMediaRequest
from telethon.tl.types import Message
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from telethon.tl.types import InputRichMessageHTML
from .. import loader, utils
from ..inline.types import InlineCall


def _escape(text):
    if not text:
        return ""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


async def _generate_qr(data: str):
    if not QRCODE_OK or not PIL_OK:
        return None
    try:
        qr = qrcode.QRCode(
            version=None,
            error_correction=qrcode.constants.ERROR_CORRECT_H,
            box_size=20,
            border=2,
        )
        qr.add_data(data)
        qr.make(fit=True)

        img = qr.make_image(fill_color="black", back_color="white").convert("RGB")

        w, h = img.size
        target = 1024
        if w < target:
            img = img.resize((target, target), Image.NEAREST)

        buf = io.BytesIO()
        img.save(buf, format="PNG", optimize=True)
        return buf.getvalue()
    except Exception as e:
        logger.exception("_generate_qr error: %s", e)
        return None


async def _decode_qr(image_data: bytes):
    if not PYZBAR_OK or not PIL_OK:
        logger.error(
            "SwiftQR: pyzbar_ok=%s pil_ok=%s (pyzbar needs the system libzbar0 "
            "shared library, not just the pip package - run: apt install -y libzbar0)",
            PYZBAR_OK, PIL_OK,
        )
        return None
    try:
        img = Image.open(io.BytesIO(image_data))

        if img.mode not in ("L", "RGB"):
            img = img.convert("RGB")

        attempts = [img]

        w, h = img.size
        if max(w, h) < 800:
            scale = 800 / max(w, h)
            attempts.append(img.resize((int(w * scale), int(h * scale)), Image.LANCZOS))

        attempts.append(img.convert("L"))

        for candidate in attempts:
            try:
                decoded = pyzbar_decode(candidate)
            except Exception:
                decoded = None
            if decoded:
                return decoded[0].data.decode("utf-8", errors="replace")

        return None
    except Exception as e:
        logger.exception("_decode_qr error: %s", e)
        return None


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
class SwiftQR(loader.Module):
    """QR code generator and analyzer"""

    strings = {
        "name": "SwiftQR",

        "qr_menu": (
            "<b>SwiftQR</b>\n"
            "<blockquote>QR code generated</blockquote>"
        ),

        "generating": "<b>Generating QR code...</b>",

        "analyzing": "<b>Analyzing QR code...</b>",

        "decoded": (
            "<b>QR Code Content</b>\n"
            "<blockquote>{content}</blockquote>"
        ),

        "no_qr_found": (
            "<b>QR Code Not Found</b>\n"
            "<blockquote>No QR code detected in image</blockquote>\n"
            "<blockquote>If this happens on every image, install the missing "
            "system library first: <code>apt install -y libzbar0</code></blockquote>"
        ),

        "no_reply": (
            "<b>Error</b>\n"
            "<blockquote>Reply to an image with QR code</blockquote>"
        ),

        "no_text": (
            "<b>Error</b>\n"
            "<blockquote>Provide text to generate QR code</blockquote>"
        ),

        "generation_failed": (
            "<b>Generation Failed</b>\n"
            "<blockquote>Could not generate QR code</blockquote>"
        ),

        "analysis_failed": (
            "<b>Analysis Failed</b>\n"
            "<blockquote>Could not decode QR code</blockquote>"
        ),

        "btn_new_qr": "New QR Code",
        "btn_close": "Close",

        "input_new_text": "Enter text for new QR code:",
    }

    strings_ru = {
        "qr_menu": (
            "<b>SwiftQR</b>\n"
            "<blockquote>QR код сгенерирован</blockquote>"
        ),

        "generating": "<b>Генерация QR кода...</b>",

        "analyzing": "<b>Анализ QR кода...</b>",

        "decoded": (
            "<b>Содержимое QR кода</b>\n"
            "<blockquote>{content}</blockquote>"
        ),

        "no_qr_found": (
            "<b>QR код не найден</b>\n"
            "<blockquote>QR код не обнаружен на изображении</blockquote>\n"
            "<blockquote>Если это происходит на любом изображении, сначала "
            "установите системную библиотеку: <code>apt install -y libzbar0</code></blockquote>"
        ),

        "no_reply": (
            "<b>Ошибка</b>\n"
            "<blockquote>Ответьте на изображение с QR кодом</blockquote>"
        ),

        "no_text": (
            "<b>Ошибка</b>\n"
            "<blockquote>Укажите текст для генерации QR кода</blockquote>"
        ),

        "generation_failed": (
            "<b>Генерация не удалась</b>\n"
            "<blockquote>Не удалось создать QR код</blockquote>"
        ),

        "analysis_failed": (
            "<b>Анализ не удался</b>\n"
            "<blockquote>Не удалось декодировать QR код</blockquote>"
        ),

        "btn_new_qr": "Новый QR код",
        "btn_close": "Закрыть",

        "input_new_text": "Введите текст для нового QR кода:",
    }

    def __init__(self):
        self._sessions = {}

    async def client_ready(self, client, db):
        self._client = client
        self._db = db

    def _markup(self, session_id: str):
        return [
            [
                {
                "text": self.strings["btn_new_qr"],
                "input": self.strings["input_new_text"],
                "handler": self._cb_new_qr_input,
                "args": (session_id,),
                "style": "primary",
            },
                {"text": self.strings["btn_close"], "callback": self._cb_close, "args": (session_id,), "style": "danger"},
            ],
        ]

    @staticmethod
    def _rich(text):
        return tl.InputRichMessageHTML(_rich_html(text), noautolink=True)

    async def _answer_rich(self, message, text):
        return await utils.answer(message, text, rich_message=_rich_html(text))

    async def _qr_card(self, data):
        bot = self.inline._bot_client
        peer = await bot.get_input_entity(self._client.tg_id)
        with io.BytesIO(data) as buffer:
            file = await bot.upload_file(buffer, file_name="qr.png")
        result = await bot(UploadMediaRequest(peer, tl.InputMediaUploadedPhoto(file)))
        photo = result.photo
        ref = tl.InputPhoto(photo.id, photo.access_hash, photo.file_reference)
        text = _rich_html(self.strings["qr_menu"])
        return tl.InputRichMessageHTML(
            '<figure><img src="tg://photo?id=pqr"></figure>' + text,
            files=[tl.InputRichFilePhoto("pqr", ref)], noautolink=True,
        )

    async def _cb_new_qr_input(self, call: InlineCall, text: str, session_id: str):
        if not text.strip():
            await self._edit_rich(call, self.strings["no_text"], reply_markup=self._markup(session_id))
            return
        await self._edit_rich(call, self.strings["generating"], reply_markup=[])
        try:
            data = await _generate_qr(text.strip())
            rich = await self._qr_card(data) if data else None
        except Exception as exc:
            logger.debug("SwiftQR photo upload: %s", type(exc).__name__)
            rich = None
        await self._edit_rich(
            call, self.strings["qr_menu"] if rich else self.strings["generation_failed"],
            rich=rich, reply_markup=self._markup(session_id),
        )

    async def _cb_close(self, call: InlineCall, session_id: str):
        self._sessions.pop(session_id, None)
        await call.delete()

    @loader.command(
        ru_doc="[текст] - сгенерировать QR код",
        en_doc="[text] - generate QR code",
    )
    async def gqr(self, message: Message):
        """[text] - generate QR code"""
        text = utils.get_args_raw(message).strip()

        if not text:
            await self._answer_rich(message, self.strings["no_text"])
            return

        status = await self._answer_rich(message, self.strings["generating"])

        qr_data = await _generate_qr(text)

        if not qr_data:
            await self._answer_rich(status or message, self.strings["generation_failed"])
            return

        try:
            rich = await self._qr_card(qr_data)
        except Exception as exc:
            logger.debug("SwiftQR photo upload: %s", type(exc).__name__)
            await self._answer_rich(status or message, self.strings["generation_failed"])
            return

        session_id = str(id(message))
        self._sessions[session_id] = {"chat_id": message.chat_id}
        rows = self._markup(session_id)
        panel = await utils.answer(
            status or message,
            self.strings["qr_menu"],
            rich_message=rich,
            reply_markup=rows,
        )
        if panel:
            await self._edit_rich(panel, self.strings["qr_menu"], rich=rich, reply_markup=rows)

    @loader.command(
        ru_doc="Анализировать QR код (реплай на изображение)",
        en_doc="Analyze QR code (reply to image)",
    )
    async def aqr(self, message: Message):
        """Analyze QR code (reply to image)"""
        reply = await message.get_reply_message()

        if not reply or not reply.photo:
            await self._answer_rich(message, self.strings["no_reply"])
            return

        status = await self._answer_rich(message, self.strings["analyzing"])

        try:
            image_data = await reply.download_media(bytes)
        except Exception as e:
            logger.exception("download_media error: %s", e)
            await self._answer_rich(status or message, self.strings["analysis_failed"])
            return

        if not image_data:
            await self._answer_rich(status or message, self.strings["analysis_failed"])
            return

        content = await _decode_qr(image_data)

        if not content:
            await self._answer_rich(status or message, self.strings["no_qr_found"])
            return

        await self._answer_rich(
            status or message,
            self.strings["decoded"].format(content=_escape(content))
        )
    def _rich_message(self, text):
        return self._rich(text)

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
        base = kwargs.pop("rich", None) or self._rich_message(text)
        rich = InputRichMessageHTML(base.html + "".join(controls), files=getattr(base, "files", None), noautolink=True)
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
