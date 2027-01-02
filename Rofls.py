# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 1, 13)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Rofls/MetaBanner.jpeg
# pallet = #8789bb

import secrets
import io
import os
import sys
import asyncio
import aiohttp
import shutil
import subprocess
import logging
import importlib.resources

from PIL import Image, ImageDraw, ImageFont
from telethon.tl.functions.messages import UploadMediaRequest, GetStickerSetRequest
from telethon.tl.functions.stickers import (
    CreateStickerSetRequest,
    AddStickerToSetRequest,
    RemoveStickerFromSetRequest,
)
from telethon.tl.types import (
    InputPeerSelf,
    InputStickerSetItem,
    InputStickerSetShortName,
)
from telethon.errors import (
    StickersetInvalidError,
    ShortNameOccupiedError,
    PackShortNameOccupiedError,
    ShortnameOccupyFailedError,
)
from telethon.utils import get_input_document

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils

logger = logging.getLogger(__name__)

BASE_IMAGE_URL = "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Rofls/Down.jpeg"
AVATAR_BOX = (607, 148, 1080, 581)
PETPET_FRAMES = 10
PETPET_SIZE = 512
PETPET_FPS = 50
PACK_TITLE = "PetPet by @ExecuteForge"
PACK_NAME_ATTEMPTS = 10

def _as_list(value):
    if value is None or isinstance(value, (str, bytes, bytearray)):
        return []
    try:
        return list(value)
    except TypeError:
        return []

TG_COLORS = [
    (255, 80, 80),
    (255, 150, 0),
    (230, 185, 0),
    (50, 190, 100),
    (0, 150, 240),
    (120, 80, 230),
    (235, 90, 165),
]

FONT_PATHS = [
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/TTF/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/dejavu/DejaVuSans-Bold.ttf",
]


def _ensure_all_deps():
    for mod, pip_name in {"PIL": "Pillow"}.items():
        try:
            __import__(mod)
        except ImportError:
            subprocess.check_call(
                [sys.executable, "-m", "pip", "install", pip_name, "-q"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
    try:
        __import__("petpetgif")
    except ImportError:
        subprocess.check_call(
            [
                sys.executable, "-m", "pip", "install",
                "git+https://github.com/camprevail/pet-pet-gif.git", "-q",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


_ensure_all_deps()


def _jpeg_shakalize(img, quality):
    tmp = io.BytesIO()
    img.save(tmp, format="JPEG", quality=quality)
    tmp.seek(0)
    return Image.open(tmp).convert("RGB")


def _make_name_avatar(name, uid):
    left, top, right, bottom = AVATAR_BOX
    w = right - left
    h = bottom - top
    color = TG_COLORS[uid % 7]
    img = Image.new("RGB", (w, h), color)
    draw = ImageDraw.Draw(img)
    font = None
    for path in FONT_PATHS:
        try:
            font = ImageFont.truetype(path, 10)
            break
        except Exception:
            continue
    for font_size in range(120, 8, -2):
        f = font.font_variant(size=font_size) if font else ImageFont.load_default()
        bbox = draw.textbbox((0, 0), name, font=f)
        if (bbox[2] - bbox[0]) <= w - 24 and (bbox[3] - bbox[1]) <= h - 24:
            break
    bbox = draw.textbbox((0, 0), name, font=f)
    tw = bbox[2] - bbox[0]
    th = bbox[3] - bbox[1]
    x = (w - tw) // 2 - bbox[0]
    y = (h - th) // 2 - bbox[1]
    draw.text((x, y), name, fill="white", font=f)
    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=95)
    buf.seek(0)
    return buf.read()


def _resolve_avatar(data, folder):
    try:
        Image.open(io.BytesIO(data)).verify()
        return io.BytesIO(data)
    except Exception:
        video = _tmp_file(folder, "avatar.mp4")
        image = _tmp_file(folder, "avatar.png")
        try:
            with open(video, "xb") as f:
                f.write(data)
            result = subprocess.run(
                ["ffmpeg", "-y", "-i", video, "-frames:v", "1", "-vf", "scale=512:512", image],
                capture_output=True,
            )
            if result.returncode:
                return None
            with open(image, "rb") as f:
                return io.BytesIO(f.read())
        finally:
            for path in (video, image):
                if os.path.isfile(path):
                    os.unlink(path)


def _load_pet_hands():
    root = importlib.resources.files("petpetgif") / "img"
    hands = []
    for i in range(PETPET_FRAMES):
        hand = Image.open(io.BytesIO((root / f"pet{i}.gif").read_bytes())).convert("RGBA")
        hands.append(hand.resize((PETPET_SIZE, PETPET_SIZE), Image.LANCZOS))
    return hands


def _render_petpet_frames(src_buf, folder, tag, circle=False):
    base = Image.open(src_buf).convert("RGBA")
    size = PETPET_SIZE
    for i, hand in enumerate(_load_pet_hands()):
        squeeze = i if i < PETPET_FRAMES / 2 else PETPET_FRAMES - i
        width = 0.8 + squeeze * 0.02
        height = 0.8 - squeeze * 0.05
        offset_x = (1 - width) * 0.5 + 0.1
        offset_y = (1 - height) - 0.08
        canvas = Image.new("RGBA", (size, size), (0, 0, 0, 0))
        body = base.resize((round(width * size), round(height * size)), Image.LANCZOS)
        if circle:
            mask = Image.new("L", body.size, 0)
            ImageDraw.Draw(mask).ellipse(
                (0, 0, body.width - 1, body.height - 1),
                fill=255,
            )
            body.putalpha(mask)
        canvas.paste(body, (round(offset_x * size), round(offset_y * size)))
        canvas = Image.alpha_composite(canvas, hand)
        canvas.save(os.path.join(folder, f"frame{i:02d}_{tag}.png"))


def _make_petpet_webm(src_buf, root, circle=False):
    folder = _tmp_job(root, "petpet")
    try:
        tag = secrets.token_hex(3)
        _render_petpet_frames(src_buf, folder, tag, circle)
        with open(_tmp_file(root, "petpet.webm"), "xb") as f:
            w = f.name
        q = subprocess.run(
            [
                "ffmpeg", "-y",
                "-framerate", str(PETPET_FPS),
                "-i", os.path.join(folder, f"frame%02d_{tag}.png"),
                "-vf", "scale=512:512:flags=lanczos",
                "-r", "30", "-t", "2.99", "-an",
                "-c:v", "libvpx-vp9", "-pix_fmt", "yuva420p",
                "-b:v", "350K", w,
            ],
            capture_output=True,
        )
    finally:
        shutil.rmtree(folder, ignore_errors=True)
    if q.returncode:
        logger.error("ffmpeg failed: %s", q.stderr.decode(errors="ignore")[-500:])
        os.unlink(w)
        return None
    return w


def _make_down_mp4(base_bytes, avatar_bytes, folder):
    base = Image.open(io.BytesIO(base_bytes)).convert("RGB")
    avatar_img = Image.open(io.BytesIO(avatar_bytes)).convert("RGB")
    left, top, right, bottom = AVATAR_BOX
    box_w = right - left
    box_h = bottom - top
    avatar_img = avatar_img.resize((box_w, box_h), Image.LANCZOS)
    avatar_img = _jpeg_shakalize(avatar_img, quality=8)
    base.paste(avatar_img, (left, top))
    base = _jpeg_shakalize(base, quality=8)
    frame = base.quantize(colors=128, method=Image.Quantize.FASTOCTREE)
    with open(_tmp_file(folder, "avatar.png"), "xb") as ff:
        frame.save(ff, format="PNG")
        frame_path = ff.name
    with open(_tmp_file(folder, "avatar.mp4"), "xb") as vf:
        video_path = vf.name
    try:
        w, h = frame.size
        w_even = w if w % 2 == 0 else w - 1
        h_even = h if h % 2 == 0 else h - 1
        subprocess.run(
            [
                "ffmpeg", "-y",
                "-loop", "1", "-i", frame_path,
                "-c:v", "libx264", "-t", "3",
                "-pix_fmt", "yuv420p",
                "-vf", f"fps=30,scale={w_even}:{h_even}",
                "-an", video_path,
            ],
            check=True, capture_output=True,
        )
        with open(video_path, "rb") as f:
            mp4_data = f.read()
    finally:
        os.unlink(frame_path)
        os.unlink(video_path)
    buf = io.BytesIO(mp4_data)
    buf.name = "downed.mp4"
    buf.seek(0)
    return buf



def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/Rofls-{uid}"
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


async def _answer_ui(message, text):
    markup = _rich_html(text)
    if "<" not in markup:
        markup = f"<b>{markup}</b>"
    if getattr(message, "inline_manager", None) is not None:
        return await message.edit(rich_html=markup)
    return await utils.answer(message, text, rich_message=markup)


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
class Rofls(loader.Module):
    """PetPet stickers and Down meme"""

    strings = {
        "clearing_pack": "Clearing sticker pack…",
        "clear_failed": "Could not remove all stickers. Try again.",
        "name": "Rofls",
        "no_reply": "<b>Error:</b> Reply to a user",
        "no_uid": "<b>Error:</b> Cannot get user ID",
        "no_avatar": "<b>Error:</b> No avatar",
        "avatar_err": "<b>Error:</b> Cannot process avatar",
        "ffmpeg_err": "<b>Error:</b> FFmpeg error",
        "error": "<b>Error:</b>\n<blockquote>{}</blockquote>",
        "pack_info": (
            "<b>PetPet Pack</b>\n"
            "<blockquote>"
            "Stickers: <code>{count}</code>\n"
            "Tracked: <code>{tracked}</code>\n"
            "<a href=\"{link}\">Open pack</a>"
            "</blockquote>"
        ),
        "pack_none": (
            "<b>PetPet Pack</b>\n"
            "<blockquote>Pack does not exist yet.</blockquote>"
        ),
        "pack_err": (
            "<b>PetPet Pack</b>\n"
            "<blockquote>No pack info available.</blockquote>"
        ),
        "pack_cleared": "<b>Pack cleared:</b>\n<blockquote><code>{}</code></blockquote>",
        "no_stickers": "<b>Error:</b> No stickers to remove",
        "last_removed": "<b>Last sticker removed</b>",
        "btn_delete_pack": "Delete Pack",
        "btn_delete_last": "Delete last",
        "btn_close": "Close",
    }

    strings_ru = {
        "clearing_pack": "Очищаю набор стикеров…",
        "clear_failed": "Не удалось удалить все стикеры. Повторите попытку.",
        "no_reply": "<b>Ошибка:</b> Ответьте на сообщение пользователя",
        "no_uid": "<b>Ошибка:</b> Не удалось получить ID пользователя",
        "no_avatar": "<b>Ошибка:</b> Нет аватара",
        "avatar_err": "<b>Ошибка:</b> Не удалось обработать аватар",
        "ffmpeg_err": "<b>Ошибка:</b> Ошибка FFmpeg",
        "error": "<b>Ошибка:</b>\n<blockquote>{}</blockquote>",
        "pack_info": (
            "<b>PetPet Pack</b>\n"
            "<blockquote>"
            "Стикеров: <code>{count}</code>\n"
            "Отслеживается: <code>{tracked}</code>\n"
            "<a href=\"{link}\">Открыть пак</a>"
            "</blockquote>"
        ),
        "pack_none": (
            "<b>PetPet Pack</b>\n"
            "<blockquote>Пак ещё не создан.</blockquote>"
        ),
        "pack_err": (
            "<b>PetPet Pack</b>\n"
            "<blockquote>Нет данных о паке.</blockquote>"
        ),
        "pack_cleared": "<b>Пак очищен:</b>\n<blockquote><code>{}</code></blockquote>",
        "no_stickers": "<b>Ошибка:</b> Нет стикеров для удаления",
        "last_removed": "<b>Последний стикер удалён</b>",
        "btn_delete_pack": "Удалить пак",
        "btn_delete_last": "Убрать один",
        "btn_close": "Закрыть",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "MAKE_CIRCLE_IN_PETPET",
                False,
                "If True, avatar will be cropped into a circle in petpet sticker",
                validator=loader.validators.Boolean(),
            ),
        )

    async def _get_sn(self, client):
        stored = self.get("short_name")
        if stored:
            return stored
        me = await client.get_me()
        return f"petpetpackby_{me.id}"

    async def _create_pack(self, client, me, sticker):
        base = f"petpetpackby_{me.id}"
        last_error = None
        for attempt in range(1, PACK_NAME_ATTEMPTS + 1):
            sn = base if attempt == 1 else f"{base}_{attempt}"
            try:
                res = await client(
                    CreateStickerSetRequest(
                        user_id=me,
                        title=PACK_TITLE,
                        short_name=sn,
                        stickers=[sticker],
                    )
                )
            except (ShortNameOccupiedError, PackShortNameOccupiedError, ShortnameOccupyFailedError) as e:
                last_error = e
                continue
            self.set("short_name", sn)
            self.set("sticker_ids", [])
            return sn, res
        raise last_error

    @loader.command(
        ru_doc="Ответьте на пользователя для petpet стикера, или без реплая для управления паком",
        en_doc="Reply to user for petpet sticker, or send without reply for management",
    )
    async def pet(self, message):
        """Reply to user for petpet sticker, or send without reply for management"""
        reply = await message.get_reply_message()

        if not reply:
            sn = await self._get_sn(message.client)
            sticker_ids = _as_list(self.get("sticker_ids", []))
            try:
                ss = InputStickerSetShortName(sn)
                sticker_set = await message.client(GetStickerSetRequest(ss, 0))
                documents = _as_list(sticker_set.documents)
                count = len(documents)
                link = f"https://t.me/addstickers/{sn}"
                text = self.strings["pack_info"].format(
                    count=count,
                    tracked=len(sticker_ids),
                    link=link,
                )
            except StickersetInvalidError:
                text = self.strings["pack_none"]
            except Exception:
                text = self.strings["pack_err"]

            await self._form_rich(
                text=text,
                message=message,
                reply_markup=[
                    [
                        {"text": self.strings["btn_delete_pack"], "callback": self._cb_delete_pack, "style": "danger"},
                        {"text": self.strings["btn_delete_last"], "callback": self._cb_delete_last, "style": "primary"},
                    ],
                    [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "primary"}],
                ],
            )
            return

        sender = await reply.get_sender()
        uid = getattr(sender, "id", None)
        if not uid:
            await _answer_ui(message, self.strings["no_uid"])
            return

        try:
            await message.delete()

            a = io.BytesIO()
            r = await message.client.download_profile_photo(uid, file=a)
            if not r:
                await self._send_ui(message.chat_id, self.strings["no_avatar"])
                return

            a.seek(0)
            data = a.read()
            src = _resolve_avatar(data, self._tmp)
            if not src:
                await self._send_ui(message.chat_id, self.strings["avatar_err"])
                return

            circle = self.config["MAKE_CIRCLE_IN_PETPET"]
            if not circle:
                legacy_config = self._db.get("RoflsMod", "__config__", {})
                circle = bool(legacy_config.get("MAKE_CIRCLE_IN_PETPET", False))
            loop = asyncio.get_event_loop()
            w = await loop.run_in_executor(None, _make_petpet_webm, src, self._tmp, circle)
            if not w:
                await self._send_ui(message.chat_id, self.strings["ffmpeg_err"])
                return

            me = await message.client.get_me()
            sn = await self._get_sn(message.client)

            u = await message.client.upload_file(w, file_name="sticker.webm")
            d = get_input_document(
                await message.client(UploadMediaRequest(InputPeerSelf(), u))
            )
            sticker = InputStickerSetItem(document=d, emoji="\U0001F43E")
            ss = InputStickerSetShortName(sn)

            new_doc_id = None

            try:
                old = await message.client(GetStickerSetRequest(ss, 0))
                old_ids = [x.id for x in _as_list(old.documents)]
                res = await message.client(AddStickerToSetRequest(ss, sticker))
                new_docs = [x for x in _as_list(res.documents) if x.id not in old_ids]
                if new_docs:
                    new_doc_id = new_docs[0]
            except StickersetInvalidError:
                sn, res = await self._create_pack(message.client, me, sticker)
                created_documents = _as_list(res.documents)
                if created_documents:
                    new_doc_id = created_documents[0]

            os.unlink(w)

            sticker_ids = _as_list(self.get("sticker_ids", []))
            if new_doc_id:
                sticker_ids.append(new_doc_id.id)
                self.set("sticker_ids", sticker_ids)

            if new_doc_id:
                await message.client.send_file(
                    message.chat_id,
                    new_doc_id,
                    reply_to=reply.id,
                )
            else:
                await self._send_ui(message.chat_id, f"Done: https://t.me/addstickers/{sn}", reply_to=reply.id)

        except Exception as e:
            await self._send_ui(message.chat_id, self.strings["error"].format(escape_attribute(str(e))))

    @loader.command(
        ru_doc="Ответьте на пользователя для down мема",
        en_doc="Reply to user for down meme",
    )
    async def dn(self, message):
        """Reply to user for down meme"""
        reply = await message.get_reply_message()
        if not reply:
            await _answer_ui(message, self.strings["no_reply"])
            return

        sender = await reply.get_sender()

        try:
            await message.delete()

            base_bytes = await self._fetch_url(BASE_IMAGE_URL)
            avatar_bytes = await self._get_avatar(message.client, sender)

            if sender:
                first = getattr(sender, "first_name", "") or ""
                last = getattr(sender, "last_name", "") or ""
                name = (first + " " + last).strip() or getattr(sender, "username", None) or "??"
                uid = getattr(sender, "id", 0) or 0
            else:
                name, uid = "??", 0

            if not avatar_bytes:
                avatar_bytes = _make_name_avatar(name, uid)

            loop = asyncio.get_event_loop()
            mp4_buf = await loop.run_in_executor(
                None, _make_down_mp4, base_bytes, avatar_bytes, self._tmp
            )

            await message.client.send_file(
                message.chat_id,
                mp4_buf,
                caption=None,
                reply_to=reply.id,
                force_document=False,
            )

        except Exception as e:
            await self._send_ui(message.chat_id, self.strings["error"].format(escape_attribute(str(e))))

    async def _cb_delete_pack(self, call):
        await self._edit_rich(call, self.strings["clearing_pack"], reply_markup=[])
        close = [[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "primary"}]]
        client = self._client
        try:
            sn = await self._get_sn(client)
            ss = InputStickerSetShortName(sn)
            try:
                sticker_set = await client(GetStickerSetRequest(ss, 0))
            except StickersetInvalidError:
                sticker_set = None
            if sticker_set:
                for doc in _as_list(sticker_set.documents):
                    await client(RemoveStickerFromSetRequest(get_input_document(doc)))
        except Exception:
            await self._edit_rich(call, self.strings["clear_failed"], reply_markup=close)
            return

        self.set("sticker_ids", [])
        await self._edit_rich(
            call,
            self.strings["pack_cleared"].format(sn),
            reply_markup=[
                [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "primary"}],
            ],
        )

    async def _cb_delete_last(self, call):
        client = self._client
        sticker_ids = _as_list(self.get("sticker_ids", []))
        if not sticker_ids:
            await self._edit_rich(
                call,
                self.strings["no_stickers"],
                reply_markup=[
                    [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "primary"}],
                ],
            )
            return

        sn = await self._get_sn(client)
        ss = InputStickerSetShortName(sn)

        try:
            sticker_set = await client(GetStickerSetRequest(ss, 0))
            documents = _as_list(sticker_set.documents)
            if not documents:
                self.set("sticker_ids", [])
                await self._edit_rich(
                    call,
                    self.strings["no_stickers"],
                    reply_markup=[
                        [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "primary"}],
                    ],
                )
                return
            last_id = sticker_ids[-1]
            target_doc = None
            for doc in documents:
                if doc.id == last_id:
                    target_doc = doc
                    break
            if not target_doc:
                target_doc = documents[-1]

            inp = get_input_document(target_doc)
            await client(RemoveStickerFromSetRequest(inp))
            sticker_ids.pop()
            self.set("sticker_ids", sticker_ids)
            await self._edit_rich(
                call,
                self.strings["last_removed"],
                reply_markup=[
                    [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "primary"}],
                ],
            )
        except Exception as e:
            await self._edit_rich(call, self.strings["error"].format(e))

    async def _cb_close(self, call):
        await call.delete()

    async def _fetch_url(self, url):
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                resp.raise_for_status()
                return await resp.read()

    async def _get_avatar(self, client, entity):
        try:
            buf = io.BytesIO()
            result = await client.download_profile_photo(entity, file=buf)
            if result is None:
                return None
            buf.seek(0)
            data = buf.read()
            return data if data else None
        except Exception:
            return None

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

    async def on_unload(self):
        if getattr(self, "_tmp_uid", None):
            await asyncio.to_thread(_reset_tmp, self._tmp_uid)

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
