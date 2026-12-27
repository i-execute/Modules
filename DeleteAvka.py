# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 1, 3)
# meta developer: Execute_forge.t.me

import asyncio
from html import escape as escape_attribute
from telethon import functions, types

from telethon.tl.types import InputRichMessageHTML
from .. import loader, utils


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
class DeleteAvka(loader.Module):
    """Delete all avatars from your profile"""

    strings = {
        "name": "DeleteAvka",
        "fetching": (
            "<blockquote><b>DeleteAvka</b></blockquote>\n"
            "<blockquote>Getting avatars...</blockquote>"
        ),
        "deleting": (
            "<blockquote><b>DeleteAvka</b></blockquote>\n"
            "<blockquote>Getting avatars... done\n"
            "Deleting... <b>{done}/{total}</b></blockquote>"
        ),
        "no_avatars": (
            "<blockquote><b>DeleteAvka</b></blockquote>\n"
            "<blockquote>No avatars in your profile</blockquote>"
        ),
        "done": (
            "<blockquote><b>DeleteAvka</b></blockquote>\n"
            "<blockquote>Getting avatars... done\n"
            "Deleting... <b>{total}/{total}</b>\n"
            "All avatars deleted</blockquote>"
        ),
        "error": (
            "<blockquote><b>DeleteAvka</b></blockquote>\n"
            "<blockquote>Error: <code>{error}</code></blockquote>"
        ),
    }

    strings_ru = {
        "fetching": (
            "<blockquote><b>DeleteAvka</b></blockquote>\n"
            "<blockquote>Получаю аватарки...</blockquote>"
        ),
        "deleting": (
            "<blockquote><b>DeleteAvka</b></blockquote>\n"
            "<blockquote>Получаю аватарки... готово\n"
            "Удаляю... <b>{done}/{total}</b></blockquote>"
        ),
        "no_avatars": (
            "<blockquote><b>DeleteAvka</b></blockquote>\n"
            "<blockquote>В вашем профиле нет аватарок</blockquote>"
        ),
        "done": (
            "<blockquote><b>DeleteAvka</b></blockquote>\n"
            "<blockquote>Получаю аватарки... готово\n"
            "Удаляю... <b>{total}/{total}</b>\n"
            "Все аватарки удалены</blockquote>"
        ),
        "error": (
            "<blockquote><b>DeleteAvka</b></blockquote>\n"
            "<blockquote>Ошибка: <code>{error}</code></blockquote>"
        ),
    }

    @loader.command(
        ru_doc="Удалить все аватарки из твоего профиля",
        en_doc="Delete all avatars from your profile",
    )
    async def avkarm(self, message):
        """Delete all avatars from your profile"""
        await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["fetching"]), noautolink=True))
        try:
            total = None
            done = 0
            while True:
                photos = await self.client(functions.photos.GetUserPhotosRequest(
                    user_id=types.InputPeerSelf(),
                    offset=0,
                    max_id=0,
                    limit=100,
                ))

                if not photos.photos:
                    if done == 0:
                        return await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["no_avatars"]), noautolink=True))
                    break

                if total is None:
                    total = getattr(photos, "count", None) or len(photos.photos)

                ids = [
                    types.InputPhoto(
                        id=p.id,
                        access_hash=p.access_hash,
                        file_reference=p.file_reference,
                    )
                    for p in photos.photos
                ]

                await self.client(functions.photos.DeletePhotosRequest(id=ids))
                done += len(ids)
                await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["deleting"].format(done=done, total=total)), noautolink=True))
                await asyncio.sleep(0.1)

            await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["done"].format(total=total if total is not None else done)), noautolink=True))
        except Exception as e:
            await utils.answer(message, rich_message=InputRichMessageHTML(_rich_html(self.strings["error"].format(escape_attribute(str(e)[:200]))), noautolink=True))
