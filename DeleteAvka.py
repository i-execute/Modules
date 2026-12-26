# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 1, 1)
# meta developer: Execute_forge.t.me

import asyncio
from telethon import functions, types

from telethon.tl.types import InputRichMessageHTML
from .. import loader, utils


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
        await utils.answer(message, rich_message=InputRichMessageHTML(self.strings["fetching"].replace("\n", "<br>"), noautolink=True))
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
                        return await utils.answer(message, rich_message=InputRichMessageHTML(self.strings["no_avatars"].replace("\n", "<br>"), noautolink=True))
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
                await utils.answer(message, rich_message=InputRichMessageHTML(self.strings["deleting"].format(done=done, total=total).replace("\n", "<br>"), noautolink=True))
                await asyncio.sleep(0.1)

            await utils.answer(message, rich_message=InputRichMessageHTML(self.strings["done"].format(total=total if total is not None else done).replace("\n", "<br>"), noautolink=True))
        except Exception as e:
            await utils.answer(message, rich_message=InputRichMessageHTML(self.strings["error"].format(str(e)[:200]).replace("\n", "<br>"), noautolink=True))
