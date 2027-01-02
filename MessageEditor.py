# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 0, 5)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/MessageEditor/MetaBanner.jpeg
# pallet = #2e5385

from html import escape
from telethon.tl.types import Message
from .. import loader, utils
import asyncio


@loader.tds
class MessageEditor(loader.Module):
    """Edit messages with formatting"""

    strings = {
        "name": "MessageEditor",
        "no_reply": "Use this command in reply to a message",
        "not_owner": "Are you serious?",
        "edit_failed": "Message can no longer be edited",
    }

    strings_ru = {
        "no_reply": "Используй команду в реплай на сообщение",
        "not_owner": "Ты серьезно?",
        "edit_failed": "Сообщение уже нельзя редактировать",
    }

    @staticmethod
    async def _show_error(message, text):
        rich = f"<b>{escape(text)}</b>"
        sent = await utils.answer(message, text, rich_message=rich)
        if sent:
            await asyncio.sleep(5)
            await sent.delete()

    async def _check_and_edit(self, message: Message, entity_type):
        if not message.is_reply:
            await self._show_error(message, self.strings["no_reply"])
            return

        reply = await message.get_reply_message()
        me = await message.client.get_me()

        if reply.sender_id != me.id:
            await self._show_error(message, self.strings["not_owner"])
            return

        try:
            
            from telethon.tl.types import (
                MessageEntityBold,
                MessageEntityCode,
                MessageEntityPre,
                MessageEntityBlockquote,
            )
            
            text = reply.message or ""
            entities = list(reply.entities) if reply.entities else []
            
            if entity_type == "bold":
                new_entity = MessageEntityBold(offset=0, length=len(text))
            elif entity_type == "code":
                new_entity = MessageEntityCode(offset=0, length=len(text))
            elif entity_type == "pre":
                new_entity = MessageEntityPre(offset=0, length=len(text), language="")
            elif entity_type == "quote":
                new_entity = MessageEntityBlockquote(offset=0, length=len(text))
            elif entity_type == "quote_expandable":
                new_entity = MessageEntityBlockquote(offset=0, length=len(text), collapsed=True)
            else:
                return
            
            entities.insert(0, new_entity)
            
            await reply.edit(text, formatting_entities=entities)
            await message.delete()
        except Exception as e:
            await self._show_error(message, f"{self.strings['edit_failed']}: {str(e)}")

    @loader.command(
        ru_doc="Сделать текст жирным",
        en_doc="Make text bold",
    )
    async def b(self, message: Message):
        """Make text bold"""
        await self._check_and_edit(message, "bold")

    @loader.command(
        ru_doc="Сделать текст кодом",
        en_doc="Make text code",
    )
    async def c(self, message: Message):
        """Make text code"""
        await self._check_and_edit(message, "pre")

    @loader.command(
        ru_doc="Сделать текст моноширинным",
        en_doc="Make text monospace",
    )
    async def m(self, message: Message):
        """Make text monospace"""
        await self._check_and_edit(message, "code")

    @loader.command(
        ru_doc="Сделать текст цитатой",
        en_doc="Make text quote",
    )
    async def q(self, message: Message):
        """Make text quote"""
        await self._check_and_edit(message, "quote")

    @loader.command(
        ru_doc="Сделать текст сворачиваемой цитатой",
        en_doc="Make text expandable quote",
    )
    async def qe(self, message: Message):
        """Make text expandable quote"""
        await self._check_and_edit(message, "quote_expandable")