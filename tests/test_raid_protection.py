import asyncio
import importlib.util
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

pytest.importorskip("feroku.loader")
tl = pytest.importorskip("telethon.tl.types")
errors = pytest.importorskip("telethon.errors")

spec = importlib.util.spec_from_file_location(
    "feroku.Modules.RaidProtection", Path(__file__).resolve().parents[1] / "RaidProtection.py"
)
rp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rp)


def setup(monkeypatch, data):
    module = rp.RaidProtection()
    module._client = AsyncMock(return_value=True)
    module._client.get_me.return_value = tl.User(1)
    module.inline = SimpleNamespace(_bot_client=AsyncMock())
    module._db = SimpleNamespace(get=lambda owner, key, default: 1234567890 if owner == "feroku.forums" else default)
    module.get = data.get
    module.set = data.__setitem__
    topic = SimpleNamespace(id=42, icon_emoji_id=5386654279341747455)
    monkeypatch.setattr(rp.utils, "asset_forum_topic", AsyncMock(return_value=topic))
    monkeypatch.setattr(rp, "LOG_INTERVAL", 0)
    async def send_rich(client, peer, topic, text, image_url=None, silent=None):
        return await client.send_rich_message(peer, text, reply_to=topic)

    monkeypatch.setattr(rp, "_send_rich_topic", send_rich)
    return module


def test_ban_id_and_missing_topic(monkeypatch, caplog):
    async def scenario():
        data = {}
        m = setup(monkeypatch, data)
        m._client.get_entity.return_value = tl.User(88, first_name="A & B", username="test")
        await m._process_ban(SimpleNamespace(raw_text="<test>"), 88)
        assert data["pending_ban_ids"] == [88]
        await m._sender_task
        send = m._bot().send_rich_message
        send.assert_awaited_once()
        assert send.await_args.args[0] == -1001234567890
        assert send.await_args.kwargs["reply_to"] == 42
        assert "<code>88</code>" in send.await_args.args[1]
        assert "A &amp; B" in send.await_args.args[1]
        assert "Blocked user ID=88" in caplog.text
        assert data["total_bans"] == 1 and not data["pending_ban_ids"]
        m._client.return_value = False
        await m._process_ban(SimpleNamespace(raw_text="test"), 89)
        await m._sender_task
        assert data["total_bans"] == 1
        assert m.strings["block_failed"] in send.await_args.args[1]

    with caplog.at_level(logging.INFO):
        asyncio.run(scenario())


def test_flood_wait_preserves_order(monkeypatch):
    async def scenario():
        data = {}
        m = setup(monkeypatch, data)
        send = m._bot().send_rich_message
        send.side_effect = [errors.FloodWaitError(None, capture=1), True, True]
        await m._send_log("first", 1)
        await m._send_log("second", 2)
        started = asyncio.get_running_loop().time()
        await asyncio.sleep(.05)
        assert data["pending_ban_ids"] == [1, 2] and send.await_count == 1
        m._client.send_rich_message.assert_not_awaited()
        await asyncio.wait_for(m._sender_task, 3)
        assert asyncio.get_running_loop().time() - started >= .99
        assert [c.args[1] for c in send.await_args_list] == ["first", "first", "second"]
        assert not data["pending_ban_ids"]

    asyncio.run(scenario())


def test_restart_during_flood(monkeypatch):
    async def scenario():
        data = {}
        m = setup(monkeypatch, data)
        m._bot().send_rich_message.side_effect = errors.SlowModeWaitError(None, capture=1)
        await m._send_log("private content", 75)
        await asyncio.sleep(.05)
        await m.on_unload()
        assert data["pending_ban_ids"] == [75] and "private content" not in repr(data)
        restored = setup(monkeypatch, data)
        await restored.client_ready(restored._client, restored._db)
        await asyncio.sleep(.05)
        restored._bot().send_rich_message.assert_not_awaited()
        await asyncio.wait_for(restored._sender_task, 3)
        assert "<code>75</code>" in restored._bot().send_rich_message.await_args.args[1]
        assert not data["pending_ban_ids"]
        await restored.on_unload()

    asyncio.run(scenario())


def test_batch_reopens_file_after_bot_error(monkeypatch):
    async def scenario():
        m = setup(monkeypatch, {})
        received = []

        async def send(peer, stream, **kwargs):
            received.append(stream.read())
            assert "<code>0, 1, 2</code>" in kwargs["caption"]
            if len(received) == 1:
                raise ValueError
            return True

        m._bot().send_file.side_effect = send
        m._client.send_file.side_effect = send
        for uid in range(3):
            await m._send_log(str(uid), uid)
        await m._sender_task
        assert received == [b"0\n\n1\n\n2"] * 2
        assert not m._logs

    asyncio.run(scenario())


def test_rejected_attachment_falls_back_to_ids(monkeypatch):
    async def scenario():
        m = setup(monkeypatch, {})
        m._bot().send_file.side_effect = ValueError
        m._client.send_file.side_effect = ValueError
        for uid in range(10, 13):
            await m._send_log(str(uid), uid)
        await asyncio.wait_for(m._sender_task, 1)
        assert "<code>10, 11, 12</code>" in m._client.send_rich_message.await_args.args[1]
        assert not m.get("pending_ban_ids")

    asyncio.run(scenario())
