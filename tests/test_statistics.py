import asyncio
import importlib.util
import json
import shutil
import subprocess
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from PIL import Image

tl = pytest.importorskip("telethon.tl.types")
loader = pytest.importorskip("feroku.loader")
from feroku.database import Database

PATH = Path(__file__).resolve().parents[1] / "Statistics.py"
spec = importlib.util.spec_from_file_location("feroku.Modules.Statistics", PATH)
stats = importlib.util.module_from_spec(spec)
spec.loader.exec_module(stats)
WEB = PATH.parent / "Storage/Statistics/WEB"
ROOT_ROUTER = (WEB / "router.html").read_text(encoding="utf-8")
STORY = (WEB / "story.js").read_text(encoding="utf-8")
REVIEW_GUARD_JS = STORY[:STORY.index("const app = window.Telegram")]
RECAP_RESUME_JS = STORY[STORY.index("function recapAccountHint()"):STORY.index("function load(){")]
POSTCARD_JS = STORY[STORY.index("function postcard("):STORY.index("function mountYearAtlas(")]
FULLSCREEN_JS = "(() => {\n  if (!app || app.isFullscreen)" + STORY.split("(() => {\n  if (!app || app.isFullscreen)", 1)[1].split("})()", 1)[0] + "})()"
NOW = datetime(2026, 12, 17, 14, tzinfo=timezone.utc)


def run(test):
    async def scenario():
        client = SimpleNamespace(tg_id=1, send_file=AsyncMock())
        db = Database(client)
        db.save = Mock(return_value=True)
        module = stats.Statistics()
        module._now = lambda: NOW
        manager = loader.Modules.__new__(loader.Modules)
        manager._activity_listeners = set()
        module.allmodules = manager
        await module.client_ready(client, db)
        try:
            await test(module)
        finally:
            await module.on_unload()
            assert not manager._activity_listeners
            assert module._worker.done()

    with tempfile.TemporaryDirectory() as work, patch.object(stats, "_reset_tmp", return_value=work):
        asyncio.run(scenario())


def message(number=1, **kwargs):
    return tl.Message(number, peer_id=tl.PeerUser(77), date=NOW, out=kwargs.pop("out", True), **kwargs)


def test_period_rollover_keeps_legacy_and_does_not_duplicate_on_reload():
    async def scenario(m):
        await m.on_unload()
        db = m._db
        db.set("Statistics", "activity_v2", {})
        for period in stats.PERIODS:
            db.set(
                "Statistics",
                f"cnt_{period}_reset_ts",
                int(datetime.combine(m._dates(period)[0], datetime.min.time(), m._tz()).timestamp()),
            )
            db.set("Statistics", f"cnt_{period}_messages", 7)
        await m.client_ready(m._client, db)
        await m.watcher(message(message="private text"))
        await m.on_unload()
        assert "private text" not in json.dumps(db.get("Statistics", "activity_v2"))
        await m.client_ready(m._client, db)
        assert m._report("day")["totals"]["messages"] == 8
        m._now = lambda: NOW + timedelta(days=1)
        assert m._report("day")["totals"]["messages"] == 0
        assert m._report("month")["totals"]["messages"] == 8
        assert m._report("2026-12-17 2026-12-17")["series"] == [1]
        assert db.get("Statistics", "cnt_day_messages") == 7

    run(scenario)


@pytest.mark.parametrize(
    "attr,expected",
    [
        (tl.DocumentAttributeAudio(12, voice=True), "voice"),
        (tl.DocumentAttributeAudio(15), "music"),
        (tl.DocumentAttributeVideo(8, 240, 240, round_message=True), "round"),
        (tl.DocumentAttributeVideo(8, 800, 400), "videos"),
        (tl.DocumentAttributeAnimated(), "gifs"),
        (tl.DocumentAttributeSticker("", tl.InputStickerSetID(2, 3)), "stickers"),
        (tl.DocumentAttributeFilename("document.txt"), "documents"),
    ],
)
def test_telethon_document_classification(attr, expected):
    async def scenario(m):
        document = tl.Document(99, 0, b"", NOW, "application/octet-stream", 12, 1, [attr])
        msg = message(media=tl.MessageMediaDocument(document=document))
        await m.watcher(msg)
        await m.watcher(msg)
        v = m._report("day")["totals"]
        assert v["messages"] == 1 and v[expected] == 1
        if expected in ("voice", "round"):
            assert v[expected + "_s"] == attr.duration

    run(scenario)


def test_reactions_edits_and_repeated_updates():
    async def scenario(m):
        await m.watcher(message(message="ok"))
        update = tl.UpdateMessageReactions(
            tl.PeerUser(77),
            1,
            tl.MessageReactions([tl.ReactionCount(tl.ReactionCustomEmoji(1), 3, chosen_order=0)]),
        )
        await m.activity_update(update)
        await m.activity_update(update)
        await m.activity_update(tl.UpdateEditMessage(message(edit_date=NOW), 1, 1))
        v = m._report("day")["totals"]
        assert (v["reactions_received"], v["reactions_sent"], v["edits"]) == (2, 1, 1)

    run(scenario)


def test_message_metrics_and_command_events_are_independent():
    async def scenario(m):
        await m.watcher(message(out=False, message="question"))
        await m.watcher(
            message(
                2, message=".unknown input", via_bot_id=7, reply_to=tl.MessageReplyHeader(reply_to_msg_id=1)
            )
        )
        assert m._report("day")["totals"]["commands"] == 0
        m.allmodules.emit_activity("command_started", command="stat", module="Statistics")
        m.allmodules.emit_activity("command_finished", command="stat", module="Statistics", elapsed_ms=42)
        await m.on_query(SimpleNamespace(sender_id=2))
        await m.on_button(SimpleNamespace(sender_id=1))
        v = m._report("day")["totals"]
        assert [v[k] for k in ("active", "new", "commands", "answered", "replies", "inline", "buttons")] == [
            1
        ] * 7
        assert v["queries"] == 0 and v["latency"] == 42 and v["words"] == 2
        await m._toggle(AsyncMock(), "text", "day")
        await m.watcher(message(3, message="ignored text"))
        assert m._report("day")["totals"]["words"] == 2

    run(scenario)


def test_views_use_existing_form():
    async def scenario(m):
        m._edit = AsyncMock()
        form = stats._Panel(1, 77)
        for lang in (m.strings, m.strings_ru):
            m.strings = lang
            for section in "overview messages media modules dialogs commands runtime settings records inline activity".split():
                m._edit.reset_mock()
                await m._page(form, section, "day")
                assert m._edit.await_count == 1
                assert m._edit.await_args.kwargs.get("reply_markup") or m._edit.await_args.args[2]
            rows = m._markup("overview", "day")
            assert [len(row) for row in rows] == [4, 4, 4] and all("input" not in b for row in rows for b in row)
            m._account = AsyncMock(side_effect=TimeoutError())
            await m._page(form, "account", "day")
            assert m._edit.await_args_list[-2].args[1] == lang["loading"]
            assert m._edit.await_args.args[1] == lang["failure"]

    run(scenario)


def test_charts_edit_existing_form_without_sending_messages():
    async def scenario(m):
        await m.watcher(message(message="hello"))
        m._edit = AsyncMock()
        form = stats._Panel(1, 77)
        for kind in "overview chart activity records modules dialogs media commands wrapped".split():
            await m._page(form, kind, "day")
            image = m._edit.await_args.kwargs["image"]
            with Image.open(image) as result:
                assert result.format == "PNG" and result.size == (1200, 820)
                assert result.mode == "RGB"
                result.verify()
        m._client.send_file.assert_not_called()

    run(scenario)


def test_serverless_snapshot_is_restricted_to_owner(tmp_path):
    async def scenario(m):
        await m.watcher(message(message="private message"))
        m._write_project(tmp_path, m._payload("day"), await m._web())
        site = tmp_path / "dist/Feroku/Statistics"
        assert (site / "health/index.html").read_text() == stats.HEALTH
        endpoint = tmp_path / "tgcloud/endpoints/Feroku_Statistics.js"
        assert "private message" not in endpoint.read_text()
        assert "private message" not in (site / "index.html").read_text()
        if shutil.which("node"):
            js = endpoint.read_text().replace("export default function", "function report")
            js += "\nDate.now=()=>Date.UTC(2026,11,5);if(report({}, {initData:{user:{id:2}}})!==null || !report({}, {initData:{user:{id:1}}}).cards.length)process.exit(1)"
            await asyncio.to_thread(subprocess.run, ["node", "-e", js], check=True)
            await asyncio.to_thread(
                subprocess.run,
                ["node", "--check"],
                input=(await m._web())["index.html"].split("<script>")[-1].split("</script>")[0],
                text=True,
                check=True,
            )

    run(scenario)


def test_deploy_refuses_to_delete_other_apps():
    async def scenario(m):
        async def fetch(root, *args):
            assert args == ("fetch",)
            (root / ".tgcloud").mkdir()
            (root / ".tgcloud/static.json").write_text(json.dumps({"manifest": {"other/index.html": {}}}))

        m._cli = AsyncMock(side_effect=fetch)
        with pytest.raises(FileExistsError):
            await m._publish("day")
        assert m._cli.await_count == 1

    run(scenario)


def test_real_feroku_registrations_and_bot_updates():
    from feroku.inline.core import InlineManager
    from telethon import events

    async def scenario(m):
        assert set(m.feroku_commands) == {"stat"}
        manager = m.allmodules
        manager.client = SimpleNamespace(dispatcher=SimpleNamespace(raw_handlers=[]))
        manager.inline = InlineManager(manager.client, m._db, manager)
        manager.register_raw_handlers(m)
        manager.register_bot_update_handlers(m)
        assert manager.client.dispatcher.raw_handlers == [m.activity_update]
        assert {k for k, _ in manager.inline._bot_update_handlers.values()} == {
            "inline_query",
            "callback_query",
            "chosen_inline_result",
        }
        await m.on_query(events.InlineQuery.build(tl.UpdateBotInlineQuery(2, 1, "", "")))
        await m.on_button(
            events.CallbackQuery.build(tl.UpdateBotCallbackQuery(2, 1, tl.PeerUser(4), 5, 6, data=b"x"))
        )
        totals = m._report("day")["totals"]
        assert totals["buttons"] == totals["queries"] == 1
        for section in ("account", "overview", "settings", "media"):
            assert manager.inline._validate_markup(m._markup(section, "month"))
        manager.unregister_raw_handlers(m, "unload")
        manager.unregister_bot_update_handlers(m, "unload")
        assert not manager.inline._bot_update_handlers and not manager.client.dispatcher.raw_handlers

    run(scenario)


def test_account_dialog_count_cache_and_feedback():
    async def scenario(m):
        async def dialogs():
            for _ in range(2):
                yield SimpleNamespace(
                    entity=tl.User(7, bot=True),
                    id=7,
                    archived=True,
                    dialog=SimpleNamespace(peer=tl.PeerUser(7)),
                )

        client = AsyncMock(
            side_effect=[
                SimpleNamespace(users=[tl.User(1, is_self=True), tl.User(2)]),
                [],
                SimpleNamespace(count=4),
            ]
        )
        client.iter_dialogs = dialogs
        m._client = client
        m._edit = AsyncMock()
        form = stats._Panel(1, 77)
        await m._page(form, "account", "day")
        assert m._edit.await_args_list[0].args[1] == m.strings["loading"]
        assert m.strings["failure"] not in m._edit.await_args.args
        m._edit.reset_mock()
        await m._page(form, "account", "day")
        assert m._edit.await_count == 1
        counts = await m._account(False)
        assert (counts["contacts"], counts["blocked"], counts["bots"], counts["archived"]) == (1, 4, 1, 1)
        assert client.await_count == 3

    run(scenario)


def test_incoming_photo_and_outgoing_photo_are_separate():
    async def scenario(m):
        photo = tl.Photo(14, 0, b"", NOW, [], 1)
        await m.watcher(message(out=False, media=tl.MessageMediaPhoto(photo=photo)))
        totals = m._report("day")["totals"]
        assert totals["in_photos"] == 1 and totals["photos"] == 0

    run(scenario)


def test_automatic_repair_does_not_push_a_healthy_project():
    async def scenario(m):
        m.config["AUTO_RESTORE"] = True
        m._healthy = AsyncMock(return_value=True)

        async def fetch(root, *args):
            assert args == ("fetch",)
            folder = root / ".tgcloud/remote/endpoints"
            folder.mkdir(parents=True)
            from hashlib import sha256

            endpoint = root / "tgcloud/endpoints/Feroku_Statistics.js"
            (folder / "Feroku_Statistics.js").write_bytes(endpoint.read_bytes())
            m._data["endpoint_hash"] = sha256(endpoint.read_bytes()).hexdigest()
            manifest = {"index.html": {"hash": stats.ROOT_HASH}}
            for name, body in [("index.html", (await m._web())["index.html"]), ("health/index.html", stats.HEALTH)]:
                manifest["Feroku/Statistics/" + name] = {"hash": sha256(body.encode()).hexdigest()}
            (root / ".tgcloud/static.json").write_text(json.dumps({"manifest": manifest}))

        m._cli = AsyncMock(side_effect=fetch)
        assert await m._ensure_app("day")
        assert m._cli.await_count == 1

    run(scenario)


def test_deleted_endpoint_is_restored_without_replacing_static_files():
    async def scenario(m):
        from hashlib import sha256

        m.config["AUTO_RESTORE"] = True
        m._healthy = AsyncMock(return_value=True)

        async def cli(root, *args):
            if args == ("fetch",):
                (root / ".tgcloud").mkdir()
                manifest = {"other/index.html": {}, "index.html": {"hash": stats.ROOT_HASH}}
                for name, body in [("index.html", (await m._web())["index.html"]), ("health/index.html", stats.HEALTH)]:
                    manifest["Feroku/Statistics/" + name] = {"hash": sha256(body.encode()).hexdigest()}
                (root / ".tgcloud/static.json").write_text(json.dumps({"manifest": manifest}))
            else:
                assert args == ("push", "tgcloud/endpoints/Feroku_Statistics.js")

        m._cli = AsyncMock(side_effect=cli)
        assert await m._ensure_app("week")
        assert m._cli.await_count == 2

    run(scenario)


def test_sibling_pages_are_preserved_only_when_hash_matches(tmp_path, monkeypatch):
    from hashlib import sha256

    async def scenario(m):
        asset = "Feroku/Example/index.html"
        content = b"existing"
        manifest = {asset: {"hash": sha256(content).hexdigest(), "size": len(content)}}
        source = AsyncMock()
        source.__aenter__.return_value.status = 200
        source.__aenter__.return_value.content.readexactly.return_value = content
        session = AsyncMock()
        session.__aenter__.return_value.get = Mock(return_value=source)
        monkeypatch.setattr(stats.aiohttp, "ClientSession", Mock(return_value=session))
        m._base_url = lambda: "https://app123.tgcloud.ai/Feroku/Statistics/"
        await m._preserve_pages(tmp_path, manifest, {asset})
        assert (tmp_path / "dist" / asset).read_bytes() == content
        manifest[asset]["hash"] = "changed"
        with pytest.raises(FileExistsError):
            await m._preserve_pages(tmp_path, manifest, {asset})

    run(scenario)


def test_app_routes_keep_existing_redirects(tmp_path):
    other = {"from": "/other", "to": "/home", "status": 301}
    stats.Statistics._write_routes(tmp_path, {"redirects": [other], "spa": True})
    config = json.loads((tmp_path / "tgcloud.jsonc").read_text())["static"]
    assert other in config["redirects"] and config["spa"]
    routes = {r["from"]: r["to"] for r in config["redirects"]}
    assert routes["/Feroku/Statistics"] == "/Feroku/Statistics/index.html"
    assert routes["/Feroku/Statistics/health"] == "/Feroku/Statistics/health/index.html"


@pytest.mark.parametrize(
    "suffix,expected",
    [
        ("/Feroku/Statistics/", True),
        ("/Feroku/Statistics", True),
        ("/Feroku/Statistics/index.html#launch", True),
        ("/Feroku/Statistics2", False),
        ("/Token", False),
        ("/", False),
    ],
)
def test_statistics_url_is_scoped_to_its_own_page(suffix, expected):
    host = "https://app123.tgcloud.ai"
    assert stats.Statistics._matches_url(host + suffix, host + "/Feroku/Statistics/") is expected


@pytest.mark.parametrize(
    "inactive,target,result",
    [
        (True, None, "needs_open"),
        (False, "https://app123.tgcloud.ai/#private", "verified"),
        (False, "https://app123.tgcloud.ai/Feroku/Other/", "different"),
        (False, "https://other.example/Feroku/Statistics/", "different"),
        (False, None, "unconfirmed"),
    ],
)
def test_telegram_check_never_edits_settings_or_deploys(inactive, target, result):
    async def scenario(m):
        m.inline = SimpleNamespace(bot_username="ExampleBot", bot_id=12)
        m.config["MINI_APP_LINK"] = "https://t.me/ExampleBot/stats"
        m.config["AUTO_RESTORE"] = True
        m._base_url = lambda: "https://app123.tgcloud.ai/Feroku/Statistics/"
        app = tl.BotApp(1, 2, "stats", "Statistics", "", tl.PhotoEmpty(1), 0)
        info = tl.messages.BotApp(app, inactive=inactive)
        m._client = AsyncMock(side_effect=[info, tl.WebViewResultUrl(target) if target else TimeoutError()])
        m._client.get_input_entity.return_value = tl.InputPeerUser(12, 5)
        m._healthy = AsyncMock(return_value=True)
        m._publish = AsyncMock()
        m._edit = AsyncMock()
        assert await m._check_url(refresh=True) == result
        assert "private" not in repr(m._url_status)
        m._publish.assert_not_called()
        m._client.send_message.assert_not_called()
        assert await m._check_url() == result
        assert m._client.await_count == (1 if inactive else 2)
        assert isinstance(m._client.await_args_list[0].args[0], stats.functions.messages.GetBotAppRequest)
        if not inactive:
            request = m._client.await_args_list[1].args[0]
            assert isinstance(request, stats.functions.messages.RequestAppWebViewRequest)
            assert not request.write_allowed

    run(scenario)


def test_wrong_inline_bot_is_not_contacted():
    async def scenario(m):
        m.inline = SimpleNamespace(bot_username="ExampleBot", bot_id=12)
        m.config["MINI_APP_LINK"] = "https://t.me/OtherBot/stats"
        m._base_url = lambda: "https://app123.tgcloud.ai/Feroku/Statistics/"
        m._client = AsyncMock()
        assert await m._check_url() == "no_link"
        m._client.get_input_entity.assert_not_called()

    run(scenario)


def test_legacy_chosen_only_counts_matching_owner_events_without_hooks():
    async def scenario(m):
        m.inline = SimpleNamespace(_units={"uid": {
            "type": "form", "_chosen_result_id": "ok",
            "buttons": [[{"input": "Value", "_switch_query": "switch"}]],
        }})
        for m._hooks in (True, False):
            for args in [(1, "uid", "wrong"), (2, "uid", "ok"), (1, "uid", "ok"),
                         (1, "switch sample", "ok"), (1, "   ", "ok"), (1, "other", "ok")]:
                await m.on_chosen(tl.UpdateBotInlineSend(*args))
        m._disabled.add("inline")
        await m.on_chosen(tl.UpdateBotInlineSend(1, "uid", "ok"))
        totals = m._report("day")["totals"]
        assert totals["forms"] == totals["inputs"] == 1
        assert "sample" not in repr(m._data)
        m._hooks = True

    run(scenario)


def test_dialog_names_and_sticker_links_stay_local():
    async def scenario(m):
        async def dialogs():
            yield SimpleNamespace(id=77, name="A & <B>")

        m._rank("chat", m._tag(77))
        m._rank("pack", "123")
        m._rank("pack", "456")
        m._pack_refs["456"] = tl.InputStickerSetID(456, 789)
        m._client = AsyncMock(side_effect=[
            SimpleNamespace(sets=[SimpleNamespace(id=123, title="Ice & Fire", short_name="Ice_fire")]),
            SimpleNamespace(set=SimpleNamespace(title="Other", short_name="OtherPack")),
        ])
        m._client.iter_dialogs = dialogs
        m._edit = AsyncMock()
        form = stats._Panel(1, 77)
        await m._page(form, "dialogs", "day")
        assert "A &amp; &lt;B&gt;" in m._edit.await_args.args[1]
        assert m._edit.await_args_list[0].args[1] == m.strings["labels"]
        m._edit.reset_mock()
        await m._page(form, "dialogs", "day")
        assert m._edit.await_count == 1
        await m._page(form, "media", "day")
        text = m._edit.await_args.args[1]
        assert '<a href="https://t.me/addstickers/Ice_fire">Ice &amp; Fire</a>' in text
        assert "addstickers/OtherPack" in text
        assert "A &" not in repr(m._data) + repr(m._payload("day"))
        assert "Ice_fire" not in repr(m._data)

    run(scenario)


def raw_bot(m):
    bot = AsyncMock(return_value=True)
    bot.add_event_handler = Mock()
    bot.remove_event_handler = Mock()
    bot.session = SimpleNamespace(dc_id=2)
    m.inline = SimpleNamespace(_bot_client=bot, bot_username="test_bot", bot_id=42, form=AsyncMock())
    return bot


def test_rich_inline_without_chart():
    async def scenario(m):
        bot = raw_bot(m)
        bot.upload_file.side_effect = TimeoutError()
        m._listen()
        panel = stats._Panel(1, 77)
        panel.inline_id = tl.InputBotInlineMessageID64(2, 77, 51, 123)
        m._panels[panel.key] = panel
        await m._summary(panel, "day", m._report("day"))
        assert len(panel.actions) == 12
        for lang in (m.strings, m.strings_ru):
            m.strings = lang
            for section in "messages media dialogs commands modules inline runtime activity more records settings".split():
                await m._page(panel, section, "day")
                edit = bot.await_args.args[0]
                assert bytes(edit) and isinstance(edit.rich_message, tl.InputRichMessage)
                assert edit.reply_markup is None and panel.actions
            await m._edit(panel, lang["loading"], [])
            assert not panel.actions
            heading = bot.await_args.args[0].rich_message.blocks[0].text
            assert isinstance(heading, tl.TextBold) and heading.text.text == lang["loading"][3:-4]
        panel.inline_id.dc_id = 4
        bot._call.side_effect = ValueError()
        with pytest.raises(ValueError):
            await m._edit(panel, "Test", m._markup("overview", "day"))
        bot._return_exported_sender.assert_awaited_once_with(bot._borrow_exported_sender.return_value)
        assert not panel.actions

    run(scenario)


@pytest.mark.parametrize("premium", [True, False])
def test_account_selects_statistics_ui(premium):
    async def scenario(m):
        await m.on_unload()
        client = m._client
        client.get_me = AsyncMock(return_value=tl.User(1, premium=premium))
        await m.client_ready(client, m._db)
        assert m._premium is premium
        for lang in (m.strings, m.strings_ru):
            m.strings = lang
            for section in ("overview", "dialogs", "media", "more", "settings"):
                rich, actions = m._rich_view(m._render(section, m._report("day")), m._markup(section, "day"))
                assert actions and bytes(rich)
                assert ("TextCustomEmoji" in str(rich.to_dict())) is premium
            loading, _ = m._rich_view(lang["loading"], [])
            assert ("TextCustomEmoji" in str(loading.to_dict())) is premium

    run(scenario)


def test_statistics_uses_cached_premium_status_when_get_me_fails():
    async def scenario(m):
        await m.on_unload()
        client = m._client
        client.feroku_me = tl.User(1, premium=True)
        client.get_me = AsyncMock(side_effect=TimeoutError)
        await m.client_ready(client, m._db)
        label = m._rich_label("overview", "Statistics")
        assert isinstance(label.texts[0], tl.TextCustomEmoji)
        assert label.texts[0].document_id == stats.ICONS["overview"][0]

    run(scenario)


def test_statistics_rich_wire_format_and_actions():
    from telethon.extensions import BinaryReader

    async def scenario(m):
        m._premium = True
        for size in range(7):
            rows = [[m._button("back", m._page, "overview", "day") for _ in range(size)]] if size else []
            rich, actions = m._rich_view("<b>Title</b>\n<blockquote>A &amp; B <b>2</b></blockquote>", rows)
            with BinaryReader(bytes(rich)) as reader:
                decoded = reader.tgread_object()
            assert decoded.blocks[1].rows[0].cells[0].text.text == "A & B"
            assert decoded.blocks[1].rows[0].cells[1].text.text.text == "2"
            cells = [c for row in decoded.blocks[-1].rows for c in row.cells] if size else []
            assert len(cells) == len(actions) == size
            if cells:
                expected = ([1], [2], [3], [2, 2], [3, 2], [3, 3])[size - 1]
                assert [len(row.cells) for row in decoded.blocks[-1].rows] == expected
                assert all(sum(c.colspan or 1 for c in row.cells) == 6 for row in decoded.blocks[-1].rows)
            for cell in cells:
                assert cell.text.type.data in actions
                icon = cell.text.text.texts[0]
                assert isinstance(icon, tl.TextCustomEmoji)
                assert (icon.document_id, icon.alt) == stats.ICONS["back"]
        rich, actions = m._rich_view("<b>App</b>", [[{"text": "Open", "url": "https://t.me/test/myapp"}]])
        assert rich.blocks[-1].rows[0].cells[0].text.type.url == "https://t.me/test/myapp"
        assert not actions

    run(scenario)


@pytest.mark.parametrize("reply,top,forum,anchor", [
    (None, None, False, 50),
    (20, None, False, 20),
    (10, None, True, 50),
    (20, 10, True, 20),
])
@pytest.mark.parametrize("premium", [True, False])
def test_rich_anchor_and_first_edit(monkeypatch, reply, top, forum, anchor, premium):
    from telethon.extensions import BinaryReader

    async def scenario(m):
        m._premium = premium
        bot = raw_bot(m)
        m._count_dialogs = AsyncMock()
        bot.get_input_entity.return_value = tl.InputPeerUser(1, 123)
        bot.upload_file.return_value = tl.InputFile(1, 1, "Statistics.png", "")
        m._client = AsyncMock()
        m._client.get_input_entity.side_effect = lambda v: tl.InputPeerUser(42 if v == "test_bot" else 77, 123)
        inline_id = tl.InputBotInlineMessageID64(2, 77, 51, 123)
        rpc = stats.functions.messages
        edits = []

        async def answer(req):
            assert bytes(req)
            if isinstance(req, rpc.UploadMediaRequest):
                return SimpleNamespace(photo=tl.Photo(14, 42, b"photo", NOW, [], 1))
            if isinstance(req, rpc.EditInlineBotMessageRequest):
                assert req.id == inline_id and req.reply_markup is None
                with BinaryReader(bytes(req.rich_message)) as reader:
                    edits.append(reader.tgread_object())
            return True

        async def invoke(req):
            assert bytes(req)
            if isinstance(req, rpc.GetInlineBotResultsRequest):
                await m._raw_update(tl.UpdateBotInlineQuery(2, 1, req.query, ""))
                result = bot.await_args.args[0]
                assert isinstance(result, rpc.SetInlineBotResultsRequest)
                assert result.private and result.cache_time == 0
                assert ("TextCustomEmoji" in str(result.results[0].to_dict())) is premium
                return SimpleNamespace(query_id=2, results=result.results)
            assert isinstance(req, rpc.SendInlineBotResultRequest)
            assert req.reply_to.reply_to_msg_id == anchor
            assert req.reply_to.top_msg_id == (10 if forum else None)
            await m._raw_update(tl.UpdateBotInlineSend(1, req.id, req.id, msg_id=inline_id))
            return SimpleNamespace(updates=[tl.UpdateMessageID(51, req.random_id)])

        bot.side_effect = answer
        m._client.side_effect = invoke
        header = tl.MessageReplyHeader(
            reply_to_msg_id=reply, reply_to_top_id=top, forum_topic=forum
        ) if reply else None
        command = message(50, message=".stat", reply_to=header)
        monkeypatch.setattr(tl.Message, "delete", AsyncMock())
        await m.stat(command)
        m.inline.form.assert_not_called()
        command.delete.assert_awaited_once()
        panel, = m._panels.values()
        assert panel.message_id == 51 and panel.result is None
        old = set(panel.actions)
        week = next(k for k, (_, args) in panel.actions.items() if args == ("overview", "week"))
        for user, target in [(2, inline_id), (1, tl.InputBotInlineMessageID64(2, 77, 52, 123))]:
            await m._raw_update(tl.UpdateInlineBotCallbackQuery(5, user, target, 5, data=week))
        assert len(edits) == 1
        for query in (6, 7):
            await m._raw_update(tl.UpdateInlineBotCallbackQuery(query, 1, inline_id, 5, data=week))
        assert len(edits) == 2 and old.isdisjoint(panel.actions)
        assert len(old) == len(panel.actions) == 12
        for selected, rich in enumerate(edits):
            assert rich.photos[0].id == rich.blocks[3].photo_id == 14
            assert len(rich.blocks[2].rows[0].cells) == 4 and not rich.blocks[2].bordered
            label = rich.blocks[2].rows[0].cells[selected].text.text
            assert isinstance(label.texts[1] if premium else label, tl.TextBold)
            assert ("TextCustomEmoji" in str(rich.to_dict())) is premium
        m._count_dialogs.assert_not_called()
        with Image.open(bot.upload_file.await_args.args[0]) as image:
            image.verify()
        m._detach()
        bot.remove_event_handler.assert_called_once()
        assert not m._panels

    run(scenario)


def test_history_restores_missing_legacy_after_v2_backup_without_double_counting():
    async def scenario(m):
        await m.watcher(message(message="test"))
        await m.on_unload()
        db = m._db
        yesterday = NOW - timedelta(days=1)
        for period, start in (("day", yesterday.date()), ("month", m._dates("month")[0])):
            db.set("Statistics", f"cnt_{period}_messages", 25)
            db.set("Statistics", f"cnt_{period}_reset_ts",
                   int(datetime.combine(start, datetime.min.time(), m._tz()).timestamp()))
        for _ in range(2):
            restored = Database(m._client)
            restored.save = Mock(return_value=True)
            restored.update(json.loads(json.dumps(db)))
            await m.client_ready(m._client, restored)
            assert m._report("day")["totals"]["messages"] == 1
            assert m._report("month")["totals"]["messages"] == 26
            m._edit = AsyncMock()
            form = stats._Panel(1, 77)
            await m._history(form, "day")
            assert "2026-12-16" in m._edit.await_args.args[1]
            assert "<b>25</b>" in m._edit.await_args.args[1]
            await m._archive(form, "day")
            assert "2026-12-01" in m._edit.await_args.args[1]
            assert restored.get("Statistics", "cnt_day_messages") == 25
            db = restored
            await m.on_unload()
        await m.client_ready(m._client, db)

    run(scenario)


def test_history_keeps_old_days_and_navigates_across_gaps():
    async def scenario(m):
        old = m._initial()
        old["days"]["2023-01-03"] = {"messages": 31}
        m._data = m._restore(old)
        await m.watcher(message(message="test"))
        m._now = lambda: NOW + timedelta(days=1)
        await m.watcher(message(2, message="test"))
        m._edit = AsyncMock()
        form = stats._Panel(1, 77)
        await m._history(form, "day")
        assert "2026-12-17" in m._edit.await_args.args[1]
        older = m._edit.await_args.args[2][0][0]
        await older["callback"](form, *older["args"])
        assert "2023-01-03" in m._edit.await_args.args[1]
        assert "<b>31</b>" in m._edit.await_args.args[1]
        m._flush()
        await m.on_unload()
        await m.client_ready(m._client, m._db)
        assert m._data["days"]["2023-01-03"]["messages"] == 31

    run(scenario)


def test_compact_history_roundtrip_and_rollover(monkeypatch):
    async def scenario(m):
        old = m._initial()
        old["seen"] = {"ffffffffffffffff": 1, "aaaaaaaaaaaaaaaa": 1}
        old["legacy"] = {"year": ["2026-01-01", {"messages": 42}]}
        old["days"] = {
            "2026-11-29": {"messages": 10, "chat": {"ffffffffffffffff": 3, "unseen": 1}},
            "2026-11-30": {"messages": 8, "h7": 8, "cmd": {"тест": 3}, "mod": {"Demo": 1}},
            "2026-12-17": {"incoming": 2, "sticker": {"12345": 9}, "pack": {"123": 3}},
        }
        m._data = m._restore(old)
        expected = m._report("year")
        stored = json.loads(json.dumps(m._snapshot()))
        assert list(stored["days"]) == ["2026-12-17"]
        assert list(stored["months_z1"]) == ["2026-11"]
        m._data = m._restore(stored)
        assert m._data == old
        assert m._report("year") == expected
        m._snapshot()
        with monkeypatch.context() as patch:
            patch.setattr(m, "_pack", Mock(side_effect=AssertionError("unexpected recompression")))
            m._add(incoming=1)
            assert m._snapshot()["months_z1"] == stored["months_z1"]
        assert stored["days"]["2026-12-17"]["incoming"] == 2
        m._now = lambda: NOW + timedelta(days=15)
        await m.watcher(message(4, message="not saved"))
        m._flush()
        backup = json.loads(json.dumps(m._db.get("Statistics", "activity_v2")))
        assert sorted(backup["months_z1"]) == ["2026-11", "2026-12"]
        assert list(backup["days"]) == ["2027-01-01"]
        assert m._restore(backup) == m._data
        assert m._data["days"]["2026-12-17"]["incoming"] == 3

    run(scenario)


def test_archived_days_survive_restart_on_first_of_month():
    async def scenario(m):
        m._now = lambda: NOW + timedelta(days=13)
        m._add(messages=15)
        m._now = lambda: NOW + timedelta(days=14)
        m._add(messages=20)
        await m.on_unload()
        m._now = lambda: NOW + timedelta(days=15)
        await m.client_ready(m._client, m._db)
        await m.on_unload()
        await m.client_ready(m._client, m._db)
        assert m._data["days"]["2026-12-30"]["messages"] == 15
        assert m._data["days"]["2026-12-31"]["messages"] == 20
        assert m._report("year")["totals"]["messages"] == 0

    run(scenario)


def test_invalid_archive_does_not_replace_database():
    async def scenario(m):
        stored = m._initial()
        stored["months_z1"] = {"2026-12": m._pack({"123": {}})[:-4]}
        saved = json.dumps(stored)
        with pytest.raises(ValueError):
            m._restore(stored)
        assert json.dumps(stored) == saved
        m._data = m._restore(m._initial())

    run(scenario)


def test_compact_year_has_same_report_and_reduced_json_size():
    async def scenario(m):
        old = m._initial()
        tags = [m._tag(i) for i in range(60)]
        old["seen"] = dict.fromkeys(tags, 1)
        for i in range(365):
            day = (m._now().date() - timedelta(days=i)).isoformat()
            old["days"][day] = {
                "messages": i,
                "incoming": i * 2,
                "chat": {tags[(i + j) % 60]: i + j for j in range(20)},
                "cmd": {"stat": i, "help": 2},
                "mod": {"Statistics": i},
                **{f"h{hour}": i % (hour + 1) for hour in range(24)},
            }
        m._data = m._restore(old)
        report = m._report("year")
        saved = json.dumps(m._snapshot(), indent=4)
        assert len(saved) < len(json.dumps(old, indent=4)) // 3
        m._data = m._restore(json.loads(saved))
        assert m._data == old
        assert m._report("year") == report

    run(scenario)


def test_chat_directions_rank_by_own_messages_and_survive_archive():
    async def scenario(m):
        number = 0

        async def send(peer, out, times, post=False):
            nonlocal number
            for _ in range(times):
                number += 1
                msg = tl.Message(number, peer_id=peer, date=NOW, out=out, post=post)
                await m.watcher(msg)
                await m.watcher(msg)

        await send(tl.PeerUser(77), True, 3)
        await send(tl.PeerUser(78), False, 8)
        await send(tl.PeerUser(78), True, 1)
        await send(tl.PeerChat(3), False, 5)
        await send(tl.PeerChannel(4), True, 2)
        await send(tl.PeerChannel(5), True, 1, True)
        await send(tl.PeerChannel(5), False, 6, True)
        report = m._report("week")
        totals = report["totals"]
        assert (totals["messages"], totals["incoming"]) == (7, 19)
        assert (totals["out_private"], totals["in_private"]) == (4, 8)
        assert (totals["out_groups"], totals["in_groups"]) == (2, 5)
        assert (totals["out_channels"], totals["in_channels"]) == (1, 6)
        assert m._top_chats(report, "private") == [(m._tag(77), [3, 0]), (m._tag(78), [1, 8])]
        assert m._top_chats(report, "groups")[0] == (m._tag(-1000000000004), [2, 0])
        m._now = lambda: NOW + timedelta(days=1)
        m._add(starts=1)
        await m.on_unload()
        await m.client_ready(m._client, m._db)
        assert m._report("week")["peers"] == report["peers"]
        assert m._report("day")["peers"]["private"] == {}
        m._names[m._tag(77)] = "A & <B>"
        for lang in (m.strings, m.strings_ru):
            m.strings = lang
            text = m._render("dialogs", report)
            assert "A &amp; &lt;B&gt;" in text and "7 / 19" in text
            rich, _ = m._rich_view(text, m._markup("dialogs", "week"))
            tables = [block for block in rich.blocks if isinstance(block, tl.PageBlockTable)]
            headers = [table.rows[0] for table in tables if len(table.rows[0].cells) == 3]
            assert len(headers) == 3
            for row in headers:
                assert all(cell.header for cell in row.cells)
                assert [c.text.text.text for c in row.cells[1:]] == [lang["sent_col"], lang["received_col"]]
            assert bytes(rich)

    run(scenario)


def test_old_chat_counts_are_not_assigned_a_direction():
    async def scenario(m):
        tag = m._tag(77)
        m._bucket().update(chat={tag: 7}, private=7)
        await m.watcher(message(out=False))
        report = m._report("day")
        assert report["ranks"]["chat"][tag] == 8
        assert report["peers"]["private"][tag] == [0, 1]
        assert report["totals"]["private"] == 7
        assert m.strings["unsplit"] in m._render("dialogs", report)

    run(scenario)


def test_loading_is_a_single_heading_and_media_has_column_headers():
    async def scenario(m):
        for lang in (m.strings, m.strings_ru):
            m.strings = lang
            for key in ("loading", "labels", "opening", "deploy"):
                assert lang[key].startswith("<b>") and lang[key].endswith("</b>")
                rich, _ = m._rich_view(lang[key], [])
                assert len(rich.blocks) == 1 and isinstance(rich.blocks[0], tl.PageBlockHeading3)
            report = m._report("day")
            report["totals"].update(gifs=3, in_gifs=226)
            text = m._render("media", report)
            assert f"{lang['sent_col']} / {lang['received_col']}" in text
            rich, _ = m._rich_view(text, m._markup("media", "day"))
            table = next(x for x in rich.blocks if isinstance(x, tl.PageBlockTable) and len(x.rows) > 1)
            assert all(cell.header for cell in table.rows[0].cells)
            gif = next(row for row in table.rows if getattr(row.cells[0].text, "text", "") == "GIF")
            assert gif.cells[1].text.text.text == "3" and gif.cells[2].text.text == "226"

    run(scenario)


def test_received_sticker_sets_and_all_dialogs_are_counted():
    async def scenario(m):
        attr = tl.DocumentAttributeSticker("", tl.InputStickerSetID(2, 3))
        doc = tl.Document(99, 0, b"", NOW, "application/octet-stream", 12, 1, [attr])
        for number, out in enumerate([True, False, False], 1):
            await m.watcher(message(number, out=out, media=tl.MessageMediaDocument(document=doc)))
        for number in range(300, 600):
            await m.watcher(tl.Message(1, peer_id=tl.PeerUser(number), date=NOW, out=True))
        report = m._report("day")
        assert report["totals"]["active"] == 301
        assert report["totals"]["out_private"] == 301
        assert report["totals"]["in_private"] == 2
        assert report["ranks"]["pack"]["2"] == 1
        assert report["ranks"]["in_pack"]["2"] == 2
        m._packs["2"] = ("Set & Name", "sample")
        text = m._render("media", report)
        assert 'Set &amp; Name</a> <b>1 / 2</b>' in text
        rich, _ = m._rich_view(text, m._markup("media", "day"))
        assert bytes(rich)

    run(scenario)


def test_unavailable_rich_result_reports_error_without_html_form(monkeypatch):
    async def scenario(m):
        raw_bot(m)
        m._client = AsyncMock(return_value=SimpleNamespace(results=[]))
        m._client.get_input_entity.return_value = tl.InputPeerUser(42, 123)
        answer = AsyncMock()
        monkeypatch.setattr(stats.utils, "answer", answer)
        command = message(50, message=".stat")
        await m.stat(command)
        m.inline.form.assert_not_called()
        answer.assert_awaited_once_with(command, m.strings["failure"])
        assert not m._panels
        m._client.delete_messages.assert_not_called()

    run(scenario)


def test_recap_season_boundaries_and_new_year(tmp_path):
    async def scenario(m):
        m._data["days"] = {
            "2025-12-01": {"messages": 800},
            "2026-03-01": {"messages": 32, "h7": 32, "chat": {"a": 32}},
            "2026-12-31": {"messages": 4, "incoming": 8, "chat": {"a": 4}},
            "2027-01-01": {"messages": 50},
        }
        m._data["legacy"]["year"] = ["2026-01-01", {"messages": 11}]
        for current, expected in [
            ("2026-11-30", None), ("2026-12-01", 2026), ("2027-01-10", 2026), ("2027-01-11", None)
        ]:
            m._now = lambda: datetime.fromisoformat(current).replace(tzinfo=m._tz())
            data = m._payload("week")
            buttons = [b for row in m._markup("more", "week") for b in row]
            assert any(b.get("callback") == m._cloud for b in buttons) == bool(expected)
            if not expected:
                assert data is None
                continue
            assert data["year"] == expected
            if current == "2026-12-01":
                assert data["cards"][0][1] == 43
                continue
            assert [value for _, value in data["cards"][:3]] == [47, 8, 1]
            assert data["end"] == "2026-12-31" and data["active"] == 2
            assert sum(data["months"]) == 36 and data["hours"][7] == 32
            assert data["best"] == "2026-03-01"
            m._write_project(tmp_path, data, await m._web())
            if shutil.which("node"):
                js = (tmp_path / "tgcloud/endpoints/Feroku_Statistics.js").read_text()
                js = js.replace("export default function", "function report")
                js += """
for(const [date,allowed] of [
 ['2026-11-30T20:59:59Z',false],['2026-11-30T21:00:00Z',true],
 ['2027-01-10T20:59:59Z',true],['2027-01-10T21:00:00Z',false],
 ['2027-12-01T00:00:00Z',false]]){
 Date.now=()=>Date.parse(date)
 for(const id of [1,2]){
  if(Boolean(report({}, {initData:{user:{id}}}))!==(allowed&&id===1))process.exit(1)
 }
}
"""
                subprocess.run(["node", "-e", js], check=True)

    run(scenario)


def test_direct_season_button_requires_current_verified_target():
    async def scenario(m):
        m.inline = SimpleNamespace(bot_username="test_bot", bot_id=12)
        m._base_url = lambda: "https://app123.tgcloud.ai/Feroku/Statistics/"
        link = "https://t.me/test_bot/app123"
        m.config["MINI_APP_LINK"] = link
        m._hosting_status = "ready"
        m._save_binding(link, m._root_url(), "verified")
        m._data["recap_sync"] = m._sync_key(NOW)
        assert m._markup("more", "week")[-1][0]["url"] == link + "?startapp=statistics&mode=fullscreen"
        assert m._markup("settings", "week")[-2][0]["callback"] == m._cloud
        m.inline.bot_username = "different_bot"
        assert m._markup("more", "week")[-1][0]["callback"] == m._cloud

    run(scenario)


def test_year_story_aggregates_trackers_without_exporting_identities():
    async def scenario(m):
        tag = m._tag(77)
        m._data["days"] = {
            "2026-01-01": {
                "messages": 3, "incoming": 7, "h18": 3, "voice_s": 56, "in_round_s": 42,
                "chat": {tag: [0, 3, 7]}, "cmd": {"stat": 2}, "mod": {"Statistics": 2},
                "pack": {"secret-set": 2}, "in_pack": {"secret-set": 1}, "out_private": 3,
                "in_private": 7, "inline": 4, "seconds": 900, "words": 200, "unused_secret": 72,
            },
            "2026-01-02": {"messages": 2, "h18": 2, "chat": {tag: [0, 2, 0]}, "cmd": {"stat": 1}},
            "2026-01-04": {"messages": 1, "h22": 1, "reactions_sent": 2, "buttons": 4},
            "2025-12-31": {"messages": 900, "cmd": {"ignored": 400}},
        }
        m._data["account"] = {"chats": 8, "folders": 3, "phone": "private"}
        m._names[tag] = "private"
        data = m._payload()
        assert data["series"][:4] == [[3, 7], [2, 0], [0, 0], [1, 0]]
        assert data["heat"][3][18] == 3 and data["hours"][18] == 5
        assert data["longest"] == 2 and data["streak"] == 0
        assert data["chats"]["private"] == [5]
        assert data["account"] == {"chats": 8, "folders": 3}
        assert data["top"] == {"cmd": [["stat", 3]], "mod": [["Statistics", 2]]}
        assert data["packs"] == [[2, 1]]
        assert data["totals"]["in_round_s"] == 42 and data["totals"]["buttons"] == 4
        assert data["totals"]["active"] == 1 and data["totals"]["words"] == 200
        assert all(secret not in json.dumps(data) for secret in [tag, "secret-set", "unused_secret", "phone"])

    run(scenario)


def test_story_assets_are_complete_and_integrity_checked():
    directory = PATH.parent / "Storage" / "Statistics" / "WEB"
    files = {key: (directory / key).read_bytes() for key in stats.WEB_FILES}
    html = stats.Statistics._bundle(files)
    assert 'src="winter.js"' not in html and 'href="style.css"' not in html
    assert html.count("data:font/woff2;base64,") == 4
    assert "function winter(" in html and "function postcard(" in html
    files["story.js"] += b" "
    with pytest.raises(ValueError):
        stats.Statistics._bundle(files)


def test_account_banner_uses_rich_photo_without_premium():
    async def scenario(m):
        bot = raw_bot(m)
        m._listen()
        panel = stats._Panel(1, 77)
        panel.inline_id = tl.InputBotInlineMessageID64(2, 77, 51, 123)
        m._panels[panel.key] = panel
        m.config["BANNER_URL"] = "https://example.com/banner.jpg"
        m._account = AsyncMock(return_value={})
        m._account_text = Mock(return_value="<b>Account</b>")
        bot.get_input_entity.return_value = tl.InputPeerUser(1, 123)
        bot.side_effect = [True, SimpleNamespace(photo=tl.Photo(14, 42, b"photo", NOW, [], 1)), True]
        await m._page(panel, "account", "day")
        upload = bot.await_args_list[1].args[0]
        assert isinstance(upload.media, tl.InputMediaPhotoExternal)
        assert upload.media.url == m.config["BANNER_URL"] and bytes(upload)
        rich = bot.await_args.args[0].rich_message
        assert rich.photos[0].id == 14 and "TextCustomEmoji" not in str(rich.to_dict())

    run(scenario)


def _http_session(monkeypatch, response):
    session = Mock()
    ctx = Mock(__aenter__=AsyncMock(return_value=response), __aexit__=AsyncMock(return_value=False))
    session.get.return_value = ctx
    outer = Mock(__aenter__=AsyncMock(return_value=session), __aexit__=AsyncMock(return_value=False))
    monkeypatch.setattr(stats.aiohttp, "ClientSession", Mock(return_value=outer))
    return session


@pytest.mark.parametrize("body,valid", [(stats.HEALTH.encode(), True), (b"other", False)])
def test_health_checks_the_actual_static_file_without_following_redirects(monkeypatch, body, valid):
    async def scenario(m):
        response = Mock(status=200)
        response.content.readexactly = AsyncMock(side_effect=[asyncio.IncompleteReadError(body, 100),
            asyncio.IncompleteReadError(ROOT_ROUTER.encode(), 1024)])
        session = _http_session(monkeypatch, response)
        m._base_url = lambda: "https://app123.tgcloud.ai/Feroku/Statistics/"
        assert await m._healthy() is valid
        assert session.get.call_args_list[0].args[0] == m._base_url() + "health/"
        assert all(c.kwargs == {"allow_redirects": False} for c in session.get.call_args_list)
        if valid:
            assert session.get.call_args_list[1].args[0] == m._root_url()
    run(scenario)


def test_foreign_root_prevents_automatic_static_and_endpoint_writes():
    async def scenario(m):
        async def fetch(root, *args):
            assert args == ("fetch",)
            (root / ".tgcloud").mkdir()
            (root / ".tgcloud/static.json").write_text(json.dumps({"manifest": {"index.html": {"hash": "foreign"}}}))
        m._cli = AsyncMock(side_effect=fetch)
        with pytest.raises(FileExistsError):
            await m._publish("year")
        assert m._cli.await_count == 1 and m._hosting_status == "conflict"
    run(scenario)


def test_router_preserves_launch_context_without_open_redirects():
    import shutil
    node = shutil.which("node")
    if not node:
        pytest.skip("Node not installed")
    js = ROOT_ROUTER.split("<script>")[1].split("</script>")[0]
    script = """
    const vm = require('node:vm'), run = (route) => {
        const a = {}, search='?lang=ru', hash='#tgWebAppData=' + encodeURIComponent('start_param=' + route);
        let target = null;
        const c = {URLSearchParams, document:{getElementById:()=>a},
                   location:{search,hash,replace:(s)=>{target=s}}};
        vm.runInNewContext(SOURCE, c);
        if(a.href !== '/Feroku/Statistics/index.html' + search + hash) throw Error('context lost');
        return target;
    };
    if (!run('statistics') || run('https://outside.invalid/') !== null || run('') !== null) process.exit(1);
    """.replace('SOURCE', json.dumps(js))
    subprocess.run([node, "-e", script], check=True)


def test_unreachable_host_does_not_publish_or_send_messages():
    async def scenario(m):
        m.inline=SimpleNamespace(bot_id=12,bot_username="ExampleBot",bot=AsyncMock())
        m.config["TGCLOUD_TOKEN"]="app123:test"
        m.config["MINI_APP_LINK"]="https://t.me/ExampleBot/test"
        m._telegram_url_status=AsyncMock(return_value="verified")
        m._healthy=AsyncMock(side_effect=TimeoutError())
        m._publish=AsyncMock(); m._edit=AsyncMock()
        await m._cloud(stats._Panel(1,77),"year")
        assert m.strings["hosting_down"] in m._edit.await_args.args[1]
        assert all("url" not in b for row in m._edit.await_args.kwargs["reply_markup"] for b in row)
        m._publish.assert_not_called(); m.inline.bot.send_message.assert_not_called()
    run(scenario)


def test_onboarding_once_across_ready_and_restart_without_publish_or_botfather():
    from feroku.inline.core import InlineManager
    async def scenario(m):
        await m.on_unload()
        m.inline = InlineManager(m._client, m._db, m.allmodules)
        m.inline.bot_id = 12; m.inline.bot_username = "ExampleBot"; m.inline._bot = AsyncMock()
        m._publish = AsyncMock(side_effect=AssertionError("startup deploy"))
        m._telegram_url_status = AsyncMock(return_value="verified")
        m._client.conversation = Mock(side_effect=AssertionError("BotFather"))
        async def restart():
            await m.client_ready(m._client,m._db)
            await m.inline_ready()
            await m._startup
        await restart()
        sent=m.inline.bot.send_rich_message.await_args
        assert sent.args[0] == m._owner
        assert "reply_markup" not in sent.kwargs
        row = sent.kwargs["rich_message"].blocks[-1]
        assert isinstance(row,tl.PageBlockButtonRow) and row.align_center
        assert [button.type.url for button in row.buttons] == [stats.SETUP_COVER, stats.SETUP_GUIDE]
        assert isinstance(sent.kwargs["rich_message"],tl.InputRichMessage)
        assert [type(x) for x in sent.kwargs["rich_message"].blocks]==[tl.PageBlockParagraph,tl.PageBlockHeading3,tl.PageBlockParagraph,tl.PageBlockParagraph,tl.PageBlockButtonRow]
        assert bytes(sent.kwargs["rich_message"])
        m.inline.bot.send_message.assert_not_called()
        assert (PATH.parent / "Storage/Statistics/SETUP.md").exists()
        await m.on_unload()
        await restart()
        assert m.inline.bot.send_rich_message.await_count==1
        m.config["TGCLOUD_TOKEN"]="app123:test"
        m.config["MINI_APP_LINK"]="https://t.me/ExampleBot/explicit"
        await m.on_unload(); await restart()
        assert m.inline.bot.send_rich_message.await_count==1 and not m.get("setup_notice_v1",False)
        m.config["MINI_APP_LINK"]=""
        await m.on_unload(); await restart()
        assert m.inline.bot.send_rich_message.await_count==2
        m._publish.assert_not_called(); m._client.conversation.assert_not_called()
    run(scenario)


def test_transient_error_not_mistaken_for_missing_on_startup():
    from feroku.inline.core import InlineManager
    async def scenario(m):
        m.inline=InlineManager(m._client,m._db,m.allmodules)
        m.inline.bot_id=12; m.inline.bot_username="ExampleBot"; m.inline._bot=AsyncMock()
        m.config["TGCLOUD_TOKEN"]="app123:test"; m.config["MINI_APP_LINK"]="https://t.me/ExampleBot/test"
        m._telegram_url_status=AsyncMock(side_effect=TimeoutError())
        m._publish=AsyncMock()
        await m._onboard()
        m.inline.bot.send_message.assert_not_called(); m._publish.assert_not_called()
    run(scenario)


@pytest.mark.parametrize("configured", [True,False])
def test_explicit_year_panel_verifies_manual_link_and_only_then_deploys(configured):
    async def scenario(m):
        m.inline=SimpleNamespace(bot_id=12,bot_username="ExampleBot",bot=AsyncMock())
        m.config["TGCLOUD_TOKEN"]="app123:test"
        m.config["MINI_APP_LINK"]="https://t.me/ExampleBot/custom" if configured else ""
        m._telegram_url_status=AsyncMock(return_value="verified")
        m._healthy=AsyncMock(side_effect=[False, True])
        m._publish=AsyncMock(return_value=True)
        m._edit=AsyncMock()
        m._client.conversation=Mock(side_effect=AssertionError("BotFather"))
        await m._cloud(stats._Panel(1,77),"year")
        urls=[b["url"] for row in m._edit.await_args.kwargs["reply_markup"] for b in row if "url" in b]
        assert urls==(["https://t.me/ExampleBot/custom?startapp=statistics&mode=fullscreen"] if configured else [stats.SETUP_GUIDE])
        assert m._publish.await_count==int(configured)
        assert not m.inline.bot.send_message.await_count
        m._client.conversation.assert_not_called()
    run(scenario)


def test_bundled_fullscreen_modern_legacy_denied_and_outside_telegram():
    node=shutil.which("node")
    if not node: pytest.skip("Node not installed")
    files={k:(PATH.parent/"Storage/Statistics/WEB"/k).read_bytes() for k in stats.WEB_FILES}
    assert FULLSCREEN_JS in stats.Statistics._bundle(files)
    js="""const vm=require('node:vm'); const source=SOURCE;
    function run(mode){let full=0,expanded=0,fail=null;
      let app={isFullscreen:mode==='already',isVersionAtLeast:()=>mode!=='legacy',
        onEvent:(n,f)=>{if(n==='fullscreenFailed')fail=f},offEvent:()=>{},
        requestFullscreen:()=>{full++;if(mode==='throw') throw Error()},
        expand:()=>expanded++};
      vm.runInNewContext(source,{app:mode==='outside'?null:app});
      if(mode==='denied') fail();
      return [full,expanded].join(',');
    }
    const cases={modern:'1,0',legacy:'0,1',denied:'1,1',throw:'1,1',outside:'0,0',already:'0,0'};
    for(const [k,v] of Object.entries(cases))if(run(k)!==v)throw Error(k);
    """.replace('SOURCE',json.dumps(FULLSCREEN_JS))
    subprocess.run([node,"-e",js],check=True)


@pytest.mark.parametrize("configured_token", [True, False])
def test_real_rich_onboarding_request_has_public_urls_and_owner_peer(configured_token):
    from feroku.inline.core import InlineManager
    from feroku.inline.tl import TelethonBot
    from telethon.extensions import BinaryReader
    async def scenario(m):
        m.inline=InlineManager(m._client,m._db,m.allmodules)
        client=AsyncMock()
        client.get_input_entity.return_value=tl.InputPeerUser(m._owner,123)
        client.build_reply_markup=Mock(return_value=None)
        client._get_response_message=Mock(return_value=SimpleNamespace(id=777))
        m.inline._bot=TelethonBot(client)
        if configured_token:
            m.config["TGCLOUD_TOKEN"] = "app1234:SYNTHETIC_Only"
        await m._onboard()
        await m._onboard()
        client.assert_awaited_once()
        raw=client.await_args.args[0]
        with BinaryReader(bytes(raw)) as reader: req=reader.tgread_object()
        assert req.peer.user_id==m._owner and isinstance(req.rich_message,tl.InputRichMessage)
        root = "https://app1234.tgcloud.ai/"
        assert req.reply_markup is None and req.no_webpage
        client.build_reply_markup.assert_called_once_with(None)
        [row] = [b for b in req.rich_message.blocks if isinstance(b, tl.PageBlockButtonRow)]
        assert row.align_center and row is req.rich_message.blocks[-1]
        assert all(isinstance(b,tl.PageButton) and isinstance(b.type,tl.InlineButtonTypeUrl) and b.style is None for b in row.buttons)
        assert [b.text.text for b in row.buttons] == ((["Web App URL"] if configured_token else []) + [m.strings["setup_cover"], m.strings["guide"]])
        urls = [b.type.url for b in row.buttons]
        assert urls == (([root] if configured_token else []) + [stats.SETUP_COVER, stats.SETUP_GUIDE])
        details = req.rich_message.blocks[-2].text.text
        assert details == (f"Web App URL: {root}" if configured_token else m.strings["setup_no_root"])
        assert req.rich_message.noautolink and b"SYNTHETIC_Only" not in bytes(raw)
        assert "Execute Forge" in req.rich_message.blocks[0].text.text
        assert ":test" not in repr(req.to_dict())
    run(scenario)


@pytest.mark.parametrize("old_transport", [True,False])
def test_setup_legacy_fallback_text_links_no_keyboard(old_transport,monkeypatch):
    async def scenario(m):
        m.config["TGCLOUD_TOKEN"] = "app1234:SYNTHETIC_Only"
        bot=SimpleNamespace(send_message=AsyncMock(),send_rich_message=None if old_transport else AsyncMock())
        if not old_transport:
            monkeypatch.setattr(tl,"PageBlockButtonRow",None)
        m.inline=SimpleNamespace(bot=bot)
        await m._onboard(); await m._onboard()
        bot.send_message.assert_awaited_once()
        (peer,text),kw=bot.send_message.await_args
        assert peer == m._owner
        assert all(text.count(url)==1 for url in [m._root_url(),stats.SETUP_COVER,stats.SETUP_GUIDE])
        assert kw=={"disable_web_page_preview":True} and "SYNTHETIC_Only" not in text
        if not old_transport:
            bot.send_rich_message.assert_not_awaited()
    run(scenario)


def test_setup_rich_timeout_no_plain_retry():
    async def scenario(m):
        bot=SimpleNamespace(send_message=AsyncMock(),send_rich_message=AsyncMock(side_effect=TimeoutError()))
        m.inline=SimpleNamespace(bot=bot)
        await m._onboard(); await m._onboard()
        bot.send_rich_message.assert_awaited_once();bot.send_message.assert_not_awaited()
    run(scenario)


def test_deterministic_cyrillic_banner_extremes_and_missing_font(monkeypatch):
    async def scenario(m):
        m.strings=m.strings_ru
        report=m._report("week")
        report["totals"]["messages"]=999_999_999
        report["totals"]["incoming"]=1_000_000_001
        report["series"]=[0]*7
        first=m._draw("overview",report).getvalue()
        assert first==m._draw("overview",report).getvalue()
        with Image.open(stats.io.BytesIO(first)) as im:
            assert im.mode=="RGB" and im.size==(1200,820)
        original=stats.ImageFont.truetype
        def no_system_file(font,*a,**kw):
            if isinstance(font,str):raise OSError("no fonts installed")
            return original(font,*a,**kw)
        m._banner_font.cache_clear()
        monkeypatch.setattr(stats.ImageFont,"truetype",no_system_file)
        try:
            assert m._draw("heat",report).read(8)==b"\x89PNG\r\n\x1a\n"
        finally:
            m._banner_font.cache_clear()
    run(scenario)


def test_legacy_router_is_ours_but_unknown_is_not():
    import hashlib
    old=ROOT_ROUTER.replace('<title>Execute Forge</title><h1>Userbot</h1>', '<title>Feroku</title><h1>Feroku</h1>')
    assert hashlib.sha256(old.encode()).hexdigest() in stats.ROOT_HASHES
    assert hashlib.sha256((old+' ').encode()).hexdigest() not in stats.ROOT_HASHES


def test_rebranded_bundle_keeps_endpoints_and_local_postcard():
    files={k:(PATH.parent/"Storage/Statistics/WEB"/k).read_bytes() for k in stats.WEB_FILES}
    html=stats.Statistics._bundle(files)
    assert 'Feroku · Telegram' not in html and '>Feroku<' not in html
    assert 'Год с Feroku' not in html and 'Your year with Feroku' not in html
    assert "app.Serverless.call('Feroku_Statistics'" in html and POSTCARD_JS in html
    assert FULLSCREEN_JS in html
    node=shutil.which("node")
    if not node: pytest.skip("Node not installed")
    js="""
    const vm=require('node:vm'); const src=SOURCE;
    async function run(months) {
      let rects=[], labels=[], encodes=0, callbacks=0;
      const image={src:'',getAttribute:(k)=>image[k]},link={},small={},button={},share={};
      const modal={querySelector:n=>({img:image,a:link,small,button})[n],showModal(){this.open=true}};
      const ctx={measureText:t=>({width:String(t).length*25}),fillText:(t)=>labels.push(String(t)),fillRect:(...a)=>rects.push(a)};
      const canvas={getContext:()=>ctx,toDataURL:()=>{encodes++;return 'data:image/png;base64,fixture'}};
      const c={q:n=>n==='#postcard'?modal:share,document:{fonts:{ready:Promise.resolve()},createElement:n=>canvas},
        tr:(_,en)=>en,fmt:n=>String(n),d:{year:2026,active:3,months},v:{messages:3456,active:5}};
      vm.runInNewContext(src+';postcard(d,v)',c);await share.onclick();await share.onclick();
      if(canvas.width!==1080||canvas.height!==1350||encodes!==1||!modal.open||!image.alt||!labels.includes('3456')||
          link.download!=='Execute-Forge-2026.png'||!rects.every(r=>r.every(Number.isFinite)))throw Error('postcard');
      const bars=rects.filter(r=>r[2]===52).length;
      if(bars!==months.filter(x=>x>0).length)throw Error('fabricated graph');
    } Promise.all([run([0,5,0,10]),run([])]).catch(e=>{console.error(e);process.exit(1)});
    """.replace('SOURCE',json.dumps(POSTCARD_JS))
    subprocess.run([node,"-e",js],check=True)


def test_first_open_after_mono_upgrade_refreshes_once_even_for_fresh_same_day_snapshot():
    async def scenario(m):
        m.inline = SimpleNamespace(bot_id=12, bot_username='ExampleBot', bot=AsyncMock())
        m.config['TGCLOUD_TOKEN'] = 'app123:synthetic'
        m.config['MINI_APP_LINK'] = 'https://t.me/ExampleBot/custom'
        m._telegram_url_status = AsyncMock(return_value='verified')
        m._healthy = AsyncMock(return_value=True)
        m._edit = AsyncMock()
        m._data['recap_sync'] = [*m._sync_key(NOW)[:-1], 'studio-v1']
        async def publish(period, check_only=False):
            assert period == 'year' and not check_only
            m._data['recap_sync'] = m._sync_key(NOW)
            return True
        m._publish = AsyncMock(side_effect=publish)
        await m._cloud(stats._Panel(1, 77), 'year')
        await m._cloud(stats._Panel(1, 77), 'year')
        m._publish.assert_awaited_once_with('year', check_only=False)
        assert m._edit.await_count == 2
        assert m._edit.await_args.kwargs['reply_markup'][0][0]['url'].endswith('?startapp=statistics&mode=fullscreen')
    run(scenario)


def test_local_setup_kit_cover_and_direct_links():
    folder = PATH.parent / 'Storage' / 'Statistics'
    assert stats.SETUP_GUIDE.endswith('/Storage/Statistics/SETUP.md')
    for name in ('SETUP_EN.md', 'SETUP_RU.md'):
        guide = (folder / name).read_text('utf-8')
        assert stats.SETUP_COVER in guide and '/empty' in guide and '/newapp' in guide
        assert 'TGCLOUD_TOKEN' in guide and 'MINI_APP_LINK' in guide and 'https://app<APP_ID>.tgcloud.ai/' in guide
    with Image.open(folder / 'WebApp.jpg') as cover:
        assert cover.format == 'JPEG' and cover.size == (640, 360)


def test_localized_large_and_empty_banner_pixels_are_truly_neutral():
    import io
    from PIL import ImageChops
    async def scenario(m):
        for loc in (stats.Statistics.strings, stats.Statistics.strings_ru):
            m.strings = loc
            for kind in ('overview', 'chart', 'heat', 'media'):
                r = m._report('year')
                if kind != 'chart': r['totals']['messages'] = 999999999
                with Image.open(io.BytesIO(m._draw(kind, r).read())) as im:
                    assert im.size == (1200, 820) and im.mode == 'RGB'
                    a,b,c = im.split()
                    assert ImageChops.difference(a,b).getbbox() is None and ImageChops.difference(a,c).getbbox() is None
                    assert len(a.getcolors(256)) > 8
    run(scenario)


def test_previous_router_exact_bytes_accepted_but_appended_content_not_accepted(monkeypatch):
    async def scenario(m):
        import hashlib
        previous = ROOT_ROUTER.replace('Forge</title>', 'Forge' + 't</title>').encode()
        assert hashlib.sha256(previous).hexdigest() in stats.ROOT_HASHES
        for raw, expected in [(previous, True), (previous+b'junk'*2, False)]:
            response=Mock(status=200)
            response.content.readexactly=AsyncMock(side_effect=[asyncio.IncompleteReadError(stats.HEALTH.encode(), 512), asyncio.IncompleteReadError(raw,4097)])
            _http_session(monkeypatch,response)
            assert await m._healthy() is expected
            assert response.content.readexactly.await_args.args[0]>len(previous)
    run(scenario)


def test_release_brand_matches_in_native_banner_and_web_bundle():
    files={k:(PATH.parent/'Storage/Statistics/WEB'/k).read_bytes() for k in stats.WEB_FILES}
    html=stats.Statistics._bundle(files)
    assert 'Execute Forge · Userbot' in html and 'EXECUTE FORGE' in html
    assert 'Execute-Forge-' in html and 'Execute Forge' in ROOT_ROUTER
    assert ('Execute Forge'+'t').casefold() not in html.casefold()
    for name in ('SETUP_EN.md', 'SETUP_RU.md'):
        assert 'Execute Forge' in (PATH.parent/'Storage/Statistics'/name).read_text('utf-8')


def test_guide_url_opens_two_link_picker_and_both_guides_resolve_locally():
    import re
    from urllib.parse import urljoin
    from pathlib import PurePosixPath
    folder = PATH.parent / 'Storage' / 'Statistics'
    entry = folder / 'SETUP.md'
    lines = [line.strip() for line in entry.read_text(encoding='utf-8').splitlines() if line.strip()]
    assert lines == ['[English instruction](./SETUP_EN.md)', '[Русская инструкция](./SETUP_RU.md)']
    for name in ('SETUP_EN.md', 'SETUP_RU.md'):
        assert urljoin(stats.SETUP_GUIDE, './'+name).endswith('/Storage/Statistics/'+name)
        text = (folder/name).read_text(encoding='utf-8')
        assert '/myapps' in text and 'BotFather' in text and '640' in text and '360' in text
        assert 'https://app8288899778.tgcloud.ai/' in text and 'https://t.me/Imnot_Firefly_v3_bot/Modules' in text
        links=re.findall(r'\[[^\]]+\]\(([^)]+)\)', text)
        assert './WebApp.jpg' in links
        for link in links:
            if link.startswith('./'):
                assert not PurePosixPath(link).is_absolute() and '..' not in PurePosixPath(link).parts
                assert (folder / link).is_file()
            else:
                assert link.startswith('https://')

def test_resume_guard_preserves_owner_view_and_drops_stale_response_without_extra_calls():
    node = shutil.which("node")
    if not node:
        pytest.skip("Node is required for the local Mini App contract")
    html = stats.Statistics._bundle({k: (PATH.parent / "Storage/Statistics/WEB" / k).read_bytes() for k in stats.WEB_FILES})
    start = html.index("function load(){")
    load = html[start:html.index("document.documentElement.lang=locale", start)]
    assert RECAP_RESUME_JS in html
    harness = r"""
const assert=require('node:assert/strict'), vm=require('node:vm');
const source=JSON.parse(require('node:fs').readFileSync(0,'utf8'));
function smoke(mode){
 let rpc=0,renders=0,restores=0,finish,notice='';
 const callbacks=()=>({ls:{},addEventListener(n,f){(this.ls[n]??=[]).push(f)},fire(n){(this.ls[n]||[]).forEach(f=>f({}))}});
 const window=callbacks(),doc=callbacks(), set=new Set();doc.body={};
 doc.documentElement={setAttribute:n=>set.add(n),removeAttribute:n=>set.delete(n)};
 const focus={isConnected:true,focus(){doc.activeElement=focus;restores++}};doc.activeElement=focus;
 const box={textContent:'',replaceChildren(){}}, payload={year:2026,offset:3};
 const app=mode==='missing'?null:{initDataUnsafe:{user:{id:17}},Serverless:{call(name,input,done){
   assert.equal(name,'Feroku_Statistics');assert.deepEqual(Object.keys(input),[]);rpc++;finish=done;
   if(mode==='owner')done(null,payload);
 }}};window.Telegram=app?{WebApp:app}:undefined;
 class FixedDate extends Date{static now(){return Date.UTC(2026,11,20)}}
 vm.runInNewContext(source+'\nload();',{window,document:doc,app,Date:FixedDate,
     q:()=>box,tr:(_ru,en)=>en,add:(_box,_tag,_cls,text)=>{notice=text},
     render:()=>{renders++},reviewSnapshot:value=>value,setTimeout:()=>1,clearTimeout(){}});
 if(mode==='missing'){assert.equal(rpc,0);assert.equal(renders,0);assert.match(notice,/owner/i);return}
 if(mode==='pending'){app.initDataUnsafe.user.id=29;finish(null,payload);assert.equal(renders,0);assert.match(notice,/owner/i);return}
 assert.equal(renders,1);doc.hidden=true;doc.fire('visibilitychange');assert.ok(set.has('data-recap-parked'));
 doc.activeElement=doc.body;doc.hidden=false;doc.fire('visibilitychange');window.fire('focus');
 assert.equal(set.size,0);assert.equal(doc.activeElement,focus);assert.equal(restores,1);assert.equal(rpc,1);
}
smoke('missing');smoke('owner');smoke('pending');
"""
    subprocess.run([node, "-e", harness], input=json.dumps(RECAP_RESUME_JS + "\n" + load),
                   text=True, capture_output=True, check=True)


@pytest.mark.parametrize("restore", [False, True])
def test_fresh_recap_checks_endpoint_only_when_auto_restore_enabled(restore):
    async def scenario(m):
        m.inline = SimpleNamespace(bot_id=12, bot_username="ExampleBot")
        m.config["TGCLOUD_TOKEN"] = "app123:test"
        m.config["MINI_APP_LINK"] = "https://t.me/ExampleBot/stats"
        m.config["AUTO_RESTORE"] = restore
        m._telegram_url_status = AsyncMock(return_value="verified")
        m._healthy = AsyncMock(return_value=True)
        m._publish = AsyncMock(return_value=False)
        m._data["recap_sync"] = m._sync_key(NOW)
        m._hosting_status = "ready"
        assert await m._check_url() == "verified"
        button = m._markup("more", "year")[-1][0]
        if restore:
            assert button["callback"] == m._cloud
        else:
            assert button["url"] == m._launch_link()
        status, link = await m._prepare_recap(NOW)
        assert status == "verified" and link == m._launch_link()
        if restore:
            m._publish.assert_awaited_once_with("year", check_only=True)
        else:
            m._publish.assert_not_called()

    run(scenario)
