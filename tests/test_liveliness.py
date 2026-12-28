from __future__ import annotations

import ast
import asyncio
import json
import logging
import os
import re
import textwrap
from pathlib import Path
from types import SimpleNamespace
from typing import Dict, List, Tuple
from unittest.mock import AsyncMock

ROOT = Path(__file__).resolve().parents[1]
VPN = ROOT / "XRay.py"
WEB = ROOT / "WebDeployer.py"


def _tree(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"))


def _source(path: Path, *names: str) -> list[str]:
    text = path.read_text(encoding="utf-8")
    lines = text.split("\n")
    found: list[str] = []
    for node in _tree(path).body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name in names:
            found.append(textwrap.dedent("\n".join(lines[node.lineno - 1 : node.end_lineno])))
        if isinstance(node, ast.ClassDef):
            for item in node.body:
                if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef) and item.name in names:
                    found.append(textwrap.dedent("\n".join(lines[item.lineno - 1 : item.end_lineno])))
    assert len(found) == len(names), (path.name, len(found), sorted(names))
    return found


def _namespace(path: Path, *names: str, **extra: object) -> dict[str, object]:
    namespace: dict[str, object] = {
        "os": os,
        "re": re,
        "json": json,
        "asyncio": asyncio,
        "time": __import__("time"),
        "logger": logging.getLogger(__name__),
        "HEAL_COOLDOWN": 300,
        "SITE_HEAL_COOLDOWN": 600,
        "_escape": lambda value: value,
        "Tuple": Tuple,
        "Dict": Dict,
        "List": List,
    }
    namespace.update(extra)
    exec("\n\n".join(_source(path, *names)), namespace)
    return namespace


def test_command_decorator_stays_on_the_command() -> None:
    for path, expected in ((VPN, {"xr"}), (WEB, {"wd"})):
        decorated = set()
        for node in _tree(path).body:
            if not isinstance(node, ast.ClassDef):
                continue
            for item in node.body:
                if not isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef):
                    continue
                for decorator in item.decorator_list:
                    target = getattr(decorator, "func", decorator)
                    name = getattr(target, "attr", getattr(target, "id", ""))
                    if name == "command":
                        decorated.add(item.name)
        assert decorated == expected, (path.name, decorated)
        assert "_guard_message" not in decorated, path.name
        assert "_guard_deny" not in decorated, path.name


def test_site_reader_returns_a_full_https_url(tmp_path) -> None:
    log = tmp_path / "cf.log"
    log.write_text(
        "2026-10-29 INF Thank you for trying Cloudflare Tunnel\n"
        "2026-10-29 INF |  https://first-one.trycloudflare.com  |\n"
        "2026-10-29 INF |  https://second-one.trycloudflare.com |\n",
        encoding="utf-8",
    )

    def tail(path: str, limit: int = 600) -> str:
        return Path(path).read_text(encoding="utf-8")[-limit:]

    owner = type("Owner", (), {})()
    owner._tail_log = tail
    reader = _namespace(WEB, "_read_site_host")["_read_site_host"].__get__(owner, type(owner))
    assert reader(str(log)) == "https://second-one.trycloudflare.com"
    assert reader("") == ""


def test_site_url_change_updates_storage_and_notifies() -> None:
    owner = type("Owner", (), {})()
    owner._sites = {"abc123": {"name": "index.html", "url": "https://old.trycloudflare.com", "cf_log": "/x"}}
    owner.strings = {"url_moved": "moved {name} {previous} {url}"}
    owner._notes = []

    def get_sites() -> dict:
        return owner._sites

    def set_sites(sites: dict) -> None:
        owner._sites = sites

    async def notify(text: str) -> None:
        owner._notes.append(text)

    namespace = _namespace(
        WEB,
        "_read_site_host",
        "_refresh_site_url",
        _escape=lambda value: value,
    )
    owner._tail_log = lambda path, limit=600: "  https://new.trycloudflare.com  "
    for name in ("_read_site_host", "_refresh_site_url"):
        setattr(owner, name, namespace[name].__get__(owner, type(owner)))
    owner._get_sites = get_sites
    owner._set_sites = set_sites
    owner._notify = notify

    assert asyncio.run(owner._refresh_site_url("abc123")) == "https://new.trycloudflare.com"
    assert owner._sites["abc123"]["url"] == "https://new.trycloudflare.com"
    assert owner._notes and "new.trycloudflare.com" in owner._notes[0]
    assert asyncio.run(owner._refresh_site_url("missing")) == ""


def test_dead_site_is_restarted_before_it_is_deleted() -> None:
    text = WEB.read_text(encoding="utf-8")
    body = text[text.index("async def _reattach_sites") :]
    body = body[: body.index("def _cf_installed")]
    assert body.index("_restart_site(site_id)") < body.index("_stop_unit(cf_unit)")
    assert "_refresh_site_url(site_id)" in body


def test_site_refresh_shows_progress_then_updates_link():
    names = ("_cb_site_detail", "_cb_refresh_site", "_render_site_detail")
    scope = _namespace(WEB, *names, InlineCall=object)
    site = {"url": "https://old.example"}
    call = AsyncMock()

    async def refresh(site_id):
        assert site_id == "demo"
        call.edit.assert_awaited_once_with("loading", reply_markup=[])
        site["url"] = "https://new.example"
        return site["url"]

    owner = SimpleNamespace(
        _edit_rich=lambda call, *args, **kwargs: call.edit(*args, **kwargs),
        strings=dict(
            refreshing_sites="loading",
            site_detail="{url}",
            btn_open_site="open",
            btn_refresh="refresh",
            btn_stop="stop",
            btn_back="back",
        ),
        _get_sites=lambda: {"demo": site},
        _refresh_site_url=refresh,
        _cb_stop_site=AsyncMock(),
        _cb_sites_menu=AsyncMock(),
    )
    for name in names:
        setattr(owner, name, scope[name].__get__(owner))
    callback, args = owner._cb_site_detail, ("demo",)
    for _ in range(2):
        site["url"] = "https://old.example"
        call.reset_mock()
        asyncio.run(callback(call, *args))
        assert call.edit.await_count == 2
        assert call.edit.await_args.args == ("https://new.example",)
        buttons = call.edit.await_args.kwargs["reply_markup"]
        assert buttons[0][0]["url"] == "https://new.example"
        refresh_button = buttons[1][0]
        callback, args = refresh_button["callback"], refresh_button["args"]
        assert callback == owner._cb_refresh_site


def test_site_outage_notifications_respect_cooldown() -> None:
    owner = type("Owner", (), {})()
    owner._sites = {"abc123": {"name": "index.html", "http_unit": "a.service", "cf_unit": "b.service"}}
    owner._site_heal_attempts = {}
    owner._site_down_notified = set()
    owner.strings = {"site_down": "down {name}"}
    owner.notes = []
    owner.restarts = 0

    async def inactive(unit: str) -> bool:
        return False

    async def failing_restart(site_id: str) -> bool:
        owner.restarts += 1
        return False

    async def notify(text: str) -> None:
        owner.notes.append(text)

    namespace = _namespace(WEB, "_heal_sites")
    owner._heal_sites = namespace["_heal_sites"].__get__(owner, type(owner))
    owner._get_sites = lambda: owner._sites
    owner._unit_active = inactive
    owner._restart_site = failing_restart
    owner._notify = notify

    asyncio.run(owner._heal_sites())
    assert owner.restarts == 1 and owner.notes == ["down index.html"]
    for _ in range(4):
        asyncio.run(owner._heal_sites())
    assert owner.restarts == 1, owner.restarts
    assert owner.notes == ["down index.html"], owner.notes

    owner._site_heal_attempts = {"abc123": 0.0}
    asyncio.run(owner._heal_sites())
    assert owner.restarts == 2
    assert owner.notes == ["down index.html"], "a second window must not repeat the notice"


def test_web_source_retry(tmp_path):
    target = tmp_path / "source.js"
    attempts = iter([b"abc", b"abcdef"])

    async def download(file):
        assert not target.exists()
        Path(file).write_bytes(next(attempts))

    ns = _namespace(WEB, "_download_source", asyncio=SimpleNamespace(sleep=AsyncMock(), TimeoutError=TimeoutError))
    asyncio.run(ns["_download_source"](None, SimpleNamespace(download_media=download), target, 6))
    assert target.read_bytes() == b"abcdef"
    ns["asyncio"].sleep.assert_awaited_once()


def test_web_tunnel_prefers_latest_site(tmp_path):
    log = tmp_path / "cf.log"
    log.write_text("https://old.trycloudflare.com\nhttps://new.trycloudflare.com\nhttps://api.trycloudflare.com/tunnel")
    ns = _namespace(WEB, "_tail_log", "_read_site_host", "_wait_for_tunnel_url")
    owner = SimpleNamespace(_tail_log=ns["_tail_log"])
    owner._read_site_host = ns["_read_site_host"].__get__(owner)
    assert asyncio.run(ns["_wait_for_tunnel_url"](owner, str(log))) == "https://new.trycloudflare.com"


def test_web_app_js_fallback_and_panel(tmp_path):
    import sys
    from unittest.mock import Mock

    ns = _namespace(WEB, "_deploy_file", "_download_source", sys=sys, utils=SimpleNamespace(rand=lambda n: "a" * n))
    owner = SimpleNamespace(_root=str(tmp_path), _cf_bin="cloudflared", _unique_site_name=str,
                            _next_port=lambda: 12345, _vendor_assets=AsyncMock(return_value=set()),
                            strings={k: k for k in ("deploying", "btn_open_site", "btn_stop", "btn_sites", "btn_close")},
                            _unit_name=lambda uid, kind: kind, _write_unit=Mock(), _start_unit=AsyncMock(return_value=(True, "")),
                            _wait_for_port=AsyncMock(return_value=True), _wait_for_tunnel_url=AsyncMock(return_value="https://test.trycloudflare.com"),
                            _add_site=Mock(), _notify=AsyncMock(), _form_rich=AsyncMock(return_value=False),
                            _cb_close=Mock(), _cb_stop_site=Mock(), _cb_sites_menu=Mock())
    owner.strings["deployed"] = "{name} {url}"
    owner._download_source = ns["_download_source"].__get__(owner)

    async def bundle(path, folder, *args):
        (Path(folder) / "app.js").unlink(missing_ok=True)
        return False

    async def download(file):
        Path(file).write_text("app")

    owner._bundle_js = bundle
    owner._build_html_from_js = lambda path, *args: Path(path).read_text()
    reply = SimpleNamespace(media=SimpleNamespace(document=SimpleNamespace(size=3)), download_media=download)
    status = AsyncMock()
    asyncio.run(ns["_deploy_file"](owner, reply, "app.js", "js", None, status))
    assert (tmp_path / "site_aaaaaaaa/index.html").read_text() == "app"
    owner._add_site.assert_called_once()
    assert owner._form_rich.await_args.kwargs["message"] is status
    assert "https://test.trycloudflare.com" in status.edit.await_args.args[0]
    status.delete.assert_not_awaited()
