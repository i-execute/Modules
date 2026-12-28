import ipaddress
import ast
import asyncio
import json
import logging
import os
import re
import time
import typing
import urllib.parse
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest


@lru_cache(maxsize=1)
def _module_code():
    path = Path(__file__).resolve().parents[1] / "XRay.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    tree.body = [
        node
        for node in tree.body
        if not isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    return compile(tree,str(path),'exec')

def _scope():
    loader = SimpleNamespace(
        Module=object,
        tds=lambda cls: cls,
        command=lambda **_: lambda func: func,
        ModuleConfig=lambda *values: {},
        ConfigValue=lambda option, default, doc, validator, **kwargs: SimpleNamespace(
            option=option, default=default, doc=doc, validator=validator
        ),
        validators=SimpleNamespace(Integer=lambda **bounds: bounds, String=lambda: None),
    )
    scope = {
        "loader": loader,
        "urllib": urllib,
        "ipaddress": ipaddress,
        "datetime": datetime,
        "timezone": timezone,
        "logging": logging,
        "os": os,
        "json": json,
        "time": time,
        "re": re,
        "asyncio": asyncio,
        "Dict": typing.Dict,
        "List": typing.List,
        "Tuple": typing.Tuple,
        "Optional": typing.Optional,
        "InlineCall": SimpleNamespace,
        "Message": SimpleNamespace,
        "utils": SimpleNamespace(escape_html=lambda text: text, answer=AsyncMock()),
        "subprocess": __import__("subprocess"),
    }
    exec(_module_code(), scope)
    return scope


def _module():
    scope = _scope()
    module = scope["XRay"]()
    module._edit_rich = lambda call, *args, **kwargs: call.edit(*args, **kwargs)
    module._root = "/tmp/xray-test"
    module._external_ip = "203.0.113.10"
    module._save_users = lambda: None
    module._users = {}
    return module, scope


def _user(**overrides):
    base = {
        "name": "alice",
        "transport": "tcp",
        "port": 443,
        "uuid": "11111111-2222-3333-4444-555555555555",
        "short_id": "abcd1234",
        "private_key": "priv",
        "public_key": "pub",
    }
    base.update(overrides)
    return base


def test_defaults_keep_config_backward_compatible():
    module, _ = _module()
    config = module._build_config(_user())
    inbound = config["inbounds"][0]
    assert "policy" not in config
    assert "sockopt" not in json.dumps(config)
    assert inbound["streamSettings"]["network"] == "tcp"
    assert inbound["settings"]["clients"][0]["flow"] == "xtls-rprx-vision"
    assert config["outbounds"][0] == {"protocol": "freedom", "tag": "direct"}


def test_policy_levels_applied_when_values_differ():
    module, _ = _module()
    config = module._build_config(
        _user(perf={"handshake": 10, "buffer_size": 1024, "conn_idle": 60})
    )
    level = config["policy"]["levels"]["0"]
    assert level == {"handshake": 10, "bufferSize": 1024, "connIdle": 60}


def test_sockopt_written_into_stream_settings():
    module, _ = _module()
    config = module._build_config(
        _user(perf={"tcp_congestion": "bbr", "tcp_fastopen": True,
                    "tcp_keepalive_interval": 30})
    )
    sockopt = config["inbounds"][0]["streamSettings"]["sockopt"]
    assert sockopt == {
        "tcpCongestion": "bbr",
        "tcpFastOpen": True,
        "tcpKeepAliveInterval": 30,
    }


def test_domain_strategy_goes_to_freedom_outbound():
    module, _ = _module()
    config = module._build_config(_user(perf={"domain_strategy": "UseIPv4"}))
    assert config["outbounds"][0]["settings"] == {"domainStrategy": "UseIPv4"}


def test_socks5_gets_sockopt_and_policy_without_vless_parts():
    module, _ = _module()
    user = _user(
        transport="socks5",
        socks_user="u",
        socks_pass="p",
        perf={"tcp_fastopen": True, "handshake": 8, "domain_strategy": "UseIP"},
    )
    config = module._build_config(user)
    inbound = config["inbounds"][0]
    assert inbound["protocol"] == "socks"
    assert inbound["streamSettings"]["sockopt"] == {"tcpFastOpen": True}
    assert config["policy"]["levels"]["0"] == {"handshake": 8}
    assert config["outbounds"][0]["settings"] == {"domainStrategy": "UseIP"}
    assert inbound["settings"] == {"auth":"password","accounts":[{"user":"u","pass":"p"}],"udp": True}


def test_xhttp_mode_and_padding_wiring():
    module, _ = _module()
    config = module._build_config(_user(transport="xhttp", path="/xhttps"))
    settings = config["inbounds"][0]["streamSettings"]["xhttpSettings"]
    assert "mode" not in settings
    assert "xPaddingBytes" not in settings

    config = module._build_config(
        _user(transport="xhttp", path="/xhttps", padding="200-900",
              perf={"xhttp_mode": "stream-one"})
    )
    settings = config["inbounds"][0]["streamSettings"]["xhttpSettings"]
    assert settings["xPaddingBytes"] == "200-900"
    assert settings["mode"] == "stream-one"


def test_xhttp_link_carries_mode_only_when_set():
    module, _ = _module()
    plain = module._build_vless_link(_user(transport="xhttp", path="/xhttps"))
    assert "mode=" not in plain
    tuned = module._build_vless_link(
        _user(transport="xhttp", path="/xhttps", perf={"xhttp_mode": "packet-up"})
    )
    assert "mode=packet-up" in tuned


def test_validation_ranges_and_bad_input():
    module, scope = _module()
    assert module._validate_perf_int("handshake", "10") == 10
    assert module._validate_perf_int("handshake", "0") is None
    assert module._validate_perf_int("handshake", "61") is None
    assert module._validate_perf_int("buffer_size", "-1") is None
    assert module._validate_perf_int("buffer_size", "0") == 0
    assert module._validate_perf_int("buffer_size", "8193") is None
    assert module._validate_perf_int("conn_idle", "abc") is None
    assert module._validate_perf_int("unknown", "5") is None


def test_store_perf_drops_defaults_and_cleans_up():
    module, _ = _module()
    user = _user()
    module._users["alice"] = user
    module._store_perf(user, "handshake", 10)
    assert user["perf"] == {"handshake": 10}
    module._store_perf(user, "handshake", 4)
    assert "perf" not in user
    config = module._build_config(user)
    assert "policy" not in config


def test_get_perf_merges_partial_dict_and_ignores_garbage():
    module, _ = _module()
    perf = module._get_perf(_user(perf={"handshake": 12, "junk": "x"}))
    assert perf["handshake"] == 12
    assert perf["conn_idle"] == 300
    assert "junk" not in perf


def test_unit_env_lines_gomaxprocs_and_sanitized_extra():
    module, _ = _module()
    module.config = {"XRAY_GOMAXPROCS": 2, "XRAY_UNIT_ENV": "GC_GOGC=50,bad-key=x,NOEQUALS,,_OK=1"}
    lines = module._unit_env_lines()
    assert "Environment=GOMAXPROCS=2\n" in lines
    assert "Environment=GC_GOGC=50\n" in lines
    assert "Environment=_OK=1\n" in lines
    assert "bad-key" not in lines
    assert "NOEQUALS" not in lines

    module.config = {"XRAY_GOMAXPROCS": 0, "XRAY_UNIT_ENV": ""}
    assert module._unit_env_lines() == ""


def test_write_unit_includes_environment(tmp_path):
    module, scope = _module()
    module.config = {"XRAY_GOMAXPROCS": 4, "XRAY_UNIT_ENV": ""}
    unit_dir = tmp_path / "units"
    module._systemd_user_dir_path = str(unit_dir)
    type(module)._systemd_user_dir = property(lambda self: self._systemd_user_dir_path)
    try:
        module._write_unit("xray-test.service", "desc", ["/bin/true"], str(tmp_path / "log"))
        content = (unit_dir / "xray-test.service").read_text(encoding="utf-8")
    finally:
        del type(module)._systemd_user_dir
    assert "Environment=GOMAXPROCS=4" in content
    assert "ExecStart=" in content
    assert "LimitNOFILE=65536" in content


def test_threads_default_omitted_backward_compat():
    module, _ = _module()
    user = {"name": "u1", "transport": "socks5", "port": 24410, "perf": {}}
    cfg = module._build_config(user)
    assert "policy" not in cfg and "sockopt" not in str(cfg["inbounds"][0].get("streamSettings") or {})


def test_unit_env_rejects_newline_injection():
    module, _ = _module()
    module.config = {"XRAY_GOMAXPROCS": 0, "XRAY_UNIT_ENV": "X=1\nExecStartPre=/bin/id,GOOD=ok"}
    lines = module._unit_env_lines()
    assert "ExecStartPre=/bin/id" not in lines
    assert "Environment=X=" not in lines
    assert "Environment=GOOD=ok\n" in lines


def test_unit_env_per_user_threads_overrides_global():
    module, _ = _module()
    module.config = {"XRAY_GOMAXPROCS": 8, "XRAY_UNIT_ENV": ""}
    user = {"perf": {"threads": 2}}
    assert "Environment=GOMAXPROCS=2\n" in module._unit_env_lines(user)
    assert "Environment=GOMAXPROCS=8\n" in module._unit_env_lines(None)
    assert module._unit_env_lines({"perf": {"threads": 0}}) == "Environment=GOMAXPROCS=8\n"


def test_threads_store_reset_and_validation():
    module, _ = _module()
    user = {"perf": {}}
    module._store_perf(user, "threads", 4)
    assert user["perf"]["threads"] == 4
    module._store_perf(user, "threads", 0)
    assert "perf" not in user
    assert module._validate_perf_int("threads", "513") is None
    assert module._validate_perf_int("threads", "16") == 16


def test_xhttp_extra_written_only_when_non_default():
    module, _ = _module()
    user = _user(transport="xhttp", perf={
        "sc_max_buffered_posts": 64,
        "sc_stream_up_server_secs": "10-40",
        "sc_max_each_post_bytes": "500000-1000000",
    })
    xhttp = module._build_config(user)["inbounds"][0]["streamSettings"]["xhttpSettings"]
    assert xhttp["extra"] == {
        "scMaxBufferedPosts": 64,
        "scStreamUpServerSecs": "10-40",
        "scMaxEachPostBytes": "500000-1000000",
    }
    clean = module._build_config(_user(transport="xhttp"))["inbounds"][0]["streamSettings"]["xhttpSettings"]
    assert "extra" not in clean
    assert "xPaddingBytes" not in clean


def test_validate_perf_range():
    module, _ = _module()
    assert module._validate_perf_range("sc_stream_up_server_secs", "20-80") == "20-80"
    assert module._validate_perf_range("sc_stream_up_server_secs", "15") == "15"
    assert module._validate_perf_range("sc_stream_up_server_secs", "abc") is None
    assert module._validate_perf_range("sc_stream_up_server_secs", "1-2-3") is None


def test_settings_rows_only_for_relevant_transport():
    module, _ = _module()
    for transport in ("socks5", "tcp", "xhttp"):
        module._users["alice"] = _user(transport=transport)
        call = AsyncMock()
        asyncio.run(module._cb_user_settings(call, "alice"))
        rows = call.edit.await_args.kwargs["reply_markup"]
        labels = {button["text"] for row in rows for button in row}
        assert (module.strings["btn_set_sni"] in labels) == (transport != "socks5")
        assert (module.strings["btn_set_path"] in labels) == (transport == "xhttp")
        asyncio.run(module._cb_perf_menu(call, "alice"))
        rows = call.edit.await_args.kwargs["reply_markup"]
        keys = {b["args"][-1] for row in rows for b in row if "input" in b}
        assert ("sc_max_buffered_posts" in keys) == (transport == "xhttp")
        assert "buffer_size" in keys


def test_perf_text_renders_without_stale_perf_keys():
    module, _ = _module()
    user = _user(name="fresh")
    text = module._perf_text("fresh", user)
    assert "auto" in text and "Handshake" in text
    legacy = _user(name="old", perf={"tcp_nodelay": True})
    text = module._perf_text("old", legacy)
    assert "auto" in text


def test_threads_preset_input_and_same_value():
    module, _ = _module()
    user = module._users["alice"] = _user()
    module._unit_active = AsyncMock(return_value=False)
    call = AsyncMock()
    asyncio.run(module._cb_perf_threads_menu(call, "alice"))
    rows = call.edit.await_args.kwargs["reply_markup"]
    preset = next(b for row in rows for b in row if b["text"] == "12")
    asyncio.run(preset["callback"](call, *preset["args"]))
    assert not user.get("restart_required") and user["perf"]["threads"] == 12
    user["restart_required"] = False
    asyncio.run(module._cb_perf_set_int(call, "12", "alice", "threads"))
    assert not user["restart_required"]
    asyncio.run(module._cb_perf_set_int(call, "4", "alice", "threads"))
    assert not user.get("restart_required") and user["perf"]["threads"] == 4
    assert module._unit_active.await_count == 2


def test_unit_env_precedence_and_display():
    module, _ = _module()
    module.config = {"XRAY_GOMAXPROCS": 8, "XRAY_UNIT_ENV": "GOMAXPROCS=2,LABEL=100% loaded"}
    user = _user(perf={"threads": 12})
    lines = module._unit_env_lines(user)
    assert lines.count("GOMAXPROCS=") == 1
    assert "GOMAXPROCS=12\n" in lines
    assert 'Environment="LABEL=100%% loaded"' in lines
    module._store_perf(user, "threads", 0)
    assert module._thread_label(user) == "8"
    module.config["XRAY_GOMAXPROCS"] = 0
    assert module._thread_label(user) == "2"


def test_invalid_stored_performance_settings():
    module, scope = _module()
    bad = {"threads": "bad", "tcp_fastopen": "false", "conn_idle": None,
           "tcp_congestion": "invalid", "sc_stream_up_server_secs": "80-20"}
    assert module._get_perf(_user(perf=bad)) == scope["PERF_DEFAULTS"]
    user = _user(perf="invalid")
    module._store_perf(user, "threads", 12)
    assert user["perf"] == {"threads": 12}


def test_state_refresh_rechecks_before_forgetting():
    module, _ = _module()
    module._users["alice"] = _user(transport="socks5", fw_enabled=True)
    module._processes.update(alice="alice.service", bob="bob.service")
    states = "Id=alice.service\nActiveState=failed\n\nActiveState=active\nId=bob.service"
    module._systemctl = AsyncMock(side_effect=[
        (False, states), (True, states), (True, "active"), (True, states), (True, "failed")
    ])
    module._stop_unit = AsyncMock()
    for _ in range(2):
        asyncio.run(module._refresh_unit_states())
        assert len(module._processes) == 2
    asyncio.run(module._refresh_unit_states())
    assert module._processes == {"bob": "bob.service"}
    module._stop_unit.assert_awaited_once_with("alice-gate.service")


def test_parallel_starts_do_not_overlap():
    module, scope = _module()
    scope["_guard_reason"] = lambda: ""
    active = set()

    async def start(name):
        assert name not in active
        active.add(name)
        await asyncio.sleep(0)
        active.remove(name)
        return True, ""

    async def run():
        module._start_user_impl = start
        await asyncio.gather(*(module._start_user("alice") for _ in range(12)))

    asyncio.run(run())


def test_daemon_log_written_without_telegram(tmp_path):
    module, _ = _module()
    module._root = str(tmp_path)
    asyncio.run(module._send_log("<b>test</b> &amp; text", name="alice"))
    assert "test & text" in (tmp_path / "users/alice/daemon.log").read_text()


def _active_module(transport):
    module, scope = _module()
    scope["_guard_reason"] = lambda: ""
    module._users["alice"] = _user(transport=transport, fw_ips=[], device_limit=0)
    module._processes["alice"] = "alice.service"
    module._stop_user_impl = AsyncMock(return_value=True)
    module._start_user_impl = AsyncMock(return_value=(True, ""))
    return module


def test_threads_menu_and_512_boundary():
    module = _active_module("socks5")
    call = AsyncMock()
    asyncio.run(module._cb_perf_threads_menu(call, "alice"))
    rows = call.edit.await_args.kwargs["reply_markup"]
    presets = {b["args"][1]: b for row in rows for b in row if b.get("callback") == module._cb_perf_threads_set}
    assert {0, 32, 64, 128, 256, 512} <= presets.keys()
    asyncio.run(presets[512]["callback"](call, *presets[512]["args"]))
    assert module._unit_env_lines(module._users["alice"]) == "Environment=GOMAXPROCS=512\n"
    assert module._validate_perf_int("threads", "513") is None
    module._start_user_impl.assert_awaited_once_with("alice")
    asyncio.run(module._cb_perf_set_int(call, "512", "alice", "threads"))
    module._start_user_impl.assert_awaited_once()
    asyncio.run(module._cb_perf_reset(call, "alice"))
    assert module._start_user_impl.await_count == 2
    assert "perf" not in module._users["alice"]


def test_settings_feedback_before_active_restart():
    for transport in ("socks5", "tcp", "xhttp"):
        module = _active_module(transport)
        call = AsyncMock()
        order = []

        async def edit(text, **kwargs):
            order.append(text)

        async def stop(*args):
            order.append("stop")
            return True

        call.edit.side_effect = edit
        module._stop_user_impl.side_effect = stop
        asyncio.run(module._cb_set_limit(call, "5", "alice"))
        assert order[:3] == [module.strings["applying"], module.strings["restarting"], "stop"]
        assert module._users["alice"]["device_limit"] == 5
        module._start_user_impl.assert_awaited_once_with("alice")


def test_transport_change_generates_missing_keys_and_avoids_rekey():
    module = _active_module("socks5")
    user = module._users["alice"]
    user.update(private_key="", public_key="")
    module._generate_x25519 = AsyncMock(return_value=("private", "public"))
    call = AsyncMock()
    asyncio.run(module._cb_set_transport(call, "alice", "tcp"))
    assert user["private_key"] == "private" and user["public_key"] == "public"
    asyncio.run(module._cb_set_transport(call, "alice", "xhttp"))
    module._generate_x25519.assert_awaited_once()
    assert module._start_user_impl.await_count == 2
    asyncio.run(module._cb_set_padding_min(call, "50", "alice"))
    assert user["padding"] == "50-1000"
    assert module._start_user_impl.await_count == 3
    asyncio.run(module._cb_set_padding_max(call, "40", "alice"))
    assert module._start_user_impl.await_count == 3


def test_restart_failure_rolls_back_and_reports_result():
    for success in (True, False):
        module = _active_module("socks5")
        user = module._users["alice"]
        user["fw_ips"] = ["127.0.0.1"]
        module._stop_unit = AsyncMock()
        module._start_user_impl.side_effect = [(False, "failed"), (success, "")]
        call = AsyncMock()
        asyncio.run(module._cb_fw_del(call, "alice", "127.0.0.1"))
        assert user["fw_ips"] == ["127.0.0.1"]
        assert module._start_user_impl.await_count == 2
        expected = "rolled_back" if success else "apply_error"
        assert call.edit.await_args.args[0] == module.strings[expected]
        assert call.edit.await_args.kwargs["reply_markup"]


def test_settings_concurrency_and_no_start_for_stopped_profile():
    module = _active_module("tcp")
    call = AsyncMock()

    async def scenario():
        async def stop(*args):
            await asyncio.sleep(0)
            return True

        module._stop_user_impl.side_effect = stop
        return await asyncio.gather(*(module._apply_settings(call, "alice", device_limit=3) for _ in range(10)))

    assert asyncio.run(scenario()).count(True) == 1
    module._start_user_impl.assert_awaited_once()
    module._processes.clear()
    module._unit_active = AsyncMock(return_value=False)
    assert asyncio.run(module._apply_settings(call, "alice", device_limit=4))
    assert module._users["alice"]["device_limit"] == 4
    module._start_user_impl.assert_awaited_once()


def test_global_settings_restart_only_affected_active_profiles():
    module = _active_module("xhttp")
    module._users["fixed"] = _user(name="fixed", perf={"threads": 12})
    module._processes["fixed"] = "fixed.service"
    module._users["offline"] = _user(name="offline")
    module._unit_active = AsyncMock(return_value=False)
    module._global_env = module._unit_environment()
    module.config["XRAY_GOMAXPROCS"] = 512
    asyncio.run(module._global_settings_changed())
    asyncio.run(module._global_settings_changed())
    module._start_user_impl.assert_awaited_once_with("alice")
    module.config["XRAY_UNIT_ENV"] = "GOGC=70"
    asyncio.run(module._global_settings_changed())
    assert module._start_user_impl.await_count == 3


@pytest.mark.parametrize("failure", ["monitor", "unit"])
def test_unload_preserves_resume_state_after_failure(failure):
    module, _ = _module()
    module._processes = {"alice":"unit"}
    module._users = {"alice":_user()}
    module._save_users = Mock()
    module._stop_user = AsyncMock(side_effect=FileNotFoundError() if failure == "unit" else None)
    async def scenario():
        async def monitor():
            if failure == "monitor":
                raise FileNotFoundError()
        task = asyncio.create_task(monitor())
        module._monitor_task = task
        await asyncio.sleep(0)
        await module.on_unload()
        assert task.done()
    asyncio.run(scenario())
    assert module._closing and module._monitor_task is None
    module._stop_user.assert_awaited_once_with("alice")
    assert module._users["alice"]["resume_on_module_load"] is True
    module._save_users.assert_called_once_with()


@pytest.mark.parametrize("transport", ["socks5", "tcp", "xhttp"])
@pytest.mark.parametrize("auth", [False, True])
def test_proxy_config(transport, auth, tmp_path):
    import base64
    import shutil
    import subprocess

    module, _ = _module()
    module._root = str(tmp_path)
    (tmp_path / "users/alice").mkdir(parents=True)
    user = _user(transport=transport, socks_user="in", socks_pass="test",
                 private_key=base64.urlsafe_b64encode(os.urandom(32)).decode().rstrip("="),
                 perf={"domain_strategy": "UseIPv4"})
    link = module._build_vless_link(user)
    user["proxy"] = {"address": "proxy.example.org", "port": 1080}
    if auth:
        user["proxy"].update(user="login", **{"pass": "password"})
    config = module._build_config(user)
    assert module._build_vless_link(user) == link
    outbound, = config["outbounds"]
    assert outbound["protocol"] == "socks"
    server, = outbound["settings"]["servers"]
    assert server["address"] == "proxy.example.org" and server["port"] == 1080
    if auth:
        assert server["users"] == [{"user": "login", "pass": "password"}]
    else:
        assert "users" not in server
    user["proxy"] = None
    assert module._build_config(user)["outbounds"][0]["protocol"] == "freedom"
    if shutil.which("xray"):
        path = tmp_path / "config.json"
        path.write_text(json.dumps(config))
        subprocess.run(["xray", "run", "-test", "-config", str(path)], check=True, timeout=10)


def test_proxy_validation():
    m, _ = _module()
    for host in ("", "256.0.0.1", "127.1", "a..b", "-proxy", "http://host", "host:42", "1:2:3", "[::1%lo]"):
        with pytest.raises(ValueError):
            m._proxy_host(host)
    for port in ("+1", "0", "65536", "1.5", "", "abc"):
        with pytest.raises(ValueError):
            m._proxy_port(port)
    assert m._proxy_host("[::1]") == "::1"
    assert m._proxy_host("Proxy.Example") == "proxy.example"


def test_proxy_wizard_and_isolation():
    async def run():
        m = _active_module("tcp")
        m._users["bob"] = _user(name="bob")
        m._processes["bob"] = "bob.service"
        m._probe_proxy = AsyncMock(return_value=True)
        call = AsyncMock()
        await m._cb_user_settings(call, "alice")

        def buttons():
            return [b for row in call.edit.await_args.kwargs["reply_markup"] for b in row]

        async def click(key):
            b = next(b for b in buttons() if b["text"] == key)
            await b["callback"](call, *b["args"])

        async def enter(value):
            b = buttons()[0]
            await b["handler"](call, value, *b["args"])

        await click(m.strings["network"])
        assert buttons()[0]["style"] == "success"
        await click(m.strings["proxy"])
        await enter("proxy.example.org")
        await enter("1080")
        await click("Skip")
        assert "user" not in m._users["alice"]["proxy"]
        assert buttons()[1]["style"] == "success"
        await click(m.strings["proxy"])
        for value in ("localhost", "1081", "login", "secret123"):
            await enter(value)
        assert "secret123" not in str(call.edit.await_args_list)
        assert m._users["alice"]["proxy"]["pass"] == "secret123"
        m._probe_proxy.return_value = False
        await m._cb_proxy_save(call, "alice", ("localhost", 1082))
        assert m._users["alice"]["proxy"]["port"] == 1081
        m._unit_active = AsyncMock(return_value=True)
        m._processes.clear()
        await m._reattach_processes()
        assert m._build_config(m._users["alice"])["outbounds"][0]["protocol"] == "socks"
        await click(m.strings["direct"])
        assert not m._users["alice"].get("proxy")
        assert m._users["bob"] == _user(name="bob")
        assert [c.args for c in m._start_user_impl.await_args_list] == [("alice",)] * 3

    asyncio.run(run())


def test_proxy_handshake():
    async def run():
        m, _ = _module()

        async def socks(reader, writer):
            try:
                method = (await reader.readexactly(3))[2]
                writer.write(bytes([5, method]))
                if method:
                    await reader.readexactly(1)
                    login = await reader.readexactly((await reader.readexactly(1))[0])
                    password = await reader.readexactly((await reader.readexactly(1))[0])
                    if (login, password) != (b"user", b"good"):
                        writer.write(bytes([1, 1]))
                        return
                    writer.write(bytes([1, 0]))
                head = await reader.readexactly(5)
                await reader.readexactly(head[4] + 2)
                writer.write(bytes([5, 0, 0, 1, 127, 0, 0, 1, 0, 42]))
            finally:
                writer.close()
                await writer.wait_closed()

        async with await asyncio.start_server(socks, "127.0.0.1", 0) as server:
            data = {"address": "127.0.0.1", "port": server.sockets[0].getsockname()[1]}
            assert await m._probe_proxy(data)
            data.update({"user": "user", "pass": "bad"})
            assert not await m._probe_proxy(data)
            data["pass"] = "good"
            assert await m._probe_proxy(data)
        with pytest.raises(OSError):
            await m._probe_proxy(data)

    asyncio.run(run())
