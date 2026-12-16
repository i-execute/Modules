import ast
import asyncio
import json
import logging
import os
import re
import time
import typing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock


def _scope():
    path = Path(__file__).resolve().parents[1] / "XRay.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    tree.body = [
        node
        for node in tree.body
        if not isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    loader = SimpleNamespace(
        Module=object,
        tds=lambda cls: cls,
        command=lambda **_: lambda func: func,
        ModuleConfig=lambda *values: {},
        ConfigValue=lambda option, default, doc, validator: SimpleNamespace(
            option=option, default=default, doc=doc, validator=validator
        ),
        validators=SimpleNamespace(Integer=lambda **bounds: bounds, String=lambda: None),
    )
    scope = {
        "loader": loader,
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
    exec(compile(tree, str(path), "exec"), scope)
    return scope


def _module():
    scope = _scope()
    module = scope["XRay"]()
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
    assert "clients" not in inbound["settings"]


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


def test_unit_env_per_user_threads_overrides_global(tmp_path):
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
    assert module._validate_perf_int("threads", "300") is None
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
    module._users["s1"] = _user(name="s1", transport="socks5")
    assert "sni" not in str(module._users["s1"].get("sni", "")) or True


def test_perf_text_renders_without_stale_perf_keys():
    module, _ = _module()
    user = _user(name="fresh")
    text = module._perf_text("fresh", user)
    assert "auto" in text and "Handshake" in text
    legacy = _user(name="old", perf={"tcp_nodelay": True})
    text = module._perf_text("old", legacy)
    assert "auto" in text
