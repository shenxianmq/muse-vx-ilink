import ast
import builtins
import http.client
import io
import json
import os
import pathlib
import stat
import sys

import pytest

from conftest import ILINK_PATH


def test_no_undefined_global_names_in_ilink():
    """Static guard (F821 equivalent) so missing helpers like load_contacts or
    rollback's _verify_* can never ship again."""
    tree = ast.parse(ILINK_PATH.read_text(encoding="utf-8"), filename=str(ILINK_PATH))
    defined = set(dir(builtins)) | {"__file__", "__name__", "__doc__"}

    def _collect_top(stmts):
        for node in stmts:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                defined.add(node.name)
            elif isinstance(node, ast.Import):
                for a in node.names:
                    defined.add(a.asname or a.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom):
                for a in node.names:
                    defined.add(a.asname or a.name)
            elif isinstance(node, ast.Assign):
                for t in node.targets:
                    if isinstance(t, ast.Name):
                        defined.add(t.id)
            elif isinstance(node, ast.Try):
                _collect_top(node.body)
                for h in node.handlers:
                    _collect_top(h.body)
                _collect_top(node.orelse)
                _collect_top(node.finalbody)

    _collect_top(tree.body)

    def _collect_fn_locals(fn, outer):
        locs = set(outer)
        for a in fn.args.posonlyargs + fn.args.args + fn.args.kwonlyargs:
            locs.add(a.arg)
        if fn.args.vararg:
            locs.add(fn.args.vararg.arg)
        if fn.args.kwarg:
            locs.add(fn.args.kwarg.arg)
        for sub in ast.walk(fn):
            if sub is fn:
                continue
            if isinstance(sub, (ast.FunctionDef, ast.AsyncFunctionDef)):
                locs.add(sub.name)
                for a in sub.args.posonlyargs + sub.args.args + sub.args.kwonlyargs:
                    locs.add(a.arg)
                if sub.args.vararg:
                    locs.add(sub.args.vararg.arg)
                if sub.args.kwarg:
                    locs.add(sub.args.kwarg.arg)
            elif isinstance(sub, ast.ClassDef):
                locs.add(sub.name)
            elif isinstance(sub, ast.Name) and isinstance(sub.ctx, ast.Store):
                locs.add(sub.id)
            elif isinstance(sub, ast.ExceptHandler) and sub.name:
                locs.add(sub.name)
            elif isinstance(sub, ast.Import):
                for a in sub.names:
                    locs.add(a.asname or a.name.split(".")[0])
            elif isinstance(sub, ast.ImportFrom):
                for a in sub.names:
                    locs.add(a.asname or a.name)
            elif isinstance(sub, ast.comprehension):
                for n in ast.walk(sub.target):
                    if isinstance(n, ast.Name):
                        locs.add(n.id)
            elif isinstance(sub, ast.Lambda):
                for a in sub.args.args:
                    locs.add(a.arg)
        return locs

    missing = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            locs = _collect_fn_locals(node, set())
            for sub in ast.walk(node):
                if isinstance(sub, ast.Name) and isinstance(sub.ctx, ast.Load):
                    if sub.id not in locs and sub.id not in defined:
                        missing.append((sub.lineno, node.name, sub.id))
    assert missing == []


def test_import_does_not_create_data_dirs(ilink_mod):
    assert not os.path.exists(ilink_mod.BRIDGE)


def test_atomic_write_permissions_and_cleanup_on_error(ilink_mod):
    target = os.path.join(ilink_mod.BRIDGE, "secret.json")
    ilink_mod._atomic_write(target, lambda f: f.write('{"k": 1}'), mode=0o600)
    assert stat.S_IMODE(os.stat(target).st_mode) == 0o600
    assert stat.S_IMODE(os.stat(ilink_mod.BRIDGE).st_mode) == 0o700

    def _boom(f):
        f.write("partial")
        raise RuntimeError("disk full")

    with pytest.raises(RuntimeError):
        ilink_mod._atomic_write(target, _boom, mode=0o600)
    # Original content intact, no leftover tmp files
    assert json.loads(pathlib.Path(target).read_text()) == {"k": 1}
    leftovers = [n for n in os.listdir(ilink_mod.BRIDGE) if ".tmp-" in n]
    assert leftovers == []


def test_contacts_field_merge_preserves_typing_ticket_and_refuses_corrupt(ilink_mod):
    assert ilink_mod._update_contacts({"u1": {"context_token": "ctx1", "extra": 42}})
    assert ilink_mod._update_contacts({"u1": {"typing_ticket": "tk1"}})
    assert ilink_mod._update_contacts({"u1": {"context_token": "ctx2"}})
    data = ilink_mod.load_contacts()
    assert data["u1"]["context_token"] == "ctx2"
    assert data["u1"]["typing_ticket"] == "tk1"
    assert data["u1"]["extra"] == 42

    # Corrupt file must never be overwritten
    pathlib.Path(ilink_mod.CONTACTS_FILE).write_text("{broken json")
    assert ilink_mod._update_contacts({"u1": {"context_token": "ctx3"}}) is False
    assert pathlib.Path(ilink_mod.CONTACTS_FILE).read_text() == "{broken json"


def test_bind_transactional_recovery_and_extra_business_msg(ilink_mod, monkeypatch, capsys):
    ilink_mod.save_session({"bot_token": "tok1", "cursor": "c0"})
    calls = {"welcome": 0}

    def fake_api(method, path, body=None, token=None, timeout=40):
        if path == "ilink/bot/getupdates":
            return {
                "code": 0,
                "get_updates_buf": "c1",
                "msgs": [
                    {
                        "message_type": 1,
                        "message_id": "m1",
                        "from_user_id": "ownerA",
                        "context_token": "ctxA",
                        "item_list": [{"type": 1, "text_item": {"text": "绑定口令 8888"}}],
                    },
                    {
                        "message_type": 1,
                        "message_id": "m2",
                        "from_user_id": "ownerA",
                        "context_token": "ctxA",
                        "item_list": [{"type": 1, "text_item": {"text": "顺便帮我查一下今天日程"}}],
                    },
                ],
            }
        if path == "ilink/bot/sendmessage":
            calls["welcome"] += 1
            # Fail once on 2nd welcome segment (app errors are not retried automatically)
            if calls["welcome"] == 2:
                return {"code": 500, "errmsg": "temp fail"}
            return {"code": 0, "message_id": f"wmsg-{calls['welcome']}"}
        raise AssertionError(f"unexpected api {path}")

    monkeypatch.setattr(ilink_mod, "api", fake_api)
    monkeypatch.setattr(ilink_mod.time, "sleep", lambda _: None)

    rc1 = ilink_mod.cmd_bind(wait_secs=5, bind_code="8888")
    out1 = capsys.readouterr().out
    assert rc1 == 1
    assert "BIND_WELCOME_FAILED:2" in out1
    assert "ownerA" in ilink_mod.load_owner_ids()
    assert ilink_mod.load_contacts()["ownerA"]["context_token"] == "ctxA"
    # Second business message from the same batch must already be enqueued, not lost!
    pend = json.loads((pathlib.Path(ilink_mod._hook_state_dir()) / "ilink-pending.json").read_text())
    assert len(pend["msgs"]) == 1
    assert pend["msgs"][0]["text"] == "顺便帮我查一下今天日程"

    # Re-running bind resumes from welcome bubble 2 without re-sending bubble 1 or re-binding
    rc2 = ilink_mod.cmd_bind(wait_secs=5, bind_code="8888")
    out2 = capsys.readouterr().out
    assert rc2 == 0
    assert "BIND_OK:ownerA" in out2
    assert not os.path.exists(ilink_mod._bind_state_path())
    assert ilink_mod.load_session()["cursor"] == "c1"
    assert set(ilink_mod.load_seen()) == {"m1", "m2"}
    assert len(ilink_mod.WELCOME_MESSAGES) == 3

    # Re-running again is a clean ALREADY_BOUND no-op
    rc3 = ilink_mod.cmd_bind(wait_secs=5)
    out3 = capsys.readouterr().out
    assert rc3 == 0
    assert "ALREADY_BOUND:ownerA" in out3


def test_bind_crash_after_bind_state_before_save_owner_recovers(ilink_mod, monkeypatch, capsys):
    """Simulates crash right after save_bind_state before save_owner/contacts."""
    ilink_mod.save_session({"bot_token": "tok1", "cursor": "c0"})
    ilink_mod.save_bind_state({
        "owner_id": "ownerX",
        "context_token": "ctxX",
        "claim_id": "m99",
        "claimed_at": 1700000000,
        "welcome_sent": 0,
        "commit": {"cursor": "c99", "ids": ["m99"]},
    })

    monkeypatch.setattr(
        ilink_mod, "api",
        lambda *a, **kw: {"code": 0, "message_id": "ok-w"}
    )
    rc = ilink_mod.cmd_bind(wait_secs=5)
    out = capsys.readouterr().out
    assert rc == 0
    assert "BIND_OK:ownerX" in out
    assert "ownerX" in ilink_mod.load_owner_ids()
    assert ilink_mod.load_contacts()["ownerX"]["context_token"] == "ctxX"


def test_bind_existing_owner_only_half_state_does_not_reopen_window(ilink_mod, capsys):
    ilink_mod.save_session({"bot_token": "tok1"})
    ilink_mod.save_owner("ownerLegacy")
    rc = ilink_mod.cmd_bind(wait_secs=5)
    out = capsys.readouterr().out
    assert rc == 0
    assert "ALREADY_BOUND:ownerLegacy" in out
    assert "no_cached_context_token_yet" in out


def test_poll_fails_closed_when_owner_missing_or_corrupt(ilink_mod, capsys):
    ilink_mod.save_session({"bot_token": "tok1"})
    rc = ilink_mod.cmd_poll()
    assert rc == 1
    assert "NO_OWNER" in capsys.readouterr().out

    pathlib.Path(ilink_mod._owner_path()).write_text("{bad")
    rc2 = ilink_mod.cmd_poll()
    assert rc2 == 1
    assert "OWNER_CORRUPT" in capsys.readouterr().out


def test_poll_rejects_nonzero_business_code_and_retries_transient_disconnect(ilink_mod, monkeypatch, capsys):
    ilink_mod.save_session({"bot_token": "tok1", "cursor": "c0"})
    ilink_mod.save_owner("ownerA")
    monkeypatch.setattr(ilink_mod.time, "sleep", lambda _: None)

    # 1) Non-zero business error code must NOT be treated as empty success
    monkeypatch.setattr(ilink_mod, "api", lambda *a, **kw: {"code": 5, "errmsg": "busy"})
    rc = ilink_mod.cmd_poll()
    out = capsys.readouterr().out
    assert rc == 1
    assert "POLL_ERROR:api_error" in out

    # 2) Single transient RemoteDisconnected retries once and succeeds
    attempts = {"n": 0}
    def flaky_api(*a, **kw):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise http.client.RemoteDisconnected("Remote end closed connection without response")
        return {
            "code": 0,
            "get_updates_buf": "c2",
            "msgs": [
                {
                    "message_type": 1,
                    "message_id": "m10",
                    "from_user_id": "ownerA",
                    "context_token": "ctx2",
                    "item_list": [],  # empty item_list must NOT be silently dropped
                }
            ],
        }

    monkeypatch.setattr(ilink_mod, "api", flaky_api)
    rc2 = ilink_mod.cmd_poll()
    out2 = capsys.readouterr().out
    assert rc2 == 0
    assert attempts["n"] == 2
    parsed = json.loads(out2)
    assert len(parsed["msgs"]) == 1
    assert "空消息" in parsed["msgs"][0]["text"]
    assert parsed["commit"] == {"cursor": "c2", "ids": ["m10"]}


def test_token_stale_real_backoff_and_sticky_expiry(ilink_mod, monkeypatch, capsys):
    ilink_mod.save_session({"bot_token": "tok1"})
    ilink_mod.save_owner("ownerA")

    now = [10000]
    monkeypatch.setattr(ilink_mod.time, "time", lambda: now[0])
    api_calls = {"n": 0}

    def stale_api(*a, **kw):
        api_calls["n"] += 1
        return {"code": -14}

    monkeypatch.setattr(ilink_mod, "api", stale_api)

    # First -14 hits API -> TOKEN_STALE (exit 3), sets next_retry_at = now + 30
    assert ilink_mod.cmd_poll() == 3
    assert "TOKEN_STALE" in capsys.readouterr().out
    assert api_calls["n"] == 1

    # 10s later: backed off, does NOT call upstream API
    now[0] += 10
    assert ilink_mod.cmd_poll() == 3
    assert "TOKEN_STALE" in capsys.readouterr().out
    assert api_calls["n"] == 1

    # After 3700s (> 1h window): hits API -> TOKEN_EXPIRED (exit 2), keeps stale marker
    now[0] += 3700
    assert ilink_mod.cmd_poll() == 2
    assert "TOKEN_EXPIRED" in capsys.readouterr().out
    assert api_calls["n"] == 2

    # Subsequent call past backoff still reports TOKEN_EXPIRED (never resets back to TOKEN_STALE)
    now[0] += 400
    assert ilink_mod.cmd_poll() == 2
    assert "TOKEN_EXPIRED" in capsys.readouterr().out


def test_b2_errcode_minus14_recognized_in_poll_typing_send_and_health(ilink_mod, monkeypatch, capsys, tmp_path):
    """Regression B2 + S1: real Tencent iLink payloads like {'ret': 0, 'errcode': -14}
    and {'ret': -1, 'errcode': -14} must enter session-expiry across poll, typing,
    send, proactive, send-file (getuploadurl), health, and smoke-test."""
    ilink_mod.save_session({"bot_token": "tok1", "cursor": "c0"})
    ilink_mod.save_owner("ownerA")
    ilink_mod._update_contacts({"ownerA": {"context_token": "ctxA", "typing_ticket": "tkA",
                                           "typing_ticket_at": int(ilink_mod.time.time())}})
    sample_file = tmp_path / "doc.txt"
    sample_file.write_bytes(b"hello")

    for resp in (
        {"ret": 0, "errcode": -14, "errmsg": "session timeout"},
        {"ret": -1, "errcode": -14, "errmsg": "session timeout"},
    ):
        ilink_mod._clear_token_stale()
        monkeypatch.setattr(ilink_mod, "api", lambda *a, r=resp, **kw: r)
        assert ilink_mod.cmd_poll() == 3
        assert "TOKEN_STALE" in capsys.readouterr().out
        assert os.path.exists(ilink_mod.TOKEN_STALE_FILE)

        ilink_mod._clear_token_stale()
        assert ilink_mod.cmd_typing("ownerA", "start") == 3
        out_t = capsys.readouterr().out
        assert "TOKEN_STALE" in out_t and "TYPING_OK" not in out_t

        ilink_mod._clear_token_stale()
        assert ilink_mod.cmd_send("ownerA", "ctxA", "hi") == 3
        assert "TOKEN_STALE" in capsys.readouterr().out

        ilink_mod._clear_token_stale()
        assert ilink_mod.cmd_proactive("ownerA", "hi") == 3
        assert "TOKEN_STALE" in capsys.readouterr().out

        ilink_mod._clear_token_stale()
        assert ilink_mod.cmd_send_media("ownerA", "ctxA", str(sample_file), 4) == 3
        assert "TOKEN_STALE" in capsys.readouterr().out

        ilink_mod._clear_token_stale()
        assert ilink_mod.cmd_health(offline=False) == 2
        assert "verdict: BAD" in capsys.readouterr().out

        ilink_mod._clear_token_stale()
        assert ilink_mod.cmd_smoke_test(no_send=True) == 1
        assert "SMOKE_FAILED: login" in capsys.readouterr().out


def test_b4_r2_slow_chunked_stream_aborts_at_shared_deadline(ilink_mod, monkeypatch, capsys):
    """Regression B4-R2: a slow 32 MiB video stream returning 64 KiB every 0.25s
    (never hitting per-read 20s socket timeout) must still abort inside _http_get_range
    when the shared poll --timeout deadline expires, allowing the following text message
    in the same batch to be delivered on time."""
    import base64
    ilink_mod.save_session({"bot_token": "tok1", "cursor": "c0"})
    ilink_mod.save_owner("ownerA")

    clock = [1000.0]
    monkeypatch.setattr(ilink_mod.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(ilink_mod.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))

    class SlowStreamResponse:
        status = 200
        headers = {"Content-Length": str(32 * 1024 * 1024)}
        def __init__(self):
            self.blocks_left = 512  # 512 * 64 KiB = 32 MiB (128s at 0.25s/block)
        def read(self, n=-1):
            if self.blocks_left <= 0:
                return b""
            self.blocks_left -= 1
            clock[0] += 0.25
            return b"x" * 65536
        def __enter__(self):
            return self
        def __exit__(self, *a):
            return False

    monkeypatch.setattr(ilink_mod.urllib.request, "urlopen", lambda req, timeout=20: SlowStreamResponse())

    key_b64 = base64.b64encode(b"0" * 16).decode("ascii")
    batch = [
        {
            "message_type": 1,
            "message_id": "v1",
            "from_user_id": "ownerA",
            "context_token": "ctxA",
            "item_list": [{
                "type": 5,
                "video_item": {
                    "media": {
                        "aes_key": key_b64,
                        "full_url": "https://novac2c.cdn.weixin.qq.com/c2c/download?id=slow",
                    }
                },
            }],
        },
        {
            "message_type": 1,
            "message_id": "T1",
            "from_user_id": "ownerA",
            "context_token": "ctxA",
            "item_list": [{"type": 1, "text_item": {"text": "视频后面还有一条重要文字"}}],
        },
    ]
    monkeypatch.setattr(
        ilink_mod, "api",
        lambda *a, **kw: {"code": 0, "get_updates_buf": "c1", "msgs": batch}
    )

    rc = ilink_mod.cmd_poll(max_secs=25)
    out = capsys.readouterr().out
    assert rc == 0
    elapsed = clock[0] - 1000.0
    assert elapsed <= 25.0
    parsed = json.loads(out)
    assert [m["message_id"] for m in parsed["msgs"]] == ["v1", "T1"]
    assert parsed["msgs"][0].get("media_error")
    assert parsed["msgs"][1]["text"] == "视频后面还有一条重要文字"


def test_b4_multi_attachment_batch_respects_shared_poll_timeout_budget(ilink_mod, monkeypatch, capsys):
    """Regression B4: 3 failing video attachments in one poll batch must share the
    outer poll --timeout budget instead of taking 3 * 45s = 135s and getting killed."""
    import base64
    ilink_mod.save_session({"bot_token": "tok1", "cursor": "c0"})
    ilink_mod.save_owner("ownerA")

    clock = [1000.0]
    monkeypatch.setattr(ilink_mod.time, "monotonic", lambda: clock[0])

    def fake_sleep(s):
        clock[0] += s

    monkeypatch.setattr(ilink_mod.time, "sleep", fake_sleep)

    key_b64 = base64.b64encode(b"0" * 16).decode("ascii")
    vid_msgs = [
        {
            "message_type": 1,
            "message_id": f"v{i}",
            "from_user_id": "ownerA",
            "context_token": "ctxA",
            "item_list": [{
                "type": 5,
                "video_item": {
                    "media": {
                        "aes_key": key_b64,
                        "full_url": "https://novac2c.cdn.weixin.qq.com/c2c/download?id=1",
                    }
                },
            }],
        }
        for i in range(3)
    ]
    monkeypatch.setattr(
        ilink_mod, "api",
        lambda *a, **kw: {"code": 0, "get_updates_buf": "c1", "msgs": vid_msgs}
    )

    def failing_cdn(*a, **kw):
        clock[0] += min(5.0, float(kw.get("timeout", 5.0)))
        raise ConnectionError("cdn down")

    monkeypatch.setattr(ilink_mod, "_http_get_range", failing_cdn)

    rc = ilink_mod.cmd_poll(max_secs=30)
    out = capsys.readouterr().out
    assert rc == 0
    elapsed = clock[0] - 1000.0
    assert elapsed <= 30.0
    parsed = json.loads(out)
    assert len(parsed["msgs"]) == 3
    assert all(m.get("media_error") for m in parsed["msgs"])


def test_commit_fails_closed_on_corrupt_session_or_seen(ilink_mod, monkeypatch, capsys):
    ilink_mod.save_session({"bot_token": "tok1", "cursor": "c0"})
    pathlib.Path(ilink_mod.SESSION_FILE).write_text("{corrupt")
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"cursor": "c1", "ids": ["1"]})))
    rc = ilink_mod.cmd_commit()
    out = capsys.readouterr().out
    assert rc == 1
    assert "COMMIT_ERROR:session file is corrupt" in out

    # Empty object without cursor/ids is rejected
    monkeypatch.setattr(sys, "stdin", io.StringIO("{}"))
    assert ilink_mod.cmd_commit() == 1
    assert "COMMIT_ERROR" in capsys.readouterr().out
