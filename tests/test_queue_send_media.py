import base64
import io
import json
import os
import pathlib
import sys

import pytest


def test_queue_lifecycle_locking_merge_and_claim_protection(ilink_mod, monkeypatch, capsys):
    ilink_mod.save_session({"bot_token": "tok1", "cursor": "c0"})

    # 1) Enqueue with embedded commit
    batch1 = {
        "msgs": [{"message_id": "101", "from_user_id": "ownerA", "kind": "text", "text": "hello"}],
        "commit": {"cursor": "c1", "ids": ["101"]},
    }
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(batch1)))
    assert ilink_mod.cmd_queue("enqueue", []) == 0
    assert "ENQUEUED:1" in capsys.readouterr().out

    # Cannot claim while commit is still embedded/uncommitted
    assert ilink_mod.cmd_queue("claim", ["--worker-id", "w1"]) == 4
    assert "QUEUE_UNCOMMITTED" in capsys.readouterr().out

    # Commit-pending commits seen + cursor and strips embedded commit
    assert ilink_mod.cmd_queue("commit-pending", []) == 0
    assert "COMMIT_PENDING_OK" in capsys.readouterr().out
    assert ilink_mod.load_session()["cursor"] == "c1"
    assert "101" in ilink_mod.load_seen()

    # 2) First worker claims cleanly (unique claim_id minted even with --worker-id)
    assert ilink_mod.cmd_queue("claim", ["--worker-id", "w1"]) == 0
    out_c1 = capsys.readouterr().out.strip()
    assert out_c1.startswith("CLAIMED:")
    cid1 = out_c1.split("CLAIMED:", 1)[1]
    assert cid1 != "w1"
    assert ilink_mod.cmd_queue("claim", ["--worker-id", "w2"]) == 3
    assert "QUEUE_BUSY" in capsys.readouterr().out

    # 3) Second batch arrives while w1 is working -> does not clobber processing
    batch2 = {
        "msgs": [{"message_id": "102", "from_user_id": "ownerA", "kind": "text", "text": "follow up"}],
        "commit": {"cursor": "c2", "ids": ["102"]},
    }
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(batch2)))
    assert ilink_mod.cmd_queue("enqueue", []) == 0
    capsys.readouterr()
    assert ilink_mod.cmd_queue("commit-pending", []) == 0
    capsys.readouterr()

    # Wrong claim_id cannot merge, renew, or complete w1's batch
    assert ilink_mod.cmd_queue("merge", ["wrong"]) == 3
    assert "CLAIM_MISMATCH" in capsys.readouterr().out
    assert ilink_mod.cmd_queue("complete", ["wrong"]) == 3
    assert "CLAIM_MISMATCH" in capsys.readouterr().out

    # w1 merges new pending into processing -> batch_key updates to cover both 101+102
    assert ilink_mod.cmd_queue("merge", [cid1]) == 0
    assert "MERGED:1" in capsys.readouterr().out
    proc_path = pathlib.Path(ilink_mod._hook_state_dir()) / "ilink-processing.json"
    proc = json.loads(proc_path.read_text())
    assert [m["message_id"] for m in proc["msgs"]] == ["101", "102"]
    assert proc["batch_key"] == "101+102"
    assert proc["worker_id"] == "w1"

    assert ilink_mod.cmd_queue("complete", [cid1]) == 0
    assert f"COMPLETED:{cid1}" in capsys.readouterr().out
    assert not proc_path.exists()


def test_b1_recover_skips_already_sent_batch_and_never_swallows_new_message(ilink_mod, monkeypatch, capsys):
    """Regression B1: worker replies to A with --key A, crashes before complete;
    B arrives later; recover settles already-sent A so B is claimed and replied cleanly."""
    ilink_mod.save_session({"bot_token": "tok1", "cursor": "c0"})
    sent_texts = []

    def fake_api(method, path, body=None, token=None, timeout=40):
        sent_texts.append(body["msg"]["item_list"][0]["text_item"]["text"])
        return {"code": 0, "message_id": f"out-{len(sent_texts)}"}

    monkeypatch.setattr(ilink_mod, "api", fake_api)

    # Enqueue & claim A
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "msgs": [{"message_id": "A", "from_user_id": "ownerA", "kind": "text", "text": "msg A"}],
        "commit": {"cursor": "c1", "ids": ["A"]},
    })))
    assert ilink_mod.cmd_queue("enqueue", []) == 0
    assert ilink_mod.cmd_queue("commit-pending", []) == 0
    assert ilink_mod.cmd_queue("claim", ["--worker-id", "worker-1"]) == 0
    capsys.readouterr()

    # Worker sends reply to A (recorded in send_ledger under key 'A') then crashes before complete
    proc_path = pathlib.Path(ilink_mod._hook_state_dir()) / "ilink-processing.json"
    proc1 = json.loads(proc_path.read_text())
    assert proc1["batch_key"] == "A"
    assert ilink_mod.cmd_send("ownerA", "ctxA", "reply A", key=proc1["batch_key"]) == 0
    capsys.readouterr()

    # Make processing stale and enqueue new message B
    proc1["lease_at"] = 1000
    proc_path.write_text(json.dumps(proc1))
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "msgs": [{"message_id": "B", "from_user_id": "ownerA", "kind": "text", "text": "msg B"}],
        "commit": {"cursor": "c2", "ids": ["B"]},
    })))
    assert ilink_mod.cmd_queue("enqueue", []) == 0
    assert ilink_mod.cmd_queue("commit-pending", []) == 0
    capsys.readouterr()

    # Recover drops already-sent A and keeps B intact
    assert ilink_mod.cmd_queue("recover", ["--stale-secs", "60"]) == 0
    assert "RECOVERED_ALREADY_SENT:0" in capsys.readouterr().out
    assert ilink_mod.cmd_queue("claim", ["--worker-id", "worker-1"]) == 0
    out_c2 = capsys.readouterr().out.strip()
    cid2 = out_c2.split("CLAIMED:", 1)[1]
    proc2 = json.loads(proc_path.read_text())
    assert [m["message_id"] for m in proc2["msgs"]] == ["B"]
    assert proc2["batch_key"] == "B"

    # B gets a real reply and completes
    assert ilink_mod.cmd_send("ownerA", "ctxA", "reply B", key=proc2["batch_key"]) == 0
    assert "SEND_OK" in capsys.readouterr().out
    assert ilink_mod.cmd_queue("complete", [cid2]) == 0
    assert sent_texts == ["reply A", "reply B"]


def test_b3_same_worker_id_across_generations_cannot_delete_newer_claim(ilink_mod, monkeypatch, capsys):
    """Regression B3: two claims passing identical --worker-id mint distinct claim_ids,
    so a late generation-1 worker cannot delete generation-2's processing batch."""
    state_dir = pathlib.Path(ilink_mod._hook_state_dir())
    state_dir.mkdir(parents=True, exist_ok=True)
    proc_path = state_dir / "ilink-processing.json"
    pend_path = state_dir / "ilink-pending.json"

    pend_path.write_text(json.dumps({"msgs": [{"message_id": "C", "text": "c"}]}))
    assert ilink_mod.cmd_queue("claim", ["--worker-id", "worker-1"]) == 0
    cid1 = capsys.readouterr().out.strip().split("CLAIMED:", 1)[1]

    # Generation-1 stalls past lease; D arrives; generation-2 claims with SAME --worker-id
    p1 = json.loads(proc_path.read_text())
    p1["lease_at"] = 1000
    proc_path.write_text(json.dumps(p1))
    pend_path.write_text(json.dumps({"msgs": [{"message_id": "D", "text": "d"}]}))

    assert ilink_mod.cmd_queue("claim", ["--worker-id", "worker-1", "--stale-secs", "60"]) == 0
    cid2 = capsys.readouterr().out.strip().split("CLAIMED:", 1)[1]
    assert cid2 != cid1

    # Late generation-1 worker tries to complete/renew -> rejected with CLAIM_MISMATCH!
    assert ilink_mod.cmd_queue("complete", [cid1]) == 3
    assert "CLAIM_MISMATCH" in capsys.readouterr().out
    assert proc_path.exists()
    assert [m["message_id"] for m in json.loads(proc_path.read_text())["msgs"]] == ["C", "D"]


def test_b1_r2_text_sent_attachment_failed_not_dropped_on_recover(ilink_mod, monkeypatch, capsys, tmp_path):
    """Regression B1-R2: Worker sends text with --key R (sent), then tries to send
    attachment with --key R-img1 which fails after writing intent; recover/claim
    must NOT drop R because child intent R-img1 is still unfinished."""
    ilink_mod.save_session({"bot_token": "tok1", "cursor": "c0"})
    report_png = tmp_path / "report.png"
    report_png.write_bytes(b"fake-png-bytes")

    monkeypatch.setattr(ilink_mod, "api", lambda *a, **kw: {"code": 0, "message_id": "out-text"})
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "msgs": [{"message_id": "R", "from_user_id": "ownerA", "kind": "text", "text": "给我报告和图"}],
        "commit": {"cursor": "cR", "ids": ["R"]},
    })))
    assert ilink_mod.cmd_queue("enqueue", []) == 0
    assert ilink_mod.cmd_queue("commit-pending", []) == 0
    assert ilink_mod.cmd_queue("claim", []) == 0
    capsys.readouterr()

    # Text succeeds under key 'R'
    assert ilink_mod.cmd_send("ownerA", "ctxA", "这是文字说明", key="R") == 0
    assert "SEND_OK" in capsys.readouterr().out

    # Attachment fails during upload under key 'R-img1' (leaves R-img1 in 'intent')
    monkeypatch.setattr(ilink_mod, "_upload_media", lambda *a, **kw: (_ for _ in ()).throw(TimeoutError("upload timeout")))
    assert ilink_mod.cmd_send_media("ownerA", "ctxA", str(report_png), 2, key="R-img1") == 1
    assert "SEND_ERROR" in capsys.readouterr().out

    # Expire processing lease and run recover -> MUST keep R so next worker finishes attachment
    proc_path = pathlib.Path(ilink_mod._hook_state_dir()) / "ilink-processing.json"
    p = json.loads(proc_path.read_text())
    p["lease_at"] = 1000
    proc_path.write_text(json.dumps(p))

    assert ilink_mod.cmd_queue("recover", ["--stale-secs", "60"]) == 0
    out_rec = capsys.readouterr().out
    assert "RECOVERED:1" in out_rec

    # Next worker can claim R and retry R-img1 cleanly (text R dedupes as SEND_ALREADY_SENT)
    assert ilink_mod.cmd_queue("claim", []) == 0
    assert "CLAIMED:" in capsys.readouterr().out
    assert ilink_mod.cmd_send("ownerA", "ctxA", "这是文字说明", key="R") == 0
    assert "SEND_ALREADY_SENT" in capsys.readouterr().out


def test_multiprocess_concurrent_queue_claim(tmp_path):
    """Real multi-process race on `ilink.py queue claim`: exactly 1 process wins."""
    import subprocess
    from conftest import ILINK_PATH

    data_dir = tmp_path / "data"
    state_dir = tmp_path / "state"
    data_dir.mkdir(mode=0o700)
    state_dir.mkdir(mode=0o700)
    (state_dir / "ilink-pending.json").write_text(json.dumps({
        "msgs": [{"message_id": "race1", "from_user_id": "ownerA", "kind": "text", "text": "go"}]
    }))
    env = os.environ.copy()
    env["ILINK_DATA_DIR"] = str(data_dir)
    env["ILINK_HOOK_STATE_DIR"] = str(state_dir)

    procs = [
        subprocess.Popen(
            [sys.executable, str(ILINK_PATH), "queue", "claim", "--worker-id", f"p{i}"],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        for i in range(6)
    ]
    results = [(p.wait(timeout=15), p.stdout.read().strip()) for p in procs]
    winners = [r for r in results if r[0] == 0 and r[1].startswith("CLAIMED:")]
    losers = [r for r in results if r[0] in (2, 3)]
    assert len(winners) == 1
    assert len(losers) == 5


def test_queue_stale_recover_preserves_newer_pending_and_cleans_empty_pending(ilink_mod, monkeypatch, capsys):
    state_dir = pathlib.Path(ilink_mod._hook_state_dir())
    state_dir.mkdir(parents=True, exist_ok=True)
    # Empty {"msgs": []} must be auto-cleaned by status so poll never stalls
    (state_dir / "ilink-pending.json").write_text('{"msgs": []}')
    assert ilink_mod.cmd_queue("status", []) == 0
    st = json.loads(capsys.readouterr().out)
    assert st["pending_count"] == 0
    assert not (state_dir / "ilink-pending.json").exists()

    # Stale processing + newer pending both preserved on recover
    (state_dir / "ilink-processing.json").write_text(json.dumps({
        "msgs": [{"message_id": "old1", "text": "a"}],
        "claim_id": "dead",
        "claimed_at": 1000,
        "lease_at": 1000,
    }))
    (state_dir / "ilink-pending.json").write_text(json.dumps({
        "msgs": [{"message_id": "new2", "text": "b"}],
    }))
    assert ilink_mod.cmd_queue("recover", ["--stale-secs", "60"]) == 0
    assert "RECOVERED:1" in capsys.readouterr().out
    merged = json.loads((state_dir / "ilink-pending.json").read_text())
    assert [m["message_id"] for m in merged["msgs"]] == ["old1", "new2"]


def test_send_ledger_conflict_legacy_compat_and_stdin_dashes(ilink_mod, monkeypatch, capsys):
    ilink_mod.save_session({"bot_token": "tok1"})
    sent_bodies = []

    def fake_api(method, path, body=None, token=None, timeout=40):
        sent_bodies.append(body)
        return {"code": 0, "message_id": f"s{len(sent_bodies)}"}

    monkeypatch.setattr(ilink_mod, "api", fake_api)

    # 1) Stdin starting with '---' is allowed (regression: used to fail SEND_TEXT_LOOKS_LIKE_FLAG)
    monkeypatch.setattr(sys, "stdin", io.StringIO("---\nsection title"))
    assert ilink_mod.cmd_send("uA", "ctxA", "-", key="k1") == 0
    assert "SEND_OK" in capsys.readouterr().out
    assert len(sent_bodies) == 1

    # Positional '--key' text is still rejected
    assert ilink_mod.cmd_send("uA", "ctxA", "--key", key="k-bad") == 1
    assert "SEND_TEXT_LOOKS_LIKE_FLAG" in capsys.readouterr().out

    # 2) Same key + same recipient/kind -> SEND_ALREADY_SENT
    assert ilink_mod.cmd_send("uA", "ctxA", "hello", key="k1") == 0
    assert "SEND_ALREADY_SENT" in capsys.readouterr().out
    assert len(sent_bodies) == 1

    # 3) Same key + different recipient -> LEDGER_KEY_CONFLICT (must not pretend sent!)
    assert ilink_mod.cmd_send("uB", "ctxB", "hello", key="k1") == 1
    assert "LEDGER_KEY_CONFLICT" in capsys.readouterr().out
    assert len(sent_bodies) == 1

    # 4) Legacy ledger entry without status/to/kind still counts as sent
    ledger = ilink_mod._load_send_ledger()
    ledger["legacy-key"] = {"client_id": "cid-old", "at": int(ilink_mod.time.time()), "result": "ok"}
    ilink_mod._write_send_ledger(ledger)
    assert ilink_mod.cmd_send("uA", "ctxA", "hi", key="legacy-key") == 0
    assert "SEND_ALREADY_SENT" in capsys.readouterr().out

    # 5) Corrupt timestamp inside ledger entry fails closed
    ledger["bad-entry"] = {"client_id": "cid-x", "at": "not-an-int", "status": "sent"}
    ilink_mod._write_send_ledger(ledger)
    assert ilink_mod.cmd_send("uA", "ctxA", "hi", key="k-new") == 1
    assert "LEDGER_CORRUPT" in capsys.readouterr().out


def test_strict_cli_rejects_dangling_key_and_misspelled_flags(ilink_mod, capsys):
    # Dangling --key must NOT silently downgrade to unkeyed send
    assert ilink_mod.main(["ilink.py", "send", "uA", "ctxA", "hi", "--key"]) == 2
    assert "usage:" in capsys.readouterr().err

    # Misspelled --no-send must NOT fall through to live smoke-test send
    assert ilink_mod.main(["ilink.py", "smoke-test", "--nosend"]) == 2
    assert "usage:" in capsys.readouterr().err

    # Misspelled --dry-run must NOT delete real media
    assert ilink_mod.main(["ilink.py", "prune-media", "--dryrun"]) == 2
    assert "usage:" in capsys.readouterr().err

    # Version command works
    assert ilink_mod.main(["ilink.py", "version"]) == 0
    assert "1.4.0-shenfu.1" in capsys.readouterr().out


def test_proactive_tokenless_retry_scope_and_typing_detects_minus14(ilink_mod, monkeypatch, capsys):
    ilink_mod.save_session({"bot_token": "tok1"})
    ilink_mod._update_contacts({"uA": {"context_token": "ctxA", "typing_ticket": "tkA",
                                       "typing_ticket_at": int(ilink_mod.time.time())}})
    calls = []

    def api_ordinary_err(method, path, body=None, token=None, timeout=40):
        calls.append((path, body))
        return {"code": 40001, "errmsg": "forbidden"}

    monkeypatch.setattr(ilink_mod, "api", api_ordinary_err)
    assert ilink_mod.cmd_proactive("uA", "hello", key="p1") == 1
    assert "PROACTIVE_FAILED" in capsys.readouterr().out
    # Ordinary business error must NOT trigger tokenless retry
    assert len(calls) == 1

    # Stale context_token (ret=-2) triggers exactly one tokenless retry with SAME client_id
    calls.clear()
    def api_stale_ctx(method, path, body=None, token=None, timeout=40):
        calls.append(body["msg"])
        if len(calls) == 1:
            return {"code": 0, "ret": -2, "errmsg": "prepare failed"}
        return {"code": 0, "message_id": "ok-p2"}

    monkeypatch.setattr(ilink_mod, "api", api_stale_ctx)
    assert ilink_mod.cmd_proactive("uA", "hello", key="p2") == 0
    assert "PROACTIVE_OK" in capsys.readouterr().out
    assert len(calls) == 2
    assert calls[0]["client_id"] == calls[1]["client_id"]
    assert "context_token" not in calls[1]

    # typing receiving code=-14 must NOT return TYPING_OK
    monkeypatch.setattr(ilink_mod, "api", lambda *a, **kw: {"code": -14})
    assert ilink_mod.cmd_typing("uA", "start") in (2, 3)
    out = capsys.readouterr().out
    assert "TYPING_OK" not in out


def test_media_aes_roundtrip_206_resume_ext_sanitization_and_url_guard(ilink_mod, monkeypatch, capsys):
    key = os.urandom(16)
    plaintext = b"hello-ilink-media-payload-" * 5
    ciphertext = ilink_mod._aes_ecb_encrypt(plaintext, key)
    assert ilink_mod._aes_ecb_decrypt(ciphertext, key) == plaintext

    # 1) Untrusted URL is rejected before any network call
    bad_item = {
        "file_item": {
            "file_name": "evil.../../pwn",
            "media": {
                "aes_key": base64.b64encode(key).decode("ascii"),
                "full_url": "http://127.0.0.1/secret",
            },
        }
    }
    assert ilink_mod.download_media_item(bad_item, 4) is None
    assert "untrusted" in capsys.readouterr().err

    # 2) Multi-chunk 206 resume (complete=True per segment) downloads all chunks + sanitizes ext
    mid = len(ciphertext) // 2
    calls = []

    def fake_get_range(url, start=0, timeout=20, max_bytes=None):
        calls.append(start)
        if start == 0:
            return 206, ciphertext[:mid], len(ciphertext), True, 0
        return 206, ciphertext[start:], len(ciphertext), True, start

    monkeypatch.setattr(ilink_mod, "_http_get_range", fake_get_range)
    good_item = {
        "file_item": {
            "file_name": "report.pdf/../../evil",
            "media": {
                "aes_key": base64.b64encode(key).decode("ascii"),
                "full_url": "https://novac2c.cdn.weixin.qq.com/c2c/download?x=1",
            },
        }
    }
    saved = ilink_mod.download_media_item(good_item, 4)
    assert saved is not None
    assert len(calls) == 2
    assert os.path.dirname(saved) == ilink_mod.MEDIA_DIR
    assert ".." not in os.path.basename(saved)
    assert pathlib.Path(saved).read_bytes() == plaintext

    # 3) prune-media exempts files referenced in pending queue and aborts if quote_cache corrupt
    state_dir = pathlib.Path(ilink_mod._hook_state_dir())
    state_dir.mkdir(parents=True, exist_ok=True)
    old_ts = int(ilink_mod.time.time()) - 90 * 86400
    os.utime(saved, (old_ts, old_ts))
    (state_dir / "ilink-pending.json").write_text(json.dumps({"msgs": [{"media_path": saved}]}))
    assert ilink_mod.cmd_prune_media(max_age_days=1, max_total_bytes=1) == 0
    assert os.path.exists(saved)

    # Corrupt quote_cache aborts prune safely
    pathlib.Path(ilink_mod.QUOTE_CACHE_FILE).write_text("{broken")
    assert ilink_mod.cmd_prune_media(max_age_days=1, max_total_bytes=1) == 1
    assert "PRUNE_ABORTED:quote_cache_corrupt" in capsys.readouterr().out


def test_quote_cache_ttl_and_echo_preserve_richer(ilink_mod):
    now = int(ilink_mod.time.time())
    ilink_mod._quote_cache_upsert({
        "m_img": {"text": "chart.png", "kind": "image", "from": "bot", "at": now, "media_path": "/tmp/chart.png"},
        "m_old": {"text": "ancient", "kind": "text", "from": "user", "at": now - ilink_mod.QUOTE_CACHE_TTL - 10},
    })
    # Bot echo with generic "[图片]" must NOT downgrade richer cached media entry
    ilink_mod._quote_cache_upsert(
        {"m_img": {"text": "[图片]", "kind": "image", "from": "bot", "at": now}},
        preserve_richer=True,
    )
    loaded = ilink_mod._load_quote_cache()
    assert loaded["by_id"]["m_img"]["media_path"] == "/tmp/chart.png"
    assert loaded["by_id"]["m_img"]["text"] == "chart.png"

    # Expired quote entry is ignored on read
    ent, _ = ilink_mod._quote_resolve(loaded, {}, {}, {"message_item": {"msg_id": "m_old"}})
    assert ent is None
