import json
import os
import pathlib
import stat
import subprocess
import sys
import time

from conftest import HOOK_DIR, ILINK_PATH


def test_rollback_verifies_restores_and_compensates_on_failure(ilink_mod, tmp_path, monkeypatch, capsys):
    target_py = tmp_path / "ilink.py"
    target_py.write_text("def cmd_queue(a, b): pass\nprint('current')\n")
    hook_dir = tmp_path / "hooks"
    hook_dir.mkdir()
    w_sh = hook_dir / "ilink-watch.sh"
    ww_sh = hook_dir / "ilink-warm-wait.sh"
    w_sh.write_text("#!/usr/bin/env bash\nilink_run queue commit-pending\necho cur_w\n")
    ww_sh.write_text("#!/usr/bin/env bash\necho cur_ww\n")

    # 1) No backup -> controlled failure
    assert ilink_mod.cmd_rollback(script_path=str(target_py)) == 1
    assert "ROLLBACK_FAILED:no-backup:ilink.py" in capsys.readouterr().out

    # 2) Syntax-broken Python backup -> rejected before swapping
    bak_py = tmp_path / "ilink.py.bak-20261223"
    bak_py.write_text("def broken(:\n")
    assert ilink_mod.cmd_rollback(script_path=str(target_py)) == 1
    assert "ROLLBACK_FAILED:verify:ilink.py" in capsys.readouterr().out
    assert "current" in target_py.read_text()

    # 3) Valid contract-compatible backups restore both python and hook scripts cleanly
    bak_py.write_text("def cmd_queue(a, b): pass\nprint('restored')\n")
    (hook_dir / "ilink-watch.sh.bak-1").write_text("#!/usr/bin/env bash\nilink_run queue commit-pending\necho old_w\n")
    (hook_dir / "ilink-warm-wait.sh.bak-1").write_text("#!/usr/bin/env bash\necho old_ww\n")
    assert ilink_mod.cmd_rollback(hook_dir=str(hook_dir), script_path=str(target_py)) == 0
    out = capsys.readouterr().out
    assert "ROLLBACK_OK:" in out
    assert "restored" in target_py.read_text()
    assert "old_w" in w_sh.read_text()
    assert "old_ww" in ww_sh.read_text()

    # 4) Mid-swap write failure compensates already-swapped files
    target_py.write_text("def cmd_queue(a, b): pass\nprint('v2')\n")
    w_sh.write_text("#!/usr/bin/env bash\nilink_run queue commit-pending\necho v2_w\n")
    orig_atomic = ilink_mod._atomic_write
    calls = {"n": 0}

    def fail_second(path, writer, mode=0o600):
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("simulated disk error")
        return orig_atomic(path, writer, mode=mode)

    monkeypatch.setattr(ilink_mod, "_atomic_write", fail_second)
    assert ilink_mod.cmd_rollback(hook_dir=str(hook_dir), script_path=str(target_py)) == 1
    assert "ROLLBACK_FAILED:swap" in capsys.readouterr().out
    # target_py was compensated back to v2
    assert "v2" in target_py.read_text()

    # 5) Regression B5 + B5-R2: refuse rolling back to pre-queue ilink.py EVEN WHEN
    # all 3 legacy script backups exist (because active Worker contract requires queue CLI).
    compat_root = tmp_path / "compat"
    compat_hooks = compat_root / "examples" / "muse-hook"
    compat_hooks.mkdir(parents=True)
    cur_py = compat_root / "ilink.py"
    cur_py.write_text("def cmd_queue(a, b): pass\n")
    (compat_root / "ilink.py.bak-old").write_text("print('legacy without queue')\n")
    (compat_hooks / "ilink-watch.sh").write_text("#!/usr/bin/env bash\nilink_run queue commit-pending\n")
    (compat_hooks / "ilink-watch.sh.bak-old").write_text("#!/usr/bin/env bash\necho legacy_watch\n")
    (compat_hooks / "ilink-warm-wait.sh").write_text("#!/usr/bin/env bash\necho cur_ww\n")
    (compat_hooks / "ilink-warm-wait.sh.bak-old").write_text("#!/usr/bin/env bash\necho legacy_ww\n")
    monkeypatch.setattr(ilink_mod, "_atomic_write", orig_atomic)
    assert ilink_mod.cmd_rollback(script_path=str(cur_py)) == 1
    assert "ROLLBACK_FAILED:incompatible-contract" in capsys.readouterr().out
    assert "def cmd_queue" in cur_py.read_text()
    assert "queue commit-pending" in (compat_hooks / "ilink-watch.sh").read_text()


def test_health_never_reports_ok_without_owner_and_handles_optional_snapshot(ilink_mod, capsys):
    ilink_mod.save_session({"bot_token": "tok1", "login_at": int(time.time())})
    # No owner -> MUST be BAD (exit 2), never OK
    assert ilink_mod.cmd_health(offline=True) == 2
    out = capsys.readouterr().out
    assert "verdict: BAD" in out
    assert "optional shared-context.md" in out

    # With owner, offline mode passes cleanly and states network not verified
    ilink_mod.save_owner("ownerA")
    assert ilink_mod.cmd_health(offline=True) == 0
    out2 = capsys.readouterr().out
    assert "verdict: OK" in out2
    assert "network and token not verified" in out2

    # Online mode without cached context_token gives WARNINGS (not fake OK)
    assert ilink_mod.cmd_health(offline=False) == 1
    out3 = capsys.readouterr().out
    assert "verdict: WARNINGS" in out3


def test_watchdog_detects_heartbeat_and_business_stall(ilink_mod, capsys):
    state_dir = pathlib.Path(ilink_mod._hook_state_dir())
    state_dir.mkdir(parents=True, exist_ok=True)
    hb = state_dir / "ilink-heartbeat"
    hb.write_text("")

    # Fresh heartbeat & empty queue -> OK
    assert ilink_mod.cmd_watchdog(max_age_mins=30) == 0
    assert "WATCHDOG_OK" in capsys.readouterr().out

    # Fresh heartbeat BUT pending queue stuck > 30m -> WATCHDOG_ALERT (exit 1)
    pend = state_dir / "ilink-pending.json"
    pend.write_text(json.dumps({"msgs": [{"message_id": "1", "text": "hi"}]}))
    old = time.time() - 3600
    os.utime(pend, (old, old))
    assert ilink_mod.cmd_watchdog(max_age_mins=30) == 1
    wd_out = capsys.readouterr().out
    assert "WATCHDOG_ALERT:" in wd_out
    assert "pending msg(s) stuck" in wd_out

    # Clearing pending triggers WATCHDOG_RECOVERED
    pend.unlink()
    assert ilink_mod.cmd_watchdog(max_age_mins=30) == 0
    assert "WATCHDOG_RECOVERED" in capsys.readouterr().out


def test_rotate_chatlog_only_archives_past_months_with_0600(ilink_mod, capsys):
    ilink_mod._ensure_data_dirs()
    chatlog = pathlib.Path(ilink_mod.BRIDGE) / "chatlog.md"
    cur_ym = time.strftime("%Y-%m", time.localtime())
    chatlog.write_text(
        "[2024-01-10 10:00] 用户：旧消息\n"
        "多行续行\n"
        f"[{cur_ym}-01 12:00] 用户：当月消息\n"
        "[2099-12-01 12:00] 用户：未来日期不误归档\n"
    )
    assert ilink_mod.cmd_rotate_chatlog() == 0
    assert "ROTATE_OK:archived 2 line(s)" in capsys.readouterr().out
    arch = pathlib.Path(ilink_mod.BRIDGE) / "chatlog-2024-01.md"
    assert arch.exists()
    assert stat.S_IMODE(os.stat(arch).st_mode) == 0o600
    assert "多行续行" in arch.read_text()
    remaining = chatlog.read_text()
    assert "当月消息" in remaining
    assert "未来日期" in remaining


def test_warm_wait_ignores_dead_marker_and_protects_new_owner(tmp_path):
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    warm = state_dir / "ilink-warm.json"
    # Dead marker from 2 hours ago must NOT cause instant TOTAL_CAP
    warm.write_text(json.dumps({
        "since": int(time.time()) - 7200,
        "activity": int(time.time()) - 7200,
        "heartbeat": int(time.time()) - 7200,
        "until": int(time.time()) - 5400,
        "waiter_id": "dead-waiter",
    }))
    env = os.environ.copy()
    env.update({
        "ILINK_HOOK_STATE_DIR": str(state_dir),
        "ILINK_WARM_IDLE": "1",
        "ILINK_WARM_TOTAL": "60",
        "ILINK_WARM_POLL": "1",
    })
    proc = subprocess.run(
        ["bash", str(HOOK_DIR / "ilink-warm-wait.sh")],
        env=env, capture_output=True, text=True, timeout=15,
    )
    assert proc.returncode == 0
    assert proc.stdout.strip() == "IDLE_TIMEOUT"

    # ILINK_WARM_IDLE=0 cleanly disables warm wait
    env["ILINK_WARM_IDLE"] = "0"
    proc2 = subprocess.run(
        ["bash", str(HOOK_DIR / "ilink-warm-wait.sh")],
        env=env, capture_output=True, text=True, timeout=10,
    )
    assert proc2.returncode == 0
    assert proc2.stdout.strip() == "IDLE_TIMEOUT"


def test_watch_hook_cross_platform_dry_run_and_enqueue_commit(tmp_path):
    data_dir = tmp_path / "data"
    state_dir = tmp_path / "state"
    data_dir.mkdir(mode=0o700)
    state_dir.mkdir(mode=0o700)
    events_log = tmp_path / "events.log"
    runtime_sh = tmp_path / "runtime.sh"
    runtime_sh.write_text(
        f'log() {{ echo "LOG:$*" >> "{events_log}"; }}\n'
        f'silent() {{ echo "SILENT:$*" >> "{events_log}"; }}\n'
        f'wake() {{ echo "WAKE:$1:$2" >> "{events_log}"; }}\n'
    )
    # Create a tiny wrapper client that delegates queue/commit to real ilink.py
    # and stubs `poll` and `typing` offline.
    fake_client = tmp_path / "fake_client.py"
    fake_client.write_text(
        "import json, os, runpy, sys\n"
        f"REAL = {str(ILINK_PATH)!r}\n"
        "if len(sys.argv) > 1 and sys.argv[1] == 'poll':\n"
        "    print(json.dumps({'msgs': [{'message_id': 'm1', 'from_user_id': 'ownerA', 'kind': 'text', 'text': 'hi'}], "
        "'filtered': {'dropped': 0, 'senders': []}, 'commit': {'cursor': 'c9', 'ids': ['m1']}}))\n"
        "    sys.exit(0)\n"
        "if len(sys.argv) > 1 and sys.argv[1] == 'typing':\n"
        "    print('TYPING_OK')\n"
        "    sys.exit(0)\n"
        "sys.argv = [REAL] + sys.argv[1:]\n"
        "runpy.run_path(REAL, run_name='__main__')\n"
    )
    (data_dir / "session.json").write_text(json.dumps({"bot_token": "tok1", "cursor": "c0"}))
    (data_dir / "owner.json").write_text(json.dumps({"owner_id": "ownerA", "owner_ids": ["ownerA"]}))

    env = os.environ.copy()
    env.update({
        "HATCH_HOOK_RUNTIME": str(runtime_sh),
        "ILINK_DATA_DIR": str(data_dir),
        "ILINK_HOOK_STATE_DIR": str(state_dir),
        "ILINK_CLIENT": str(fake_client),
        "HATCH_HOOK_DRY_RUN": "1",
    })
    # 1) Dry run must NOT create heartbeat, pending, or advance cursor
    p_dry = subprocess.run(
        ["bash", str(HOOK_DIR / "ilink-watch.sh")],
        env=env, capture_output=True, text=True, timeout=20,
    )
    assert p_dry.returncode == 0, p_dry.stderr
    assert not (state_dir / "ilink-heartbeat").exists()
    assert not (state_dir / "ilink-pending.json").exists()
    assert json.loads((data_dir / "session.json").read_text())["cursor"] == "c0"

    # 2) Live run enqueues, commits cursor+seen, strips embedded commit, and wakes once
    env["HATCH_HOOK_DRY_RUN"] = "0"
    events_log.write_text("")
    p_live = subprocess.run(
        ["bash", str(HOOK_DIR / "ilink-watch.sh")],
        env=env, capture_output=True, text=True, timeout=20,
    )
    assert p_live.returncode == 0, p_live.stderr
    assert (state_dir / "ilink-heartbeat").exists()
    pend = json.loads((state_dir / "ilink-pending.json").read_text())
    assert len(pend["msgs"]) == 1
    assert "commit" not in pend
    assert json.loads((data_dir / "session.json").read_text())["cursor"] == "c9"
    assert "WAKE:new_wechat_messages:" in events_log.read_text()
