#!/usr/bin/env python3
"""iLink WeChat bot client (official Tencent protocol, no OpenClaw needed).

Usage:
  ilink.py qrcode              # get login QR, save image, print QR_CODE:<id>
  ilink.py status <qrcode>     # poll scan status once (JSON)
  ilink.py login <qrcode> [wait_secs]  # poll until confirmed (up to 300s), save token
  ilink.py bind [seconds] [--code <passphrase>]  # bounded owner-binding window (first valid sender wins + welcome)
  ilink.py poll [--timeout N]  # fetch new messages since cursor (JSON; two-phase: see commit)
  ilink.py commit              # commit a poll round (commit block via stdin): cursor + seen ids
  ilink.py queue <subcmd> ...  # locked queue ops: status|enqueue|commit-pending|claim|merge|renew|complete|recover
  ilink.py send <to> <ctx> <text> [--key <id>]  # send text reply (use - for stdin)
  ilink.py proactive <to> <text> [--key <id>]   # proactive push via cached context_token
  ilink.py typing <to> <start|stop>  # show/cancel the "typing..." indicator
  ilink.py send-image <to> <ctx> <path> [--key <id>]   # reply with an image
  ilink.py send-file <to> <ctx> <path> [--key <id>]    # reply with a file
  ilink.py send-video <to> <ctx> <path> [--key <id>]   # reply with a video
  ilink.py send-voice <to> <ctx> <path> <playtime_ms>   # voice msg (SILK@24k; NOTE: channel silently drops outbound voice)
  ilink.py proactive-image <to> <path>    # proactive image via cached ctx
  ilink.py proactive-file <to> <path>     # proactive file via cached ctx
  ilink.py health [--offline]  # self-check: auth, queue, last poll (exit 0 ok / 1 warn / 2 bad)
  ilink.py smoke-test [--no-send] [--to <owner>]  # end-to-end chain check: login probe, receive readiness, real text+image to owner, ledger (exit 0 ok / 1 fail)
  ilink.py watchdog [--max-age-mins N]  # dead-man's switch: hook heartbeat & backlog freshness (exit 0 fresh/recovered/disabled, 1 stale)
  ilink.py rotate-chatlog  # archive past-month chatlog.md lines into chatlog-YYYY-MM.md (exit 0)
  ilink.py rollback [--hook-dir <dir>]  # restore ilink.py (+ hook scripts) from newest .bak-* backup (exit 0 ok / 1 fail)
  ilink.py stats  # offline snapshot: today's exchanges/sends, ledger, quote cache, media, session, queue (exit 0)
  ilink.py preflight  # pre-login env check: Python, cryptography, network, jq, writable dirs (exit 0 ok / 1 fail)
  ilink.py version  # print local version & upstream baseline (exit 0)
  ilink.py proactive-video <to> <path>    # proactive video via cached ctx
  ilink.py proactive-voice <to> <path> <playtime_ms>   # proactive voice (dropped by channel, see send-voice)

  --key <id> is an idempotency key (prefer `.batch_key` from
  ilink-processing.json; for multi-bubble or media follow-ups append
  suffixes like `<batch_key>-2` or `<batch_key>-img1`):
  a second invocation with the same key prints SEND_ALREADY_SENT and
  does not call sendmessage again. A keyed send runs under an
  inter-process ledger lock and persists its intent (with a stable
  client_id) BEFORE calling sendmessage; only a confirmed success
  flips the entry to sent, and a retry reuses the same client_id, so
  the server's client_id dedupe covers the send-succeeded-but-
  unconfirmed window too. Legacy ledger entries without a status
  field (result 'ok') still count as sent. Every send attempt is also
  appended to send_audit.jsonl in the data dir (timestamp, direction,
  recipient, client_id, result, error type — never message text or
  tokens). A retry under the same key with different text delivers at
  most the first text — the deduped retry never re-delivers.
"""
import base64
import contextlib
from datetime import datetime
import functools
import http.client
import inspect
import io
import json
import os
import random
import re
import shutil
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

try:
    import fcntl
except ImportError:  # Windows has no fcntl: the ledger lock degrades
    fcntl = None  # to a no-op there (single-process use is unaffected).

BASE_URL = "https://ilinkai.weixin.qq.com"
# Data directory (session token, contacts cache, downloaded media).
# Override with the ILINK_DATA_DIR environment variable. Everything in here is
# PRIVATE (the session file is a login credential) — never commit it.
BRIDGE = os.environ.get(
    "ILINK_DATA_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"),
)
SESSION_FILE = os.path.join(BRIDGE, "session.json")
CONTACTS_FILE = os.path.join(BRIDGE, "contacts.json")  # from_user_id -> {context_token, updated_at}
CONTACTS_LOCK_FILE = os.path.join(BRIDGE, "contacts.lock")  # inter-process lock for contacts RMW
SEEN_FILE = os.path.join(BRIDGE, "seen_ids.json")  # delivered inbound message_ids (dedupe)
SEND_AUDIT_FILE = os.path.join(BRIDGE, "send_audit.jsonl")  # one JSON line per send attempt
SEND_LEDGER_FILE = os.path.join(BRIDGE, "send_ledger.json")  # idempotency key -> intent / successful send
SEND_LEDGER_LOCK_FILE = os.path.join(BRIDGE, "send_ledger.lock")  # inter-process lock for keyed sends
SEND_AUDIT_CAP = 1000  # audit lines kept; older lines are trimmed on write
SEND_LEDGER_TTL = 86400  # ledger entries older than this are pruned on write
DELIVERY_PENDING_FILE = os.path.join(BRIDGE, "delivery_pending.json")  # message_id -> {to, client_id, at, kind}: sent, echo not yet seen
DELIVERY_PENDING_LOCK_FILE = os.path.join(BRIDGE, "delivery_pending.lock")
DELIVERY_ECHO_TIMEOUT = 120  # seconds without an echo before a sent message is reported no_echo
DELIVERY_PENDING_CAP = 200  # entries kept; oldest pruned first on write
QUOTE_CACHE_FILE = os.path.join(BRIDGE, "quote_cache.json")  # msg_id -> quoted original {text, kind, from, at, media_path?}; plus svr_id -> msg_id
QUOTE_CACHE_LOCK_FILE = os.path.join(BRIDGE, "quote_cache.lock")  # inter-process lock for cache read-modify-write
QUOTE_CACHE_TTL = 30 * 86400  # quoted originals older than this are pruned on write (mirrors official text retention)
QUOTE_CACHE_CAP = 10000  # entries kept; oldest pruned first on write (mirrors official per-account cap)
CHATLOG_LOCK_FILE = os.path.join(BRIDGE, "chatlog.lock")
MEDIA_MAX_BYTES = 100 * 1024 * 1024  # media sends/downloads refuse above this size
MEDIA_DOWNLOAD_BUDGET_SECS = max(10, int(os.environ.get("ILINK_MEDIA_TIMEOUT", "45") or 45))
MEDIA_DIR = os.path.join(BRIDGE, "media")
CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c"
TRUSTED_HOST_SUFFIXES = (".weixin.qq.com", ".qq.com", ".wechat.com")
TRUSTED_EXACT_HOSTS = {"ilinkai.weixin.qq.com", "novac2c.cdn.weixin.qq.com"}


def _ensure_private_dir(path):
    """Create a private directory (0700) without loosening existing permissions."""
    if not path:
        return
    created = not os.path.exists(path)
    os.makedirs(path, mode=0o700, exist_ok=True)
    if created:
        try:
            os.chmod(path, 0o700)
        except OSError:
            pass


def _ensure_data_dirs():
    _ensure_private_dir(BRIDGE)
    _ensure_private_dir(MEDIA_DIR)


def _is_trusted_url(url):
    """Allow only HTTPS URLs targeting Tencent/WeChat domains (plus any explicit
    operator override in ILINK_EXTRA_TRUSTED_HOSTS)."""
    try:
        parsed = urllib.parse.urlparse(url)
    except Exception:
        return False
    if parsed.scheme != "https":
        return False
    host = (parsed.hostname or "").lower().rstrip(".")
    if not host:
        return False
    extra = {
        h.strip().lower().rstrip(".")
        for h in os.environ.get("ILINK_EXTRA_TRUSTED_HOSTS", "").split(",")
        if h.strip()
    }
    if host in TRUSTED_EXACT_HOSTS or host in extra:
        return True
    return any(host.endswith(sfx) for sfx in TRUSTED_HOST_SUFFIXES)


def _validate_trusted_url(url, purpose="request"):
    if not _is_trusted_url(url):
        raise ValueError(f"untrusted {purpose} URL: {str(url)[:120]}")
    return url


def _sanitize_media_ext(raw_ext):
    cleaned = re.sub(r"[^a-zA-Z0-9]", "", str(raw_ext or ""))[:8].lower()
    return cleaned or "bin"


@contextlib.contextmanager
def _file_lock(lock_path, best_effort=False):
    """Short-lived exclusive fcntl lock. No-op on platforms without fcntl."""
    fd = None
    if fcntl is not None:
        try:
            parent = os.path.dirname(lock_path)
            if parent:
                _ensure_private_dir(parent) if os.path.abspath(parent) in (
                    os.path.abspath(BRIDGE), os.path.abspath(MEDIA_DIR)
                ) else os.makedirs(parent, exist_ok=True)
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
        except Exception:
            if fd is not None:
                with contextlib.suppress(OSError):
                    os.close(fd)
                fd = None
            if not best_effort:
                raise
    try:
        yield
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

# MessageItemType: TEXT=1, IMAGE=2, VOICE=3, FILE=4, VIDEO=5
ITEM_TYPE_NAMES = {1: "text", 2: "image", 3: "voice", 4: "file", 5: "video"}
ITEM_KEY = {2: "image_item", 3: "voice_item", 4: "file_item", 5: "video_item"}


def _aes_ecb_decrypt(ciphertext: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives.padding import PKCS7
    cipher = Cipher(algorithms.AES(key), modes.ECB())
    dec = cipher.decryptor()
    padded = dec.update(ciphertext) + dec.finalize()
    unpadder = PKCS7(128).unpadder()
    return unpadder.update(padded) + unpadder.finalize()


def _parse_aes_key(aes_key_b64: str) -> bytes:
    raw = base64.b64decode(aes_key_b64)
    if len(raw) == 16:
        return raw
    if len(raw) == 32:
        try:
            return bytes.fromhex(raw.decode("ascii"))
        except ValueError:
            pass
    raise ValueError(f"bad aes_key length: {len(raw)}")


class _MediaTooLarge(Exception):
    pass


class _TokenExpiredError(Exception):
    pass


def _http_get_range(url, start=0, timeout=20, max_bytes=MEDIA_MAX_BYTES, deadline=None):
    """GET url, optionally resuming from byte offset `start`, with bounded
    chunked reads AND absolute monotonic deadline enforcement so slow streams
    cannot outlive the outer poll timeout.
    Returns (status, data, total_len_or_None, complete_bool, range_start_or_None)."""
    _validate_trusted_url(url, purpose="media download")
    eff_timeout = timeout
    if deadline is not None:
        rem = deadline - time.monotonic()
        if rem <= 0:
            return 200, b"", None, False, None
        eff_timeout = min(timeout, rem)
    req_headers = {"User-Agent": "Mozilla/5.0"}
    if start:
        req_headers["Range"] = f"bytes={start}-"
    req = urllib.request.Request(url, headers=req_headers)
    with urllib.request.urlopen(req, timeout=eff_timeout) as r:
        status = r.status
        total = None
        range_start = None
        cr = r.headers.get("Content-Range")  # e.g. "bytes 100-99183/99184"
        if cr:
            m = re.match(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", cr.strip())
            if m:
                range_start = int(m.group(1))
                if m.group(3) != "*":
                    total = int(m.group(3))
        if total is None:
            cl = r.headers.get("Content-Length")
            if cl:
                try:
                    if status == 206:
                        if range_start is not None:
                            total = None
                        else:
                            total = int(cl) + start
                    else:
                        total = int(cl)
                except ValueError:
                    pass
        if total is not None and total > max_bytes:
            raise _MediaTooLarge(f"{total}>{max_bytes}")
        effective_start = start if status == 206 else 0
        budget = max(0, max_bytes - effective_start)
        chunks = bytearray()
        complete = True
        try:
            while True:
                if deadline is not None:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        complete = False
                        break
                    # Tighten underlying socket timeout if accessible so a
                    # stalled read cannot overshoot the shared deadline.
                    raw_sock = getattr(getattr(r, "fp", None), "raw", None)
                    sock = getattr(raw_sock, "_sock", None)
                    if sock is not None and hasattr(sock, "settimeout"):
                        with contextlib.suppress(Exception):
                            sock.settimeout(max(0.5, min(eff_timeout, rem)))
                to_read = min(65536, budget - len(chunks) + 1)
                block = r.read(to_read)
                if not block:
                    break
                chunks.extend(block)
                if effective_start + len(chunks) > max_bytes:
                    raise _MediaTooLarge(f"{effective_start + len(chunks)}>{max_bytes}")
        except http.client.IncompleteRead as e:
            if e.partial:
                if effective_start + len(chunks) + len(e.partial) > max_bytes:
                    raise _MediaTooLarge(f"{effective_start + len(chunks) + len(e.partial)}>{max_bytes}")
                chunks.extend(e.partial)
            complete = False
        except TimeoutError:
            complete = False
        return status, bytes(chunks), total, complete, range_start


def download_media_item(item: dict, item_type: int, deadline=None):
    """Download + AES-ECB decrypt an IMAGE/VOICE/FILE/VIDEO item. Returns saved path or None.
    Respects both per-item MEDIA_DOWNLOAD_BUDGET_SECS and an optional shared
    poll-level monotonic `deadline` so multi-attachment batches never exceed
    the outer hook timeout."""
    key = ITEM_KEY.get(item_type)
    if not key:
        return None
    sub = item.get(key) or {}
    media = sub.get("media") or {}
    aes_key_b64 = media.get("aes_key")
    if not aes_key_b64:
        aes_hex = sub.get("aeskey")
        if aes_hex:
            aes_key_b64 = base64.b64encode(bytes.fromhex(aes_hex)).decode("ascii")
    if not aes_key_b64:
        print("MEDIA_ERROR:no aes_key", file=sys.stderr, flush=True)
        return None
    aes_key = _parse_aes_key(aes_key_b64)
    full_url = media.get("full_url")
    eqp = media.get("encrypt_query_param")
    if full_url:
        try:
            url = _validate_trusted_url(full_url, purpose="media download")
        except ValueError as e:
            print(f"MEDIA_ERROR:{e}", file=sys.stderr, flush=True)
            return None
    elif eqp:
        url = f"{CDN_BASE_URL}/download?encrypted_query_param={urllib.parse.quote(eqp, safe='')}"
    else:
        print("MEDIA_ERROR:no download url", file=sys.stderr, flush=True)
        return None
    ciphertext = bytearray()
    total = None
    last_err = "no attempt"
    local_deadline = time.monotonic() + MEDIA_DOWNLOAD_BUDGET_SECS
    eff_deadline = min(local_deadline, deadline) if deadline is not None else local_deadline
    for attempt in range(6):
        remaining = eff_deadline - time.monotonic()
        if remaining < 2.0:
            last_err = "timeout budget exhausted"
            break
        req_timeout = min(20.0, remaining)
        try:
            try:
                res = _http_get_range(
                    url, start=len(ciphertext), timeout=req_timeout,
                    max_bytes=MEDIA_MAX_BYTES, deadline=eff_deadline,
                )
            except TypeError:
                # Backward-compatibility with mocks that don't accept `deadline`
                res = _http_get_range(
                    url, start=len(ciphertext), timeout=req_timeout,
                    max_bytes=MEDIA_MAX_BYTES,
                )
            if len(res) == 4:
                status, chunk, resp_total, complete = res
                range_start = len(ciphertext) if status == 206 else 0
            else:
                status, chunk, resp_total, complete, range_start = res
        except _MediaTooLarge as e:
            print(f"MEDIA_ERROR:too large {e}", file=sys.stderr, flush=True)
            return None
        except Exception as e:
            last_err = f"{type(e).__name__}:{str(e)[:100]}"
            rem_after = eff_deadline - time.monotonic()
            if rem_after <= 2.0:
                break
            sleep_s = min(2 * (attempt + 1), max(0.0, rem_after - 1.5))
            if sleep_s > 0:
                time.sleep(sleep_s)
            continue
        if resp_total is not None:
            if resp_total > MEDIA_MAX_BYTES:
                print(f"MEDIA_ERROR:too large {resp_total}>{MEDIA_MAX_BYTES}",
                      file=sys.stderr, flush=True)
                return None
            if total is None:
                total = resp_total
            elif total != resp_total:
                last_err = f"total length mismatch {resp_total}!={total}"
                break
        if status == 206 and len(ciphertext):
            if range_start is not None and range_start != len(ciphertext):
                last_err = f"range offset mismatch {range_start}!={len(ciphertext)}"
                break
            if not chunk:
                last_err = f"empty 206 segment at {len(ciphertext)}/{total}"
                break
            ciphertext.extend(chunk)
        else:
            ciphertext = bytearray(chunk)
        if len(ciphertext) > MEDIA_MAX_BYTES:
            print(f"MEDIA_ERROR:too large {len(ciphertext)}>{MEDIA_MAX_BYTES}",
                  file=sys.stderr, flush=True)
            return None
        last_err = "ok" if complete else f"short read {len(ciphertext)}/{total}"
        if total is not None:
            if len(ciphertext) >= total:
                break
            if status == 206 and complete:
                continue
        elif complete and ciphertext:
            break
        rem_after = eff_deadline - time.monotonic()
        if rem_after <= 2.0:
            break
        sleep_s = min(2 * (attempt + 1), max(0.0, rem_after - 1.5))
        if sleep_s > 0:
            time.sleep(sleep_s)
    if total is not None and len(ciphertext) < total:
        print(f"MEDIA_ERROR:incomplete after retries {len(ciphertext)}/{total} last={last_err}",
              file=sys.stderr, flush=True)
        return None
    if not ciphertext:
        print(f"MEDIA_ERROR:empty download last={last_err}", file=sys.stderr, flush=True)
        return None
    plaintext = _aes_ecb_decrypt(bytes(ciphertext), aes_key)
    ext = {2: "jpg", 3: "silk", 4: "bin", 5: "mp4"}.get(item_type, "bin")
    if item_type == 4:
        fname = sub.get("file_name") or ""
        if "." in fname:
            ext = _sanitize_media_ext(fname.rsplit(".", 1)[-1])
    _ensure_data_dirs()
    path = os.path.join(MEDIA_DIR, f"{int(time.time())}_{random.randint(0, 0xFFFFFF):06x}.{ext}")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(plaintext)
    return path


MEDIA_PRUNE_MAX_AGE_DAYS = 30  # align with QUOTE_CACHE_TTL: a quoted
# original expires from the cache after the same window
MEDIA_PRUNE_MAX_TOTAL_BYTES = 500 * 1024 * 1024


def _queue_referenced_media_paths():
    """Media paths still referenced in pending/processing hook queues."""
    state_dir = _hook_state_dir()
    paths = set()
    for name in ("ilink-pending.json", "ilink-processing.json"):
        qpath = os.path.join(state_dir, name)
        st, data = _json_file_state(qpath, expected_type=dict)
        if st != "ok":
            continue
        for m in data.get("msgs") or []:
            if not isinstance(m, dict):
                continue
            for field in ("media_path", "quoted_media_path"):
                p = m.get(field)
                if p:
                    paths.add(os.path.abspath(str(p)))
    return paths, {os.path.basename(p) for p in paths}


def _quote_referenced_media_paths():
    """(absolute paths, basenames) still referenced by the quote cache.
    Returns None when quote cache exists and is corrupt so pruning can abort safely."""
    st, data = _json_file_state(QUOTE_CACHE_FILE, expected_type=dict)
    if st == "corrupt":
        return None
    if st == "missing":
        return set(), set()
    by_id = data.get("by_id") if isinstance(data.get("by_id"), dict) else {}
    paths = set()
    for ent in by_id.values():
        p = (ent or {}).get("media_path") if isinstance(ent, dict) else None
        if p:
            paths.add(os.path.abspath(p))
    return paths, {os.path.basename(p) for p in paths}


def cmd_prune_media(max_age_days=MEDIA_PRUNE_MAX_AGE_DAYS,
                    max_total_bytes=MEDIA_PRUNE_MAX_TOTAL_BYTES,
                    dry_run=False):
    """Delete downloaded media older than max_age_days, then oldest-first
    down to max_total_bytes. Files still referenced by the quote cache or
    active pending/processing queues are exempt from both passes. Aborts
    safely if quote_cache.json is corrupt so live references cannot be lost."""
    if max_age_days < 0 or max_total_bytes < 0:
        print("PRUNE_ERROR:invalid limits", file=sys.stderr)
        return 2
    now = int(time.time())
    cutoff = now - max_age_days * 86400
    qref = _quote_referenced_media_paths()
    if qref is None:
        print("PRUNE_ABORTED:quote_cache_corrupt")
        return 1
    ref_paths, ref_names = qref
    q_paths, q_names = _queue_referenced_media_paths()
    ref_paths |= q_paths
    ref_names |= q_names
    try:
        names = os.listdir(MEDIA_DIR)
    except FileNotFoundError:
        print("PRUNE_OK deleted=0 freed=0 skipped=0")
        return 0
    files = []
    skipped = 0
    for name in names:
        path = os.path.join(MEDIA_DIR, name)
        try:
            if os.path.islink(path):
                skipped += 1
                continue
            st = os.stat(path)
        except OSError:
            skipped += 1
            continue
        if not os.path.isfile(path):
            continue
        files.append({"path": path, "mtime": int(st.st_mtime),
                      "size": st.st_size})

    def _exempt(f):
        return (os.path.abspath(f["path"]) in ref_paths
                or os.path.basename(f["path"]) in ref_names)

    def _try_remove(f):
        if dry_run:
            return True
        try:
            os.remove(f["path"])
        except OSError:
            return False
        return True

    deleted = 0
    freed = 0
    kept = []
    for f in files:
        if f["mtime"] < cutoff and not _exempt(f):
            if _try_remove(f):
                deleted += 1
                freed += f["size"]
            else:
                skipped += 1
                kept.append(f)
        else:
            kept.append(f)
    total = sum(f["size"] for f in kept)
    if total > max_total_bytes:
        for f in sorted(kept, key=lambda x: x["mtime"]):
            if total <= max_total_bytes:
                break
            if _exempt(f):
                continue
            if _try_remove(f):
                deleted += 1
                freed += f["size"]
                total -= f["size"]
            else:
                skipped += 1
    print(f"{'PRUNE_DRY_RUN' if dry_run else 'PRUNE_OK'} "
          f"deleted={deleted} freed={freed} skipped={skipped}")
    return 0


# --- Version (no self-update, by design) ------------------------------------
# This package never downloads or replaces its own code. There is no
# version-check phone-home and no update-to: updates are manual.
VERSION = "1.4.0-shenfu.1"
UPSTREAM_VERSION = "1.4.0"
UPSTREAM_COMMIT = "30110b9"
# iLink protocol channel version declared to the server.
CHANNEL_VERSION = "2.4.10"
HOOK_SCRIPT_FILES = ("ilink-watch.sh", "ilink-warm-wait.sh")
# Watchdog default: the hook runs every ~5s, so a heartbeat older than
# 30 minutes means ~360 missed runs — a near-zero false-positive
# signal, checked by a 15-minute cron/hook.
WATCHDOG_MAX_AGE_MINS = 30


def _atomic_write(path, writer, mode=0o600):
    """Atomically replace path with writer(f) output.

    Creates the temp file with the target mode up front via os.open (no
    brief 0644 exposure window) and removes the temp file on error."""
    parent = os.path.dirname(path)
    if parent:
        if os.path.abspath(parent) in (os.path.abspath(BRIDGE), os.path.abspath(MEDIA_DIR)):
            _ensure_private_dir(parent)
        else:
            os.makedirs(parent, exist_ok=True)
    tmp = f"{path}.tmp-{os.getpid()}-{threading.get_ident()}"
    file_mode = mode if mode is not None else 0o644
    fd = None
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, file_mode)
        with os.fdopen(fd, "w") as f:
            fd = None
            writer(f)
            f.flush()
        if mode is not None:
            os.chmod(tmp, mode)
        os.replace(tmp, path)
    except Exception:
        if fd is not None:
            with contextlib.suppress(OSError):
                os.close(fd)
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def _json_file_state(path, expected_type=None):
    """Return ('missing', None) | ('ok', data) | ('corrupt', reason).
    Distinguishes missing from unreadable/malformed and optionally enforces
    the top-level JSON type (e.g. dict or list)."""
    if not os.path.exists(path):
        return "missing", None
    try:
        with open(path) as f:
            data = json.load(f)
    except (OSError, ValueError) as e:
        return "corrupt", str(e)
    if expected_type is not None and not isinstance(data, expected_type):
        return "corrupt", f"expected {expected_type.__name__}, got {type(data).__name__}"
    return "ok", data


def _json_file_readable(path, expected_type=None):
    """True when the file is missing (fresh deploy) or parses as JSON
    (and matches expected_type when provided)."""
    st, _ = _json_file_state(path, expected_type=expected_type)
    return st != "corrupt"



def cmd_version():
    print(f"ilink {VERSION} (upstream {UPSTREAM_VERSION}@{UPSTREAM_COMMIT})")
    return 0


def _manual_update_notice():
    print("MANUAL_UPDATE_ONLY: this package does not download code. "
          "Pull the new release yourself, re-read SECURITY.md, "
          "audit the diff, then redeploy.")
    return 2


def cmd_version_check(notify=False):
    return _manual_update_notice()


def cmd_update_to(tag, hook_dir=None, script_path=None):
    return _manual_update_notice()


def cmd_subscribe(owner_id):
    print("SUBSCRIBE_DISABLED: update notices were removed; "
          "updates are manual (see SECURITY.md).")
    return 0


def cmd_unsubscribe(owner_id):
    print("UNSUBSCRIBE_OK")
    return 0


# --- Quote cache ------------------------------------------------------------
# Why this exists: when the user quotes a message, the server's ref_msg
# carries only the quoted message's id (full quotes) or id plus a
# partial_text fragment (selective quotes) — never the original text.
# Restoring the original therefore needs a local id -> text cache.
# Sources: (1) poll records every inbound owner message and every bot
# message echoed back in getupdates; (2) send/proactive/media record
# their server message_id on confirmed success, so a reply is quotable
# even before the next poll echoes it back.
#
# Deliberately NOT fail-closed like the send ledger: a lost or corrupt
# cache only costs a future quote resolution (the worker sees the new
# text without its quoted original) — it can never cause a duplicate
# send — so a corrupt cache degrades to empty with a stderr warning
# instead of aborting poll or send.

def _load_quote_cache():
    """Return {"by_id": {...}, "by_svr": {...}}. Missing or corrupt
    files read as empty (see above for why this degrades instead of
    failing closed)."""
    try:
        with open(QUOTE_CACHE_FILE) as f:
            data = json.load(f)
    except FileNotFoundError:
        return {"by_id": {}, "by_svr": {}}
    except (OSError, ValueError) as e:
        print(f"WARNING: corrupt quote cache {QUOTE_CACHE_FILE}: {e}; "
              f"treating as empty", file=sys.stderr, flush=True)
        return {"by_id": {}, "by_svr": {}}
    if not isinstance(data, dict):
        print(f"WARNING: quote cache {QUOTE_CACHE_FILE} is not an object; "
              f"treating as empty", file=sys.stderr, flush=True)
        return {"by_id": {}, "by_svr": {}}
    by_id = data.get("by_id") if isinstance(data.get("by_id"), dict) else {}
    by_svr = data.get("by_svr") if isinstance(data.get("by_svr"), dict) else {}
    return {"by_id": by_id, "by_svr": by_svr}


def _trim_quote_cache(cache):
    """Drop expired entries, then oldest-first down to the cap, then
    drop svr mappings that no longer point at a live entry."""
    now = int(time.time())
    by_id = cache["by_id"]
    for mid in [m for m, e in by_id.items()
                if now - int(e.get("at", 0) or 0) > QUOTE_CACHE_TTL]:
        del by_id[mid]
    if len(by_id) > QUOTE_CACHE_CAP:
        ordered = sorted(by_id.items(), key=lambda kv: kv[1].get("at", 0))
        for mid, _ in ordered[:len(by_id) - QUOTE_CACHE_CAP]:
            del by_id[mid]
    cache["by_svr"] = {s: m for s, m in cache["by_svr"].items()
                       if m in by_id}


def _save_quote_cache(cache):
    _trim_quote_cache(cache)
    _atomic_write(QUOTE_CACHE_FILE,
                  lambda f: json.dump(cache, f, ensure_ascii=False))


def _quote_cache_upsert(entries, svr_map=None, preserve_richer=False):
    """Merge entries into the quote cache. Best-effort: never raises,
    so a cache failure cannot change a poll/send outcome. When preserve_richer
    is True (e.g. bot echoes), an existing entry that already holds a
    media_path or richer text is not downgraded by a generic descriptor."""
    if not entries and not svr_map:
        return
    try:
        with _file_lock(QUOTE_CACHE_LOCK_FILE, best_effort=True):
            st, _ = _json_file_state(QUOTE_CACHE_FILE, expected_type=dict)
            if st == "corrupt":
                print(f"WARNING: skipping quote cache save because {QUOTE_CACHE_FILE} is corrupt",
                      file=sys.stderr, flush=True)
                return
            cache = _load_quote_cache()
            for mid, ent in (entries or {}).items():
                if preserve_richer and mid in cache["by_id"]:
                    existing = cache["by_id"].get(mid) or {}
                    if existing.get("media_path") and not ent.get("media_path"):
                        continue
                    if existing.get("text") and ent.get("text", "").startswith("[") and ent.get("text", "").endswith("]"):
                        continue
                cache["by_id"][mid] = ent
            if svr_map:
                cache["by_svr"].update(svr_map)
            _save_quote_cache(cache)
    except Exception as e:
        print(f"WARNING: quote cache upsert failed: {e}",
              file=sys.stderr, flush=True)


def _quote_media_descriptor(t, item):
    if t == 2:
        return "[图片]"
    if t == 4:
        name = (item.get("file_item") or {}).get("file_name", "")
        return f"[文件：{name}]" if name else "[文件]"
    if t == 5:
        return "[视频]"
    return ""


def _quote_resolve(loaded, pending_entries, pending_svr, ref_msg):
    """Resolve a raw ref_msg against the loaded cache plus entries cached
    earlier in this same poll batch. Expired entries (> QUOTE_CACHE_TTL) are
    ignored on read."""
    if not isinstance(ref_msg, dict):
        return None, None
    ref_item = ref_msg.get("message_item") or {}
    target = ref_item.get("msg_id") or ref_msg.get("msg_id")
    if not target and ref_msg.get("svr_id"):
        svr = str(ref_msg["svr_id"])
        target = (pending_svr or {}).get(svr) or \
            (loaded.get("by_svr") or {}).get(svr)
    entry = None
    if target:
        cand = (pending_entries or {}).get(str(target)) or \
            (loaded.get("by_id") or {}).get(str(target))
        if isinstance(cand, dict):
            try:
                age = int(time.time()) - int(cand.get("at", 0) or 0)
            except (TypeError, ValueError):
                age = 0
            if age <= QUOTE_CACHE_TTL:
                entry = cand
    fragment = None
    partial = ref_msg.get("partial_text") or {}
    start, end = partial.get("start"), partial.get("end")
    if start or end:
        fragment = {"start": start, "end": end}
    return entry, fragment


# --- Inbound dedupe ---------------------------------------------------------
# getupdates occasionally redelivers the same message (e.g. a response lost
# after the cursor advanced). Processing one message_id twice means the
# user gets two replies. poll is the only inbound path, so filter here and
# both drivers (hook and daemon) are protected. An id is recorded as seen
# when poll returns it — the same semantics as the cursor advancing
# (delivered = returned by poll). Messages without a message_id cannot be
# deduped and pass through.
SEEN_CAP = 500  # keep the most recent 500 ids; older ones roll off

def load_seen():
    st, data = _json_file_state(SEEN_FILE, expected_type=list)
    if st == "corrupt":
        print(f"WARNING: corrupt seen file {SEEN_FILE}: {data}; treating as empty",
              file=sys.stderr, flush=True)
        return []
    return data if st == "ok" else []


def save_seen(ids, keep=SEEN_CAP):
    """Persist seen ids, keeping at most `keep` (default SEEN_CAP)."""
    _ensure_data_dirs()
    _atomic_write(SEEN_FILE, lambda f: json.dump(ids[-keep:], f))


def load_contacts():
    """Contacts cache: from_user_id -> {context_token, updated_at, typing_ticket, ...}.
    Missing or corrupt file degrades to {} with a stderr warning on corruption."""
    st, data = _json_file_state(CONTACTS_FILE, expected_type=dict)
    if st == "corrupt":
        print(f"WARNING: corrupt contacts file {CONTACTS_FILE}: {data}; treating as empty",
              file=sys.stderr, flush=True)
        return {}
    return data if st == "ok" else {}


def save_contacts(contacts):
    _ensure_data_dirs()
    _atomic_write(CONTACTS_FILE,
                  lambda f: json.dump(contacts, f, ensure_ascii=False))


def _update_contacts(updates):
    """Locked per-user field-level merge into contacts.json.
    Never overwrites a corrupt contacts file or clobbers unrelated fields
    (such as typing_ticket vs context_token across poll/typing)."""
    if not updates:
        return True
    with _file_lock(CONTACTS_LOCK_FILE, best_effort=True):
        st, current = _json_file_state(CONTACTS_FILE, expected_type=dict)
        if st == "corrupt":
            print(f"WARNING: skipping contacts save because {CONTACTS_FILE} is corrupt",
                  file=sys.stderr, flush=True)
            return False
        contacts = dict(current) if st == "ok" else {}
        changed = False
        for uid, fields in updates.items():
            if not uid or not isinstance(fields, dict):
                continue
            existing = contacts.get(uid)
            ent = dict(existing) if isinstance(existing, dict) else {}
            before = dict(ent)
            ent.update(fields)
            if ent != before or uid not in contacts:
                contacts[uid] = ent
                changed = True
        if changed:
            save_contacts(contacts)
        return True


def filter_seen(raw_msgs):
    """Split raw msgs into (kept, new_ids) by message_id — READ ONLY."""
    seen_set = set(load_seen())
    kept, new_ids = [], []
    for m in raw_msgs:
        mid = m.get("message_id")
        if mid is not None:
            mid = str(mid)
            if mid in seen_set:
                continue
            seen_set.add(mid)
            new_ids.append(mid)
        kept.append(m)
    return kept, new_ids


def mark_seen(ids):
    """Persist message ids as delivered. Returns True if persisted or no-op,
    False if seen_ids.json is corrupt and cannot be updated safely."""
    if not ids:
        return True
    st, current = _json_file_state(SEEN_FILE, expected_type=list)
    if st == "corrupt":
        print(f"WARNING: corrupt seen file {SEEN_FILE}: {current}; refusing to overwrite",
              file=sys.stderr, flush=True)
        return False
    seen = list(current) if st == "ok" else []
    have = set(seen)
    added = []
    for x in ids:
        s = str(x)
        if s not in have:
            have.add(s)
            added.append(s)
    if added:
        save_seen(seen + added, keep=max(SEEN_CAP, len(ids)))
    return True


def load_owner_state():
    """Return (state, owner_ids_set, raw_dict):
    state in {'missing', 'corrupt', 'empty', 'ok'}.
    Allows callers like poll/health/bind to fail closed when owner.json is
    missing, empty, or corrupt instead of misclassifying owner messages."""
    path = _owner_path()
    st, data = _json_file_state(path, expected_type=dict)
    if st == "missing":
        return "missing", set(), {}
    if st == "corrupt":
        return "corrupt", set(), {}
    raw_list = data.get("owner_ids")
    if raw_list is not None and not isinstance(raw_list, list):
        return "corrupt", set(), {}
    ids = list(raw_list or [])
    if data.get("owner_id"):
        ids.append(data["owner_id"])
    clean = {str(i) for i in ids if i}
    if not clean:
        return "empty", set(), data
    return "ok", clean, data


def load_owner_ids():
    """The owner allowlist: owner.json's `owner_ids`, falling back to `owner_id`."""
    _, ids, _ = load_owner_state()
    return ids


def note_unknown_sender(from_id):
    """Record a sender the allowlist turned away, in unknown_senders.json."""
    path = os.path.join(BRIDGE, "unknown_senders.json")
    st, current = _json_file_state(path, expected_type=dict)
    if st == "corrupt":
        return
    book = dict(current) if st == "ok" else {}
    now = int(time.time())
    ent = book.get(from_id)
    if not isinstance(ent, dict):
        ent = {"first_seen": now, "count": 0}
    else:
        ent = dict(ent)
    ent["last_seen"] = now
    ent["count"] = int(ent.get("count", 0) or 0) + 1
    book[from_id] = ent
    if len(book) > 100:
        book = dict(sorted(book.items(),
                           key=lambda kv: kv[1].get("last_seen", 0))[-100:])
    _atomic_write(path, lambda f: json.dump(book, f))


# --- First-owner binding ----------------------------------------------------
BIND_DEFAULT_SECONDS = 600
WELCOME_MESSAGES = [
    "欢迎使用 WeChat iLink Muse Bridge！",
    "绑定成功，当前微信账号已设为 Owner。今后只有 Owner 以及在主聊天手动批准的账号可以与我对话。",
    "现在可以直接在这里发文字、图片、文件或语音消息了。",
]


def _owner_path():
    return os.path.join(BRIDGE, "owner.json")


def _bind_state_path():
    return os.path.join(BRIDGE, "bind_state.json")


def _bind_lock_path():
    return os.path.join(BRIDGE, "bind.lock")


def _save_json_atomic(path, data):
    _atomic_write(path, lambda f: json.dump(data, f, ensure_ascii=False))


def save_owner(owner_id):
    """Save owner.json preserving any existing unknown fields if valid."""
    path = _owner_path()
    st, current = _json_file_state(path, expected_type=dict)
    payload = dict(current) if st == "ok" else {}
    ids = [str(i) for i in (payload.get("owner_ids") or []) if i]
    if str(owner_id) not in ids:
        ids.insert(0, str(owner_id))
    payload["owner_id"] = str(owner_id)
    payload["owner_ids"] = ids
    _save_json_atomic(path, payload)


def load_bind_state():
    st, data = _json_file_state(_bind_state_path(), expected_type=dict)
    return data if st == "ok" else {}


def save_bind_state(state):
    _save_json_atomic(_bind_state_path(), state)


def clear_bind_state():
    try:
        os.remove(_bind_state_path())
    except FileNotFoundError:
        pass


def _bind_lock_token():
    return f"{os.getpid()}-{random.randint(0, 0xFFFFFFFF):08x}"


def _acquire_bind_lock():
    """Single-window lock: prefers fcntl.flock (auto-released by OS on crash,
    avoiding 900s stale lock wait) and falls back to O_EXCL PID lock where
    fcntl is unavailable."""
    path = _bind_lock_path()
    _ensure_data_dirs()
    if fcntl is not None:
        fd = None
        try:
            fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            token = _bind_lock_token()
            os.ftruncate(fd, 0)
            os.write(fd, json.dumps(
                {"pid": os.getpid(), "token": token,
                 "started_at": int(time.time())}).encode())
            return ("flock", fd, token)
        except BlockingIOError:
            if fd is not None:
                with contextlib.suppress(OSError):
                    os.close(fd)
            return None
        except OSError:
            if fd is not None:
                with contextlib.suppress(OSError):
                    os.close(fd)
            return None
    for _ in range(2):
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            try:
                if time.time() - os.path.getmtime(path) > 900:
                    try:
                        with open(path) as f:
                            old = json.load(f)
                        pid = old.get("pid")
                    except Exception:
                        pid = None
                    alive = False
                    if pid:
                        try:
                            os.kill(pid, 0)
                            alive = True
                        except OSError:
                            alive = False
                    if not alive:
                        os.remove(path)
                        continue
            except FileNotFoundError:
                continue
            return None
        token = _bind_lock_token()
        os.write(fd, json.dumps(
            {"pid": os.getpid(), "token": token,
             "started_at": int(time.time())}).encode())
        return (fd, token)
    return None


def _release_bind_lock(lock):
    """Release a lock from _acquire_bind_lock."""
    if isinstance(lock, tuple) and len(lock) == 3 and lock[0] == "flock":
        _, fd, _ = lock
        try:
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
        except Exception:
            pass
        with contextlib.suppress(Exception):
            os.close(fd)
        return
    if isinstance(lock, tuple):
        fd, token = lock
    else:
        fd, token = lock, None
    try:
        os.close(fd)
    except Exception:
        pass
    try:
        if token is not None:
            with open(_bind_lock_path()) as f:
                current = json.load(f)
            if current.get("token") != token:
                return
        os.remove(_bind_lock_path())
    except (FileNotFoundError, ValueError, OSError):
        pass


def _send_welcome_segment(to_user_id, context_token, text, token, client_id):
    """Send one welcome bubble. Network failures retry once with the SAME
    client_id (same rule as cmd_send); application failures do not retry."""
    for attempt in (1, 2):
        try:
            data = _send_raw(to_user_id, context_token, text, token,
                             client_id=client_id)
        except Exception as e:
            if attempt == 1:
                time.sleep(1)
                continue
            print(f"BIND_SEND_ERROR:{e}", file=sys.stderr, flush=True)
            return False, None
        outcome = _classify_send_response(data, require_message_id=True)
        if outcome == "ok":
            return True, 0
        if outcome == "token_expired":
            return False, -14
        return False, data.get("code", 0)
    return False, None


def _deliver_pending_welcome(token):
    """Idempotently complete an in-progress bind transaction:
    1) ensure owner.json and contacts.json contain the claimed owner + context_token;
    2) enqueue any extra owner business messages captured in the bind batch;
    3) send remaining welcome bubbles (saving progress after each);
    4) commit seen_ids -> cursor (same strict order as cmd_commit);
    5) clear bind_state.json."""
    bs_st, state = _json_file_state(_bind_state_path(), expected_type=dict)
    if bs_st != "ok":
        print("BIND_STATE_INVALID")
        return 1
    owner_id = state.get("owner_id")
    if not owner_id:
        print("BIND_STATE_INVALID")
        return 1
    ctx = state.get("context_token")
    if not ctx:
        print("BIND_NO_CONTEXT_TOKEN")
        return 1
    # Ensure owner & contacts are durably written even if a previous run
    # crashed immediately after persisting bind_state.json.
    if str(owner_id) not in load_owner_ids():
        save_owner(owner_id)
    if not _update_contacts({str(owner_id): {"context_token": ctx,
                                             "updated_at": int(time.time())}}):
        print("BIND_CONTACTS_CORRUPT")
        return 1
    extra_msgs = state.get("extra_msgs") or []
    if extra_msgs and not state.get("extra_enqueued"):
        _queue_enqueue_locked(extra_msgs, commit_obj=None)
        state["extra_enqueued"] = True
        save_bind_state(state)
    claim = str(state.get("claim_id") or state.get("claimed_at") or "bind")
    sent = int(state.get("welcome_sent") or 0)
    while sent < len(WELCOME_MESSAGES):
        client_id = f"muse-wechat-bind-{claim}-{sent}"
        ok, code = _send_welcome_segment(owner_id, ctx,
                                         WELCOME_MESSAGES[sent], token,
                                         client_id)
        if code == -14:
            print("TOKEN_EXPIRED")
            return 2
        if not ok:
            print(f"BIND_WELCOME_FAILED:{sent + 1}")
            return 1
        sent += 1
        state["welcome_sent"] = sent
        save_bind_state(state)
    commit = state.get("commit") or {}
    ok_commit, err_commit = _apply_commit(commit)
    if not ok_commit:
        print(f"BIND_COMMIT_FAILED:{err_commit}")
        return 1
    clear_bind_state()
    print(f"BIND_OK:{owner_id}")
    return 0


def _msg_extract_text(m):
    """Extract concatenated text/voice transcript from a raw iLink message."""
    parts = []
    for item in m.get("item_list") or []:
        t = item.get("type") or 0
        if t == 1:
            tx = (item.get("text_item") or {}).get("text", "")
            if tx:
                parts.append(tx)
        elif t == 3:
            tx = (item.get("voice_item") or {}).get("text", "")
            if tx:
                parts.append(tx)
    return "\n".join(parts)


def cmd_bind(wait_secs=BIND_DEFAULT_SECONDS, bind_code=None):
    """Open one owner-binding window and wait for the first eligible message.

    If bind_code is provided, only a message whose text contains bind_code
    claims ownership (recommended for new deploys). Transactional order:
    persist bind_state.json BEFORE owner.json so any mid-flight crash resumes
    cleanly on re-run instead of leaving an unrecoverable half-bound state.

    Exit codes: 0 bound (or already bound), 1 error / welcome pending,
    2 token expired, 3 window timed out, 4 another bind window is already open."""
    owner_st, owners, _ = load_owner_state()
    bs_st, state = _json_file_state(_bind_state_path(), expected_type=dict)
    if owner_st == "corrupt" or bs_st == "corrupt":
        print("BIND_STATE_CORRUPT")
        return 1
    if owners and bs_st == "missing":
        primary = sorted(owners)[0]
        print(f"ALREADY_BOUND:{primary}")
        if not (load_contacts().get(primary) or {}).get("context_token"):
            print("NOTE:no_cached_context_token_yet (send one WeChat message to refresh)")
        return 0
    lock = _acquire_bind_lock()
    if lock is None:
        print("BIND_IN_PROGRESS")
        return 4
    try:
        owner_st, owners, _ = load_owner_state()
        bs_st, state = _json_file_state(_bind_state_path(), expected_type=dict)
        if owner_st == "corrupt" or bs_st == "corrupt":
            print("BIND_STATE_CORRUPT")
            return 1
        s_st, s = _json_file_state(SESSION_FILE, expected_type=dict)
        if s_st == "corrupt":
            print("BIND_ERROR:session_corrupt")
            return 1
        s = s or {}
        token = s.get("bot_token")
        if not token:
            print("NO_TOKEN")
            return 1
        if bs_st == "ok":
            # Resume in-progress bind whether crash occurred before or after owner.json write
            if not owners or state.get("owner_id") in owners:
                return _deliver_pending_welcome(token)
            clear_bind_state()
        if owners:
            print(f"ALREADY_BOUND:{sorted(owners)[0]}")
            return 0

        wait_secs = max(0, int(wait_secs))
        print(f"BIND_WAITING:{wait_secs}", flush=True)
        deadline = time.time() + wait_secs
        buf = s.get("cursor", "")
        while time.time() < deadline:
            try:
                data = api("POST", "ilink/bot/getupdates",
                           {"get_updates_buf": buf,
                            "base_info": {"channel_version": CHANNEL_VERSION}},
                           token=token, timeout=40)
            except Exception as e:
                print(f"BIND_ERROR:{e}", file=sys.stderr, flush=True)
                time.sleep(min(2, max(0, deadline - time.time())))
                continue
            if not isinstance(data, dict):
                print("BIND_ERROR:invalid_response", file=sys.stderr, flush=True)
                time.sleep(min(2, max(0, deadline - time.time())))
                continue
            api_st = _classify_api_error(data)
            if api_st == "token_expired":
                print("TOKEN_EXPIRED")
                return 2
            if api_st != "ok":
                print(f"BIND_ERROR:api_error errcode={data.get('errcode')} "
                      f"code={data.get('code')} ret={data.get('ret')}",
                      file=sys.stderr, flush=True)
                time.sleep(min(2, max(0, deadline - time.time())))
                continue
            new_buf = data.get("get_updates_buf") or buf
            fresh, new_ids = filter_seen(data.get("msgs") or [])
            winner = None
            winner_ctx = None
            claim_msg = None
            extra_raw = []
            for m in fresh:
                if m.get("message_type") != 1:
                    continue
                sender = m.get("from_user_id")
                if not sender:
                    continue
                sender = str(sender)
                if winner is None:
                    if bind_code and bind_code not in _msg_extract_text(m):
                        note_unknown_sender(sender)
                        continue
                    ctx_candidate = m.get("context_token")
                    if not ctx_candidate:
                        print("BIND_WARN:inbound message missing context_token; waiting for valid message",
                              file=sys.stderr, flush=True)
                        continue
                    winner = sender
                    winner_ctx = ctx_candidate
                    claim_msg = m
                elif sender == winner:
                    winner_ctx = m.get("context_token") or winner_ctx
                    extra_raw.append(m)
                else:
                    note_unknown_sender(sender)
            if winner is None:
                if new_buf != buf or new_ids:
                    ok_c, err_c = _apply_commit({"cursor": new_buf, "ids": new_ids})
                    if not ok_c:
                        print(f"BIND_COMMIT_FAILED:{err_c}", file=sys.stderr, flush=True)
                        return 1
                    buf = new_buf
                continue
            extra_msgs = []
            if extra_raw:
                extra_msgs, _, _, _, _, _, _ = _process_inbound_batch(
                    extra_raw, {winner}
                )
            source_id = (
                str(claim_msg.get("message_id"))
                if claim_msg and claim_msg.get("message_id") is not None
                else str(int(time.time()))
            )
            # Persist bind_state FIRST so any crash before welcome/commit finishes
            # can be cleanly resumed by re-running `ilink.py bind`.
            save_bind_state({
                "owner_id": winner,
                "context_token": winner_ctx,
                "claim_id": source_id,
                "claimed_at": int(time.time()),
                "welcome_sent": 0,
                "extra_msgs": extra_msgs,
                "extra_enqueued": False,
                "commit": {"cursor": new_buf, "ids": new_ids},
            })
            save_owner(winner)
            _update_contacts({winner: {"context_token": winner_ctx,
                                       "updated_at": int(time.time())}})
            return _deliver_pending_welcome(token)
        print("BIND_TIMEOUT")
        return 3
    finally:
        _release_bind_lock(lock)


def headers(token=None):
    uin = str(random.randint(0, 0xFFFFFFFF))
    h = {
        "Content-Type": "application/json",
        "AuthorizationType": "ilink_bot_token",
        "X-WECHAT-UIN": base64.b64encode(uin.encode()).decode(),
    }
    if token:
        h["Authorization"] = f"Bearer {token}"
    return h


def api(method, path, body=None, token=None, timeout=40):
    url = f"{BASE_URL}/{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, headers=headers(token), method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def load_session():
    st, data = _json_file_state(SESSION_FILE, expected_type=dict)
    if st == "corrupt":
        print(f"WARNING: corrupt session file {SESSION_FILE}: {data}; "
              "treating as empty", file=sys.stderr, flush=True)
        return {}
    return data if st == "ok" else {}


def save_session(s):
    _ensure_data_dirs()
    _atomic_write(SESSION_FILE, lambda f: json.dump(s, f))


def _fetch_qrcode():
    """Fetch a fresh QR code. Returns the raw get_bot_qrcode response."""
    return api("GET", "ilink/bot/get_bot_qrcode?bot_type=3")


def _cleanup_qr_images():
    """Best-effort cleanup of temporary qrcode.* images after login succeeds."""
    try:
        for name in os.listdir(BRIDGE):
            if name.startswith("qrcode."):
                with contextlib.suppress(OSError):
                    os.remove(os.path.join(BRIDGE, name))
    except OSError:
        pass


def _print_qrcode(data):
    """Print a fetched QR code in cmd_qrcode's format. Returns the
    qrcode string, for the login loop's auto-refresh."""
    qrcode = data["qrcode"]
    img = data.get("qrcode_img_content", "")
    if img.startswith("data:image/"):
        header, b64 = img.split(",", 1)
        m = re.search(r"data:image/([a-zA-Z0-9]+)", header)
        ext = _sanitize_media_ext(m.group(1) if m else "png")
        path = os.path.join(BRIDGE, f"qrcode.{ext}")
        _ensure_data_dirs()
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(base64.b64decode(b64))
        print(f"QR_IMAGE:{path}")
    elif img.startswith("http"):
        print(f"QR_URL:{img}")
    print(f"QR_CODE:{qrcode}")
    return qrcode


def cmd_qrcode():
    _print_qrcode(_fetch_qrcode())


def cmd_status(qrcode):
    """Poll QR scan status once and print raw JSON response."""
    url = f"ilink/bot/get_qrcode_status?qrcode={urllib.parse.quote(str(qrcode), safe='')}"
    st = api("GET", url, timeout=35)
    print(json.dumps(st, ensure_ascii=False))
    return 0


def _save_login_session(st):
    s_st, existing = _json_file_state(SESSION_FILE, expected_type=dict)
    if s_st == "corrupt":
        quarantined = f"{SESSION_FILE}.corrupt-{int(time.time())}"
        with contextlib.suppress(OSError):
            os.replace(SESSION_FILE, quarantined)
        print(f"WARNING: quarantined corrupt session file to {quarantined}",
              file=sys.stderr, flush=True)
        s = {}
    elif s_st == "ok":
        s = dict(existing)
    else:
        s = {}
    s["bot_token"] = st["bot_token"]
    s["baseurl"] = st.get("baseurl", "")
    s["login_at"] = int(time.time())
    save_session(s)
    _clear_token_stale()
    _cleanup_qr_images()


def _follow_login_redirect(redirect):
    """Follow one server-driven login redirect within trusted Tencent domains."""
    try:
        if redirect.startswith("http"):
            _validate_trusted_url(redirect, purpose="login redirect")
            req = urllib.request.Request(redirect, method="GET")
            with urllib.request.urlopen(req, timeout=35) as resp:
                return json.loads(resp.read().decode())
        return api("GET", redirect.lstrip("/"), timeout=35)
    except Exception:
        return {}


def cmd_login(qrcode, wait_secs=300):
    """Wait for a QR scan to confirm. Beyond the old confirmed /
    expired / canceled / timeout handling, this also covers the
    branches the old loop could only time out or fail on (none of
    them has ever triggered in production, so all of this is
    defensive — the confirmed path is unchanged):
    - expired: auto-refresh the QR code (max 3 refreshes) and keep
      waiting instead of failing outright;
    - binded / binded_redirect: the account is already bound; with a
      bot_token present this is a success, not a failure;
    - redirect / redirect_url: follow it once per round, and accept a
      confirmed result from the followed response;
    - need_verify / verify_url: print the verification URL for the
      operator to complete in WeChat and keep polling; when the server
      explicitly asks for a typed code, read one line from stdin and
      resubmit it with the next status poll (best-effort: a server
      that ignores the parameter just keeps polling as before)."""
    deadline = time.time() + wait_secs
    refreshes = 0
    verify_code = None
    while time.time() < deadline:
        try:
            url = f"ilink/bot/get_qrcode_status?qrcode={qrcode}"
            if verify_code:
                url += f"&verify_code={verify_code}"
            st = api("GET", url, timeout=35)
        except Exception as e:
            print(f"STATUS_ERROR:{e}", flush=True)
            time.sleep(3)
            continue
        status = st.get("status")
        print(f"SCAN_STATUS:{status}", flush=True)
        if status == "confirmed":
            _save_login_session(st)
            print("LOGIN_OK")
            return 0
        if status == "binded" or st.get("binded_redirect"):
            if st.get("bot_token"):
                _save_login_session(st)
                print("LOGIN_OK")
                return 0
            print("LOGIN_FAILED:binded_no_token")
            return 1
        redirect = st.get("redirect") or st.get("redirect_url")
        if redirect:
            print(f"LOGIN_REDIRECT:{redirect}", flush=True)
            followed = _follow_login_redirect(redirect)
            if (isinstance(followed, dict)
                    and followed.get("status") == "confirmed"
                    and followed.get("bot_token")):
                _save_login_session(followed)
                print("LOGIN_OK")
                return 0
            time.sleep(2)
            continue
        if (status in ("need_verify", "verify", "verify_code")
                or st.get("verify_url") or st.get("need_verify_code")):
            if st.get("verify_url"):
                print(f"VERIFY_URL:{st['verify_url']}", flush=True)
            if st.get("need_verify_code") or status == "verify_code":
                try:
                    print("VERIFY_CODE_REQUIRED: type the code and press Enter",
                          flush=True)
                    code = sys.stdin.readline().strip()
                except Exception:
                    code = ""
                verify_code = code or None
            time.sleep(2)
            continue
        if status == "expired":
            if refreshes >= 3:
                print("LOGIN_FAILED:expired")
                return 1
            refreshes += 1
            try:
                data = _fetch_qrcode()
            except Exception as e:
                print(f"QR_REFRESH_ERROR:{e}", flush=True)
                return 1
            qrcode = _print_qrcode(data)
            # L14: keep the ORIGINAL deadline — refreshing the QR
            # must not silently stretch the wait (3 refreshes used to
            # turn 300s into 1200s). The loop exits on the original
            # deadline with LOGIN_TIMEOUT.
            continue
        if status == "canceled":
            print(f"LOGIN_FAILED:{status}")
            return 1
        time.sleep(2)
    print("LOGIN_TIMEOUT")
    return 1


# --- Token stale backoff ------------------------------------------------------
# The official session-guard treats code -14 as "stale", not "expired":
# pause, retry with the same token, and only declare expiry if -14
# persists. Our previous behavior alerted "rescan now" on the first -14,
# so a transient server-side hiccup would have sent the owner to
# re-scan for nothing. Now a -14 inside the window reports TOKEN_STALE
# (the hook stays silent and keeps polling); only a -14 streak longer
# than the window reports TOKEN_EXPIRED. Any successful call clears the
# marker, so a self-healed token starts a fresh window next time.
TOKEN_STALE_FILE = os.path.join(BRIDGE, "token_stale.json")
TOKEN_STALE_WINDOW = 3600
TOKEN_STALE_BACKOFF_BASE = 30
TOKEN_STALE_BACKOFF_MAX = 300


def _load_token_stale():
    st, data = _json_file_state(TOKEN_STALE_FILE, expected_type=dict)
    return data if st == "ok" else None


def _note_token_stale():
    """Record a -14 sighting with exponential backoff (30s..300s).
    Returns seconds elapsed since first_seen (0 on the first sighting)."""
    now = int(time.time())
    prev = _load_token_stale() or {}
    try:
        first = int(prev.get("first_seen", now))
    except (TypeError, ValueError):
        first = now
    try:
        attempts = int(prev.get("attempts", 0)) + 1
    except (TypeError, ValueError):
        attempts = 1
    delay = min(TOKEN_STALE_BACKOFF_MAX,
                TOKEN_STALE_BACKOFF_BASE * (2 ** min(attempts - 1, 4)))
    state = {
        "first_seen": first,
        "attempts": attempts,
        "next_retry_at": now + delay,
    }
    try:
        _atomic_write(TOKEN_STALE_FILE, lambda f: json.dump(state, f))
    except Exception:
        pass
    return max(0, now - first)


def _clear_token_stale():
    """Drop the stale marker: a successful call or fresh login proves the
    token is healthy again."""
    try:
        os.remove(TOKEN_STALE_FILE)
    except OSError:
        pass


def _check_token_backoff():
    """Check whether we are currently inside a -14 retry backoff interval.
    Returns None if an API attempt is allowed now, or (marker, exit_code)
    to short-circuit without hammering upstream."""
    prev = _load_token_stale()
    if not prev:
        return None
    now = int(time.time())
    try:
        first = int(prev.get("first_seen", now))
        next_retry_at = int(prev.get("next_retry_at", 0))
    except (TypeError, ValueError):
        return None
    if now < next_retry_at:
        if now - first < TOKEN_STALE_WINDOW:
            return "TOKEN_STALE", 3
        return "TOKEN_EXPIRED", 2
    return None


def _report_token_status():
    """Map a -14 to its report: TOKEN_STALE (exit 3) inside the backoff
    window, TOKEN_EXPIRED (exit 2) once the window elapsed. Keeps
    token_stale.json intact past expiry so subsequent -14 responses stay
    TOKEN_EXPIRED instead of resetting back to TOKEN_STALE for another hour."""
    if _note_token_stale() < TOKEN_STALE_WINDOW:
        print("TOKEN_STALE")
        return 3
    print("TOKEN_EXPIRED")
    return 2


def _classify_api_error(data):
    """Unified iLink response status classifier covering errcode, code, and ret.
    Returns 'token_expired' | 'api_error' | 'ok'. Checks -14 across ALL three
    fields first so responses like {"ret": 0, "errcode": -14} or
    {"ret": -1, "errcode": -14} always enter the session-expiry path."""
    if not isinstance(data, dict):
        return "api_error"
    fields = (data.get("errcode"), data.get("code"), data.get("ret"))
    if any(v == -14 for v in fields):
        return "token_expired"
    if any(v not in (0, None) for v in fields):
        return "api_error"
    return "ok"


def _is_transient_poll_error(exc):
    """Identify transient connection drops eligible for a single short retry."""
    if isinstance(exc, (http.client.RemoteDisconnected, ConnectionResetError,
                        ConnectionAbortedError, BrokenPipeError, TimeoutError)):
        return True
    if isinstance(exc, urllib.error.URLError):
        reason = getattr(exc, "reason", None)
        if isinstance(reason, (http.client.RemoteDisconnected, ConnectionResetError,
                               ConnectionAbortedError, BrokenPipeError, TimeoutError)):
            return True
        msg = str(reason or exc).lower()
        if any(tok in msg for tok in (
            "remote end closed", "connection reset", "timed out",
            "eof occurred", "broken pipe",
        )):
            return True
    return False


def _process_inbound_batch(fresh, owners, dry_run=False, deadline=None):
    """Parse inbound messages for allowlisted owners.
    Respects an optional shared monotonic `deadline` for media downloads."""
    filtered_senders = []
    msgs = []
    contact_updates = {}
    quote_cache = None
    user_quote_entries = {}
    bot_quote_entries = {}
    pending_svr = {}
    echo_ids = set()
    for m in fresh:
        if not isinstance(m, dict):
            continue
        if m.get("message_type") == 2:
            parts = []
            kinds = []
            for item in m.get("item_list") or []:
                if not isinstance(item, dict):
                    continue
                t = item.get("type") or 0
                if t == 1:
                    tx = (item.get("text_item") or {}).get("text", "")
                    if tx:
                        parts.append(tx)
                        kinds.append("text")
                elif t in (2, 4, 5):
                    parts.append(_quote_media_descriptor(t, item))
                    kinds.append(ITEM_TYPE_NAMES.get(t, "text"))
            if parts and m.get("message_id"):
                bot_quote_entries[str(m["message_id"])] = {
                    "text": "\n".join(parts), "kind": kinds[0],
                    "from": "bot", "at": int(time.time())}
            if m.get("message_id"):
                echo_ids.add(str(m["message_id"]))
            continue
        if m.get("message_type") != 1:
            continue
        from_id = m.get("from_user_id")
        if from_id is not None:
            from_id = str(from_id)
        if from_id not in owners:
            if from_id:
                if not dry_run:
                    note_unknown_sender(from_id)
                filtered_senders.append(from_id)
            continue
        ctx = m.get("context_token")
        if from_id and ctx:
            contact_updates[from_id] = {
                "context_token": ctx,
                "updated_at": int(time.time()),
            }
        cache_parts = []
        cache_kinds = []
        cache_media_path = None
        items = m.get("item_list") or []
        mid_str = str(m["message_id"]) if m.get("message_id") is not None else None
        if not isinstance(items, list) or not items:
            msgs.append({
                "from_user_id": from_id,
                "context_token": ctx,
                "kind": "unknown",
                "message_id": mid_str,
                "text": "[空消息或暂不支持的消息类型]",
            })
            continue
        for item in items:
            if not isinstance(item, dict):
                continue
            t = item.get("type") or 0
            kind = ITEM_TYPE_NAMES.get(t, f"unknown_{t}")
            entry = {"from_user_id": from_id, "context_token": ctx, "kind": kind,
                     "message_id": mid_str}
            if t == 1:  # TEXT
                entry["text"] = (item.get("text_item") or {}).get("text", "")
                if entry["text"]:
                    cache_parts.append(entry["text"])
                    cache_kinds.append("text")
            elif t == 3:  # VOICE
                entry["text"] = (item.get("voice_item") or {}).get("text", "")
                entry["voice_duration_ms"] = (item.get("voice_item") or {}).get("playtime", 0)
                if entry["text"]:
                    cache_parts.append(entry["text"])
                    cache_kinds.append("voice")
                if not dry_run:
                    try:
                        p = download_media_item(item, t, deadline=deadline)
                        if p:
                            entry["media_path"] = p
                            cache_media_path = p
                        elif not entry["text"]:
                            entry["media_error"] = "download failed"
                    except Exception as e:
                        entry["media_error"] = str(e)[:100]
            elif t in (2, 4, 5):  # IMAGE / FILE / VIDEO
                if t == 4:
                    entry["file_name"] = (item.get("file_item") or {}).get("file_name", "")
                cache_parts.append(_quote_media_descriptor(t, item))
                cache_kinds.append(ITEM_TYPE_NAMES.get(t, "text"))
                if not dry_run:
                    try:
                        p = download_media_item(item, t, deadline=deadline)
                        if p:
                            entry["media_path"] = p
                            cache_media_path = p
                        else:
                            entry["media_error"] = "download failed"
                    except Exception as e:
                        entry["media_error"] = str(e)[:100]
            else:
                entry["text"] = f"[未知消息类型 {t}]"
            ref_msg = item.get("ref_msg")
            if isinstance(ref_msg, dict) and ref_msg:
                ref_item = ref_msg.get("message_item") or {}
                ref_mid = ref_item.get("msg_id") or ref_msg.get("msg_id")
                if ref_mid:
                    entry["ref_msg_id"] = str(ref_mid)
                if ref_msg.get("svr_id"):
                    entry["ref_svr_id"] = str(ref_msg["svr_id"])
                    if ref_mid:
                        pending_svr[str(ref_msg["svr_id"])] = str(ref_mid)
                if ref_msg.get("title"):
                    entry["quoted_title"] = ref_msg["title"]
                if quote_cache is None:
                    quote_cache = _load_quote_cache()
                combined_pending = dict(bot_quote_entries)
                combined_pending.update(user_quote_entries)
                resolved, fragment = _quote_resolve(
                    quote_cache, combined_pending, pending_svr, ref_msg)
                if resolved:
                    if resolved.get("text"):
                        entry["quoted_text"] = resolved["text"]
                    entry["quoted_kind"] = resolved.get("kind", "text")
                    if resolved.get("media_path"):
                        entry["quoted_media_path"] = resolved["media_path"]
                if fragment:
                    entry["quoted_fragment"] = fragment
            msgs.append(entry)
        if (cache_parts or cache_media_path) and mid_str:
            cache_entry = {"text": "\n".join(cache_parts),
                           "kind": cache_kinds[0] if cache_kinds else "text",
                           "from": "user", "at": int(time.time())}
            if cache_media_path:
                cache_entry["media_path"] = cache_media_path
            user_quote_entries[mid_str] = cache_entry
    return (msgs, filtered_senders, contact_updates,
            user_quote_entries, bot_quote_entries, pending_svr, echo_ids)


def cmd_poll(max_secs=None, dry_run=False):
    owner_st, owners, _ = load_owner_state()
    if owner_st in ("missing", "empty"):
        print("NO_OWNER")
        return 1
    if owner_st == "corrupt":
        print("OWNER_CORRUPT")
        return 1
    s_st, s = _json_file_state(SESSION_FILE, expected_type=dict)
    if s_st == "corrupt":
        print("POLL_ERROR:session_corrupt")
        return 1
    s = s or {}
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    if not dry_run:
        backed_off = _check_token_backoff()
        if backed_off is not None:
            marker, code = backed_off
            print(marker)
            return code
    buf = s.get("cursor", "")
    # Share one end-to-end deadline across getupdates + all media downloads
    # (leaving 3s headroom so poll always emits JSON before outer timeout kills it).
    deadline = (time.monotonic() + max_secs) if max_secs else None
    data = None
    last_exc = None
    for attempt in (1, 2):
        req_timeout = 40
        if deadline is not None:
            rem = deadline - time.monotonic()
            if rem <= 1:
                last_exc = TimeoutError("poll total timeout budget exhausted")
                break
            req_timeout = min(40, max(2, rem))
        try:
            data = api("POST", "ilink/bot/getupdates",
                       {"get_updates_buf": buf,
                        "base_info": {"channel_version": CHANNEL_VERSION}},
                       token=token, timeout=req_timeout)
            last_exc = None
            break
        except Exception as e:
            last_exc = e
            if attempt == 1 and _is_transient_poll_error(e):
                sleep_s = random.uniform(1.2, 2.2)
                if deadline is not None:
                    rem = deadline - time.monotonic()
                    if rem <= sleep_s + 5:
                        break
                time.sleep(sleep_s)
                continue
            break
    if last_exc is not None:
        print(f"POLL_ERROR:{type(last_exc).__name__}:{last_exc}")
        return 1
    if not isinstance(data, dict):
        print("POLL_ERROR:invalid_response")
        return 1
    api_st = _classify_api_error(data)
    if api_st == "token_expired":
        if dry_run:
            print("TOKEN_STALE")
            return 3
        return _report_token_status()
    if api_st != "ok":
        print(f"POLL_ERROR:api_error errcode={data.get('errcode')} "
              f"code={data.get('code')} ret={data.get('ret')} "
              f"errmsg={str(data.get('errmsg', ''))[:100]}")
        return 1
    raw_msgs = data.get("msgs")
    if raw_msgs is not None and not isinstance(raw_msgs, list):
        print("POLL_ERROR:invalid_msgs")
        return 1
    if not dry_run:
        _clear_token_stale()
    new_buf = data.get("get_updates_buf") or buf
    fresh, new_ids = filter_seen(raw_msgs or [])
    media_deadline = (deadline - 3.0) if deadline is not None else None
    (msgs, filtered_senders, contact_updates,
     user_quote_entries, bot_quote_entries, pending_svr, echo_ids) = _process_inbound_batch(
        fresh, owners, dry_run=dry_run, deadline=media_deadline
    )
    if not dry_run:
        if bot_quote_entries:
            _quote_cache_upsert(bot_quote_entries, preserve_richer=True)
        if user_quote_entries or pending_svr:
            _quote_cache_upsert(user_quote_entries, pending_svr)
        if contact_updates:
            _update_contacts(contact_updates)
        _check_delivery_pending(echo_ids)
    print(json.dumps({"msgs": msgs,
                      "filtered": {"dropped": len(filtered_senders),
                                   "senders": sorted(set(filtered_senders))},
                      "commit": {"cursor": new_buf, "ids": new_ids}},
                     ensure_ascii=False))
    return 0


def _apply_commit(payload):
    """Apply a commit dict ({cursor, ids}). Returns (ok_bool, error_str_or_None).
    Order: seen_ids FIRST, session cursor SECOND. Fails closed (returns False)
    if a required persistence target is corrupt or fails to write."""
    if not isinstance(payload, dict):
        return False, "payload must be an object"
    if "ids" not in payload and "cursor" not in payload:
        return False, "payload missing cursor and ids"
    ids = payload.get("ids")
    if ids is None:
        ids = []
    if not isinstance(ids, list):
        return False, "ids must be a list"
    cursor = payload.get("cursor")
    if cursor is not None and not isinstance(cursor, str):
        return False, "cursor must be a string"
    if ids:
        try:
            if not mark_seen(ids):
                return False, "seen_ids file is corrupt"
        except Exception as e:
            return False, f"seen write failed: {e}"
    if cursor:
        s_st, s = _json_file_state(SESSION_FILE, expected_type=dict)
        if s_st == "corrupt":
            return False, "session file is corrupt"
        s = dict(s) if s_st == "ok" else {}
        if s.get("cursor") != cursor:
            s["cursor"] = cursor
            try:
                save_session(s)
            except Exception as e:
                return False, f"session write failed: {e}"
    return True, None


def cmd_commit():
    """Commit one poll round: record delivered ids + advance the cursor.
    Reads the commit block from stdin: {"cursor": ..., "ids": [...]}.
    Never reports COMMIT_OK when a required state file is corrupt or fails to save."""
    try:
        payload = json.load(sys.stdin)
    except Exception as e:
        print(f"COMMIT_ERROR:bad stdin: {e}")
        return 1
    ok, err = _apply_commit(payload)
    if not ok:
        print(f"COMMIT_ERROR:{err}")
        return 1
    print("COMMIT_OK")
    return 0


# --- Locked hook queue operations -------------------------------------------
# All transitions on ilink-pending.json / ilink-processing.json / legacy
# ilink-commit-pending.json run under a single short-lived lock file
# ($STATE_DIR/ilink-queue.lock). This prevents worker overlap (bare mv
# clobbering processing), closes the crash window between pending write and
# commit-pending write (pending carries the embedded commit until committed),
# and ensures late workers cannot delete a newer worker's processing batch.
QUEUE_STALE_DEFAULT_SECS = 600


def _queue_paths():
    sd = _hook_state_dir()
    return {
        "dir": sd,
        "lock": os.path.join(sd, "ilink-queue.lock"),
        "pending": os.path.join(sd, "ilink-pending.json"),
        "processing": os.path.join(sd, "ilink-processing.json"),
        "commit_pending": os.path.join(sd, "ilink-commit-pending.json"),
    }


def _quarantine_file(path):
    iso = f"{path}.corrupt-{int(time.time())}-{os.getpid()}"
    try:
        os.replace(path, iso)
        return iso
    except OSError:
        return None


def _read_queue_obj(path):
    """Return ('missing', None) | ('ok', dict) | ('corrupt', reason)."""
    st, data = _json_file_state(path, expected_type=dict)
    if st != "ok":
        return st, data
    msgs = data.get("msgs")
    if not isinstance(msgs, list):
        return "corrupt", "msgs is not a list"
    commit = data.get("commit")
    if commit is not None and not isinstance(commit, dict):
        return "corrupt", "commit is not an object"
    return "ok", data


def _msg_dedupe_key(m):
    if isinstance(m, dict) and m.get("message_id") is not None:
        return (str(m.get("message_id")), str(m.get("kind") or ""),
                str(m.get("text") or ""), str(m.get("media_path") or ""))
    return None


def _merge_msg_lists(first, second):
    out = list(first)
    seen = {k for k in (_msg_dedupe_key(m) for m in out) if k is not None}
    for m in second:
        k = _msg_dedupe_key(m)
        if k is not None and k in seen:
            continue
        if k is not None:
            seen.add(k)
        out.append(m)
    return out


def _processing_lease_age(proc_path, proc_data, now):
    lease_at = proc_data.get("lease_at") or proc_data.get("claimed_at")
    if isinstance(lease_at, (int, float)) and lease_at > 0:
        return max(0, int(now - lease_at))
    try:
        return max(0, int(now - os.stat(proc_path).st_ctime))
    except OSError:
        return 0


def _remove_file_strict(path):
    """Remove path; ignore only FileNotFoundError, propagate real OS errors."""
    try:
        os.remove(path)
    except FileNotFoundError:
        pass


def _compute_batch_key(msgs, fallback_id):
    """Compute a deterministic idempotency key covering ALL messages in a batch.
    - Single message [A] -> 'A' (100% compatible with legacy first-message key).
    - Merged batch [A, B] -> 'A+B' (never falsely hits a prior sent ledger key 'A').
    - Larger merged batches -> '<first>+<last>+<count>-<sha8>'."""
    import hashlib
    ids = []
    seen = set()
    for m in msgs or []:
        if isinstance(m, dict) and m.get("message_id") is not None:
            s = str(m["message_id"])
            if s not in seen:
                seen.add(s)
                ids.append(s)
    if not ids:
        return str(fallback_id)
    if len(ids) == 1:
        return ids[0]
    if len(ids) <= 3:
        return "+".join(ids)
    digest = hashlib.sha256("\n".join(ids).encode("utf-8")).hexdigest()[:8]
    return f"{ids[0]}+{ids[-1]}+{len(ids)}-{digest}"


def _batch_has_pending_child_intents(book, base_key):
    """True when any fresh suffixed key (e.g. '<base_key>-img1', '<base_key>-2')
    is still in 'intent' (not confirmed 'sent'), meaning a multi-part reply
    partially failed and the batch must NOT be auto-settled as complete."""
    prefix = f"{base_key}-"
    for k, ent in book.items():
        if not k.startswith(prefix) or not isinstance(ent, dict):
            continue
        if _ledger_entry_is_fresh(ent) and not _ledger_entry_is_sent(ent):
            return True
    return False


def _filter_already_replied_msgs(proc_data):
    """When recovering a stale processing batch, avoid re-queuing messages whose
    batch_key (or single-message key) is already confirmed sent in send_ledger.json
    AND has no unfinished child intents (e.g. '<key>-img1' still in 'intent').
    If a multi-part send partially failed (text sent, attachment failed), keep
    the batch so recovery retries the unfinished part without dropping the task."""
    msgs = list(proc_data.get("msgs") or [])
    if not msgs:
        return []
    try:
        book = _load_send_ledger()
    except Exception:
        return msgs
    bkey = proc_data.get("batch_key")
    if bkey:
        ent = book.get(bkey)
        if (ent and _ledger_entry_is_sent(ent) and _ledger_entry_is_fresh(ent)
                and not _batch_has_pending_child_intents(book, bkey)):
            return []
    # Also check legacy single-message key when the stale batch had 1 message
    if len(msgs) == 1 and isinstance(msgs[0], dict) and msgs[0].get("message_id") is not None:
        mid = str(msgs[0]["message_id"])
        ent = book.get(mid)
        if (ent and _ledger_entry_is_sent(ent) and _ledger_entry_is_fresh(ent)
                and not _batch_has_pending_child_intents(book, mid)):
            return []
    return msgs


def _queue_enqueue_locked(new_msgs, commit_obj=None):
    """Append new_msgs (and optional embedded commit) into ilink-pending.json
    under the queue lock, preserving any existing queued messages."""
    qp = _queue_paths()
    os.makedirs(qp["dir"], exist_ok=True)
    with _file_lock(qp["lock"], best_effort=False):
        st, existing = _read_queue_obj(qp["pending"])
        if st == "corrupt":
            _quarantine_file(qp["pending"])
            existing = None
        cur_msgs = list(existing["msgs"]) if existing else []
        merged = _merge_msg_lists(cur_msgs, new_msgs or [])
        payload = {"msgs": merged}
        if commit_obj is not None:
            payload["commit"] = commit_obj
        elif existing and existing.get("commit") is not None:
            payload["commit"] = existing["commit"]
        if not payload["msgs"] and "commit" not in payload:
            _remove_file_strict(qp["pending"])
            return 0
        _atomic_write(qp["pending"],
                      lambda f: json.dump(payload, f, ensure_ascii=False),
                      mode=0o600)
        return len(payload["msgs"])


def cmd_queue(subcmd, args):
    qp = _queue_paths()
    os.makedirs(qp["dir"], exist_ok=True)
    now = int(time.time())

    if subcmd == "enqueue":
        try:
            data = json.load(sys.stdin)
        except Exception as e:
            print(f"QUEUE_ERROR:bad stdin: {e}")
            return 1
        if not isinstance(data, dict) or not isinstance(data.get("msgs"), list):
            print("QUEUE_ERROR:payload must be object with msgs list")
            return 1
        commit_obj = data.get("commit")
        if commit_obj is not None and not isinstance(commit_obj, dict):
            print("QUEUE_ERROR:commit must be object")
            return 1
        try:
            total = _queue_enqueue_locked(data["msgs"], commit_obj=commit_obj)
        except OSError as e:
            print(f"QUEUE_IO_ERROR:{e}")
            return 1
        print(f"ENQUEUED:{total}")
        return 0

    with _file_lock(qp["lock"], best_effort=False):
        if subcmd == "commit-pending":
            if os.path.exists(qp["commit_pending"]):
                cst, cdata = _json_file_state(qp["commit_pending"], expected_type=dict)
                if cst == "corrupt":
                    iso = _quarantine_file(qp["commit_pending"])
                    print(f"COMMIT_PENDING_CORRUPT:{iso or qp['commit_pending']}",
                          file=sys.stderr, flush=True)
                elif cst == "ok":
                    ok, err = _apply_commit(cdata)
                    if not ok:
                        print(f"COMMIT_FAILED:{err}")
                        return 1
                    try:
                        _remove_file_strict(qp["commit_pending"])
                    except OSError as e:
                        print(f"QUEUE_IO_ERROR:{e}")
                        return 1
            pst, pdata = _read_queue_obj(qp["pending"])
            if pst == "corrupt":
                iso = _quarantine_file(qp["pending"])
                print(f"PENDING_CORRUPT:{iso or qp['pending']}",
                      file=sys.stderr, flush=True)
            elif pst == "ok" and pdata.get("commit") is not None:
                ok, err = _apply_commit(pdata["commit"])
                if not ok:
                    print(f"COMMIT_FAILED:{err}")
                    return 1
                try:
                    if pdata["msgs"]:
                        cleaned = {"msgs": pdata["msgs"]}
                        _atomic_write(qp["pending"],
                                      lambda f: json.dump(cleaned, f, ensure_ascii=False),
                                      mode=0o600)
                    else:
                        _remove_file_strict(qp["pending"])
                except OSError as e:
                    print(f"QUEUE_IO_ERROR:{e}")
                    return 1
            print("COMMIT_PENDING_OK")
            return 0

        if subcmd == "recover":
            stale_secs = QUEUE_STALE_DEFAULT_SECS
            i = 0
            while i < len(args):
                if args[i] == "--stale-secs" and i + 1 < len(args):
                    parsed = _int_arg(args[i + 1], "ilink.py queue recover [--stale-secs N]")
                    if parsed is None or parsed < 1:
                        return 2
                    stale_secs = parsed
                    i += 2
                else:
                    print("usage: ilink.py queue recover [--stale-secs N]", file=sys.stderr)
                    return 2
            st, proc = _read_queue_obj(qp["processing"])
            if st == "missing":
                print("NO_RECOVERY")
                return 0
            if st == "corrupt":
                iso = _quarantine_file(qp["processing"])
                print(f"PROCESSING_CORRUPT:{iso or qp['processing']}")
                return 0
            age = _processing_lease_age(qp["processing"], proc, now)
            if age <= stale_secs:
                print("NO_RECOVERY")
                return 0
            unreplied = _filter_already_replied_msgs(proc)
            pst, pend = _read_queue_obj(qp["pending"])
            if pst == "corrupt":
                _quarantine_file(qp["pending"])
                pend = None
            pend_msgs = list(pend["msgs"]) if pend else []
            merged = _merge_msg_lists(unreplied, pend_msgs)
            new_pend = {"msgs": merged}
            if pend and pend.get("commit") is not None:
                new_pend["commit"] = pend["commit"]
            try:
                if merged or "commit" in new_pend:
                    _atomic_write(qp["pending"],
                                  lambda f: json.dump(new_pend, f, ensure_ascii=False),
                                  mode=0o600)
                _remove_file_strict(qp["processing"])
            except OSError as e:
                print(f"QUEUE_IO_ERROR:{e}")
                return 1
            if not unreplied:
                print("RECOVERED_ALREADY_SENT:0")
            else:
                print(f"RECOVERED:{len(unreplied)}")
            return 0

        if subcmd == "status":
            corrupt = []
            pst, pend = _read_queue_obj(qp["pending"])
            if pst == "corrupt":
                iso = _quarantine_file(qp["pending"])
                corrupt.append(f"pending:{iso or qp['pending']}")
                pend = None
                pst = "missing"
            elif pst == "ok" and not pend["msgs"] and pend.get("commit") is None:
                with contextlib.suppress(OSError):
                    _remove_file_strict(qp["pending"])
                pend = None
                pst = "missing"
            prst, proc = _read_queue_obj(qp["processing"])
            if prst == "corrupt":
                iso = _quarantine_file(qp["processing"])
                corrupt.append(f"processing:{iso or qp['processing']}")
                proc = None
                prst = "missing"
            proc_active = False
            proc_stale = False
            proc_age = 0
            if prst == "ok":
                proc_age = _processing_lease_age(qp["processing"], proc, now)
                proc_stale = proc_age > QUEUE_STALE_DEFAULT_SECS
                proc_active = not proc_stale
            has_commit = os.path.exists(qp["commit_pending"]) or (
                pst == "ok" and pend.get("commit") is not None
            )
            first_sender = ""
            if pst == "ok" and pend["msgs"]:
                first_sender = str((pend["msgs"][0] or {}).get("from_user_id") or "")
            pending_age = 0
            if pst == "ok":
                try:
                    pending_age = max(0, now - int(os.stat(qp["pending"]).st_mtime))
                except OSError:
                    pending_age = 0
            print(json.dumps({
                "pending_count": len(pend["msgs"]) if pst == "ok" else 0,
                "pending_age": pending_age,
                "first_sender": first_sender,
                "processing_active": proc_active,
                "processing_stale": proc_stale,
                "processing_age": proc_age,
                "has_commit_pending": has_commit,
                "corrupt": corrupt,
            }, ensure_ascii=False))
            return 0

        if subcmd == "claim":
            worker_id = None
            stale_secs = QUEUE_STALE_DEFAULT_SECS
            i = 0
            while i < len(args):
                if args[i] == "--worker-id" and i + 1 < len(args):
                    worker_id = args[i + 1]
                    i += 2
                elif args[i] == "--stale-secs" and i + 1 < len(args):
                    parsed = _int_arg(args[i + 1], "ilink.py queue claim [--worker-id ID] [--stale-secs N]")
                    if parsed is None or parsed < 1:
                        return 2
                    stale_secs = parsed
                    i += 2
                else:
                    print("usage: ilink.py queue claim [--worker-id ID] [--stale-secs N]", file=sys.stderr)
                    return 2
            if os.path.exists(qp["commit_pending"]):
                print("QUEUE_UNCOMMITTED")
                return 4
            prst, proc = _read_queue_obj(qp["processing"])
            if prst == "ok":
                if _processing_lease_age(qp["processing"], proc, now) <= stale_secs:
                    print("QUEUE_BUSY")
                    return 3
                unreplied = _filter_already_replied_msgs(proc)
                pst0, pend0 = _read_queue_obj(qp["pending"])
                base_msgs = list(pend0["msgs"]) if pst0 == "ok" else []
                merged0 = _merge_msg_lists(unreplied, base_msgs)
                new_p = {"msgs": merged0}
                if pst0 == "ok" and pend0.get("commit") is not None:
                    new_p["commit"] = pend0["commit"]
                try:
                    if merged0 or "commit" in new_p:
                        _atomic_write(qp["pending"],
                                      lambda f: json.dump(new_p, f, ensure_ascii=False),
                                      mode=0o600)
                    _remove_file_strict(qp["processing"])
                except OSError as e:
                    print(f"QUEUE_IO_ERROR:{e}")
                    return 1
            elif prst == "corrupt":
                _quarantine_file(qp["processing"])
            pst, pend = _read_queue_obj(qp["pending"])
            if pst == "corrupt":
                _quarantine_file(qp["pending"])
                print("QUEUE_EMPTY")
                return 2
            if pst == "missing" or not pend["msgs"]:
                if pst == "ok" and pend.get("commit") is None:
                    with contextlib.suppress(OSError):
                        _remove_file_strict(qp["pending"])
                print("QUEUE_EMPTY")
                return 2
            if pend.get("commit") is not None:
                print("QUEUE_UNCOMMITTED")
                return 4
            # Always mint a unique per-claim lease token so reusing --worker-id
            # across generations can never allow a late worker to delete a newer batch.
            claim_id = f"c-{now}-{os.getpid()}-{random.randint(0, 0xFFFFFFFF):08x}"
            proc_payload = {
                "msgs": pend["msgs"],
                "claim_id": claim_id,
                "batch_key": _compute_batch_key(pend["msgs"], claim_id),
                "claimed_at": now,
                "lease_at": now,
            }
            if worker_id:
                proc_payload["worker_id"] = worker_id
            try:
                _atomic_write(qp["processing"],
                              lambda f: json.dump(proc_payload, f, ensure_ascii=False),
                              mode=0o600)
                _remove_file_strict(qp["pending"])
            except OSError as e:
                print(f"QUEUE_IO_ERROR:{e}")
                return 1
            print(f"CLAIMED:{claim_id}")
            return 0

        if subcmd == "merge":
            if len(args) != 1:
                print("usage: ilink.py queue merge <claim_id>", file=sys.stderr)
                return 2
            claim_id = args[0]
            prst, proc = _read_queue_obj(qp["processing"])
            if prst != "ok" or proc.get("claim_id") != claim_id:
                print("CLAIM_MISMATCH")
                return 3
            pst, pend = _read_queue_obj(qp["pending"])
            if (os.path.exists(qp["commit_pending"])
                    or pst != "ok" or not pend["msgs"]
                    or pend.get("commit") is not None):
                proc["lease_at"] = now
                try:
                    _atomic_write(qp["processing"],
                                  lambda f: json.dump(proc, f, ensure_ascii=False),
                                  mode=0o600)
                except OSError as e:
                    print(f"QUEUE_IO_ERROR:{e}")
                    return 1
                print("MERGED:0")
                return 0
            before = len(proc["msgs"])
            proc["msgs"] = _merge_msg_lists(proc["msgs"], pend["msgs"])
            proc["batch_key"] = _compute_batch_key(proc["msgs"], claim_id)
            proc["lease_at"] = now
            try:
                _atomic_write(qp["processing"],
                              lambda f: json.dump(proc, f, ensure_ascii=False),
                              mode=0o600)
                _remove_file_strict(qp["pending"])
            except OSError as e:
                print(f"QUEUE_IO_ERROR:{e}")
                return 1
            print(f"MERGED:{len(proc['msgs']) - before}")
            return 0

        if subcmd == "renew":
            if len(args) != 1:
                print("usage: ilink.py queue renew <claim_id>", file=sys.stderr)
                return 2
            claim_id = args[0]
            prst, proc = _read_queue_obj(qp["processing"])
            if prst != "ok" or proc.get("claim_id") != claim_id:
                print("CLAIM_MISMATCH")
                return 3
            proc["lease_at"] = now
            try:
                _atomic_write(qp["processing"],
                              lambda f: json.dump(proc, f, ensure_ascii=False),
                              mode=0o600)
            except OSError as e:
                print(f"QUEUE_IO_ERROR:{e}")
                return 1
            print(f"RENEWED:{claim_id}")
            return 0

        if subcmd == "complete":
            if len(args) != 1:
                print("usage: ilink.py queue complete <claim_id>", file=sys.stderr)
                return 2
            claim_id = args[0]
            prst, proc = _read_queue_obj(qp["processing"])
            if prst != "ok" or proc.get("claim_id") != claim_id:
                print("CLAIM_MISMATCH")
                return 3
            try:
                _remove_file_strict(qp["processing"])
            except OSError as e:
                print(f"QUEUE_IO_ERROR:{e}")
                return 1
            print(f"COMPLETED:{claim_id}")
            return 0

    print("usage: ilink.py queue <status|enqueue|commit-pending|claim|merge|renew|complete|recover>",
          file=sys.stderr)
    return 2


def _send_raw(to_user_id, context_token, text, token, client_id=None):
    if client_id is None:
        client_id = f"muse-wechat-{random.randint(0, 0xFFFFFFFF):08x}"
    body = {
        "msg": {
            "from_user_id": "",
            "to_user_id": to_user_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "item_list": [{"type": 1, "text_item": {"text": text}}],
        },
        "base_info": {"channel_version": CHANNEL_VERSION},
    }
    if context_token:
        body["msg"]["context_token"] = context_token
    return api("POST", "ilink/bot/sendmessage", body, token=token, timeout=40)


# --- Send audit log + idempotency ledger ------------------------------------
# The 2026-10-23 duplicate-send diagnosis showed the failure mode is a
# second, independent send invocation (fresh client_id), which server-side
# client_id dedupe cannot stop. The audit log makes the next incident
# provable in minutes; the ledger makes a repeated invocation with the
# same key a no-op. Neither file ever carries message text or tokens —
# only ids, outcomes and error type names.

def _audit_send(direction, to_user_id, client_id, result, error=None,
                attempt=1, elapsed_ms=None):
    """Append one JSON line to the send audit log. Never raises: a logging
    failure must not change the outcome of the send itself."""
    try:
        _ensure_data_dirs()
        entry = {"ts": int(time.time()), "direction": direction,
                 "to": to_user_id, "client_id": client_id,
                 "result": result, "attempt": attempt}
        if error:
            entry["error"] = error
        if elapsed_ms is not None:
            entry["elapsed_ms"] = elapsed_ms
        fd = os.open(SEND_AUDIT_FILE, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        try:
            with open(SEND_AUDIT_FILE) as f:
                lines = f.readlines()
        except Exception:
            return
        if len(lines) > SEND_AUDIT_CAP:
            _atomic_write(SEND_AUDIT_FILE,
                          lambda f: f.writelines(lines[-SEND_AUDIT_CAP:]))
    except Exception:
        pass


class LedgerCorrupt(Exception):
    """Send ledger file exists but is unusable: unparseable JSON, a
    non-object top level, corrupt entry metadata, or unreadable."""


class LedgerKeyConflict(Exception):
    """An active idempotency key was reused for a different recipient or kind."""


def _load_delivery_pending():
    """Pending echo confirmations: {message_id: {to, client_id, at, kind}}.
    Fail-open on purpose: a damaged file reads as empty instead of
    aborting the poll round."""
    st, data = _json_file_state(DELIVERY_PENDING_FILE, expected_type=dict)
    return data if st == "ok" else {}


def _record_delivery_pending(message_id, to_user_id, client_id, kind):
    """Note a successfully sent message for echo confirmation.
    Never raises and never changes the send outcome."""
    try:
        with _file_lock(DELIVERY_PENDING_LOCK_FILE, best_effort=True):
            pending = _load_delivery_pending()
            pending[str(message_id)] = {
                "to": to_user_id, "client_id": client_id,
                "at": int(time.time()), "kind": kind}
            if len(pending) > DELIVERY_PENDING_CAP:
                def _sort_key(m):
                    ent = pending.get(m)
                    if not isinstance(ent, dict):
                        return 0
                    try:
                        return int(ent.get("at", 0) or 0)
                    except (TypeError, ValueError):
                        return 0
                for mid in sorted(pending, key=_sort_key)[:len(pending) - DELIVERY_PENDING_CAP]:
                    del pending[mid]
            _atomic_write(DELIVERY_PENDING_FILE,
                          lambda f: json.dump(pending, f))
    except Exception:
        pass


def _check_delivery_pending(echo_ids, now=None):
    """Match this poll round's bot echoes against pending sends.
    Corrupt individual entries are isolated and dropped without breaking poll."""
    now = int(now if now is not None else time.time())
    try:
        with _file_lock(DELIVERY_PENDING_LOCK_FILE, best_effort=True):
            pending = _load_delivery_pending()
            if not pending:
                return [], []
            confirmed = []
            unconfirmed = []
            malformed = []
            for mid, ent in list(pending.items()):
                if mid in echo_ids:
                    confirmed.append(mid)
                    continue
                if not isinstance(ent, dict):
                    malformed.append(mid)
                    continue
                try:
                    sent_at = int(ent.get("at", 0) or 0)
                except (TypeError, ValueError):
                    malformed.append(mid)
                    continue
                if now - sent_at > DELIVERY_ECHO_TIMEOUT:
                    unconfirmed.append(mid)
            if not confirmed and not unconfirmed and not malformed:
                return [], []
            for mid in unconfirmed:
                ent = pending.get(mid) or {}
                _audit_send("delivery", ent.get("to") or "",
                            ent.get("client_id") or "", "no_echo")
            for mid in confirmed + unconfirmed + malformed:
                pending.pop(mid, None)
            _atomic_write(DELIVERY_PENDING_FILE,
                          lambda f: json.dump(pending, f))
            return confirmed, unconfirmed
    except Exception:
        return [], []


def _load_send_ledger():
    """key -> {client_id, at, status, result?, to?, kind?}.
    A missing file reads as empty. Unparseable JSON, non-object top level,
    or a corrupt sent/intent entry raises LedgerCorrupt (fail-closed)."""
    try:
        with open(SEND_LEDGER_FILE) as f:
            data = json.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        raise LedgerCorrupt(f"send ledger unreadable: {e}")
    if not isinstance(data, dict):
        raise LedgerCorrupt("send ledger is not an object")
    for k, ent in data.items():
        if not isinstance(ent, dict):
            raise LedgerCorrupt(f"ledger entry for {k!r} is not an object")
        if _ledger_entry_is_sent(ent) or ent.get("status") == "intent":
            try:
                int(ent.get("at"))
            except (TypeError, ValueError):
                raise LedgerCorrupt(f"ledger entry for {k!r} has invalid timestamp")
    return data


def _record_send_ledger(key, client_id):
    """Backwards-compatible alias: record a successful send under key.
    New code uses _mark_send_ledger_sent; both write the same entry,
    and both propagate a write failure instead of swallowing it."""
    _mark_send_ledger_sent(key, client_id)


def _ledger_entry_is_sent(ent):
    """A fresh 'sent' entry counts as delivered. Entries written before
    the intent upgrade carry no status field but result 'ok': those are
    legacy successes and count the same, so old ledger files stay valid."""
    if not ent:
        return False
    if ent.get("status") == "sent":
        return True
    return ent.get("status") is None and ent.get("result") == "ok"


def _ledger_entry_is_fresh(ent):
    try:
        return int(time.time()) - int(ent.get("at", 0)) < SEND_LEDGER_TTL
    except (TypeError, ValueError):
        return False


def _check_send_ledger(key):
    """Return the recorded entry for key if it is a fresh success, else None.
    Propagates LedgerCorrupt: no current caller uses this (sends go
    through _resolve_send_intent), but a corrupt ledger must never be
    reported as 'not sent' from any entry point."""
    if not key:
        return None
    ent = _load_send_ledger().get(key)
    if not _ledger_entry_is_sent(ent) or not _ledger_entry_is_fresh(ent):
        return None
    return ent


def _write_send_ledger(book):
    """Atomic ledger write (tmp + replace). Raises on failure, on
    purpose: a ledger write is a correctness gate, not a best-effort
    log — callers must not treat a failed write as success (a lost
    intent means a later retry gets a fresh client_id and the server
    dedupe can no longer cover it). tmp+replace already gives
    atomicity; no fsync by design (a torn write is impossible, a lost
    write is reported loudly instead)."""
    _atomic_write(SEND_LEDGER_FILE, lambda f: json.dump(book, f))


def _prune_send_ledger(book, now):
    # now is kept for call-site clarity; freshness itself is judged
    # against the current clock (a few seconds of skew is immaterial
    # next to a 24h TTL). Non-dict entries are dropped as malformed.
    return {k: v for k, v in book.items()
            if isinstance(v, dict) and _ledger_entry_is_fresh(v)}


_ledger_lock_state = threading.local()


@contextlib.contextmanager
def _send_ledger_lock():
    """Inter-process lock for a keyed send, held across check, intent
    write, API call and result marking — so two processes racing on the
    same key cannot both decide 'not sent yet'. Re-entrant within one
    thread (the decorator below and the helpers share it); across
    processes/threads fcntl serializes.

    Fail-closed, with one platform exception: where fcntl is
    unavailable (non-POSIX platforms) the lock is a no-op and only the
    intent/client_id reuse still applies — documented, not silent, and
    the only case that degrades. Where fcntl IS available but opening
    the lock file or flock fails, this raises instead of proceeding
    unlocked: an unlocked keyed send could race another process into
    the same 'not sent yet' decision the lock exists to prevent."""
    state = _ledger_lock_state
    if getattr(state, "depth", 0) > 0:
        state.depth += 1
        try:
            yield
        finally:
            state.depth -= 1
        return
    fd = None
    if fcntl is not None:
        try:
            _ensure_data_dirs()
            fd = os.open(SEND_LEDGER_LOCK_FILE,
                         os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
        except Exception:
            if fd is not None:
                os.close(fd)
            raise
    state.depth = 1
    try:
        yield
    finally:
        state.depth = 0
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def _keyed_send_locked(func):
    """Decorator: a call carrying a --key runs entirely inside the
    ledger lock; keyless sends are untouched (no lock, no behaviour
    change). The key is the function's `key` argument, positional or
    keyword. A lock-acquire failure aborts the send before any ledger
    read or API call: LOCK_ERROR, exit 1, audit row — never an
    unlocked send. (Only the acquire step is converted; exceptions
    from the send itself are the function's own to report, and
    release-step failures are best-effort — the lock was held for
    the whole critical section either way.)"""
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            bound = inspect.signature(func).bind_partial(*args, **kwargs)
            key = bound.arguments.get("key")
        except Exception:
            key = kwargs.get("key")
        if not key:
            return func(*args, **kwargs)
        lock = _send_ledger_lock()
        try:
            lock.__enter__()
        except Exception as e:
            direction = {"cmd_send": "send", "cmd_proactive": "proactive",
                         "cmd_send_media": "media",
                         "cmd_proactive_media": "media"}.get(
                             func.__name__, "send")
            to_user_id = args[0] if args else None
            _audit_send(direction, to_user_id, None, "lock_error",
                        error=type(e).__name__)
            print(f"LOCK_ERROR:{e}")
            return 1
        try:
            return func(*args, **kwargs)
        finally:
            try:
                lock.__exit__(None, None, None)
            except Exception:
                pass
    return wrapper


def _resolve_send_intent(key, to_user_id=None, kind=None):
    """Under the ledger lock: return (client_id, already_sent).
    Validates that an existing fresh key matches the requested recipient/kind
    (when recorded on the entry), raising LedgerKeyConflict on mismatch so a
    recycled key cannot silently suppress a send to another user or media type."""
    now = int(time.time())
    book = _load_send_ledger()
    ent = book.get(key)
    if ent and _ledger_entry_is_fresh(ent):
        if to_user_id and ent.get("to") and str(ent.get("to")) != str(to_user_id):
            raise LedgerKeyConflict(
                f"key {key!r} bound to recipient {ent.get('to')!r}, not {to_user_id!r}"
            )
        if kind and ent.get("kind") and str(ent.get("kind")) != str(kind):
            raise LedgerKeyConflict(
                f"key {key!r} bound to kind {ent.get('kind')!r}, not {kind!r}"
            )
        if _ledger_entry_is_sent(ent):
            return ent.get("client_id"), True
        if ent.get("status") == "intent" and ent.get("client_id"):
            return ent["client_id"], False
    client_id = f"muse-wechat-{random.randint(0, 0xFFFFFFFF):08x}"
    book = _prune_send_ledger(book, now)
    entry = {"client_id": client_id, "at": now, "status": "intent"}
    if to_user_id:
        entry["to"] = str(to_user_id)
    if kind:
        entry["kind"] = str(kind)
    book[key] = entry
    _write_send_ledger(book)
    return client_id, False


def _mark_send_ledger_sent(key, client_id, to_user_id=None, kind=None):
    """Flip a key's intent to 'sent' after a confirmed success."""
    now = int(time.time())
    book = _prune_send_ledger(_load_send_ledger(), now)
    prev = book.get(key) if isinstance(book.get(key), dict) else {}
    entry = {"client_id": client_id, "at": now,
             "status": "sent", "result": "ok"}
    eff_to = to_user_id or prev.get("to")
    eff_kind = kind or prev.get("kind")
    if eff_to:
        entry["to"] = str(eff_to)
    if eff_kind:
        entry["kind"] = str(eff_kind)
    book[key] = entry
    _write_send_ledger(book)


def _classify_send_response(data, require_message_id=False):
    """Shared send/proactive outcome rule: 'ok' | 'token_expired' | 'app_error'."""
    api_st = _classify_api_error(data)
    if api_st == "token_expired":
        return "token_expired"
    if api_st != "ok":
        return "app_error"
    if require_message_id and not data.get("message_id"):
        return "app_error"
    return "ok"


def _proactive_needs_tokenless_retry(data, require_message_id=False):
    """Decide whether a failed proactive send looks like a stale context_token
    and is eligible for one tokenless retry (reusing the same client_id)."""
    if not isinstance(data, dict):
        return False
    outcome = _classify_send_response(data, require_message_id)
    if outcome == "ok" or outcome == "token_expired":
        return False
    if data.get("ret") == -2:
        return True
    errmsg = str(data.get("errmsg", "")).lower()
    return any(tok in errmsg for tok in ("prepare failed", "context_token", "context token"))


def _validate_send_text(text, from_stdin=False):
    """Reject empty text, and (for positional CLI args only) text that looks
    like a misplaced '--flag' such as '--key' when '-' was omitted.
    Legitimate stdin content starting with '---' or '-- comment' is allowed."""
    if text is None or text.strip() == "":
        return "SEND_TEXT_EMPTY"
    if not from_stdin and re.match(r"^--[a-zA-Z]", text.strip()):
        return "SEND_TEXT_LOOKS_LIKE_FLAG"
    return None


def _prepare_send_intent(direction, to_user_id, kind, key):
    """Resolve or allocate client_id for a keyed/unkeyed send.
    Returns (client_id, already_sent, error_exit_code_or_None)."""
    if not key:
        return f"muse-wechat-{random.randint(0, 0xFFFFFFFF):08x}", False, None
    try:
        client_id, already_sent = _resolve_send_intent(key, to_user_id=to_user_id, kind=kind)
    except LedgerKeyConflict as e:
        _audit_send(direction, to_user_id, None, "ledger_conflict",
                    error=type(e).__name__)
        print(f"LEDGER_KEY_CONFLICT:{e}")
        return None, False, 1
    except LedgerCorrupt as e:
        _audit_send(direction, to_user_id, None, "ledger_error",
                    error=type(e).__name__)
        print(f"LEDGER_CORRUPT:{e}")
        return None, False, 1
    except Exception as e:
        _audit_send(direction, to_user_id, None, "ledger_error",
                    error=type(e).__name__)
        print(f"LEDGER_ERROR:{e}")
        return None, False, 1
    if already_sent:
        print("SEND_ALREADY_SENT")
        return client_id, True, 0
    return client_id, False, None


@_keyed_send_locked
def cmd_proactive(to_user_id, text, key=None):
    """主动推送：先用缓存的 context_token，识别为上下文失效时去掉 token 重试一次。"""
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    from_stdin = (text == "-")
    if from_stdin:
        text = sys.stdin.read()
    _text_err = _validate_send_text(text, from_stdin=from_stdin)
    if _text_err:
        _audit_send("proactive", to_user_id, None, "refused", error=_text_err)
        print(f"{_text_err}: refusing to send empty or flag-like text")
        return 1
    contacts = load_contacts()
    ctx = (contacts.get(to_user_id) or {}).get("context_token")
    if not ctx:
        print("NO_CONTEXT_TOKEN")
        return 1
    client_id, already_sent, err_rc = _prepare_send_intent("proactive", to_user_id, "text", key)
    if err_rc is not None:
        return err_rc
    try:
        t0 = time.time()
        data = _send_raw(to_user_id, ctx, text, token, client_id=client_id)
    except Exception as e:
        _audit_send("proactive", to_user_id, client_id, "exception",
                    error=type(e).__name__, attempt=1)
        print(f"SEND_ERROR:{e}")
        return 1
    outcome = _classify_send_response(data, require_message_id=True)
    retry = _proactive_needs_tokenless_retry(data, require_message_id=True)
    _audit_send("proactive", to_user_id, client_id,
                "ok" if outcome == "ok" else "app_error",
                elapsed_ms=int((time.time() - t0) * 1000), attempt=1)
    if outcome == "token_expired":
        return _report_token_status()
    if retry:
        print(f"RETRY_WITHOUT_TOKEN:{str(data.get('errmsg', ''))[:80]}", flush=True)
        try:
            t0 = time.time()
            data = _send_raw(to_user_id, None, text, token, client_id=client_id)
        except Exception as e:
            _audit_send("proactive", to_user_id, client_id, "exception",
                        error=type(e).__name__, attempt=2)
            print(f"SEND_ERROR:{e}")
            return 1
        outcome = _classify_send_response(data, require_message_id=True)
        _audit_send("proactive", to_user_id, client_id,
                    "ok" if outcome == "ok" else "app_error",
                    elapsed_ms=int((time.time() - t0) * 1000), attempt=2)
        if outcome == "token_expired":
            return _report_token_status()
    if outcome != "ok":
        print(f"PROACTIVE_FAILED:{str(data)[:200]}")
        return 1
    if key:
        try:
            _mark_send_ledger_sent(key, client_id, to_user_id=to_user_id, kind="text")
        except Exception as e:
            _audit_send("proactive", to_user_id, client_id, "ledger_error",
                        error=type(e).__name__)
            print(f"LEDGER_WRITE_FAILED:{e}")
            return 1
    if data.get("message_id"):
        _quote_cache_upsert({str(data["message_id"]): {
            "text": text, "kind": "text", "from": "bot",
            "at": int(time.time())}})
        _record_delivery_pending(str(data["message_id"]), to_user_id,
                                 client_id, "text")
    _clear_token_stale()
    print("PROACTIVE_OK")
    return 0


@_keyed_send_locked
def cmd_send(to_user_id, context_token, text, key=None):
    """发送回复。网络层失败时用相同 client_id 最多重试一次；应用层明确失败不重试。"""
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    from_stdin = (text == "-")
    if from_stdin:
        text = sys.stdin.read()
    _text_err = _validate_send_text(text, from_stdin=from_stdin)
    if _text_err:
        _audit_send("send", to_user_id, None, "refused", error=_text_err)
        print(f"{_text_err}: refusing to send empty or flag-like text")
        return 1
    client_id, already_sent, err_rc = _prepare_send_intent("send", to_user_id, "text", key)
    if err_rc is not None:
        return err_rc
    body = {
        "msg": {
            "from_user_id": "",
            "to_user_id": to_user_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "item_list": [{"type": 1, "text_item": {"text": text}}],
        },
        "base_info": {"channel_version": CHANNEL_VERSION},
    }
    if context_token:
        body["msg"]["context_token"] = context_token
    for attempt in (1, 2):
        try:
            t0 = time.time()
            data = api("POST", "ilink/bot/sendmessage", body, token=token, timeout=40)
        except Exception as e:
            _audit_send("send", to_user_id, client_id, "exception",
                        error=type(e).__name__, attempt=attempt)
            if attempt == 1:
                time.sleep(5)
                continue
            print(f"SEND_ERROR:{e}")
            return 1
        outcome = _classify_send_response(data, require_message_id=True)
        _audit_send("send", to_user_id, client_id,
                    "ok" if outcome == "ok" else "app_error",
                    elapsed_ms=int((time.time() - t0) * 1000), attempt=attempt)
        if outcome == "token_expired":
            return _report_token_status()
        if outcome != "ok":
            print(f"SEND_FAILED:{str(data)[:200]}")
            return 1
        if key:
            try:
                _mark_send_ledger_sent(key, client_id, to_user_id=to_user_id, kind="text")
            except Exception as e:
                _audit_send("send", to_user_id, client_id, "ledger_error",
                            error=type(e).__name__, attempt=attempt)
                print(f"LEDGER_WRITE_FAILED:{e}")
                return 1
        if data.get("message_id"):
            _quote_cache_upsert({str(data["message_id"]): {
                "text": text, "kind": "text", "from": "bot",
                "at": int(time.time())}})
            _record_delivery_pending(str(data["message_id"]), to_user_id,
                                     client_id, "text")
        _clear_token_stale()
        print("SEND_OK")
        return 0


def _typing_ticket(to_user_id, token, force=False):
    """取（或刷新）某用户的 typing_ticket，加锁按字段合并缓存在 contacts 里（TTL 9 分钟）。
    Returns (ticket_or_None, token_expired_bool)."""
    contacts = load_contacts()
    entry = contacts.get(to_user_id) or {}
    now = int(time.time())
    if (not force and entry.get("typing_ticket")
            and now - int(entry.get("typing_ticket_at", 0) or 0) < 540):
        return entry["typing_ticket"], False
    ctx = entry.get("context_token")
    if not ctx:
        return None, False
    data = api("POST", "ilink/bot/getconfig",
               {"ilink_user_id": to_user_id, "context_token": ctx,
                "base_info": {"channel_version": CHANNEL_VERSION}},
               token=token, timeout=15)
    if _classify_api_error(data) == "token_expired":
        return None, True
    ticket = data.get("typing_ticket") if isinstance(data, dict) else None
    if ticket:
        _update_contacts({to_user_id: {
            "typing_ticket": ticket,
            "typing_ticket_at": now,
        }})
    return ticket, False


def cmd_typing(to_user_id, status_word):
    """显示/取消"正在输入"状态：status_word = start | stop。"""
    status = {"start": 1, "stop": 2}.get(status_word)
    if status is None:
        print("TYPING_BAD_STATUS")
        return 2
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    try:
        ticket, expired = _typing_ticket(to_user_id, token)
        if expired:
            return _report_token_status()
        if not ticket:
            print("NO_TYPING_TICKET")
            return 1
        data = api("POST", "ilink/bot/sendtyping",
                   {"ilink_user_id": to_user_id, "typing_ticket": ticket,
                    "status": status,
                    "base_info": {"channel_version": CHANNEL_VERSION}},
                   token=token, timeout=15)
        st1 = _classify_api_error(data)
        if st1 == "token_expired":
            return _report_token_status()
        if st1 != "ok":
            ticket, expired = _typing_ticket(to_user_id, token, force=True)
            if expired:
                return _report_token_status()
            if not ticket:
                print("NO_TYPING_TICKET")
                return 1
            data = api("POST", "ilink/bot/sendtyping",
                       {"ilink_user_id": to_user_id, "typing_ticket": ticket,
                        "status": status,
                        "base_info": {"channel_version": CHANNEL_VERSION}},
                       token=token, timeout=15)
            st2 = _classify_api_error(data)
            if st2 == "token_expired":
                return _report_token_status()
            if st2 != "ok":
                print(f"TYPING_FAILED:{str(data)[:200]}")
                return 1
    except Exception as e:
        print(f"TYPING_ERROR:{e}")
        return 1
    print("TYPING_OK")
    return 0


def _aes_ecb_encrypt(data: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives.padding import PKCS7
    padder = PKCS7(128).padder()
    padded = padder.update(data) + padder.finalize()
    enc = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
    return enc.update(padded) + enc.finalize()


def _send_item_raw(to_user_id, context_token, item, token, client_id=None):
    """sendmessage 的通用封装：item 是任意 MessageItem（文本/图片/文件）。"""
    if client_id is None:
        client_id = f"muse-wechat-{random.randint(0, 0xFFFFFFFF):08x}"
    body = {
        "msg": {
            "from_user_id": "",
            "to_user_id": to_user_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "item_list": [item],
        },
        "base_info": {"channel_version": CHANNEL_VERSION},
    }
    if context_token:
        body["msg"]["context_token"] = context_token
    return api("POST", "ilink/bot/sendmessage", body, token=token, timeout=40)


def _upload_media(to_user_id, data, media_type, token):
    """把媒体字节加密上传到微信 CDN。返回构造消息 item 所需的字段 dict。
    协议要点（实测）：getuploadurl 的 aeskey 传 hex 字符串；消息里
    CDNMedia.aes_key 用 base64(hex 字符串)；CDN 上传响应头 x-encrypted-param
    即下载参数。"""
    import hashlib
    from urllib.parse import quote
    key = os.urandom(16)
    aeskey_hex = key.hex()
    filekey = "%032x" % random.getrandbits(128)
    ciphertext = _aes_ecb_encrypt(data, key)
    # 注意：getuploadurl 的 media_type 是另一套枚举（1=IMG, 2=VID, 3=FILE, 4=VOICE），
    # 与消息 item 类型（2=IMAGE, 4=FILE）不同，必须映射。
    upload_type = {2: 1, 3: 4, 4: 3, 5: 2}[media_type]
    body = {
        "filekey": filekey,
        "media_type": upload_type,
        "to_user_id": to_user_id,
        "rawsize": len(data),
        "rawfilemd5": hashlib.md5(data).hexdigest(),
        "filesize": len(ciphertext),
        "aeskey": aeskey_hex,
        "no_need_thumb": True,
        "base_info": {"channel_version": CHANNEL_VERSION},
    }
    r = api("POST", "ilink/bot/getuploadurl", body, token=token, timeout=20)
    up_st = _classify_api_error(r)
    if up_st == "token_expired":
        raise _TokenExpiredError("getuploadurl returned -14")
    if up_st != "ok":
        raise RuntimeError(f"getuploadurl api error: {str(r)[:200]}")
    upload_param = r.get("upload_param")
    full_url = r.get("upload_full_url")
    if not upload_param and not full_url:
        raise RuntimeError(f"getuploadurl no upload_param: {str(r)[:200]}")
    # Prefer a server-provided full upload URL when present; fall back
    # to the constructed CDN URL otherwise.
    url = full_url or (
        f"{CDN_BASE_URL}/upload?encrypted_query_param="
        f"{quote(upload_param, safe='')}&filekey={filekey}")
    _validate_trusted_url(url, purpose="media upload")
    req = urllib.request.Request(url, data=ciphertext, method="POST",
                                 headers={"Content-Type": "application/octet-stream"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        download_param = resp.headers.get("x-encrypted-param")
    if not download_param:
        raise RuntimeError("CDN upload: no x-encrypted-param header")
    return {
        "media": {"encrypt_query_param": download_param,
                  "aes_key": base64.b64encode(aeskey_hex.encode("ascii")).decode("ascii"),
                  "encrypt_type": 1},
        "md5": body["rawfilemd5"],
        "rawsize": len(data),
        "cipher_size": len(ciphertext),
    }


def _media_item(path, up, media_type, playtime_ms=0):
    if media_type == 2:  # IMAGE
        return {"type": 2, "image_item": {"media": up["media"],
                                          "mid_size": up["cipher_size"]}}
    if media_type == 3:  # VOICE (experimental): audio must be SILK@24kHz
        # NOTE: the iLink channel silently drops outbound voice items —
        # the API returns success but the client never shows them
        # (verified live 2026-10-22; other SDKs document the same).
        # Kept for completeness; send audio as FILE (wav) instead.
        return {"type": 3, "voice_item": {"media": up["media"],
                                          "encode_type": 6,
                                          "bits_per_sample": 16,
                                          "sample_rate": 24000,
                                          "playtime": int(playtime_ms)}}
    if media_type == 5:  # VIDEO (thumb optional: getuploadurl says no_need_thumb)
        return {"type": 5, "video_item": {"media": up["media"],
                                          "video_size": up["cipher_size"]}}
    # FILE
    return {"type": 4, "file_item": {"media": up["media"],
                                     "file_name": os.path.basename(path),
                                     "md5": up["md5"],
                                     "len": str(up["rawsize"])}}


@_keyed_send_locked
def cmd_send_media(to_user_id, context_token, path, media_type, playtime_ms=0, key=None):
    """发送图片/视频/文件（回复模式，需 context_token）。"""
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    try:
        if os.path.getsize(path) > MEDIA_MAX_BYTES:
            print(f"MEDIA_TOO_LARGE:{os.path.basename(path)} exceeds "
                  f"{MEDIA_MAX_BYTES} bytes, refusing to read it fully "
                  f"into memory")
            return 1
    except OSError as e:
        print(f"MEDIA_READ_ERROR:{e}")
        return 1
    try:
        with open(path, "rb") as f:
            data = f.read()
    except Exception as e:
        print(f"MEDIA_READ_ERROR:{e}")
        return 1
    media_kind = ITEM_TYPE_NAMES.get(media_type, "file")
    client_id, already_sent, err_rc = _prepare_send_intent("media", to_user_id, media_kind, key)
    if err_rc is not None:
        return err_rc
    try:
        up = _upload_media(to_user_id, data, media_type, token)
        item = _media_item(path, up, media_type, playtime_ms)
    except _TokenExpiredError:
        _audit_send("media", to_user_id, client_id, "app_error",
                    error="TokenExpired", attempt=1)
        return _report_token_status()
    except Exception as e:
        _audit_send("media", to_user_id, client_id, "exception",
                    error=type(e).__name__, attempt=1)
        print(f"SEND_ERROR:{e}")
        return 1
    data_resp = None
    for attempt in (1, 2):
        try:
            t0 = time.time()
            data_resp = _send_item_raw(to_user_id, context_token, item, token,
                                       client_id=client_id)
            break
        except Exception as e:
            _audit_send("media", to_user_id, client_id, "exception",
                        error=type(e).__name__, attempt=attempt)
            if attempt == 1:
                time.sleep(3)
                continue
            print(f"SEND_ERROR:{e}")
            return 1
    outcome = _classify_send_response(data_resp, require_message_id=True)
    _audit_send("media", to_user_id, client_id,
                "ok" if outcome == "ok" else "app_error",
                elapsed_ms=int((time.time() - t0) * 1000))
    if outcome == "token_expired":
        return _report_token_status()
    if outcome != "ok":
        print(f"SEND_FAILED:{str(data_resp)[:200]}")
        return 1
    if key:
        try:
            _mark_send_ledger_sent(key, client_id, to_user_id=to_user_id, kind=media_kind)
        except Exception as e:
            _audit_send("media", to_user_id, client_id, "ledger_error",
                        error=type(e).__name__)
            print(f"LEDGER_WRITE_FAILED:{e}")
            return 1
    if data_resp.get("message_id"):
        _quote_cache_upsert({str(data_resp["message_id"]): {
            "text": os.path.basename(path),
            "kind": media_kind,
            "from": "bot", "at": int(time.time()),
            "media_path": os.path.abspath(path)}})
        _record_delivery_pending(str(data_resp["message_id"]), to_user_id,
                                 client_id, "media")
    _clear_token_stale()
    print("SEND_OK")
    return 0


@_keyed_send_locked
def cmd_proactive_media(to_user_id, path, media_type, playtime_ms=0, key=None):
    """主动推送图片/视频/文件：先用缓存 context_token，识别为上下文失效时去掉 token 重试一次。"""
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    contacts = load_contacts()
    ctx = (contacts.get(to_user_id) or {}).get("context_token")
    if not ctx:
        print("NO_CONTEXT_TOKEN")
        return 1
    try:
        if os.path.getsize(path) > MEDIA_MAX_BYTES:
            print(f"MEDIA_TOO_LARGE:{os.path.basename(path)} exceeds "
                  f"{MEDIA_MAX_BYTES} bytes, refusing to read it fully "
                  f"into memory")
            return 1
    except OSError as e:
        print(f"MEDIA_READ_ERROR:{e}")
        return 1
    try:
        with open(path, "rb") as f:
            data = f.read()
    except Exception as e:
        print(f"MEDIA_READ_ERROR:{e}")
        return 1
    media_kind = ITEM_TYPE_NAMES.get(media_type, "file")
    client_id, already_sent, err_rc = _prepare_send_intent("media", to_user_id, media_kind, key)
    if err_rc is not None:
        return err_rc
    try:
        up = _upload_media(to_user_id, data, media_type, token)
        item = _media_item(path, up, media_type, playtime_ms)
        t0 = time.time()
        data_resp = _send_item_raw(to_user_id, ctx, item, token, client_id=client_id)
    except _TokenExpiredError:
        _audit_send("media", to_user_id, client_id, "app_error",
                    error="TokenExpired", attempt=1)
        return _report_token_status()
    except Exception as e:
        _audit_send("media", to_user_id, client_id, "exception",
                    error=type(e).__name__, attempt=1)
        print(f"SEND_ERROR:{e}")
        return 1
    outcome = _classify_send_response(data_resp, require_message_id=True)
    retry = _proactive_needs_tokenless_retry(data_resp, require_message_id=True)
    _audit_send("media", to_user_id, client_id,
                "ok" if outcome == "ok" else "app_error",
                elapsed_ms=int((time.time() - t0) * 1000), attempt=1)
    if outcome == "token_expired":
        return _report_token_status()
    if retry:
        try:
            t0 = time.time()
            data_resp = _send_item_raw(to_user_id, None, item, token,
                                       client_id=client_id)
        except Exception as e:
            _audit_send("media", to_user_id, client_id, "exception",
                        error=type(e).__name__, attempt=2)
            print(f"SEND_ERROR:{e}")
            return 1
        outcome = _classify_send_response(data_resp, require_message_id=True)
        _audit_send("media", to_user_id, client_id,
                    "ok" if outcome == "ok" else "app_error",
                    elapsed_ms=int((time.time() - t0) * 1000), attempt=2)
        if outcome == "token_expired":
            return _report_token_status()
    if outcome != "ok":
        print(f"PROACTIVE_FAILED:{str(data_resp)[:200]}")
        return 1
    if key:
        try:
            _mark_send_ledger_sent(key, client_id, to_user_id=to_user_id, kind=media_kind)
        except Exception as e:
            _audit_send("media", to_user_id, client_id, "ledger_error",
                        error=type(e).__name__)
            print(f"LEDGER_WRITE_FAILED:{e}")
            return 1
    if data_resp.get("message_id"):
        _quote_cache_upsert({str(data_resp["message_id"]): {
            "text": os.path.basename(path),
            "kind": media_kind,
            "from": "bot", "at": int(time.time()),
            "media_path": os.path.abspath(path)}})
        _record_delivery_pending(str(data_resp["message_id"]), to_user_id,
                                 client_id, "media")
    _clear_token_stale()
    print("PROACTIVE_OK")
    return 0


def _fmt_age(seconds):
    seconds = max(0, int(seconds))
    if seconds < 90:
        return f"{seconds}s"
    if seconds < 5400:
        return f"{seconds // 60}m"
    if seconds < 172800:
        return f"{seconds // 3600}h"
    return f"{seconds // 86400}d"


def _queue_count(path):
    """(count, corrupt): a queue file that exists but does not
    parse is corrupt — never report it as empty, or a stuck batch
    looks like a drained queue. Same strict shape rule as the hook
    script's queue_count: top level must be an object and .msgs
    must be an array. A parseable-but-misshapen file (e.g.
    {"msgs": "invalid"}) is corrupt too — counting a string's
    length as a message count used to report phantom backlog.
    Shared by health and stats."""
    try:
        with open(path) as f:
            data = json.load(f)
    except FileNotFoundError:
        return 0, False
    except Exception:
        return 0, True
    if not isinstance(data, dict) or not isinstance(data.get("msgs"), list):
        return 0, True
    return len(data["msgs"]), False


# Shared-context snapshot freshness (design C6): health reports the
# snapshot's version and age, and warns when it has not been refreshed
# for over 12 hours — otherwise a silently dead generator is invisible.
# Missing is only a line, not a warning: a deploy without the snapshot
# generator is a valid state, and the Worker silently skips a missing
# snapshot anyway. A present-but-unreadable header is a warning: the
# file exists, so something is wrong with it.
SNAPSHOT_STALE_SECONDS = 12 * 3600


def _shared_context_snapshot_status(state_dir, now):
    """(line, warning): one health line for the shared-context snapshot
    plus a warning string (or None). Never raises."""
    path = os.path.join(state_dir, "shared-context.md")
    try:
        with open(path) as f:
            header = f.read(4096)
    except FileNotFoundError:
        return ("snapshot: not configured (optional shared-context.md)", None)
    except Exception:
        return ("snapshot: unreadable (shared-context.md could not be read)",
                "shared-context snapshot could not be read")
    version = None
    updated_at = None
    for ln in header.splitlines():
        if ln.startswith("version:"):
            version = ln.split(":", 1)[1].strip()
        elif ln.startswith("updated_at:"):
            updated_at = ln.split(":", 1)[1].strip()
    if not updated_at:
        return ("snapshot: unreadable (no updated_at in header)",
                "shared-context snapshot header has no usable updated_at")
    try:
        ts = datetime.fromisoformat(
            updated_at.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return ("snapshot: unreadable (updated_at is not ISO-8601)",
                "shared-context snapshot updated_at is not parseable: "
                f"{updated_at[:40]}")
    age = max(0, now - int(ts))
    ver = f"v{version}" if version else "unversioned"
    line = f"snapshot: {ver}, {_fmt_age(age)} old"
    if age > SNAPSHOT_STALE_SECONDS:
        return (line,
                "shared-context snapshot is stale: last updated "
                f"{_fmt_age(age)} ago (> 12h) — the generator may have stopped")
    return (line, None)


def cmd_health(offline=False):
    """Self-check: auth, owners, state integrity, live token probe, queue, poll log.
    Exit code 0 = healthy, 1 = warnings, 2 = broken."""
    now = int(time.time())
    lines, warnings, problems = [], [], []
    lines.append(f"version: {VERSION} (upstream {UPSTREAM_VERSION}@{UPSTREAM_COMMIT})")
    s_st, s = _json_file_state(SESSION_FILE, expected_type=dict)
    s = s if s_st == "ok" else {}
    token = s.get("bot_token")
    if s_st == "corrupt":
        problems.append(f"session file is corrupt: {SESSION_FILE}")
    elif not token:
        problems.append("not logged in: no bot_token in session, QR login needed")
    elif s.get("login_at"):
        lines.append(f"auth: logged in (QR scanned {_fmt_age(now - s['login_at'])} ago)")
    else:
        lines.append("auth: logged in (login time unknown)")

    stale = _load_token_stale()
    if stale:
        try:
            stale_age = max(0, now - int(stale.get("first_seen", now)))
        except (TypeError, ValueError):
            stale_age = 0
        if stale_age >= TOKEN_STALE_WINDOW:
            problems.append(f"token expired (persistent -14 for {_fmt_age(stale_age)}), re-scan needed")
        else:
            warnings.append(f"token stale backoff active ({_fmt_age(stale_age)} elapsed)")

    owner_st, owners, owner_raw = load_owner_state()
    owner = owner_raw.get("owner_id") or (sorted(owners)[0] if owners else None)
    if owner_st == "corrupt":
        problems.append(f"owner file is corrupt: {_owner_path()}")
    elif owner_st in ("missing", "empty"):
        problems.append("no allowlisted owner configured: run `ilink.py bind` first")
    lines.append(f"owners: {len(owners)} allowlisted")

    bs_st, _ = _json_file_state(_bind_state_path(), expected_type=dict)
    if bs_st == "corrupt":
        problems.append(f"bind state is corrupt: {_bind_state_path()}")
    elif bs_st == "ok":
        warnings.append("incomplete bind_state.json present: re-run `ilink.py bind` to finish welcome/commit")

    c_st, contacts = _json_file_state(CONTACTS_FILE, expected_type=dict)
    if c_st == "corrupt":
        warnings.append(f"contacts cache is corrupt: {CONTACTS_FILE}")
        contacts = {}
    else:
        contacts = contacts or {}

    if token and not offline:
        ctx = (contacts.get(owner) or {}).get("context_token") if owner else None
        if not ctx:
            lines.append("probe: skipped (no cached owner context_token)")
            warnings.append("live probe skipped: no cached owner context_token yet (proactive unavailable until owner sends a message)")
        else:
            try:
                data = api("POST", "ilink/bot/getconfig",
                           {"ilink_user_id": owner, "context_token": ctx,
                            "base_info": {"channel_version": CHANNEL_VERSION}},
                           token=token, timeout=12)
                probe_st = _classify_api_error(data)
                if probe_st == "token_expired":
                    problems.append("token expired (getconfig -14), re-scan needed")
                elif probe_st == "ok" and isinstance(data, dict) and data.get("typing_ticket"):
                    lines.append("probe: token valid (getconfig OK)")
                else:
                    warnings.append(f"probe result unclear: {str(data)[:80]}")
            except Exception as e:
                warnings.append(f"probe failed (network?): {type(e).__name__}")
    elif token:
        lines.append("probe: skipped (--offline; network and token not verified)")

    state_dir = _hook_state_dir()
    pend = os.path.join(state_dir, "ilink-pending.json")
    proc = os.path.join(state_dir, "ilink-processing.json")
    c_pend = os.path.join(state_dir, "ilink-commit-pending.json")

    pend_n, pend_corrupt = _queue_count(pend)
    if pend_corrupt:
        warnings.append(
            f"pending queue is corrupt (unparseable JSON): {pend} — "
            "the hook quarantines it on its next run; inspect it there")
    elif pend_n > 0:
        lines.append(f"queue: {pend_n} message(s) pending")
    else:
        lines.append("queue: nothing pending")

    pst_raw, pdata_raw = _read_queue_obj(pend)
    if os.path.exists(c_pend) or (pst_raw == "ok" and pdata_raw.get("commit") is not None):
        warnings.append("uncommitted inbound batch pending commit (will retry on next watch cycle)")

    if os.path.exists(proc):
        prst, prdata = _read_queue_obj(proc)
        if prst == "corrupt":
            warnings.append(f"processing queue is corrupt: {proc}")
        else:
            claimed_age = _processing_lease_age(proc, prdata, now)
            if claimed_age > QUEUE_STALE_DEFAULT_SECS:
                warnings.append(
                    f"processing claimed {_fmt_age(claimed_age)} ago, still not done "
                    "(worker may be stuck)")
            else:
                lines.append(f"queue: processing in flight ({_fmt_age(claimed_age)})")
    else:
        lines.append("queue: nothing processing")

    snap_line, snap_warn = _shared_context_snapshot_status(state_dir, now)
    lines.append(snap_line)
    if snap_warn:
        warnings.append(snap_warn)

    seen_st, seen_data = _json_file_state(SEEN_FILE, expected_type=list)
    if seen_st == "corrupt":
        problems.append(f"seen_ids file is corrupt: {SEEN_FILE}")
    else:
        lines.append(f"dedupe: {len(seen_data or [])} message ids recorded")

    try:
        with open(os.path.join(BRIDGE, "unknown_senders.json")) as f:
            unknown = json.load(f)
        if isinstance(unknown, dict) and unknown:
            lines.append(f"unknown senders: {len(unknown)} awaiting approval "
                         "(unknown_senders.json)")
    except Exception:
        pass
    try:
        _load_send_ledger()
    except LedgerCorrupt:
        warnings.append(
            "send ledger is corrupt (unparseable or invalid entry): "
            f"{SEND_LEDGER_FILE} — keyed sends abort until it is "
            "inspected or moved away")

    poll_log = os.path.join(BRIDGE, "poll.log")
    if os.path.exists(poll_log):
        try:
            with open(poll_log, "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - 8192))
                tail = [ln.strip() for ln in
                        f.read().decode("utf-8", "replace").splitlines()
                        if ln.strip()]
            if tail:
                lines.append(f"poll: last log {tail[-1][:90]}")
        except Exception:
            pass

    for w in warnings:
        lines.append(f"WARN: {w}")
    for p in problems:
        lines.append(f"BAD: {p}")
    if problems:
        lines.append("verdict: BAD")
        print("\n".join(lines))
        return 2
    if warnings:
        lines.append("verdict: WARNINGS")
        print("\n".join(lines))
        return 1
    lines.append("verdict: OK")
    print("\n".join(lines))
    return 0


# 1x1 transparent PNG (base64) for the smoke-test media leg: a real
# image upload through the encrypted CDN path, nearly invisible to the
# owner, and self-describing via the text leg sent just before it.
_SMOKE_PNG_B64 = (
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk"
    "+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
)
_SMOKE_TEXT = ("🔥 冒烟测试：这条是 ilink.py smoke-test 发出的测试消息，"
               "下一条是测试图片，收到请忽略。")


def cmd_smoke_test(no_send=False, to_user_id=None):
    """End-to-end chain check, beyond health's local-state snapshot:
    login probe, local receive readiness, a real proactive text +
    image to the owner (unless --no-send), and send-ledger
    readability. Prints one SMOKE line per check and SMOKE_OK /
    SMOKE_FAILED; exit 0 only when nothing FAILED (SKIP does not
    fail). The send legs deliberately reuse cmd_proactive /
    cmd_proactive_media — the exact production paths, including the
    tokenless retry — so a PASS means the real chain works, not a
    rehearsal of it. No --key: every run must really send, or a
    repeat run would print SEND_ALREADY_SENT and prove nothing. The
    test image lives in a temp dir (not MEDIA_DIR) so it never enters
    media retention; the quote-cache entry it leaves behind points at
    a deleted path, same as any pruned media."""
    results = []  # (name, status, detail)

    def _check(name, status, detail=""):
        results.append((name, status, detail))

    # -- target: explicit --to wins, else the primary owner.
    target = to_user_id
    if not target:
        try:
            with open(os.path.join(BRIDGE, "owner.json")) as f:
                target = json.load(f).get("owner_id")
        except Exception:
            target = None
        if not target:
            owners = load_owner_ids()
            target = sorted(owners)[0] if owners else None

    # -- login: session token + the same live getconfig probe health
    # uses (no side effects, does not touch the message cursor).
    # Deliberately NOT getupdates: that is a ~35s long-poll hold, and
    # a fetch that is never committed would just be redelivered.
    # A diagnostic reports only: on -14 it must NOT call
    # _report_token_status, which would flip the token-stale state
    # machine as a side effect.
    s = load_session()
    token = s.get("bot_token")
    if not token:
        _check("login", "FAIL", "not logged in: no bot_token in session")
    else:
        ctx = (load_contacts().get(target) or {}).get("context_token") if target else None
        if not ctx:
            _check("login", "SKIP", "no cached owner context_token for probe")
        else:
            try:
                data = api("POST", "ilink/bot/getconfig",
                           {"ilink_user_id": target, "context_token": ctx,
                            "base_info": {"channel_version": CHANNEL_VERSION}},
                           token=token, timeout=12)
            except Exception as e:
                _check("login", "FAIL", f"probe failed: {type(e).__name__}")
            else:
                probe_st = _classify_api_error(data)
                if probe_st == "token_expired":
                    _check("login", "FAIL", "token expired (getconfig -14)")
                elif probe_st == "ok" and isinstance(data, dict) and data.get("typing_ticket"):
                    _check("login", "PASS", "getconfig OK")
                else:
                    _check("login", "FAIL", f"probe unclear: {str(data)[:80]}")

    # -- receive: local readiness of the inbound path (dirs writable,
    # session parses).
    _ensure_data_dirs()
    recv_problems = []
    if not (os.path.isdir(BRIDGE) and os.access(BRIDGE, os.W_OK)):
        recv_problems.append("data dir not writable")
    if not (os.path.isdir(MEDIA_DIR) and os.access(MEDIA_DIR, os.W_OK)):
        recv_problems.append("media dir not writable")
    try:
        with open(SESSION_FILE) as f:
            sdata = json.load(f)
        if not isinstance(sdata, dict):
            recv_problems.append("session is not an object")
    except FileNotFoundError:
        recv_problems.append("no session file")
    except Exception as e:
        recv_problems.append(f"session unreadable: {type(e).__name__}")
    if recv_problems:
        _check("receive", "FAIL", "; ".join(recv_problems))
    else:
        _check("receive", "PASS", "dirs writable, session parses")

    # -- send / media: real proactive legs, their stdout swallowed so
    # the report stays one line per check; return codes decide, with
    # the swallowed last line as the failure detail when present.
    def _run_leg(func, *args):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = func(*args)
        out = buf.getvalue().strip().splitlines()
        return code, (out[-1][:80] if out else f"exited {code}")

    if no_send:
        _check("send", "SKIP", "--no-send")
        _check("media", "SKIP", "--no-send")
    elif not target:
        _check("send", "FAIL", "no owner configured (bind first)")
        _check("media", "SKIP", "no target to send to")
    else:
        code, detail = _run_leg(cmd_proactive, target, _SMOKE_TEXT)
        if code == 0:
            _check("send", "PASS", f"PROACTIVE_OK to {target}")
        else:
            _check("send", "FAIL", detail)
        tmp_path = None
        try:
            fd, tmp_path = tempfile.mkstemp(suffix=".png", prefix="ilink-smoke-")
            with os.fdopen(fd, "wb") as f:
                f.write(base64.b64decode(_SMOKE_PNG_B64))
            code, detail = _run_leg(cmd_proactive_media, target, tmp_path, 2)
            if code == 0:
                _check("media", "PASS", "proactive image OK")
            else:
                _check("media", "FAIL", detail)
        except Exception as e:
            _check("media", "FAIL", f"media leg error: {type(e).__name__}")
        finally:
            if tmp_path:
                with contextlib.suppress(OSError):
                    os.unlink(tmp_path)

    # -- ledger: a corrupt ledger fail-closes every keyed send, so it
    # is a chain failure here, not health's warning.
    try:
        book = _load_send_ledger()
    except LedgerCorrupt as e:
        _check("ledger", "FAIL", f"ledger corrupt: {e}")
    except Exception as e:
        _check("ledger", "FAIL", f"ledger unreadable: {type(e).__name__}")
    else:
        _check("ledger", "PASS", f"{len(book)} entries")

    for name, status, detail in results:
        print(f"SMOKE {name}: {status}" + (f" ({detail})" if detail else ""))
    passed = [n for n, st, _ in results if st == "PASS"]
    skipped = [n for n, st, _ in results if st == "SKIP"]
    failed = [n for n, st, _ in results if st == "FAIL"]
    print(f"SMOKE scope: passed=[{', '.join(passed)}] skipped=[{', '.join(skipped)}] failed=[{', '.join(failed)}]")
    if failed:
        print(f"SMOKE_FAILED: {', '.join(failed)}")
        return 1
    print("SMOKE_OK")
    return 0


def _hook_state_dir():
    """Canonical hook state dir — same expression and default as
    cmd_health and the example hook script (ILINK_HOOK_STATE is the
    legacy alias)."""
    return (os.environ.get("ILINK_HOOK_STATE_DIR")
            or os.environ.get("ILINK_HOOK_STATE")
            or os.path.expanduser("~/hooks/state"))


def cmd_watchdog(max_age_mins=WATCHDOG_MAX_AGE_MINS):
    """Dead-man's switch for the hook driver. The hook touches
    ilink-heartbeat on every run (quiet runs included — they write
    nothing to poll.log, so the heartbeat is the only proof the hook
    is alive). If the heartbeat is older than max_age_mins, or has
    never existed, the hook is presumed dead. Alert transitions are
    tracked in ilink-watchdog-state.json so a cron driver stays
    silent on healthy runs, reports the first stale sighting once
    (WATCHDOG_ALERT), repeats only as WATCHDOG_STALE, and reports
    recovery once (WATCHDOG_RECOVERED). A maintenance flag file
    ilink-watchdog-off silences everything — touch it while the
    bridge is intentionally stopped, remove it after. Exit 0 when
    fresh, recovered or disabled; 1 when stale."""
    state_dir = _hook_state_dir()
    if os.path.exists(os.path.join(state_dir, "ilink-watchdog-off")):
        print("WATCHDOG_DISABLED")
        return 0
    hb = os.path.join(state_dir, "ilink-heartbeat")
    now = int(time.time())
    try:
        age = now - int(os.stat(hb).st_mtime)
    except OSError:
        age = None
    state_path = os.path.join(state_dir, "ilink-watchdog-state.json")
    try:
        with open(state_path) as f:
            alerted = bool(json.load(f).get("alerted"))
    except Exception:
        alerted = False

    def _set_alerted(value):
        try:
            _atomic_write(state_path,
                          lambda f: json.dump({"alerted": value}, f),
                          mode=0o600)
        except Exception:
            pass

    stale_reasons = []
    max_age_secs = max_age_mins * 60
    if age is None:
        stale_reasons.append("no heartbeat yet")
    elif age > max_age_secs:
        stale_reasons.append(f"heartbeat {_fmt_age(age)} old")

    # Also detect business-level stalls even when the hook heartbeat is fresh:
    # long-stuck commit-pending or unclaimed pending backlog.
    c_pend = os.path.join(state_dir, "ilink-commit-pending.json")
    if os.path.exists(c_pend):
        try:
            cage = now - int(os.stat(c_pend).st_mtime)
            if cage > max(600, max_age_secs // 2):
                stale_reasons.append(f"commit-pending stuck {_fmt_age(cage)}")
        except OSError:
            pass
    pend = os.path.join(state_dir, "ilink-pending.json")
    pend_n, pend_corrupt = _queue_count(pend)
    if pend_corrupt:
        stale_reasons.append("pending queue corrupt")
    elif pend_n > 0:
        try:
            page = now - int(os.stat(pend).st_mtime)
            if page > max_age_secs:
                stale_reasons.append(f"{pend_n} pending msg(s) stuck {_fmt_age(page)}")
        except OSError:
            pass

    if stale_reasons:
        detail = "; ".join(stale_reasons)
        if not alerted:
            _set_alerted(True)
            print(f"WATCHDOG_ALERT:{detail}")
        else:
            print(f"WATCHDOG_STALE:{detail}")
        return 1
    if alerted:
        _set_alerted(False)
        print("WATCHDOG_RECOVERED")
        return 0
    print(f"WATCHDOG_OK:heartbeat {_fmt_age(age)} old")
    return 0


def cmd_rotate_chatlog():
    """Archive chatlog.md lines from strictly past months (< cur_month) into
    per-month files (chatlog-YYYY-MM.md) under a short file lock with 0600 perms."""
    path = os.path.join(BRIDGE, "chatlog.md")
    with _file_lock(CHATLOG_LOCK_FILE, best_effort=True):
        try:
            with open(path) as f:
                lines = f.readlines()
        except FileNotFoundError:
            print("ROTATE_NOTHING:no chatlog")
            return 0
        cur_month = time.strftime("%Y-%m", time.localtime())
        keep = []
        archived = {}
        current_target_month = None
        for line in lines:
            m = re.match(r"\[(\d{4}-\d{2})-\d{2}", line)
            if m:
                month = m.group(1)
                current_target_month = month if month < cur_month else None
            if current_target_month:
                archived.setdefault(current_target_month, []).append(line)
            else:
                keep.append(line)
        if not archived:
            print("ROTATE_NOTHING:nothing from past months")
            return 0
        try:
            for month, mls in sorted(archived.items()):
                arch_path = os.path.join(BRIDGE, f"chatlog-{month}.md")
                existing = ""
                if os.path.exists(arch_path):
                    with open(arch_path) as ef:
                        existing = ef.read()
                _atomic_write(arch_path,
                              lambda f, ex=existing, add=mls: (f.write(ex), f.writelines(add)),
                              mode=0o600)
            _atomic_write(path, lambda f: f.writelines(keep), mode=0o600)
        except OSError as e:
            print(f"ROTATE_FAILED:{type(e).__name__}")
            return 1
        total = sum(len(v) for v in archived.values())
        print(f"ROTATE_OK:archived {total} line(s) into "
              f"{len(archived)} month file(s)")
        return 0


def _verify_python_source(content):
    """Compile-check Python source in memory. Returns None if valid, else error string."""
    try:
        compile(content, "<rollback-verify>", "exec")
        return None
    except SyntaxError as e:
        return f"SyntaxError line {e.lineno}: {e.msg}"
    except Exception as e:
        return f"{type(e).__name__}: {e}"


def _verify_shell_source(content):
    """Syntax-check shell source via `bash -n`. Returns None if valid, else error string."""
    import subprocess
    try:
        proc = subprocess.run(
            ["bash", "-n"],
            input=content,
            capture_output=True,
            text=True,
            timeout=15,
        )
    except Exception as e:
        return f"{type(e).__name__}: {e}"
    if proc.returncode != 0:
        return (proc.stderr or proc.stdout or f"bash -n exit {proc.returncode}").strip()
    return None


def _copy_file(src, dst):
    """Atomically copy src to dst preserving file permissions."""
    mode = os.stat(src).st_mode & 0o777
    with open(src, "rb") as sf:
        data = sf.read()
    tmp = f"{dst}.tmp-{os.getpid()}-{threading.get_ident()}"
    fd = None
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
        with os.fdopen(fd, "wb") as df:
            fd = None
            df.write(data)
            df.flush()
        os.chmod(tmp, mode)
        os.replace(tmp, dst)
    except Exception:
        if fd is not None:
            with contextlib.suppress(OSError):
                os.close(fd)
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def _newest_backup(target):
    """Newest '<target>.bak-*' file by mtime, or None."""
    d = os.path.dirname(target) or "."
    base = os.path.basename(target) + ".bak-"
    try:
        names = os.listdir(d)
    except OSError:
        return None
    cands = [os.path.join(d, n) for n in names
             if n.startswith(base)
             and not os.path.islink(os.path.join(d, n))
             and os.path.isfile(os.path.join(d, n))]
    if not cands:
        return None
    return max(cands, key=lambda p: os.stat(p).st_mtime)


def _hook_requires_queue_cli(watch_content):
    return "queue commit-pending" in watch_content or "queue status" in watch_content


def _ilink_supports_queue_cli(py_content):
    return "def cmd_queue(" in py_content


def cmd_rollback(hook_dir=None, script_path=None):
    """Restore ilink.py (and matching hook scripts) from the newest .bak-*
    backup next to each file. Verifies syntax AND CLI contract compatibility
    between ilink.py and ilink-watch.sh before swapping, and compensates on
    mid-swap failure."""
    if script_path is None:
        script_path = os.path.abspath(__file__)
    default_hook_dir = os.path.join(os.path.dirname(script_path), "examples", "muse-hook")
    eff_hook_dir = hook_dir
    if eff_hook_dir is None and os.path.isdir(default_hook_dir):
        # Auto-include sibling hook dir when hook backups exist alongside it
        if all(_newest_backup(os.path.join(default_hook_dir, n)) for n in HOOK_SCRIPT_FILES):
            eff_hook_dir = default_hook_dir
    targets = [("ilink.py", script_path)]
    if eff_hook_dir:
        for name in HOOK_SCRIPT_FILES:
            targets.append((name, os.path.join(eff_hook_dir, name)))
    plan = []  # (kind, target, backup, content)
    for kind, target in targets:
        backup = _newest_backup(target)
        if backup is None:
            print(f"ROLLBACK_FAILED:no-backup:{kind}")
            return 1
        try:
            with open(backup) as f:
                content = f.read()
        except OSError as e:
            print(f"ROLLBACK_FAILED:read:{kind}:{type(e).__name__}")
            return 1
        err = (_verify_python_source(content) if kind == "ilink.py"
               else _verify_shell_source(content))
        if err:
            print(f"ROLLBACK_FAILED:verify:{kind}:{err[:200]}")
            return 1
        plan.append((kind, target, backup, content))

    # Contract compatibility check across Python, Hook, AND active Worker contract:
    # Current 1.4.0-shenfu.1+ Worker contract requires `ilink.py queue`. Never
    # allow script-only rollback to downgrade to a pre-queue ilink.py (even if
    # old hook scripts exist alongside it), because the active Worker prompt
    # would still call `queue claim` and stall silently.
    py_content = plan[0][3]
    if not _ilink_supports_queue_cli(py_content):
        print("ROLLBACK_FAILED:incompatible-contract:backup ilink.py lacks queue CLI required by "
              "the current Worker contract; restore the full older release package AND older "
              "Worker/SKILL instructions manually")
        return 1
    watch_content = next((c for k, _, _, c in plan if k == "ilink-watch.sh"), None)
    if watch_content is None:
        active_watch = os.path.join(default_hook_dir, "ilink-watch.sh")
        if os.path.isfile(active_watch):
            try:
                with open(active_watch) as wf:
                    watch_content = wf.read()
            except OSError:
                watch_content = None
    if watch_content and not _hook_requires_queue_cli(watch_content):
        print("ROLLBACK_FAILED:incompatible-hook:backup ilink-watch.sh does not match queue CLI "
              "contract; restore the full release package manually")
        return 1
    ts = int(time.time())
    swapped = []  # (target, pre_backup_path_or_None)
    try:
        for kind, target, backup, content in plan:
            pre_bak = None
            if os.path.exists(target):
                pre_bak = target + f".bak-pre-rollback-{ts}"
                _copy_file(target, pre_bak)
            try:
                mode = os.stat(target).st_mode & 0o777
            except OSError:
                mode = 0o755 if kind != "ilink.py" else 0o644
            _atomic_write(target, lambda f, c=content: f.write(c), mode=mode)
            swapped.append((target, pre_bak))
    except Exception as e:
        # Compensate already-swapped files so rollback stays all-or-nothing
        for target, pre_bak in reversed(swapped):
            try:
                if pre_bak and os.path.exists(pre_bak):
                    _copy_file(pre_bak, target)
            except Exception:
                pass
        print(f"ROLLBACK_FAILED:swap:{type(e).__name__}:{str(e)[:120]}")
        return 1
    health_verdict = None
    try:
        import subprocess
        proc = subprocess.run(
            [sys.executable, script_path, "health", "--offline"],
            capture_output=True, text=True, timeout=30)
        for line in proc.stdout.splitlines():
            if line.startswith("verdict: "):
                health_verdict = line.split("verdict: ", 1)[1]
                break
    except Exception:
        pass
    print(f"ROLLBACK_OK:{os.path.basename(plan[0][2])}")
    for kind, target, backup, content in plan:
        print(f"RESTORED:{kind} from {os.path.basename(backup)}")
    if health_verdict:
        print(f"HEALTH:{health_verdict}")
    return 0


def cmd_stats():
    """Offline snapshot from local files only (no server calls, so it
    works while the bridge is down). Today's chatlog exchanges and
    send-audit outcomes (local-midnight boundary), send-ledger size,
    quote-cache size, media dir usage, session age, and queue backlog
    (same strict queue rule as health). A missing file is a zero,
    never a failure — stats is a diagnostic, so exit code is always
    0."""
    today = time.strftime("%Y-%m-%d", time.localtime())
    try:
        today_start = int(time.mktime(time.strptime(today, "%Y-%m-%d")))
    except Exception:
        today_start = 0
    out = ["STATS"]
    user_n = bot_n = 0
    try:
        with open(os.path.join(BRIDGE, "chatlog.md")) as f:
            for line in f:
                if line.startswith(f"[{today}"):
                    if "] 用户：" in line:
                        user_n += 1
                    elif "] 我：" in line:
                        bot_n += 1
    except OSError:
        pass
    out.append(f"chatlog today: {user_n} user / {bot_n} bot lines")
    ok_n = fail_n = 0
    try:
        with open(SEND_AUDIT_FILE) as f:
            for line in f:
                try:
                    entry = json.loads(line)
                    if int(entry.get("ts", 0) or 0) < today_start:
                        continue
                    if entry.get("result") == "ok":
                        ok_n += 1
                    else:
                        fail_n += 1
                except (ValueError, AttributeError, TypeError):
                    # A corrupt audit line (non-numeric ts, a JSON
                    # array instead of an object, ...) must never
                    # crash stats: skip it and keep counting.
                    continue
    except OSError:
        pass
    out.append(f"sends today: {ok_n} ok / {fail_n} failed")
    try:
        out.append(f"ledger: {len(_load_send_ledger())} entries")
    except LedgerCorrupt:
        out.append("ledger: CORRUPT (fail-closed, see health)")
    except Exception:
        out.append("ledger: unreadable")
    try:
        cache = _load_quote_cache()
        out.append(f"quote cache: {len(cache['by_id'])} entries, "
                   f"{len(cache['by_svr'])} svr mappings")
    except Exception:
        out.append("quote cache: unreadable")
    try:
        names = os.listdir(MEDIA_DIR)
        total = 0
        for name in names:
            try:
                total += os.path.getsize(os.path.join(MEDIA_DIR, name))
            except OSError:
                pass
        out.append(f"media: {len(names)} file(s), "
                   f"{total / (1024 * 1024):.1f} MB")
    except OSError:
        out.append("media: no dir yet")
    try:
        sess = load_session()
        if sess and sess.get("login_at"):
            out.append("session: logged in "
                       f"({_fmt_age(int(time.time()) - int(sess['login_at']))} ago)")
        elif sess:
            out.append("session: present (no login_at)")
        else:
            out.append("session: none")
    except Exception:
        out.append("session: unreadable")
    pend_n, pend_corrupt = _queue_count(
        os.path.join(_hook_state_dir(), "ilink-pending.json"))
    if pend_corrupt:
        out.append("queue: pending CORRUPT (hook quarantines it)")
    else:
        out.append(f"queue: {pend_n} pending")
    for line in out:
        print(line if line == "STATS" else f"STATS {line}")
    return 0


def cmd_preflight():
    """Pre-login environment check: Python (>= 3.10), cryptography, jq,
    fcntl lock support, network reachability, and data/media/hook state dirs."""
    _ensure_data_dirs()
    state_dir = _hook_state_dir()
    os.makedirs(state_dir, exist_ok=True)
    results = []

    def _check(name, ok, detail):
        results.append((name, ok, detail))

    if sys.version_info >= (3, 10):
        _check("python", True, ".".join(map(str, sys.version_info[:3])))
    else:
        _check("python", False,
               f"{'.'.join(map(str, sys.version_info[:3]))} < 3.10")
    try:
        import cryptography  # noqa: F401
        _check("cryptography", True, "importable")
    except ImportError:
        _check("cryptography", False,
               "not installed (uv pip install -r requirements.txt)")
    jq_path = shutil.which("jq")
    if jq_path:
        _check("jq", True, jq_path)
    else:
        _check("jq", False, "jq not found in PATH (required by hook scripts)")
    _check("fcntl", fcntl is not None,
           "available" if fcntl is not None else "unavailable (non-POSIX)")
    try:
        urllib.request.urlopen(BASE_URL, timeout=8)
        _check("network", True, "ilinkai reachable")
    except urllib.error.HTTPError:
        _check("network", True, "ilinkai answered (HTTP error status)")
    except Exception as e:
        _check("network", False, f"unreachable: {type(e).__name__}")
    for name, path in (("data dir", BRIDGE), ("media dir", MEDIA_DIR), ("hook state dir", state_dir)):
        if os.path.isdir(path) and os.access(path, os.W_OK):
            _check(name, True, path)
        else:
            _check(name, False, f"{path} not writable")
    for name, ok, detail in results:
        print(f"PREFLIGHT {name}: {'PASS' if ok else 'FAIL'} ({detail})")
    failed = [n for n, ok, _ in results if not ok]
    if failed:
        print(f"PREFLIGHT_FAILED: {', '.join(failed)}")
        return 1
    print("PREFLIGHT_OK")
    return 0


def _pop_key(args, usage=None):
    """Extract a '--key <id>' pair from an argv tail, strictly failing on
    missing value or unexpected extra flags so misspelled flags never silently
    downgrade a keyed send to an unkeyed send.
    Returns (ok_bool, key_or_None, remaining_args)."""
    rest = list(args)
    key = None
    if "--key" in rest:
        i = rest.index("--key")
        if i + 1 >= len(rest) or not rest[i + 1] or rest[i + 1].startswith("--"):
            if usage:
                print(f"usage: {usage}", file=sys.stderr)
            return False, None, rest
        key = rest[i + 1]
        del rest[i:i + 2]
    if "--key" in rest:
        if usage:
            print(f"usage: {usage}", file=sys.stderr)
        return False, None, rest
    return True, key, rest


def _int_arg(value, usage):
    """Parse an int CLI arg; on failure print usage and return None
    (callers return exit 2) instead of an uncaught ValueError."""
    try:
        return int(value)
    except (TypeError, ValueError):
        print(f"usage: {usage}", file=sys.stderr)
        return None


def _need(argv, n, usage):
    """Arg-count guard: missing args print usage to stderr and exit 2
    instead of raising a bare IndexError traceback."""
    if len(argv) < n:
        print(f"usage: {usage}", file=sys.stderr)
        return False
    return True


def main(argv):
    """CLI dispatch with strict argument validation. Returns an exit code."""
    cmd = argv[1] if len(argv) > 1 else ""
    if cmd == "version":
        return cmd_version()
    if cmd == "qrcode":
        if len(argv) != 2:
            print("usage: ilink.py qrcode", file=sys.stderr)
            return 2
        cmd_qrcode()
        return 0
    if cmd == "status":
        if len(argv) != 3:
            print("usage: ilink.py status <qrcode>", file=sys.stderr)
            return 2
        return cmd_status(argv[2])
    if cmd == "login":
        usage = "ilink.py login <qrcode> [wait_secs]"
        if not _need(argv, 3, usage) or len(argv) > 4:
            if len(argv) > 4:
                print(f"usage: {usage}", file=sys.stderr)
            return 2
        if len(argv) == 4:
            wait = _int_arg(argv[3], usage)
            if wait is None or wait < 1:
                if wait is not None:
                    print(f"usage: {usage}", file=sys.stderr)
                return 2
        else:
            wait = 300
        return cmd_login(argv[2], wait)
    if cmd == "bind":
        usage = "ilink.py bind [seconds] [--code <passphrase>]"
        secs = BIND_DEFAULT_SECONDS
        bind_code = None
        got_secs = False
        args = argv[2:]
        i = 0
        while i < len(args):
            a = args[i]
            if a == "--code":
                if i + 1 >= len(args) or not args[i + 1]:
                    print(f"usage: {usage}", file=sys.stderr)
                    return 2
                bind_code = args[i + 1]
                i += 2
            elif a.startswith("--"):
                print(f"usage: {usage}", file=sys.stderr)
                return 2
            elif not got_secs:
                parsed = _int_arg(a, usage)
                if parsed is None or parsed < 0:
                    if parsed is not None:
                        print(f"usage: {usage}", file=sys.stderr)
                    return 2
                secs = parsed
                got_secs = True
                i += 1
            else:
                print(f"usage: {usage}", file=sys.stderr)
                return 2
        return cmd_bind(secs, bind_code=bind_code)
    if cmd == "poll":
        usage = "ilink.py poll [--timeout N] [--dry-run]"
        max_secs = None
        dry_run = False
        args = argv[2:]
        i = 0
        while i < len(args):
            a = args[i]
            if a == "--dry-run":
                dry_run = True
                i += 1
            elif a == "--timeout":
                if i + 1 >= len(args):
                    print(f"usage: {usage}", file=sys.stderr)
                    return 2
                parsed = _int_arg(args[i + 1], usage)
                if parsed is None or parsed < 5:
                    if parsed is not None:
                        print(f"usage: {usage}", file=sys.stderr)
                    return 2
                max_secs = parsed
                i += 2
            else:
                print(f"usage: {usage}", file=sys.stderr)
                return 2
        return cmd_poll(max_secs=max_secs, dry_run=dry_run)
    if cmd == "commit":
        if len(argv) != 2:
            print("usage: ilink.py commit", file=sys.stderr)
            return 2
        return cmd_commit()
    if cmd == "queue":
        if len(argv) < 3:
            print("usage: ilink.py queue <status|enqueue|commit-pending|claim|merge|renew|complete|recover>",
                  file=sys.stderr)
            return 2
        return cmd_queue(argv[2], argv[3:])
    if cmd == "health":
        usage = "ilink.py health [--offline]"
        offline = False
        for a in argv[2:]:
            if a == "--offline":
                offline = True
            else:
                print(f"usage: {usage}", file=sys.stderr)
                return 2
        return cmd_health(offline=offline)
    if cmd == "smoke-test":
        usage = "ilink.py smoke-test [--no-send] [--to <owner>]"
        no_send = False
        to = None
        args = argv[2:]
        i = 0
        while i < len(args):
            a = args[i]
            if a == "--no-send":
                no_send = True
                i += 1
            elif a == "--to":
                if i + 1 >= len(args) or not args[i + 1] or args[i + 1].startswith("--"):
                    print(f"usage: {usage}", file=sys.stderr)
                    return 2
                to = args[i + 1]
                i += 2
            else:
                print(f"usage: {usage}", file=sys.stderr)
                return 2
        return cmd_smoke_test(no_send=no_send, to_user_id=to)
    if cmd == "watchdog":
        usage = "ilink.py watchdog [--max-age-mins N]"
        age = WATCHDOG_MAX_AGE_MINS
        args = argv[2:]
        i = 0
        while i < len(args):
            if args[i] == "--max-age-mins":
                if i + 1 >= len(args):
                    print(f"usage: {usage}", file=sys.stderr)
                    return 2
                parsed = _int_arg(args[i + 1], usage)
                if parsed is None or parsed < 1:
                    if parsed is not None:
                        print(f"usage: {usage}", file=sys.stderr)
                    return 2
                age = parsed
                i += 2
            else:
                print(f"usage: {usage}", file=sys.stderr)
                return 2
        return cmd_watchdog(age)
    if cmd == "rotate-chatlog":
        if len(argv) != 2:
            print("usage: ilink.py rotate-chatlog", file=sys.stderr)
            return 2
        return cmd_rotate_chatlog()
    if cmd == "rollback":
        usage = "ilink.py rollback [--hook-dir <dir>]"
        hook_dir = None
        args = argv[2:]
        i = 0
        while i < len(args):
            if args[i] == "--hook-dir":
                if i + 1 >= len(args) or not args[i + 1]:
                    print(f"usage: {usage}", file=sys.stderr)
                    return 2
                hook_dir = args[i + 1]
                i += 2
            else:
                print(f"usage: {usage}", file=sys.stderr)
                return 2
        return cmd_rollback(hook_dir=hook_dir)
    if cmd == "stats":
        if len(argv) != 2:
            print("usage: ilink.py stats", file=sys.stderr)
            return 2
        return cmd_stats()
    if cmd == "preflight":
        if len(argv) != 2:
            print("usage: ilink.py preflight", file=sys.stderr)
            return 2
        return cmd_preflight()
    if cmd == "prune-media":
        usage = "ilink.py prune-media [--dry-run] [--max-age-days N] [--max-total-mb N]"
        dry_run = False
        age = MEDIA_PRUNE_MAX_AGE_DAYS
        total_mb = MEDIA_PRUNE_MAX_TOTAL_BYTES // (1024 * 1024)
        args = argv[2:]
        i = 0
        while i < len(args):
            a = args[i]
            if a == "--dry-run":
                dry_run = True
                i += 1
            elif a == "--max-age-days":
                if i + 1 >= len(args):
                    print(f"usage: {usage}", file=sys.stderr)
                    return 2
                parsed = _int_arg(args[i + 1], usage)
                if parsed is None or parsed < 0:
                    if parsed is not None:
                        print(f"usage: {usage}", file=sys.stderr)
                    return 2
                age = parsed
                i += 2
            elif a == "--max-total-mb":
                if i + 1 >= len(args):
                    print(f"usage: {usage}", file=sys.stderr)
                    return 2
                parsed = _int_arg(args[i + 1], usage)
                if parsed is None or parsed < 0:
                    if parsed is not None:
                        print(f"usage: {usage}", file=sys.stderr)
                    return 2
                total_mb = parsed
                i += 2
            else:
                print(f"usage: {usage}", file=sys.stderr)
                return 2
        return cmd_prune_media(age, total_mb * 1024 * 1024, dry_run)
    if cmd == "version-check":
        return cmd_version_check(notify="--notify" in argv)
    if cmd == "update-to":
        if not _need(argv, 3, "ilink.py update-to <tag> [--hook-dir <dir>]"):
            return 2
        hook_dir = None
        args = argv[3:]
        for i, a in enumerate(args):
            if a == "--hook-dir" and i + 1 < len(args):
                hook_dir = args[i + 1]
        return cmd_update_to(argv[2], hook_dir=hook_dir)
    if cmd == "subscribe":
        if not _need(argv, 3, "ilink.py subscribe <owner_id>"):
            return 2
        return cmd_subscribe(argv[2])
    if cmd == "unsubscribe":
        if not _need(argv, 3, "ilink.py unsubscribe <owner_id>"):
            return 2
        return cmd_unsubscribe(argv[2])
    if cmd == "send":
        usage = "ilink.py send <to> <ctx> <text> [--key <id>]"
        if not _need(argv, 5, usage):
            return 2
        ok, key, rest = _pop_key(argv[5:], usage)
        if not ok or rest:
            if ok and rest:
                print(f"usage: {usage}", file=sys.stderr)
            return 2
        return cmd_send(argv[2], argv[3], argv[4], key=key)
    if cmd == "proactive":
        usage = "ilink.py proactive <to> <text> [--key <id>]"
        if not _need(argv, 4, usage):
            return 2
        ok, key, rest = _pop_key(argv[4:], usage)
        if not ok or rest:
            if ok and rest:
                print(f"usage: {usage}", file=sys.stderr)
            return 2
        return cmd_proactive(argv[2], argv[3], key=key)
    if cmd == "typing":
        usage = "ilink.py typing <to> <start|stop>"
        if not _need(argv, 4, usage) or len(argv) != 4:
            if len(argv) > 4:
                print(f"usage: {usage}", file=sys.stderr)
            return 2
        return cmd_typing(argv[2], argv[3])
    if cmd in ("send-image", "send-file", "send-video"):
        usage = f"ilink.py {cmd} <to> <ctx> <path> [--key <id>]"
        if not _need(argv, 5, usage):
            return 2
        ok, key, rest = _pop_key(argv[5:], usage)
        if not ok or rest:
            if ok and rest:
                print(f"usage: {usage}", file=sys.stderr)
            return 2
        return cmd_send_media(argv[2], argv[3], argv[4],
                              {"send-image": 2, "send-file": 4,
                               "send-video": 5}[cmd], key=key)
    if cmd == "send-voice":
        usage = "ilink.py send-voice <to> <ctx> <path> [playtime_ms] [--key <id>]"
        if not _need(argv, 5, usage):
            return 2
        ok, key, rest = _pop_key(argv[5:], usage)
        if not ok or len(rest) > 1:
            if ok and len(rest) > 1:
                print(f"usage: {usage}", file=sys.stderr)
            return 2
        if rest:
            playtime = _int_arg(rest[0], usage)
            if playtime is None or playtime < 0:
                if playtime is not None:
                    print(f"usage: {usage}", file=sys.stderr)
                return 2
        else:
            playtime = 0
        return cmd_send_media(argv[2], argv[3], argv[4], 3, playtime, key=key)
    if cmd in ("proactive-image", "proactive-file", "proactive-video"):
        usage = f"ilink.py {cmd} <to> <path> [--key <id>]"
        if not _need(argv, 4, usage):
            return 2
        ok, key, rest = _pop_key(argv[4:], usage)
        if not ok or rest:
            if ok and rest:
                print(f"usage: {usage}", file=sys.stderr)
            return 2
        return cmd_proactive_media(argv[2], argv[3],
                                   {"proactive-image": 2, "proactive-file": 4,
                                    "proactive-video": 5}[cmd], key=key)
    if cmd == "proactive-voice":
        usage = "ilink.py proactive-voice <to> <path> [playtime_ms] [--key <id>]"
        if not _need(argv, 4, usage):
            return 2
        ok, key, rest = _pop_key(argv[4:], usage)
        if not ok or len(rest) > 1:
            if ok and len(rest) > 1:
                print(f"usage: {usage}", file=sys.stderr)
            return 2
        if rest:
            playtime = _int_arg(rest[0], usage)
            if playtime is None or playtime < 0:
                if playtime is not None:
                    print(f"usage: {usage}", file=sys.stderr)
                return 2
        else:
            playtime = 0
        return cmd_proactive_media(argv[2], argv[3], 3, playtime, key=key)
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
