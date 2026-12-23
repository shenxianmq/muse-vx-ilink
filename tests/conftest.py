import importlib.util
import os
import pathlib
import sys
import urllib.request
import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BRIDGE_DIR = REPO_ROOT / "bridge"
ILINK_PATH = BRIDGE_DIR / "ilink.py"
HOOK_DIR = BRIDGE_DIR / "examples" / "muse-hook"


@pytest.fixture
def ilink_mod(tmp_path, monkeypatch):
    """Load a fresh isolated copy of bridge/ilink.py pointed at tmp_path."""
    data_dir = tmp_path / "data"
    state_dir = tmp_path / "state"
    monkeypatch.setenv("ILINK_DATA_DIR", str(data_dir))
    monkeypatch.setenv("ILINK_HOOK_STATE_DIR", str(state_dir))
    monkeypatch.delenv("ILINK_HOOK_STATE", raising=False)
    monkeypatch.delenv("ILINK_EXTRA_TRUSTED_HOSTS", raising=False)

    # Block accidental live network calls in offline tests unless explicitly mocked
    def _no_network(*args, **kwargs):
        raise AssertionError("Unexpected live network call during offline test")

    monkeypatch.setattr(urllib.request, "urlopen", _no_network)

    spec = importlib.util.spec_from_file_location("ilink_isolated", str(ILINK_PATH))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
