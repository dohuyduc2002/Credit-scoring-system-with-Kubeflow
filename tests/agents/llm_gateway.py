"""The released Bifrost binary with the deployed configuration, between two scripted models."""

import json
import os
import shutil
import subprocess
import time
from pathlib import Path

import httpx
import pytest

CONFIG_DIR = Path(__file__).resolve().parents[2] / "infra/kubernetes/llm-gateway"
EXTERNAL_MODEL = "scripted-external"
VIRTUAL_KEYS = {
    "BIFROST_KEY_REVIEW": "sk-bf-review-0123456789abcdef",
    "BIFROST_KEY_ANALYTICS": "sk-bf-analytics-0123456789abcdef",
}
ADMIN = ("admin", "Admin-password-0123456789")


def start_bifrost(directory: Path, port: int, self_hosted: str, external: str, edit=None, **env):
    """Start Bifrost in `directory`; returns (process, URL). An `env` value of None unsets a variable.

    The two placeholders for the external API are the only change to config.json, unless `edit` is given.
    """
    binary = os.environ.get("BIFROST_BIN") or shutil.which("bifrost-http")
    if not binary:
        pytest.fail("set BIFROST_BIN to the Bifrost 2.9.2 binary, or put it on PATH as bifrost-http")
    directory.mkdir()
    config = json.loads((CONFIG_DIR / "config.json").read_text())
    provider = config["providers"]["external"]
    provider["network_config"]["base_url"] = external
    provider["keys"][0]["aliases"]["analytics"] = EXTERNAL_MODEL
    if edit:
        edit(config)
    (directory / "config.json").write_text(json.dumps(config))
    shutil.copy(CONFIG_DIR / "empty.json", directory)
    environment = {
        "PATH": os.environ["PATH"],
        "SELF_HOSTED_LLM_URL": f"{self_hosted}/openai",
        "EXTERNAL_LLM_API_KEY": "external-api-key",
        "BIFROST_ADMIN_USERNAME": ADMIN[0],
        "BIFROST_ADMIN_PASSWORD": ADMIN[1],
        "BIFROST_ENCRYPTION_KEY": "0123456789abcdef" * 4,
        **VIRTUAL_KEYS,
        **env,
    }
    log = directory / "bifrost.log"
    with log.open("w") as output:
        process = subprocess.Popen(
            [binary, "-app-dir", str(directory), "-host", "127.0.0.1", "-port", str(port)],
            cwd=directory,
            env={name: value for name, value in environment.items() if value is not None},
            stdout=output,
            stderr=subprocess.STDOUT,
        )
    url = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 30
    while True:
        assert process.poll() is None and time.monotonic() < deadline, log.read_text()[-4000:]
        try:
            if httpx.get(f"{url}/health", timeout=1, trust_env=False).status_code == 200:
                return process, url
        except httpx.TransportError:
            pass
        time.sleep(0.05)
