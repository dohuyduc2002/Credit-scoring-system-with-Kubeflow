"""KFP clients for callers inside the cluster (service account token) and outside (Dex)."""

from __future__ import annotations

import os
from urllib.parse import urlsplit, urlunsplit

import kfp
import requests
from kfp.client import ServiceAccountTokenVolumeCredentials

TIMEOUT = 30


def dex_session_cookies(
    host: str, username: str, password: str, connector: str = "local", ca_cert: str | None = None
) -> str:
    """Log in through oauth2-proxy and Dex and return the session cookies."""
    session = requests.Session()
    session.verify = ca_cert or True
    response = session.get(host, timeout=TIMEOUT)
    if response.status_code == 403:  # oauth2-proxy without automatic redirect
        parts = urlsplit(host)
        response = session.get(
            urlunsplit((parts.scheme, parts.netloc, "/oauth2/start", "rd=/", "")), timeout=TIMEOUT
        )
    response.raise_for_status()
    if not response.history:
        raise RuntimeError(f"{host} did not redirect to a login page")
    url = urlsplit(response.url)
    if url.path.endswith("/auth"):
        url = url._replace(path=f"{url.path}/{connector}")
        response = session.get(urlunsplit(url), timeout=TIMEOUT)
        response.raise_for_status()
    response = session.post(
        response.url, data={"login": username, "password": password}, timeout=TIMEOUT
    )
    response.raise_for_status()
    if not response.history:  # Dex re-renders the form on bad credentials
        raise RuntimeError("Dex login failed")
    if urlsplit(response.url).path.endswith("/approval"):
        response = session.post(response.url, data={"approval": "approve"}, timeout=TIMEOUT)
        response.raise_for_status()
    return "; ".join(f"{cookie.name}={cookie.value}" for cookie in session.cookies)


def create_client(host: str, mode: str, namespace: str) -> kfp.Client:
    """``sa``: projected token (KF_PIPELINES_SA_TOKEN_PATH); ``dex``: DEX_USERNAME/PASSWORD."""
    ca_cert = os.getenv("KFP_CA_CERT")
    options = {}
    if mode == "sa":
        options["credentials"] = ServiceAccountTokenVolumeCredentials()
    elif mode == "dex":
        options["cookies"] = dex_session_cookies(
            host,
            os.environ["DEX_USERNAME"],
            os.environ["DEX_PASSWORD"],
            os.getenv("DEX_CONNECTOR", "local"),
            ca_cert,
        )
    return kfp.Client(host=host, namespace=namespace, ssl_ca_cert=ca_cert, **options)
