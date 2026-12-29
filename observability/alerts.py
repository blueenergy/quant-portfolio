"""Best-effort DingTalk alert for worker/cron jobs (optional, never raises).

Reuses the same webhook contract as ``quantFinance.services.ops_notify``:
``OPS_DINGTALK_WEBHOOK_URL`` (+ optional ``OPS_DINGTALK_WEBHOOK_SECRET`` with
the timestamp/sign query). The quant-portfolio container does not load the
quantFinance env, so set the two variables on this service to enable it.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import time
from typing import Iterable, List
from urllib.parse import quote_plus

log = logging.getLogger(__name__)


def _signed_url(url: str, secret: str) -> str:
    ts = int(time.time() * 1000)
    sign = base64.b64encode(
        hmac.new(secret.encode(), f"{ts}\n{secret}".encode(), hashlib.sha256).digest()
    ).decode()
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}timestamp={ts}&sign={quote_plus(sign)}"


def send_ops_alert(title: str, lines: Iterable[str] | str) -> bool:
    """Post a markdown message; returns False when unconfigured or on error."""
    url = str(os.getenv("OPS_DINGTALK_WEBHOOK_URL") or "").strip()
    if not url:
        log.info("ops alert skipped (OPS_DINGTALK_WEBHOOK_URL unset): %s", title)
        return False
    secret = str(os.getenv("OPS_DINGTALK_WEBHOOK_SECRET") or "").strip()
    if secret:
        url = _signed_url(url, secret)
    if isinstance(lines, str):
        body_lines: List[str] = [lines]
    else:
        body_lines = [str(line) for line in lines]
    text = "\n".join([f"### {title}", "", *body_lines])
    payload = {"msgtype": "markdown", "markdown": {"title": title, "text": text}}
    try:
        import urllib.request

        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:  # noqa: S310 - configured webhook
            body = resp.read(2000).decode("utf-8", "replace")
        return '"errcode":0' in body.replace(" ", "")
    except Exception:  # noqa: BLE001 - alerts must never break the job
        log.warning("ops alert failed: %s", title, exc_info=True)
        return False
