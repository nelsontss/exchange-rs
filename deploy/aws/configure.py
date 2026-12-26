"""Initialise demo credentials on the instance, never on a CI runner."""

import json
import os
from pathlib import Path
import re
import secrets
import sys
import urllib.request

ENV = Path(".env.prod")


def save(text):
    temporary = ENV.with_suffix(".tmp")
    temporary.write_text(text)
    temporary.replace(ENV)


def post(path, body, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(
        "http://127.0.0.1:3000/v1/" + path, json.dumps(body).encode(), headers
    )
    with urllib.request.urlopen(req, timeout=15) as result:
        return json.load(result)


def new_client():
    account = {
        "username": "bot" + secrets.token_hex(8),
        "password": secrets.token_urlsafe(24),
    }
    post("auth/register", account)
    token = post("auth/login", account)["access_token"]
    client = post("oauth/clients", {"name": "demo", "scopes": ["read", "trade"]}, token)
    return client["client_id"] + ":" + client["client_secret"]


def configure(url):
    if not re.fullmatch(r"https://[a-z0-9-]+\.trycloudflare\.com", url):
        raise ValueError("Invalid tunnel origin")
    if ENV.exists():
        text = ENV.read_text()
    else:
        text = Path("env.example").read_text()
        text = text.replace("replace-with-long-url-safe-password", secrets.token_hex(32))
        text = text.replace("replace-with-base64url-32-byte-seed", secrets.token_urlsafe(32))
    save(re.sub(r"^EXCHANGE_PUBLIC_URL=.*", "EXCHANGE_PUBLIC_URL=" + url, text, flags=re.M))


def bots():
    text = ENV.read_text()
    for role, count in (("SPREAD", 2), ("FLOW", 1)):
        key = "MARKET_SIM_" + role + "_CLIENTS="
        if key + "replace-with-" in text:
            value = ",".join(new_client() for _ in range(count))
            text = re.sub("^" + key + ".*", key + value, text, flags=re.M)
            save(text)


if __name__ == "__main__":
    os.umask(0o077)
    if sys.argv[1] == "bots":
        bots()
    else:
        configure(sys.argv[1])
