"""Smoke tests for the spec contract — no Telegram network calls.

Covers the paths that must work without contacting Telegram:
health/root, unknown session, and error shapes for verify calls made
without a prior /login. The real OTP flow (send_code -> sign_in) is
exercised manually against a test number.
"""

import os

os.environ.setdefault("API_ID", "12345")
os.environ.setdefault("API_HASH", "test-hash")
os.environ.pop("MONGODB_URI", None)

from fastapi.testclient import TestClient  # noqa: E402

from main import app  # noqa: E402

client = TestClient(app)


def test_root_online():
    r = client.get("/")
    assert r.status_code == 200
    assert r.json()["status"] == "online"


def test_existing_frontend_dashboard_served():
    r = client.get("/dashboard/")
    assert r.status_code == 200
    assert "TG Gateway" in r.text
    js = client.get("/dashboard/app.js")
    assert js.status_code == 200
    assert len(js.text) > 10000


def test_web_config_js():
    r = client.get("/web-config.js")
    assert r.status_code == 200
    assert "__WEB_API_TOKEN__" in r.text


def test_health():
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "healthy"}


def test_session_not_found_is_200():
    r = client.get("/session/+911234567890")
    assert r.status_code == 200
    assert r.json()["status"] == "not_found"


def test_verify_without_pending_login():
    r = client.post("/verify", json={"phone": "+911234567890", "code": "12345"})
    assert r.status_code == 400
    body = r.json()
    assert body["error"] == "No pending login for this number"
    assert body["detail"]


def test_verify_2fa_without_pending_login():
    r = client.post("/verify_2fa", json={"phone": "+911234567890", "password": "x"})
    assert r.status_code == 400
    body = r.json()
    assert body["error"] == "No pending login for this number"
    assert body["detail"]


def test_login_invalid_phone_rejected_without_telegram_call():
    r = client.post("/login", json={"phone": "not-a-phone"})
    assert r.status_code == 400
    assert r.json()["error"] == "Invalid phone number"
