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


# ── TG Gateway frontend compat (/api/console/*) ──

def test_console_accounts_empty():
    r = client.get("/api/console/accounts?limit=500")
    assert r.status_code == 200
    body = r.json()
    assert body["accounts"] == [] and body["total"] == 0


def test_console_initial_load_endpoints():
    stats = client.get("/api/console/stats").json()
    assert stats["status"] == "success" and stats["total_accounts"] == 0
    suite = client.get("/api/console/suite").json()
    assert suite["status"] == "success" and suite["engines"]["adder"] is False
    assert suite["live_on"] is False
    assert client.get("/api/console/groups").json()["groups"] == {}
    assert client.get("/api/console/keywords").json()["keywords"] == []
    assert client.get("/api/console/ignored-users").json()["ignored_users"] == []


def test_console_keywords_roundtrip():
    assert client.post("/api/console/keywords", json={"keyword": "sale"}).json()["keywords"] == ["sale"]
    assert client.delete("/api/console/keywords/sale").json()["keywords"] == []


def test_console_login_invalid_phone_is_shaped_error_not_404():
    r = client.post("/api/console/login", json={"phone": "not-a-phone"})
    assert r.status_code == 200
    assert r.json()["status"] == "error"


def test_console_verify_without_pending():
    r = client.post("/api/console/verify", json={"phone": "+911234567890", "code": "12345"})
    assert r.status_code == 200
    assert r.json()["reason"] == "Start login first"


def test_console_logout_unknown_account():
    r = client.post("/api/console/logout-account", json={"phone": "+911234567890"})
    assert r.status_code == 200
    assert r.json()["status"] == "error"


def test_console_unknown_engine_action_is_shaped_not_404():
    r = client.post("/api/console/add-members", json={"target": "@x", "workers": 1})
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "error" and "Not available" in body["reason"]
