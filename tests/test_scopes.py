import json
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from gw import auth
from gw.cli import _common


def creds(scopes):
    return SimpleNamespace(scopes=scopes, granted_scopes=None)


def test_new_scopes_are_requested_at_login():
    for scope in (
        "https://www.googleapis.com/auth/drive.activity.readonly",
        "https://www.googleapis.com/auth/gmail.settings.sharing",
        "https://www.googleapis.com/auth/contacts",
        "https://www.googleapis.com/auth/contacts.other.readonly",
        "https://www.googleapis.com/auth/tasks",
    ):
        assert scope in auth.ALL_SCOPES
    for service in ("driveactivity", "people", "tasks"):
        assert service in auth.SERVICE_VERSIONS


def test_check_scopes_names_missing_scope_and_login(monkeypatch):
    monkeypatch.delenv("GW_READONLY", raising=False)
    with pytest.raises(auth.MissingScopeError) as e:
        auth.check_scopes(creds(["https://www.googleapis.com/auth/drive"]),
                          ["https://www.googleapis.com/auth/tasks"], "me@example.com")
    assert "https://www.googleapis.com/auth/tasks" in str(e.value)
    assert "gw auth login" in str(e.value) and "me@example.com" in str(e.value)


def test_check_scopes_accepts_any_listed_scope_or_unknown_scopes():
    auth.check_scopes(creds(["a", "b"]), ["x", "b"])
    auth.check_scopes(creds(None), ["x"])  # no recorded scopes: let Google decide


def test_readonly_mode_is_mentioned(monkeypatch):
    monkeypatch.setenv("GW_READONLY", "1")
    assert "GW_READONLY=1" in auth.missing_scope_message("x")


def test_get_service_checks_scopes_before_building():
    with patch.object(auth, "get_credentials", return_value=(creds(["a"]), "me@example.com")), \
            patch.object(auth, "build") as build, pytest.raises(auth.MissingScopeError):
        auth.get_service("tasks", scopes=["https://www.googleapis.com/auth/tasks"])
    build.assert_not_called()


def test_run_rewrites_google_insufficient_scope_errors(capsys):
    @_common.run(["https://www.googleapis.com/auth/contacts"])
    def handler(args):
        raise RuntimeError("<HttpError 403 ... Request had insufficient authentication scopes. "
                           "Details: ACCESS_TOKEN_SCOPE_INSUFFICIENT>")

    with patch.object(_common, "current_account", return_value="me@example.com"), pytest.raises(SystemExit):
        handler(None)
    message = json.loads(capsys.readouterr().err)["error"]
    assert "auth/contacts" in message and "gw auth login" in message


def test_run_prints_result(capsys):
    _common.run()(lambda args: {"ok": 1})(None)
    assert json.loads(capsys.readouterr().out) == {"ok": 1}


def test_load_json_reads_inline_and_at_file(tmp_path):
    path = tmp_path / "b.json"
    path.write_text('{"a": 1}')
    assert _common.load_json('{"a": 1}') == _common.load_json(f"@{path}") == {"a": 1}
    with pytest.raises(ValueError):
        _common.load_json("{nope")


def test_readonly_write_gets_the_readonly_refusal(monkeypatch):
    monkeypatch.setenv("GW_READONLY", "1")
    monkeypatch.setenv("GW_READONLY_MESSAGE", "use the review queue")
    readonly = creds(auth.READONLY_SCOPES)
    with pytest.raises(auth.ReadOnlyError, match="use the review queue"):
        auth.check_scopes(readonly, ["https://www.googleapis.com/auth/spreadsheets"])
    auth.check_scopes(readonly, ["https://www.googleapis.com/auth/spreadsheets.readonly"])  # reads pass
    with pytest.raises(auth.MissingScopeError, match="GW_READONLY=1"):
        auth.check_scopes(readonly, ["https://www.googleapis.com/auth/tasks"])
