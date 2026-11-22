import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from gw.services import drive_activity as da


def test_file_id_from_urls():
    assert da.file_id("https://docs.google.com/spreadsheets/d/13D-_byoMWL53PD8/edit#gid=0") == "13D-_byoMWL53PD8"
    assert da.file_id("https://drive.google.com/drive/folders/0AbCdEfGhIjK") == "0AbCdEfGhIjK"
    assert da.file_id("plainid") == "plainid"


def test_build_filter_and_query_body():
    f = da.build_filter("2026-11-01", None, ["EDIT", "comment"], ["MOVE"])
    assert f == 'time >= "2026-11-01T00:00:00Z" AND detail.action_detail_case:(EDIT COMMENT) AND -detail.action_detail_case:MOVE'
    assert da.build_filter() is None
    assert da.query_body("F", filter_=f, page_size=10) == {"itemName": "items/F", "filter": f, "pageSize": 10}
    assert da.query_body(folder_id="D", consolidate=True) == {"ancestorName": "items/D", "consolidationStrategy": {"legacy": {}}}
    with pytest.raises(ValueError):
        da.query_body("F", "D")


ACTIVITY = {
    "timestamp": "2026-11-20T01:02:03Z",
    "primaryActionDetail": {"rename": {"oldTitle": "a", "newTitle": "b"}},
    "actors": [{"user": {"knownUser": {"personName": "people/1"}}}, {"user": {"knownUser": {"isCurrentUser": True}}}],
    "targets": [{"driveItem": {"name": "items/F", "title": "Plan", "mimeType": "m"}}],
    "actions": [{"detail": {"rename": {}}}, {"detail": {"edit": {}}}],
}


def test_summarize_activity():
    out = da.summarize_activity(ACTIVITY)
    assert out == {"time": "2026-11-20T01:02:03Z", "action": "rename", "actors": ["people/1", "me"],
                   "targets": [{"id": "F", "title": "Plan", "mimeType": "m"}], "detail": "'a' -> 'b'",
                   "allActions": ["rename", "edit"]}
    kind, note = da.describe_action({"permissionChange": {"addedPermissions": [
        {"role": "EDITOR", "user": {"knownUser": {"personName": "people/2"}}}, {"role": "VIEWER", "anyone": {}}]}})
    assert kind == "permissionChange" and "people/2: editor" in note and "anyone with the link: viewer" in note
    assert da.describe_action({"comment": {"post": {"subtype": "ADDED"}}}) == ("comment", "post added")


def test_query_activity_pages_and_resolves_names():
    service = MagicMock()
    service.activity.return_value.query.return_value.execute.side_effect = [
        {"activities": [ACTIVITY], "nextPageToken": "p2"}, {"activities": [ACTIVITY]}]
    people = MagicMock()
    people.people.return_value.getBatchGet.return_value.execute.return_value = {"responses": [
        {"requestedResourceName": "people/1", "person": {"names": [{"displayName": "Ann"}]}}]}
    out = da.query_activity(service, item_id="F", max_results=5, people_service=people)
    assert out["count"] == 2 and out["activities"][0]["actors"] == ["Ann", "me"]
    second = service.activity.return_value.query.call_args_list[1].kwargs["body"]
    assert second["pageToken"] == "p2" and second["itemName"] == "items/F"


def test_list_changes_follows_pages_until_new_start_token():
    service = MagicMock()
    service.changes.return_value.list.return_value.execute.side_effect = [
        {"changes": [{"fileId": "a", "time": "t", "changeType": "file", "file": {"name": "A"}}], "nextPageToken": "2"},
        {"changes": [{"fileId": "b", "removed": True}], "newStartPageToken": "3"},
    ]
    out = da.list_changes(service, "1")
    assert [c["fileId"] for c in out["changes"]] == ["a", "b"] and out["changes"][1]["removed"]
    assert out["newStartPageToken"] == "3" and "nextPageToken" not in out
    assert service.changes.return_value.list.call_args_list[0].kwargs["pageToken"] == "1"


def test_channel_body_and_watch_calls():
    body = da.channel_body("https://h/x", "cid", "tok", 60, now_ms=1000)
    assert body == {"id": "cid", "type": "web_hook", "address": "https://h/x", "token": "tok", "expiration": "61000"}
    assert len(da.channel_body("https://h/x")["id"]) == 36
    service = MagicMock()
    da.watch_file(service, "F", "https://h/x", channel_id="c")
    assert service.files.return_value.watch.call_args.kwargs["fileId"] == "F"
    da.watch_changes(service, "9", "https://h/x", channel_id="c")
    assert service.changes.return_value.watch.call_args.kwargs["pageToken"] == "9"
    assert da.stop_channel(service, "c", "r")["stopped"]
    service.channels.return_value.stop.assert_called_once_with(body={"id": "c", "resourceId": "r"})


def test_activity_command_reports_missing_scope(capsys):
    from gw import auth
    from gw.cli import drive_activity as cli
    args = SimpleNamespace(item="F", folder=False, since=None, until=None, action=None, exclude=None, filter=None,
                           max_results=10, consolidate=False, raw=False, resolve_names=False)
    creds = SimpleNamespace(scopes=["https://www.googleapis.com/auth/drive"], granted_scopes=None)
    with patch.object(auth, "get_credentials", return_value=(creds, "me@example.com")), pytest.raises(SystemExit):
        cli.cmd_activity(args)
    message = json.loads(capsys.readouterr().err)["error"]
    assert "drive.activity.readonly" in message and "gw auth login" in message
