from unittest.mock import MagicMock

import pytest

from gw.services import calendar_more as cm


def test_freebusy_body_and_summary():
    assert cm.freebusy_body("2026-11-23", "2026-11-24T00:00:00Z", ["a@x.com"], "Asia/Singapore") == {
        "timeMin": "2026-11-23T00:00:00Z", "timeMax": "2026-11-24T00:00:00Z",
        "items": [{"id": "a@x.com"}], "timeZone": "Asia/Singapore"}
    assert cm.freebusy_body("2026-11-23", "2026-11-24", None)["items"] == [{"id": "primary"}]
    service = MagicMock()
    service.freebusy.return_value.query.return_value.execute.return_value = {
        "timeMin": "a", "timeMax": "b", "calendars": {
            "primary": {"busy": [{"start": "s", "end": "e"}]},
            "x@y.com": {"busy": [], "errors": [{"reason": "notFound"}]}}}
    out = cm.freebusy(service, "2026-11-23", "2026-11-24", ["primary", "x@y.com"])
    assert out["calendars"]["primary"]["busy"] == [{"start": "s", "end": "e"}]
    assert out["calendars"]["x@y.com"]["errors"] == ["notFound"]


def test_calendar_list_pages_and_entry_bodies():
    service = MagicMock()
    service.calendarList.return_value.list.return_value.execute.side_effect = [
        {"items": [{"id": "a", "summary": "A", "etag": "x"}], "nextPageToken": "n"}, {"items": [{"id": "b"}]}]
    assert cm.calendar_list(service) == [{"id": "a", "summary": "A"}, {"id": "b"}]
    cm.calendar_list_add(service, "c@group.calendar.google.com", color_id="5")
    assert service.calendarList.return_value.insert.call_args.kwargs["body"] == {
        "id": "c@group.calendar.google.com", "colorId": "5"}
    cm.calendar_list_update(service, "c", hidden=True)
    assert service.calendarList.return_value.patch.call_args.kwargs == {"calendarId": "c", "body": {"hidden": True}}
    with pytest.raises(ValueError):
        cm.calendar_list_update(service, "c")
    assert cm.calendar_list_remove(service, "c") == {"removed": "c"}


def test_acl_rules():
    assert cm.acl_rule("reader", "user", "a@x.com") == {"role": "reader", "scope": {"type": "user", "value": "a@x.com"}}
    assert cm.acl_rule("freeBusyReader", "default") == {"role": "freeBusyReader", "scope": {"type": "default"}}
    with pytest.raises(ValueError):
        cm.acl_rule("reader", "user")
    with pytest.raises(ValueError):
        cm.acl_rule("admin", "default")
    service = MagicMock()
    cm.acl_insert(service, "writer", "domain", "example.com", "cal", send_notifications=False)
    assert service.acl.return_value.insert.call_args.kwargs == {
        "calendarId": "cal", "sendNotifications": False,
        "body": {"role": "writer", "scope": {"type": "domain", "value": "example.com"}}}
    cm.acl_delete(service, "user:a@x.com")
    service.acl.return_value.delete.assert_called_once_with(calendarId="primary", ruleId="user:a@x.com")


def test_instances_summary():
    service = MagicMock()
    service.events.return_value.instances.return_value.execute.return_value = {"items": [
        {"id": "e_1", "status": "confirmed", "summary": "S", "start": {"dateTime": "s"}, "end": {"date": "d"},
         "originalStartTime": {"dateTime": "s"}}]}
    out = cm.instances(service, "e", time_min="2026-12-01")
    assert out["instances"] == [{"id": "e_1", "status": "confirmed", "summary": "S", "start": "s", "end": "d",
                                 "originalStartTime": "s"}]
    assert service.events.return_value.instances.call_args.kwargs["timeMin"] == "2026-12-01T00:00:00Z"


def test_watch_and_stop():
    body = cm.channel_body("https://h/x", "c", "t", 3600)
    assert body == {"id": "c", "type": "web_hook", "address": "https://h/x", "token": "t", "params": {"ttl": "3600"}}
    service = MagicMock()
    cm.watch_events(service, "https://h/x", channel_id="c")
    assert service.events.return_value.watch.call_args.kwargs["calendarId"] == "primary"
    cm.stop_channel(service, "c", "r")
    service.channels.return_value.stop.assert_called_once_with(body={"id": "c", "resourceId": "r"})
