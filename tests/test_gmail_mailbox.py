from unittest.mock import MagicMock, patch

import pytest

from gw.services import gmail_mailbox as gm


def test_history_pages_and_summarizes():
    service = MagicMock()
    history = service.users.return_value.history.return_value.list.return_value
    history.execute.side_effect = [
        {"history": [{"id": "1", "messagesAdded": [{"message": {"id": "m1"}}]}], "nextPageToken": "n", "historyId": "9"},
        {"history": [{"id": "2", "labelsRemoved": [{"message": {"id": "m2"}, "labelIds": ["UNREAD"]}]},
                     {"id": "3", "messages": [{"id": "m3"}]}], "historyId": "10"},
    ]
    out = gm.list_history(service, "0", history_types=["messageAdded"], max_results=50)
    assert out["historyId"] == "10" and out["count"] == 3
    assert out["history"] == [{"id": "1", "messagesAdded": ["m1"]},
                              {"id": "2", "labelsRemoved": [{"messageId": "m2", "labelIds": ["UNREAD"]}]},
                              {"id": "3", "messages": ["m3"]}]
    first = service.users.return_value.history.return_value.list.call_args_list[0].kwargs
    assert first == {"userId": "me", "startHistoryId": "0", "maxResults": 50, "historyTypes": ["messageAdded"]}


def test_watch_request_and_expiry():
    assert gm.watch_request("projects/p/topics/t", ["INBOX"], "include") == {
        "topicName": "projects/p/topics/t", "labelIds": ["INBOX"], "labelFilterBehavior": "include"}
    service = MagicMock()
    service.users.return_value.watch.return_value.execute.return_value = {"historyId": "5", "expiration": "1767225600000"}
    assert gm.watch(service, "projects/p/topics/t")["expiresAt"].startswith("2026-01-01")


def test_import_and_insert_upload_rfc822_without_sending():
    service = MagicMock()
    messages = service.users.return_value.messages.return_value
    messages.import_.return_value.execute.return_value = {"id": "i", "threadId": "t", "labelIds": ["INBOX"]}
    out = gm.add_message(service, b"Subject: x\r\n\r\nbody", label_ids=["INBOX"], never_mark_spam=True)
    kwargs = messages.import_.call_args.kwargs
    assert kwargs["body"] == {"labelIds": ["INBOX"]} and kwargs["neverMarkSpam"] is True
    assert kwargs["media_body"].mimetype() == "message/rfc822"
    assert out["id"] == "i"
    gm.add_message(service, b"x", mode="insert", internal_date_source="dateHeader")
    assert messages.insert.call_args.kwargs["internalDateSource"] == "dateHeader"
    messages.send.assert_not_called()
    with pytest.raises(ValueError):
        gm.add_message(service, b"")


def test_vacation_merge_put_keeps_other_fields():
    service = MagicMock()
    settings = service.users.return_value.settings.return_value
    settings.getVacation.return_value.execute.return_value = {"enableAutoReply": False, "responseSubject": "old"}
    gm.set_vacation(service, enable=True, body="<b>away</b>", html=True, start="2026-12-01")
    body = settings.updateVacation.call_args.kwargs["body"]
    assert body == {"enableAutoReply": True, "responseSubject": "old", "responseBodyHtml": "<b>away</b>",
                    "startTime": "1796083200000"}
    with pytest.raises(ValueError):
        gm.set_vacation(service)


def test_imap_pop_auto_forwarding_updates():
    service = MagicMock()
    settings = service.users.return_value.settings.return_value
    settings.getImap.return_value.execute.return_value = {"enabled": True, "maxFolderSize": 0}
    gm.set_imap(service, enable=False)
    assert settings.updateImap.call_args.kwargs["body"] == {"enabled": False, "maxFolderSize": 0}
    settings.getPop.return_value.execute.return_value = {"accessWindow": "disabled"}
    gm.set_pop(service, access_window="allMail", disposition="archive")
    assert settings.updatePop.call_args.kwargs["body"] == {"accessWindow": "allMail", "disposition": "archive"}
    settings.getAutoForwarding.return_value.execute.return_value = {"enabled": False}
    gm.set_auto_forwarding(service, True, "a@example.com", "archive")
    assert settings.updateAutoForwarding.call_args.kwargs["body"] == {
        "enabled": True, "emailAddress": "a@example.com", "disposition": "archive"}


def test_send_as_forwarding_and_delegate_calls():
    service = MagicMock()
    settings = service.users.return_value.settings.return_value
    gm.create_send_as(service, "alias@example.com", display_name="Me", treat_as_alias=True)
    assert settings.sendAs.return_value.create.call_args.kwargs["body"] == {
        "sendAsEmail": "alias@example.com", "displayName": "Me", "treatAsAlias": True}
    gm.update_send_as(service, "alias@example.com", signature="<i>s</i>")
    assert settings.sendAs.return_value.patch.call_args.kwargs == {
        "userId": "me", "sendAsEmail": "alias@example.com", "body": {"signature": "<i>s</i>"}}
    with pytest.raises(ValueError):
        gm.update_send_as(service, "alias@example.com")
    gm.create_forwarding(service, "f@example.com")
    assert settings.forwardingAddresses.return_value.create.call_args.kwargs["body"] == {"forwardingEmail": "f@example.com"}
    gm.create_delegate(service, "d@example.com")
    assert settings.delegates.return_value.create.call_args.kwargs["body"] == {"delegateEmail": "d@example.com"}


def test_delegate_errors_explain_workspace_only():
    service = MagicMock()
    service.users.return_value.settings.return_value.delegates.return_value.list.return_value.execute.side_effect = (
        RuntimeError("<HttpError 403 ... Access restricted to service accounts that have been delegated domain-wide authority>"))
    with pytest.raises(RuntimeError) as e:
        gm.list_delegates(service)
    assert "Google Workspace" in str(e.value)


def test_sharing_commands_need_sharing_scope(capsys):
    import json
    from types import SimpleNamespace

    from gw import auth
    from gw.cli import gmail_mailbox as cli
    creds = SimpleNamespace(scopes=["https://www.googleapis.com/auth/gmail.settings.basic"], granted_scopes=None)
    handler = cli._cmd(cli.SHARING, lambda s, a: gm.create_forwarding(s, a.email))
    with patch.object(auth, "get_credentials", return_value=(creds, "me@example.com")), \
            patch.object(auth, "build") as build, pytest.raises(SystemExit):
        handler(SimpleNamespace(email="x@example.com"))
    build.assert_not_called()
    assert "gmail.settings.sharing" in json.loads(capsys.readouterr().err)["error"]
