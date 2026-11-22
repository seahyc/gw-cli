import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from gw.services import people as pp
from gw.services import tasks as tk

PERSON = {"resourceName": "people/c1", "etag": "e1", "names": [{"displayName": "Ann Lee"}],
          "emailAddresses": [{"value": "ann@example.com"}], "organizations": [{"name": "Acme", "title": "CTO"}]}


def test_summarize_person():
    assert pp.summarize(PERSON) == {"resourceName": "people/c1", "name": "Ann Lee", "emails": ["ann@example.com"],
                                    "phones": [], "organization": "CTO - Acme"}


def test_list_contacts_pages():
    service = MagicMock()
    service.people.return_value.connections.return_value.list.return_value.execute.side_effect = [
        {"connections": [PERSON], "nextPageToken": "n"}, {"connections": [PERSON]}]
    out = pp.list_contacts(service, max_results=10)
    assert out["count"] == 2
    first = service.people.return_value.connections.return_value.list.call_args_list[0].kwargs
    assert first == {"resourceName": "people/me", "personFields": pp.DEFAULT_FIELDS, "pageSize": 10}


def test_search_warms_up_then_queries():
    service = MagicMock()
    search = service.people.return_value.searchContacts
    search.return_value.execute.return_value = {"results": [{"person": PERSON}]}
    out = pp.search_contacts(service, "ann")
    assert [c.kwargs["query"] for c in search.call_args_list] == ["", "ann"]
    assert out["contacts"][0]["name"] == "Ann Lee"
    other = service.otherContacts.return_value.search
    other.return_value.execute.return_value = {"results": []}
    pp.search_contacts(service, "bob", other=True)
    assert other.call_args.kwargs["readMask"] == pp.OTHER_FIELDS


def test_person_body_and_update_uses_etag():
    body, fields = pp.person_body("Ann", "Lee", ["a@x.com"], None, "Acme", None, "met at expo")
    assert body == {"names": [{"givenName": "Ann", "familyName": "Lee"}], "emailAddresses": [{"value": "a@x.com"}],
                    "organizations": [{"name": "Acme"}],
                    "biographies": [{"value": "met at expo", "contentType": "TEXT_PLAIN"}]}
    assert fields == ["names", "emailAddresses", "organizations", "biographies"]
    service = MagicMock()
    service.people.return_value.get.return_value.execute.return_value = PERSON
    service.people.return_value.updateContact.return_value.execute.return_value = PERSON
    pp.update_contact(service, "people/c1", {"emailAddresses": [{"value": "b@x.com"}]}, ["emailAddresses"])
    kwargs = service.people.return_value.updateContact.call_args.kwargs
    assert kwargs["updatePersonFields"] == "emailAddresses" and kwargs["body"]["etag"] == "e1"
    with pytest.raises(ValueError):
        pp.update_contact(service, "people/c1", {}, [])
    with pytest.raises(ValueError):
        pp.create_contact(service, {})


def test_other_contacts_and_copy():
    service = MagicMock()
    service.otherContacts.return_value.list.return_value.execute.return_value = {"otherContacts": [PERSON]}
    assert pp.list_other_contacts(service)["count"] == 1
    service.otherContacts.return_value.copyOtherContactToMyContactsGroup.return_value.execute.return_value = PERSON
    pp.copy_other_contact(service, "otherContacts/o1")
    assert service.otherContacts.return_value.copyOtherContactToMyContactsGroup.call_args.kwargs == {
        "resourceName": "otherContacts/o1", "body": {"copyMask": pp.OTHER_FIELDS}}
    pp.delete_contact(service, "people/c1")
    service.people.return_value.deleteContact.assert_called_once_with(resourceName="people/c1")


def test_tasks_crud_requests():
    service = MagicMock()
    service.tasks.return_value.insert.return_value.execute.return_value = {"id": "t1", "title": "Do", "status": "needsAction"}
    assert tk.create_task(service, "Do", due="2026-12-01", parent="p")["id"] == "t1"
    assert service.tasks.return_value.insert.call_args.kwargs == {
        "tasklist": "@default", "parent": "p", "body": {"title": "Do", "due": "2026-12-01T00:00:00.000Z"}}
    tk.update_task(service, "t1", status="needsAction")
    assert service.tasks.return_value.patch.call_args.kwargs["body"] == {"status": "needsAction", "completed": None}
    tk.update_task(service, "t1", status="completed")
    assert service.tasks.return_value.patch.call_args.kwargs["body"] == {"status": "completed"}
    with pytest.raises(ValueError):
        tk.update_task(service, "t1")
    tk.move_task(service, "t1", destination="L2")
    assert service.tasks.return_value.move.call_args.kwargs == {"tasklist": "@default", "task": "t1", "destinationTasklist": "L2"}
    tk.clear_completed(service, "L")
    service.tasks.return_value.clear.assert_called_once_with(tasklist="L")


def test_list_tasks_and_tasklists_page():
    service = MagicMock()
    service.tasks.return_value.list.return_value.execute.side_effect = [
        {"items": [{"id": "a", "title": "A"}], "nextPageToken": "n"}, {"items": [{"id": "b"}]}]
    out = tk.list_tasks(service, show_completed=False, due_max="2026-12-31")
    assert [t["id"] for t in out["tasks"]] == ["a", "b"]
    first = service.tasks.return_value.list.call_args_list[0].kwargs
    assert first["showCompleted"] is False and first["dueMax"] == "2026-12-31T00:00:00.000Z"
    service.tasklists.return_value.list.return_value.execute.return_value = {"items": [{"id": "L", "title": "Mine"}]}
    assert tk.list_tasklists(service) == [{"id": "L", "title": "Mine", "updated": None}]


def test_tasks_command_reports_missing_scope(capsys):
    import argparse

    from gw import auth
    from gw.cli import tasks as cli
    parser = argparse.ArgumentParser()
    cli.register(parser.add_subparsers(dest="service"))
    args = parser.parse_args(["tasks", "lists"])
    creds = SimpleNamespace(scopes=["https://www.googleapis.com/auth/drive"], granted_scopes=None)
    with patch.object(auth, "get_credentials", return_value=(creds, "me@example.com")), pytest.raises(SystemExit):
        args.func(args)
    assert "auth/tasks" in json.loads(capsys.readouterr().err)["error"]
