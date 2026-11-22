"""Google Tasks API: task lists and tasks."""

import re

DEFAULT_LIST = "@default"


def _due(value):
    if value and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return f"{value}T00:00:00.000Z"  # Tasks keeps only the date part
    return value


def summarize(task):
    out = {k: task.get(k) for k in ("id", "title", "status", "due", "completed", "notes", "parent", "updated")
           if task.get(k) is not None}
    if task.get("webViewLink"):
        out["link"] = task["webViewLink"]
    return out


# -- task lists ---------------------------------------------------------------

def list_tasklists(service):
    lists, token = [], None
    while True:
        response = service.tasklists().list(maxResults=100, **({"pageToken": token} if token else {})).execute()
        lists.extend(response.get("items", []) or [])
        token = response.get("nextPageToken")
        if not token:
            break
    return [{"id": t.get("id"), "title": t.get("title"), "updated": t.get("updated")} for t in lists]


def create_tasklist(service, title):
    return service.tasklists().insert(body={"title": title}).execute()


def rename_tasklist(service, tasklist, title):
    return service.tasklists().patch(tasklist=tasklist, body={"title": title}).execute()


def delete_tasklist(service, tasklist):
    service.tasklists().delete(tasklist=tasklist).execute()
    return {"deleted": tasklist}


# -- tasks --------------------------------------------------------------------

def list_tasks(service, tasklist=DEFAULT_LIST, show_completed=True, show_hidden=False, due_min=None,
               due_max=None, updated_min=None, max_results=100, raw=False):
    tasks, token = [], None
    while len(tasks) < max_results:
        params = {"tasklist": tasklist, "maxResults": min(100, max_results - len(tasks)),
                  "showCompleted": show_completed, "showHidden": show_hidden}
        if due_min:
            params["dueMin"] = _due(due_min)
        if due_max:
            params["dueMax"] = _due(due_max)
        if updated_min:
            params["updatedMin"] = _due(updated_min)
        if token:
            params["pageToken"] = token
        response = service.tasks().list(**params).execute()
        tasks.extend(response.get("items", []) or [])
        token = response.get("nextPageToken")
        if not token:
            break
    return {"tasklist": tasklist, "count": len(tasks), "tasks": tasks if raw else [summarize(t) for t in tasks]}


def get_task(service, task, tasklist=DEFAULT_LIST):
    return service.tasks().get(tasklist=tasklist, task=task).execute()


def task_body(title=None, notes=None, due=None, status=None):
    body = {"title": title, "notes": notes, "due": _due(due), "status": status}
    return {k: v for k, v in body.items() if v is not None}


def create_task(service, title, tasklist=DEFAULT_LIST, notes=None, due=None, parent=None, previous=None):
    params = {"tasklist": tasklist, "body": task_body(title, notes, due)}
    if parent:
        params["parent"] = parent
    if previous:
        params["previous"] = previous
    return summarize(service.tasks().insert(**params).execute())


def update_task(service, task, tasklist=DEFAULT_LIST, title=None, notes=None, due=None, status=None):
    body = task_body(title, notes, due, status)
    if status == "needsAction":
        body["completed"] = None  # reopening clears the completion time
    if not body:
        raise ValueError("Nothing to change: pass --title, --notes, --due or --status")
    return summarize(service.tasks().patch(tasklist=tasklist, task=task, body=body).execute())


def delete_task(service, task, tasklist=DEFAULT_LIST):
    service.tasks().delete(tasklist=tasklist, task=task).execute()
    return {"deleted": task, "tasklist": tasklist}


def move_task(service, task, tasklist=DEFAULT_LIST, parent=None, previous=None, destination=None):
    params = {"tasklist": tasklist, "task": task}
    if parent:
        params["parent"] = parent
    if previous:
        params["previous"] = previous
    if destination:
        params["destinationTasklist"] = destination
    return summarize(service.tasks().move(**params).execute())


def clear_completed(service, tasklist=DEFAULT_LIST):
    """Hide all completed tasks of a list (they stay retrievable with --show-hidden)."""
    service.tasks().clear(tasklist=tasklist).execute()
    return {"cleared": tasklist}
