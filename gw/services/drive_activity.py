"""Drive Activity API v2 (activity:query) and Drive change feeds / push channels.

Activity answers "who did what to this file or folder, and when": edits,
comments, renames, moves, permission changes, deletes and restores.
Changes (changes.getStartPageToken / changes.list) is the account-wide change
feed; files.watch, changes.watch and channels.stop manage push notification
channels that POST to a web hook you run.
"""

import re
import time
import uuid

ACTION_TYPES = [
    "CREATE", "EDIT", "MOVE", "RENAME", "DELETE", "RESTORE", "PERMISSION_CHANGE",
    "COMMENT", "DLP_CHANGE", "REFERENCE", "SETTINGS_CHANGE", "APPLIED_LABEL_CHANGE",
]
_ID = re.compile(r"/d/([A-Za-z0-9_-]{10,})|/folders/([A-Za-z0-9_-]{10,})|[?&]id=([A-Za-z0-9_-]{10,})")


def file_id(value):
    """Accept a Drive ID or a Docs/Sheets/Drive URL."""
    match = _ID.search(value or "")
    return next(g for g in match.groups() if g) if match else value


# ---------------------------------------------------------------------------
# Drive Activity
# ---------------------------------------------------------------------------

def _rfc3339(value):
    return f"{value}T00:00:00Z" if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) else value


def build_filter(since=None, until=None, actions=None, exclude=None, extra=None):
    since, until = since and _rfc3339(since), until and _rfc3339(until)
    parts = []
    if since:
        parts.append(f'time >= "{since}"')
    if until:
        parts.append(f'time < "{until}"')
    if actions:
        parts.append(f"detail.action_detail_case:({' '.join(a.upper() for a in actions)})")
    for action in exclude or []:
        parts.append(f"-detail.action_detail_case:{action.upper()}")
    if extra:
        parts.append(extra)
    return " AND ".join(parts) or None


def query_body(item_id=None, folder_id=None, filter_=None, page_size=None, consolidate=False, page_token=None):
    if bool(item_id) == bool(folder_id):
        raise ValueError("Give exactly one of a file (itemName) or a folder (ancestorName)")
    body = {"itemName": f"items/{item_id}"} if item_id else {"ancestorName": f"items/{folder_id}"}
    if filter_:
        body["filter"] = filter_
    if page_size:
        body["pageSize"] = page_size
    if consolidate:
        body["consolidationStrategy"] = {"legacy": {}}
    if page_token:
        body["pageToken"] = page_token
    return body


def _user(user):
    if not user:
        return None
    if "knownUser" in user:
        known = user["knownUser"]
        return "me" if known.get("isCurrentUser") else known.get("personName")
    if "deletedUser" in user:
        return "deleted user"
    return "unknown user"


def _actor(actor):
    if "user" in actor:
        return _user(actor["user"])
    if "impersonation" in actor:
        return f"impersonated {_user(actor['impersonation'].get('impersonatedUser'))}"
    if "administrator" in actor:
        return "administrator"
    if "anonymous" in actor:
        return "anonymous"
    if "system" in actor:
        return f"system ({actor['system'].get('type', 'unknown')})"
    return "unknown"


def _permission(p):
    who = (
        _user(p.get("user")) if p.get("user")
        else f"group {p['group'].get('email', p['group'].get('title'))}" if p.get("group")
        else f"domain {p['domain'].get('name')}" if p.get("domain")
        else "anyone with the link" if "anyone" in p
        else "unknown"
    )
    return f"{who}: {p.get('role', 'ROLE_UNSPECIFIED').lower()}"


def _target(target):
    if "driveItem" in target:
        item = target["driveItem"]
        return {"id": item.get("name", "").removeprefix("items/"), "title": item.get("title"),
                "mimeType": item.get("mimeType")}
    if "fileComment" in target:
        parent = target["fileComment"].get("parent", {})
        return {"id": parent.get("name", "").removeprefix("items/"), "title": parent.get("title"),
                "comment": target["fileComment"].get("legacyCommentId") or True}
    if "drive" in target:
        return {"drive": target["drive"].get("name"), "title": target["drive"].get("title")}
    return target


def describe_action(detail):
    """(action name, short human detail) for an ActionDetail."""
    if not detail:
        return "unknown", None
    kind, value = next(iter(detail.items()))
    note = None
    if kind == "rename":
        note = f"{value.get('oldTitle')!r} -> {value.get('newTitle')!r}"
    elif kind == "create":
        note = next(iter(value), None)
    elif kind == "delete" or kind == "restore":
        note = (value.get("type") or "").lower() or None
    elif kind == "move":
        added = [p.get("driveItem", {}).get("title") for p in value.get("addedParents", [])]
        removed = [p.get("driveItem", {}).get("title") for p in value.get("removedParents", [])]
        note = f"from {removed} to {added}"
    elif kind == "permissionChange":
        added = [_permission(p) for p in value.get("addedPermissions", [])]
        removed = [_permission(p) for p in value.get("removedPermissions", [])]
        note = "; ".join(filter(None, [f"added {added}" if added else "", f"removed {removed}" if removed else ""]))
    elif kind == "comment":
        sub, sub_value = next(((k, v) for k, v in value.items() if k != "mentionedUsers"), (None, {}))
        note = f"{sub} {str((sub_value or {}).get('subtype', '')).lower()}".strip() if sub else None
        mentioned = [_user(u) for u in value.get("mentionedUsers", [])]
        if mentioned:
            note = f"{note}, mentions {mentioned}"
    return kind, note


def summarize_activity(activity):
    when = activity.get("timestamp") or (activity.get("timeRange") or {}).get("endTime")
    action, note = describe_action(activity.get("primaryActionDetail"))
    out = {
        "time": when,
        "action": action,
        "actors": [_actor(a) for a in activity.get("actors", [])],
        "targets": [_target(t) for t in activity.get("targets", [])],
    }
    if note:
        out["detail"] = note
    if (activity.get("timeRange") or {}).get("startTime"):
        out["from"] = activity["timeRange"]["startTime"]
    extra = [describe_action(a.get("detail"))[0] for a in activity.get("actions", [])]
    if len(extra) > 1:
        out["allActions"] = extra
    return out


def resolve_people(people_service, activities):
    """Replace people/ACCOUNT_ID actors with names where the People API knows them."""
    ids = sorted({a for act in activities for a in act["actors"] if a and a.startswith("people/")})
    names = {}
    for start in range(0, len(ids), 50):
        try:
            response = people_service.people().getBatchGet(
                resourceNames=ids[start:start + 50], personFields="names,emailAddresses"
            ).execute()
        except Exception:  # noqa: BLE001 - best effort: unresolved ids stay as people/ID
            break
        for r in response.get("responses", []):
            person = r.get("person") or {}
            name = (person.get("names") or [{}])[0].get("displayName")
            email = (person.get("emailAddresses") or [{}])[0].get("value")
            if name or email:
                names[r.get("requestedResourceName")] = f"{name} <{email}>" if name and email else name or email
    for act in activities:
        act["actors"] = [names.get(a, a) for a in act["actors"]]
    return activities


def query_activity(service, item_id=None, folder_id=None, filter_=None, max_results=100,
                   consolidate=False, raw=False, people_service=None):
    activities, token = [], None
    while len(activities) < max_results:
        body = query_body(item_id, folder_id, filter_, min(100, max_results - len(activities)), consolidate, token)
        response = service.activity().query(body=body).execute()
        activities.extend(response.get("activities", []) or [])
        token = response.get("nextPageToken")
        if not token:
            break
    activities = activities[:max_results]
    if raw:
        return {"activities": activities, "nextPageToken": token}
    rows = [summarize_activity(a) for a in activities]
    if people_service is not None:
        resolve_people(people_service, rows)
    result = {"item": item_id or folder_id, "scope": "file" if item_id else "folder tree",
              "filter": filter_, "count": len(rows), "activities": rows}
    if token:
        result["nextPageToken"] = token
    return result


# ---------------------------------------------------------------------------
# Drive changes and push channels
# ---------------------------------------------------------------------------

CHANGE_FIELDS = (
    "nextPageToken,newStartPageToken,changes(changeType,time,removed,fileId,driveId,"
    "file(id,name,mimeType,modifiedTime,trashed,lastModifyingUser(displayName,emailAddress)))"
)


def start_page_token(service, drive_id=None):
    params = {"supportsAllDrives": True}
    if drive_id:
        params["driveId"] = drive_id
    return service.changes().getStartPageToken(**params).execute()


def _summarize_change(change):
    f = change.get("file") or {}
    out = {"time": change.get("time"), "type": change.get("changeType"), "fileId": change.get("fileId")}
    if change.get("removed"):
        out["removed"] = True
    if f:
        out.update({"name": f.get("name"), "mimeType": f.get("mimeType"), "modifiedTime": f.get("modifiedTime")})
        if f.get("trashed"):
            out["trashed"] = True
        user = f.get("lastModifyingUser") or {}
        if user:
            out["lastModifiedBy"] = user.get("emailAddress") or user.get("displayName")
    if change.get("driveId"):
        out["driveId"] = change["driveId"]
    return out


def list_changes(service, page_token, max_results=100, include_removed=True, drive_id=None,
                 all_drives=False, restrict_to_my_drive=False, raw=False):
    changes, token, new_start = [], page_token, None
    while token and len(changes) < max_results:
        params = {
            "pageToken": token, "pageSize": min(1000, max_results - len(changes)),
            "includeRemoved": include_removed, "supportsAllDrives": True, "fields": CHANGE_FIELDS,
        }
        if drive_id:
            params.update(driveId=drive_id, includeItemsFromAllDrives=True)
        elif all_drives:
            params["includeItemsFromAllDrives"] = True
        if restrict_to_my_drive:
            params["restrictToMyDrive"] = True
        response = service.changes().list(**params).execute()
        changes.extend(response.get("changes", []) or [])
        new_start = response.get("newStartPageToken")
        token = response.get("nextPageToken")
    out = {"count": len(changes), "changes": changes if raw else [_summarize_change(c) for c in changes]}
    if token:
        out["nextPageToken"] = token  # more changes: call again with this token
    if new_start:
        out["newStartPageToken"] = new_start  # caught up: save for the next poll
    return out


def channel_body(address, channel_id=None, token=None, ttl_seconds=None, now_ms=None):
    body = {"id": channel_id or str(uuid.uuid4()), "type": "web_hook", "address": address}
    if token:
        body["token"] = token
    if ttl_seconds:
        body["expiration"] = str(int((now_ms if now_ms is not None else time.time() * 1000) + ttl_seconds * 1000))
    return body


def watch_file(service, file_id_, address, channel_id=None, token=None, ttl_seconds=None):
    return service.files().watch(
        fileId=file_id_, supportsAllDrives=True, body=channel_body(address, channel_id, token, ttl_seconds)
    ).execute()


def watch_changes(service, page_token, address, channel_id=None, token=None, ttl_seconds=None, drive_id=None):
    params = {"pageToken": page_token, "supportsAllDrives": True,
              "body": channel_body(address, channel_id, token, ttl_seconds)}
    if drive_id:
        params.update(driveId=drive_id, includeItemsFromAllDrives=True)
    return service.changes().watch(**params).execute()


def stop_channel(service, channel_id, resource_id):
    service.channels().stop(body={"id": channel_id, "resourceId": resource_id}).execute()
    return {"stopped": True, "id": channel_id, "resourceId": resource_id}
