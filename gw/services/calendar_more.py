"""Calendar: free/busy, calendar list entries, ACLs, recurring instances, push channels."""

import uuid

from gw.services.calendar import _correct_time_format_for_api as _rfc3339


# -- free/busy -------------------------------------------------------------------

def freebusy_body(time_min, time_max, calendars, timezone=None, group_expansion_max=None,
                  calendar_expansion_max=None):
    body = {
        "timeMin": _rfc3339(time_min, "time_min"),
        "timeMax": _rfc3339(time_max, "time_max"),
        "items": [{"id": c} for c in (calendars or ["primary"])],
    }
    if timezone:
        body["timeZone"] = timezone
    if group_expansion_max:
        body["groupExpansionMax"] = group_expansion_max
    if calendar_expansion_max:
        body["calendarExpansionMax"] = calendar_expansion_max
    return body


def freebusy(service, time_min, time_max, calendars=None, timezone=None, raw=False):
    response = service.freebusy().query(body=freebusy_body(time_min, time_max, calendars, timezone)).execute()
    if raw:
        return response
    out = {"timeMin": response.get("timeMin"), "timeMax": response.get("timeMax"), "calendars": {}}
    for cal_id, info in (response.get("calendars") or {}).items():
        entry = {"busy": info.get("busy", [])}
        if info.get("errors"):
            entry["errors"] = [e.get("reason") for e in info["errors"]]
        out["calendars"][cal_id] = entry
    if response.get("groups"):
        out["groups"] = response["groups"]
    return out


# -- calendar list (the user's subscriptions) -------------------------------------

LIST_FIELDS = ("id", "summary", "summaryOverride", "accessRole", "primary", "selected", "hidden",
               "timeZone", "colorId", "backgroundColor")


def calendar_list(service, show_hidden=False, min_access_role=None, raw=False):
    items, token = [], None
    while True:
        params = {"showHidden": show_hidden}
        if min_access_role:
            params["minAccessRole"] = min_access_role
        if token:
            params["pageToken"] = token
        response = service.calendarList().list(**params).execute()
        items.extend(response.get("items", []))
        token = response.get("nextPageToken")
        if not token:
            break
    if raw:
        return items
    return [{k: i[k] for k in LIST_FIELDS if k in i} for i in items]


def calendar_list_get(service, calendar_id):
    return service.calendarList().get(calendarId=calendar_id).execute()


def entry_body(calendar_id=None, summary_override=None, color_id=None, hidden=None, selected=None,
               default_reminders=None):
    body = {"id": calendar_id, "summaryOverride": summary_override, "colorId": color_id,
            "hidden": hidden, "selected": selected, "defaultReminders": default_reminders}
    return {k: v for k, v in body.items() if v is not None}


def calendar_list_add(service, calendar_id, **fields):
    """Subscribe to (add to the list) a calendar shared with you or public."""
    return service.calendarList().insert(body=entry_body(calendar_id, **fields)).execute()


def calendar_list_update(service, calendar_id, **fields):
    body = entry_body(**fields)
    if not body:
        raise ValueError("Nothing to change: pass --summary-override, --color-id, --hidden or --selected")
    return service.calendarList().patch(calendarId=calendar_id, body=body).execute()


def calendar_list_remove(service, calendar_id):
    """Unsubscribe: removes the calendar from your list; the calendar itself stays."""
    service.calendarList().delete(calendarId=calendar_id).execute()
    return {"removed": calendar_id}


# -- ACL --------------------------------------------------------------------------

ROLES = ["none", "freeBusyReader", "reader", "writer", "owner"]
SCOPE_TYPES = ["default", "user", "group", "domain"]


def acl_list(service, calendar_id="primary"):
    items, token = [], None
    while True:
        params = {"calendarId": calendar_id}
        if token:
            params["pageToken"] = token
        response = service.acl().list(**params).execute()
        items.extend(response.get("items", []))
        token = response.get("nextPageToken")
        if not token:
            break
    return [{"id": i.get("id"), "role": i.get("role"), "scope": i.get("scope")} for i in items]


def acl_get(service, rule_id, calendar_id="primary"):
    return service.acl().get(calendarId=calendar_id, ruleId=rule_id).execute()


def acl_rule(role, scope_type, scope_value=None):
    if role not in ROLES:
        raise ValueError(f"role is one of {ROLES}")
    if scope_type not in SCOPE_TYPES:
        raise ValueError(f"scope type is one of {SCOPE_TYPES}")
    if scope_type != "default" and not scope_value:
        raise ValueError(f"--scope-value (an email or domain) is required for scope type {scope_type}")
    scope = {"type": scope_type}
    if scope_type != "default":
        scope["value"] = scope_value
    return {"role": role, "scope": scope}


def acl_insert(service, role, scope_type, scope_value=None, calendar_id="primary", send_notifications=None):
    params = {"calendarId": calendar_id, "body": acl_rule(role, scope_type, scope_value)}
    if send_notifications is not None:
        params["sendNotifications"] = send_notifications
    return service.acl().insert(**params).execute()


def acl_delete(service, rule_id, calendar_id="primary"):
    service.acl().delete(calendarId=calendar_id, ruleId=rule_id).execute()
    return {"deleted": rule_id, "calendarId": calendar_id}


# -- recurring instances ------------------------------------------------------------

def instances(service, event_id, calendar_id="primary", time_min=None, time_max=None, max_results=50,
              show_deleted=False, timezone=None):
    items, token = [], None
    while len(items) < max_results:
        params = {"calendarId": calendar_id, "eventId": event_id, "maxResults": min(250, max_results - len(items))}
        if time_min:
            params["timeMin"] = _rfc3339(time_min, "time_min")
        if time_max:
            params["timeMax"] = _rfc3339(time_max, "time_max")
        if show_deleted:
            params["showDeleted"] = True
        if timezone:
            params["timeZone"] = timezone
        if token:
            params["pageToken"] = token
        response = service.events().instances(**params).execute()
        items.extend(response.get("items", []))
        token = response.get("nextPageToken")
        if not token:
            break
    return {
        "recurringEventId": event_id,
        "count": len(items),
        "instances": [{
            "id": i.get("id"), "status": i.get("status"), "summary": i.get("summary"),
            "start": (i.get("start") or {}).get("dateTime") or (i.get("start") or {}).get("date"),
            "end": (i.get("end") or {}).get("dateTime") or (i.get("end") or {}).get("date"),
            "originalStartTime": (i.get("originalStartTime") or {}).get("dateTime")
            or (i.get("originalStartTime") or {}).get("date"),
        } for i in items[:max_results]],
    }


# -- push channels ------------------------------------------------------------------

def channel_body(address, channel_id=None, token=None, ttl_seconds=None):
    body = {"id": channel_id or str(uuid.uuid4()), "type": "web_hook", "address": address}
    if token:
        body["token"] = token
    if ttl_seconds:
        body["params"] = {"ttl": str(ttl_seconds)}  # Calendar takes the lifetime as params.ttl (seconds)
    return body


def watch_events(service, address, calendar_id="primary", channel_id=None, token=None, ttl_seconds=None):
    return service.events().watch(
        calendarId=calendar_id, body=channel_body(address, channel_id, token, ttl_seconds)
    ).execute()


def stop_channel(service, channel_id, resource_id):
    service.channels().stop(body={"id": channel_id, "resourceId": resource_id}).execute()
    return {"stopped": True, "id": channel_id, "resourceId": resource_id}
