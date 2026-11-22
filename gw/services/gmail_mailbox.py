"""Gmail mailbox sync and settings.

Sync: users.history.list (changes since a historyId), users.watch / users.stop
(Pub/Sub push), users.messages.import / insert (add an RFC 822 message to the
mailbox without sending it).

Settings: send-as aliases, vacation responder, forwarding addresses,
auto-forwarding, IMAP, POP and delegates (delegates exist only on Google
Workspace accounts). Update commands read the current setting, apply the
changed fields and PUT the result, so unspecified fields keep their values.
"""

import io
from datetime import datetime, timezone

HISTORY_TYPES = ["messageAdded", "messageDeleted", "labelAdded", "labelRemoved"]


def _users(service):
    return service.users()


def _settings(service):
    return service.users().settings()


# ---------------------------------------------------------------------------
# History, watch
# ---------------------------------------------------------------------------

def current_history_id(service):
    profile = _users(service).getProfile(userId="me").execute()
    return {"emailAddress": profile.get("emailAddress"), "historyId": profile.get("historyId"),
            "messagesTotal": profile.get("messagesTotal")}


def _ids(items, key="message"):
    return [i.get(key, {}).get("id") for i in items or []]


def summarize_history(record):
    out = {"id": record.get("id")}
    if record.get("messagesAdded"):
        out["messagesAdded"] = _ids(record["messagesAdded"])
    if record.get("messagesDeleted"):
        out["messagesDeleted"] = _ids(record["messagesDeleted"])
    for key in ("labelsAdded", "labelsRemoved"):
        if record.get(key):
            out[key] = [{"messageId": i.get("message", {}).get("id"), "labelIds": i.get("labelIds", [])}
                        for i in record[key]]
    if len(out) == 1 and record.get("messages"):
        out["messages"] = [m.get("id") for m in record["messages"]]  # changed, no typed detail
    return out


def list_history(service, start_history_id, history_types=None, label_id=None, max_results=500, raw=False):
    records, token, latest = [], None, None
    while len(records) < max_results:
        params = {"userId": "me", "startHistoryId": start_history_id,
                  "maxResults": min(500, max_results - len(records))}
        if history_types:
            params["historyTypes"] = history_types
        if label_id:
            params["labelId"] = label_id
        if token:
            params["pageToken"] = token
        response = _users(service).history().list(**params).execute()
        records.extend(response.get("history", []) or [])
        latest = response.get("historyId", latest)
        token = response.get("nextPageToken")
        if not token:
            break
    out = {"startHistoryId": start_history_id, "historyId": latest, "count": len(records),
           "history": records if raw else [summarize_history(r) for r in records]}
    if token:
        out["nextPageToken"] = token
    return out


def watch_request(topic, label_ids=None, label_filter=None):
    body = {"topicName": topic}
    if label_ids:
        body["labelIds"] = label_ids
    if label_filter:
        body["labelFilterBehavior"] = label_filter
    return body


def watch(service, topic, label_ids=None, label_filter=None):
    response = _users(service).watch(userId="me", body=watch_request(topic, label_ids, label_filter)).execute()
    if response.get("expiration"):
        response["expiresAt"] = datetime.fromtimestamp(int(response["expiration"]) / 1000, timezone.utc).isoformat()
    return response


def stop_watch(service):
    _users(service).stop(userId="me").execute()
    return {"stopped": True}


# ---------------------------------------------------------------------------
# Import / insert (no sending)
# ---------------------------------------------------------------------------

def _media(raw_bytes):
    from googleapiclient.http import MediaIoBaseUpload
    return MediaIoBaseUpload(io.BytesIO(raw_bytes), mimetype="message/rfc822", resumable=True)


def add_message(service, raw_bytes, mode="import", label_ids=None, internal_date_source=None,
                never_mark_spam=False, process_for_calendar=False, deleted=False, thread_id=None):
    """Put an RFC 822 message into the mailbox. mode='import' scans it like received mail;
    mode='insert' stores it directly (like IMAP APPEND). Neither sends anything."""
    if not raw_bytes:
        raise ValueError("The message file is empty")
    body = {}
    if label_ids:
        body["labelIds"] = label_ids
    if thread_id:
        body["threadId"] = thread_id
    params = {"userId": "me", "body": body, "media_body": _media(raw_bytes)}
    if internal_date_source:
        params["internalDateSource"] = internal_date_source
    if deleted:
        params["deleted"] = True
    messages = _users(service).messages()
    if mode == "import":
        if never_mark_spam:
            params["neverMarkSpam"] = True
        if process_for_calendar:
            params["processForCalendar"] = True
        response = messages.import_(**params).execute()
    elif mode == "insert":
        response = messages.insert(**params).execute()
    else:
        raise ValueError("mode is import or insert")
    return {"id": response.get("id"), "threadId": response.get("threadId"), "labelIds": response.get("labelIds")}


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

def _merge_put(get, put, changes):
    current = get().execute()
    changes = {k: v for k, v in changes.items() if v is not None}
    if not changes:
        raise ValueError("Nothing to change: pass at least one setting")
    return put({**current, **changes}).execute()


def _epoch_ms(value):
    if value is None or str(value).isdigit():
        return value
    text = str(value)
    if len(text) == 10:
        text += "T00:00:00+00:00"
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return str(int(moment.timestamp() * 1000))


# Vacation
def get_vacation(service):
    return _settings(service).getVacation(userId="me").execute()


def vacation_changes(enable=None, subject=None, body=None, html=False, start=None, end=None,
                     contacts_only=None, domain_only=None):
    changes = {"enableAutoReply": enable, "responseSubject": subject,
               "restrictToContacts": contacts_only, "restrictToDomain": domain_only,
               "startTime": _epoch_ms(start), "endTime": _epoch_ms(end)}
    if body is not None:
        changes["responseBodyHtml" if html else "responseBodyPlainText"] = body
    return changes


def set_vacation(service, **kwargs):
    s = _settings(service)
    return _merge_put(lambda: s.getVacation(userId="me"), lambda b: s.updateVacation(userId="me", body=b),
                      vacation_changes(**kwargs))


# Auto-forwarding
def get_auto_forwarding(service):
    return _settings(service).getAutoForwarding(userId="me").execute()


def set_auto_forwarding(service, enable=None, email=None, disposition=None):
    s = _settings(service)
    return _merge_put(lambda: s.getAutoForwarding(userId="me"),
                      lambda b: s.updateAutoForwarding(userId="me", body=b),
                      {"enabled": enable, "emailAddress": email, "disposition": disposition})


# IMAP / POP
def get_imap(service):
    return _settings(service).getImap(userId="me").execute()


def set_imap(service, enable=None, auto_expunge=None, expunge_behavior=None, max_folder_size=None):
    s = _settings(service)
    return _merge_put(lambda: s.getImap(userId="me"), lambda b: s.updateImap(userId="me", body=b),
                      {"enabled": enable, "autoExpunge": auto_expunge, "expungeBehavior": expunge_behavior,
                       "maxFolderSize": max_folder_size})


def get_pop(service):
    return _settings(service).getPop(userId="me").execute()


def set_pop(service, access_window=None, disposition=None):
    s = _settings(service)
    return _merge_put(lambda: s.getPop(userId="me"), lambda b: s.updatePop(userId="me", body=b),
                      {"accessWindow": access_window, "disposition": disposition})


# Forwarding addresses
def list_forwarding(service):
    return _settings(service).forwardingAddresses().list(userId="me").execute().get("forwardingAddresses", [])


def get_forwarding(service, email):
    return _settings(service).forwardingAddresses().get(userId="me", forwardingEmail=email).execute()


def create_forwarding(service, email):
    """Google emails a verification link to that address before it can be used."""
    return _settings(service).forwardingAddresses().create(userId="me", body={"forwardingEmail": email}).execute()


def delete_forwarding(service, email):
    _settings(service).forwardingAddresses().delete(userId="me", forwardingEmail=email).execute()
    return {"deleted": email}


# Send-as aliases
def list_send_as(service):
    return _settings(service).sendAs().list(userId="me").execute().get("sendAs", [])


def get_send_as(service, email):
    return _settings(service).sendAs().get(userId="me", sendAsEmail=email).execute()


def send_as_body(email=None, display_name=None, reply_to=None, signature=None, treat_as_alias=None,
                 is_default=None, smtp=None):
    body = {"sendAsEmail": email, "displayName": display_name, "replyToAddress": reply_to,
            "signature": signature, "treatAsAlias": treat_as_alias, "isDefault": is_default, "smtpMsa": smtp}
    return {k: v for k, v in body.items() if v is not None}


def create_send_as(service, email, **fields):
    return _settings(service).sendAs().create(userId="me", body=send_as_body(email, **fields)).execute()


def update_send_as(service, email, **fields):
    body = send_as_body(**fields)
    if not body:
        raise ValueError("Nothing to change: pass at least one field")
    return _settings(service).sendAs().patch(userId="me", sendAsEmail=email, body=body).execute()


def delete_send_as(service, email):
    _settings(service).sendAs().delete(userId="me", sendAsEmail=email).execute()
    return {"deleted": email}


def verify_send_as(service, email):
    """Re-send the verification email for a pending alias."""
    _settings(service).sendAs().verify(userId="me", sendAsEmail=email).execute()
    return {"verificationSent": email}


# Delegates (Google Workspace accounts only)
WORKSPACE_ONLY = (
    "Gmail delegates through the API exist only on Google Workspace, and Google lets only a service "
    "account with domain-wide delegation manage them (not @gmail.com, not an ordinary user token)."
)


def _delegate_call(call):
    try:
        return call()
    except Exception as e:  # noqa: BLE001 - add the Workspace hint, keep Google's text
        text = str(e)
        hints = ("domain-wide", "FAILED_PRECONDITION", "not available", "HttpError 400")
        if any(h in text for h in hints):
            raise RuntimeError(f"{text}\n{WORKSPACE_ONLY}") from e
        raise


def list_delegates(service):
    return _delegate_call(lambda: _settings(service).delegates().list(userId="me").execute().get("delegates", []))


def get_delegate(service, email):
    return _delegate_call(lambda: _settings(service).delegates().get(userId="me", delegateEmail=email).execute())


def create_delegate(service, email):
    return _delegate_call(
        lambda: _settings(service).delegates().create(userId="me", body={"delegateEmail": email}).execute())


def delete_delegate(service, email):
    _delegate_call(lambda: _settings(service).delegates().delete(userId="me", delegateEmail=email).execute())
    return {"deleted": email}
