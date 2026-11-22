"""Google Sheets comments through the Sheets API (revision 20261118 onwards).

Reading: ``spreadsheets.get`` with ``commentsViewMode=COMMENTS_VIEW_MODE_INCLUDED``
returns ``comments[]`` (CommentThread) and, per tab, ``commentAnchors[]``.
A thread's ``anchorId`` names one anchor, whose ``range`` is the commented cell.
The same string is Drive's ``comment.anchor``, byte for byte, so Drive comments
can be placed too.

Writing goes through ``spreadsheets.batchUpdate``: insertComment (pinned to one
cell), addCommentReply (also RESOLVE / REOPEN), updateCommentPost, deleteComment
and deleteCommentReply. Drive-API comments on a Sheet come out unanchored, which
is why ``gw comments create --cell`` routes here.
"""

import re

from gw.services._helpers.sheets_helpers import (
    _index_to_column,
    _parse_a1_range,
    _quote_sheet_title_for_a1,
)

COMMENTS_VIEW = "COMMENTS_VIEW_MODE_INCLUDED"
SHEETS_MIME = "application/vnd.google-apps.spreadsheet"
ANCHOR_FIELDS = "sheets(properties(sheetId,title),commentAnchors)"
_TAGS = re.compile(r"<[^>]+>")


# ---------------------------------------------------------------------------
# Anchors -> cells
# ---------------------------------------------------------------------------

def anchor_location(title, sheet_id, grid_range):
    """Where one CommentAnchor points.

    Returns {tab, gid, cell, a1} plus ``gone: "row" | "column"`` when the range has
    collapsed to zero size, meaning the commented row or column was deleted since;
    ``cell`` is then where it used to be.
    """
    r = grid_range or {}
    r0 = r.get("startRowIndex", 0)
    c0 = r.get("startColumnIndex", 0)
    r1 = r.get("endRowIndex")
    c1 = r.get("endColumnIndex")
    gone = "row" if r1 == r0 else "column" if c1 == c0 else None
    first = f"{_index_to_column(c0)}{r0 + 1}"
    last_col = max(c0, (c1 if c1 is not None else c0 + 1) - 1)
    last_row = max(r0, (r1 if r1 is not None else r0 + 1) - 1)
    last = f"{_index_to_column(last_col)}{last_row + 1}"
    cell = first if first == last or gone else f"{first}:{last}"
    location = {
        "tab": title,
        "gid": sheet_id,
        "cell": cell,
        "a1": f"{_quote_sheet_title_for_a1(title)}!{cell}",
    }
    if gone:
        location["gone"] = gone
    return location


def anchor_map(spreadsheet):
    """{anchorId: location} for every comment anchor of a spreadsheet resource."""
    out = {}
    for sheet in spreadsheet.get("sheets", []) or []:
        props = sheet.get("properties", {})
        for anchor in sheet.get("commentAnchors", []) or []:
            out[anchor.get("anchorId")] = anchor_location(
                props.get("title"), props.get("sheetId"), anchor.get("range")
            )
    return out


def describe_location(location):
    """One-line description: 'Tab'!B5, a deleted row/column, or no place left."""
    if not location:
        return "no anchor (unanchored, or its tab was deleted)"
    if location.get("gone"):
        return f"{location['a1']} ({location['gone']} deleted)"
    return location["a1"]


def get_with_comments(service, file_id, fields):
    """spreadsheets.get with commentsViewMode=COMMENTS_VIEW_MODE_INCLUDED.

    The discovery document bundled with google-api-python-client predates the
    parameter (and the client rejects unknown keyword arguments), so it is
    appended to the request URI.
    """
    request = service.spreadsheets().get(spreadsheetId=file_id, fields=fields)
    uri = getattr(request, "uri", None)
    if isinstance(uri, str):
        request.uri = f"{uri}{'&' if '?' in uri else '?'}commentsViewMode={COMMENTS_VIEW}"
    return request.execute()


def fetch_anchors(service, file_id):
    return anchor_map(get_with_comments(service, file_id, ANCHOR_FIELDS))


# ---------------------------------------------------------------------------
# Reading threads
# ---------------------------------------------------------------------------

def _post_text(post):
    if post.get("content"):
        return post["content"]
    html = post.get("contentHtml") or ""
    return _TAGS.sub("", html).replace("&nbsp;", " ").replace("&amp;", "&").replace(
        "&lt;", "<").replace("&gt;", ">").replace("&quot;", '"').replace("&#39;", "'")


def _summarize_post(post):
    out = {
        "postId": post.get("postId"),
        "author": (post.get("author") or {}).get("displayName"),
        "content": _post_text(post),
        "created": post.get("createTime"),
    }
    if post.get("updateTime") and post.get("updateTime") != post.get("createTime"):
        out["updated"] = post["updateTime"]
    action = post.get("commentAction")
    if action and action not in ("COMMENT_ACTION_TYPE_UNSPECIFIED", "NO_COMMENT_ACTION_CHANGE"):
        out["action"] = action
    if post.get("assigneeEmail"):
        out["assignee"] = post["assigneeEmail"]
    if post.get("deleted"):
        out["deleted"] = True
    return out


def summarize_thread(thread, anchors):
    head = thread.get("headPost") or {}
    location = anchors.get(thread.get("anchorId"))
    out = {
        "commentId": thread.get("commentId"),
        "status": thread.get("status"),
        "where": describe_location(location),
        "location": location,
        "anchorId": thread.get("anchorId"),
        "quote": thread.get("plainTextQuote"),
        **{k: v for k, v in _summarize_post(head).items() if k != "postId"},
        "headPostId": head.get("postId"),
        "replies": [_summarize_post(p) for p in thread.get("replies", []) or []],
    }
    return out


def get_threads(service, file_id):
    """(threads, anchors) straight from spreadsheets.get."""
    sheet = get_with_comments(service, file_id, f"{ANCHOR_FIELDS},comments")
    return sheet.get("comments", []) or [], anchor_map(sheet)


def list_comments(service, file_id, open_only=False, raw=False):
    threads, anchors = get_threads(service, file_id)
    if open_only:
        threads = [t for t in threads if t.get("status") != "RESOLVED"]
    if raw:
        return {"comments": threads, "anchors": anchors}
    return {
        "spreadsheetId": file_id,
        "count": len(threads),
        "comments": [summarize_thread(t, anchors) for t in threads],
    }


def _tally(locations):
    tally = {"cell": 0, "deleted_row_or_column": 0, "no_anchor_or_lost": 0}
    for location in locations:
        if not location:
            tally["no_anchor_or_lost"] += 1
        elif location.get("gone"):
            tally["deleted_row_or_column"] += 1
        else:
            tally["cell"] += 1
    return tally


def where(service, file_id):
    """Every comment thread of a spreadsheet mapped to its cell ('Tab'!A1)."""
    threads, anchors = get_threads(service, file_id)
    rows = []
    for t in threads:
        location = anchors.get(t.get("anchorId"))
        head = t.get("headPost") or {}
        rows.append({
            "commentId": t.get("commentId"),
            "status": t.get("status"),
            "where": describe_location(location),
            "location": location,
            "author": (head.get("author") or {}).get("displayName"),
            "content": _post_text(head)[:200],
        })
    return {
        "spreadsheetId": file_id,
        "threads": len(rows),
        **_tally(r["location"] for r in rows),
        "comments": rows,
    }


def where_drive_comments(drive_service, sheets_service, file_id, open_only=False):
    """Drive comments on a Sheet, each placed via comment.anchor == anchorId."""
    anchors = fetch_anchors(sheets_service, file_id)
    comments, token = [], None
    while True:
        page = drive_service.comments().list(
            fileId=file_id,
            pageSize=100,
            pageToken=token,
            includeDeleted=False,
            fields="nextPageToken,comments(id,content,anchor,resolved,createdTime,author(displayName),"
                   "quotedFileContent(value),replies(id))",
        ).execute()
        comments.extend(page.get("comments", []) or [])
        token = page.get("nextPageToken")
        if not token:
            break
    rows = []
    for c in comments:
        if open_only and c.get("resolved"):
            continue
        location = anchors.get(c.get("anchor")) if c.get("anchor") else None
        rows.append({
            "commentId": c.get("id"),
            "resolved": bool(c.get("resolved")),
            "where": describe_location(location),
            "location": location,
            "author": (c.get("author") or {}).get("displayName"),
            "created": c.get("createdTime"),
            "content": (c.get("content") or "")[:200],
            "replies": len(c.get("replies", []) or []),
        })
    return {"fileId": file_id, "threads": len(rows), **_tally(r["location"] for r in rows), "comments": rows}


# ---------------------------------------------------------------------------
# Request builders (pure)
# ---------------------------------------------------------------------------

def insert_comment_request(sheet_id, row_index, column_index, content, assignee=None):
    request = {
        "insertComment": {
            "coordinate": {"sheetId": sheet_id, "rowIndex": row_index, "columnIndex": column_index},
            "content": content,
        }
    }
    if assignee:
        request["insertComment"]["assigneeEmailAddress"] = assignee
    return request


def add_reply_request(comment_id, content=None, action=None, assignee=None):
    post = {}
    if content:
        post["content"] = content
    if action:
        if action not in ("RESOLVE", "REOPEN", "NO_COMMENT_ACTION_CHANGE"):
            raise ValueError(f"Unknown comment action {action!r}: use RESOLVE or REOPEN")
        post["commentAction"] = action
    if assignee:
        post["assigneeEmail"] = assignee
    if not post.get("content") and post.get("commentAction") not in ("RESOLVE", "REOPEN"):
        raise ValueError("A reply needs content unless it resolves or reopens the thread")
    return {"addCommentReply": {"commentId": comment_id, "post": post}}


def update_post_request(comment_id, post_id, content):
    return {"updateCommentPost": {"commentId": comment_id, "postId": post_id, "content": content}}


def delete_comment_request(comment_id):
    return {"deleteComment": {"commentId": comment_id}}


def delete_reply_request(comment_id, post_id):
    return {"deleteCommentReply": {"commentId": comment_id, "postId": post_id}}


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------

def resolve_cell(service, file_id, cell):
    """'Tab'!B5 (or B5 on the first tab) -> (sheetId, rowIndex, columnIndex, a1)."""
    meta = service.spreadsheets().get(
        spreadsheetId=file_id, fields="sheets(properties(sheetId,title))"
    ).execute()
    sheets = meta.get("sheets", [])
    grid = _parse_a1_range(cell, sheets)
    row, col = grid.get("startRowIndex"), grid.get("startColumnIndex")
    if row is None or col is None:
        raise ValueError(f"{cell!r} is not a cell: give a column and a row, e.g. 'Tab'!B5")
    if grid.get("endRowIndex", row + 1) - row != 1 or grid.get("endColumnIndex", col + 1) - col != 1:
        raise ValueError(f"{cell!r} spans several cells: a Sheets comment is pinned to one cell")
    title = next(
        s["properties"]["title"] for s in sheets if s["properties"]["sheetId"] == grid["sheetId"]
    )
    a1 = f"{_quote_sheet_title_for_a1(title)}!{_index_to_column(col)}{row + 1}"
    return grid["sheetId"], row, col, a1


def batch_update(service, file_id, requests):
    response = service.spreadsheets().batchUpdate(
        spreadsheetId=file_id, body={"requests": requests}
    ).execute()
    state = response.get("commentUpdateState")
    if state == "ALL_FAILED_UNKNOWN_REASON":
        raise RuntimeError("Google rejected the comment update (commentUpdateState=ALL_FAILED_UNKNOWN_REASON)")
    return response


def insert_comment(service, file_id, cell, content, assignee=None, dry_run=False):
    sheet_id, row, col, a1 = resolve_cell(service, file_id, cell)
    request = insert_comment_request(sheet_id, row, col, content, assignee)
    if dry_run:
        return {"dry_run": True, "spreadsheetId": file_id, "cell": a1, "requests": [request]}
    response = batch_update(service, file_id, [request])
    thread = (response.get("replies") or [{}])[0].get("insertComment", {}).get("commentThread", {})
    return {
        "commentId": thread.get("commentId"),
        "anchorId": thread.get("anchorId"),
        "cell": a1,
        "quote": thread.get("plainTextQuote"),
        "status": thread.get("status"),
        "headPostId": (thread.get("headPost") or {}).get("postId"),
        "commentUpdateState": response.get("commentUpdateState"),
    }


def reply(service, file_id, comment_id, content=None, action=None, assignee=None, dry_run=False):
    request = add_reply_request(comment_id, content, action, assignee)
    if dry_run:
        return {"dry_run": True, "spreadsheetId": file_id, "requests": [request]}
    response = batch_update(service, file_id, [request])
    post = (response.get("replies") or [{}])[0].get("addCommentReply", {}).get("post", {})
    return {
        "commentId": comment_id,
        **_summarize_post(post),
        "commentUpdateState": response.get("commentUpdateState"),
    }


def _head_post_id(service, file_id, comment_id):
    threads, _ = get_threads(service, file_id)
    for t in threads:
        if t.get("commentId") == comment_id:
            return (t.get("headPost") or {}).get("postId")
    raise ValueError(f"No comment thread {comment_id} in spreadsheet {file_id}")


def edit_post(service, file_id, comment_id, content, post_id=None, dry_run=False):
    """Edit the comment's text (its head post) or, with post_id, one reply."""
    post_id = post_id or _head_post_id(service, file_id, comment_id)
    request = update_post_request(comment_id, post_id, content)
    if dry_run:
        return {"dry_run": True, "spreadsheetId": file_id, "requests": [request]}
    response = batch_update(service, file_id, [request])
    return {"commentId": comment_id, "postId": post_id, "updated": True,
            "commentUpdateState": response.get("commentUpdateState")}


def delete_comment(service, file_id, comment_id, dry_run=False):
    request = delete_comment_request(comment_id)
    if dry_run:
        return {"dry_run": True, "spreadsheetId": file_id, "requests": [request]}
    response = batch_update(service, file_id, [request])
    return {"commentId": comment_id, "deleted": True, "commentUpdateState": response.get("commentUpdateState")}


def delete_reply(service, file_id, comment_id, post_id, dry_run=False):
    request = delete_reply_request(comment_id, post_id)
    if dry_run:
        return {"dry_run": True, "spreadsheetId": file_id, "requests": [request]}
    response = batch_update(service, file_id, [request])
    return {"commentId": comment_id, "postId": post_id, "deleted": True,
            "commentUpdateState": response.get("commentUpdateState")}
