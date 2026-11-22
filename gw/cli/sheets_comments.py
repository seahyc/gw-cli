"""CLI for Sheets comments (Sheets API comment threads and anchors).

Adds, without editing the groups' own modules:

    gw sheets comments list   <sheet> [--open] [--raw]
    gw sheets comments where  <sheet>
    gw sheets comments insert <sheet> --cell "'Tab'!B5" --content TEXT [--assignee EMAIL]
    gw sheets comments reply  <sheet> --comment-id ID [--content TEXT] [--action RESOLVE|REOPEN]
    gw sheets comments resolve|reopen <sheet> --comment-id ID [--content TEXT]
    gw sheets comments edit   <sheet> --comment-id ID [--post-id ID] --content TEXT
    gw sheets comments delete <sheet> --comment-id ID
    gw sheets comments delete-reply <sheet> --comment-id ID --post-id ID
    gw comments where <sheet>          (Drive comments placed on cells)

and makes ``gw comments create <sheet> --cell 'Tab'!B5`` use insertComment.
"""

from gw.auth import get_service
from gw.cli._common import run, sub_action
from gw.services import sheets_comments as svc

READ_SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/spreadsheets.readonly",
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/drive.file",
]
WRITE_SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/drive.file",
]


def _sheets(scopes):
    return get_service("sheets", scopes=scopes)


@run(READ_SCOPES)
def cmd_list(args):
    return svc.list_comments(_sheets(READ_SCOPES), args.file_id, open_only=args.open, raw=args.raw)


@run(READ_SCOPES)
def cmd_where(args):
    return svc.where(_sheets(READ_SCOPES), args.file_id)


@run(WRITE_SCOPES)
def cmd_insert(args):
    return svc.insert_comment(
        _sheets(WRITE_SCOPES), args.file_id, args.cell, args.content,
        assignee=args.assignee, dry_run=args.dry_run,
    )


@run(WRITE_SCOPES)
def cmd_reply(args):
    return svc.reply(
        _sheets(WRITE_SCOPES), args.file_id, args.comment_id, content=args.content,
        action=args.action, assignee=args.assignee, dry_run=args.dry_run,
    )


def _status_change(action):
    @run(WRITE_SCOPES)
    def handler(args):
        return svc.reply(
            _sheets(WRITE_SCOPES), args.file_id, args.comment_id, content=args.content,
            action=action, dry_run=args.dry_run,
        )
    return handler


@run(WRITE_SCOPES)
def cmd_edit(args):
    return svc.edit_post(
        _sheets(WRITE_SCOPES), args.file_id, args.comment_id, args.content,
        post_id=args.post_id, dry_run=args.dry_run,
    )


@run(WRITE_SCOPES)
def cmd_delete(args):
    return svc.delete_comment(_sheets(WRITE_SCOPES), args.file_id, args.comment_id, dry_run=args.dry_run)


@run(WRITE_SCOPES)
def cmd_delete_reply(args):
    return svc.delete_reply(
        _sheets(WRITE_SCOPES), args.file_id, args.comment_id, args.post_id, dry_run=args.dry_run,
    )


@run(READ_SCOPES)
def cmd_drive_where(args):
    drive = get_service("drive")
    return svc.where_drive_comments(drive, _sheets(READ_SCOPES), args.file_id, open_only=args.open)


@run(WRITE_SCOPES)
def cmd_create_on_cell(args):
    """`gw comments create FILE --cell A1`: a Sheets comment pinned to that cell."""
    drive = get_service("drive")
    meta = drive.files().get(fileId=args.file_id, fields="mimeType", supportsAllDrives=True).execute()
    if meta.get("mimeType") != svc.SHEETS_MIME:
        raise ValueError("--cell only applies to Google Sheets; for Docs use --quoted-text with --service docs")
    if args.quoted_text:
        raise ValueError("--quoted-text does not apply with --cell: Sheets quotes the cell's value itself")
    return svc.insert_comment(_sheets(WRITE_SCOPES), args.file_id, args.cell, args.content, dry_run=args.dry_run)


def _add(sub, name, help_text, func, comment_id=True, dry_run=True):
    p = sub.add_parser(name, help=help_text)
    p.add_argument("file_id", help="Spreadsheet ID")
    if comment_id:
        p.add_argument("--comment-id", required=True, help="Comment thread ID")
    if dry_run:
        p.add_argument("--dry-run", action="store_true", help="Print the batchUpdate request without sending it")
    p.set_defaults(func=func)
    return p


def register(subparsers):
    sheets_sub = sub_action(subparsers.choices["sheets"])
    group = sheets_sub.add_parser(
        "comments", help="Sheets comment threads: list, place on cells, insert, reply, resolve, edit, delete",
    )
    sub = group.add_subparsers(dest="sheets_comments_command", required=True)

    p = _add(sub, "list", "List comment threads with replies and their cells", cmd_list, comment_id=False, dry_run=False)
    p.add_argument("--open", action="store_true", help="Only unresolved threads")
    p.add_argument("--raw", action="store_true", help="Return the API's CommentThread objects and anchors unchanged")

    _add(sub, "where", "Map each comment thread to 'Tab'!A1 (reports deleted rows/columns)", cmd_where,
         comment_id=False, dry_run=False)

    p = _add(sub, "insert", "Start a comment pinned to one cell", cmd_insert, comment_id=False)
    p.add_argument("--cell", required=True, help="Cell in A1 notation, e.g. \"'My Tab'!B5\" (default tab: first)")
    p.add_argument("--content", required=True)
    p.add_argument("--assignee", help="Assign the comment to this email")

    p = _add(sub, "reply", "Reply to a thread (optionally resolving or reopening it)", cmd_reply)
    p.add_argument("--content")
    p.add_argument("--action", choices=["RESOLVE", "REOPEN"], help="Resolve or reopen as part of the reply")
    p.add_argument("--assignee", help="Assign the thread to this email")

    for name, action in (("resolve", "RESOLVE"), ("reopen", "REOPEN")):
        p = _add(sub, name, f"{name.capitalize()} a thread (optional message)", _status_change(action))
        p.add_argument("--content", help="Optional message posted with the status change")

    p = _add(sub, "edit", "Edit a comment's text, or one reply with --post-id", cmd_edit)
    p.add_argument("--post-id", help="Reply post ID (default: the comment's head post)")
    p.add_argument("--content", required=True)

    _add(sub, "delete", "Delete a whole comment thread", cmd_delete)

    p = _add(sub, "delete-reply", "Delete one reply", cmd_delete_reply)
    p.add_argument("--post-id", required=True, help="Reply post ID")

    comments_parser = subparsers.choices.get("comments")
    if comments_parser is not None:
        comments_sub = sub_action(comments_parser)
        p = comments_sub.add_parser(
            "where", help="Google Sheets: place each Drive comment on its cell ('Tab'!A1) via its anchor",
        )
        p.add_argument("file_id", help="Spreadsheet ID")
        p.add_argument("--open", action="store_true", help="Only unresolved comments")
        p.set_defaults(func=cmd_drive_where)

        p_create = comments_sub.choices["create"]
        p_create.add_argument(
            "--cell",
            help="Google Sheets only: pin the comment to this cell (A1, e.g. \"'Tab'!B5\") via the Sheets API",
        )
