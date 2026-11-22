"""CLI for Drive Activity and Drive change feeds / push channels.

    gw drive activity <file-or-folder> [--folder] [--since D] [--until D] [--action EDIT ...]
    gw drive changes start-token | list --page-token T | watch --page-token T --address URL
    gw drive watch <file> --address URL
    gw drive channel-stop --id ID --resource-id RID
"""

from gw.auth import get_service
from gw.cli._common import run, sub_action
from gw.services import drive_activity as svc

ACTIVITY_SCOPES = [
    "https://www.googleapis.com/auth/drive.activity.readonly",
    "https://www.googleapis.com/auth/drive.activity",
]
DRIVE_READ = [
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/drive.file",
    "https://www.googleapis.com/auth/drive.metadata.readonly",
]


@run(ACTIVITY_SCOPES)
def cmd_activity(args):
    service = get_service("driveactivity", scopes=ACTIVITY_SCOPES)
    people = None
    if args.resolve_names:
        try:
            people = get_service("people")
        except Exception:  # noqa: BLE001 - names are a nicety
            people = None
    target = svc.file_id(args.item)
    filter_ = svc.build_filter(args.since, args.until, args.action, args.exclude, args.filter)
    return svc.query_activity(
        service, item_id=None if args.folder else target, folder_id=target if args.folder else None,
        filter_=filter_, max_results=args.max_results, consolidate=args.consolidate, raw=args.raw,
        people_service=people,
    )


@run(DRIVE_READ)
def cmd_start_token(args):
    return svc.start_page_token(get_service("drive", scopes=DRIVE_READ), drive_id=args.drive_id)


@run(DRIVE_READ)
def cmd_changes_list(args):
    return svc.list_changes(
        get_service("drive", scopes=DRIVE_READ), args.page_token, max_results=args.max_results,
        include_removed=not args.no_removed, drive_id=args.drive_id, all_drives=args.all_drives,
        restrict_to_my_drive=args.my_drive, raw=args.raw,
    )


@run(DRIVE_READ)
def cmd_changes_watch(args):
    return svc.watch_changes(
        get_service("drive", scopes=DRIVE_READ), args.page_token, args.address, channel_id=args.id,
        token=args.token, ttl_seconds=args.ttl, drive_id=args.drive_id,
    )


@run(DRIVE_READ)
def cmd_watch(args):
    return svc.watch_file(
        get_service("drive", scopes=DRIVE_READ), svc.file_id(args.file_id), args.address, channel_id=args.id,
        token=args.token, ttl_seconds=args.ttl,
    )


@run(DRIVE_READ)
def cmd_channel_stop(args):
    return svc.stop_channel(get_service("drive", scopes=DRIVE_READ), args.id, args.resource_id)


def _channel_args(p):
    p.add_argument("--address", required=True, help="HTTPS web hook URL that receives the notifications")
    p.add_argument("--id", help="Channel ID (default: a new UUID)")
    p.add_argument("--token", help="Opaque string echoed in each notification's X-Goog-Channel-Token")
    p.add_argument("--ttl", type=int, help="Requested lifetime in seconds (Google caps it)")


def register(subparsers):
    drive_sub = sub_action(subparsers.choices["drive"])

    p = drive_sub.add_parser("activity", help="Who changed what in a file or folder, and when (Drive Activity API)")
    p.add_argument("item", help="File or folder ID (or URL)")
    p.add_argument("--folder", action="store_true", help="Treat ITEM as a folder: activity on it and everything under it")
    p.add_argument("--since", help="Only activity at/after this time (RFC 3339 or YYYY-MM-DD)")
    p.add_argument("--until", help="Only activity before this time")
    p.add_argument("--action", nargs="+", metavar="TYPE", type=str.upper, choices=svc.ACTION_TYPES,
                   help="Only these action types: " + " ".join(svc.ACTION_TYPES))
    p.add_argument("--exclude", nargs="+", metavar="TYPE", type=str.upper, choices=svc.ACTION_TYPES,
                   help="Leave out these action types")
    p.add_argument("--filter", help="Extra raw filter expression, ANDed with the others")
    p.add_argument("--max-results", type=int, default=100)
    p.add_argument("--consolidate", action="store_true", help="Group related actions (legacy consolidation)")
    p.add_argument("--resolve-names", action="store_true",
                   help="Look actor people/ID values up in the People API (best effort)")
    p.add_argument("--raw", action="store_true", help="Return DriveActivity objects unchanged")
    p.set_defaults(func=cmd_activity)

    changes = drive_sub.add_parser("changes", help="Account-wide change feed (changes.list) and its push channel")
    sub = changes.add_subparsers(dest="drive_changes_command", required=True)
    p = sub.add_parser("start-token", help="Token marking 'now' in the change feed")
    p.add_argument("--drive-id", help="Shared drive ID")
    p.set_defaults(func=cmd_start_token)
    p = sub.add_parser("list", help="Changes since a page token")
    p.add_argument("--page-token", required=True, help="From start-token, or a previous newStartPageToken/nextPageToken")
    p.add_argument("--max-results", type=int, default=100)
    p.add_argument("--no-removed", action="store_true", help="Leave out removals")
    p.add_argument("--drive-id", help="Only this shared drive")
    p.add_argument("--all-drives", action="store_true", help="Include shared-drive items")
    p.add_argument("--my-drive", action="store_true", help="Only My Drive")
    p.add_argument("--raw", action="store_true")
    p.set_defaults(func=cmd_changes_list)
    p = sub.add_parser("watch", help="Push a notification to a web hook on every change (changes.watch)")
    p.add_argument("--page-token", required=True)
    p.add_argument("--drive-id", help="Shared drive ID")
    _channel_args(p)
    p.set_defaults(func=cmd_changes_watch)

    p = drive_sub.add_parser("watch", help="Push a notification to a web hook when one file changes (files.watch)")
    p.add_argument("file_id")
    _channel_args(p)
    p.set_defaults(func=cmd_watch)

    p = drive_sub.add_parser("channel-stop", help="Stop a Drive push channel (channels.stop)")
    p.add_argument("--id", required=True, help="Channel ID")
    p.add_argument("--resource-id", required=True, help="resourceId returned by watch")
    p.set_defaults(func=cmd_channel_stop)
