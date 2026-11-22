"""CLI for Calendar free/busy, calendar list, ACLs, recurring instances and push channels.

    gw calendar freebusy --time-min T --time-max T [--calendars ID ...]
    gw calendar calendar-list list|get|add|update|remove
    gw calendar acl list|get|insert|delete
    gw calendar instances <recurring-event-id>
    gw calendar watch --address URL | gw calendar channel-stop --id ID --resource-id RID
"""

from gw.auth import get_service
from gw.cli._common import load_json, run, sub_action
from gw.services import calendar_more as svc

CAL = "https://www.googleapis.com/auth/calendar"
READ = [CAL, "https://www.googleapis.com/auth/calendar.readonly", "https://www.googleapis.com/auth/calendar.events",
        "https://www.googleapis.com/auth/calendar.events.readonly"]
FREEBUSY = [CAL, "https://www.googleapis.com/auth/calendar.readonly", "https://www.googleapis.com/auth/calendar.freebusy",
            "https://www.googleapis.com/auth/calendar.events.freebusy"]
LIST_READ = [CAL, "https://www.googleapis.com/auth/calendar.readonly",
             "https://www.googleapis.com/auth/calendar.calendarlist", "https://www.googleapis.com/auth/calendar.calendarlist.readonly"]
LIST_WRITE = [CAL, "https://www.googleapis.com/auth/calendar.calendarlist"]
ACL_READ = [CAL, "https://www.googleapis.com/auth/calendar.acls", "https://www.googleapis.com/auth/calendar.acls.readonly"]
ACL_WRITE = [CAL, "https://www.googleapis.com/auth/calendar.acls"]


def _cmd(scopes, fn):
    @run(scopes)
    def handler(args):
        return fn(get_service("calendar", scopes=scopes), args)
    return handler


def _bool(value):
    return value.lower() in ("true", "1", "yes")


def register(subparsers):
    cal_sub = sub_action(subparsers.choices["calendar"])

    p = cal_sub.add_parser("freebusy", help="Busy blocks for calendars, people or groups (freebusy.query)")
    p.add_argument("--time-min", required=True, help="Start (RFC 3339 or YYYY-MM-DD)")
    p.add_argument("--time-max", required=True, help="End (RFC 3339 or YYYY-MM-DD)")
    p.add_argument("--calendars", nargs="+", metavar="ID", help="Calendar IDs or emails (default: primary)")
    p.add_argument("--timezone", help="Time zone for the response, e.g. Asia/Singapore")
    p.add_argument("--raw", action="store_true")
    p.set_defaults(func=_cmd(FREEBUSY, lambda s, a: svc.freebusy(
        s, a.time_min, a.time_max, a.calendars, a.timezone, raw=a.raw)))

    # calendar-list
    g = cal_sub.add_parser("calendar-list", help="Your calendar list: subscribe, unsubscribe, rename, colour, hide")
    sub = g.add_subparsers(dest="calendar_list_command", required=True)
    p = sub.add_parser("list", help="Calendars on your list with access role and display settings")
    p.add_argument("--show-hidden", action="store_true")
    p.add_argument("--min-access-role", choices=["freeBusyReader", "reader", "writer", "owner"])
    p.add_argument("--raw", action="store_true")
    p.set_defaults(func=_cmd(LIST_READ, lambda s, a: svc.calendar_list(s, a.show_hidden, a.min_access_role, a.raw)))
    p = sub.add_parser("get", help="One calendar list entry")
    p.add_argument("calendar_id")
    p.set_defaults(func=_cmd(LIST_READ, lambda s, a: svc.calendar_list_get(s, a.calendar_id)))

    def entry_args(p):
        p.add_argument("--summary-override", help="Your own name for the calendar")
        p.add_argument("--color-id", help="Colour ID from colors.get")
        p.add_argument("--hidden", type=_bool, default=None)
        p.add_argument("--selected", type=_bool, default=None, help="Shown in the UI")
        p.add_argument("--default-reminders", help='JSON list, e.g. \'[{"method":"popup","minutes":10}]\'')

    def entry_fields(a):
        return {"summary_override": a.summary_override, "color_id": a.color_id, "hidden": a.hidden,
                "selected": a.selected, "default_reminders": load_json(a.default_reminders, "--default-reminders")}

    p = sub.add_parser("add", help="Subscribe to a calendar shared with you (or a public one)")
    p.add_argument("calendar_id")
    entry_args(p)
    p.set_defaults(func=_cmd(LIST_WRITE, lambda s, a: svc.calendar_list_add(s, a.calendar_id, **entry_fields(a))))
    p = sub.add_parser("update", help="Change your display settings for a calendar")
    p.add_argument("calendar_id")
    entry_args(p)
    p.set_defaults(func=_cmd(LIST_WRITE, lambda s, a: svc.calendar_list_update(s, a.calendar_id, **entry_fields(a))))
    p = sub.add_parser("remove", help="Unsubscribe (the calendar itself is not deleted)")
    p.add_argument("calendar_id")
    p.set_defaults(func=_cmd(LIST_WRITE, lambda s, a: svc.calendar_list_remove(s, a.calendar_id)))

    # acl
    g = cal_sub.add_parser("acl", help="Who can see or edit a calendar")
    sub = g.add_subparsers(dest="calendar_acl_command", required=True)
    p = sub.add_parser("list", help="Sharing rules of a calendar")
    p.add_argument("--calendar-id", default="primary")
    p.set_defaults(func=_cmd(ACL_READ, lambda s, a: svc.acl_list(s, a.calendar_id)))
    p = sub.add_parser("get", help="One sharing rule")
    p.add_argument("rule_id", help="e.g. user:someone@example.com")
    p.add_argument("--calendar-id", default="primary")
    p.set_defaults(func=_cmd(ACL_READ, lambda s, a: svc.acl_get(s, a.rule_id, a.calendar_id)))
    p = sub.add_parser("insert", help="Share a calendar")
    p.add_argument("--role", required=True, choices=svc.ROLES)
    p.add_argument("--scope-type", required=True, choices=svc.SCOPE_TYPES)
    p.add_argument("--scope-value", help="Email (user/group) or domain")
    p.add_argument("--calendar-id", default="primary")
    p.add_argument("--no-notify", action="store_true", help="Do not email the grantee")
    p.set_defaults(func=_cmd(ACL_WRITE, lambda s, a: svc.acl_insert(
        s, a.role, a.scope_type, a.scope_value, a.calendar_id, False if a.no_notify else None)))
    p = sub.add_parser("delete", help="Remove a sharing rule")
    p.add_argument("rule_id")
    p.add_argument("--calendar-id", default="primary")
    p.set_defaults(func=_cmd(ACL_WRITE, lambda s, a: svc.acl_delete(s, a.rule_id, a.calendar_id)))

    p = cal_sub.add_parser("instances", help="Occurrences of a recurring event (events.instances)")
    p.add_argument("event_id", help="The recurring event's ID")
    p.add_argument("--calendar-id", default="primary")
    p.add_argument("--time-min")
    p.add_argument("--time-max")
    p.add_argument("--max-results", type=int, default=50)
    p.add_argument("--show-deleted", action="store_true", help="Include cancelled occurrences")
    p.add_argument("--timezone")
    p.set_defaults(func=_cmd(READ, lambda s, a: svc.instances(
        s, a.event_id, a.calendar_id, a.time_min, a.time_max, a.max_results, a.show_deleted, a.timezone)))

    p = cal_sub.add_parser("watch", help="Push event changes of a calendar to a web hook (events.watch)")
    p.add_argument("--address", required=True, help="HTTPS web hook URL")
    p.add_argument("--calendar-id", default="primary")
    p.add_argument("--id", help="Channel ID (default: a new UUID)")
    p.add_argument("--token", help="Opaque string echoed in X-Goog-Channel-Token")
    p.add_argument("--ttl", type=int, help="Requested lifetime in seconds")
    p.set_defaults(func=_cmd(READ, lambda s, a: svc.watch_events(s, a.address, a.calendar_id, a.id, a.token, a.ttl)))

    p = cal_sub.add_parser("channel-stop", help="Stop a Calendar push channel (channels.stop)")
    p.add_argument("--id", required=True)
    p.add_argument("--resource-id", required=True)
    p.set_defaults(func=_cmd(READ, lambda s, a: svc.stop_channel(s, a.id, a.resource_id)))
