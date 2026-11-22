"""CLI for Gmail history, push watch, import/insert and settings.

    gw gmail history [--start-history-id ID] [--types messageAdded ...]
    gw gmail watch --topic projects/P/topics/T | gw gmail stop-watch
    gw gmail import|insert --eml FILE [--label-ids INBOX UNREAD]
    gw gmail settings send-as|vacation|forwarding|auto-forwarding|imap|pop|delegates ...
"""

from pathlib import Path

from gw.auth import get_service
from gw.cli._common import run, sub_action
from gw.services import gmail_mailbox as svc

FULL = "https://mail.google.com/"
READ = [FULL, "https://www.googleapis.com/auth/gmail.modify", "https://www.googleapis.com/auth/gmail.readonly",
        "https://www.googleapis.com/auth/gmail.metadata"]
INSERT = [FULL, "https://www.googleapis.com/auth/gmail.insert", "https://www.googleapis.com/auth/gmail.modify"]
SETTINGS_READ = READ + ["https://www.googleapis.com/auth/gmail.settings.basic"]
BASIC = ["https://www.googleapis.com/auth/gmail.settings.basic"]
SHARING = ["https://www.googleapis.com/auth/gmail.settings.sharing"]
BASIC_OR_SHARING = BASIC + SHARING


def _gmail(scopes):
    return get_service("gmail", scopes=scopes)


def _cmd(scopes, fn):
    """Handler that calls fn(service, args) with a Gmail client checked for `scopes`."""
    @run(scopes)
    def handler(args):
        return fn(_gmail(scopes), args)
    return handler


# -- history / watch / import --------------------------------------------------

def _history(service, args):
    if not args.start_history_id:
        current = svc.current_history_id(service)
        current["hint"] = "Save historyId and pass it as --start-history-id later to list what changed since now."
        return current
    return svc.list_history(service, args.start_history_id, history_types=args.types, label_id=args.label_id,
                            max_results=args.max_results, raw=args.raw)


def _add_message(mode):
    def fn(service, args):
        raw = Path(args.eml).expanduser().read_bytes()
        return svc.add_message(
            service, raw, mode=mode, label_ids=args.label_ids, internal_date_source=args.internal_date_source,
            never_mark_spam=getattr(args, "never_mark_spam", False),
            process_for_calendar=getattr(args, "process_for_calendar", False),
            deleted=args.deleted, thread_id=args.thread_id,
        )
    return fn


def _toggle(p, dest, on, off, help_on, help_off):
    group = p.add_mutually_exclusive_group()
    group.add_argument(on, dest=dest, action="store_true", default=None, help=help_on)
    group.add_argument(off, dest=dest, action="store_false", help=help_off)


def _group(parent_sub, name, help_text, dest):
    return parent_sub.add_parser(name, help=help_text).add_subparsers(dest=dest, required=True)


def register(subparsers):
    gmail_sub = sub_action(subparsers.choices["gmail"])

    p = gmail_sub.add_parser("history", help="Mailbox changes since a historyId (users.history.list)")
    p.add_argument("--start-history-id", help="historyId to start after (omit to print the current one)")
    p.add_argument("--types", nargs="+", choices=svc.HISTORY_TYPES, help="Only these history types")
    p.add_argument("--label-id", help="Only changes to messages with this label")
    p.add_argument("--max-results", type=int, default=500)
    p.add_argument("--raw", action="store_true", help="Return History records unchanged")
    p.set_defaults(func=_cmd(READ, _history))

    p = gmail_sub.add_parser("watch", help="Push mailbox changes to a Cloud Pub/Sub topic (users.watch)")
    p.add_argument("--topic", required=True, help="projects/PROJECT/topics/TOPIC (gmail-api-push@system.gserviceaccount.com must be able to publish)")
    p.add_argument("--label-ids", nargs="+", help="Only notify for these labels")
    p.add_argument("--label-filter", choices=["include", "exclude"], help="Whether --label-ids are included or excluded")
    p.set_defaults(func=_cmd(READ, lambda s, a: svc.watch(s, a.topic, a.label_ids, a.label_filter)))

    p = gmail_sub.add_parser("stop-watch", help="Stop Pub/Sub push notifications (users.stop)")
    p.set_defaults(func=_cmd(READ, lambda s, a: svc.stop_watch(s)))

    for mode, help_text in (
        ("import", "Import an .eml into the mailbox as if received (spam/filters apply); sends nothing"),
        ("insert", "Insert an .eml straight into the mailbox (like IMAP APPEND); sends nothing"),
    ):
        p = gmail_sub.add_parser(mode, help=help_text)
        p.add_argument("--eml", required=True, help="RFC 822 message file")
        p.add_argument("--label-ids", nargs="+", help="Labels to apply, e.g. INBOX UNREAD (default: none, so All Mail only)")
        p.add_argument("--thread-id", help="Thread to add the message to")
        p.add_argument("--internal-date-source", choices=["receivedTime", "dateHeader"])
        p.add_argument("--deleted", action="store_true", help="Mark as permanently deleted (Vault-visible only)")
        if mode == "import":
            p.add_argument("--never-mark-spam", action="store_true")
            p.add_argument("--process-for-calendar", action="store_true", help="Add invitations to Calendar")
        p.set_defaults(func=_cmd(INSERT, _add_message(mode)))

    settings = gmail_sub.add_parser("settings", help="Gmail settings: send-as, vacation, forwarding, IMAP/POP, delegates")
    ssub = settings.add_subparsers(dest="gmail_settings_area", required=True)

    # send-as
    g = _group(ssub, "send-as", "Send-as aliases and signatures", "gmail_send_as_command")
    g.add_parser("list", help="List send-as aliases").set_defaults(func=_cmd(SETTINGS_READ, lambda s, a: svc.list_send_as(s)))
    p = g.add_parser("get", help="Get one alias")
    p.add_argument("email")
    p.set_defaults(func=_cmd(SETTINGS_READ, lambda s, a: svc.get_send_as(s, a.email)))

    def send_as_fields(p):
        p.add_argument("--display-name")
        p.add_argument("--reply-to")
        p.add_argument("--signature", help="HTML signature")
        p.add_argument("--treat-as-alias", type=lambda v: v.lower() in ("true", "1", "yes"), default=None)
        p.add_argument("--default", dest="is_default", action="store_true", default=None, help="Make it the default From")

    def fields(a):
        return {"display_name": a.display_name, "reply_to": a.reply_to, "signature": a.signature,
                "treat_as_alias": a.treat_as_alias, "is_default": a.is_default}

    p = g.add_parser("create", help="Add a send-as alias (Google emails it a verification link)")
    p.add_argument("email")
    send_as_fields(p)
    p.set_defaults(func=_cmd(SHARING, lambda s, a: svc.create_send_as(s, a.email, **fields(a))))
    p = g.add_parser("update", help="Change an alias's name, reply-to, signature or default flag")
    p.add_argument("email")
    send_as_fields(p)
    p.set_defaults(func=_cmd(BASIC_OR_SHARING, lambda s, a: svc.update_send_as(s, a.email, **fields(a))))
    p = g.add_parser("delete", help="Remove a send-as alias")
    p.add_argument("email")
    p.set_defaults(func=_cmd(SHARING, lambda s, a: svc.delete_send_as(s, a.email)))
    p = g.add_parser("verify", help="Re-send the verification email for a pending alias")
    p.add_argument("email")
    p.set_defaults(func=_cmd(SHARING, lambda s, a: svc.verify_send_as(s, a.email)))

    # vacation
    g = _group(ssub, "vacation", "Vacation auto-reply", "gmail_vacation_command")
    g.add_parser("get", help="Show the vacation responder").set_defaults(
        func=_cmd(SETTINGS_READ, lambda s, a: svc.get_vacation(s)))
    p = g.add_parser("set", help="Change the vacation responder (other fields keep their values)")
    _toggle(p, "enable", "--enable", "--disable", "Turn auto-reply on", "Turn auto-reply off")
    p.add_argument("--subject")
    p.add_argument("--body", help="Reply text (plain unless --html)")
    p.add_argument("--html", action="store_true", help="--body is HTML")
    p.add_argument("--start", help="Start (YYYY-MM-DD, ISO time or epoch ms)")
    p.add_argument("--end", help="End (YYYY-MM-DD, ISO time or epoch ms)")
    p.add_argument("--contacts-only", type=lambda v: v.lower() in ("true", "1", "yes"), default=None)
    p.add_argument("--domain-only", type=lambda v: v.lower() in ("true", "1", "yes"), default=None,
                   help="Workspace only: reply only inside the domain")
    p.set_defaults(func=_cmd(BASIC, lambda s, a: svc.set_vacation(
        s, enable=a.enable, subject=a.subject, body=a.body, html=a.html, start=a.start, end=a.end,
        contacts_only=a.contacts_only, domain_only=a.domain_only)))

    # forwarding addresses
    g = _group(ssub, "forwarding", "Forwarding addresses (verified destinations)", "gmail_forwarding_command")
    g.add_parser("list", help="List forwarding addresses").set_defaults(
        func=_cmd(SETTINGS_READ, lambda s, a: svc.list_forwarding(s)))
    p = g.add_parser("get", help="Get one forwarding address")
    p.add_argument("email")
    p.set_defaults(func=_cmd(SETTINGS_READ, lambda s, a: svc.get_forwarding(s, a.email)))
    p = g.add_parser("create", help="Add a forwarding address (Google emails it a verification link)")
    p.add_argument("email")
    p.set_defaults(func=_cmd(SHARING, lambda s, a: svc.create_forwarding(s, a.email)))
    p = g.add_parser("delete", help="Remove a forwarding address")
    p.add_argument("email")
    p.set_defaults(func=_cmd(SHARING, lambda s, a: svc.delete_forwarding(s, a.email)))

    # auto-forwarding
    g = _group(ssub, "auto-forwarding", "Forward all incoming mail", "gmail_auto_forwarding_command")
    g.add_parser("get", help="Show auto-forwarding").set_defaults(
        func=_cmd(SETTINGS_READ, lambda s, a: svc.get_auto_forwarding(s)))
    p = g.add_parser("set", help="Change auto-forwarding (address must be a verified forwarding address)")
    _toggle(p, "enable", "--enable", "--disable", "Forward all mail", "Stop forwarding")
    p.add_argument("--email")
    p.add_argument("--disposition", choices=["leaveInInbox", "archive", "trash", "markRead"])
    p.set_defaults(func=_cmd(SHARING, lambda s, a: svc.set_auto_forwarding(s, a.enable, a.email, a.disposition)))

    # IMAP
    g = _group(ssub, "imap", "IMAP access", "gmail_imap_command")
    g.add_parser("get", help="Show IMAP settings").set_defaults(func=_cmd(SETTINGS_READ, lambda s, a: svc.get_imap(s)))
    p = g.add_parser("set", help="Change IMAP settings")
    _toggle(p, "enable", "--enable", "--disable", "Enable IMAP", "Disable IMAP")
    p.add_argument("--auto-expunge", type=lambda v: v.lower() in ("true", "1", "yes"), default=None)
    p.add_argument("--expunge-behavior", choices=["archive", "trash", "deleteForever"])
    p.add_argument("--max-folder-size", type=int, choices=[0, 1000, 2000, 5000, 10000])
    p.set_defaults(func=_cmd(BASIC, lambda s, a: svc.set_imap(
        s, a.enable, a.auto_expunge, a.expunge_behavior, a.max_folder_size)))

    # POP
    g = _group(ssub, "pop", "POP access", "gmail_pop_command")
    g.add_parser("get", help="Show POP settings").set_defaults(func=_cmd(SETTINGS_READ, lambda s, a: svc.get_pop(s)))
    p = g.add_parser("set", help="Change POP settings")
    p.add_argument("--access-window", choices=["disabled", "fromNowOn", "allMail"])
    p.add_argument("--disposition", choices=["leaveInInbox", "archive", "trash", "markRead"])
    p.set_defaults(func=_cmd(BASIC, lambda s, a: svc.set_pop(s, a.access_window, a.disposition)))

    # delegates
    g = _group(ssub, "delegates", "Mailbox delegates (Google Workspace accounts only)", "gmail_delegates_command")
    g.add_parser("list", help="List delegates").set_defaults(
        func=_cmd(SETTINGS_READ, lambda s, a: svc.list_delegates(s)))
    p = g.add_parser("get", help="Get one delegate")
    p.add_argument("email")
    p.set_defaults(func=_cmd(SETTINGS_READ, lambda s, a: svc.get_delegate(s, a.email)))
    p = g.add_parser("create", help="Add a delegate (Workspace only; same organisation)")
    p.add_argument("email")
    p.set_defaults(func=_cmd(SHARING, lambda s, a: svc.create_delegate(s, a.email)))
    p = g.add_parser("delete", help="Remove a delegate")
    p.add_argument("email")
    p.set_defaults(func=_cmd(SHARING, lambda s, a: svc.delete_delegate(s, a.email)))
