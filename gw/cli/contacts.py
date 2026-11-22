"""CLI for Google Contacts (People API).

    gw contacts list|search|get|create|update|delete
    gw contacts other-list|other-search|copy-other
"""

from gw.auth import get_service
from gw.cli._common import load_json, run
from gw.services import people as svc

CONTACTS = "https://www.googleapis.com/auth/contacts"
READ = [CONTACTS, "https://www.googleapis.com/auth/contacts.readonly"]
WRITE = [CONTACTS]
OTHER = ["https://www.googleapis.com/auth/contacts.other.readonly"]
COPY_OTHER = [CONTACTS]  # discovery lists contacts or contacts.other.readonly; writing needs contacts
# people.get also works on people/me with the profile scopes gw already has.
GET = READ + OTHER + ["https://www.googleapis.com/auth/directory.readonly",
                      "https://www.googleapis.com/auth/userinfo.profile"]


def _cmd(scopes, fn):
    @run(scopes)
    def handler(args):
        return fn(get_service("people", scopes=scopes), args)
    return handler


def _person(args):
    if getattr(args, "person", None):
        person = load_json(args.person, "--person")
        return person, [k for k in person if k not in ("etag", "resourceName", "metadata")]
    return svc.person_body(args.given_name, args.family_name, args.email, args.phone, args.organization,
                           args.title, args.notes)


def _person_args(p):
    p.add_argument("--given-name")
    p.add_argument("--family-name")
    p.add_argument("--email", nargs="+", help="One or more email addresses (replaces existing on update)")
    p.add_argument("--phone", nargs="+", help="One or more phone numbers (replaces existing on update)")
    p.add_argument("--organization")
    p.add_argument("--title", help="Job title")
    p.add_argument("--notes")
    p.add_argument("--person", help="Full Person JSON instead of the flags above")


def _update(service, args):
    person, fields = _person(args)
    return svc.update_contact(service, args.resource_name, person, fields)


def _create(service, args):
    person, _ = _person(args)
    return svc.create_contact(service, person)


def register(subparsers):
    parser = subparsers.add_parser("contacts", help="Google Contacts (People API)")
    sub = parser.add_subparsers(dest="contacts_command", required=True)

    p = sub.add_parser("list", help="List your contacts")
    p.add_argument("--max-results", type=int, default=100)
    p.add_argument("--fields", default=svc.DEFAULT_FIELDS, help="personFields")
    p.add_argument("--sort", choices=["LAST_MODIFIED_ASCENDING", "LAST_MODIFIED_DESCENDING",
                                      "FIRST_NAME_ASCENDING", "LAST_NAME_ASCENDING"])
    p.add_argument("--raw", action="store_true", help="Full Person resources")
    p.set_defaults(func=_cmd(READ, lambda s, a: svc.list_contacts(s, a.max_results, a.fields, a.sort, a.raw)))

    p = sub.add_parser("search", help="Search your contacts by name, email or phone")
    p.add_argument("query")
    p.add_argument("--max-results", type=int, default=30)
    p.add_argument("--fields", default=svc.DEFAULT_FIELDS, help="readMask")
    p.add_argument("--raw", action="store_true")
    p.set_defaults(func=_cmd(READ, lambda s, a: svc.search_contacts(s, a.query, a.max_results, a.fields, a.raw)))

    p = sub.add_parser("get", help="Get a person (people/ID, or people/me)")
    p.add_argument("resource_name")
    p.add_argument("--fields", default=svc.DEFAULT_FIELDS, help="personFields")
    p.set_defaults(func=_cmd(GET, lambda s, a: svc.get_person(s, a.resource_name, a.fields)))

    p = sub.add_parser("create", help="Create a contact")
    _person_args(p)
    p.set_defaults(func=_cmd(WRITE, _create))

    p = sub.add_parser("update", help="Replace the given fields of a contact")
    p.add_argument("resource_name", help="people/ID")
    _person_args(p)
    p.set_defaults(func=_cmd(WRITE, _update))

    p = sub.add_parser("delete", help="Delete a contact")
    p.add_argument("resource_name", help="people/ID")
    p.set_defaults(func=_cmd(WRITE, lambda s, a: svc.delete_contact(s, a.resource_name)))

    p = sub.add_parser("other-list", help="List 'other contacts' (people you've interacted with)")
    p.add_argument("--max-results", type=int, default=100)
    p.add_argument("--raw", action="store_true")
    p.set_defaults(func=_cmd(OTHER, lambda s, a: svc.list_other_contacts(s, a.max_results, a.raw)))

    p = sub.add_parser("other-search", help="Search 'other contacts'")
    p.add_argument("query")
    p.add_argument("--max-results", type=int, default=30)
    p.add_argument("--raw", action="store_true")
    p.set_defaults(func=_cmd(OTHER, lambda s, a: svc.search_contacts(s, a.query, a.max_results, raw=a.raw, other=True)))

    p = sub.add_parser("copy-other", help="Copy an otherContacts/ID entry into your contacts")
    p.add_argument("resource_name", help="otherContacts/ID")
    p.set_defaults(func=_cmd(COPY_OTHER, lambda s, a: svc.copy_other_contact(s, a.resource_name)))
