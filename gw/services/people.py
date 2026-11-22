"""People API: your contacts and "other contacts" (people you've emailed)."""

DEFAULT_FIELDS = "names,emailAddresses,phoneNumbers,organizations"
OTHER_FIELDS = "names,emailAddresses,phoneNumbers"  # the only fields otherContacts allow


def summarize(person):
    names = person.get("names") or [{}]
    orgs = person.get("organizations") or [{}]
    out = {
        "resourceName": person.get("resourceName"),
        "name": names[0].get("displayName"),
        "emails": [e.get("value") for e in person.get("emailAddresses", []) or []],
        "phones": [p.get("value") for p in person.get("phoneNumbers", []) or []],
    }
    if orgs[0].get("name") or orgs[0].get("title"):
        out["organization"] = " - ".join(filter(None, [orgs[0].get("title"), orgs[0].get("name")]))
    return out


def _shape(people, raw):
    return people if raw else [summarize(p) for p in people]


def list_contacts(service, max_results=100, fields=DEFAULT_FIELDS, sort_order=None, raw=False):
    people, token = [], None
    while len(people) < max_results:
        params = {"resourceName": "people/me", "personFields": fields, "pageSize": min(1000, max_results - len(people))}
        if sort_order:
            params["sortOrder"] = sort_order
        if token:
            params["pageToken"] = token
        response = service.people().connections().list(**params).execute()
        people.extend(response.get("connections", []) or [])
        token = response.get("nextPageToken")
        if not token:
            break
    out = {"count": len(people), "contacts": _shape(people, raw)}
    if token:
        out["nextPageToken"] = token
    return out


def search_contacts(service, query, max_results=30, fields=DEFAULT_FIELDS, raw=False, other=False):
    """searchContacts / otherContacts.search. Google asks for an empty warm-up query first."""
    resource = service.otherContacts() if other else service.people()
    method = resource.search if other else resource.searchContacts
    read_mask = OTHER_FIELDS if other else fields
    method(query="", readMask=read_mask, pageSize=1).execute()  # warm the search cache
    response = method(query=query, readMask=read_mask, pageSize=min(30, max_results)).execute()
    people = [r.get("person", {}) for r in response.get("results", []) or []]
    return {"query": query, "count": len(people), "contacts": _shape(people, raw)}


def get_person(service, resource_name, fields=DEFAULT_FIELDS):
    return service.people().get(resourceName=resource_name, personFields=fields).execute()


def person_body(given=None, family=None, emails=None, phones=None, organization=None, title=None, notes=None):
    """A Person from simple fields; returns (body, personFields that were set)."""
    body, fields = {}, []
    if given or family:
        body["names"] = [{k: v for k, v in (("givenName", given), ("familyName", family)) if v}]
        fields.append("names")
    if emails:
        body["emailAddresses"] = [{"value": e} for e in emails]
        fields.append("emailAddresses")
    if phones:
        body["phoneNumbers"] = [{"value": p} for p in phones]
        fields.append("phoneNumbers")
    if organization or title:
        body["organizations"] = [{k: v for k, v in (("name", organization), ("title", title)) if v}]
        fields.append("organizations")
    if notes:
        body["biographies"] = [{"value": notes, "contentType": "TEXT_PLAIN"}]
        fields.append("biographies")
    return body, fields


def create_contact(service, person, fields=DEFAULT_FIELDS):
    if not person:
        raise ValueError("Give at least a name, email or phone")
    return summarize(service.people().createContact(body=person, personFields=fields).execute())


def update_contact(service, resource_name, person, update_fields):
    """Replace the given fields of a contact (the API needs the current etag)."""
    if not update_fields:
        raise ValueError("Nothing to change: pass at least one field")
    current = service.people().get(resourceName=resource_name, personFields=",".join(update_fields)).execute()
    body = {**person, "etag": current.get("etag")}
    updated = service.people().updateContact(
        resourceName=resource_name, updatePersonFields=",".join(update_fields), body=body,
        personFields=DEFAULT_FIELDS,
    ).execute()
    return summarize(updated)


def delete_contact(service, resource_name):
    service.people().deleteContact(resourceName=resource_name).execute()
    return {"deleted": resource_name}


def list_other_contacts(service, max_results=100, raw=False):
    people, token = [], None
    while len(people) < max_results:
        params = {"readMask": OTHER_FIELDS, "pageSize": min(1000, max_results - len(people))}
        if token:
            params["pageToken"] = token
        response = service.otherContacts().list(**params).execute()
        people.extend(response.get("otherContacts", []) or [])
        token = response.get("nextPageToken")
        if not token:
            break
    out = {"count": len(people), "otherContacts": _shape(people, raw)}
    if token:
        out["nextPageToken"] = token
    return out


def copy_other_contact(service, resource_name, copy_mask=OTHER_FIELDS):
    """Copy an otherContacts/... entry into your contacts (myContacts group)."""
    person = service.otherContacts().copyOtherContactToMyContactsGroup(
        resourceName=resource_name, body={"copyMask": copy_mask}
    ).execute()
    return summarize(person)
