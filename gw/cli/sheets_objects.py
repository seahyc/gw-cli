"""CLI for Sheets charts, pivot tables, tables and developer metadata.

    gw sheets chart    list|add|update-spec|delete
    gw sheets pivot    list|set|clear
    gw sheets table    list|add|update|delete
    gw sheets metadata create|search|get|update|delete

JSON arguments accept inline JSON or @path/to/file.json.
"""

from gw.auth import get_service
from gw.cli._common import load_json, run, sub_action
from gw.cli.sheets_comments import READ_SCOPES, WRITE_SCOPES
from gw.services import sheets_objects as svc


def _sheets(scopes=WRITE_SCOPES):
    return get_service("sheets", scopes=scopes)


# -- charts -------------------------------------------------------------------

@run(READ_SCOPES)
def cmd_chart_list(args):
    result = svc.list_charts(_sheets(READ_SCOPES), args.file_id)
    if not args.full:
        for chart in result["charts"]:
            chart.pop("spec", None)
    return result


@run(WRITE_SCOPES)
def cmd_chart_add(args):
    return svc.add_chart(
        _sheets(), args.file_id, spec=load_json(args.spec, "--spec"), data_range=args.data,
        chart_type=args.type, title=args.title, anchor=args.anchor, new_sheet=args.new_sheet,
        width=args.width, height=args.height, headers=args.headers, stacked=args.stacked, dry_run=args.dry_run,
    )


@run(WRITE_SCOPES)
def cmd_chart_update(args):
    return svc.update_chart_spec(_sheets(), args.file_id, args.chart_id, load_json(args.spec, "--spec"),
                                 dry_run=args.dry_run)


@run(WRITE_SCOPES)
def cmd_chart_delete(args):
    return svc.delete_chart(_sheets(), args.file_id, args.chart_id, dry_run=args.dry_run)


# -- pivots -------------------------------------------------------------------

@run(READ_SCOPES)
def cmd_pivot_list(args):
    return svc.list_pivots(_sheets(READ_SCOPES), args.file_id, tab=args.tab)


@run(WRITE_SCOPES)
def cmd_pivot_set(args):
    return svc.set_pivot(
        _sheets(), args.file_id, args.anchor, pivot=load_json(args.pivot, "--pivot"), source=args.source,
        rows=load_json(args.rows, "--rows"), columns=load_json(args.columns, "--columns"),
        values=load_json(args.values, "--values"), value_layout=args.value_layout, dry_run=args.dry_run,
    )


@run(WRITE_SCOPES)
def cmd_pivot_clear(args):
    return svc.clear_pivot(_sheets(), args.file_id, args.anchor, dry_run=args.dry_run)


# -- tables -------------------------------------------------------------------

@run(READ_SCOPES)
def cmd_table_list(args):
    result = svc.list_tables(_sheets(READ_SCOPES), args.file_id)
    if not args.full:
        for table in result["tables"]:
            table.pop("table", None)
    return result


@run(WRITE_SCOPES)
def cmd_table_add(args):
    return svc.add_table(_sheets(), args.file_id, args.name, args.range,
                         columns=load_json(args.columns, "--columns"), dry_run=args.dry_run)


@run(WRITE_SCOPES)
def cmd_table_update(args):
    return svc.update_table(_sheets(), args.file_id, args.table_id, table=load_json(args.table, "--table"),
                            fields=args.fields, name=args.name, range_a1=args.range, dry_run=args.dry_run)


@run(WRITE_SCOPES)
def cmd_table_delete(args):
    return svc.delete_table(_sheets(), args.file_id, args.table_id, dry_run=args.dry_run)


# -- developer metadata -------------------------------------------------------

def _filter(args):
    return svc.metadata_lookup(args.id, args.key, args.value, args.location_type, args.visibility)


@run(WRITE_SCOPES)
def cmd_md_create(args):
    return svc.create_metadata(_sheets(), args.file_id, args.key, value=args.value, location=args.location,
                               visibility=args.visibility, metadata_id=args.id, dry_run=args.dry_run)


@run(WRITE_SCOPES)
def cmd_md_search(args):
    return svc.search_metadata(_sheets(), args.file_id, _filter(args))


@run(WRITE_SCOPES)
def cmd_md_get(args):
    return svc.get_metadata(_sheets(), args.file_id, args.metadata_id)


@run(WRITE_SCOPES)
def cmd_md_update(args):
    return svc.update_metadata(_sheets(), args.file_id, _filter(args), value=args.new_value, key=args.new_key,
                               dry_run=args.dry_run)


@run(WRITE_SCOPES)
def cmd_md_delete(args):
    return svc.delete_metadata(_sheets(), args.file_id, _filter(args), dry_run=args.dry_run)


# -- registration -------------------------------------------------------------

def _p(sub, name, help_text, func, dry_run=True):
    p = sub.add_parser(name, help=help_text)
    p.add_argument("file_id", help="Spreadsheet ID")
    if dry_run:
        p.add_argument("--dry-run", action="store_true", help="Print the batchUpdate request without sending it")
    p.set_defaults(func=func)
    return p


def _lookup_args(p, visibility_default=None):
    p.add_argument("--id", type=int, help="metadataId")
    p.add_argument("--key", help="metadataKey")
    p.add_argument("--value", help="metadataValue")
    p.add_argument("--location-type", choices=["ROW", "COLUMN", "SHEET", "SPREADSHEET"])
    p.add_argument("--visibility", choices=["DOCUMENT", "PROJECT"], default=visibility_default)


def register(subparsers):
    sheets_sub = sub_action(subparsers.choices["sheets"])

    # charts
    sub = sheets_sub.add_parser("chart", help="Charts: list, add, update-spec, delete").add_subparsers(
        dest="sheets_chart_command", required=True)
    p = _p(sub, "list", "List charts with their tab, type, title and anchor cell", cmd_chart_list, dry_run=False)
    p.add_argument("--full", action="store_true", help="Include each chart's full ChartSpec")
    p = _p(sub, "add", "Add a chart from a data range (first column = domain) or a ChartSpec", cmd_chart_add)
    p.add_argument("--data", help="Source block, e.g. \"Data!A1:C10\": first column domain, others series")
    p.add_argument("--type", default="COLUMN",
                   choices=["BAR", "LINE", "AREA", "COLUMN", "SCATTER", "COMBO", "STEPPED_AREA"])
    p.add_argument("--stacked", choices=["NOT_STACKED", "STACKED", "PERCENT_STACKED"])
    p.add_argument("--headers", type=int, default=1, help="Header rows in --data (default 1)")
    p.add_argument("--title")
    p.add_argument("--spec", help="Full ChartSpec JSON (instead of --data)")
    p.add_argument("--anchor", help="Top-left cell to overlay the chart on, e.g. \"Data!E2\"")
    p.add_argument("--new-sheet", action="store_true", help="Put the chart on its own new sheet")
    p.add_argument("--width", type=int, help="Overlay width in pixels (default 600)")
    p.add_argument("--height", type=int, help="Overlay height in pixels (default 371)")
    p = _p(sub, "update-spec", "Replace a chart's ChartSpec", cmd_chart_update)
    p.add_argument("--chart-id", type=int, required=True)
    p.add_argument("--spec", required=True, help="ChartSpec JSON (tip: start from chart list --full)")
    p = _p(sub, "delete", "Delete a chart (deleteEmbeddedObject)", cmd_chart_delete)
    p.add_argument("--chart-id", type=int, required=True)

    # pivots
    sub = sheets_sub.add_parser("pivot", help="Pivot tables: list, set, clear").add_subparsers(
        dest="sheets_pivot_command", required=True)
    p = _p(sub, "list", "Find pivot tables in the grid", cmd_pivot_list, dry_run=False)
    p.add_argument("--tab", help="Only scan this tab (scans cell data; use on large spreadsheets)")
    p = _p(sub, "set", "Write a pivot table into an anchor cell (updateCells pivotTable)", cmd_pivot_set)
    p.add_argument("--anchor", required=True, help="Cell the pivot table starts at, e.g. \"Pivot!A1\"")
    p.add_argument("--source", help="Source range, e.g. \"Data!A1:C100\"")
    p.add_argument("--rows", help='JSON list of PivotGroup, e.g. \'[{"sourceColumnOffset":0,"showTotals":true,"sortOrder":"ASCENDING"}]\'')
    p.add_argument("--columns", help="JSON list of PivotGroup")
    p.add_argument("--values", help='JSON list of PivotValue, e.g. \'[{"sourceColumnOffset":1,"summarizeFunction":"SUM"}]\'')
    p.add_argument("--value-layout", choices=["HORIZONTAL", "VERTICAL"])
    p.add_argument("--pivot", help="Full PivotTable JSON instead of --source/--rows/--values ('source' may be A1)")
    p = _p(sub, "clear", "Remove the pivot table anchored at a cell", cmd_pivot_clear)
    p.add_argument("--anchor", required=True)

    # tables
    sub = sheets_sub.add_parser("table", help="Tables: list, add, update, delete").add_subparsers(
        dest="sheets_table_command", required=True)
    p = _p(sub, "list", "List tables with their range and columns", cmd_table_list, dry_run=False)
    p.add_argument("--full", action="store_true", help="Include each Table resource")
    p = _p(sub, "add", "Convert a range into a table", cmd_table_add)
    p.add_argument("--name", required=True, help="Table name (unique in the spreadsheet)")
    p.add_argument("--range", required=True, help="e.g. \"Data!A1:C10\" (first row = headers)")
    p.add_argument("--columns", help='JSON list of TableColumnProperties, e.g. \'[{"columnIndex":1,"columnName":"Q1","columnType":"DOUBLE"}]\'')
    p = _p(sub, "update", "Rename, resize or change a table", cmd_table_update)
    p.add_argument("--table-id", required=True)
    p.add_argument("--name")
    p.add_argument("--range")
    p.add_argument("--table", help="Table JSON with the fields to change")
    p.add_argument("--fields", help="Comma-separated Table fields to update (default: the fields given)")
    p = _p(sub, "delete", "Delete a table (its cells stay)", cmd_table_delete)
    p.add_argument("--table-id", required=True)

    # developer metadata
    sub = sheets_sub.add_parser("metadata", help="Developer metadata: create, search, get, update, delete").add_subparsers(
        dest="sheets_metadata_command", required=True)
    p = _p(sub, "create", "Attach a key/value to the spreadsheet, a tab, a row or a column", cmd_md_create)
    p.add_argument("--key", required=True)
    p.add_argument("--value")
    p.add_argument("--location", default="spreadsheet",
                   help="spreadsheet (default), sheet:TAB, row:'TAB'!5 or column:'TAB'!C (one row or column)")
    p.add_argument("--visibility", choices=["DOCUMENT", "PROJECT"], default="DOCUMENT")
    p.add_argument("--id", type=int, help="Explicit metadataId (default: Google picks one)")
    p = _p(sub, "search", "Find developer metadata by id, key, value, location type or visibility", cmd_md_search,
           dry_run=False)
    _lookup_args(p)
    p = _p(sub, "get", "Get one developer metadata entry", cmd_md_get, dry_run=False)
    p.add_argument("--metadata-id", type=int, required=True)
    p = _p(sub, "update", "Change the value or key of matching entries", cmd_md_update)
    _lookup_args(p)
    p.add_argument("--new-value")
    p.add_argument("--new-key")
    p = _p(sub, "delete", "Delete matching developer metadata", cmd_md_delete)
    _lookup_args(p)
