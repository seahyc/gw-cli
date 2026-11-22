"""Sheets objects: charts, pivot tables, tables and developer metadata.

Charts: addChart, updateChartSpec, deleteEmbeddedObject; listed from sheets[].charts.
Pivot tables: a pivot table lives in its anchor cell's CellData.pivotTable and is
written or cleared with updateCells (fields=pivotTable).
Tables: addTable, updateTable, deleteTable; listed from sheets[].tables.
Developer metadata: createDeveloperMetadata, updateDeveloperMetadata,
deleteDeveloperMetadata and spreadsheets.developerMetadata.search/get.
"""

from gw.services._helpers.sheets_helpers import (
    _grid_range_to_a1,
    _index_to_column,
    _parse_a1_range,
    _quote_sheet_title_for_a1,
)

SHEET_PROPS = "sheets(properties(sheetId,title))"


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def sheet_list(service, file_id):
    return service.spreadsheets().get(spreadsheetId=file_id, fields=SHEET_PROPS).execute().get("sheets", [])


def titles(sheets):
    return {s["properties"]["sheetId"]: s["properties"]["title"] for s in sheets}


def grid_range(sheets, a1):
    return _parse_a1_range(a1, sheets)


def coordinate(sheets, a1):
    """'Tab'!H2 -> GridCoordinate of its top-left cell."""
    grid = _parse_a1_range(a1, sheets)
    if grid.get("startRowIndex") is None or grid.get("startColumnIndex") is None:
        raise ValueError(f"{a1!r} is not a cell: give a column and a row, e.g. 'Tab'!H2")
    return {"sheetId": grid["sheetId"], "rowIndex": grid["startRowIndex"], "columnIndex": grid["startColumnIndex"]}


def batch_update(service, file_id, requests):
    return service.spreadsheets().batchUpdate(spreadsheetId=file_id, body={"requests": requests}).execute()


def _reply(response, key):
    return (response.get("replies") or [{}])[0].get(key, {})


# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------

def _chart_type(spec):
    for key, value in spec.items():
        if key.endswith("Chart") and isinstance(value, dict):
            return value.get("chartType") or key[: -len("Chart")].upper()
    return None


def list_charts(service, file_id):
    sheet = service.spreadsheets().get(
        spreadsheetId=file_id, fields="sheets(properties(sheetId,title),charts)"
    ).execute()
    out = []
    for s in sheet.get("sheets", []):
        props = s["properties"]
        for chart in s.get("charts", []) or []:
            position = chart.get("position", {})
            anchor = position.get("overlayPosition", {}).get("anchorCell")
            spec = chart.get("spec", {})
            out.append({
                "chartId": chart.get("chartId"),
                "tab": props["title"],
                "title": spec.get("title"),
                "type": _chart_type(spec),
                "anchor": (
                    f"{_quote_sheet_title_for_a1(props['title'])}!"
                    f"{_index_to_column(anchor.get('columnIndex', 0))}{anchor.get('rowIndex', 0) + 1}"
                    if anchor else None
                ),
                "ownSheet": "sheetId" in position and not anchor,
                "spec": spec,
            })
    return {"spreadsheetId": file_id, "count": len(out), "charts": out}


def basic_chart_spec(sheets, data_range, chart_type="COLUMN", title=None, headers=1,
                     legend="BOTTOM_LEGEND", stacked=None):
    """A basic chart over a block: first column is the domain, other columns are series."""
    grid = grid_range(sheets, data_range)
    c0, c1 = grid.get("startColumnIndex"), grid.get("endColumnIndex")
    if c0 is None or c1 is None or c1 - c0 < 2:
        raise ValueError("--data needs at least two columns: the domain then one or more series")

    def column(index):
        return {"sourceRange": {"sources": [{**grid, "startColumnIndex": index, "endColumnIndex": index + 1}]}}

    spec = {
        "basicChart": {
            "chartType": chart_type,
            "legendPosition": legend,
            "headerCount": headers,
            "domains": [{"domain": column(c0)}],
            "series": [{"series": column(i), "targetAxis": "LEFT_AXIS"} for i in range(c0 + 1, c1)],
        }
    }
    if stacked:
        spec["basicChart"]["stackedType"] = stacked
    if title:
        spec["title"] = title
    return spec


def chart_position(sheets, anchor=None, new_sheet=False, width=None, height=None):
    if new_sheet:
        return {"newSheet": True}
    if not anchor:
        raise ValueError("Give --anchor CELL (overlay on a tab) or --new-sheet")
    overlay = {"anchorCell": coordinate(sheets, anchor)}
    if width:
        overlay["widthPixels"] = width
    if height:
        overlay["heightPixels"] = height
    return {"overlayPosition": overlay}


def add_chart_request(spec, position, chart_id=None):
    chart = {"spec": spec, "position": position}
    if chart_id is not None:
        chart["chartId"] = chart_id
    return {"addChart": {"chart": chart}}


def add_chart(service, file_id, spec=None, data_range=None, chart_type="COLUMN", title=None,
              anchor=None, new_sheet=False, width=None, height=None, headers=1, stacked=None, dry_run=False):
    sheets = sheet_list(service, file_id)
    if spec is None:
        if not data_range:
            raise ValueError("Give --spec JSON (a ChartSpec) or --data RANGE")
        spec = basic_chart_spec(sheets, data_range, chart_type, title, headers, stacked=stacked)
    elif title:
        spec = {**spec, "title": title}
    request = add_chart_request(spec, chart_position(sheets, anchor, new_sheet, width, height))
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    chart = _reply(batch_update(service, file_id, [request]), "addChart").get("chart", {})
    return {"chartId": chart.get("chartId"), "position": chart.get("position"), "title": chart.get("spec", {}).get("title")}


def update_chart_spec_request(chart_id, spec):
    return {"updateChartSpec": {"chartId": chart_id, "spec": spec}}


def update_chart_spec(service, file_id, chart_id, spec, dry_run=False):
    request = update_chart_spec_request(chart_id, spec)
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    batch_update(service, file_id, [request])
    return {"chartId": chart_id, "updated": True}


def delete_embedded_object_request(object_id):
    return {"deleteEmbeddedObject": {"objectId": object_id}}


def delete_chart(service, file_id, chart_id, dry_run=False):
    request = delete_embedded_object_request(chart_id)
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    batch_update(service, file_id, [request])
    return {"chartId": chart_id, "deleted": True}


# ---------------------------------------------------------------------------
# Pivot tables
# ---------------------------------------------------------------------------

def pivot_table(sheets, source, rows=None, columns=None, values=None, value_layout=None, filter_specs=None):
    """A PivotTable from an A1 source and group/value lists (sourceColumnOffset based)."""
    pivot = {"source": grid_range(sheets, source)}
    if rows:
        pivot["rows"] = rows
    if columns:
        pivot["columns"] = columns
    if values:
        pivot["values"] = values
    if value_layout:
        pivot["valueLayout"] = value_layout
    if filter_specs:
        pivot["filterSpecs"] = filter_specs
    return pivot


def pivot_request(anchor_coordinate, pivot=None):
    """updateCells writing (or, with pivot=None, clearing) the anchor cell's pivotTable."""
    return {
        "updateCells": {
            "start": anchor_coordinate,
            "rows": [{"values": [{"pivotTable": pivot} if pivot else {}]}],
            "fields": "pivotTable",
        }
    }


def set_pivot(service, file_id, anchor, pivot=None, source=None, rows=None, columns=None, values=None,
              value_layout=None, dry_run=False):
    sheets = sheet_list(service, file_id)
    if pivot is None:
        if not source:
            raise ValueError("Give --pivot JSON (a PivotTable) or --source RANGE with --rows/--values")
        pivot = pivot_table(sheets, source, rows, columns, values, value_layout)
    elif isinstance(pivot.get("source"), str):
        pivot = {**pivot, "source": grid_range(sheets, pivot["source"])}
    request = pivot_request(coordinate(sheets, anchor), pivot)
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    batch_update(service, file_id, [request])
    return {"anchor": anchor, "pivotTable": "written"}


def clear_pivot(service, file_id, anchor, dry_run=False):
    request = pivot_request(coordinate(sheet_list(service, file_id), anchor))
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    batch_update(service, file_id, [request])
    return {"anchor": anchor, "pivotTable": "cleared"}


def list_pivots(service, file_id, tab=None):
    """Pivot tables found in the grid (reads cell data, so pass --tab on large books)."""
    request = {"spreadsheetId": file_id, "includeGridData": True,
               "fields": "sheets(properties(sheetId,title),data(startRow,startColumn,rowData(values(pivotTable))))"}
    if tab:
        request["ranges"] = [_quote_sheet_title_for_a1(tab)]
    sheet = service.spreadsheets().get(**request).execute()
    # With --tab only that tab comes back; source ranges may point at other tabs.
    names = titles(sheet_list(service, file_id) if tab else sheet.get("sheets", []))
    out = []
    for s in sheet.get("sheets", []):
        title = s["properties"]["title"]
        for block in s.get("data", []) or []:
            r0, c0 = block.get("startRow", 0), block.get("startColumn", 0)
            for r, row in enumerate(block.get("rowData", []) or []):
                for c, cell in enumerate(row.get("values", []) or []):
                    pivot = (cell or {}).get("pivotTable")
                    if pivot:
                        out.append({
                            "anchor": f"{_quote_sheet_title_for_a1(title)}!{_index_to_column(c0 + c)}{r0 + r + 1}",
                            "source": _grid_range_to_a1(pivot.get("source", {}), names) if pivot.get("source") else None,
                            "pivotTable": pivot,
                        })
    return {"spreadsheetId": file_id, "count": len(out), "pivots": out}


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------

def list_tables(service, file_id):
    sheet = service.spreadsheets().get(
        spreadsheetId=file_id, fields="sheets(properties(sheetId,title),tables)"
    ).execute()
    names = titles(sheet.get("sheets", []))
    out = []
    for s in sheet.get("sheets", []):
        for table in s.get("tables", []) or []:
            out.append({
                "tableId": table.get("tableId"),
                "name": table.get("name"),
                "range": _grid_range_to_a1(table.get("range", {}), names),
                "columns": [
                    {k: c.get(k) for k in ("columnIndex", "columnName", "columnType") if k in c}
                    for c in table.get("columnProperties", []) or []
                ],
                "table": table,
            })
    return {"spreadsheetId": file_id, "count": len(out), "tables": out}


def add_table_request(name, grid, columns=None, table_id=None):
    table = {"name": name, "range": grid}
    if columns:
        table["columnProperties"] = columns
    if table_id:
        table["tableId"] = table_id
    return {"addTable": {"table": table}}


def add_table(service, file_id, name, range_a1, columns=None, dry_run=False):
    request = add_table_request(name, grid_range(sheet_list(service, file_id), range_a1), columns)
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    table = _reply(batch_update(service, file_id, [request]), "addTable").get("table", {})
    return {"tableId": table.get("tableId"), "name": table.get("name"), "table": table}


def update_table_request(table_id, table, fields):
    return {"updateTable": {"table": {**table, "tableId": table_id}, "fields": fields}}


def update_table(service, file_id, table_id, table=None, fields=None, name=None, range_a1=None, dry_run=False):
    table = dict(table or {})
    changed = [f for f in (fields or "").split(",") if f]
    if name:
        table["name"] = name
        changed.append("name")
    if range_a1:
        table["range"] = grid_range(sheet_list(service, file_id), range_a1)
        changed.append("range")
    if not changed:
        changed = [k for k in table if k != "tableId"]
    if not changed:
        raise ValueError("Nothing to update: give --name, --range, or --table JSON (with --fields)")
    request = update_table_request(table_id, table, ",".join(dict.fromkeys(changed)))
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    batch_update(service, file_id, [request])
    return {"tableId": table_id, "updated": request["updateTable"]["fields"]}


def delete_table(service, file_id, table_id, dry_run=False):
    request = {"deleteTable": {"tableId": table_id}}
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    batch_update(service, file_id, [request])
    return {"tableId": table_id, "deleted": True}


# ---------------------------------------------------------------------------
# Developer metadata
# ---------------------------------------------------------------------------

def metadata_location(sheets, location):
    """'spreadsheet' | 'sheet:Tab' | "row:'Tab'!5" | "column:'Tab'!C" -> DeveloperMetadataLocation.

    Google accepts one whole row or one whole column per entry.
    """
    if not location or location == "spreadsheet":
        return {"spreadsheet": True}
    kind, _, target = location.partition(":")
    kind = kind.rstrip("s")
    if kind == "sheet":
        for s in sheets:
            if s["properties"]["title"] == target or str(s["properties"]["sheetId"]) == target:
                return {"sheetId": s["properties"]["sheetId"]}
        raise ValueError(f"No tab {target!r}")
    if kind in ("row", "column"):
        grid = grid_range(sheets, target)
        key = "Row" if kind == "row" else "Column"
        start, end = grid.get(f"start{key}Index"), grid.get(f"end{key}Index")
        if start is None or end is None or end - start != 1:
            example = "row:'Tab'!5" if kind == "row" else "column:'Tab'!C"
            raise ValueError(f"{target!r} must name exactly one {kind}, e.g. {example}")
        return {"dimensionRange": {"sheetId": grid["sheetId"], "dimension": kind.upper() + "S",
                                   "startIndex": start, "endIndex": end}}
    raise ValueError("--location is spreadsheet, sheet:TAB, row:'TAB'!5 or column:'TAB'!C")


def metadata_lookup(metadata_id=None, key=None, value=None, location_type=None, visibility=None):
    lookup = {}
    if metadata_id is not None:
        lookup["metadataId"] = metadata_id
    if key:
        lookup["metadataKey"] = key
    if value is not None:
        lookup["metadataValue"] = value
    if location_type:
        lookup["locationType"] = location_type
    if visibility:
        lookup["visibility"] = visibility
    if not lookup:
        raise ValueError("Give at least one of --id, --key, --value, --location-type, --visibility")
    return {"developerMetadataLookup": lookup}


def create_metadata_request(key, value=None, location=None, visibility="DOCUMENT", metadata_id=None):
    metadata = {"metadataKey": key, "visibility": visibility, "location": location or {"spreadsheet": True}}
    if value is not None:
        metadata["metadataValue"] = value
    if metadata_id is not None:
        metadata["metadataId"] = metadata_id
    return {"createDeveloperMetadata": {"developerMetadata": metadata}}


def create_metadata(service, file_id, key, value=None, location=None, visibility="DOCUMENT",
                    metadata_id=None, dry_run=False):
    loc = metadata_location(sheet_list(service, file_id), location) if location and location != "spreadsheet" else None
    request = create_metadata_request(key, value, loc, visibility, metadata_id)
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    return _reply(batch_update(service, file_id, [request]), "createDeveloperMetadata").get("developerMetadata", {})


def search_metadata(service, file_id, data_filter):
    response = service.spreadsheets().developerMetadata().search(
        spreadsheetId=file_id, body={"dataFilters": [data_filter]}
    ).execute()
    found = [m.get("developerMetadata", {}) for m in response.get("matchedDeveloperMetadata", []) or []]
    return {"spreadsheetId": file_id, "count": len(found), "metadata": found}


def get_metadata(service, file_id, metadata_id):
    return service.spreadsheets().developerMetadata().get(spreadsheetId=file_id, metadataId=metadata_id).execute()


def update_metadata(service, file_id, data_filter, value=None, key=None, dry_run=False):
    metadata = {}
    if value is not None:
        metadata["metadataValue"] = value
    if key:
        metadata["metadataKey"] = key
    fields = list(metadata)
    if not fields:
        raise ValueError("Give --new-value and/or --new-key")
    request = {"updateDeveloperMetadata": {"dataFilters": [data_filter], "developerMetadata": metadata,
                                           "fields": ",".join(fields)}}
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    reply = _reply(batch_update(service, file_id, [request]), "updateDeveloperMetadata")
    return {"updated": reply.get("developerMetadata", [])}


def delete_metadata(service, file_id, data_filter, dry_run=False):
    request = {"deleteDeveloperMetadata": {"dataFilter": data_filter}}
    if dry_run:
        return {"dry_run": True, "requests": [request]}
    reply = _reply(batch_update(service, file_id, [request]), "deleteDeveloperMetadata")
    return {"deleted": reply.get("deletedDeveloperMetadata", [])}
