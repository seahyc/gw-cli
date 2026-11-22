from unittest.mock import MagicMock

import pytest

from gw.services import sheets_objects as so

SHEETS = [{"properties": {"sheetId": 0, "title": "Data"}},
          {"properties": {"sheetId": 7, "title": "My Tab"}}]


def service(get_results=None, batch_reply=None):
    s = MagicMock()
    results = list(get_results or [{"sheets": SHEETS}])
    s.spreadsheets.return_value.get.return_value.execute.side_effect = lambda: results.pop(0) if len(results) > 1 else results[0]
    s.spreadsheets.return_value.batchUpdate.return_value.execute.return_value = {"replies": [batch_reply or {}]}
    return s


def sent(s):
    return s.spreadsheets.return_value.batchUpdate.call_args.kwargs["body"]["requests"]


def test_basic_chart_spec_domain_and_series_columns():
    spec = so.basic_chart_spec(SHEETS, "Data!A1:C4", "LINE", "T")
    basic = spec["basicChart"]
    assert spec["title"] == "T" and basic["chartType"] == "LINE" and basic["headerCount"] == 1
    assert basic["domains"][0]["domain"]["sourceRange"]["sources"] == [
        {"sheetId": 0, "startRowIndex": 0, "endRowIndex": 4, "startColumnIndex": 0, "endColumnIndex": 1}]
    assert [s["series"]["sourceRange"]["sources"][0]["startColumnIndex"] for s in basic["series"]] == [1, 2]
    with pytest.raises(ValueError):
        so.basic_chart_spec(SHEETS, "Data!A1:A4")


def test_add_chart_overlay_anchor_request():
    s = service(batch_reply={"addChart": {"chart": {"chartId": 5, "spec": {"title": "T"}}}})
    out = so.add_chart(s, "S", data_range="Data!A1:B3", title="T", anchor="'My Tab'!E2", width=400)
    request = sent(s)[0]["addChart"]["chart"]
    assert request["position"] == {"overlayPosition": {
        "anchorCell": {"sheetId": 7, "rowIndex": 1, "columnIndex": 4}, "widthPixels": 400}}
    assert out["chartId"] == 5
    with pytest.raises(ValueError):
        so.add_chart(service(), "S", data_range="Data!A1:B3")  # no anchor, no new sheet


def test_chart_update_and_delete_requests():
    assert so.update_chart_spec_request(3, {"title": "x"}) == {"updateChartSpec": {"chartId": 3, "spec": {"title": "x"}}}
    assert so.delete_embedded_object_request(3) == {"deleteEmbeddedObject": {"objectId": 3}}
    s = service()
    assert so.delete_chart(s, "S", 3, dry_run=True)["requests"] == [so.delete_embedded_object_request(3)]
    s.spreadsheets.return_value.batchUpdate.assert_not_called()


def test_list_charts_summary():
    s = service([{"sheets": [{"properties": SHEETS[0]["properties"], "charts": [
        {"chartId": 9, "spec": {"title": "Rev", "basicChart": {"chartType": "COLUMN"}},
         "position": {"overlayPosition": {"anchorCell": {"sheetId": 0, "rowIndex": 1, "columnIndex": 4}}}},
        {"chartId": 10, "spec": {"pieChart": {}}, "position": {"sheetId": 99}},
    ]}]}])
    charts = so.list_charts(s, "S")["charts"]
    assert (charts[0]["anchor"], charts[0]["type"], charts[1]["type"], charts[1]["ownSheet"]) == ("Data!E2", "COLUMN", "PIE", True)


def test_pivot_set_and_clear_use_update_cells_pivot_table():
    s = service()
    so.set_pivot(s, "S", "'My Tab'!A1", source="Data!A1:C3",
                 rows=[{"sourceColumnOffset": 0}], values=[{"sourceColumnOffset": 1, "summarizeFunction": "SUM"}])
    cells = sent(s)[0]["updateCells"]
    assert cells["fields"] == "pivotTable"
    assert cells["start"] == {"sheetId": 7, "rowIndex": 0, "columnIndex": 0}
    pivot = cells["rows"][0]["values"][0]["pivotTable"]
    assert pivot["source"] == {"sheetId": 0, "startRowIndex": 0, "endRowIndex": 3, "startColumnIndex": 0, "endColumnIndex": 3}
    assert so.pivot_request({"sheetId": 7, "rowIndex": 0, "columnIndex": 0})["updateCells"]["rows"] == [{"values": [{}]}]


def test_list_pivots_finds_anchor_cells():
    grid = {"sheets": [{"properties": SHEETS[1]["properties"], "data": [{"startRow": 0, "startColumn": 0, "rowData": [
        {"values": [{}, {"pivotTable": {"source": {"sheetId": 0, "startRowIndex": 0, "endRowIndex": 3,
                                                   "startColumnIndex": 0, "endColumnIndex": 3}}}]}]}]}]}
    s = service([grid, {"sheets": SHEETS}])
    pivots = so.list_pivots(s, "S", tab="My Tab")["pivots"]
    assert pivots[0]["anchor"] == "'My Tab'!B1" and pivots[0]["source"] == "Data!A1:C3"


def test_table_requests():
    s = service(batch_reply={"addTable": {"table": {"tableId": "t1", "name": "N"}}})
    assert so.add_table(s, "S", "N", "Data!A1:C3")["tableId"] == "t1"
    assert sent(s)[0] == {"addTable": {"table": {"name": "N", "range": {
        "sheetId": 0, "startRowIndex": 0, "endRowIndex": 3, "startColumnIndex": 0, "endColumnIndex": 3}}}}
    s = service()
    so.update_table(s, "S", "t1", name="M")
    assert sent(s)[0] == {"updateTable": {"table": {"name": "M", "tableId": "t1"}, "fields": "name"}}
    with pytest.raises(ValueError):
        so.update_table(service(), "S", "t1")
    s = service()
    so.delete_table(s, "S", "t1")
    assert sent(s)[0] == {"deleteTable": {"tableId": "t1"}}


def test_metadata_location_forms():
    assert so.metadata_location(SHEETS, "spreadsheet") == {"spreadsheet": True}
    assert so.metadata_location(SHEETS, "sheet:My Tab") == {"sheetId": 7}
    assert so.metadata_location(SHEETS, "row:Data!5") == {"dimensionRange": {
        "sheetId": 0, "dimension": "ROWS", "startIndex": 4, "endIndex": 5}}
    assert so.metadata_location(SHEETS, "column:'My Tab'!C")["dimensionRange"]["dimension"] == "COLUMNS"
    with pytest.raises(ValueError):
        so.metadata_location(SHEETS, "row:Data!2:4")
    with pytest.raises(ValueError):
        so.metadata_location(SHEETS, "cell:A1")


def test_metadata_requests_and_search():
    assert so.create_metadata_request("k", "v") == {"createDeveloperMetadata": {"developerMetadata": {
        "metadataKey": "k", "visibility": "DOCUMENT", "location": {"spreadsheet": True}, "metadataValue": "v"}}}
    assert so.metadata_lookup(key="k", location_type="ROW") == {
        "developerMetadataLookup": {"metadataKey": "k", "locationType": "ROW"}}
    with pytest.raises(ValueError):
        so.metadata_lookup()
    s = service()
    s.spreadsheets.return_value.developerMetadata.return_value.search.return_value.execute.return_value = {
        "matchedDeveloperMetadata": [{"developerMetadata": {"metadataId": 1}}]}
    assert so.search_metadata(s, "S", so.metadata_lookup(key="k"))["metadata"] == [{"metadataId": 1}]
    s = service()
    so.update_metadata(s, "S", so.metadata_lookup(key="k"), value="v2")
    assert sent(s)[0]["updateDeveloperMetadata"]["fields"] == "metadataValue"
    s = service()
    so.delete_metadata(s, "S", so.metadata_lookup(metadata_id=4))
    assert sent(s)[0] == {"deleteDeveloperMetadata": {"dataFilter": {"developerMetadataLookup": {"metadataId": 4}}}}
