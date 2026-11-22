import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from gw.services import sheets_comments as sc

SHEETS = [{"properties": {"sheetId": 0, "title": "Data"}},
          {"properties": {"sheetId": 7, "title": "My Tab"}}]
ANCHOR_A = '{"type":"workbook-range","uid":0,"range":"111"}'
ANCHOR_B = '{"type":"workbook-range","uid":0,"range":"222"}'
ANCHOR_C = '{"type":"workbook-range","uid":0,"range":"333"}'


def spreadsheet_with_comments():
    return {
        "sheets": [
            {"properties": SHEETS[0]["properties"], "commentAnchors": [
                {"anchorId": ANCHOR_A, "range": {"sheetId": 0, "startRowIndex": 2, "endRowIndex": 3,
                                                 "startColumnIndex": 2, "endColumnIndex": 3}},
                # row deleted: zero-height range
                {"anchorId": ANCHOR_B, "range": {"sheetId": 0, "startRowIndex": 4, "endRowIndex": 4,
                                                 "startColumnIndex": 1, "endColumnIndex": 2}},
            ]},
            {"properties": SHEETS[1]["properties"], "commentAnchors": [
                {"anchorId": ANCHOR_C, "range": {"sheetId": 7, "startRowIndex": 0, "endRowIndex": 2,
                                                 "startColumnIndex": 0, "endColumnIndex": 2}},
            ]},
        ],
        "comments": [
            {"commentId": "c1", "anchorId": ANCHOR_A, "status": "OPEN", "plainTextQuote": "25",
             "headPost": {"postId": "c1", "content": "hi", "author": {"displayName": "A"},
                          "createTime": "t1"},
             "replies": [{"postId": "p2", "contentHtml": "ok &amp; <b>done</b>", "commentAction": "RESOLVE",
                          "author": {"displayName": "B"}, "createTime": "t2"}]},
            {"commentId": "c2", "anchorId": ANCHOR_B, "status": "RESOLVED",
             "headPost": {"postId": "c2", "content": "gone row"}},
            {"commentId": "c3", "anchorId": "missing", "status": "OPEN", "headPost": {"postId": "c3", "content": "lost"}},
        ],
    }


def sheets_service(get_result=None, batch_result=None):
    service = MagicMock()
    request = MagicMock()
    request.uri = "https://sheets.googleapis.com/v4/spreadsheets/S?fields=x&alt=json"
    request.execute.return_value = get_result or spreadsheet_with_comments()
    service.spreadsheets.return_value.get.return_value = request
    service.spreadsheets.return_value.batchUpdate.return_value.execute.return_value = (
        batch_result or {"replies": [{}], "commentUpdateState": "ALL_SAVED"}
    )
    return service, request


def test_anchor_location_cell_range_and_deleted():
    assert sc.anchor_location("Data", 0, {"startRowIndex": 2, "endRowIndex": 3,
                                          "startColumnIndex": 2, "endColumnIndex": 3}) == {
        "tab": "Data", "gid": 0, "cell": "C3", "a1": "Data!C3"}
    loc = sc.anchor_location("My Tab", 7, {"startRowIndex": 0, "endRowIndex": 2,
                                           "startColumnIndex": 0, "endColumnIndex": 2})
    assert loc["a1"] == "'My Tab'!A1:B2"
    gone = sc.anchor_location("Data", 0, {"startRowIndex": 4, "endRowIndex": 4,
                                          "startColumnIndex": 1, "endColumnIndex": 2})
    assert gone["gone"] == "row" and gone["cell"] == "B5"
    col = sc.anchor_location("Data", 0, {"startRowIndex": 4, "endRowIndex": 5,
                                         "startColumnIndex": 3, "endColumnIndex": 3})
    assert col["gone"] == "column" and col["cell"] == "D5"
    assert "row deleted" in sc.describe_location(gone)
    assert sc.describe_location(None).startswith("no anchor")


def test_get_appends_comments_view_mode_to_uri():
    service, request = sheets_service()
    sc.get_with_comments(service, "S", "comments")
    assert request.uri.endswith("&commentsViewMode=COMMENTS_VIEW_MODE_INCLUDED")
    service.spreadsheets.return_value.get.assert_called_once_with(spreadsheetId="S", fields="comments")


def test_where_tallies_cells_deleted_and_lost():
    service, _ = sheets_service()
    result = sc.where(service, "S")
    assert (result["threads"], result["cell"], result["deleted_row_or_column"], result["no_anchor_or_lost"]) == (3, 1, 1, 1)
    assert [c["where"] for c in result["comments"]][:2] == ["Data!C3", "Data!B5 (row deleted)"]


def test_list_summarizes_threads_and_filters_open():
    service, _ = sheets_service()
    result = sc.list_comments(service, "S", open_only=True)
    assert [c["commentId"] for c in result["comments"]] == ["c1", "c3"]
    reply = result["comments"][0]["replies"][0]
    assert reply == {"postId": "p2", "author": "B", "content": "ok & done", "created": "t2", "action": "RESOLVE"}
    assert result["comments"][0]["quote"] == "25"


def test_request_builders_match_discovery_shapes():
    assert sc.insert_comment_request(7, 4, 1, "x", "a@b.c") == {"insertComment": {
        "coordinate": {"sheetId": 7, "rowIndex": 4, "columnIndex": 1}, "content": "x",
        "assigneeEmailAddress": "a@b.c"}}
    assert sc.add_reply_request("c", "hello") == {"addCommentReply": {"commentId": "c", "post": {"content": "hello"}}}
    assert sc.add_reply_request("c", action="RESOLVE") == {
        "addCommentReply": {"commentId": "c", "post": {"commentAction": "RESOLVE"}}}
    assert sc.update_post_request("c", "p", "t") == {"updateCommentPost": {"commentId": "c", "postId": "p", "content": "t"}}
    assert sc.delete_comment_request("c") == {"deleteComment": {"commentId": "c"}}
    assert sc.delete_reply_request("c", "p") == {"deleteCommentReply": {"commentId": "c", "postId": "p"}}
    with pytest.raises(ValueError):
        sc.add_reply_request("c")
    with pytest.raises(ValueError):
        sc.add_reply_request("c", "x", action="CLOSE")


def test_insert_comment_resolves_quoted_tab_cell():
    service, request = sheets_service(
        batch_result={"replies": [{"insertComment": {"commentThread": {
            "commentId": "new", "anchorId": ANCHOR_A, "status": "OPEN", "headPost": {"postId": "new"}}}}],
            "commentUpdateState": "ALL_SAVED"})
    request.execute.return_value = {"sheets": SHEETS}
    out = sc.insert_comment(service, "S", "'My Tab'!B5", "note")
    body = service.spreadsheets.return_value.batchUpdate.call_args.kwargs["body"]
    assert body == {"requests": [sc.insert_comment_request(7, 4, 1, "note")]}
    assert out["cell"] == "'My Tab'!B5" and out["commentId"] == "new"


def test_insert_comment_rejects_ranges_and_dry_run_sends_nothing():
    service, request = sheets_service()
    request.execute.return_value = {"sheets": SHEETS}
    with pytest.raises(ValueError):
        sc.insert_comment(service, "S", "Data!A1:B2", "x")
    out = sc.insert_comment(service, "S", "B2", "x", dry_run=True)
    assert out["cell"] == "Data!B2" and out["dry_run"]
    service.spreadsheets.return_value.batchUpdate.assert_not_called()


def test_batch_update_raises_when_comment_update_failed():
    service, _ = sheets_service(batch_result={"commentUpdateState": "ALL_FAILED_UNKNOWN_REASON"})
    with pytest.raises(RuntimeError):
        sc.delete_comment(service, "S", "c1")


def test_edit_defaults_to_head_post():
    service, _ = sheets_service()
    out = sc.edit_post(service, "S", "c1", "new text")
    body = service.spreadsheets.return_value.batchUpdate.call_args.kwargs["body"]
    assert body["requests"] == [sc.update_post_request("c1", "c1", "new text")]
    assert out["postId"] == "c1"


def test_drive_comments_placed_by_anchor_string():
    sheets, _ = sheets_service()
    drive = MagicMock()
    drive.comments.return_value.list.return_value.execute.return_value = {"comments": [
        {"id": "d1", "anchor": ANCHOR_C, "content": "x", "replies": [{"id": "r"}]},
        {"id": "d2", "content": "no anchor"},
    ]}
    out = sc.where_drive_comments(drive, sheets, "S")
    assert [c["where"] for c in out["comments"]] == ["'My Tab'!A1:B2", "no anchor (unanchored, or its tab was deleted)"]
    assert out["comments"][0]["replies"] == 1


def test_comments_create_with_cell_refuses_non_sheets(capsys):
    from gw.cli import sheets_comments as cli
    drive = MagicMock()
    drive.files.return_value.get.return_value.execute.return_value = {"mimeType": "application/vnd.google-apps.document"}
    args = SimpleNamespace(file_id="D", cell="A1", content="x", quoted_text="", dry_run=False)
    with patch.object(cli, "get_service", return_value=drive), pytest.raises(SystemExit):
        cli.cmd_create_on_cell(args)
    assert "only applies to Google Sheets" in json.loads(capsys.readouterr().err)["error"]
