# gw — Google Workspace CLI

A command-line tool for interacting with Google Workspace: Gmail, Drive, Docs, Sheets, Calendar, Forms, Slides.

Originally forked from [taylorwilsdon/google_workspace_mcp](https://github.com/taylorwilsdon/google_workspace_mcp), rebuilt as a pure CLI.

## Install

Requires Python 3.10+, [uv](https://docs.astral.sh/uv/) and your own Google Cloud OAuth client (set up below). Runs on macOS and Linux.

```bash
# Clone and create a shell wrapper
git clone https://github.com/seahyc/gw-cli.git ~/gw-cli

# Create the wrapper script
mkdir -p ~/.local/bin
cat > ~/.local/bin/gw << 'EOF'
#!/bin/bash
exec uv run --project "$HOME/gw-cli" python -m gw "$@"
EOF
chmod +x ~/.local/bin/gw
```

Ensure `~/.local/bin` is in your `PATH`.

## Google Cloud Project Setup

You need a GCP project with OAuth credentials. One-time setup:

1. Go to [Google Cloud Console](https://console.cloud.google.com/) and create a project (or use an existing one)
2. Enable the APIs you need:
   - [Gmail API](https://console.cloud.google.com/apis/library/gmail.googleapis.com)
   - [Google Drive API](https://console.cloud.google.com/apis/library/drive.googleapis.com)
   - [Google Docs API](https://console.cloud.google.com/apis/library/docs.googleapis.com)
   - [Google Sheets API](https://console.cloud.google.com/apis/library/sheets.googleapis.com)
   - [Google Calendar API](https://console.cloud.google.com/apis/library/calendar-json.googleapis.com)
   - [Google Forms API](https://console.cloud.google.com/apis/library/forms.googleapis.com)
   - [Google Slides API](https://console.cloud.google.com/apis/library/slides.googleapis.com)
   - [Drive Activity API](https://console.cloud.google.com/apis/library/driveactivity.googleapis.com) (`gw drive activity`)
   - [People API](https://console.cloud.google.com/apis/library/people.googleapis.com) (`gw contacts`)
   - [Google Tasks API](https://console.cloud.google.com/apis/library/tasks.googleapis.com) (`gw tasks`)
3. Go to **APIs & Services > Credentials > Create Credentials > OAuth client ID**
4. Choose **Desktop app** as the application type
5. Copy the **Client ID** and **Client Secret**

## Authentication

Set your OAuth credentials as environment variables:

```bash
export GOOGLE_OAUTH_CLIENT_ID="your-client-id"
export GOOGLE_OAUTH_CLIENT_SECRET="your-client-secret"
```

Then authenticate:

```bash
gw auth login
```

This opens a browser for Google OAuth consent and stores credentials in the system keyring (macOS Keychain, or a Secret Service provider such as GNOME Keyring on Linux). After login, the env vars are no longer needed — credentials are refreshed automatically.

To check status or re-authenticate:

```bash
gw auth status    # Check current auth state
gw auth login     # Re-authenticate (e.g., after token revocation)
gw auth logout    # Remove stored credentials
```

### Machines without a keyring

On a headless server or in a scheduled job, keep the credentials in a file that only you can read (permissions 0600) instead:

```bash
gw auth login --credential-file ~/.config/gw/credentials.json --print-url
export GW_CREDENTIALS_FILE=~/.config/gw/credentials.json
```

With a credentials file, `GW_READONLY=1` asks Google for read-only Drive, Sheets and Docs access only, which is a safer way to hand it to an agent.

## Using it from an agent

[`skill/SKILL.md`](skill/SKILL.md) is a ready-made skill file that tells a coding agent how to use `gw`. Copy or link the `skill` folder into your agent's skills folder.

## Usage

```bash
gw <service> <action> [args]
```

All output is JSON.

### Raw Google API passthrough

`gw` also provides a raw API layer for full Google Discovery API coverage. Use
the native `gw` commands for the curated workflows below, and use `gw api` for
services or methods that are not implemented natively:

```bash
# Explicit passthrough
gw api drive files list --params '{"pageSize": 10}'
gw api schema drive.files.list
gw api sheets spreadsheets values get --params '{"spreadsheetId": "...", "range": "Sheet1!A1:D10"}'
gw api people people get --params '{"resourceName": "people/me", "personFields": "names,emailAddresses"}'

# Transparent passthrough for commands gw does not implement natively
gw drive files list --params '{"pageSize": 10}'
gw people people get --params '{"resourceName": "people/me", "personFields": "names,emailAddresses"}'
```

`gw gws ...` remains available as a compatibility alias, but `gw api ...` is the
public interface.

If `GOOGLE_WORKSPACE_CLI_CLIENT_ID` / `GOOGLE_WORKSPACE_CLI_CLIENT_SECRET` are
not set, `gw` maps its existing `GOOGLE_OAUTH_CLIENT_ID` /
`GOOGLE_OAUTH_CLIENT_SECRET` values for raw API child commands.

### Services

| Service | Description |
|---------|-------------|
| `gmail` | Search, read, draft, send emails; history, Pub/Sub watch, import/insert, settings (send-as, vacation, forwarding, IMAP/POP, delegates) |
| `drive` | Search, read, upload, share files; activity (who changed what), change feed, push channels |
| `docs` | Read, edit, insert content in documents |
| `sheets` | Read, write, format spreadsheets; comments pinned to cells, charts, pivot tables, tables, developer metadata |
| `calendar` | List, create, modify events; free/busy, calendar list, sharing (ACL), recurring instances, push channels |
| `forms` | Create forms, read responses |
| `slides` | Create, read, batch-update presentations |
| `comments` | Comments on Docs/Sheets/Slides (Sheets: `--cell` pins to a cell, `where` maps comments to cells) |
| `contacts` | Google Contacts (People API): list, search, create, update, delete, other contacts |
| `tasks` | Google Tasks: task lists and tasks |
| `auth` | Login, logout, status |

Commands that need a scope your stored token was not granted fail with a message
naming the scope; run `gw auth login` again to grant it. Scopes added in Nov 2026:
`drive.activity.readonly`, `gmail.settings.sharing`, `contacts`,
`contacts.other.readonly`, `tasks`.

### Examples

```bash
# Search Gmail
gw gmail search "from:boss subject:review"

# Read a Google Sheet
gw sheets read SPREADSHEET_ID --range "'Sheet 1'!A1:D10"

# Upload a file to Drive
gw drive upload ./report.pdf --name "Q1 Report"

# Create a calendar event
gw calendar create-event --summary "Team sync" --start 2026-04-01T10:00:00 --end 2026-04-01T11:00:00

# Comments on a Google Sheet: pin one to a cell, then see where every thread sits
gw sheets comments insert SPREADSHEET_ID --cell "'Q4 Plan'!B5" --content "Source?"
gw sheets comments where SPREADSHEET_ID      # 'Tab'!A1 per thread; flags deleted rows/columns
gw sheets comments resolve SPREADSHEET_ID --comment-id COMMENT_ID

# Who changed a file (or anything in a folder) this month
gw drive activity FILE_ID --since 2026-11-01 --action EDIT COMMENT PERMISSION_CHANGE
gw drive activity FOLDER_ID --folder

# Free/busy and recurring-event occurrences
gw calendar freebusy --time-min 2026-11-24 --time-max 2026-11-25 --calendars primary a@example.com
gw calendar instances RECURRING_EVENT_ID

# Gmail changes since a checkpoint
gw gmail history                         # prints the current historyId
gw gmail history --start-history-id 4631568 --types messageAdded

# Get help for any command
gw gmail send --help
```

## License

MIT
