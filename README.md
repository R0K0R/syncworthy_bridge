# syncworthy_bridge

An emacs-collab bridge (protocol v0, JSON lines on stdio) for a
[Syncworthy](../syncworthy) server. It replaces the old Python Emacs bridge of Noteworthy.
Rust, `yrs`, `tokio`, `reqwest`. GPL-3.0-or-later.

Parts of the y-sync / OT code come from the author's own `TeXlyre_bridge` (also GPL-3.0-or-later).

## Use

```
syncworthy_bridge          # Emacs starts it and speaks emacs-collab on stdin/stdout
syncworthy_bridge --test   # PROTOCOL.md section 8 x-test-* against an in-process fake peer
```

`open.params`:

| key | meaning |
|---|---|
| `server` | `http://host:port` (`https://`, or `ws(s)://`, also accepted; a bare `host:port` means http) |
| `token` | optional access token. `credentials.token` wins when both are given |
| `name` | optional display name (default `$USER (Emacs)`) |
| `mirror_dir` | optional (default `~/collab/syncworthy/<host>-<port>/`) |
| `poll_secs` | optional tree poll interval, default 2 (files that changed recently are re-checked at the same rate, others at 4x) |

## How it maps onto Syncworthy

- **Files** (REST): `/api/tree` is polled; each file is fetched with `GET /api/file?raw=1` and an
  `If-None-Match` etag, so an unchanged file costs a 304. Text and binaries alike are written to the
  mirror byte for byte (capability `binary`). Changes become `file_event`. Rooms are joined only for
  attached files. A file somebody has a cursor in is re-checked within about half a second.
- **Attached files**: websocket `/yjs/<path>`, Y.Text `content`, y-sync over `yrs` (UTF-16 offsets
  converted to code points), the two-party sync and `ack` of PROTOCOL section 4. CRLF is normalised
  in the shared text on attach. Reconnect keeps the same Y.Doc, so a restart resyncs with state
  vectors and never duplicates text.
- **Presence / chat / cursors**: `/ws/doc?name=&id=&token=`. `welcome`, `user_joined`, `user_updated`,
  `user_left` become `peer` / `peer_left`; `cursor` (line, 1-based UTF-16 column, selection) is
  converted from and to code-point `pos` / `mark` using the attached text (or the mirror file for
  other files). `chat` both ways; the hub echoes your own message back, and the bridge forwards it.
- **File ops from Emacs**: `file create|rename|delete` go to `POST /api/file`, `/api/rename`,
  `/api/delete` (directories too, for rename and delete).
- **Safe working-tree sync** (PROTOCOL.md 6.1; capabilities `files`, `binary`, `upload`):
  - `file create|change` with `text` or `b64` (create of an existing path is a change). New text goes
    to `POST /api/file`; bytes go to `POST /api/upload` (multipart `files` + `directory`; the server
    replaces a file of the same name). A text change of an unattached file is applied through the
    Yjs room (`/yjs/<path>`: connect, diff onto Y.Text `content`, confirm with a SyncStep1 round trip,
    disconnect). `upload` is always advertised in `hello` (it comes before `open`); a server without
    `/api/upload` answers `file_failed`.
  - `base` (sha1 hex of what Emacs thinks the bridge has): a text change is rebased onto the room's
    current text (line-level diff, remote edit first on ties; a ring of the last 8 texts per path lets
    a stale base merge), answer `file_event change {sha1, merged}`; the merge is written to the mirror.
    Unknown base: `error conflict`. A binary change or `delete` with a `base` first fetches the current
    file and compares sha1: mismatch is `error conflict`, the mirror is left alone, and the service's
    version is written back (`file_event create {sha1}`) once the mirror path disappears (a delete
    conflict writes it back at once).
  - No clobber: a changed or deleted remote file is written into the mirror only if the mirror still
    has the base sha1 (symlinks never); otherwise `file_event change|delete {held:true}`.
  - Every create/change event carries `sha1`; polling does not echo our own writes.
  - `file restore {path}` writes the service's copy into the mirror (`file_event create {sha1}`).
  - `--test` also understands `x-test-remote-file {path, text|b64, op?:"delete"}`.
- **Auth**: the token goes out as `Authorization: Bearer` and `?access_token=` on every request and
  websocket. `?token=` on `/ws/doc` is the hub's client identity and is broadcast to everyone, so it
  is a random per-run value, never the secret. A 401/403 from the server gives `need_auth`; Emacs
  sends `open` again. A view-only token mirrors files and shows peers, but `attach` and `file`
  answer `error read_only` (the server would drop the writes).
- **Preview**: not offered. The hub's `preview` messages carry rendered SVG pages for the web editor,
  not a URL (`preview_log` goes to stderr).

## Tests

```
cargo test
python3 /path/to/emacs-collab.el/conformance/run.py --bridge "$PWD/target/debug/syncworthy_bridge"
python3 tests/live_files.py      # base/merge/held/conflict against a running server (see its header)
python3 tests/integration.py     # needs pycrdt + websockets and a Syncworthy checkout (SYNCWORTHY_SRC)
```

The integration test starts a real `python -m syncworthy serve` on a scratch project on 127.0.0.1
(also with auth tokens) and plays a browser with pycrdt. See the header of `tests/integration.py`.
