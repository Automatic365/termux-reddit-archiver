# reddit-archive for Termux

Version 1.12.2. Archive supported media from public Reddit posts using Live Reddit,
Arctic Shift, and PullPush. Every available source is queried independently;
posts are merged by ID, preferring live metadata. No source guarantees complete
history. Public listing limits, access restrictions, archive lag, deleted media,
and unsupported links can leave gaps.

## Update and run

For existing installations:

```sh
reddit-archive --update
reddit-archive --version
reddit-archive Example
```

For a username beginning in a single hyphen, use the normal command, e.g.
`reddit-archive -example-`. For names beginning with two hyphens use
`reddit-archive u/--example` or `reddit-archive -- --example`.

| Option | Purpose |
| --- | --- |
| `--refresh` | Scan the archive sources from scratch; preserve cached posts, manifests, and files. |
| `--retry-failed` | Reopen exhausted media attempts; preserve successful and duplicate records. |
| `--check-local` | Read-only local manifest/file inspection; no network. |
| `--restore-missing` | Retry missing/empty files for archived records that match current media candidates. |
| `--diagnose` | Reconcile source responses in memory and report coverage without writing files or downloading media. |
| `--max-posts N` | Select the newest N media-bearing posts from the reconciled cache and limited scans; does not advance archive checkpoints. |
| `--no-dedup` | Skip existing exact/visual duplicate removal. |

For missing local files, start with `reddit-archive Example --check-local`.
Normal runs report missing archived records separately and do not download them
unless `--restore-missing` is explicitly supplied. Verification checks the recorded
filename and nonzero size, not content hashes; it does not search other folders.
Failed restoration keeps prior archive details. Files no longer available at the
source cannot be restored. Manifest aliases referring to one physical file are
coalesced without deleting the file.

For missing content, start with `reddit-archive Example --diagnose --refresh`,
then use `reddit-archive Example --refresh --retry-failed` if needed. Full archive
scans can be slow. Version 1.12.1 resets the old PullPush cursor once to use
inclusive date boundaries with boundary ID exclusions; cached posts and media
are retained. If the API ignores the requested filters, coverage is reported
as incomplete rather than guessed complete. Diagnostic counts reflect this run, not each source's
entire historical catalogue. Exit code 4 means at least one metadata source
failed; available results are still processed. An empty successful response
does not prove a user has no posts.

Confirmed HTTP 404/410 responses across all candidate URLs consume one retry
attempt per run (two attempts total); a different URL or `--retry-failed`
reopens the item. Connection failures and unclassified errors remain retryable.
Live Reddit may block anonymous JSON requests. The script does not bypass access
restrictions. Media that is no longer available cannot be recovered by retrying.
No new dependencies were added; existing video and deduplication paths still
require the relevant Termux tools (ffmpeg/ffprobe, yt-dlp).

## Tests

```sh
python -m unittest -v
```

Tests use mocked responses and temporary directories. Live-source probes are
environment-dependent and are not part of the offline suite.
