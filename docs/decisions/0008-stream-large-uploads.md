# 0008. Stream large uploads

## Status

Accepted

## Context

`ingest/upload.py` refused any file over 5 MiB. That cap was a constant in
the module, sized for the plumbing sample. A GBIF backfill zip is one
region and one taxon for the whole year range, and the largest of those
zips is far past 5 MiB. The bronze notebook reads those zips from the
volume, so the zip has to get there.

The upload still runs on Databricks Free Edition with a personal access
token. There is no cluster and no DBFS root. The Databricks SDK this
project already requires, `databricks-sdk` 0.72 or newer, streams a file
through `WorkspaceClient.files.upload`. A file under the SDK's own
threshold goes in one request. A larger file is sent in parts. Both use
the Files API with the same host and token as a small upload. A single
request accepts up to 5 GiB, which is enough when a multipart session is
not offered.

## Decision

The size cap moves to `max_file_bytes` in `ingest/volume.yml`. The shipped
value is 5 GiB (5368709120 bytes). That is the Files API single-request
ceiling, and it sits above a GBIF backfill zip.
`DATABRICKS_VOLUME_MAX_FILE_BYTES` overrides it when the variable is
non-empty. A blank variable keeps the file. A file over the cap stops the
run. The error names the limit and the override.

The uploader opens the local file and passes that stream to
`files.upload`. The SDK reads the stream from disk. An existing file is
still left in place unless `--overwrite` is set. A file of at least 8 MiB
prints its size before the transfer starts.

## Consequences

- `python -m ingest.upload` can send `data/gbif`, including a full
  backfill zip, to the volume.
- The unit tests still mock the client. They check that the cap comes
  from config, that a big file is handed over as an open stream, and that
  a file already in the volume is skipped.
- Raising the cap above 5 GiB asks the SDK for a multipart upload. A file
  the Files API will not accept still fails at upload time.
- This does not create a table and does not run the bronze notebook.
