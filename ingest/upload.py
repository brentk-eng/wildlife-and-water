"""Upload local files to a Unity Catalog volume.

The volume location comes from ``ingest/volume.yml`` (see
``load_volume_config``). Authentication comes from ``DATABRICKS_HOST`` and
``DATABRICKS_TOKEN``. The default is to leave a file that is already at the
destination; pass ``overwrite=True`` to replace it. Both modes are safe to
run again.

The Databricks SDK overwrites an existing file when ``overwrite`` is omitted.
This module always passes the flag. A file over ``max_file_bytes`` in the
volume config is refused. The open file is passed to ``files.upload``, which
streams it and sends a large file in parts.
"""

import argparse
import os
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Protocol

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, ResourceConflict

from ingest.config import (
    ConfigError,
    VolumeConfig,
    load_volume_config,
    relative_volume_parts,
)

# Print a size line once a transfer is large enough to take a while.
_LARGE_FILE_NOTICE_BYTES = 8 * 1024 * 1024
_MIB = 1024 * 1024
_GIB = 1024 * _MIB

# /Volumes/<catalog>/<schema>/<volume> has this many slashes. A file sitting
# on that root has no extra directory to create.
_VOLUME_ROOT_SLASHES = 4


class UploadError(RuntimeError):
    """A local file could not be uploaded."""


class VolumeFiles(Protocol):
    """The slice of the SDK Files API this module calls."""

    def get_metadata(self, file_path: str) -> object: ...

    def create_directory(self, directory_path: str) -> object: ...

    def upload(
        self,
        file_path: str,
        contents: BinaryIO,
        *,
        overwrite: bool | None = None,
    ) -> object: ...


@dataclass(frozen=True)
class UploadResult:
    local_path: Path
    volume_path: str
    skipped: bool


def volume_file_path(config: VolumeConfig, relative: str) -> str:
    """Build ``/Volumes/<catalog>/<schema>/<volume>/<base_path>/<relative>``."""
    parts = relative_volume_parts(relative, "file path")
    base = (
        relative_volume_parts(config.base_path, "base_path") if config.base_path else ()
    )
    pieces = [config.catalog, config.schema, config.volume, *base, *parts]
    return "/Volumes/" + "/".join(pieces)


def databricks_client(environ: Mapping[str, str] | None = None) -> WorkspaceClient:
    """Build a workspace client from ``DATABRICKS_HOST`` and ``DATABRICKS_TOKEN``.

    Raises ``UploadError`` before talking to Databricks when either variable
    is missing. The values are not included in the error.
    """
    env = os.environ if environ is None else environ
    missing = [
        name
        for name in ("DATABRICKS_HOST", "DATABRICKS_TOKEN")
        if env.get(name, "").strip() == ""
    ]
    if missing:
        raise UploadError(
            "Missing environment variable(s): "
            + ", ".join(missing)
            + ". See .env.example."
        )
    host = env["DATABRICKS_HOST"].strip().rstrip("/")
    token = env["DATABRICKS_TOKEN"].strip()
    if not host.startswith("https://"):
        raise UploadError("DATABRICKS_HOST must start with https://")
    return WorkspaceClient(host=host, token=token)


def upload(
    source: Path | str,
    *,
    config: VolumeConfig,
    files: VolumeFiles,
    overwrite: bool = False,
) -> tuple[UploadResult, ...]:
    """Upload ``source`` if it is a file, or each file under it if a directory.

    With ``overwrite=False`` (the default), a path that is already in the
    volume is left unchanged and reported as skipped. The run still succeeds.
    With ``overwrite=True``, each file is uploaded again and replaces the
    remote copy. A second run of either mode succeeds.
    """
    planned = [
        (local_path, volume_file_path(config, relative))
        for local_path, relative in _local_files(Path(source))
    ]
    for local_path, _remote in planned:
        _check_size(local_path, config.max_file_bytes)

    created: set[str] = set()
    results: list[UploadResult] = []
    for local_path, remote in planned:
        if not overwrite and _file_exists(files, remote):
            results.append(
                UploadResult(local_path=local_path, volume_path=remote, skipped=True)
            )
            continue
        parent = _parent_directory(remote)
        if parent is not None and parent not in created:
            _create_directory(files, parent)
            created.add(parent)
        _note_large_file(local_path, remote)
        if _put_file(files, local_path, remote, overwrite=overwrite):
            results.append(
                UploadResult(local_path=local_path, volume_path=remote, skipped=False)
            )
        else:
            # The file appeared between the exists check and the upload.
            results.append(
                UploadResult(local_path=local_path, volume_path=remote, skipped=True)
            )
    return tuple(results)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for ``python -m ingest.upload``."""
    parser = argparse.ArgumentParser(
        description=(
            "Upload a local file or directory to the Unity Catalog volume "
            "in ingest/volume.yml."
        )
    )
    parser.add_argument(
        "source",
        type=Path,
        help="Local file or directory to upload.",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Volume YAML. Defaults to ingest/volume.yml.",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help=(
            "Replace a file that is already in the volume. "
            "Without this flag, an existing file is left as it is."
        ),
    )
    args = parser.parse_args(argv)
    try:
        config = load_volume_config(args.config)
        client = databricks_client()
        results = upload(
            args.source,
            config=config,
            files=client.files,
            overwrite=args.overwrite,
        )
    except (ConfigError, UploadError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    for result in results:
        status = "skipped" if result.skipped else "uploaded"
        print(f"{status} {result.volume_path}")
    return 0


def _local_files(source: Path) -> list[tuple[Path, str]]:
    if not source.exists():
        raise UploadError(f"Path not found: {source}")
    if source.is_file():
        return [(source, source.name)]
    if not source.is_dir():
        raise UploadError(f"Not a file or directory: {source}")

    root = source.resolve()
    found: list[tuple[Path, str]] = []
    for path in source.rglob("*"):
        if not path.is_file():
            continue
        if not path.resolve().is_relative_to(root):
            raise UploadError(
                f"Refusing to upload {path}: it resolves outside {source}"
            )
        found.append((path, path.relative_to(source).as_posix()))
    if not found:
        raise UploadError(f"No files to upload in {source}")
    found.sort(key=lambda item: item[1])
    return found


def _check_size(path: Path, limit: int) -> None:
    size = path.stat().st_size
    if size > limit:
        raise UploadError(
            f"{path} is {size} bytes ({_format_bytes(size)}). "
            f"The limit is {limit} bytes ({_format_bytes(limit)}), "
            "from max_file_bytes in ingest/volume.yml. "
            "Set DATABRICKS_VOLUME_MAX_FILE_BYTES to raise it."
        )


def _note_large_file(path: Path, remote: str) -> None:
    size = path.stat().st_size
    if size < _LARGE_FILE_NOTICE_BYTES:
        return
    print(f"uploading {_format_bytes(size)} to {remote}", flush=True)


def _format_bytes(size: int) -> str:
    if size >= _GIB:
        amount, unit = size / _GIB, "GiB"
    elif size >= _MIB:
        amount, unit = size / _MIB, "MiB"
    else:
        return f"{size} bytes"
    text = f"{amount:.1f}"
    if text.endswith(".0"):
        text = text[:-2]
    return f"{text} {unit}"


def _file_exists(files: VolumeFiles, volume_path: str) -> bool:
    try:
        files.get_metadata(volume_path)
    except NotFound:
        return False
    return True


def _parent_directory(volume_path: str) -> str | None:
    parent = volume_path.rsplit("/", 1)[0]
    if parent.count("/") <= _VOLUME_ROOT_SLASHES:
        return None
    return parent


def _create_directory(files: VolumeFiles, directory: str) -> None:
    try:
        # Idempotent on the server: an existing directory is a success.
        files.create_directory(directory)
    except NotFound as exc:
        raise _missing_volume(directory) from exc


def _put_file(
    files: VolumeFiles,
    local_path: Path,
    remote_path: str,
    *,
    overwrite: bool,
) -> bool:
    """Upload one file. Return False when a skipped path already exists.

    The open file is handed to the SDK as a stream. ``files.upload`` reads
    it from disk, in one request or in parts.
    """
    try:
        with local_path.open("rb") as contents:
            files.upload(remote_path, contents, overwrite=overwrite)
    except ResourceConflict:
        if overwrite:
            raise
        return False
    except NotFound as exc:
        raise _missing_volume(remote_path) from exc
    return True


def _missing_volume(path: str) -> UploadError:
    return UploadError(
        f"Databricks could not find {path}. Create the catalog, schema, and "
        "volume named in ingest/volume.yml before uploading."
    )


if __name__ == "__main__":
    raise SystemExit(main())
