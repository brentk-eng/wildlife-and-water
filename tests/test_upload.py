"""Tests for the volume uploader. The Databricks client is mocked."""

from pathlib import Path
from typing import BinaryIO

import pytest
from databricks.sdk.errors import NotFound, ResourceAlreadyExists

from ingest.config import ConfigError, VolumeConfig, load_volume_config
from ingest.upload import (
    MAX_FILE_BYTES,
    UploadError,
    UploadResult,
    databricks_client,
    main,
    upload,
    volume_file_path,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE = REPO_ROOT / "fixtures" / "sample" / "plumbing_smoke.csv"
PARENT = "/Volumes/wildlife_water/ingest/landing/plumbing"
SAMPLE_REMOTE = f"{PARENT}/plumbing_smoke.csv"


@pytest.fixture(autouse=True)
def _clear_databricks_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "DATABRICKS_HOST",
        "DATABRICKS_TOKEN",
        "DATABRICKS_CATALOG",
        "DATABRICKS_SCHEMA",
        "DATABRICKS_VOLUME",
        "DATABRICKS_VOLUME_BASE_PATH",
    ):
        monkeypatch.delenv(name, raising=False)


class FakeFiles:
    """In-memory stand-in for WorkspaceClient.files."""

    def __init__(
        self,
        existing: set[str] | None = None,
        *,
        conflict_on_upload: bool = False,
        missing_volume: bool = False,
    ) -> None:
        self.existing = set(existing or ())
        self.conflict_on_upload = conflict_on_upload
        self.missing_volume = missing_volume
        self.uploads: list[tuple[str, bool, bytes]] = []
        self.attempted: list[str] = []
        self.directories: list[str] = []
        self.metadata_calls: list[str] = []

    def get_metadata(self, file_path: str) -> object:
        self.metadata_calls.append(file_path)
        if file_path not in self.existing:
            raise NotFound("not found")
        return object()

    def create_directory(self, directory_path: str) -> None:
        if self.missing_volume:
            raise NotFound("volume not found")
        self.directories.append(directory_path)

    def upload(
        self,
        file_path: str,
        contents: BinaryIO,
        *,
        overwrite: bool | None = None,
    ) -> None:
        self.attempted.append(file_path)
        data = contents.read()
        if self.missing_volume:
            raise NotFound("volume not found")
        if self.conflict_on_upload or (file_path in self.existing and not overwrite):
            raise ResourceAlreadyExists("exists")
        self.uploads.append((file_path, bool(overwrite), data))
        self.existing.add(file_path)


def _volume(base_path: str = "plumbing") -> VolumeConfig:
    return VolumeConfig(
        catalog="wildlife_water",
        schema="ingest",
        volume="landing",
        base_path=base_path,
    )


def _csv(
    directory: Path,
    name: str,
    payload: bytes = b"kind,message\ntest,hi\n",
) -> Path:
    path = directory / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return path


def test_shipped_volume_config_matches_the_documented_names() -> None:
    config = load_volume_config(environ={})

    assert config.catalog == "wildlife_water"
    assert config.schema == "ingest"
    assert config.volume == "landing"
    assert config.base_path == "plumbing"
    assert volume_file_path(config, "plumbing_smoke.csv") == SAMPLE_REMOTE


def test_env_override_replaces_names_and_blank_does_not() -> None:
    overridden = load_volume_config(
        environ={
            "DATABRICKS_CATALOG": "workspace",
            "DATABRICKS_SCHEMA": "default",
            "DATABRICKS_VOLUME": "landing",
            "DATABRICKS_VOLUME_BASE_PATH": "plumbing/smoke",
        }
    )
    assert overridden.catalog == "workspace"
    assert overridden.schema == "default"
    assert overridden.volume == "landing"
    assert overridden.base_path == "plumbing/smoke"
    assert volume_file_path(overridden, "plumbing_smoke.csv") == (
        "/Volumes/workspace/default/landing/plumbing/smoke/plumbing_smoke.csv"
    )

    blank = load_volume_config(
        environ={
            "DATABRICKS_CATALOG": "   ",
            "DATABRICKS_SCHEMA": "",
            "DATABRICKS_VOLUME": "\n",
            "DATABRICKS_VOLUME_BASE_PATH": " ",
        }
    )
    assert blank == VolumeConfig("wildlife_water", "ingest", "landing", "plumbing")


def test_hyphenated_catalog_name_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "volume.yml"
    path.write_text(
        "catalog: wildlife-water\n"
        "schema: ingest\n"
        "volume: landing\n"
        "base_path: plumbing\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="catalog"):
        load_volume_config(path, environ={})


def test_base_path_rejects_parent_segments(tmp_path: Path) -> None:
    path = tmp_path / "volume.yml"
    path.write_text(
        "catalog: wildlife_water\n"
        "schema: ingest\n"
        "volume: landing\n"
        "base_path: plumbing/../secret\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match=r"\.\."):
        load_volume_config(path, environ={})


def test_empty_base_path_is_the_volume_root(tmp_path: Path) -> None:
    path = tmp_path / "volume.yml"
    path.write_text(
        "catalog: wildlife_water\nschema: ingest\nvolume: landing\nbase_path:\n",
        encoding="utf-8",
    )
    config = load_volume_config(path, environ={})
    assert config.base_path == ""
    assert volume_file_path(config, "plumbing_smoke.csv") == (
        "/Volumes/wildlife_water/ingest/landing/plumbing_smoke.csv"
    )


def test_volume_path_rejects_parent_segments() -> None:
    with pytest.raises(ConfigError, match=r"\.\."):
        volume_file_path(_volume(), "../secret")


def test_uploads_a_missing_file(tmp_path: Path) -> None:
    payload = b"kind,message\ntest,hi\n"
    source = _csv(tmp_path, "plumbing_smoke.csv", payload)
    files = FakeFiles()

    results = upload(source, config=_volume(), files=files)

    assert results == (
        UploadResult(local_path=source, volume_path=SAMPLE_REMOTE, skipped=False),
    )
    assert files.uploads == [(SAMPLE_REMOTE, False, payload)]
    assert files.directories == [PARENT]


def test_skips_when_the_file_already_exists(tmp_path: Path) -> None:
    source = _csv(tmp_path, "plumbing_smoke.csv")
    files = FakeFiles(existing={SAMPLE_REMOTE})

    results = upload(source, config=_volume(), files=files)

    assert results[0].skipped is True
    assert results[0].volume_path == SAMPLE_REMOTE
    assert files.uploads == []
    assert files.directories == []
    assert files.attempted == []


def test_overwrite_replaces_an_existing_file(tmp_path: Path) -> None:
    payload = b"kind,message\ntest,new\n"
    source = _csv(tmp_path, "plumbing_smoke.csv", payload)
    files = FakeFiles(existing={SAMPLE_REMOTE})

    results = upload(source, config=_volume(), files=files, overwrite=True)

    assert results[0].skipped is False
    assert files.metadata_calls == []
    assert files.uploads == [(SAMPLE_REMOTE, True, payload)]
    assert files.directories == [PARENT]


def test_second_run_skips_without_uploading_again(tmp_path: Path) -> None:
    source = _csv(tmp_path, "plumbing_smoke.csv")
    files = FakeFiles()

    first = upload(source, config=_volume(), files=files)
    second = upload(source, config=_volume(), files=files)

    assert first[0].skipped is False
    assert second[0].skipped is True
    assert len(files.uploads) == 1
    assert files.uploads[0][1] is False


def test_second_overwrite_run_replaces_again(tmp_path: Path) -> None:
    source = _csv(tmp_path, "plumbing_smoke.csv")
    files = FakeFiles()

    upload(source, config=_volume(), files=files, overwrite=True)
    again = upload(source, config=_volume(), files=files, overwrite=True)

    assert again[0].skipped is False
    assert [item[1] for item in files.uploads] == [True, True]


def test_conflict_on_upload_counts_as_skipped(tmp_path: Path) -> None:
    source = _csv(tmp_path, "plumbing_smoke.csv")
    files = FakeFiles(conflict_on_upload=True)

    results = upload(source, config=_volume(), files=files)

    assert results[0].skipped is True
    assert files.attempted == [SAMPLE_REMOTE]
    assert files.uploads == []


def test_overwrite_conflict_is_raised(tmp_path: Path) -> None:
    source = _csv(tmp_path, "plumbing_smoke.csv")
    files = FakeFiles(conflict_on_upload=True)

    with pytest.raises(ResourceAlreadyExists):
        upload(source, config=_volume(), files=files, overwrite=True)


def test_directory_keeps_relative_paths_and_creates_each_folder_once(
    tmp_path: Path,
) -> None:
    root = tmp_path / "batch"
    _csv(root, "nested/one.csv", b"one\n")
    _csv(root, "nested/three.csv", b"three\n")
    _csv(root, "two.csv", b"two\n")
    files = FakeFiles()

    results = upload(root, config=_volume(), files=files)

    assert [item.volume_path for item in results] == [
        f"{PARENT}/nested/one.csv",
        f"{PARENT}/nested/three.csv",
        f"{PARENT}/two.csv",
    ]
    assert [item.skipped for item in results] == [False, False, False]
    assert files.directories == [f"{PARENT}/nested", PARENT]


def test_directory_skips_only_files_that_exist(tmp_path: Path) -> None:
    root = tmp_path / "batch"
    _csv(root, "keep.csv", b"keep\n")
    _csv(root, "new.csv", b"new\n")
    files = FakeFiles(existing={f"{PARENT}/keep.csv"})

    results = upload(root, config=_volume(), files=files)

    names = [(item.volume_path.rsplit("/", 1)[-1], item.skipped) for item in results]
    assert names == [("keep.csv", True), ("new.csv", False)]
    assert [item[0].rsplit("/", 1)[-1] for item in files.uploads] == ["new.csv"]


def test_volume_root_does_not_create_a_directory(tmp_path: Path) -> None:
    source = _csv(tmp_path, "plumbing_smoke.csv")
    files = FakeFiles()

    results = upload(source, config=_volume(""), files=files)

    assert results[0].volume_path == (
        "/Volumes/wildlife_water/ingest/landing/plumbing_smoke.csv"
    )
    assert files.directories == []


def test_missing_volume_names_the_path(tmp_path: Path) -> None:
    source = _csv(tmp_path, "plumbing_smoke.csv")
    files = FakeFiles(missing_volume=True)

    with pytest.raises(UploadError, match=PARENT):
        upload(source, config=_volume(), files=files)
    assert files.uploads == []


def test_rejects_a_file_over_the_small_file_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("ingest.upload.MAX_FILE_BYTES", 8)
    source = _csv(tmp_path, "big.csv", b"123456789")
    files = FakeFiles()

    with pytest.raises(UploadError, match="small files"):
        upload(source, config=_volume(), files=files)
    assert files.uploads == []
    assert MAX_FILE_BYTES == 5 * 1024 * 1024


def test_rejects_a_name_with_spaces(tmp_path: Path) -> None:
    source = _csv(tmp_path, "bad name.csv")
    files = FakeFiles()

    with pytest.raises(ConfigError, match="file path"):
        upload(source, config=_volume(), files=files)
    assert files.attempted == []


def test_missing_path_and_empty_directory(tmp_path: Path) -> None:
    with pytest.raises(UploadError, match="Path not found"):
        upload(tmp_path / "missing.csv", config=_volume(), files=FakeFiles())
    folder = tmp_path / "empty"
    folder.mkdir()
    with pytest.raises(UploadError, match="No files"):
        upload(folder, config=_volume(), files=FakeFiles())


def test_refuses_a_symlink_that_leaves_the_directory(tmp_path: Path) -> None:
    outside = _csv(tmp_path, "outside.csv", b"kind,message\ntest,nope\n")
    folder = tmp_path / "folder"
    folder.mkdir()
    (folder / "link.csv").symlink_to(outside)
    files = FakeFiles()

    with pytest.raises(UploadError, match="outside"):
        upload(folder, config=_volume(), files=files)
    assert files.uploads == []


def test_missing_host_and_token() -> None:
    with pytest.raises(UploadError, match="DATABRICKS_HOST") as both:
        databricks_client()
    assert "DATABRICKS_TOKEN" in str(both.value)


def test_missing_token_does_not_mention_the_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", "https://example.cloud.databricks.com")

    with pytest.raises(UploadError, match="DATABRICKS_TOKEN") as exc:
        databricks_client()

    message = str(exc.value)
    assert "DATABRICKS_HOST" not in message
    assert "example.cloud.databricks.com" not in message


def test_missing_host_does_not_include_the_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATABRICKS_TOKEN", "test-token")

    with pytest.raises(UploadError, match="DATABRICKS_HOST") as exc:
        databricks_client()

    message = str(exc.value)
    assert "DATABRICKS_TOKEN" not in message
    assert "test-token" not in message


def test_host_must_be_https_and_the_client_is_not_built(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", "dbc-123.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "test-token")

    def forbid(**_kwargs: object) -> None:
        raise AssertionError("client built")

    monkeypatch.setattr("ingest.upload.WorkspaceClient", forbid)
    with pytest.raises(
        UploadError, match=r"^DATABRICKS_HOST must start with https://$"
    ):
        databricks_client()


def test_client_receives_stripped_host_and_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, str] = {}

    class FakeClient:
        def __init__(self, **kwargs: str) -> None:
            seen.update(kwargs)

    monkeypatch.setattr("ingest.upload.WorkspaceClient", FakeClient)
    monkeypatch.setenv("DATABRICKS_HOST", "https://example.cloud.databricks.com/")
    monkeypatch.setenv("DATABRICKS_TOKEN", "  test-token  ")

    databricks_client()

    assert seen == {
        "host": "https://example.cloud.databricks.com",
        "token": "test-token",
    }


def test_main_missing_env_does_not_build_a_client(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def forbid(**_kwargs: object) -> None:
        raise AssertionError("client built")

    monkeypatch.setattr("ingest.upload.WorkspaceClient", forbid)
    source = _csv(tmp_path, "plumbing_smoke.csv")

    assert main([str(source)]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "DATABRICKS_HOST" in captured.err
    assert "DATABRICKS_TOKEN" in captured.err


def test_main_prints_the_path_and_not_the_credentials(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    class FakeClient:
        def __init__(self, **_kwargs: str) -> None:
            self.files = FakeFiles()

    monkeypatch.setattr("ingest.upload.WorkspaceClient", FakeClient)
    monkeypatch.setenv("DATABRICKS_HOST", "https://example.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "test-token")
    source = _csv(tmp_path, "note.csv", b"kind,message\ntest,hi\n")

    assert main([str(source)]) == 0

    captured = capsys.readouterr()
    assert captured.err == ""
    assert captured.out == (
        "uploaded /Volumes/wildlife_water/ingest/landing/plumbing/note.csv\n"
    )
    assert "test-token" not in captured.out
    assert "example.cloud.databricks.com" not in captured.out


def test_sample_fixture_is_marked_as_a_test_file() -> None:
    text = SAMPLE.read_text(encoding="utf-8")
    assert text.startswith("kind,message\n")
    assert "test" in text.lower()
    assert "not study data" in text.lower()


def test_plumbing_workflow_is_manual_and_does_not_print_secrets() -> None:
    text = (REPO_ROOT / ".github" / "workflows" / "plumbing.yml").read_text(
        encoding="utf-8"
    )
    assert "workflow_dispatch:" in text
    assert "schedule:" not in text
    assert "pull_request:" not in text
    assert "\n  push:" not in text and "\npush:" not in text
    assert "secrets.DATABRICKS_HOST" in text
    assert "secrets.DATABRICKS_TOKEN" in text
    assert "python -m ingest.upload fixtures/sample/plumbing_smoke.csv" in text
    assert "echo " not in text
    assert "dapi" not in text
