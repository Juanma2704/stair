"""Files: upload, download, list, delete. Size and SHA-256 are computed here (PD4); the bytes
never enter the core."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class FileInfo:
    path: str
    version: str
    size: int
    sha256: str
    content_type: str
    is_delete_marker: bool
    created_at: str
    archived_at: str | None

    @classmethod
    def _from_json(cls, entry: dict[str, Any]) -> FileInfo:
        return cls(
            entry["path"],
            entry["version"],
            entry["size"],
            entry["sha256"],
            entry["content_type"],
            entry["is_delete_marker"],
            entry["created_at"],
            entry["archived_at"],
        )


@dataclass(frozen=True)
class FileList:
    """One page: the files, the folder paths under the prefix, and the next page's cursor."""

    files: list[FileInfo]
    folders: list[str]
    next_cursor: str | None

    @classmethod
    def _from_done(cls, done: Any) -> FileList:
        page = json.loads(done.body)
        entries = page["entries"]
        return cls(
            [FileInfo._from_json(entry) for entry in entries if entry["type"] == "file"],
            [entry["path"] for entry in entries if entry["type"] == "folder"],
            page["next_cursor"],
        )


def _upload(session: Any, path: str, data: bytes, content_type: str) -> Any:
    return session.upload(path, len(data), content_type, hashlib.sha256(data).hexdigest())


def _uploaded(done: Any) -> FileInfo:
    return FileInfo._from_json(json.loads(done.body))


class Files:
    def __init__(self, session: Any, driver: Any) -> None:
        self._session = session
        self._driver = driver

    def upload(
        self, path: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> FileInfo:
        operation = _upload(self._session, path, data, content_type)
        done, _ = self._driver.run(operation, "upload", payload=data)
        return _uploaded(done)

    def download(self, path: str) -> bytes:
        _, kept = self._driver.run(self._session.download(path), "download")
        return kept

    def list(
        self, prefix: str = "", *, cursor: str | None = None, limit: int | None = None
    ) -> FileList:
        done, _ = self._driver.run(self._session.list_files(prefix, cursor, limit), "list_files")
        return FileList._from_done(done)

    def delete(self, path: str) -> None:
        self._driver.run(self._session.delete_file(path), "delete_file")


class AsyncFiles:
    def __init__(self, session: Any, driver: Any) -> None:
        self._session = session
        self._driver = driver

    async def upload(
        self, path: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> FileInfo:
        operation = _upload(self._session, path, data, content_type)
        done, _ = await self._driver.run(operation, "upload", payload=data)
        return _uploaded(done)

    async def download(self, path: str) -> bytes:
        _, kept = await self._driver.run(self._session.download(path), "download")
        return kept

    async def list(
        self, prefix: str = "", *, cursor: str | None = None, limit: int | None = None
    ) -> FileList:
        operation = self._session.list_files(prefix, cursor, limit)
        done, _ = await self._driver.run(operation, "list_files")
        return FileList._from_done(done)

    async def delete(self, path: str) -> None:
        await self._driver.run(self._session.delete_file(path), "delete_file")
