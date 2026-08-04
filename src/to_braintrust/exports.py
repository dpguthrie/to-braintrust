from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from importlib import import_module, util
from pathlib import Path
from typing import Any

from to_braintrust.models import START_CURSOR, Page

PARQUET_CURSOR_PREFIX = "parquet"
PARQUET_DATASET_CURSOR_PREFIX = "parquet-set"


def parquet_available() -> bool:
    return util.find_spec("pyarrow") is not None


async def parquet_pages(
    path: Path,
    *,
    cursor: str | None,
    page_size: int,
) -> AsyncIterator[Page]:
    """Read a Parquet file in bounded, resumable pages.

    The cursor names a row group and row offset rather than a byte position, so
    it remains stable across retries without loading the complete file.
    """
    parquet = _parquet_module()
    parquet_file = await asyncio.to_thread(parquet.ParquetFile, path)
    row_group, offset = _decode_parquet_cursor(cursor)
    number = 1
    total = parquet_file.metadata.num_rows
    row_groups = parquet_file.metadata.num_row_groups

    while row_group < row_groups:
        table = await asyncio.to_thread(parquet_file.read_row_group, row_group)
        rows_in_group = table.num_rows
        while offset < rows_in_group:
            stop = min(offset + page_size, rows_in_group)
            rows = table.slice(offset, stop - offset).to_pylist()
            if stop < rows_in_group:
                next_cursor = _encode_parquet_cursor(row_group, stop)
            else:
                next_cursor = _next_nonempty_cursor(parquet_file, row_group + 1)
            yield Page(
                _encode_parquet_cursor(row_group, offset),
                next_cursor,
                rows,
                number,
                total,
                source_count=len(rows),
            )
            number += 1
            offset = stop
        row_group += 1
        offset = 0


async def parquet_dataset_pages(
    paths: list[Path],
    *,
    cursor: str | None,
    page_size: int,
) -> AsyncIterator[Page]:
    """Read an ordered collection of Parquet files with one resumable cursor."""
    file_index, parquet_cursor = _decode_parquet_dataset_cursor(cursor)
    number = 1
    for index in range(file_index, len(paths)):
        current = parquet_cursor if index == file_index else None
        async for page in parquet_pages(paths[index], cursor=current, page_size=page_size):
            next_cursor = (
                _encode_parquet_dataset_cursor(index, page.next_cursor)
                if page.next_cursor
                else _encode_parquet_dataset_cursor(index + 1, None)
                if index + 1 < len(paths)
                else None
            )
            yield Page(
                _encode_parquet_dataset_cursor(index, page.cursor),
                next_cursor,
                page.items,
                number,
                source_count=page.count,
            )
            number += 1
        parquet_cursor = None


def _next_nonempty_cursor(parquet_file: Any, row_group: int) -> str | None:
    while row_group < parquet_file.metadata.num_row_groups:
        if parquet_file.metadata.row_group(row_group).num_rows:
            return _encode_parquet_cursor(row_group, 0)
        row_group += 1
    return None


def _encode_parquet_cursor(row_group: int, offset: int) -> str:
    return f"{PARQUET_CURSOR_PREFIX}:{row_group}:{offset}"


def _decode_parquet_cursor(cursor: str | None) -> tuple[int, int]:
    if cursor in {None, START_CURSOR}:
        return 0, 0
    try:
        prefix, row_group, offset = str(cursor).split(":", 2)
        if prefix != PARQUET_CURSOR_PREFIX:
            raise ValueError
        decoded = int(row_group), int(offset)
        if min(decoded) < 0:
            raise ValueError
        return decoded
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"Invalid Parquet extraction cursor: {cursor!r}") from exc


def _encode_parquet_dataset_cursor(file_index: int, cursor: str | None) -> str:
    return f"{PARQUET_DATASET_CURSOR_PREFIX}:{file_index}:{cursor or START_CURSOR}"


def _decode_parquet_dataset_cursor(cursor: str | None) -> tuple[int, str | None]:
    if cursor in {None, START_CURSOR}:
        return 0, None
    try:
        prefix, raw_index, nested = str(cursor).split(":", 2)
        if prefix != PARQUET_DATASET_CURSOR_PREFIX:
            raise ValueError
        file_index = int(raw_index)
        if file_index < 0:
            raise ValueError
        return file_index, None if nested == START_CURSOR else nested
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"Invalid Parquet dataset cursor: {cursor!r}") from exc


def _parquet_module() -> Any:
    if not parquet_available():
        raise RuntimeError(
            "Parquet extraction requires pyarrow, but it is not installed. "
            "Reinstall to-braintrust or use --extract api."
        )
    return import_module("pyarrow.parquet")
