import pytest

from to_braintrust.exports import (
    _decode_parquet_cursor,
    _decode_parquet_dataset_cursor,
    _encode_parquet_cursor,
    _encode_parquet_dataset_cursor,
    parquet_dataset_pages,
)


def test_parquet_cursor_round_trip() -> None:
    cursor = _encode_parquet_cursor(12, 345)

    assert _decode_parquet_cursor(cursor) == (12, 345)
    assert _decode_parquet_cursor(None) == (0, 0)


@pytest.mark.parametrize("cursor", ["api:1", "parquet:-1:0", "parquet:x:0"])
def test_parquet_cursor_rejects_invalid_values(cursor: str) -> None:
    with pytest.raises(RuntimeError, match="Invalid Parquet extraction cursor"):
        _decode_parquet_cursor(cursor)


def test_parquet_dataset_cursor_round_trip() -> None:
    nested = _encode_parquet_cursor(2, 50)
    cursor = _encode_parquet_dataset_cursor(3, nested)

    assert _decode_parquet_dataset_cursor(cursor) == (3, nested)
    assert _decode_parquet_dataset_cursor(None) == (0, None)


async def test_parquet_dataset_pages_resume_across_files(tmp_path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    paths = [tmp_path / "first.parquet", tmp_path / "second.parquet"]
    pq.write_table(pa.Table.from_pylist([{"id": 1}, {"id": 2}]), paths[0], row_group_size=1)
    pq.write_table(pa.Table.from_pylist([{"id": 3}]), paths[1])

    pages = [page async for page in parquet_dataset_pages(paths, cursor=None, page_size=1)]
    resumed = [
        page
        async for page in parquet_dataset_pages(
            paths,
            cursor=pages[0].next_cursor,
            page_size=1,
        )
    ]

    assert [next(iter(page.items))["id"] for page in pages] == [1, 2, 3]
    assert [next(iter(page.items))["id"] for page in resumed] == [2, 3]
