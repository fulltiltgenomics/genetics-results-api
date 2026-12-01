"""`/gene_based/{gene}` drops rows below `min_mlog10p` while merging.

The threshold is applied to whatever file was read, by the `mlog10p_burden` column of
that file's own header, so a result whose columns are ordered differently is still
filtered on the right one.
"""

import asyncio

import pytest

from app.routers.gene_based import _merge_results

HEADER = b"#dataset\ttrait\tgene\tmlog10p_burden\n"
FILES = [{"id": "genebass_gene_based", "resource": "genebass"}]
ROWS = (
    b"genebass\tHeight\tGENE1\t0.3\n"
    b"genebass\tWeight\tGENE1\t4.0\n"
    b"genebass\tBMI\tGENE1\t1.2e+01\n"
)


def _traits(min_mlog10p, files=FILES, results=None):
    async def collect():
        stream = _merge_results(files, results or [HEADER + ROWS], min_mlog10p)
        return b"".join([chunk async for chunk in stream])

    return [line.split("\t")[1] for line in asyncio.run(collect()).decode().splitlines()[1:]]


@pytest.mark.parametrize(
    "min_mlog10p, expected",
    [
        (None, ["Height", "Weight", "BMI"]),
        (0, ["Height", "Weight", "BMI"]),
        (4, ["Weight", "BMI"]),
        (4.5, ["BMI"]),
        (100, []),
    ],
)
def test_rows_below_the_threshold_are_dropped(min_mlog10p, expected):
    assert _traits(min_mlog10p) == expected


def test_column_is_found_by_name_in_each_result():
    files = FILES + [{"id": "brava_gene_based", "resource": "brava"}]
    reordered = b"#dataset\tmlog10p_burden\ttrait\tgene\n" b"BRaVa\t9.5\tAFib\tGENE1\n" b"BRaVa\t0.1\tLDLC\tGENE1\n"

    async def collect():
        stream = _merge_results(files, [HEADER + ROWS, reordered], 4)
        return b"".join([chunk async for chunk in stream])

    rows = asyncio.run(collect()).decode().splitlines()[1:]

    assert [r.split("\t")[-1] for r in rows] == ["genebass", "genebass", "brava"]
    assert rows[-1].startswith("BRaVa\t9.5\tAFib")


def test_a_result_without_the_column_fails_instead_of_filtering_blind():
    with pytest.raises(ValueError):
        _traits(4, results=[b"#dataset\ttrait\tgene\n" b"genebass\tHeight\tGENE1\n"])
