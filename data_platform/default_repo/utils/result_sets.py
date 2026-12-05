"""
NBA Stats ``resultSets`` helper.

stats.nba.com responses look like
``{"resultSets": [{"headers": [...], "rowSet": [[...], ...]}]}``. Bronze keeps
that JSON as a string, one row per response. Instead of ``str.json_decode()``
(which needs an explicit dtype since Polars 2.x and cannot infer the type of
heterogeneous rows), each response is decoded with ``json.loads`` -- there are
only a handful of bronze rows -- and the first result set is turned into a
frame with lower-cased header names.
"""

import json
from typing import Any, Dict, Iterable, List

import polars as pl


def result_set_frame(
    df_bronze: pl.DataFrame, passthrough: Iterable[str] = ("season",)
) -> pl.DataFrame:
    """
    Expand the first ``resultSets`` entry of every ``raw_content`` JSON string.

    Args:
        df_bronze: Bronze frame with a ``raw_content`` column (JSON string).
        passthrough: Bronze columns copied onto every expanded row.

    Returns:
        One row per ``rowSet`` row, columns = lower-cased headers followed by
        the passthrough columns. Empty frame (no columns) if there is no data.
    """
    passthrough = [c for c in passthrough if c in df_bronze.columns]
    records: List[Dict[str, Any]] = []
    for row in df_bronze.iter_rows(named=True):
        content = json.loads(row["raw_content"])
        result_sets = content.get("resultSets") or []
        if not result_sets:
            continue
        headers = [str(h).lower() for h in result_sets[0].get("headers", [])]
        for values in result_sets[0].get("rowSet", []):
            record = dict(zip(headers, values))
            for col in passthrough:
                record[col] = row[col]
            records.append(record)

    if not records:
        return pl.DataFrame()
    return pl.DataFrame(records, infer_schema_length=None)
