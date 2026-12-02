"""Tiny Athena helper: run one SQL query, wait, return rows + bytes scanned.

Athena is asynchronous: start_query_execution returns an ID straight away,
the query runs in the background, and we poll until it SUCCEEDS or FAILS.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass


@dataclass
class QueryResult:
    rows: list[dict]
    bytes_scanned: int
    query_id: str
    elapsed_ms: int


def run_query(sql: str, workgroup: str | None = None, client=None, poll_seconds: float = 1.0, timeout_seconds: int = 300) -> QueryResult:
    if client is None:
        import boto3

        client = boto3.client("athena")
    workgroup = workgroup or os.environ["ATHENA_WORKGROUP"]
    query_id = client.start_query_execution(QueryString=sql, WorkGroup=workgroup)["QueryExecutionId"]

    waited = 0.0
    while True:
        execution = client.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = execution["Status"]["State"]
        if state == "SUCCEEDED":
            break
        if state in {"FAILED", "CANCELLED"}:
            reason = execution["Status"].get("StateChangeReason", "no reason given")
            raise RuntimeError(f"Athena query {query_id} {state}: {reason}\nSQL: {sql}")
        if waited > timeout_seconds:
            client.stop_query_execution(QueryExecutionId=query_id)
            raise TimeoutError(f"Athena query {query_id} took longer than {timeout_seconds}s")
        time.sleep(poll_seconds)
        waited += poll_seconds

    stats = execution.get("Statistics", {})
    rows: list[dict] = []
    header: list[str] | None = None
    for page in client.get_paginator("get_query_results").paginate(QueryExecutionId=query_id):
        for record in page["ResultSet"]["Rows"]:
            values = [cell.get("VarCharValue") for cell in record["Data"]]
            if header is None:
                header = values  # first row of the first page = column names
                continue
            rows.append(dict(zip(header, values)))
    return QueryResult(rows, int(stats.get("DataScannedInBytes", 0)), query_id, int(stats.get("EngineExecutionTimeInMillis", 0)))


def scalar(sql: str, **kwargs) -> int:
    """Run a query that returns one number (e.g. SELECT count(*) ...)."""
    result = run_query(sql, **kwargs)
    value = next(iter(result.rows[0].values())) if result.rows else None
    return int(value or 0)
