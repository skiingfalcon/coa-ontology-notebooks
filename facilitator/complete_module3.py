#!/usr/bin/env python3
"""Complete and verify Module 3 when the source table grid is blank."""

import json
import pathlib
import sys
import time
import urllib.parse


sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from coa_workshop import Session, discover_namespace  # noqa: E402


DESCRIPTION = (
    "Lifecycle status of the policy. One of ACTIVE, EXPIRED or CANCELLED. "
    "Filter on this to scope a query to policies that were in force."
)
CLAIM_TABLE = "anycompany_insurance.claim"
POLICY_TABLE = "anycompany_insurance.policy"


def encoded(value):
    return urllib.parse.quote(value, safe="")


def items(payload):
    return payload.get("items") or payload.get("sources") or []


coa = Session()
namespace_id = discover_namespace(coa)
sources = items(coa.rest("GET", f"/namespaces/{namespace_id}/sources"))
warehouses = [
    source for source in sources if source.get("name") == "anycompany-warehouse"
]
if len(warehouses) != 1:
    raise AssertionError(
        f"expected one anycompany-warehouse source, found {len(warehouses)}"
    )
source_id = warehouses[0]["sourceId"]

tables_payload = coa.rest(
    "GET",
    f"/namespaces/{namespace_id}/sources/{source_id}/tables?maxResults=100",
)
tables = tables_payload.get("items")
if not isinstance(tables, list) or len(tables) != 13:
    raise AssertionError(f"expected 13 source tables, found {len(tables or [])}")
if tables_payload.get("skippedAssets"):
    raise AssertionError(f"source scan is degraded: {tables_payload}")

table_ids = {table.get("tableId") for table in tables}
if not {CLAIM_TABLE, POLICY_TABLE}.issubset(table_ids):
    raise AssertionError("claim or policy table is missing")

claim = coa.rest(
    "GET",
    (
        f"/namespaces/{namespace_id}/sources/{source_id}/tables/"
        f"{encoded(CLAIM_TABLE)}"
    ),
)
claim_columns = {column.get("name") for column in claim.get("columns", [])}
required_claim_columns = {"claim_status_code", "claim_close_date"}
if not required_claim_columns.issubset(claim_columns):
    raise AssertionError(
        f"claim columns are missing: {sorted(required_claim_columns - claim_columns)}"
    )

policy = coa.rest(
    "GET",
    (
        f"/namespaces/{namespace_id}/sources/{source_id}/tables/"
        f"{encoded(POLICY_TABLE)}"
    ),
)
policy_columns = {column.get("name") for column in policy.get("columns", [])}
if "status_code" not in policy_columns:
    raise AssertionError("policy.status_code is missing")

coa.rest(
    "PATCH",
    (
        f"/namespaces/{namespace_id}/sources/{source_id}/tables/"
        f"{encoded(POLICY_TABLE)}/columns/status_code/metadata"
    ),
    json={"overrides": {"description": DESCRIPTION}},
)
coa.rest(
    "PUT",
    (
        f"/namespaces/{namespace_id}/sources/{source_id}/tables/"
        f"{encoded(POLICY_TABLE)}/columns/status_code/review"
    ),
    json={"decision": "APPROVED"},
)

source = coa.rest("GET", f"/namespaces/{namespace_id}/sources/{source_id}")
if source.get("status") not in {"APPROVED", "APPROVING"}:
    coa.rest(
        "POST",
        f"/namespaces/{namespace_id}/sources/{source_id}/approve",
        json={},
    )

deadline = time.monotonic() + 180
while time.monotonic() < deadline:
    source = coa.rest("GET", f"/namespaces/{namespace_id}/sources/{source_id}")
    if source.get("status") == "APPROVED":
        break
    if source.get("status") in {
        "APPROVAL_FAILED",
        "REJECTED",
        "REJECTION_FAILED",
    }:
        raise AssertionError(f"source approval failed: {source.get('status')}")
    time.sleep(5)
else:
    raise AssertionError(f"source approval did not complete: {source.get('status')}")

approved_payload = coa.rest(
    "GET",
    f"/namespaces/{namespace_id}/sources/{source_id}/tables?maxResults=100",
)
approved_tables = approved_payload.get("items") or []
if len(approved_tables) != 13:
    raise AssertionError(f"approved table count drift: {len(approved_tables)}")
if not all(table.get("reviewStatus") == "APPROVED" for table in approved_tables):
    raise AssertionError("one or more source tables are not APPROVED")
if sum(table.get("columnCount") or 0 for table in approved_tables) != 65:
    raise AssertionError("source table summaries do not total 65 columns")
if not all(
    table.get("columnsApproved") == table.get("columnCount")
    for table in approved_tables
):
    raise AssertionError("one or more source columns are not APPROVED")

policy_after = coa.rest(
    "GET",
    (
        f"/namespaces/{namespace_id}/sources/{source_id}/tables/"
        f"{encoded(POLICY_TABLE)}"
    ),
)
status_after = next(
    column
    for column in policy_after.get("columns", [])
    if column.get("name") == "status_code"
)
business = status_after.get("businessMetadata") or {}
if business.get("description") != DESCRIPTION:
    raise AssertionError("policy.status_code description did not persist")
if business.get("reviewStatus") != "APPROVED":
    raise AssertionError("policy.status_code is not APPROVED")

print(
    json.dumps(
        {
            "module": 3,
            "sourceStatus": source.get("status"),
            "tablesApproved": len(approved_tables),
            "columnsApproved": sum(
                table.get("columnCount") or 0 for table in approved_tables
            ),
            "claimColumnsVerified": sorted(required_claim_columns),
            "policyStatusCodeReview": business.get("reviewStatus"),
        },
        indent=2,
        sort_keys=True,
    )
)
