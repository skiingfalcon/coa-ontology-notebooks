#!/usr/bin/env python3
"""Fail-closed validation for the complete COA workshop participant state.

Run from the Code Editor after the named phase:

    .venv/bin/python facilitator/validate_workshop.py --phase pre-source
    .venv/bin/python facilitator/validate_workshop.py --phase complete

The script prints only non-secret evidence and exits non-zero on every mismatch.
"""

import argparse
import json
import math
import urllib.parse

import boto3

from coa_workshop import CoaHttpError, Session, discover_namespace


EXPECTED_TABLES = {
    "agreement_party_role",
    "catastrophe",
    "claim",
    "claim_amount",
    "claim_coverage",
    "expense_payment",
    "expense_reserve",
    "loss_payment",
    "loss_reserve",
    "policy",
    "policy_amount",
    "policy_coverage_detail",
    "premium",
}
EXPECTED_METRICS = {
    "average_premium_per_policy",
    "cat_event_loss",
    "loss_ratio",
    "open_claim_count",
}
# The source scan separately proves 65 approved columns. MCP describe_schema is
# an ontology view of the same columns: every induced datatype property is named
# <tableCamel>_<columnCamel> after the Glue column it came from, so the 65
# fragments below (derived from assets/bootstrap/glue_schemas.json) are the only
# properties that can legitimately appear. Which identifier columns the induction
# turns into relationships (object properties) instead of attributes is decided by
# the model and varied between two otherwise identical accounts: 15 columns on
# 2026-09-16 (50 attributes) and 14 on 2026-09-17 (51 attributes). So the
# inventory is not compared with a pinned list. It is checked as: no property
# outside the 65, and every column absent from the attribute list is a non-key
# identifier column that can have become a relationship.
INDUCED_COLUMN_FRAGMENTS = {
    "agreementPartyRole_agreementIdentifier",
    "agreementPartyRole_effectiveDate",
    "agreementPartyRole_expirationDate",
    "agreementPartyRole_partyIdentifier",
    "agreementPartyRole_partyRoleCode",
    "catastrophe_catastropheIdentifier",
    "catastrophe_catastropheName",
    "catastrophe_catastropheTypeCode",
    "catastrophe_companyCatastropheCode",
    "catastrophe_industryCatastropheCode",
    "claimAmount_amountTypeCode",
    "claimAmount_claimAmount",
    "claimAmount_claimAmountIdentifier",
    "claimAmount_claimIdentifier",
    "claimAmount_claimOfferIdentifier",
    "claimAmount_eventDate",
    "claimAmount_insuranceTypeCode",
    "claimCoverage_claimIdentifier",
    "claimCoverage_effectiveDate",
    "claimCoverage_policyCoverageDetailIdentifier",
    "claim_catastropheIdentifier",
    "claim_claimCloseDate",
    "claim_claimDescription",
    "claim_claimIdentifier",
    "claim_claimOpenDate",
    "claim_claimReopenDate",
    "claim_claimReportedDate",
    "claim_claimStatusCode",
    "claim_claimsMadeDate",
    "claim_companyClaimNumber",
    "claim_companySubclaimNumber",
    "claim_entryIntoClaimsMadeProgramDate",
    "claim_insurableObjectIdentifier",
    "claim_occurrenceIdentifier",
    "expensePayment_claimAmountIdentifier",
    "expenseReserve_claimAmountIdentifier",
    "lossPayment_claimAmountIdentifier",
    "lossReserve_claimAmountIdentifier",
    "policyAmount_amountTypeCode",
    "policyAmount_earningBeginDate",
    "policyAmount_earningEndDate",
    "policyAmount_effectiveDate",
    "policyAmount_geographicLocationIdentifier",
    "policyAmount_insurableObjectIdentifier",
    "policyAmount_insuranceTypeCode",
    "policyAmount_policyAmount",
    "policyAmount_policyAmountIdentifier",
    "policyAmount_policyCoverageDetailIdentifier",
    "policyAmount_policyIdentifier",
    "policyCoverageDetail_coverageDescription",
    "policyCoverageDetail_coverageIdentifier",
    "policyCoverageDetail_coverageInclusionExclusionCode",
    "policyCoverageDetail_coveragePartCode",
    "policyCoverageDetail_effectiveDate",
    "policyCoverageDetail_expirationDate",
    "policyCoverageDetail_insurableObjectIdentifier",
    "policyCoverageDetail_policyCoverageDetailIdentifier",
    "policyCoverageDetail_policyIdentifier",
    "policy_effectiveDate",
    "policy_expirationDate",
    "policy_geographicLocationIdentifier",
    "policy_policyIdentifier",
    "policy_policyNumber",
    "policy_statusCode",
    "premium_policyAmountIdentifier",
}
# The 22 identifier columns that are not their table's own key. Only these may be
# absent from the attribute inventory, because only these can become relationships.
RELATIONSHIP_CANDIDATE_FRAGMENTS = {
    "agreementPartyRole_agreementIdentifier",
    "agreementPartyRole_partyIdentifier",
    "claimAmount_claimIdentifier",
    "claimAmount_claimOfferIdentifier",
    "claimCoverage_claimIdentifier",
    "claimCoverage_policyCoverageDetailIdentifier",
    "claim_catastropheIdentifier",
    "claim_insurableObjectIdentifier",
    "claim_occurrenceIdentifier",
    "expensePayment_claimAmountIdentifier",
    "expenseReserve_claimAmountIdentifier",
    "lossPayment_claimAmountIdentifier",
    "lossReserve_claimAmountIdentifier",
    "policyAmount_geographicLocationIdentifier",
    "policyAmount_insurableObjectIdentifier",
    "policyAmount_policyCoverageDetailIdentifier",
    "policyAmount_policyIdentifier",
    "policyCoverageDetail_coverageIdentifier",
    "policyCoverageDetail_insurableObjectIdentifier",
    "policyCoverageDetail_policyIdentifier",
    "policy_geographicLocationIdentifier",
    "premium_policyAmountIdentifier",
}

# Each Glue table becomes one induced class, and every property's name starts with the
# camelCase table name, so ownership is checkable: the prefix must match the domain class.
TABLE_CLASSES = {
    "agreementPartyRole": "AgreementPartyRole",
    "catastrophe": "Catastrophe",
    "claim": "Claim",
    "claimAmount": "ClaimAmount",
    "claimCoverage": "ClaimCoverage",
    "expensePayment": "ExpensePayment",
    "expenseReserve": "ExpenseReserve",
    "lossPayment": "LossPayment",
    "lossReserve": "LossReserve",
    "policy": "Policy",
    "policyAmount": "PolicyAmount",
    "policyCoverageDetail": "PolicyCoverageDetail",
    "premium": "Premium",
}
# The six columns whose Glue comment says `References <table>.<column>`. When the induction
# makes one of them a relationship (object property) its range must be the referenced table's
# class. Whether a column becomes a relationship or stays an attribute is the model's choice
# for every identifier column, documented or not, so that is reported rather than asserted.
DOCUMENTED_RELATIONSHIPS = {
    "agreementPartyRole_agreementIdentifier": "Policy",
    "claimAmount_claimIdentifier": "Claim",
    "claimCoverage_claimIdentifier": "Claim",
    "claim_catastropheIdentifier": "Catastrophe",
    "policyAmount_policyIdentifier": "Policy",
    "policyCoverageDetail_policyIdentifier": "Policy",
}
# The six tables that carry their own `<table>_identifier` key. A key is never a relationship,
# so it must be present as an attribute.
TABLE_KEY_FRAGMENTS = {
    "catastrophe_catastropheIdentifier",
    "claimAmount_claimAmountIdentifier",
    "claim_claimIdentifier",
    "policyAmount_policyAmountIdentifier",
    "policyCoverageDetail_policyCoverageDetailIdentifier",
    "policy_policyIdentifier",
}


def _fragment(uri):
    return (uri or "").rsplit("#", 1)[-1] if isinstance(uri, str) else ""


def ontology_coverage_problems(classes, datatype_properties, object_properties):
    """Return the reasons the accepted ontology does not cover the Glue schema, or [].

    `classes`, `datatype_properties` and `object_properties` are the lists the ontology overview
    returns (each item carries `uri`, properties also `domain` and `range`). Every one of the 65
    columns must appear exactly once, as an attribute or a relationship, on the class of its own
    table; a documented foreign key that the induction made a relationship must point at the
    referenced class (whether it becomes a relationship or stays an attribute is the model's
    choice, and is reported, not asserted: event #20 kept agreementPartyRole_agreementIdentifier
    as an attribute); table keys must be attributes; every relationship must point at one of the
    13 classes.
    """
    problems = []
    class_labels = sorted(_fragment(c.get("uri")) for c in classes)
    if set(class_labels) != set(TABLE_CLASSES.values()) or len(class_labels) != 13:
        problems.append("class inventory is %s" % class_labels)
    attrs = [_fragment(p.get("uri")) for p in datatype_properties]
    rels = [_fragment(p.get("uri")) for p in object_properties]
    everything = attrs + rels
    dupes = sorted({f for f in everything if everything.count(f) > 1})
    if dupes:
        problems.append("properties present more than once: %s" % dupes)
    invented = sorted(set(everything) - INDUCED_COLUMN_FRAGMENTS)
    if invented:
        problems.append("properties that match no Glue column: %s" % invented)
    missing = sorted(INDUCED_COLUMN_FRAGMENTS - set(everything))
    if missing:
        problems.append("Glue columns absent from the ontology: %s" % missing)
    for p in datatype_properties + object_properties:
        frag = _fragment(p.get("uri"))
        owner = TABLE_CLASSES.get(frag.split("_", 1)[0])
        if owner and _fragment(p.get("domain")) != owner:
            problems.append("%s sits on %s instead of %s" % (frag, _fragment(p.get("domain")), owner))
    bad_rels = sorted(set(rels) - RELATIONSHIP_CANDIDATE_FRAGMENTS)
    if bad_rels:
        problems.append("relationships built from non-identifier columns: %s" % bad_rels)
    ranges = {_fragment(p.get("uri")): _fragment(p.get("range")) for p in object_properties}
    for frag, target in sorted(DOCUMENTED_RELATIONSHIPS.items()):
        if frag in ranges and ranges[frag] != target:
            problems.append("documented foreign key %s points at %s instead of %s" % (frag, ranges[frag], target))
    stray = sorted(f for f, r in ranges.items() if r not in TABLE_CLASSES.values())
    if stray:
        problems.append("relationships whose range is not one of the 13 classes: %s" % stray)
    missing_keys = sorted(TABLE_KEY_FRAGMENTS - set(attrs))
    if missing_keys:
        problems.append("table keys missing from the attributes: %s" % missing_keys)
    return problems


def validate_ontology(coa, namespace_id):
    """The accepted induced ontology, checked against the Glue schema column by column."""
    records = paginated_rest(
        coa,
        "/namespaces/%s/ontologies?maxResults=100" % namespace_id,
        collection_key="ontologies",
    )
    induced = [r for r in records if r.get("ontologyType") == "induced"]
    require(len(induced) == 1, "expected exactly one induced ontology, found %d" % len(induced))
    record = induced[0]
    require(record.get("parseStatus") == "ok", "induced ontology parseStatus is %r" % record.get("parseStatus"))
    require(record.get("classCount") == 13, "induced ontology classCount is %r" % record.get("classCount"))
    require(record.get("propertyCount") == 65, "induced ontology propertyCount is %r" % record.get("propertyCount"))
    overview = coa.rest(
        "GET",
        "/namespaces/%s/graph/ontology-overview?ontology_id=%s"
        % (namespace_id, urllib.parse.quote(record["ontologyId"], safe="")),
    )
    classes = overview.get("classes") or []
    attributes = overview.get("datatypeProperties") or []
    relationships = overview.get("objectProperties") or []
    problems = ontology_coverage_problems(classes, attributes, relationships)
    require(not problems, "accepted ontology does not cover the Glue schema: " + "; ".join(problems))
    described = sorted(
        "%s -[%s]-> %s" % (_fragment(p.get("domain")), _fragment(p.get("uri")), _fragment(p.get("range")))
        for p in relationships
    )
    return {
        "ontologyId": record["ontologyId"],
        "classes": len(classes),
        "attributes": len(attributes),
        "relationships": described,
        "undocumentedRelationships": sorted(
            _fragment(p.get("uri")) for p in relationships
            if _fragment(p.get("uri")) not in DOCUMENTED_RELATIONSHIPS
        ),
        "documentedKeysKeptAsAttributes": sorted(
            frag for frag in DOCUMENTED_RELATIONSHIPS
            if frag not in {_fragment(p.get("uri")) for p in relationships}
        ),
    }


def induced_property_problems(fragments):
    """Return the reasons an induced attribute inventory is wrong, or [] when it is sound."""
    fragments = set(fragments)
    problems = []
    invented = sorted(fragments - INDUCED_COLUMN_FRAGMENTS)
    if invented:
        problems.append("properties that match no Glue column: %s" % invented)
    absent = INDUCED_COLUMN_FRAGMENTS - fragments
    dropped = sorted(absent - RELATIONSHIP_CANDIDATE_FRAGMENTS)
    if dropped:
        problems.append("columns missing from the ontology that cannot be relationships: %s" % dropped)
    if len(fragments & INDUCED_COLUMN_FRAGMENTS) < len(INDUCED_COLUMN_FRAGMENTS) - len(RELATIONSHIP_CANDIDATE_FRAGMENTS):
        problems.append("only %d of 65 columns present as attributes" % len(fragments & INDUCED_COLUMN_FRAGMENTS))
    return problems
EXPECTED_MCP_SCHEMAS = {
    "list_metrics": (
        {"namespaceId", "maxResults", "nextToken"},
        {"namespaceId"},
    ),
    "describe_schema": (
        {"namespaceId", "maxResults", "includeProperties", "classFilter"},
        {"namespaceId"},
    ),
    "query": (
        {
            "query",
            "namespaceId",
            "execute",
            "tierOverride",
            "mode",
            "dimensions",
            "includeSupporting",
            "maxResults",
        },
        {"query", "namespaceId"},
    ),
    "translate_sparql": (
        {"query", "namespaceId"},
        {"query", "namespaceId"},
    ),
    "rag_retrieval": (
        {
            "query",
            "namespaceId",
            "topK",
            "minScore",
            "sourceFilter",
            "entityFilter",
        },
        {"query", "namespaceId"},
    ),
    "graph_traversal": (
        {
            "startUri",
            "namespaceId",
            "maxDepth",
            "direction",
            "maxResults",
            "relationshipFilter",
        },
        {"startUri", "namespaceId"},
    ),
}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def items(value):
    if isinstance(value, list):
        return value
    for key in ("items", "namespaces", "proposals", "metrics", "grants", "ontologies"):
        candidate = value.get(key) if isinstance(value, dict) else None
        if isinstance(candidate, list):
            return candidate
    return []


def one(values, description):
    require(
        len(values) == 1,
        "expected exactly one %s, found %s" % (description, len(values)),
    )
    return values[0]


def output(coa, key):
    return coa._ssm.get_parameter(
        Name="/coa-workshop/outputs/" + key
    )["Parameter"]["Value"]


def paginated_rest(coa, path, collection_key="items"):
    found = []
    token = None
    while True:
        separator = "&" if "?" in path else "?"
        suffix = ""
        if token:
            suffix = separator + urllib.parse.urlencode({"nextToken": token})
        response = coa.rest("GET", path + suffix)
        if isinstance(response, list):
            require(
                token is None,
                "%s changed from an envelope to a top-level list mid-pagination" % path,
            )
            found.extend(response)
            return found
        require(isinstance(response, dict), "%s returned a non-object response" % path)
        page = response.get(collection_key)
        require(isinstance(page, list), "%s returned no %s list" % (path, collection_key))
        found.extend(page)
        token = response.get("nextToken")
        if not token:
            return found


def scalar_numbers(value):
    if isinstance(value, dict):
        for child in value.values():
            yield from scalar_numbers(child)
    elif isinstance(value, list):
        for child in value:
            yield from scalar_numbers(child)
    elif isinstance(value, bool):
        return
    elif isinstance(value, (int, float)):
        yield float(value)
    elif isinstance(value, str):
        cleaned = value.replace(",", "").replace("$", "").replace("%", "")
        try:
            yield float(cleaned)
        except ValueError:
            return


def has_number(value, expected, tolerance=1e-9):
    return any(math.isclose(number, expected, abs_tol=tolerance) for number in scalar_numbers(value))


def pre_source_checks(coa):
    account = boto3.client("sts").get_caller_identity()["Account"]
    namespace_id = discover_namespace(coa)
    require(
        namespace_id == output(coa, "AnyCompanyNamespaceId"),
        "AnyCompany namespace differs from Event Outputs",
    )
    namespace_response = coa.rest("GET", "/namespaces/" + namespace_id)
    namespace = namespace_response.get("namespace") or {}
    require(namespace.get("name") == "anycompany", "prepared namespace is not anycompany")
    require(namespace.get("status") == "ACTIVE", "AnyCompany namespace is not ACTIVE")
    require(
        str(namespace.get("datasourceExternalId", "")).endswith(namespace_id),
        "namespace-derived datasource External ID is absent or malformed",
    )

    database = output(coa, "GlueDatabaseName")
    bucket = output(coa, "DataBucket")
    require(database == "anycompany_insurance", "unexpected Glue database " + database)
    require(bucket == "coa-anycompany-data-" + account, "unexpected data bucket " + bucket)

    glue = boto3.client("glue", region_name=coa.region)
    database_arn = "arn:aws:glue:%s:%s:database/%s" % (
        coa.region,
        account,
        database,
    )
    glue_tags = glue.get_tags(ResourceArn=database_arn).get("Tags", {})
    require(
        glue_tags.get("coa:namespace") == namespace_id,
        "Glue coa:namespace tag does not equal the prepared namespace UUID",
    )

    table_names = set()
    for page in glue.get_paginator("get_tables").paginate(DatabaseName=database):
        table_names.update(table["Name"] for table in page["TableList"])
    require(table_names == EXPECTED_TABLES, "Glue table set drift: %s" % sorted(table_names))

    s3 = boto3.client("s3", region_name=coa.region)
    bucket_tags = {
        tag["Key"]: tag["Value"]
        for tag in s3.get_bucket_tagging(Bucket=bucket)["TagSet"]
    }
    require(
        bucket_tags.get("coa:namespace") == namespace_id,
        "S3 coa:namespace tag does not equal the prepared namespace UUID",
    )

    object_keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        object_keys.extend(item["Key"] for item in page.get("Contents", []))
    parquet = [key for key in object_keys if key.endswith(".parquet")]
    documents = [
        key
        for key in object_keys
        if key.startswith("anycompany-docs/") and key.endswith(".md")
    ]
    require(len(parquet) == 13, "expected 13 parquet objects, found %s" % len(parquet))
    require(len(documents) == 10, "expected 10 staged documents, found %s" % len(documents))

    return {
        "namespaceId": namespace_id,
        "glueDatabase": database,
        "dataBucket": bucket,
        "glueTables": sorted(table_names),
        "parquetObjects": len(parquet),
        "stagedDocuments": len(documents),
        "namespaceStatus": namespace["status"],
        "datasourceExternalId": namespace["datasourceExternalId"],
        "namespaceTags": {"glue": namespace_id, "s3": namespace_id},
    }


def validate_database_source(coa, namespace_id, sources):
    source = one(
        [
            value
            for value in sources
            if value.get("sourceType") == "DATABASE"
            and value.get("name") == "anycompany-warehouse"
        ],
        "AnyCompany warehouse source",
    )
    source_id = source["sourceId"]
    detail = coa.rest("GET", "/namespaces/%s/sources/%s" % (namespace_id, source_id))
    require(detail.get("status") == "APPROVED", "warehouse source is not APPROVED")
    require(detail.get("sourceSubType") == "GLUE_DATABASE", "warehouse is not a Glue source")
    database = detail.get("databaseDetails") or {}
    require(database.get("tablesDiscovered") == 13, "scan did not discover exactly 13 tables")
    require(database.get("tablesApproved") == 13, "exactly 13 tables are not approved")
    require(database.get("metadataEnrichmentEnabled") is True, "AI enrichment is not enabled")
    job_id = database.get("lastScanJobId")
    require(job_id, "warehouse source has no lastScanJobId")

    encoded_job_id = urllib.parse.quote(job_id, safe="")
    require(
        "%3A" in encoded_job_id,
        "scan job id does not exercise percent-encoded colons: " + encoded_job_id,
    )
    scan = coa.rest(
        "GET",
        "/namespaces/%s/sources/%s/scan/%s"
        % (namespace_id, source_id, encoded_job_id),
    )
    require(scan.get("status") == "COMPLETED", "scan job is not COMPLETED")
    require(scan.get("tablesDiscovered") == 13, "scan job did not report 13 tables")
    require(scan.get("columnsDiscovered") == 65, "scan job did not report 65 columns")
    require(scan.get("tablesFailed") in (None, 0), "scan job has failed tables")
    require(not scan.get("failedTables"), "scan job returned failedTables")

    table_rows = paginated_rest(
        coa,
        "/namespaces/%s/sources/%s/tables?maxResults=100"
        % (namespace_id, source_id),
    )
    table_ids = {row.get("tableId") for row in table_rows}
    expected_ids = {"anycompany_insurance." + name for name in EXPECTED_TABLES}
    require(table_ids == expected_ids, "source table set drift: %s" % sorted(table_ids))
    require(
        all(row.get("reviewStatus") == "APPROVED" for row in table_rows),
        "one or more source tables are not APPROVED",
    )
    require(
        sum(row.get("columnCount") or 0 for row in table_rows) == 65,
        "source table summaries do not contain exactly 65 columns",
    )
    require(
        all(
            row.get("columnsApproved") == row.get("columnCount")
            for row in table_rows
        ),
        "one or more source columns are not APPROVED",
    )

    encoded_table = "anycompany_insurance%2Eclaim"
    encoded_detail = coa.rest(
        "GET",
        "/namespaces/%s/sources/%s/tables/%s"
        % (namespace_id, source_id, encoded_table),
    )
    require(
        encoded_detail.get("tableId") == "anycompany_insurance.claim",
        "percent-encoded tableId did not round-trip",
    )
    return {
        "sourceId": source_id,
        "status": detail["status"],
        "tablesDiscovered": 13,
        "tablesApproved": 13,
        "columnsDiscovered": 65,
        "columnsApproved": 65,
        "scanJobId": job_id,
        "scanTablesFailed": 0,
        "encodedScanPath": "passed",
        "encodedTablePath": "passed",
    }


def validate_document_source(coa, namespace_id, sources):
    source = one(
        [
            value
            for value in sources
            if value.get("sourceType") == "DOCUMENTS"
            and value.get("name") == "anycompany-docs"
        ],
        "AnyCompany documents source",
    )
    detail = coa.rest(
        "GET",
        "/namespaces/%s/sources/%s" % (namespace_id, source["sourceId"]),
    )
    require(detail.get("status") in {"COMPLETED", "APPROVED"}, "documents source is not complete")
    require(detail.get("sourceSubType") == "S3", "documents source is not S3-backed")
    documents = detail.get("documentDetails") or {}
    require(documents.get("filesTotal") == 10, "documents source did not consider 10 files")
    require(documents.get("filesSkipped") == 0, "documents source skipped files")
    require(documents.get("filesErrored") == 0, "documents source has file errors")
    require(not documents.get("preprocessingIssues"), "documents source has preprocessing issues")
    require(documents.get("documentsProcessed") == 10, "documentsProcessed is not exactly 10")
    return {
        "sourceId": source["sourceId"],
        "status": detail["status"],
        "filesTotal": 10,
        "filesSkipped": 0,
        "filesErrored": 0,
        "preprocessingIssues": 0,
        "documentsProcessed": 10,
    }


def validate_mcp(coa, namespace_id, finance_id):
    mcp = coa.mcp_client()
    server = mcp.initialize()
    definitions = mcp.list_tools()
    by_name = {tool["name"]: tool for tool in definitions}
    require(set(by_name) == set(EXPECTED_MCP_SCHEMAS), "MCP tool set drift")
    for name, (expected_properties, expected_required) in EXPECTED_MCP_SCHEMAS.items():
        schema = by_name[name].get("inputSchema") or {}
        require(
            set((schema.get("properties") or {}).keys()) == expected_properties,
            name + " MCP properties drift",
        )
        require(set(schema.get("required") or []) == expected_required, name + " MCP required drift")

    metrics = mcp.call_tool("list_metrics", {"namespaceId": namespace_id})
    require(EXPECTED_METRICS <= {row["name"] for row in items(metrics)}, "MCP metric list is incomplete")
    schema = mcp.call_tool("describe_schema", {"namespaceId": namespace_id, "maxResults": 100})
    classes = schema.get("classes") or []
    induced_classes = {
        row.get("uri"): row
        for row in classes
        if "/ontology/induced#" in row.get("uri", "")
    }
    induced_labels = {
        str(row.get("label", "")).lower()
        for row in induced_classes.values()
    }
    require(
        induced_labels == EXPECTED_TABLES,
        "induced ontology class inventory drift: %s" % sorted(induced_labels),
    )
    induced_properties = {
        prop.get("uri")
        for row in induced_classes.values()
        for prop in row.get("properties") or []
        if prop.get("uri")
    }
    induced_fragments = {uri.rsplit("#", 1)[-1] for uri in induced_properties}
    property_problems = induced_property_problems(induced_fragments)
    require(
        not property_problems,
        "induced ontology property inventory drift: %d attributes live; %s"
        % (len(induced_fragments), "; ".join(property_problems)),
    )
    columns_as_relationships = sorted(INDUCED_COLUMN_FRAGMENTS - induced_fragments)
    claim = next(
        (
            row
            for row in classes
            if row.get("label", "").lower() == "claim"
            and "/ontology/induced#" in row.get("uri", "")
        ),
        None,
    )
    require(claim is not None, "MCP schema has no induced Claim class")

    query = mcp.call_tool(
        "query",
        {"query": "How many open claims do we have?", "namespaceId": namespace_id},
    )
    require(has_number(query, 183), "MCP query did not return 183 open claims")
    plan = mcp.call_tool(
        "translate_sparql",
        {"query": "How many claims are still open?", "namespaceId": namespace_id},
    )
    require(bool(plan.get("sparqlQuery")), "MCP translation returned no SPARQL")
    chunks = mcp.call_tool(
        "rag_retrieval",
        {
            "query": "reinsurance retention per event",
            "namespaceId": namespace_id,
            "topK": 3,
        },
    )
    require(bool(chunks.get("chunks")), "MCP RAG returned no chunks")
    graph = mcp.call_tool(
        "graph_traversal",
        {
            "startUri": claim["uri"],
            "namespaceId": namespace_id,
            "maxDepth": 2,
        },
    )
    require(bool(graph.get("entities")), "MCP graph traversal returned no entities")

    analyst = Session(user="analyst").mcp_client()
    analyst.initialize()
    try:
        analyst.call_tool(
            "query",
            {"query": "What data is available here?", "namespaceId": finance_id},
        )
    except Exception:
        denied = True
    else:
        denied = False
    require(denied, "analyst MCP identity crossed into ungranted Finance namespace")

    return {
        "server": server,
        "protocolVersion": mcp.protocol_version,
        "sessionIdIssued": bool(mcp.session_id),
        "tools": sorted(by_name),
        "listMetrics": "passed",
        "describeSchema": {
            "inducedClasses": len(induced_classes),
            "inducedAttributes": len(induced_fragments),
            "columnsAsRelationships": columns_as_relationships,
        },
        "query": "183",
        "translateSparql": "non-empty",
        "ragRetrieval": "non-empty",
        "graphTraversal": "non-empty",
        "financeAuthorizationDenial": "passed",
    }


def complete_checks(coa, pre_source):
    namespace_id = pre_source["namespaceId"]
    sources = paginated_rest(
        coa,
        "/namespaces/%s/sources?maxResults=100" % namespace_id,
    )
    require(len(sources) == 2, "expected exactly two AnyCompany sources")
    warehouse = validate_database_source(coa, namespace_id, sources)
    documents = validate_document_source(coa, namespace_id, sources)

    proposals = paginated_rest(
        coa,
        "/namespaces/%s/proposals?maxResults=100" % namespace_id,
        collection_key="proposals",
    )
    accepted = [
        proposal
        for proposal in proposals
        if str(proposal.get("status", "")).lower() == "accepted"
    ]
    require(
        len(accepted) == 1,
        "expected exactly one accepted ontology proposal, found %s" % len(accepted),
    )
    ontology = validate_ontology(coa, namespace_id)

    metrics = paginated_rest(
        coa,
        "/namespaces/%s/metrics?maxResults=100" % namespace_id,
        collection_key="metrics",
    )
    metric_names = {metric.get("name") for metric in metrics}
    require(metric_names == EXPECTED_METRICS, "metric catalog drift: %s" % sorted(metric_names))

    namespace_rows = items(coa.rest("GET", "/namespaces"))
    finance = one(
        [row for row in namespace_rows if row.get("name") == "finance"],
        "Finance namespace",
    )
    finance_id = finance["namespaceId"]
    require(finance.get("status") == "ACTIVE", "Finance namespace is not ACTIVE")

    grants = paginated_rest(
        coa,
        "/namespaces/%s/grants?maxResults=100" % namespace_id,
        collection_key="grants",
    )
    analyst_name = output(coa, "AnalystUserName")
    analyst_grant = one(
        [
            grant
            for grant in grants
            if grant.get("principalId") == analyst_name
            and grant.get("role") == "data-analyst"
        ],
        "analyst data-analyst grant",
    )
    require(
        set(analyst_grant.get("tableAllowlist") or []) == {"claim", "catastrophe"},
        "analyst table allowlist drift",
    )
    require(
        analyst_grant.get("columnDenylist") == {"claim": ["claim_open_date"]},
        "analyst column denylist drift",
    )

    open_claims = coa.ask(namespace_id, "How many open claims do we have?")
    require(str(open_claims.get("tier")).startswith("1"), "open claims did not route at Tier 1")
    require(has_number(open_claims, 183), "admin open-claims answer is not 183")
    loss_ratio = coa.ask(namespace_id, "What is our loss ratio?")
    require(str(loss_ratio.get("tier")).startswith("1"), "loss ratio did not route at Tier 1")
    require(has_number(loss_ratio, 0.634820, tolerance=1e-6), "loss ratio is not 0.634820")

    analyst = Session(user="analyst")
    analyst_open = analyst.ask(namespace_id, "How many open claims do we have?")
    require(has_number(analyst_open, 183), "analyst did not receive governed open claims")
    for question in (
        "What is the average annual premium?",
        "When was claim 1001 opened?",
    ):
        try:
            analyst.ask(namespace_id, question)
        except CoaHttpError as error:
            require(error.status == 403, "analyst denial returned HTTP %s" % error.status)
        else:
            raise AssertionError("analyst query was not denied: " + question)
    analyst_namespaces = items(analyst.rest("GET", "/namespaces"))
    require(
        finance_id not in {row.get("namespaceId") for row in analyst_namespaces},
        "Finance namespace is visible to the ungranted analyst",
    )

    mcp = validate_mcp(coa, namespace_id, finance_id)
    return {
        "warehouse": warehouse,
        "documents": documents,
        "acceptedProposalCount": len(accepted),
        "metrics": sorted(metric_names),
        "financeNamespaceId": finance_id,
        "analystGrant": {
            "principalId": analyst_name,
            "role": "data-analyst",
            "tableAllowlist": sorted(analyst_grant["tableAllowlist"]),
            "columnDenylist": analyst_grant["columnDenylist"],
        },
        "restChecks": {
            "adminOpenClaims": 183,
            "adminLossRatio": 0.634820,
            "analystOpenClaims": 183,
            "analystPremiumDenied": 403,
            "analystClaimOpenDateDenied": 403,
            "financeHiddenFromAnalyst": True,
        },
        "mcp": mcp,
        "ontology": ontology,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--phase",
        choices=("pre-source", "complete"),
        required=True,
    )
    args = parser.parse_args()

    coa = Session()
    evidence = {
        "phase": args.phase,
        "preSource": pre_source_checks(coa),
    }
    if args.phase == "complete":
        evidence["complete"] = complete_checks(coa, evidence["preSource"])
    print(json.dumps(evidence, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
