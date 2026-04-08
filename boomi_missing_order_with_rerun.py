"""
boomi_order_verification.py
----------------------------
Verifies that every Reference# published by the first Boomi process
(LB_LBSFTP_to_SQS:PUB: ROM_US_Web_Orders _ SFRA  → connectorType=amazonsqs)
appears in the second process
(LB_SQS:SUB_to_ROMAPI_ROM_US_Web_Orders          → connectorType=http)
within a +5-minute extended window.

Environment variables required:
    accountId   – Boomi account ID
    authToken   – base64-encoded "user:token" string (pre-encoded)

Exit codes:
    0 – all references matched
    1 – one or more references missing (reruns triggered)
    2 – unexpected script error
"""

import base64
import json
import logging
import os
import ssl
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import certifi  # pip install certifi

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

ACCOUNT_ID: str = os.environ.get("accountId", "YOUR_ACCOUNT_ID")
AUTH_TOKEN: str = os.environ.get("authToken", "YOUR_AUTH_TOKEN")

BASE_URL: str = f"https://api.boomi.com/api/rest/v1/{ACCOUNT_ID}"
WORKSPACE: str = os.path.join(os.getcwd(), "missing_order_log")

FIRST_PROCESS_NAME: str  = "LB_LBSFTP_to_SQS:PUB: ROM_US_Web_Orders _ SFRA"
SECOND_PROCESS_NAME: str = "LB_SQS:SUB_to_ROMAPI_ROM_US_Web_Orders"
ATOM_NAME: str           = "spg_qa_lucky_molecule_01"

FIRST_CONNECTOR_TYPE: str  = "amazonsqs"
SECOND_CONNECTOR_TYPE: str = "http"

SECOND_WINDOW_EXTRA_MINS: int = 5  # extend end of window for second process

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------

Path(WORKSPACE).mkdir(parents=True, exist_ok=True)

log_file = Path(WORKSPACE) / f"verification_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_file),
    ],
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Auth & HTTP helpers  (matches existing pattern in your codebase)
# ---------------------------------------------------------------------------

def basic_auth_header() -> str:
    return "Basic " + base64.b64encode(AUTH_TOKEN.encode("utf-8")).decode("ascii")


def call_api(url: str, payload_dict=None, query_token: str = None) -> dict:
    """
    If query_token is provided  -> /queryMore style request (raw string, not JSON).
    If payload_dict is provided -> POST with JSON body.
    """
    headers = {
        "Accept": "application/json",
        "Authorization": basic_auth_header(),
    }

    if query_token:
        payload = query_token.encode()
        headers["Content-Type"] = "text/plain"
    else:
        payload = json.dumps(payload_dict or {}).encode()
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    ctx = ssl.create_default_context(cafile=certifi.where())

    with urllib.request.urlopen(req, context=ctx) as resp:
        raw = resp.read()
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = {}
        (Path(WORKSPACE) / "out.json").write_bytes(raw)
        return parsed

# ---------------------------------------------------------------------------
# Time window helpers
# ---------------------------------------------------------------------------

def get_time_window(extra_end_minutes: int = 0):
    """Return (start, end) as ISO-8601 UTC strings for the last hour."""
    now   = datetime.now(timezone.utc)
    start = now - timedelta(hours=1)
    end   = now + timedelta(minutes=extra_end_minutes)
    fmt   = "%Y-%m-%dT%H:%M:%SZ"
    return start.strftime(fmt), end.strftime(fmt)

# ---------------------------------------------------------------------------
# Boomi API query builders
# ---------------------------------------------------------------------------

def build_execution_record_payload(process_name: str, start: str, end: str) -> dict:
    return {
        "QueryFilter": {
            "expression": {
                "operator": "and",
                "nestedExpression": [
                    {
                        "argument": [process_name],
                        "operator": "EQUALS",
                        "property": "processName",
                    },
                    {
                        "argument": [start, end],
                        "operator": "BETWEEN",
                        "property": "executionTime",
                    },
                    {
                        "argument": [ATOM_NAME],
                        "operator": "EQUALS",
                        "property": "atomName",
                    },
                    {
                        "argument": ["0"],
                        "operator": "NOTEQUALS",
                        "property": "outboundDocumentCount",
                    },
                ],
            }
        }
    }


def build_connector_record_payload(execution_id: str, connector_type: str) -> dict:
    return {
        "QueryFilter": {
            "expression": {
                "operator": "and",
                "nestedExpression": [
                    {
                        "argument": [execution_id],
                        "operator": "EQUALS",
                        "property": "executionId",
                    },
                    {
                        "argument": [connector_type],
                        "operator": "EQUALS",
                        "property": "connectorType",
                    },
                ],
            }
        }
    }

# ---------------------------------------------------------------------------
# Paginated query helpers
# ---------------------------------------------------------------------------

def fetch_all_execution_ids(process_name: str, start: str, end: str) -> list[str]:
    """
    Query ExecutionRecord and return a list of executionIds.
    Handles pagination via queryToken / queryMore.
    """
    url       = f"{BASE_URL}/ExecutionRecord/query"
    query_url = f"{BASE_URL}/ExecutionRecord/queryMore"
    payload   = build_execution_record_payload(process_name, start, end)

    execution_ids: list[str] = []
    page = 0

    log.info("  Querying ExecutionRecord  process='%s'  window=[%s -> %s]", process_name, start, end)
    data = call_api(url, payload_dict=payload)

    while True:
        results = data.get("result", [])
        page += 1
        log.info("    Page %d - got %d execution record(s)", page, len(results))

        for record in results:
            eid = record.get("executionId")
            if eid:
                execution_ids.append(eid)

        query_token = data.get("queryToken")
        if not query_token:
            break  # no more pages

        data = call_api(query_url, query_token=query_token)

    log.info("  Total execution IDs collected: %d", len(execution_ids))
    return execution_ids


def fetch_references_for_execution(execution_id: str, connector_type: str) -> list[str]:
    """
    Query GenericConnectorRecord for one executionId and return
    all Reference# trackedField values found.
    Handles pagination.
    """
    url       = f"{BASE_URL}/GenericConnectorRecord/query"
    query_url = f"{BASE_URL}/GenericConnectorRecord/queryMore"
    payload   = build_connector_record_payload(execution_id, connector_type)

    references: list[str] = []
    page = 0

    data = call_api(url, payload_dict=payload)

    while True:
        results = data.get("result", [])
        page += 1

        for record in results:
            tracked_fields = record.get("trackedFields", {})
            # trackedFields can come back as a dict with a list, or directly as a list
            fields = tracked_fields.get("trackedField", [])
            if isinstance(fields, dict):
                fields = [fields]
            for field in fields:
                if field.get("name") == "Reference#":
                    val = field.get("value")
                    if val:
                        references.append(str(val))

        query_token = data.get("queryToken")
        if not query_token:
            break

        data = call_api(query_url, query_token=query_token)

    return references

# ---------------------------------------------------------------------------
# Rerun API
# ---------------------------------------------------------------------------

def trigger_rerun(execution_id: str, missing_refs: list[str]) -> bool:
    """
    Trigger a rerun for a first-process executionId via the RerunDocument API.
    Called once per unique executionId regardless of how many references are missing
    under that execution.

    Args:
        execution_id : the original first-process executionId to rerun
        missing_refs : list of Reference# values that were missing (for logging only)

    Returns:
        True if rerun was accepted, False if it failed.
    """
    url = f"{BASE_URL}/RerunDocument"
    payload = {
        "@type": "RerunDocument",
        "AllDocuments": {
            "@type": "AllDocuments",
            "documentStatus": "ANY",
        },
        "originalExecutionId": execution_id,
    }

    log.warning(
        "  Triggering rerun  executionId='%s'  missing Reference#s=%s",
        execution_id,
        missing_refs,
    )

    try:
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": basic_auth_header(),
        }
        data = json.dumps(payload).encode()
        req  = urllib.request.Request(url, data=data, headers=headers, method="POST")
        ctx  = ssl.create_default_context(cafile=certifi.where())

        with urllib.request.urlopen(req, context=ctx) as resp:
            status_code = resp.getcode()
            log.info(
                "  Rerun accepted  executionId='%s'  HTTP=%d",
                execution_id, status_code,
            )
            return True

    except urllib.error.HTTPError as e:
        log.error(
            "  Rerun FAILED  executionId='%s'  HTTP=%d  reason='%s'",
            execution_id, e.code, e.reason,
        )
        return False
    except Exception as e:
        log.error(
            "  Rerun FAILED  executionId='%s'  unexpected error: %s",
            execution_id, e,
        )
        return False

# ---------------------------------------------------------------------------
# Main verification logic
# ---------------------------------------------------------------------------

def main() -> int:
    log.info("=" * 70)
    log.info("Boomi Order Verification  -  started at %s UTC",
             datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    log.info("=" * 70)

    # -- Time windows --------------------------------------------------------
    start_first, end_first   = get_time_window(extra_end_minutes=0)
    start_second, end_second = get_time_window(extra_end_minutes=SECOND_WINDOW_EXTRA_MINS)
    log.info("Running on Atom           : %s", ATOM_NAME)
    log.info("First  process window : %s -> %s", start_first,  end_first)
    log.info("Second process window : %s -> %s", start_second, end_second)

    # -- Step 1 : Collect first-process execution IDs ------------------------
    log.info("")
    log.info("STEP 1 - Fetching first process execution IDs")
    first_execution_ids = fetch_all_execution_ids(
        FIRST_PROCESS_NAME, start_first, end_first
    )

    if not first_execution_ids:
        log.warning("No executions found for first process in this window. Exiting.")
        return 0

    # -- Step 2 : Collect Reference# values from first process ---------------
    log.info("")
    log.info("STEP 2 - Collecting Reference# values from first process connector records")

    # Maps  Reference# -> executionId  (for rerun targeting)
    first_ref_to_exec: dict[str, str] = {}

    for eid in first_execution_ids:
        log.info("  Processing executionId: %s", eid)
        refs = fetch_references_for_execution(eid, FIRST_CONNECTOR_TYPE)
        log.info("    Found %d Reference# value(s): %s", len(refs), refs)
        for ref in refs:
            first_ref_to_exec[ref] = eid

    all_first_references: set[str] = set(first_ref_to_exec.keys())
    log.info("Unique Reference# values from first process: %d -> %s",
             len(all_first_references), sorted(all_first_references))

    # -- Step 3 : Collect second-process execution IDs -----------------------
    log.info("")
    log.info("STEP 3 - Fetching second process execution IDs")
    second_execution_ids = fetch_all_execution_ids(
        SECOND_PROCESS_NAME, start_second, end_second
    )

    # -- Step 4 : Collect Reference# values from second process --------------
    log.info("")
    log.info("STEP 4 - Collecting Reference# values from second process connector records")

    all_second_references: set[str] = set()

    for eid in second_execution_ids:
        log.info("  Processing executionId: %s", eid)
        refs = fetch_references_for_execution(eid, SECOND_CONNECTOR_TYPE)
        log.info("    Found %d Reference# value(s): %s", len(refs), refs)
        all_second_references.update(refs)

    log.info("Unique Reference# values from second process: %d -> %s",
             len(all_second_references), sorted(all_second_references))

    # -- Step 5 : Compare & identify missing references ----------------------
    log.info("")
    log.info("STEP 5 - Comparing reference sets")

    # Second process may add an arbitrary prefix to Reference# values
    # (e.g. "*113562923" vs "113562923"), so we match by suffix instead
    # of exact equality.
    matched_refs: set[str] = set()
    missing_refs: set[str] = set()

    for ref in all_first_references:
        found = any(second_ref.endswith(ref) for second_ref in all_second_references)
        if found:
            matched_refs.add(ref)
        else:
            missing_refs.add(ref)

    log.info("  Matched  : %d -> %s", len(matched_refs), sorted(matched_refs))
    log.info("  Missing  : %d -> %s", len(missing_refs), sorted(missing_refs))

    # -- Step 6 : Trigger reruns for missing references ----------------------
    rerun_success_count = 0
    rerun_failed_count  = 0

    if missing_refs:
        log.warning("")
        log.warning("STEP 6 - Triggering reruns for %d missing reference(s)", len(missing_refs))

        # Group missing references by their originating executionId so we only
        # call the rerun API once per executionId, even if multiple references
        # from the same execution are missing.
        exec_to_missing_refs: dict[str, list[str]] = {}
        for ref in sorted(missing_refs):
            origin_exec = first_ref_to_exec.get(ref, "UNKNOWN")
            exec_to_missing_refs.setdefault(origin_exec, []).append(ref)

        log.warning(
            "  Unique executionId(s) to rerun: %d -> %s",
            len(exec_to_missing_refs),
            list(exec_to_missing_refs.keys()),
        )

        for exec_id, refs in exec_to_missing_refs.items():
            success = trigger_rerun(execution_id=exec_id, missing_refs=refs)
            if success:
                rerun_success_count += 1
            else:
                rerun_failed_count += 1
    else:
        log.info("")
        log.info("STEP 6 - All references matched. No reruns needed.")

    # -- Summary -------------------------------------------------------------
    log.info("")
    log.info("=" * 70)
    log.info("SUMMARY")
    log.info("  First  process executions  : %d", len(first_execution_ids))
    log.info("  Second process executions  : %d", len(second_execution_ids))
    log.info("  Total unique Reference#    : %d", len(all_first_references))
    log.info("  Matched                    : %d", len(matched_refs))
    log.info("  Missing                    : %d", len(missing_refs))
    log.info("  Reruns triggered (success) : %d", rerun_success_count)
    log.info("  Reruns triggered (failed)  : %d", rerun_failed_count)
    log.info("  Log file                   : %s", log_file)
    log.info("=" * 70)

    return 1 if missing_refs else 0


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    try:
        exit_code = main()
        sys.exit(exit_code)
    except Exception as exc:
        log.exception("Unexpected error: %s", exc)
        sys.exit(2)
