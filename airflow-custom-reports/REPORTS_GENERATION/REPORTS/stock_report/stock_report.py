"""
SI Stock Flow Report (stock indices)

Source : si-stock-index-v1          (every stock record, SENDER's view, status updated on accept)
         si-stock-index-updated-v1  (ACCEPTED records only, RECEIVER's view)
Output : <file_name>.xlsx in the current working directory, 3 sheets
           Province to District   (Regional Facility -> District Facility)
           District to PHU        (District Facility -> Warehouse)
           PHU to Distributor     (Warehouse -> STAFF)
Rows   : one row per RECEIVING facility (one per District / PHU / Distributor), with its
         boundary hierarchy, every flow measure and three reconciliation checks.

Usage  : python si_stock_flow_report.py --campaign_identifier CMP-2026-12-02-000844 \
             --identifier_type campaignNumber --start_date ... --end_date ... \
             --file_name SI_STOCK_FLOW_REPORT [--apply_date_filter] [--cycles 01,02]

Flow (confirmed with the campaign team):
  * Receiver (CL) accepts in full, or partially with reason IN_TRANSIT / STOCK_LOSS /
    STOCK_DAMAGE. The shortfall goes back to the sender (UL) as a new record linked by
    originalIssueClientReferenceId (RETURNED at province level; RETURNED/DAMAGED/LOSS below).
  * UL accepts the shortfall fully or partially (Y):
      LOSS / DAMAGE -> Y is loss/damage, the rest is re-issued to CL.
      IN_TRANSIT    -> everything is re-issued (two records).
  * Re-issues = ISSUED records carrying originalIssueClientReferenceId.
  * Manual returns = RETURNED records raised by CL without originalIssueClientReferenceId.
  * physicalCount = quantity SENT; accepted quantity = additionalDetails.actualQuantityReceived
    (missing -> physicalCount).
  * Loss / Damage Accepted by UL = updated-v1 ACCEPTED records with originalIssueClientReferenceId,
    stockEntryType LOSS + discrepancyReason STOCK_LOSS, or DAMAGED + STOCK_DAMAGE. Quantity =
    physicalCount when originalQuantityReceived is missing, else actualQuantityReceived.
  Valid for data created after originalIssueClientReferenceId was introduced.

Checks per row (0 = balanced):
  Check 1  Issued + Re-issued = Received + In-Transit + Rejected + Shortfall Sent Back
  Check 3  Shortfall Accepted by UL (sent qty) = Loss + Damage + Re-issued
  Check 4  Manual Returns = Manual Returns Accepted + Manual Returns In-Transit
"""

import argparse
import json
import os
import re
import sys
import warnings

from openpyxl import Workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from tqdm import tqdm

# === COMMAND LINE ARGUMENTS ===
parser = argparse.ArgumentParser()
parser.add_argument('--campaign_identifier', default='',
                    help='Campaign identifier (can be campaignNumber or projectTypeId). '
                         'Leave empty to include all campaigns.')
parser.add_argument('--identifier_type', default='campaignNumber',
                    help='Type of identifier: "campaignNumber" or "projectTypeId"')
parser.add_argument('--start_date', default='')
parser.add_argument('--end_date', default='')
parser.add_argument('--file_name', required=True)
parser.add_argument('--apply_date_filter', action='store_true',
                    help='Only count records created inside the start/end window. '
                         'Default is cumulative (whole campaign), which balances end to end.')
parser.add_argument('--cycles', default=os.environ.get("CYCLES", ""),
                    help='Optional comma separated cycle filter, e.g. 01,02 (empty = all cycles)')
args = parser.parse_args()

CAMPAIGN_IDENTIFIER = args.campaign_identifier
IDENTIFIER_TYPE = args.identifier_type
START_DATE = args.start_date
END_DATE = args.end_date
FILE_NAME = args.file_name

# === PATH SETUP ===
file_path = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.append(file_path)

warnings.filterwarnings("ignore", message="Unverified HTTPS request is being made.*")
try:
    import urllib3

    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
except Exception:
    pass

from COMMON_UTILS.custom_date_utils import get_custom_dates_of_reports
from COMMON_UTILS.common_utils import get_resp, es_index_url

# ── CONFIG ────────────────────────────────────────────────────────────────────
ES_STOCK_INDEX      = es_index_url("stock-index-v1")   # removed si
ES_STOCK_UPD_INDEX  = es_index_url("stock-index-updated-v1")    #removed si

AGG_PAGE_SIZE       = 1000           # composite buckets per request

# === CAMPAIGN FILTER ===
if CAMPAIGN_IDENTIFIER:
    if IDENTIFIER_TYPE == "projectTypeId":
        CAMPAIGN_FILTER_FIELD = "Data.projectTypeId.keyword"
        print(f"Using projectTypeId filter: {CAMPAIGN_IDENTIFIER}")
    else:
        CAMPAIGN_FILTER_FIELD = "Data.campaignNumber.keyword"
        print(f"Using campaignNumber filter: {CAMPAIGN_IDENTIFIER}")
else:
    CAMPAIGN_FILTER_FIELD = None
    print("No campaign identifier provided — including all campaigns.")

# Date filter on Data.@timestamp (record CREATION time on the device, not acceptance time).
#   False -> cumulative: every record in the campaign; checks balance end to end (recommended)
#   True  -> only records created inside the start/end window; shortfalls /
#            re-issues created outside the window are excluded, so checks can be non-zero
APPLY_DATE_FILTER   = args.apply_date_filter

# Optional cycle filter, e.g. --cycles 01,02 (empty = all cycles)
SELECTED_CYCLES     = [c for c in args.cycles.split(",") if c]

LINKS = [
    # (sheet name, UL facilityType, CL facilityType, boundary columns for the receiver,
    #  UL label, CL label -- the labels replace "UL" / "CL" in the sheet headers)
    ("Province to District", "Regional Facility", "District Facility",
     ["country", "province", "district"], "Province", "District"),
    ("District to PHU", "District Facility", "Warehouse",
     ["country", "province", "district", "chiefdom", "phu"], "District", "PHU"),
    ("PHU to Distributor", "Warehouse", "STAFF",
     ["country", "province", "district", "chiefdom", "phu", "distributionPoint"], "PHU", "Staff"),
]
BOUNDARY_KEYS = ["country", "province", "district", "chiefdom", "phu", "distributionPoint"]

# ── Report dates ──────────────────────────────────────────────────────────────
# get_custom_dates_of_reports() returns (lte_millis, gte_millis, start_str, end_str)
lte_time, gte_time, gte_iso, lte_iso = get_custom_dates_of_reports(START_DATE, END_DATE)

# ── Output path ───────────────────────────────────────────────────────────────
output_path = os.path.join(os.getcwd(), f"{FILE_NAME}.xlsx")


# =============================================================================
#  HELPERS
# =============================================================================

def _iso_to_es(iso_str: str) -> str:
    """Convert 'YYYY-MM-DD HH:MM:SS+TZ' -> ES string (same behaviour as other reports)."""
    return iso_str.replace(" ", "T").split("+")[0] + ".000Z"


def _clean(value):
    if value is None:
        return ""
    if isinstance(value, (list, tuple)):
        value = ", ".join(str(v) for v in value)
    elif isinstance(value, dict):
        value = json.dumps(value, ensure_ascii=False)
    if isinstance(value, str):
        return ILLEGAL_CHARACTERS_RE.sub("", value)
    return value


def T(field, value):
    return {"term": {field: value}}


def TS(field, values):
    return {"terms": {field: values}}


def F(*must, not_=()):
    return {"bool": {"must": list(must), "must_not": list(not_)}}


# ── field names ───────────────────────────────────────────────────────────────
F_FAC_ID, F_FAC_NAME = "Data.facilityId.keyword", "Data.facilityName.keyword"
F_TX_ID, F_TX_NAME   = "Data.transactingFacilityId.keyword", "Data.transactingFacilityName.keyword"
F_TYPE   = "Data.additionalDetails.stockEntryType.keyword"
F_STATUS = "Data.additionalDetails.status.keyword"
F_REASON = "Data.additionalDetails.discrepancyReason.keyword"
F_ORIG   = "Data.additionalDetails.originalIssueClientReferenceId.keyword"
F_CYCLE  = "Data.additionalDetails.cycleIndex.keyword"

ORIG_EXISTS     = {"exists": {"field": F_ORIG}}
SHORTFALL_TYPES = TS(F_TYPE, ["RETURNED", "DAMAGED", "LOSS"])
ISSUED, RETURNED = T(F_TYPE, "ISSUED"), T(F_TYPE, "RETURNED")
IN_TRANSIT, ACCEPTED, REJECTED = (T(F_STATUS, "IN_TRANSIT"), T(F_STATUS, "ACCEPTED"),
                                  T(F_STATUS, "REJECTED"))

SUM_SENT     = {"sum": {"field": "Data.physicalCount"}}
# Accepted quantity = actualQuantityReceived; when it is missing OR 0 (full acceptance /
# legacy zero-accept), fall back to physicalCount. Same logic as the campaign team's queries.
SUM_ACCEPTED = {"sum": {"script": {"lang": "painless", "source": (
    "double actual = doc['Data.additionalDetails.actualQuantityReceived'].size() == 0 ? 0 "
    ": doc['Data.additionalDetails.actualQuantityReceived'].value; "
    "if (actual == 0) { return doc['Data.physicalCount'].size() == 0 ? 0 "
    ": doc['Data.physicalCount'].value; } return actual;")}}}
# Loss / Damage accepted by UL: a partial acceptance is marked by originalQuantityReceived.
#   originalQuantityReceived missing -> full acceptance -> physicalCount
#   originalQuantityReceived present -> partial         -> actualQuantityReceived (missing -> 0)
SUM_LOSS_DAMAGE = {"sum": {"script": {"lang": "painless", "source": (
    "if (doc['Data.additionalDetails.originalQuantityReceived'].size() == 0) { "
    "return doc['Data.physicalCount'].size() == 0 ? 0 : doc['Data.physicalCount'].value; } "
    "else { return doc['Data.additionalDetails.actualQuantityReceived'].size() == 0 ? 0 "
    ": doc['Data.additionalDetails.actualQuantityReceived'].value; }")}}}


# =============================================================================
#  1. THE FOUR FETCHES PER LINK
#     fac  = which level the document's facilityId is (UL or CL)
#     side = "down": facility is UL, transacting is CL ; "up": the reverse
# =============================================================================

FETCHES = {
    "issued": {        # v1, UL -> CL (sender view)
        "url": ES_STOCK_INDEX, "fac": "UL", "sum": SUM_SENT, "boundary": False,
        "measures": {
            "Issued (first-time)":           F(ISSUED, not_=[ORIG_EXISTS]),
            "Re-issued":                     F(ISSUED, ORIG_EXISTS),
            "In-Transit to CL (first-time)": F(ISSUED, IN_TRANSIT, not_=[ORIG_EXISTS]),
            "In-Transit to CL (re-issue)":   F(ISSUED, IN_TRANSIT, ORIG_EXISTS),
            "Rejected by CL":                F(ISSUED, REJECTED),
        },
    },
    "received": {      # updated-v1, accepted by CL (receiver view)
        "url": ES_STOCK_UPD_INDEX, "fac": "CL", "sum": SUM_ACCEPTED, "boundary": True,
        "measures": {
            "Received by CL":            F(ISSUED, ACCEPTED),
            "Received by CL (re-issue)": F(ISSUED, ACCEPTED, ORIG_EXISTS),
        },
    },
    "sent_back": {     # v1, CL -> UL (CL is the sender)
        "url": ES_STOCK_INDEX, "fac": "CL", "sum": SUM_SENT, "boundary": True,
        "measures": {
            "Shortfall Sent Back":                 F(SHORTFALL_TYPES, ORIG_EXISTS),
            "Shortfall - In-Transit reason":       F(SHORTFALL_TYPES, ORIG_EXISTS, T(F_REASON, "IN_TRANSIT")),
            "Shortfall - Damage reason":           F(SHORTFALL_TYPES, ORIG_EXISTS, T(F_REASON, "STOCK_DAMAGE")),
            "Shortfall - Loss reason":             F(SHORTFALL_TYPES, ORIG_EXISTS, T(F_REASON, "STOCK_LOSS")),
            "Shortfall Pending at UL":             F(SHORTFALL_TYPES, ORIG_EXISTS, IN_TRANSIT),
            "Shortfall Accepted by UL (sent qty)": F(SHORTFALL_TYPES, ORIG_EXISTS, ACCEPTED),
            "Manual Returns by CL":                F(RETURNED, not_=[ORIG_EXISTS]),
            "Manual Returns In-Transit":           F(RETURNED, IN_TRANSIT, not_=[ORIG_EXISTS]),
            "Adjustment - Excess":                 F(T(F_TYPE, "EXCESS")),
            "Adjustment - Less":                   F(T(F_TYPE, "LESS")),
            "_unlinked_loss_damage":               F(TS(F_TYPE, ["DAMAGED", "LOSS"]), not_=[ORIG_EXISTS]),
        },
    },
    "ul_accepted": {   # updated-v1, accepted by UL (UL is the receiver)
        "url": ES_STOCK_UPD_INDEX, "fac": "UL", "sum": SUM_ACCEPTED, "boundary": False,
        "measures": {
            "Manual Returns Accepted by UL":       F(RETURNED, ACCEPTED, not_=[ORIG_EXISTS]),
            "In-Transit Shortfall Accepted by UL": F(ORIG_EXISTS, T(F_REASON, "IN_TRANSIT"),
                                                     RETURNED, ACCEPTED),
        },
        # same documents, but summed with SUM_LOSS_DAMAGE instead of SUM_ACCEPTED
        "measures_alt": {
            "sum": SUM_LOSS_DAMAGE,
            "measures": {
                "Loss Accepted by UL":   F(ORIG_EXISTS, T(F_REASON, "STOCK_LOSS"),
                                           T(F_TYPE, "LOSS"), ACCEPTED),
                "Damage Accepted by UL": F(ORIG_EXISTS, T(F_REASON, "STOCK_DAMAGE"),
                                           T(F_TYPE, "DAMAGED"), ACCEPTED),
            },
        },
    },
}

VALUE_COLS = [
    "Issued (first-time)", "Re-issued",
    "Received by CL", "Received by CL (re-issue)",
    "In-Transit to CL (first-time)", "In-Transit to CL (re-issue)", "Rejected by CL",
    "Shortfall Sent Back", "Shortfall - In-Transit reason", "Shortfall - Damage reason",
    "Shortfall - Loss reason", "Shortfall Pending at UL", "Shortfall Accepted by UL (sent qty)",
    "In-Transit Shortfall Accepted by UL", "Loss Accepted by UL", "Damage Accepted by UL",
    "Manual Returns by CL", "Manual Returns In-Transit", "Manual Returns Accepted by UL",
]
STAFF_ONLY_COLS = ["Adjustment - Excess", "Adjustment - Less"]
CHECK_COLS = ["Check 1 Diff", "Check 3 Diff", "Check 4 Diff"]

EXPECTED_TYPE_STATUS = {
    "issued":      {("ISSUED", s) for s in ("IN_TRANSIT", "ACCEPTED", "REJECTED")},
    "received":    {(t, "ACCEPTED") for t in ("ISSUED", "RETURNED", "DAMAGED", "LOSS")},
    "sent_back":   {(t, s) for t in ("RETURNED", "DAMAGED", "LOSS")
                    for s in ("IN_TRANSIT", "ACCEPTED", "REJECTED")}
                   | {("EXCESS", "RECEIVED"), ("LESS", "LOST")},
    "ul_accepted": {(t, "ACCEPTED") for t in ("ISSUED", "RETURNED", "DAMAGED", "LOSS")},
}


# =============================================================================
#  2. FETCH  (composite aggregation per receiving facility, paged with after_key)
# =============================================================================

def build_query(fetch, ul_type, cl_type, after=None):
    fac_type, tx_type = (ul_type, cl_type) if fetch["fac"] == "UL" else (cl_type, ul_type)
    must = [
        T("Data.facilityType.keyword", fac_type),
        T("Data.transactingFacilityType.keyword", tx_type),
    ]
    if CAMPAIGN_FILTER_FIELD:
        must.insert(0, T(CAMPAIGN_FILTER_FIELD, CAMPAIGN_IDENTIFIER))
    if APPLY_DATE_FILTER:
        must.append({"range": {"Data.@timestamp": {"gte": _iso_to_es(gte_iso),
                                                   "lte": _iso_to_es(lte_iso)}}})
    if SELECTED_CYCLES:
        must.append(TS(F_CYCLE, SELECTED_CYCLES))

    # CL is the transacting side when the document's facility is UL, and vice versa
    cl_id, cl_nm, ul_nm = ((F_TX_ID, F_TX_NAME, F_FAC_NAME) if fetch["fac"] == "UL"
                           else (F_FAC_ID, F_FAC_NAME, F_TX_NAME))
    aggs = {
        "cl_name": {"terms": {"field": cl_nm, "size": 1}},
        "ul_name": {"terms": {"field": ul_nm, "size": 10}},
        "measures": {"filters": {"filters": fetch["measures"]}, "aggs": {"qty": fetch["sum"]}},
        **({"measures_alt": {"filters": {"filters": fetch["measures_alt"]["measures"]},
                             "aggs": {"qty": fetch["measures_alt"]["sum"]}}}
           if "measures_alt" in fetch else {}),
        "types": {"terms": {"field": F_TYPE, "size": 20, "missing": "(missing)"},
                  "aggs": {"status": {"terms": {"field": F_STATUS, "size": 20,
                                                "missing": "(missing)"}}}},
    }
    if fetch["boundary"]:
        for k in BOUNDARY_KEYS:
            aggs[f"b_{k}"] = {"terms": {"field": f"Data.boundaryHierarchy.{k}.keyword", "size": 5}}

    composite = {"size": AGG_PAGE_SIZE,
                 "sources": [{"cl": {"terms": {"field": cl_id, "missing_bucket": True}}}]}
    if after:
        composite["after"] = after
    return {"size": 0, "query": {"bool": {"must": must}},
            "aggs": {"recv": {"composite": composite, "aggs": aggs}}}


def fetch(fetch_key, ul_type, cl_type, desc, unexpected):
    spec = FETCHES[fetch_key]
    out, after = {}, None
    with tqdm(desc=f"Fetching {desc}", unit="facility", colour="cyan") as pbar:
        while True:
            resp = get_resp(spec["url"], build_query(spec, ul_type, cl_type, after), True)
            if not resp or resp.status_code != 200:
                detail = resp.text[:500] if resp else "no response"
                raise RuntimeError(f"{desc}: ES request failed: "
                                   f"{getattr(resp, 'status_code', 'no response')} {detail}")
            agg = resp.json().get("aggregations", {}).get("recv", {})
            buckets = agg.get("buckets", [])
            if not buckets:
                break
            for b in buckets:
                cl_id = b.get("key", {}).get("cl") or ""
                names = b.get("cl_name", {}).get("buckets", [])
                rec = {
                    "cl_name": names[0]["key"] if names else "",
                    "ul_names": {x["key"] for x in b.get("ul_name", {}).get("buckets", [])},
                    "values": {m: (mb.get("qty", {}).get("value") or 0)
                               for agg_name in ("measures", "measures_alt")
                               for m, mb in b.get(agg_name, {}).get("buckets", {}).items()},
                    "boundary": {},
                }
                if spec["boundary"]:
                    for k in BOUNDARY_KEYS:
                        vals = b.get(f"b_{k}", {}).get("buckets", [])
                        rec["boundary"][k] = vals[0]["key"] if vals else ""
                        if len(vals) > 1:
                            print(f"[WARNING] {desc}: {rec['cl_name']} recorded under >1 {k}: "
                                  f"{[v['key'] for v in vals]} (most frequent kept)")
                for tb in b.get("types", {}).get("buckets", []):
                    for sb in tb.get("status", {}).get("buckets", []):
                        if (tb["key"], sb["key"]) not in EXPECTED_TYPE_STATUS[fetch_key]:
                            k = (fetch_key, tb["key"], sb["key"])
                            unexpected[k] = unexpected.get(k, 0) + sb["doc_count"]
                out[cl_id] = rec
            pbar.update(len(buckets))
            after = agg.get("after_key")
            if not after:
                break
    print(f"[INFO] {desc}: {len(out):,} receiving facilities")
    return out


# =============================================================================
#  3. BUILD ONE SHEET
# =============================================================================

def label_header(header, ul_label, cl_label):
    """Replace the generic UL / CL tokens with the actual level names for this sheet."""
    header = {"Receiving Facility": f"{cl_label} Name",
              "Sent From": f"Sent From ({ul_label})",
              "Issued (first-time)": "Issued by UL (first-time)",
              "Re-issued": "Re-issued by UL",
              "Shortfall Sent Back": "Shortfall Sent Back by CL",
              "Manual Returns In-Transit": "Manual Returns In-Transit to UL"}.get(header, header)
    header = re.sub(r"\bUL\b", ul_label, header)
    return re.sub(r"\bCL\b", cl_label, header)


def build_link(sheet, ul_type, cl_type, boundary_cols):
    print(f"\n[INFO] ===== {sheet}  ({ul_type} -> {cl_type}) =====")
    unexpected = {}
    parts = {k: fetch(k, ul_type, cl_type, f"{sheet} / {k}", unexpected) for k in FETCHES}

    for (fk, typ, status), n in sorted(unexpected.items()):
        print(f"[WARNING] {sheet} / {fk}: {n:,} docs with unexpected type/status "
              f"{typ}/{status} - not mapped to any column")

    value_cols = VALUE_COLS + (STAFF_ONLY_COLS if cl_type == "STAFF" else [])
    headers = boundary_cols + ["Receiving Facility", "Sent From"] + value_cols + CHECK_COLS

    rows, unlinked = [], 0
    all_ids = set().union(*(p.keys() for p in parts.values()))
    for cl_id in all_ids:
        recs = [parts[k][cl_id] for k in FETCHES if cl_id in parts[k]]
        v = {}
        for r in recs:
            v.update(r["values"])
        g = lambda c: v.get(c, 0) or 0
        unlinked += g("_unlinked_loss_damage")

        # receiver boundary: from its own acceptances first, then from what it sent back
        bnd = {}
        for k in ("received", "sent_back"):
            for key, val in parts[k].get(cl_id, {}).get("boundary", {}).items():
                if val and not bnd.get(key):
                    bnd[key] = val

        name = next((r["cl_name"] for r in recs if r["cl_name"]), cl_id)
        sent_from = ", ".join(sorted(set().union(*(r["ul_names"] for r in recs))))

        checks = {
            "Check 1 Diff": (g("Issued (first-time)") + g("Re-issued") - g("Received by CL")
                             - g("In-Transit to CL (first-time)") - g("In-Transit to CL (re-issue)")
                             - g("Rejected by CL") - g("Shortfall Sent Back")),
            "Check 3 Diff": (g("Shortfall Accepted by UL (sent qty)") - g("Loss Accepted by UL")
                             - g("Damage Accepted by UL") - g("Re-issued")),
            "Check 4 Diff": (g("Manual Returns by CL") - g("Manual Returns Accepted by UL")
                             - g("Manual Returns In-Transit")),
        }
        row = ([bnd.get(c, "") for c in boundary_cols] + [name, sent_from]
               + [int(round(g(c))) for c in value_cols]
               + [int(round(checks[c])) for c in CHECK_COLS])
        rows.append(row)

    rows.sort(key=lambda r: [str(x) for x in r[:len(boundary_cols) + 1]])

    if unlinked:
        print(f"[WARNING] {sheet}: {unlinked:,.0f} units on DAMAGED/LOSS records WITHOUT "
              f"originalIssueClientReferenceId (pre-fix data?) - not counted as shortfall")
    for i, chk in enumerate(CHECK_COLS):
        idx = len(headers) - len(CHECK_COLS) + i
        bad = [(r[len(boundary_cols)], r[idx]) for r in rows if r[idx] != 0]
        if bad:
            print(f"[WARNING] {sheet}: {chk} non-zero on {len(bad):,} facility(ies), "
                  f"net {sum(b[1] for b in bad):,}: {bad[:10]}")
    print(f"[INFO] {sheet}: {len(rows):,} rows")
    return headers, rows


# =============================================================================
#  4. GENERATE REPORT
# =============================================================================

def generate_report() -> None:
    print(f"[INFO] Report start: {gte_iso}")
    print(f"[INFO] Report end  : {lte_iso}")
    print(f"[INFO] Date filter : "
          f"{'ON (Data.@timestamp within the window above)' if APPLY_DATE_FILTER else 'OFF (cumulative, whole campaign)'}")
    print(f"[INFO] Campaign    : {CAMPAIGN_IDENTIFIER or '(all)'}")
    print(f"[INFO] Cycles      : {','.join(SELECTED_CYCLES) if SELECTED_CYCLES else '(all)'}")

    wb = Workbook()
    wb.remove(wb.active)
    for sheet, ul_type, cl_type, boundary_cols, ul_label, cl_label in LINKS:
        headers, rows = build_link(sheet, ul_type, cl_type, boundary_cols)
        headers = [label_header(h, ul_label, cl_label) for h in headers]
        ws = wb.create_sheet(title=sheet[:31])
        ws.append(headers)
        for r in rows:
            ws.append([_clean(x) for x in r])
        ws.freeze_panes = "A2"
        ws.auto_filter.ref = ws.dimensions
        if rows:
            n_val = len(headers) - len(boundary_cols) - 2
            totals = [sum(r[len(boundary_cols) + 2 + j] for r in rows) for j in range(n_val)]
            print(f"[INFO] {sheet} totals: "
                  + ", ".join(f"{h}={t:,}" for h, t in zip(headers[len(boundary_cols) + 2:], totals)))

    wb.save(output_path)
    print(f"\n[INFO] Report saved: {output_path}")


# =============================================================================
#  ENTRY POINT
# =============================================================================

if __name__ == "__main__":
    try:
        generate_report()
        print("[SUCCESS] Report generation completed.")
    except Exception as exc:
        import traceback
        print(f"[ERROR] Report generation failed: {exc}")
        traceback.print_exc()
        sys.exit(1)
