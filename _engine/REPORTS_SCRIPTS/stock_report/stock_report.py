"""
STOCK REPORT BY PRODUCT -- central, common to every state.

One sheet per Product. Each sheet has one row per Health Facility, 16 quantity columns
covering the four movement legs:
    State -> HF, HF -> State (returns), HF -> Staff, Staff -> HF (returns)
plus Country / State / LGA / Ward columns (rows sorted by those, then Health Facility).

Ported from the standalone Sokoto per-product script. Differences, and why:
  * tenant/campaign come from COMMON_UTILS.tenant -- no hardcoded state prefix, ES host,
    campaign number or "SOKOTO" output file name.
  * NO hardcoded cycleIndex clause. COMMON_UTILS.get_resp injects the UI's cycle selection,
    but ONLY when the query carries no cycle clause of its own.
  * the Product > Health Facility nested terms aggregations (sizes 1000 / 2000, silently
    truncating) are replaced by a COMPOSITE aggregation over (product, facility) with
    after-key paging, so no facility or product is ever dropped.
  * a Data.@timestamp range is applied (wide-open in cycle mode, a real bound in
    Custom-date-range mode), same field and source as the other reports.
  * boundary columns: boundaryHierarchy is the location of the RECORDING facility, not the
    transacting one. So per facility the value is taken from the HF -> Staff leg first
    (recorded BY the HF), then Staff -> HF, then State -> HF -- instead of whichever source
    happened to come first. Facilities with blank or conflicting boundaries are logged.
  * the three queries merge on (Product, Health Facility) in one pass.
  * output is written with xlsxwriter (one sheet per product, header row frozen and filtered)
    instead of openpyxl, and each sheet is checked against Excel's row limit.

NOT changed (deliberately): the three facility filters and the 16 column mappings are the
same as the central stock report, so quantities per product add up to its totals.
"""

import os
import re
import sys
import warnings

import pandas as pd
from tqdm import tqdm
from datetime import datetime

# ================= SETUP =================

file_path = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.append(file_path)
warnings.filterwarnings("ignore", message="Unverified HTTPS request is being made.*")

from COMMON_UTILS.common_utils import get_resp
from COMMON_UTILS.custom_date_utils import get_custom_dates_of_reports
from COMMON_UTILS.tenant import PREFIX, CAMPAIGN, es_index

# ===================== CONFIG =====================
# Every tunable for this report lives here.

# --- campaign / cycle ---
CAMPAIGN_NUMBER = CAMPAIGN
# Cycle scoping is applied by COMMON_UTILS.get_resp from the UI selection. Read only to echo.
SELECTED_CYCLES = [c for c in os.environ.get("CYCLES", "").split(",") if c]

# --- reporting window ---
lteTime, gteTime, start_date_str, end_date_str = get_custom_dates_of_reports()

# --- ES index (host defined once, in COMMON_UTILS.tenant) ---
ES_STOCK_INDEX = es_index("stock")

# --- aggregation paging ---
AGG_PAGE_SIZE = 1000          # composite buckets per request
SUB_AGG_SIZE = 20             # stockEntryType / status cardinality is 2 and 3; 20 is slack
BOUNDARY_SUB_AGG_SIZE = 5     # a facility should sit in exactly one place; >1 is logged

# --- facility filters ---
FACILITY_STATE = ["State Facility", "WAREHOUSE"]
FACILITY_STAFF = ["STAFF"]
FACILITY_HF = ["Health Facility", "WAREHOUSE"]

# --- grouping fields ---
GROUP_TRANSACTING = "Data.transactingFacilityName.keyword"
GROUP_FACILITY = "Data.facilityName.keyword"
GROUP_PRODUCT = "Data.productName.keyword"

# --- boundary fields on the stock documents ---
BOUNDARY_FIELDS = {
    "Country": "Data.boundaryHierarchy.country.keyword",
    "State": "Data.boundaryHierarchy.state.keyword",
    "LGA": "Data.boundaryHierarchy.lga.keyword",
    "Ward": "Data.boundaryHierarchy.ward.keyword",
}
BOUNDARY_COLS = list(BOUNDARY_FIELDS)

# --- output ---
OUTPUT_DIR = os.environ.get("REPORT_OUT_DIR") or os.path.join(file_path, "FINAL_REPORTS", "STOCK")
OUTPUT_XLSX = "STOCK_REPORT_BY_PRODUCT.xlsx"
MAX_SHEET_NAME_LEN = 31
MAX_EXCEL_ROWS = 1_048_575
# ==================================================


def log(message, level="INFO"):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] [{level}] {message}", flush=True)


# ================= COLUMN MAPS =================
# (stockEntryType, status_or_None) -> output column.
# status_or_None = None means "sum across all statuses for that entry type".

STATE_FACILITY_MAP = {
    ("ISSUED", None):         "Stock Sent by State to HF",
    ("ISSUED", "ACCEPTED"):   "Stock Received by HF from State",
    ("ISSUED", "REJECTED"):   "Stock Rejected by HF from State",
    ("ISSUED", "IN_TRANSIT"): "Stock In-Transit from State to HF",
}

STAFF_FACILITY_MAP = {
    ("RETURNED", None):         "Stock Returned to HF by Staff",
    ("RETURNED", "ACCEPTED"):   "Returned Stock Received by HF",
    ("RETURNED", "REJECTED"):   "Returned Stock Rejected by HF",
    ("RETURNED", "IN_TRANSIT"): "Returned Stock In-Transit to HF",
}

HF_TO_STAFF_MAP = {
    ("ISSUED", None):         "Stock Sent by HF to Staff",
    ("ISSUED", "ACCEPTED"):   "Stock Received by Staff from HF",
    ("ISSUED", "REJECTED"):   "Stock Rejected by Staff from HF",
    ("ISSUED", "IN_TRANSIT"): "Stock In-Transit from HF to Staff",

    ("RETURNED", None):         "Stock Returned by HF to State",
    ("RETURNED", "ACCEPTED"):   "Returned Stock Accepted by State from HF",
    ("RETURNED", "REJECTED"):   "Returned Stock Rejected by State from HF",
    ("RETURNED", "IN_TRANSIT"): "Returned Stock In-Transit from HF to State",
}

VALUE_COLS = [
    # --- State -> HF ---
    "Stock Sent by State to HF",
    "Stock Received by HF from State",
    "Stock Rejected by HF from State",
    "Stock In-Transit from State to HF",

    # --- HF -> State (returns) ---
    "Stock Returned by HF to State",
    "Returned Stock Accepted by State from HF",
    "Returned Stock Rejected by State from HF",
    "Returned Stock In-Transit from HF to State",

    # --- HF -> Staff ---
    "Stock Sent by HF to Staff",
    "Stock Received by Staff from HF",
    "Stock Rejected by Staff from HF",
    "Stock In-Transit from HF to Staff",

    # --- Staff -> HF (returns) ---
    "Stock Returned to HF by Staff",
    "Returned Stock Received by HF",
    "Returned Stock Rejected by HF",
    "Returned Stock In-Transit to HF",
]

FINAL_COLS = BOUNDARY_COLS + ["Health Facility"] + VALUE_COLS

# Boundary precedence when a facility appears in several legs (first non-blank wins)
LEG_PRECEDENCE = ["hf", "staff", "state"]


# ================= FETCH =================

def _build_query(facility_types, group_field, after=None):
    """Composite aggregation over (product, facility).

    NOTE: no cycleIndex clause here on purpose -- get_resp appends the UI selection.
    """
    sub_aggs = {
        name: {"terms": {"field": field, "size": BOUNDARY_SUB_AGG_SIZE}}
        for name, field in BOUNDARY_FIELDS.items()
    }
    sub_aggs["entry_type"] = {
        "terms": {
            "field": "Data.additionalDetails.stockEntryType.keyword",
            "size": SUB_AGG_SIZE,
        },
        "aggs": {
            "status": {
                "terms": {
                    "field": "Data.additionalDetails.status.keyword",
                    "size": SUB_AGG_SIZE,
                },
                "aggs": {"total_quantity": {"sum": {"field": "Data.physicalCount"}}},
            }
        },
    }

    query = {
        "size": 0,
        "query": {
            "bool": {
                "must": [
                    {"term": {"Data.campaignNumber.keyword": CAMPAIGN_NUMBER}},
                    {"range": {"Data.@timestamp": {"gte": gteTime, "lte": lteTime}}},
                    {"terms": {"Data.facilityType.keyword": facility_types}},
                ]
            }
        },
        "aggs": {
            "facilities": {
                "composite": {
                    "size": AGG_PAGE_SIZE,
                    "sources": [
                        {"product": {"terms": {"field": GROUP_PRODUCT, "missing_bucket": True}}},
                        {"hf": {"terms": {"field": group_field}}},
                    ],
                },
                "aggs": sub_aggs,
            }
        },
    }
    if after:
        query["aggs"]["facilities"]["composite"]["after"] = after
    return query


def fetch_buckets(facility_types, group_field, desc):
    """Page a composite aggregation to completion. Returns every bucket."""
    buckets = []
    after = None
    pages = 0
    truncated = 0

    with tqdm(desc=f"  Fetching {desc}", unit="bkt") as pbar:
        while True:
            body = _build_query(facility_types, group_field, after)
            resp = get_resp(ES_STOCK_INDEX, body, es=True)
            if resp is None:
                raise RuntimeError(f"{desc}: no 200 response from Elasticsearch after retries")
            payload = resp.json()
            if "error" in payload:
                raise RuntimeError(f"{desc}: Elasticsearch error: {str(payload['error'])[:500]}")

            agg = payload.get("aggregations", {}).get("facilities", {})
            page = agg.get("buckets", [])
            if not page:
                break

            # Guard: the entryType/status terms aggs must never drop a value.
            for b in page:
                et = b.get("entry_type", {})
                truncated += et.get("sum_other_doc_count", 0) or 0
                for eb in et.get("buckets", []):
                    truncated += (eb.get("status", {}) or {}).get("sum_other_doc_count", 0) or 0

            buckets.extend(page)
            pbar.update(len(page))
            pages += 1

            after = agg.get("after_key")
            if not after:
                break

    if truncated:
        log(f"{desc}: {truncated:,} documents fell outside the entryType/status aggregation "
            f"buckets -- an unexpected value has appeared in the data. "
            f"Raise SUB_AGG_SIZE and investigate.", "WARN")

    log(f"{desc}: {len(buckets):,} product x facility buckets over {pages} page(s)")
    return buckets


def parse_stock_buckets(buckets, column_map, leg, desc):
    """Walk (product, facility) > entry type > status buckets into one row each.
    Boundary values are the bucket's most frequent value per field ('' if none), stored
    under per-leg column names so the three legs can be merged and coalesced."""
    rows = []
    multi = {name: 0 for name in BOUNDARY_COLS}

    for bucket in tqdm(buckets, desc=f"  Parsing {desc}", unit="bkt"):
        key = bucket.get("key", {})
        product = key.get("product")
        row = {
            "Product": "Unknown" if product in (None, "") else product,
            "Health Facility": key.get("hf", ""),
        }

        for name in BOUNDARY_COLS:
            vals = (bucket.get(name, {}) or {}).get("buckets", [])
            if len(vals) > 1:
                multi[name] += 1
            row[f"{name}__{leg}"] = vals[0].get("key", "") if vals else ""

        for col_name in column_map.values():
            row[col_name] = 0

        for entry_bucket in bucket.get("entry_type", {}).get("buckets", []):
            entry_type = entry_bucket.get("key", "")
            entry_total = 0

            for status_bucket in entry_bucket.get("status", {}).get("buckets", []):
                status = status_bucket.get("key", "")
                qty = (status_bucket.get("total_quantity", {}) or {}).get("value", 0) or 0
                entry_total += qty

                mapped = column_map.get((entry_type, status))
                if mapped:
                    row[mapped] += qty

            mapped_total = column_map.get((entry_type, None))
            if mapped_total:
                row[mapped_total] += entry_total

        rows.append(row)

    for name, n in multi.items():
        if n:
            log(f"{desc}: {n:,} buckets recorded under more than one {name} "
                f"(most frequent kept)", "WARN")
    return rows


def _frame(rows, column_map, leg):
    """DataFrame from parsed rows, with the mapped columns guaranteed present."""
    boundary_leg_cols = [f"{name}__{leg}" for name in BOUNDARY_COLS]
    df = pd.DataFrame(rows)
    if df.empty:
        df = pd.DataFrame(columns=["Product", "Health Facility"] + boundary_leg_cols
                          + list(column_map.values()))
    for col in column_map.values():
        if col not in df.columns:
            df[col] = 0
    return df


# ================= OUTPUT =================

def make_sheet_name(name, used_names):
    """Excel sheet names: max 31 chars, no : \\ / ? * [ ], unique (case-insensitive)."""
    clean = re.sub(r'[:\\/?*\[\]]', "-", str(name)).strip() or "Unnamed Product"
    base = clean[:MAX_SHEET_NAME_LEN]
    candidate, n = base, 1
    while candidate.lower() in used_names:
        suffix = f"_{n}"
        candidate = base[:MAX_SHEET_NAME_LEN - len(suffix)] + suffix
        n += 1
    used_names.add(candidate.lower())
    return candidate


def write_workbook(df, out_path):
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    used = set()
    counts = {}

    with pd.ExcelWriter(out_path, engine="xlsxwriter") as writer:
        if df.empty:
            pd.DataFrame(columns=FINAL_COLS).to_excel(writer, sheet_name="No Data", index=False)
            return counts

        for product in tqdm(sorted(df["Product"].unique()), desc="  Writing Excel sheets", unit="product"):
            pdf = df.loc[df["Product"] == product, FINAL_COLS].reset_index(drop=True)
            if len(pdf) > MAX_EXCEL_ROWS:
                log(f"{product}: {len(pdf):,} rows exceeds Excel's limit; sheet truncated.", "WARN")
                pdf = pdf.head(MAX_EXCEL_ROWS)
            sheet = make_sheet_name(product, used)
            pdf.to_excel(writer, sheet_name=sheet, index=False)
            ws = writer.sheets[sheet]
            ws.freeze_panes(1, 0)
            ws.autofilter(0, 0, len(pdf), len(FINAL_COLS) - 1)
            counts[product] = len(pdf)
    return counts


# ================= MAIN =================

def main():
    print(f"Campaign number   : {CAMPAIGN_NUMBER}")
    print(f"Tenant prefix     : {PREFIX}")
    print(f"Cycles            : "
          f"{','.join(SELECTED_CYCLES) if SELECTED_CYCLES else '(none selected - date window applies)'}")
    print(f"Reports start date: {start_date_str}")
    print(f"Reports end date  : {end_date_str}")
    print(f"\n===== Generating report : STOCK BY PRODUCT\n")

    log("[Step 1/5] Fetching State Facility -> HF (ISSUED) ...")
    state_buckets = fetch_buckets(FACILITY_STATE, GROUP_TRANSACTING, "State Facility (ISSUED)")

    log("[Step 2/5] Fetching Staff -> HF (RETURNED) ...")
    staff_buckets = fetch_buckets(FACILITY_STAFF, GROUP_TRANSACTING, "STAFF (RETURNED)")

    log("[Step 3/5] Fetching HF -> Staff movements ...")
    hf_buckets = fetch_buckets(FACILITY_HF, GROUP_FACILITY, "HF -> Staff")

    log("[Step 4/5] Parsing and merging ...")
    state_df = _frame(parse_stock_buckets(state_buckets, STATE_FACILITY_MAP, "state",
                                          "State Facility (ISSUED)"), STATE_FACILITY_MAP, "state")
    staff_df = _frame(parse_stock_buckets(staff_buckets, STAFF_FACILITY_MAP, "staff",
                                          "STAFF (RETURNED)"), STAFF_FACILITY_MAP, "staff")
    hf_df = _frame(parse_stock_buckets(hf_buckets, HF_TO_STAFF_MAP, "hf",
                                       "HF -> Staff"), HF_TO_STAFF_MAP, "hf")

    keys = ["Product", "Health Facility"]
    merged_df = state_df.merge(staff_df, on=keys, how="outer").merge(hf_df, on=keys, how="outer")

    # --- boundary: first non-blank in LEG_PRECEDENCE order, per boundary column ---
    for name in BOUNDARY_COLS:
        part_cols = [f"{name}__{leg}" for leg in LEG_PRECEDENCE]
        for c in part_cols:
            if c not in merged_df.columns:
                merged_df[c] = ""
        parts = merged_df[part_cols].replace("", pd.NA)
        merged_df[name] = parts.bfill(axis=1).iloc[:, 0].fillna("")

        conflicts = parts.apply(lambda r: r.dropna().nunique() > 1, axis=1)
        if conflicts.any():
            sample = merged_df.loc[conflicts, ["Product", "Health Facility"] + part_cols].head(10)
            log(f"{int(conflicts.sum()):,} rows have different {name} values across legs "
                f"(kept in order {LEG_PRECEDENCE}): {sample.to_dict('records')}", "WARN")

    no_lga = merged_df.loc[merged_df["LGA"] == "", "Health Facility"].unique().tolist()
    if no_lga:
        log(f"{len(no_lga):,} facilities have NO LGA on their stock documents "
            f"(left blank): {sorted(no_lga)[:50]}", "WARN")

    for col in VALUE_COLS:
        if col not in merged_df.columns:
            merged_df[col] = 0
    merged_df[VALUE_COLS] = merged_df[VALUE_COLS].fillna(0).astype("int64")

    if not merged_df.empty:
        merged_df["Product"] = merged_df["Product"].fillna("Unknown")
        merged_df = merged_df.sort_values(by=["Product"] + BOUNDARY_COLS + ["Health Facility"]) \
                             .reset_index(drop=True)
    else:
        log("No stock records matched. Writing an empty workbook (headers only) so the "
            "result is visible rather than silently absent.", "WARN")
        merged_df = pd.DataFrame(columns=["Product"] + FINAL_COLS)

    log(f"[Step 5/5] Writing {merged_df['Product'].nunique():,} product sheet(s) ...")
    out_path = os.path.join(OUTPUT_DIR, OUTPUT_XLSX)
    counts = write_workbook(merged_df, out_path)

    log("=" * 60)
    log("STOCK REPORT BY PRODUCT GENERATION COMPLETED")
    log(f"Output File    : {out_path}")
    log(f"Total Products : {len(counts):,}")
    for product, n in counts.items():
        log(f"  - {product:<40} | HF rows: {n:,}")
    for col in VALUE_COLS:
        log(f"{col:<45}: {merged_df[col].sum():,.0f}")


if __name__ == "__main__":
    main()