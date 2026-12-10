import argparse
import os
import sys
import time
import warnings

import pandas as pd
from tqdm import tqdm

# ============================================================================
# CHAD USER / HEALTH FACILITY ACTIVITY REPORTS  (staff, task and stock indices)
#
# Sources : si-project-staff-index-v1, si-project-task-index-v1, si-stock-index-v1
# Output  : two workbooks written to the current working directory
#             <file_name>_user_activity.xlsx
#             <file_name>_healthfacility_activity.xlsx
#           each with the sheets  user_activity  and  warehousemanager_activity.
#
# Same shape as the registration / distribution reports: CLI arguments,
# es_index_url()/es_scroll_url() and common_utils.get_resp() for every ES call,
# ?scroll=10m keep-alive, files written to the current working directory.
#
# The report-building logic (pivots, latest-time columns, boundary lookup, sheet
# layout) is unchanged from the previous version. Changes made for the Airflow-style run:
#   * Campaign / country / cycle come from CLI arguments (no hard-coded values).
#   * Optional --start_date / --end_date filter task and stock docs on Data.@timestamp.
#     When both are empty, no date filter is applied (as before).
#   * A failed scroll request raises instead of crashing on .json() of a None/failed
#     response or silently producing a partial report.
#   * Output goes to the current working directory instead of FINAL_REPORTS/.
# ============================================================================

# === COMMAND LINE ARGUMENTS ===
parser = argparse.ArgumentParser()
parser.add_argument('--campaign_identifier', default='',
                    help='Campaign identifier (can be campaignNumber or projectTypeId). '
                         'Leave empty to include all campaigns.')
parser.add_argument('--identifier_type', default='campaignNumber',
                    help='Type of identifier: "campaignNumber" or "projectTypeId"')
parser.add_argument('--country', default='Sierra Leone',
                    help='Boundary country filter. Leave empty for no country filter.')
parser.add_argument('--cycle_index', default='01',
                    help='additionalDetails.cycleIndex filter for task and stock docs. '
                         'Leave empty for no cycle filter.')
parser.add_argument('--start_date', default='')
parser.add_argument('--end_date', default='')
parser.add_argument('--file_name', required=True,
                    help='Base name; "_user_activity.xlsx" and "_healthfacility_activity.xlsx" are appended.')
parser.add_argument('--scroll_size', type=int, default=int(os.getenv('ACT_SCROLL_SIZE', '10000')),
                    help='Hits per scroll page (default 10000)')
args = parser.parse_args()

CAMPAIGN_IDENTIFIER = args.campaign_identifier
IDENTIFIER_TYPE = args.identifier_type
COUNTRY = args.country
CYCLE_INDEX = args.cycle_index
START_DATE = args.start_date
END_DATE = args.end_date
FILE_NAME = args.file_name
SCROLL_SIZE = max(500, args.scroll_size)

# === PATH SETUP ===
file_path = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.append(file_path)

from COMMON_UTILS.custom_date_utils import get_custom_dates_of_reports
from COMMON_UTILS.common_utils import get_resp, es_index_url, es_scroll_url

warnings.filterwarnings("ignore", message="Unverified HTTPS request is being made.*")
try:
    import urllib3

    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
except Exception:
    pass

# === CONSTANTS ===
ES_SCROLL_API = es_scroll_url()

STAFF_INDEX = es_index_url("project-staff-index-v1")  #removed si
TASK_INDEX = es_index_url("project-task-index-v1")  #removed si
STOCK_INDEX = es_index_url("stock-index-v1")   #removed si

# get_resp() retries non-200s for ~150s, so a keep-alive shorter than that can
# expire mid-retry and lose the whole scroll.
SCROLL_KEEPALIVE = "10m"

DISTRIBUTOR_ROLE = "DISTRIBUTOR"
WAREHOUSE_ROLE = "WAREHOUSE_MANAGER"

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


# === DATE RANGE (optional) ===
def _iso_to_es(iso_str):
    """Convert 'YYYY-MM-DD HH:MM:SS+TZ' -> ES string (same behaviour as other reports)."""
    return iso_str.replace(" ", "T").split("+")[0] + ".000Z"


DATE_RANGE_CLAUSE = None
if START_DATE or END_DATE:
    _lte_unused, _gte_unused, start_date_str, end_date_str = get_custom_dates_of_reports(START_DATE, END_DATE)
    gte_es = _iso_to_es(start_date_str)
    lte_es = _iso_to_es(end_date_str)
    DATE_RANGE_CLAUSE = {"range": {"Data.@timestamp": {"gte": gte_es, "lte": lte_es}}}
    print(f"Reports start date: {start_date_str}")
    print(f"Reports end date  : {end_date_str}")
    print(f"ES date range     : {gte_es} -> {lte_es} (task and stock indices)")
else:
    print("No date range provided — not filtering on date.")

print(f"Country filter    : {COUNTRY or '(none)'}")
print(f"Cycle filter      : {CYCLE_INDEX or '(none)'}")
print(f"ES load profile   : scroll_size={SCROLL_SIZE}")
print("\n===== Generating report : CHAD USER / HEALTH FACILITY ACTIVITY\n")


# === QUERIES ===
def _base_must(with_cycle=False, with_date=False):
    must = []
    if CAMPAIGN_FILTER_FIELD:
        must.append({"term": {CAMPAIGN_FILTER_FIELD: CAMPAIGN_IDENTIFIER}})
    if COUNTRY:
        must.append({"term": {"Data.boundaryHierarchy.country.keyword": {"value": COUNTRY}}})
    if with_cycle and CYCLE_INDEX:
        must.append({"term": {"Data.additionalDetails.cycleIndex": CYCLE_INDEX}})
    if with_date and DATE_RANGE_CLAUSE:
        must.append(DATE_RANGE_CLAUSE)
    return must


# ================= STAFF QUERY =================
# Pulls both roles once; each sheet filters the role it needs.
staff_must = _base_must()
staff_must.insert(1 if CAMPAIGN_FILTER_FIELD else 0,
                  {"terms": {"Data.role.keyword": [DISTRIBUTOR_ROLE, WAREHOUSE_ROLE]}})
staff_query = {
    "size": SCROLL_SIZE,
    "query": {"bool": {"must": staff_must}},
    "_source": [
        "Data.userName",
        "Data.nameOfUser",
        "Data.role",
        "Data.boundaryHierarchy.country",
        "Data.boundaryHierarchy.province",
        "Data.boundaryHierarchy.district",
        "Data.boundaryHierarchy.chiefdom",
        "Data.boundaryHierarchy.phu",
        "Data.boundaryHierarchy.distributionPoint",
    ],
}

# ================= TASK (BENEFICIARY) QUERY -> user_activity sheet =================
task_query = {
    "size": SCROLL_SIZE,
    "query": {"bool": {"must": _base_must(with_cycle=True, with_date=True)}},
    "_source": [
        "Data.userName",
        "Data.nameOfUser",
        "Data.boundaryHierarchy.distributionPoint",
        "Data.taskDates",
        "Data.@timestamp",
        "Data.syncedTimeStamp",
        "Data.additionalDetails.gender",
    ],
}

# ================= STOCK QUERY -> warehousemanager_activity sheet =================
stock_query = {
    "size": SCROLL_SIZE,
    "sort": [{"Data.taskDates": {"order": "desc"}}],
    "query": {"bool": {"must": _base_must(with_cycle=True, with_date=True)}},
    "_source": [
        "Data.userName",
        "Data.nameOfUser",
        "Data.boundaryHierarchy.country",
        "Data.boundaryHierarchy.province",
        "Data.boundaryHierarchy.district",
        "Data.boundaryHierarchy.chiefdom",
        "Data.boundaryHierarchy.phu",
        "Data.boundaryHierarchy.distributionPoint",
        "Data.taskDates",
        "Data.@timestamp",
        "Data.syncedTimeStamp",
    ],
}


# ================= HELPERS =================
def get_nested(d, dotted_key):
    """Fetch a nested value from a dict using dot notation, None if missing."""
    parts = dotted_key.split(".")
    cur = d
    for p in parts:
        if isinstance(cur, dict):
            cur = cur.get(p)
        else:
            return None
    return cur


def scroll_hits(index_url, query, desc):
    """
    Scroll an index through common_utils.get_resp(), yielding one list of hits per
    page. Raises if any request fails, so a partial report is never written.
    """
    resp = get_resp(f"{index_url}?scroll={SCROLL_KEEPALIVE}", query, True)
    if not resp or resp.status_code != 200:
        detail = resp.text[:500] if resp else "no response"
        raise RuntimeError(f"Initial scroll request failed for {desc}: "
                           f"{getattr(resp, 'status_code', 'no response')} {detail}")

    result = resp.json()
    scroll_id = result.get("_scroll_id")
    hits = result.get("hits", {}).get("hits", [])
    total_raw = result.get("hits", {}).get("total", {})
    total = total_raw.get("value", 0) if isinstance(total_raw, dict) else total_raw

    with tqdm(total=total or None, desc=f"  Scrolling {desc}", unit=" rec", dynamic_ncols=True) as pbar:
        fetched = 0
        while hits:
            yield hits
            fetched += len(hits)
            pbar.update(len(hits))
            del hits

            scroll_resp = get_resp(ES_SCROLL_API,
                                   {"scroll": SCROLL_KEEPALIVE, "scroll_id": scroll_id}, True)
            if not scroll_resp or scroll_resp.status_code != 200:
                raise RuntimeError(
                    f"Scroll page failed for {desc} after {fetched:,} records: "
                    f"{getattr(scroll_resp, 'status_code', 'no response')}"
                )
            scroll_result = scroll_resp.json()
            scroll_id = scroll_result.get("_scroll_id", scroll_id)
            hits = scroll_result.get("hits", {}).get("hits", [])
            del scroll_result, scroll_resp


def fetch_staff_data():
    rows = []
    print("\nFetching staff data ...")

    for hits in scroll_hits(STAFF_INDEX, staff_query, "staff"):
        for hit in hits:
            data = hit.get("_source", {}).get("Data", {})
            boundary = data.get("boundaryHierarchy", {})
            rows.append({
                "country": boundary.get("country", ""),
                "province": boundary.get("province", ""),
                "district": boundary.get("district", ""),
                "chiefdom": boundary.get("chiefdom", ""),
                "phu": boundary.get("phu", ""),
                "distributionPoint": boundary.get("distributionPoint", ""),

                "userName": data.get("userName", ""),
                "nameOfUser": data.get("nameOfUser", ""),
                "role": data.get("role", ""),
            })

    print(f"Fetched {len(rows)} staff records")
    return pd.DataFrame(rows)


BOUNDARY_COLS = [
    "country", "province", "district", "chiefdom", "phu", "distributionPoint"
]


def build_boundary_lookup(staff_df):
    """
    distributionPoint -> country/province/district/chiefdom/phu,
    sourced from project-staff.
    Deduped on distributionPoint since boundary hierarchy is a property of the
    distribution point, not of the individual user record.
    """
    if staff_df.empty:
        return pd.DataFrame(columns=BOUNDARY_COLS)

    return (
        staff_df[BOUNDARY_COLS]
        .dropna(subset=["distributionPoint"])
        .drop_duplicates(subset=["distributionPoint"])
    )


def normalize_gender(raw_value):
    """Normalize gender values to 'MALE' / 'FEMALE', or None if missing/unrecognized."""
    if raw_value is None:
        return None
    val = str(raw_value).strip().upper()
    if val in ("MALE", "FEMALE"):
        return val
    return None


def fetch_activity_data(index_url, query, recorded_time_key, gender_key=None, desc="activity"):
    """
    Generic fetch for any index that carries `taskDates` records.

    recorded_time_key: dotted path (relative to Data.*) used to populate the
    'recordedTime' column, e.g. 'syncedTimeStamp'.

    gender_key: optional dotted path (relative to Data.*) used to populate a
    'gender' column, e.g. 'additionalDetails.gender'. Only relevant for
    indices where gender is captured (currently the task index).
    """
    rows = []
    print(f"\nFetching {desc} data ...")

    for hits in scroll_hits(index_url, query, desc):
        for hit in hits:
            data = hit.get("_source", {}).get("Data", {})
            boundary = data.get("boundaryHierarchy", {})
            task_dates = data.get("taskDates")

            if not task_dates:
                continue
            if not isinstance(task_dates, list):
                task_dates = [task_dates]

            gender = normalize_gender(get_nested(data, gender_key)) if gender_key else None

            for task_date in task_dates:
                row = {
                    "distributionPoint": boundary.get("distributionPoint", ""),
                    "userName": data.get("userName", ""),
                    "nameOfUser": data.get("nameOfUser", ""),
                    "taskDate": task_date,
                    "createdTime": data.get("@timestamp"),
                    "recordedTime": get_nested(data, recorded_time_key),
                }
                if gender_key:
                    row["gender"] = gender
                rows.append(row)

    print(f"Fetched {len(rows)} {desc} records")
    df = pd.DataFrame(rows)
    if not df.empty:
        sample = df[["createdTime", "recordedTime"]].dropna(how="all").head(2)
        print(f"Sample raw createdTime/recordedTime values from {desc}:")
        print(sample.to_string(index=False) if not sample.empty else "  (all null)")
    return df


def _to_datetime_ms(series):
    return pd.to_datetime(
        pd.to_numeric(series, errors="coerce"), unit="ms", errors="coerce"
    )


def _to_datetime_flexible(series):
    """
    Handles both epoch-millis values (e.g. 1750000000000) and ISO8601
    date strings (e.g. '2026-06-27T05:12:33.502Z'), since different ES
    fields (@timestamp, syncedTimeStamp, hfReferral.auditDetails.createdTime)
    aren't guaranteed to be stored in the same format.
    """
    numeric_parsed = _to_datetime_ms(series)

    # Fallback to generic parsing wherever numeric parsing failed but the
    # original value wasn't actually null.
    needs_fallback = numeric_parsed.isna() & series.notna()
    if needs_fallback.any():
        fallback_parsed = pd.to_datetime(series[needs_fallback], errors="coerce", utc=True)
        numeric_parsed.loc[needs_fallback] = fallback_parsed.dt.tz_localize(None)

    return numeric_parsed


def build_user_report(staff_df, activity_df):
    """User x taskDate pivot, plus latestActivityTime / latestRecordedTime per user."""
    if activity_df.empty or staff_df.empty:
        return pd.DataFrame()

    activity_df = activity_df.copy()
    activity_df["createdTime"] = _to_datetime_flexible(activity_df["createdTime"])
    activity_df["recordedTime"] = _to_datetime_flexible(activity_df["recordedTime"])
    activity_clean = activity_df.dropna(subset=["userName"])

    if activity_clean.empty:
        return pd.DataFrame()

    user_activity = (
        activity_clean.groupby(["distributionPoint", "userName", "taskDate"])
        .size()
        .reset_index(name="count")
    )

    latest_times = (
        activity_clean.groupby(["distributionPoint", "userName"])
        .agg(
            latestActivityTime=("createdTime", "max"),
            latestRecordedTime=("recordedTime", "max"),
        )
        .reset_index()
    )

    all_staff_users = staff_df[["distributionPoint", "userName"]].drop_duplicates().copy()
    all_dates = sorted(activity_clean["taskDate"].dropna().unique())

    if all_staff_users.empty or not all_dates:
        return pd.DataFrame()

    date_df = pd.DataFrame({"taskDate": all_dates})
    all_staff_users["key"] = 1
    date_df["key"] = 1
    base_df = all_staff_users.merge(date_df, on="key").drop(columns=["key"])

    report = base_df.merge(
        user_activity, on=["distributionPoint", "userName", "taskDate"], how="left"
    )
    report["count"] = report["count"].fillna(0).astype(int)

    report = (
        report.pivot(index=["distributionPoint", "userName"], columns="taskDate", values="count")
        .fillna(0)
        .astype(int)
        .reset_index()
    )

    report = report.merge(latest_times, on=["distributionPoint", "userName"], how="left")
    report["latestActivityTime"] = report["latestActivityTime"].dt.strftime("%Y-%m-%d %H:%M:%S")
    report["latestRecordedTime"] = report["latestRecordedTime"].dt.strftime("%Y-%m-%d %H:%M:%S")

    date_cols = [c for c in report.columns if c not in ["distributionPoint", "userName", "latestActivityTime", "latestRecordedTime"]]

    boundary_lookup = build_boundary_lookup(staff_df)
    report = report.merge(
        boundary_lookup[BOUNDARY_COLS],
        on="distributionPoint",
        how="left",
    )

    ordered_cols = BOUNDARY_COLS + ["userName"] + date_cols + ["latestActivityTime", "latestRecordedTime"]
    report = report[[c for c in ordered_cols if c in report.columns]]

    # sort rows alphabetically by boundary hierarchy
    sort_cols = [c for c in BOUNDARY_COLS if c in report.columns]
    if sort_cols:
        report = report.sort_values(by=sort_cols, na_position="last").reset_index(drop=True)

    return report


def build_healthfacility_report(staff_df, activity_df):
    """DistributionPoint x taskDate pivot, plus latestActivityTime / latestRecordedTime per distribution point.

    Base grid is ALL distribution points from staff_df (project-staff index) -
    same pattern as build_user_report's all_staff_users - so distribution points with
    zero activity still appear with 0s across every date column, instead of
    being silently absent because they had no rows in activity_df.
    """
    if staff_df.empty:
        return pd.DataFrame()

    activity_df = activity_df.copy() if not activity_df.empty else activity_df

    if not activity_df.empty:
        activity_df["createdTime"] = _to_datetime_flexible(activity_df["createdTime"])
        activity_df["recordedTime"] = _to_datetime_flexible(activity_df["recordedTime"])
        activity_clean = activity_df.dropna(subset=["userName"])
    else:
        activity_clean = activity_df

    all_facilities = staff_df[["distributionPoint"]].dropna().drop_duplicates().copy()

    if all_facilities.empty:
        return pd.DataFrame()

    if activity_clean.empty:
        # no activity at all for this sheet - still emit every facility
        # with 0 counts, no date columns since there's no date to pivot on
        report = all_facilities.copy()
        report["latestActivityTime"] = pd.NaT
        report["latestRecordedTime"] = pd.NaT
    else:
        hf_activity = (
            activity_clean.groupby(["distributionPoint", "taskDate"])
            .size()
            .reset_index(name="count")
        )

        latest_times = (
            activity_clean.dropna(subset=["createdTime"])
            .groupby("distributionPoint")
            .agg(
                latestActivityTime=("createdTime", "max"),
                latestRecordedTime=("recordedTime", "max"),
            )
            .reset_index()
        )

        all_dates = sorted(activity_clean["taskDate"].dropna().unique())

        date_df = pd.DataFrame({"taskDate": all_dates})
        all_facilities["key"] = 1
        date_df["key"] = 1
        base_df = all_facilities.merge(date_df, on="key").drop(columns=["key"])
        all_facilities = all_facilities.drop(columns=["key"])

        report = base_df.merge(
            hf_activity, on=["distributionPoint", "taskDate"], how="left"
        )
        report["count"] = report["count"].fillna(0).astype(int)

        report = (
            report.pivot(index="distributionPoint", columns="taskDate", values="count")
            .fillna(0)
            .astype(int)
            .reset_index()
        )

        # re-include facilities that had zero activity rows entirely
        # (pivot only keeps facilities present in base_df, which already
        # includes all of them via the cross join above - but keep this
        # merge as a safety net in case any facility had no date rows)
        report = all_facilities.merge(report, on="distributionPoint", how="left")
        date_cols_check = [c for c in report.columns if c not in ["distributionPoint"]]
        report[date_cols_check] = report[date_cols_check].fillna(0)
        for c in date_cols_check:
            report[c] = report[c].astype(int)

        report = report.merge(latest_times, on="distributionPoint", how="left")

    if "latestActivityTime" in report.columns and pd.api.types.is_datetime64_any_dtype(report["latestActivityTime"]):
        report["latestActivityTime"] = report["latestActivityTime"].dt.strftime("%Y-%m-%d %H:%M:%S")
    if "latestRecordedTime" in report.columns and pd.api.types.is_datetime64_any_dtype(report["latestRecordedTime"]):
        report["latestRecordedTime"] = report["latestRecordedTime"].dt.strftime("%Y-%m-%d %H:%M:%S")

    date_cols = [c for c in report.columns if c not in ["distributionPoint", "latestActivityTime", "latestRecordedTime"]]

    boundary_lookup = build_boundary_lookup(staff_df)
    report = report.merge(
        boundary_lookup[BOUNDARY_COLS],
        on="distributionPoint",
        how="left",
    )

    ordered_cols = BOUNDARY_COLS + date_cols + ["latestActivityTime", "latestRecordedTime"]
    report = report[[c for c in ordered_cols if c in report.columns]]

    # sort rows alphabetically by boundary hierarchy (no userName in this report)
    sort_cols = [c for c in BOUNDARY_COLS if c in report.columns]
    if sort_cols:
        report = report.sort_values(by=sort_cols, na_position="last").reset_index(drop=True)

    return report


# ================= LOAD DATA =================
run_started = time.monotonic()

staff_df = fetch_staff_data()

task_df = fetch_activity_data(TASK_INDEX, task_query, "syncedTimeStamp",
                              gender_key="additionalDetails.gender", desc="task")
stock_df = fetch_activity_data(STOCK_INDEX, stock_query, "syncedTimeStamp", desc="stock")

print(f"\nTotal staff records: {len(staff_df)}")
print(f"Total task records: {len(task_df)}")
print(f"Total stock records: {len(stock_df)}")

distributor_staff = staff_df[staff_df["role"] == DISTRIBUTOR_ROLE] if not staff_df.empty else staff_df
warehouse_staff = staff_df[staff_df["role"] == WAREHOUSE_ROLE] if not staff_df.empty else staff_df

# sheet_name -> (staff subset used for the user-level pivot, activity data)
SHEETS = {
    "user_activity": (distributor_staff, task_df),
    "warehousemanager_activity": (warehouse_staff, stock_df),
}

# ================= OUTPUT =================
output_dir = os.getcwd()
user_report_path = os.path.join(output_dir, f"{FILE_NAME}_user_activity.xlsx")
hf_report_path = os.path.join(output_dir, f"{FILE_NAME}_healthfacility_activity.xlsx")

summary = {}

with pd.ExcelWriter(user_report_path, engine="openpyxl") as user_writer, \
     pd.ExcelWriter(hf_report_path, engine="openpyxl") as hf_writer:

    for sheet_name, (staff_subset, activity_df) in SHEETS.items():
        user_report = build_user_report(staff_subset, activity_df)
        hf_report = build_healthfacility_report(staff_subset, activity_df)

        summary[sheet_name] = (len(user_report), len(hf_report))

        if user_report.empty:
            user_report = pd.DataFrame({"info": [f"No data for {sheet_name}"]})
        if hf_report.empty:
            hf_report = pd.DataFrame({"info": [f"No data for {sheet_name}"]})

        user_report.to_excel(user_writer, sheet_name=sheet_name[:31], index=False)
        hf_report.to_excel(hf_writer, sheet_name=sheet_name[:31], index=False)

# ================= SUMMARY =================
print("\n==============================")
print("REPORT SUMMARY")
print("==============================")
for sheet_name, (n_users, n_hf) in summary.items():
    print(f"{sheet_name}: {n_users} user rows | {n_hf} health facility rows")
print(f"\nWritten: {user_report_path}")
print(f"Written: {hf_report_path}")
print(f"Elapsed: {time.monotonic() - run_started:.1f}s")
