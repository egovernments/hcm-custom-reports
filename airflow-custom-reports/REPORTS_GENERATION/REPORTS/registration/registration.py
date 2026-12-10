import argparse
import gc
import json
import os
import re
import sys
import time
import warnings

import xlsxwriter
from tqdm import tqdm

# ============================================================================
# CHAD REGISTRATION REPORT  (household index, single sheet, streaming)
#
# Source : si-household-index-v1  (one document per household)
# Output : 25 columns, one row per household - same columns as the
#          household-member based registration report.
#
# Same shape as the cohort report: CLI arguments, es_index_url()/es_scroll_url()
# and common_utils.get_resp() for every ES call, ?scroll=10m keep-alive, rows
# streamed into xlsxwriter's constant_memory writer, <file_name>.xlsx written to
# the current working directory.
#
# Behaviour carried over from the previous version of this report:
#   * Query sorts Data.@timestamp ascending, so when a household appears more
#     than once the LATEST document wins (its position in the output stays that
#     of its first appearance).
#   * Lat/Long come only from Data.geoPoint.
#   * A failed scroll page raises instead of silently writing a partial report.
#   * Illegal control characters are stripped from string cells.
#   * An empty result still produces a header-only workbook.
# ============================================================================

# === COMMAND LINE ARGUMENTS ===
parser = argparse.ArgumentParser()
parser.add_argument('--campaign_identifier', default='',
                    help='Campaign identifier (can be campaignNumber or projectTypeId). '
                         'Leave empty to include all campaigns within the date window.')
parser.add_argument('--identifier_type', default='campaignNumber',
                    help='Type of identifier: "campaignNumber" or "projectTypeId"')
parser.add_argument('--start_date', default='')
parser.add_argument('--end_date', default='')
parser.add_argument('--file_name', required=True)
parser.add_argument('--scroll_size', type=int, default=int(os.getenv('HH_SCROLL_SIZE', '10000')),
                    help='Hits per scroll page from si-household-index-v1 (default 10000)')
args = parser.parse_args()

CAMPAIGN_IDENTIFIER = args.campaign_identifier
IDENTIFIER_TYPE = args.identifier_type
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
ES_HOUSEHOLD_INDEX = es_index_url("household-index-v1")   #removed si
ES_SCROLL_API = es_scroll_url()

# Same keep-alive as the cohort report. get_resp() retries non-200s for ~150s, so a
# keep-alive shorter than that can expire mid-retry and lose the whole scroll.
SCROLL_KEEPALIVE = "10m"

EXCEL_MAX_ROWS = 1048576

HEADERS = [
    "country", "province", "district", "chiefdom", "phu", "distributionPoint", "community",
    "Latitude", "Longitude",
    "Username", "Name of User", "taskDates", "Synced Date",
    "Household Head Name", "Head Mobile Number", "Household ID", "Household Client Ref ID",
    "Individual Client Ref ID",
    "Identification Type", "Identification Number", "Head Beneficiary ID",
    "Caregiver Consent",
    "Member Count", "PregnantWomen", "Children",
]

# Column positions used by the data-quality counters in the write step.
COL_LAT = 7
COL_LON = 8
COL_HEAD_NAME = 13
COL_BENEFICIARY_ID = 20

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
    print("No campaign identifier provided — including all campaigns within the date window.")

# === DATE RANGE ===
# Returns (lteTime, gteTime, start_date_str, end_date_str). This report filters on the
# 'YYYY-MM-DD HH:MM:SS+TZ' strings (converted by _iso_to_es below), as it always has.
_lte_unused, _gte_unused, start_date_str, end_date_str = get_custom_dates_of_reports(START_DATE, END_DATE)

print(f"Reports start date: {start_date_str}")
print(f"Reports end date  : {end_date_str}")
print(f"ES load profile   : scroll_size={SCROLL_SIZE}")
print("\n===== Generating report : CHAD REGISTRATION REPORT (household index)\n")

# === STRING DE-DUPLICATION ===
# Boundary names, usernames and user names repeat across thousands of households;
# funnel them through a cache so each distinct value is one shared str object.
_str_pool = {}
_STR_POOL_CAP = 500000


def pooled(value):
    if not value:
        return ""
    if not isinstance(value, str):
        value = str(value)
    shared = _str_pool.get(value)
    if shared is not None:
        return shared
    if len(_str_pool) < _STR_POOL_CAP:
        _str_pool[value] = value
    return value


# === HELPERS ===
_ILLEGAL_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def _iso_to_es(iso_str):
    """Convert 'YYYY-MM-DD HH:MM:SS+TZ' -> ES string (same behaviour as other reports)."""
    return iso_str.replace(" ", "T").split("+")[0] + ".000Z"


def _to_int(value):
    """Safely coerce int / numeric string / None to int (invalid -> 0)."""
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return 0


def _clean(value):
    """
    Make a value safe for an Excel cell:
      None -> "", list -> comma-joined, dict -> JSON,
      illegal control characters stripped from strings.
    """
    if value is None:
        return ""
    if isinstance(value, (list, tuple)):
        value = ", ".join(str(v) for v in value)
    elif isinstance(value, dict):
        value = json.dumps(value, ensure_ascii=False)
    if isinstance(value, str):
        return _ILLEGAL_CHARS_RE.sub("", value)
    return value


def _as_dict(value):
    return value if isinstance(value, dict) else {}


def _split_geo(geo):
    """
    Split Data.geoPoint into (latitude, longitude).
    Handles [lon, lat] (GeoJSON order, as in the index), {"lat","lon"} and "lat,lon".
    """
    try:
        if isinstance(geo, dict):
            lat = geo.get("lat", geo.get("latitude", ""))
            lon = geo.get("lon", geo.get("lng", geo.get("longitude", "")))
            return lat, lon
        if isinstance(geo, (list, tuple)) and len(geo) >= 2:
            return geo[1], geo[0]
        if isinstance(geo, str) and "," in geo:
            lat, lon = geo.split(",", 1)
            return lat.strip(), lon.strip()
    except Exception:
        pass
    return "", ""


def _pick(*values):
    """Return the first value that is not None / empty string."""
    for v in values:
        if v is not None and v != "":
            return v
    return ""


# === PARSE ONE ES HIT -> (key, row tuple) ===
def parse_hit(hit):
    """
    Returns (household_client_ref_id, row) or None. The finished row tuple is stored
    rather than an intermediate dict, so each household costs one tuple in memory.
    """
    data = _as_dict(hit.get("_source", {}).get("Data"))
    ad = _as_dict(data.get("additionalDetails"))
    hh = _as_dict(data.get("household"))

    hh_ref = _pick(hh.get("clientReferenceId"),
                   ad.get("householdClientReferenceId"),
                   hit.get("_id"))
    if not hh_ref:
        return None

    # Lat/Long come only from Data.geoPoint (household.address is not used)
    lat, lon = _split_geo(data.get("geoPoint"))
    bh = _as_dict(data.get("boundaryHierarchy"))

    row = (
        pooled(bh.get("country")), pooled(bh.get("province")), pooled(bh.get("district")),
        pooled(bh.get("chiefdom")), pooled(bh.get("phu")), pooled(bh.get("distributionPoint")),
        pooled(bh.get("community")),
        _clean(lat), _clean(lon),
        pooled(data.get("userName")), pooled(data.get("nameOfUser")),
        _clean(data.get("taskDates")), _clean(data.get("syncedDate")),
        _clean(ad.get("headName")), _clean(ad.get("headMobileNumber")), _clean(hh.get("id")),
        _clean(hh_ref), _clean(ad.get("headIndividualClientReferenceId")),
        _clean(ad.get("identificationType")), _clean(ad.get("identificationNumber")),
        _clean(ad.get("headBeneficiaryId")),
        _clean(ad.get("caregiverConsent")),
        _to_int(hh.get("memberCount")), _to_int(ad.get("pregnantWomenCount")),
        _to_int(ad.get("childrenCount")),
    )
    return hh_ref, row


# === STEP 1: FETCH HOUSEHOLDS ===
households = {}


def fetch_households():
    """
    Scroll si-household-index-v1 with the CLI-configured campaign filter. All ES
    traffic goes through common_utils.get_resp(), with ?scroll=10m on the first
    request and on every scroll refresh.
    """
    gte_es = _iso_to_es(start_date_str)
    lte_es = _iso_to_es(end_date_str)
    print(f"[Step 1/2] Fetching household data (ES date range: {gte_es} -> {lte_es})...")

    must_clauses = [
        {"range": {"Data.@timestamp": {"gte": gte_es, "lte": lte_es}}},
    ]
    if CAMPAIGN_FILTER_FIELD:
        must_clauses.append({"term": {CAMPAIGN_FILTER_FIELD: CAMPAIGN_IDENTIFIER}})

    query = {
        "size": SCROLL_SIZE,
        "track_total_hits": True,
        # oldest -> newest, so if a household appears twice the latest one wins
        "sort": [{"Data.@timestamp": "asc"}],
        "query": {"bool": {"must": must_clauses}},
        "_source": [
            "Data.boundaryHierarchy",
            "Data.userName",
            "Data.nameOfUser",
            "Data.taskDates",
            "Data.syncedDate",
            "Data.geoPoint",
            "Data.additionalDetails.headIndividualClientReferenceId",
            "Data.additionalDetails.householdClientReferenceId",
            "Data.additionalDetails.pregnantWomenCount",
            "Data.additionalDetails.childrenCount",
            "Data.additionalDetails.headName",
            "Data.additionalDetails.headMobileNumber",
            "Data.additionalDetails.identificationType",
            "Data.additionalDetails.identificationNumber",
            "Data.additionalDetails.headBeneficiaryId",
            "Data.additionalDetails.caregiverConsent",
            "Data.household.id",
            "Data.household.clientReferenceId",
            "Data.household.memberCount",
        ],
    }

    scroll_url = f"{ES_HOUSEHOLD_INDEX}?scroll={SCROLL_KEEPALIVE}"
    resp = get_resp(scroll_url, query, True)
    if not resp or resp.status_code != 200:
        detail = resp.text[:500] if resp else "no response"
        raise RuntimeError(f"Initial scroll request failed: "
                           f"{getattr(resp, 'status_code', 'no response')} {detail}")

    result = resp.json()
    scroll_id = result.get("_scroll_id")
    hits = result["hits"]["hits"]
    total_raw = result["hits"].get("total", {})
    total = total_raw.get("value", 0) if isinstance(total_raw, dict) else total_raw

    if total == 0:
        print("  Warning: No household records found in the given date range.\n")
        return 0, 0

    print(f"  Total matching records  : {total:,}")

    total_fetched = 0
    skipped = 0

    with tqdm(total=total, desc="  Scrolling households", unit=" rec", dynamic_ncols=True) as pbar:
        while hits:
            for hit in hits:
                parsed = parse_hit(hit)
                if parsed is None:
                    skipped += 1
                    continue
                key, row = parsed
                households[key] = row

            total_fetched += len(hits)
            pbar.update(len(hits))
            del hits

            scroll_resp = get_resp(ES_SCROLL_API,
                                   {"scroll": SCROLL_KEEPALIVE, "scroll_id": scroll_id}, True)
            if not scroll_resp or scroll_resp.status_code != 200:
                # fail loudly instead of silently writing a partial report
                raise RuntimeError(
                    f"Scroll page failed after {len(households):,} households: "
                    f"{getattr(scroll_resp, 'status_code', 'no response')}"
                )
            scroll_result = scroll_resp.json()
            scroll_id = scroll_result.get("_scroll_id", scroll_id)
            hits = scroll_result["hits"]["hits"]
            del scroll_result, scroll_resp

    if skipped:
        print(f"  Warning: Skipped {skipped:,} records with no household reference id")
    print(f"  Total records fetched   : {total_fetched:,}")
    print(f"  Unique households       : {len(households):,}")
    print(f"  Distinct pooled strings : {len(_str_pool):,}\n")
    return total_fetched, skipped


# === SHEET WRITER ===
# --- Escape-memoizing worksheet ---------------------------------------------
# Most of xlsxwriter's per-cell cost in constant_memory mode is regex escaping of
# string cells. The boundary / username columns are low-cardinality, so caching the
# finished XML fragment per distinct string turns a hit into one dict lookup.
# add_worksheet(worksheet_class=...) is a documented public hook. Anything the fast
# path is not sure about is delegated to the stock implementation, and if a future
# xlsxwriter changes these internals the capability probe below falls back to the
# stock class entirely.
try:
    from xlsxwriter.utility import xl_rowcol_to_cell_fast
    from xlsxwriter.worksheet import Worksheet as _XlsxWorksheet

    # Do NOT import xlsxwriter's whitespace helper by name: it is public
    # `preserve_whitespace` up to 3.2.x and private `_preserve_whitespace` from
    # 3.2.9 on. It is two regexes, identical in both versions - own it here.
    _RE_LEADING_WS = re.compile(r"^\s")
    _RE_TRAILING_WS = re.compile(r"\s$")

    def preserve_whitespace(string):
        return bool(_RE_LEADING_WS.search(string) or _RE_TRAILING_WS.search(string))


    class FastWorksheet(_XlsxWorksheet):
        """Worksheet that memoizes escaped inline-string cell XML."""
        _FRAG_CAP = 20000

        def __init__(self, *a, **kw):
            super(FastWorksheet, self).__init__(*a, **kw)
            self._frag_cache = {}

        def _write_cell(self, row, col, cell):
            # Fast path only for plain unformatted strings on a sheet with no
            # row/column formats - exactly what this report writes.
            if (cell.__class__.__name__ == "String" and cell.format is None
                    and not self.set_rows and not self.col_info):
                value = cell.string
                frag = self._frag_cache.get(value)
                if frag is None:
                    escaped = self._escape_control_characters(value)
                    if escaped.startswith("<r>") and escaped.endswith("</r>"):
                        # Rich string - let the stock writer handle it.
                        return super(FastWorksheet, self)._write_cell(row, col, cell)
                    t_attr = ' xml:space="preserve"' if preserve_whitespace(escaped) else ""
                    # Built by concatenation, never by %-formatting: the escaped
                    # payload may itself contain a '%'.
                    frag = (' t="inlineStr"><is><t' + t_attr + '>'
                            + self._escape_data(escaped) + '</t></is></c>')
                    if len(self._frag_cache) >= self._FRAG_CAP:
                        # Clear-on-full so high-cardinality values (ids, names) can't
                        # permanently lock the low-cardinality columns out.
                        self._frag_cache.clear()
                    self._frag_cache[value] = frag
                self.fh.write('<c r="' + xl_rowcol_to_cell_fast(row, col) + '"' + frag)
                return
            return super(FastWorksheet, self)._write_cell(row, col, cell)


    _probe = FastWorksheet()
    if not (hasattr(_probe, "_escape_control_characters")
            and hasattr(_probe, "_escape_data")
            and hasattr(_probe, "set_rows") and hasattr(_probe, "col_info")):
        raise AttributeError("xlsxwriter internals differ from expected shape")
    del _probe
    WORKSHEET_CLASS = FastWorksheet
except Exception as _e:  # pragma: no cover - defensive
    print(f"  NOTE: fast worksheet writer unavailable ({_e}); using stock xlsxwriter.")
    WORKSHEET_CLASS = None


class SheetWriter(object):
    """
    Append-only row writer over an xlsxwriter worksheet that rolls over to
    `<name>_2`, `<name>_3`, ... when it hits Excel's 1,048,576-row ceiling.
    Past the limit xlsxwriter drops rows with only a warning, which would be a
    silent truncation.
    """
    __slots__ = ("wb", "base", "header", "part", "row", "total", "ws")

    def __init__(self, workbook, base_name, header):
        self.wb = workbook
        self.base = base_name
        self.header = header
        self.part = 0
        self.total = 0
        self.row = 0
        self.ws = None
        self._new_sheet()

    def _new_sheet(self):
        self.part += 1
        name = self.base if self.part == 1 else f"{self.base}_{self.part}"
        self.ws = self.wb.add_worksheet(name[:31], worksheet_class=WORKSHEET_CLASS)
        self.ws.write_row(0, 0, self.header)
        self.row = 1

    def write(self, values):
        if self.row >= EXCEL_MAX_ROWS:
            self._new_sheet()
        self.ws.write_row(self.row, 0, values)
        self.row += 1
        self.total += 1


# ============================================================================
# MAIN EXECUTION
# ============================================================================
run_started = time.monotonic()

total_fetched, total_skipped = fetch_households()

total_households = len(households)
if total_households == 0:
    print("  Warning: No data found - writing empty report.\n")

# --- Step 2 -----------------------------------------------------------------
print("[Step 2/2] Streaming per-household rows straight into Excel...")

# Dict preserves first-seen order; the list holds references only (no copies).
ordered = list(households.values())
households.clear()
del households

# Every object that survives to here is long-lived. Freeze them and disable the
# collector for the write loop; nothing in the loop creates a reference cycle, so
# plain refcounting still frees everything promptly.
gc.collect()
gc.freeze()
gc.disable()

output_file = os.path.join(os.getcwd(), f"{FILE_NAME}.xlsx")

workbook = xlsxwriter.Workbook(output_file, {
    "constant_memory": True,
    "strings_to_urls": False,
    "strings_to_formulas": False,
    "strings_to_numbers": False,
})

report_sheet = SheetWriter(workbook, "Registration Report", HEADERS)

missing_head_name = 0
missing_beneficiary_id = 0
missing_geo = 0

with tqdm(total=len(ordered), desc="  Writing households", unit=" hh", dynamic_ncols=True) as pbar:
    for idx in range(len(ordered)):
        row = ordered[idx]
        # Release each row as soon as it is written so RSS falls through step 2.
        ordered[idx] = None

        if row[COL_HEAD_NAME] == "":
            missing_head_name += 1
        if row[COL_BENEFICIARY_ID] == "":
            missing_beneficiary_id += 1
        if row[COL_LAT] == "" or row[COL_LON] == "":
            missing_geo += 1

        report_sheet.write(row)

        del row
        pbar.update(1)

del ordered
gc.enable()

workbook.close()

report_rows = report_sheet.total
report_parts = report_sheet.part

print(f"\n  Output : {output_file}")
print(f"  Registration Report rows  : {report_rows}"
      + (f"  (split across {report_parts} sheets — Excel's 1,048,576-row limit)"
         if report_parts > 1 else ""))

# === DATA QUALITY SUMMARY ===
# Counted during the write pass rather than rebuilt from the finished sheet.
print("\n" + "=" * 80)
print("DATA QUALITY SUMMARY (per household)")
print("=" * 80)
for label, miss in (("Household Head Name", missing_head_name),
                    ("Head Beneficiary ID", missing_beneficiary_id),
                    ("Latitude / Longitude", missing_geo)):
    pct = 100 * miss / total_households if total_households > 0 else 0
    print(f"  {label:<30}: {miss:>7} missing ({pct:>6.2f}%)")

print("\n" + "=" * 80)
print(f"Total households         : {total_households}")
print(f"Records fetched          : {total_fetched}")
print(f"Records skipped (no ref) : {total_skipped}")
print(f"Output file              : {output_file}")
print(f"Elapsed                  : {time.monotonic() - run_started:.1f}s")
print("=" * 80 + "\n")
