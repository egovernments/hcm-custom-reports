import json
import math
import os
import re
import time
import warnings
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import requests
from tqdm import tqdm

try:
    from rapidfuzz import fuzz, process
except ImportError:          # pip install rapidfuzz
    fuzz = process = None

# === PATH SETUP (same as CHILDREN_TREATED) ===
import sys
file_path = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.append(file_path)
from COMMON_UTILS.tenant import PREFIX, CAMPAIGN
from COMMON_UTILS.custom_date_utils import get_custom_dates_of_reports
from COMMON_UTILS.common_utils import get_resp, save_excel   # get_resp: ES auth, retries, UI cycle scoping; save_excel: output writer

warnings.filterwarnings("ignore", message="Unverified HTTPS request is being made.*")

# ============================================================================
# COHORT REPORT (one row per child, all cycles side by side)
#
# Output 1 : COHORT_REPORT.xlsx       -> child-level cohort data (duplicates merged across cycles)
# Output 2 : COHORT_SUMMARY.xlsx      -> sheet "LGA Cohort %"  (LGA-wise retention, REFERENCE_CYCLE = 100%)
#                                        sheet "Fuzzy Merge Review" (one row per fuzzy merge)
#
# Data logic matches the CHILDREN_TREATED report:
#   - PRIMARY SOURCE : <tenant>-project-task-index-v1 (filtered by campaign number)
#   - ONLY ADMINISTRATION_SUCCESS (doseIndex = 1) records are read; all other
#     statuses (VISITED, INELIGIBLE, MIGRATED, DIED, ABSENT, REFUSED) are dropped
#   - Individual / household indexes are only a fallback for blank fields
#
# MERGE (same child registered again in later cycles):
#   The beneficiary id is NOT used. Children who already have ALL cycles administered are
#   left alone. For the rest, two records are the same child when the child name and head
#   name are both >= 80% similar (word order counts) AND there is location proof:
#   PRIORITY 1 GPS points within GPS_RADIUS_M metres, PRIORITY 2 same health facility
#   (the only proof when a GPS point is missing).
# ============================================================================


# ############################################################################
# #                    ALL CONFIGURATION LIVES HERE                          #
# ############################################################################

# ---------------------------------------------------------------------------
# 1. CREDENTIALS
#    Nothing to set here: authentication is handled by COMMON_UTILS get_resp.
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# 2. WHAT TO REPORT ON
# ---------------------------------------------------------------------------
# Campaign comes from the platform (COMMON_UTILS.tenant), same as CHILDREN_TREATED.
CAMPAIGN_NUMBER = CAMPAIGN

# Cycle selection comes from the UI (CYCLES env var) and is applied by get_resp
# to every query, exactly like CHILDREN_TREATED. Empty = all cycles (cohort view).
# NOTE: the LGA Cohort % sheet needs all cycles, so it is skipped if a cycle is selected.
UI_CYCLES = [c for c in os.environ.get("CYCLES", "").split(",") if c]

# Reference cycle for the cohort percentage (the 100% base). Zero-padded string.
REFERENCE_CYCLE = "01"
SUMMARY_SHEET_NAME = "LGA Cohort %"
REVIEW_SHEET_NAME = "Fuzzy Merge Review"

# Report dates come from the platform, exactly like CHILDREN_TREATED
# (get_custom_dates_of_reports). Applied on Data.@timestamp of the project task index.
USE_DATE_FILTER = True
lteTime, gteTime, start_date_str, end_date_str = get_custom_dates_of_reports()

# ---------------------------------------------------------------------------
# 3. FEATURE SWITCHES
# ---------------------------------------------------------------------------
DECRYPT_BENEFICIARY_ID = False
HEAD_NAME_FALLBACK = True

# ---------------------------------------------------------------------------
# 3b. MERGE SETTINGS  (beneficiary id is NOT used)
# ---------------------------------------------------------------------------
# A child with ADMINISTRATION_SUCCESS in ALL cycles is not touched. Every other child is searched
# and two records are the same child only when ALL of these are true:
#   PRIORITY 1: GPS points within GPS_RADIUS_M      PRIORITY 2: same health facility (also used when GPS is missing)
#   + child name similar + head name similar (word order counts)
# Needs: pip install rapidfuzz
FUZZY_MERGE = True
FUZZY_NAME_THRESHOLD = 80        # 0-100, child name similarity
FUZZY_HEAD_THRESHOLD = 80        # 0-100, household head name similarity
NAME_ORDER_MATTERS = True        # True: 'Kabiru Hamza' and 'Hamza Kabiru' are DIFFERENT child names
HEAD_ORDER_MATTERS = True        # True: same rule for head names
FUZZY_REQUIRE_HEAD_NAME = True   # head name must be present on both records
GPS_RADIUS_M = 500               # Data.latitude / Data.longitude of the two records must be this close
USE_HF_RULE = True               # PRIORITY 2: same health facility is location proof (the only proof when GPS is missing)
HF_RULE_EVEN_IF_GPS = True       # True : same facility qualifies even if both records have GPS but are far apart
                                 # False: when both records have GPS, only the GPS distance counts
FUZZY_SKIP_SAME_CYCLE = False    # True: two records that were both administered in the same cycle are never merged
                                 # (stops siblings merging, but also stops a duplicate with the same cycle from merging)
# Speed / memory of the batched search (rarely needs changing)
FUZZY_CHUNK = 500                # max rows per score matrix
GPS_MAX_CELL_COMPARISONS = 1_500_000_000   # a GPS cell needing more name comparisons than this is skipped by the GPS rule
                                 # (usually a coordinate shared by thousands of records); the same-facility rule still covers them
FUZZY_MATRIX_MAX = 20_000_000    # max cells per score matrix (x4 bytes each, two matrices alive) - lower it if memory is tight
FUZZY_GENDER_VETO = True         # two different genders (when both filled) are never merged
FUZZY_REVIEW_MIN_SCORE = FUZZY_NAME_THRESHOLD   # review sheet lists fuzzy merges at/above this child-name score

# ---------------------------------------------------------------------------
# 4. SERVER ENDPOINTS
# ---------------------------------------------------------------------------
TENANT_ID = PREFIX   # from COMMON_UTILS.tenant
ES_BASE = "https://elasticsearch-data.es-cluster-v8:9200"
ES_PROJECT_TASK_INDEX = f"{ES_BASE}/{TENANT_ID}-project-task-index-v1/_search"
ES_INDIVIDUAL_INDEX = f"{ES_BASE}/{TENANT_ID}-individual-index-v1/_search"
ES_HOUSEHOLD_MEMBER_INDEX = f"{ES_BASE}/{TENANT_ID}-household-member-index-v1/_search"
ES_SCROLL_API = f"{ES_BASE}/_search/scroll"
ENC_DECRYPT_URL = "http://egov-enc-service.egov:8080/egov-enc-service/crypto/v1/_decrypt"

# ---------------------------------------------------------------------------
# 5. PERFORMANCE / RETRIES
#    (retries are handled inside COMMON_UTILS get_resp)
# ---------------------------------------------------------------------------
SCROLL_SIZE = 10000
BATCH_SIZE = 2000
MAX_FETCH_WORKERS = 8
DECRYPT_CHUNK = 2000

# ---------------------------------------------------------------------------
# 6. OUTPUT
#    Folder : REPORT_OUT_DIR env var (set by the platform) or FINAL_REPORTS/COHORT.
#    Files  : COHORT_REPORT.xlsx  (written with save_excel, same as CHILDREN_TREATED)
#             COHORT_SUMMARY.xlsx (LGA Cohort % + Fuzzy Merge Review sheets)
# ---------------------------------------------------------------------------
FINAL_COLUMNS = [
    "Country", "State", "LGA", "Ward", "Health Facility",
    "Username", "Child Name", "Gender",
    "Beneficiary ID (Child)", "Individual ID",
    "Merged Individual IDs", "Merged Records Count", "Merge Method",
    "Household Head Name", "Name Variants", "Head Name Variants",
    "Product Name",
    "Cycle Index List", "Age List", "Status List",
    "Quantity Administered List",
    "Date of Administration List",
    "Date of Registration",
]

# ---------------------------------------------------------------------------
# 7. STATUS RULES
# ---------------------------------------------------------------------------
ALL_STATUSES = ["ADMINISTRATION_SUCCESS"]   # only administered children are reported

# ############################################################################
# #                          END OF CONFIGURATION                            #
# ############################################################################

SESSION = requests.Session()
SESSION.verify = False

LIST_KEYS = ["Cycle Index List", "Age List", "Status List", "Quantity Administered List",
             "Date of Administration List"]

# get_resp is imported from COMMON_UTILS.common_utils (auth, retries, UI cycle scoping).


# ============================================================================
# HELPERS
# ============================================================================
def ts_to_date(ts):
    """Epoch millis (int/str) -> YYYY-MM-DD. ISO strings are cut to the date. Else ''."""
    if ts in (None, ""):
        return ""
    try:
        return datetime.fromtimestamp(int(ts) / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
    except (ValueError, TypeError, OverflowError):
        s = str(ts)
        return s[:10] if len(s) >= 10 and s[4] == "-" else ""


def clean(v):
    return str(v).strip() if v not in (None, "") else ""


def full_name(name_obj):
    name_obj = name_obj or {}
    return f"{name_obj.get('givenName') or ''} {name_obj.get('familyName') or ''}".strip()


def parse_point(lat, lon):
    """Valid (lat, lon) floats or None. (0, 0) and out-of-range values are treated as missing."""
    try:
        la, lo = float(lat), float(lon)
    except (TypeError, ValueError):
        return None
    if not (-90 <= la <= 90 and -180 <= lo <= 180) or (la == 0 and lo == 0):
        return None
    return (la, lo)


def haversine_m(a, b):
    """Distance in metres between two (lat, lon) points."""
    from math import radians, sin, cos, asin, sqrt
    la1, lo1, la2, lo2 = map(radians, (a[0], a[1], b[0], b[1]))
    h = sin((la2 - la1) / 2) ** 2 + cos(la1) * cos(la2) * sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371000 * asin(sqrt(h))


def min_distance_m(pts_a, pts_b):
    """Smallest distance between any point of A and any point of B (None if either has no GPS)."""
    best = None
    for a in pts_a:
        for b in pts_b:
            d = haversine_m(a, b)
            if best is None or d < best:
                best = d
    return best


def hf_key(info):
    """Health-facility key (country/state/LGA/ward/facility, case- and space-insensitive); None if the facility is blank."""
    vals = tuple(re.sub(r"\s+", " ", str(info[f] or "").strip().lower())
                 for f in ("Country", "State", "LGA", "Ward", "Health Facility"))
    return vals if vals[-1] else None


def parallel_fetch(batches, fetch_fn, desc):
    out = []
    with ThreadPoolExecutor(max_workers=MAX_FETCH_WORKERS) as ex, \
            tqdm(total=len(batches), desc=desc, unit=" batch", dynamic_ncols=True) as pbar:
        for res in ex.map(fetch_fn, batches):
            out.append(res)
            pbar.update(1)
    return out


def chunked(items, size):
    items = list(items)
    return [items[i:i + size] for i in range(0, len(items), size)]


def es_hits(url, query):
    """Single search; raises instead of silently returning partial data."""
    resp = get_resp(url, query, True)
    if resp is None:
        raise RuntimeError(f"Elasticsearch request failed: {url}")
    return resp.json()["hits"]["hits"]


def scroll_pages(index_url, query, desc):
    """Yield each page of hits for a scroll query. Raises if a page fails."""
    scroll_id = None
    with tqdm(desc=desc, unit=" page", dynamic_ncols=True) as pbar:
        while True:
            if scroll_id is None:
                resp = get_resp(index_url + "/?scroll=10m", query, True)
            else:
                resp = get_resp(ES_SCROLL_API, {"scroll": "10m", "scroll_id": scroll_id}, True)
            if resp is None:
                raise RuntimeError(f"Scroll failed for {desc}; aborting to avoid partial report.")
            data = resp.json()
            scroll_id = data.get("_scroll_id")
            hits = data["hits"]["hits"]
            if not hits:
                break
            pbar.update(1)
            yield hits


def decrypt_bulk(encrypted_ids):
    """Bulk decrypt. Returns {encrypted: decrypted}; failures map to themselves."""
    unique_ids = sorted({e for e in encrypted_ids if e})
    result = {}
    fail = 0
    for chunk in tqdm(chunked(unique_ids, DECRYPT_CHUNK), desc="  Decrypting", unit=" chunk"):
        decrypted = None
        for attempt in range(3):
            try:
                r = SESSION.post(ENC_DECRYPT_URL, headers={"Content-Type": "application/json"},
                                 data=json.dumps(chunk), timeout=120)
                if r.status_code == 200:
                    decrypted = r.json()
                    break
            except Exception:
                pass
            time.sleep(2 ** attempt)
        if isinstance(decrypted, list) and len(decrypted) == len(chunk):
            for enc, dec in zip(chunk, decrypted):
                result[enc] = dec.strip() if isinstance(dec, str) else str(dec)
        else:
            fail += len(chunk)
            for enc in chunk:
                result[enc] = enc
    if fail:
        print(f"  WARNING: {fail} ids could not be decrypted (left as-is).")
    return result


# ============================================================================
# DATA HOLDER  (one dict per child)
# ============================================================================
people = {}


def new_person(pid, boundary):
    b = boundary or {}
    return {
        "Country": b.get("country", ""), "State": b.get("state", ""),
        "LGA": b.get("lga", ""), "Ward": b.get("ward", ""),
        "Health Facility": b.get("healthFacility", ""),
        "Username": "", "Child Name": "", "Gender": "",
        "Beneficiary ID (Child)": "", "Individual ID": pid,
        "Merged Individual IDs": "", "Merged Records Count": 1, "Merge Method": "",
        "Name Variants": "", "Head Name Variants": "",
        "Household Head Name": "",
        "Product Name": "",
        "Cycle Index List": [], "Age List": [], "Status List": [],
        "Quantity Administered List": [],
        "Date of Administration List": [],
        "Date of Registration": "",
        "_points": [],            # (lat, lon) of each record; hidden (not exported)
    }


def fill_if_blank(info, key, value):
    if value and not info.get(key):
        info[key] = value


# ============================================================================
# STEP 1 - PROJECT TASK (primary source)
# ============================================================================
def build_project_task_query():
    must = [{"term": {"Data.campaignNumber.keyword": CAMPAIGN_NUMBER}}]
    # Cycle scoping is applied by get_resp from the UI selection (CYCLES env).
    if USE_DATE_FILTER:
        must.append({"range": {"Data.@timestamp": {"gte": gteTime, "lte": lteTime}}})

    return {
        "size": SCROLL_SIZE,
        "query": {"bool": {"must": must + [
            {"term": {"Data.administrationStatus.keyword": "ADMINISTRATION_SUCCESS"}},
            {"term": {"Data.additionalDetails.doseIndex": 1}},
        ]}},
        "sort": [{"Data.@timestamp": {"order": "asc"}}],
        "_source": [
            "Data.boundaryHierarchy", "Data.age", "Data.individualId", "Data.gender",
            "Data.@timestamp", "Data.taskDates", "Data.userName", "Data.quantity",
            "Data.productName", "Data.administrationStatus", "Data.additionalDetails",
            "Data.latitude", "Data.longitude",
        ],
    }


def fetch_project_tasks():
    print("[Step 1/4] Fetching project tasks (primary source)...")
    status_counts = defaultdict(int)
    total = 0

    for hits in scroll_pages(ES_PROJECT_TASK_INDEX, build_project_task_query(), "  Project task pages"):
        for raw in hits:
            d = raw["_source"]["Data"]
            pid = d.get("individualId")
            if not pid:
                continue

            ad = d.get("additionalDetails") or {}
            status = d.get("administrationStatus", "")
            status_counts[status] += 1

            info = people.get(pid)
            if info is None:
                info = people[pid] = new_person(pid, d.get("boundaryHierarchy"))

            fill_if_blank(info, "Username", clean(d.get("userName")))
            fill_if_blank(info, "Child Name", clean(ad.get("childName")))
            fill_if_blank(info, "Household Head Name", clean(ad.get("headName")))
            fill_if_blank(info, "Gender", clean(ad.get("gender")) or clean(d.get("gender")))
            fill_if_blank(info, "Product Name", clean(d.get("productName")))
            fill_if_blank(info, "Beneficiary ID (Child)", clean(ad.get("beneficiaryId")))
            fill_if_blank(info, "Date of Registration",
                          ts_to_date(d.get("taskDates")) or clean(d.get("taskDates")))

            quantity = d.get("quantity") or 0
            cycle = ad.get("cycleIndex")
            cycle_str = str(cycle).zfill(2) if cycle not in (None, "") else ""
            date_adm = ts_to_date(ad.get("dateOfAdministration")) or ts_to_date(d.get("@timestamp"))

            info["Cycle Index List"].append(cycle_str)
            info["Age List"].append(d.get("age", ""))
            info["Status List"].append(status)
            info["Date of Administration List"].append(date_adm)
            info["Quantity Administered List"].append(quantity)

            pt = parse_point(d.get("latitude"), d.get("longitude"))
            if pt:
                info["_points"].append(pt)

        total += len(hits)

    print(f"  Project task records : {total:,}")
    for s in ALL_STATUSES:
        print(f"    {s:<26}: {status_counts[s]:>8,}")
    print(f"  Unique individuals   : {len(people):,}\n")


# ============================================================================
# FALLBACK - CHILD NAME FROM INDIVIDUAL INDEX (only for blanks)
# ============================================================================
def fetch_individual_batch(batch):
    return es_hits(ES_INDIVIDUAL_INDEX, {
        "size": len(batch),
        "query": {"terms": {"clientReferenceId.keyword": batch}},
        "_source": ["clientReferenceId", "name"],
    })


def individual_fallback():
    need = [pid for pid, i in people.items() if not i["Child Name"]]
    print(f"[Step 2/4] Individual-index fallback for {len(need):,} children with blank name...")
    if not need:
        print()
        return

    for hits in parallel_fetch(chunked(need, BATCH_SIZE), fetch_individual_batch, "  Individual batches"):
        for h in hits:
            src = h["_source"]
            info = people.get(src["clientReferenceId"])
            if info:
                fill_if_blank(info, "Child Name", full_name(src.get("name")))
    print()


def decrypt_beneficiary_ids():
    print("[Step 3/4] Decrypting beneficiary ids...")
    enc_ids = [i["Beneficiary ID (Child)"] for i in people.values() if i["Beneficiary ID (Child)"]]
    mapping = decrypt_bulk(enc_ids)
    for info in people.values():
        enc = info["Beneficiary ID (Child)"]
        if enc:
            info["Beneficiary ID (Child)"] = mapping.get(enc, enc)
    print()


# ============================================================================
# HEAD NAME FALLBACK (household index -> individual index)
# ============================================================================
def fetch_member_batch(batch):
    return es_hits(ES_HOUSEHOLD_MEMBER_INDEX, {
        "size": len(batch),
        "query": {"terms": {"Data.householdMember.individualClientReferenceId.keyword": batch}},
        "_source": ["Data.householdMember.individualClientReferenceId",
                    "Data.householdMember.householdClientReferenceId"],
    })


def fetch_head_batch(batch):
    return es_hits(ES_HOUSEHOLD_MEMBER_INDEX, {
        "size": len(batch),
        "query": {"bool": {"must": [
            {"terms": {"Data.householdMember.householdClientReferenceId.keyword": batch}},
            {"term": {"Data.householdMember.isHeadOfHousehold": True}},
        ]}},
        "_source": ["Data.householdMember.individualClientReferenceId",
                    "Data.householdMember.householdClientReferenceId"],
    })


def fetch_name_batch(batch):
    return es_hits(ES_INDIVIDUAL_INDEX, {
        "size": len(batch),
        "query": {"terms": {"clientReferenceId.keyword": batch}},
        "_source": ["clientReferenceId", "name"],
    })


def head_name_fallback():
    """Only for children whose head name is blank after the project task read."""
    need = [pid for pid, i in people.items() if not i["Household Head Name"]]
    print(f"[Head name fallback] {len(need):,} children with blank head name...")
    if not need:
        print()
        return

    child_to_hh = {}
    for hits in parallel_fetch(chunked(need, BATCH_SIZE), fetch_member_batch, "  HH member batches"):
        for h in hits:
            m = h["_source"]["Data"]["householdMember"]
            child_to_hh[m["individualClientReferenceId"]] = m["householdClientReferenceId"]

    hh_ids = list(set(child_to_hh.values()))
    hh_to_head = {}
    for hits in parallel_fetch(chunked(hh_ids, BATCH_SIZE), fetch_head_batch, "  HH head batches"):
        for h in hits:
            m = h["_source"]["Data"]["householdMember"]
            hh_to_head[m["householdClientReferenceId"]] = m["individualClientReferenceId"]

    head_names = {}
    to_fetch = []
    for hid in set(hh_to_head.values()):
        if hid in people and people[hid]["Child Name"]:
            head_names[hid] = people[hid]["Child Name"]
        else:
            to_fetch.append(hid)
    for hits in parallel_fetch(chunked(to_fetch, BATCH_SIZE), fetch_name_batch, "  Head name batches"):
        for h in hits:
            head_names[h["_source"]["clientReferenceId"]] = full_name(h["_source"].get("name"))

    for pid in need:
        head = hh_to_head.get(child_to_hh.get(pid))
        if head:
            people[pid]["Household Head Name"] = head_names.get(head, "")
    print()


# ============================================================================
# MERGE CHILDREN (same child re-registered in later cycles) - see merge_fuzzy()
# ============================================================================
def norm_name(s):
    """lowercase, punctuation removed, extra spaces collapsed.
    If NAME_ORDER_MATTERS is False, words are also sorted so 'Musa Ali' == 'Ali Musa'."""
    words = re.sub(r"[^0-9a-z]+", " ", str(s or "").lower()).split()
    if not NAME_ORDER_MATTERS:
        words = sorted(words)
    return " ".join(words)


def norm_head(s):
    """Like norm_name, but head names ignore word order unless HEAD_ORDER_MATTERS is True."""
    words = re.sub(r"[^0-9a-z]+", " ", str(s or "").lower()).split()
    if not HEAD_ORDER_MATTERS:
        words = sorted(words)
    return " ".join(words)


def success_cycles(info):
    return {c for c, s in zip(info["Cycle Index List"], info["Status List"])
            if s == "ADMINISTRATION_SUCCESS" and c}


def first_cycle(info):
    cs = [int(c) for c in info["Cycle Index List"] if str(c).isdigit()]
    return min(cs) if cs else 9999


def add_variants(primary, var_key, name_key, other):
    """Keep other spellings of a name (child or head) that differ from the primary's."""
    norm = norm_head if name_key == "Household Head Name" else norm_name
    seen = {norm(primary[name_key])}
    seen |= {norm(v) for v in primary[var_key].split(" | ") if v}
    variants = [v for v in primary[var_key].split(" | ") if v]
    candidates = [other[name_key]] + [v for v in other[var_key].split(" | ") if v]
    for cand in candidates:
        key = norm(cand)
        if key and key not in seen:
            variants.append(cand)
            seen.add(key)
    primary[var_key] = " | ".join(variants)


def merge_into(primary, other):
    for k in LIST_KEYS:
        primary[k].extend(other[k])
    for k in ["Username", "Child Name", "Gender", "Household Head Name", "Product Name",
              "Beneficiary ID (Child)", "Country", "State", "LGA", "Ward", "Health Facility"]:
        fill_if_blank(primary, k, other[k])
    # keep the earliest registration date
    dates = [d for d in (primary["Date of Registration"], other["Date of Registration"]) if d]
    primary["Date of Registration"] = min(dates) if dates else ""
    ids = [x for x in primary["Merged Individual IDs"].split(" | ") if x]
    ids.append(other["Individual ID"])
    ids.extend(x for x in other["Merged Individual IDs"].split(" | ") if x)
    primary["Merged Individual IDs"] = " | ".join(ids)
    primary["Merged Records Count"] += other["Merged Records Count"]
    primary["_points"].extend(other["_points"])
    add_variants(primary, "Name Variants", "Child Name", other)
    add_variants(primary, "Head Name Variants", "Household Head Name", other)


fuzzy_log = []   # one entry per fuzzy merge (feeds the review sheet)


def cycles_text(rec):
    return " | ".join(sorted({c for c in rec["Cycle Index List"] if c}))


def merge_fuzzy():
    """
    Merge records of the same child who was registered again in another cycle.
    The beneficiary id is NOT used.

    1. A child who already has ADMINISTRATION_SUCCESS in ALL cycles found in the data is complete,
       so nothing is searched for them.
    2. Every other child (at least one cycle missing) is searched. A record is the same child as an
       EARLIER record when, for that one record:
         - child name similarity >= FUZZY_NAME_THRESHOLD and head name similarity
           >= FUZZY_HEAD_THRESHOLD (word order counts), and genders do not conflict
         - AND at least one location proof holds:
             PRIORITY 1  both records have GPS and the points are within GPS_RADIUS_M metres
             PRIORITY 2  same health facility (this is also the only proof when a GPS is missing)
       If several earlier records qualify, a GPS-backed one wins, then the best child-name score.
    Records are compared with EVERY earlier record (not only the first record of a child), so
    spelling chains such as Mohammed -> Mohammad -> Muhammad are followed.

    HOW IT STAYS FAST (large campaigns)
      The best earlier match of a record depends only on the two records themselves, never on how
      other records were merged. So the work is done in two steps:
        step 1 (heavy, batched): for every record find its best earlier match. Name and head scores
                are computed in rapidfuzz's compiled code, in matrix blocks, on all CPU cores:
                  - GPS blocks      : records in the same ~GPS_RADIUS_M grid cell vs. the 3x3 cells around it
                  - facility blocks : records of the same health facility
        step 2 (light, sequential): follow the matches and merge.
      A startup report shows where the work is (largest cells / facilities, most shared coordinate,
      estimated comparisons) and the progress bars are weighted by that work, so the ETA is realistic.
      GPS cells whose work is above GPS_MAX_CELL_COMPARISONS are skipped by the GPS rule (usually a
      coordinate shared by thousands of records = bad GPS); their records still use the facility rule.
    """
    if fuzz is None:
        print("[Fuzzy merge] skipped: rapidfuzz not installed (pip install rapidfuzz).\n")
        return
    t_start = time.time()

    all_cycles = {c for i in people.values() for c in success_cycles(i)}
    complete = {pid for pid, i in people.items() if all_cycles and success_cycles(i) >= all_cycles}
    print(f"[Fuzzy merge] cycles in data: {sorted(all_cycles)}")
    print(f"  Children with ALL cycles (not touched)       : {len(complete):,}")

    order, blank_name, unsearchable = [], 0, 0
    for pid, info in people.items():
        if pid in complete:
            continue
        if not norm_name(info["Child Name"]):
            blank_name += 1
        elif info["_points"] or (USE_HF_RULE and hf_key(info)):
            order.append(pid)
        else:
            unsearchable += 1
    n_gps = sum(1 for p in order if people[p]["_points"])
    print(f"  Children searched (a cycle is missing)       : {len(order):,}")
    print(f"     with GPS                                  : {n_gps:,}")
    print(f"     without GPS (same health facility only)   : {len(order) - n_gps:,}")
    print(f"  Cannot be searched: no GPS and no facility {unsearchable:,} | blank child name {blank_name:,}")
    if len(order) < 2:
        print()
        return

    order.sort(key=lambda p: first_cycle(people[p]))      # oldest cycle first

    # per-record snapshot taken BEFORE any merge (merging changes the primary's own lists).
    # Identical strings are stored once (intern) and facilities become small integers: saves a lot of memory.
    intern = {}
    norm = [intern.setdefault(s, s) for s in (norm_name(people[p]["Child Name"]) for p in order)]
    heads = [intern.setdefault(s, s) for s in (norm_head(people[p]["Household Head Name"]) for p in order)]
    gmap = {}
    gcode = np.array([gmap.setdefault(g, len(gmap) + 1) if g else 0
                      for g in (people[p]["Gender"].lower() for p in order)], dtype=np.int32)
    points = [list(people[p]["_points"]) for p in order]
    hf_codes = {}
    hfk = []                                              # facility code per record (None = unknown / rule off)
    for p in order:
        k = hf_key(people[p]) if USE_HF_RULE else None
        hfk.append(hf_codes.setdefault(k, len(hf_codes)) if k else None)
    succ = [success_cycles(people[p]) for p in order] if FUZZY_SKIP_SAME_CYCLE else None
    raw_name = [people[p]["Child Name"] for p in order]
    raw_head = [people[p]["Household Head Name"] for p in order]
    head_present = np.array([bool(h) for h in heads])
    del intern, gmap, hf_codes

    best = {}      # position i -> ((GPS-backed, name score, -j), j, name score, head score, distance, rule)
    stats = {"pairs": 0}
    PAIR_SLICE = 1_000_000                                # candidate pairs handled at a time (bounds memory)

    def consider(i, j, s, hs):
        """Final checks on one candidate pair (name, head and gender already passed)."""
        if succ is not None and (succ[i] & succ[j]):          # optional: both dosed in the same cycle
            return
        stats["pairs"] += 1
        pi, pj = points[i], points[j]
        d = min_distance_m(pi, pj) if (pi and pj) else None
        gps_ok = d is not None and d <= GPS_RADIUS_M
        hk = hfk[i]
        hf_ok = hk is not None and hfk[j] == hk
        if d is not None and not HF_RULE_EVEN_IF_GPS:         # GPS decides when both records have it
            hf_ok = False
        if not (gps_ok or hf_ok):
            return
        rule = "GPS + SAME HF" if (gps_ok and hf_ok) else ("GPS" if gps_ok else "SAME HF")
        key = (gps_ok, s, -j)
        cur = best.get(i)
        if cur is None or key > cur[0]:
            best[i] = (key, j, s, hs, d, rule)

    def pairs_to_best(qpos, rpos, mname, rr, cc):
        qi, rj = qpos[rr], rpos[cc]
        both = head_present[qi] & head_present[rj]
        hs = np.full(rr.size, -1.0, dtype=np.float32)
        if both.any():                                                  # head scores, only where needed
            ur, uc = np.unique(rr[both]), np.unique(cc[both])
            w = -1 if ur.size * uc.size > 200_000 else 1
            sub = process.cdist([heads[p] for p in qpos[ur]], [heads[p] for p in rpos[uc]],
                                scorer=fuzz.ratio, score_cutoff=FUZZY_HEAD_THRESHOLD,
                                dtype=np.float32, workers=w)
            hs[both] = sub[np.searchsorted(ur, rr[both]), np.searchsorted(uc, cc[both])]
        keep = np.where(both, hs > 0, not FUZZY_REQUIRE_HEAD_NAME)      # blank head: only if not required
        if not keep.any():
            return
        sc = mname[rr, cc]
        for i, j, s, h in zip(qi[keep].tolist(), rj[keep].tolist(), sc[keep].tolist(), hs[keep].tolist()):
            consider(i, j, s, (None if h < 0 else h))

    def handle_block(qpos, rpos, mname):
        """qpos (a,), rpos (b,): record positions; mname (a, b): child-name scores (0 = below threshold)."""
        valid = (mname > 0) & (rpos[None, :] < qpos[:, None])          # only EARLIER records
        if FUZZY_GENDER_VETO:
            gq, gr = gcode[qpos][:, None], gcode[rpos][None, :]
            valid &= ~((gq != 0) & (gr != 0) & (gq != gr))
        rr, cc = np.nonzero(valid)
        del valid
        for a0 in range(0, rr.size, PAIR_SLICE):
            pairs_to_best(qpos, rpos, mname, rr[a0:a0 + PAIR_SLICE], cc[a0:a0 + PAIR_SLICE])

    def block_step(ncols):                                              # rows per matrix, bounded memory
        return max(1, min(FUZZY_CHUNK, FUZZY_MATRIX_MAX // max(1, ncols)))

    # ---------------- step 1a: GPS blocks (grid cell vs the 3x3 cells around it)
    if n_gps:
        max_lat = max((abs(pt[0]) for pts in points for pt in pts), default=0.0)
        lat_step = GPS_RADIUS_M / 110_000.0            # cells are at least GPS_RADIUS_M wide in both directions
        lon_step = lat_step / max(math.cos(math.radians(min(max_lat, 89.0))), 0.01)
        tmp = defaultdict(list)
        for i, pts in enumerate(points):
            seen = set()
            for pt in pts:
                c = (math.floor(pt[0] / lat_step), math.floor(pt[1] / lon_step))
                if c not in seen:
                    seen.add(c)
                    tmp[c].append(i)
        members = {c: np.asarray(v, dtype=np.int64) for c, v in tmp.items()}   # each ascending
        del tmp

        # ---- startup report: where is the work?
        sizes = {c: a.size for c, a in members.items()}
        est = {}
        for c, q in sizes.items():
            r_total = sum(sizes.get((c[0] + dx, c[1] + dy), 0) for dx in (-1, 0, 1) for dy in (-1, 0, 1))
            est[c] = q * r_total / 2.0                 # about half of the pairs are "earlier"
        skipped = [c for c, v in est.items() if v > GPS_MAX_CELL_COMPARISONS]
        total_est = sum(v for c, v in est.items() if v <= GPS_MAX_CELL_COMPARISONS)
        lat0 = np.array([pts[0][0] for pts in points if pts])
        lon0 = np.array([pts[0][1] for pts in points if pts])
        ckey = np.round(lat0 * 1e5).astype(np.int64) * 40_000_000 + np.round(lon0 * 1e5).astype(np.int64) + 20_000_000
        _, ccount = np.unique(ckey, return_counts=True)
        print(f"  [GPS] cells: {len(members):,} | largest cells (records): {sorted(sizes.values(), reverse=True)[:5]}")
        print(f"        most shared single coordinate: {int(ccount.max()):,} records "
              f"({100 * ccount.max() / max(lat0.size, 1):.1f}% of records with GPS)")
        print(f"        estimated name comparisons   : {total_est / 1e9:,.2f} billion")
        if skipped:
            n_skip = sum(sizes[c] for c in skipped)
            print(f"        !! {len(skipped):,} cells ({n_skip:,} records) are above GPS_MAX_CELL_COMPARISONS and are "
                  f"skipped by the GPS rule (same-facility rule still applies)")
        del lat0, lon0, ckey, ccount

        with tqdm(total=max(1, int(total_est)), desc="  GPS blocks", unit=" cmp", unit_scale=True,
                  dynamic_ncols=True, mininterval=2) as pbar:
            for (cx, cy), Q in members.items():
                if est[(cx, cy)] > GPS_MAX_CELL_COMPARISONS:
                    continue
                pbar.update(int(est[(cx, cy)]))
                arrs = [members[(cx + dx, cy + dy)] for dx in (-1, 0, 1) for dy in (-1, 0, 1)
                        if (cx + dx, cy + dy) in members]
                R = arrs[0] if len(arrs) == 1 else np.unique(np.concatenate(arrs))     # sorted, no duplicates
                if R[0] >= Q[-1]:                                                     # nothing earlier here
                    continue
                names_r = [norm[p] for p in R]
                step = block_step(R.size)
                for a in range(0, Q.size, step):
                    qc = Q[a:a + step]
                    cut = int(np.searchsorted(R, qc[-1]))                              # columns that can be earlier
                    if cut == 0:
                        continue
                    w = -1 if qc.size * cut > 200_000 else 1
                    mname = process.cdist([norm[p] for p in qc], names_r[:cut], scorer=fuzz.ratio,
                                          score_cutoff=FUZZY_NAME_THRESHOLD, dtype=np.float32, workers=w)
                    handle_block(qc, R[:cut], mname)
        del members, sizes, est

    # ---------------- step 1b: same-facility blocks
    if USE_HF_RULE:
        hf_pos = defaultdict(list)
        for i, hk in enumerate(hfk):
            if hk is not None:
                hf_pos[hk].append(i)
        hf_sizes = sorted((len(P) for P in hf_pos.values()), reverse=True)
        hf_total = sum(m_ * (m_ - 1) / 2.0 for m_ in hf_sizes)
        print(f"  [Facility] facilities: {len(hf_pos):,} | largest (records): {hf_sizes[:5]} | "
              f"estimated name comparisons: {hf_total / 1e9:,.2f} billion")
        with tqdm(total=max(1, int(hf_total)), desc="  Facility blocks", unit=" cmp", unit_scale=True,
                  dynamic_ncols=True, mininterval=2) as pbar:
            for hk, P in hf_pos.items():
                m_ = len(P)
                if m_ < 2:
                    continue
                pbar.update(m_ * (m_ - 1) // 2)
                parr = np.asarray(P, dtype=np.int64)
                names = [norm[p] for p in P]
                step = block_step(m_)
                for a in range(1, m_, step):
                    b = min(m_, a + step)
                    w = -1 if (b - a) * (b - 1) > 200_000 else 1
                    mname = process.cdist(names[a:b], names[:b - 1], scorer=fuzz.ratio,
                                          score_cutoff=FUZZY_NAME_THRESHOLD, dtype=np.float32, workers=w)
                    handle_block(parr[a:b], parr[:b - 1], mname)
        del hf_pos
    print(f"  Candidate pairs checked in detail            : {stats['pairs']:,}")
    print(f"  Search step finished in {(time.time() - t_start) / 60:,.1f} min")
    del norm, heads, hfk, points, gcode, head_present, succ          # free memory before merging

    # ---------------- step 2: follow the matches and merge (sequential, cheap)
    root = []                  # position -> id of the child (earliest record) it belongs to
    merged_away = 0
    for i, pid in enumerate(tqdm(order, desc="  Merging", unit=" child", dynamic_ncols=True,
                                 mininterval=2)):
        b = best.get(i)
        if b is None:
            root.append(pid)
            continue
        _, j, s, hs, d, rule = b
        info = people[pid]
        prim = people[root[j]]
        fuzzy_log.append({
            "State": prim["State"], "LGA": prim["LGA"],
            "Primary Ward": prim["Ward"], "Merged Ward": info["Ward"],
            "Primary Health Facility": prim["Health Facility"],
            "Merged Health Facility": info["Health Facility"],
            "Primary Individual ID": prim["Individual ID"],
            "Merged Individual ID": info["Individual ID"],
            "Primary Child Name": prim["Child Name"],
            "Matched Child Name": raw_name[j],
            "Merged Child Name": info["Child Name"],
            "Child Name Score": round(s, 1),
            "Primary Head Name": prim["Household Head Name"],
            "Matched Head Name": raw_head[j],
            "Merged Head Name": info["Household Head Name"],
            "Head Name Score": round(hs, 1) if hs is not None else "",
            "Match Rule": rule,
            "Distance (m)": round(d) if d is not None else "",
            "Gender": prim["Gender"] or info["Gender"],
            "Primary Cycles": cycles_text(prim),
            "Merged Cycles": cycles_text(info),
        })
        tokens = [t for t in prim["Merge Method"].split(" + ") if t] + \
                 ["FUZZY GPS" if rule.startswith("GPS") else "FUZZY HF"]
        merge_into(prim, info)
        prim["Merge Method"] = " + ".join(sorted(set(tokens)))     # e.g. "FUZZY GPS + FUZZY HF"
        root.append(root[j])
        del people[pid]
        merged_away += 1

    print(f"  Records merged by fuzzy match                : {merged_away:,}")
    print(f"  Unique children after fuzzy                  : {len(people):,}\n")


def build_fuzzy_review():
    """One row per fuzzy merge, lowest scores first, so the riskiest merges are checked first."""
    if not fuzzy_log:
        return None
    df = pd.DataFrame(fuzzy_log)
    df = df[df["Child Name Score"] >= FUZZY_REVIEW_MIN_SCORE]
    if df.empty:
        return None
    df["_hs"] = pd.to_numeric(df["Head Name Score"], errors="coerce").fillna(101)
    df = df.sort_values(["Child Name Score", "_hs"]).drop(columns="_hs").reset_index(drop=True)
    return df


# ============================================================================
# DIAGNOSTICS (console only) - shows WHY the cohort is what it is
# ============================================================================
def print_data_quality(label):
    n = max(len(people), 1)
    blank_name = sum(1 for i in people.values() if not norm_name(i["Child Name"]))
    blank_head = sum(1 for i in people.values() if not norm_head(i["Household Head Name"]))
    no_gps = sum(1 for i in people.values() if not i["_points"])
    print(f"  [{label}] records={len(people):,} | blank child name={blank_name:,} ({100 * blank_name / n:.1f}%)"
          f" | blank head name={blank_head:,} ({100 * blank_head / n:.1f}%)"
          f" | no GPS={no_gps:,} ({100 * no_gps / n:.1f}%)")


def cohort_snapshot(label):
    """Cohort = administered in REFERENCE_CYCLE; shows how many of them reach each later cycle."""
    done = [success_cycles(i) for i in people.values()]
    cohort = [d for d in done if REFERENCE_CYCLE in d]
    later = sorted({c for d in done for c in d if c > REFERENCE_CYCLE})
    parts = [f"C{c}: {sum(c in d for d in cohort):,} ({100 * sum(c in d for d in cohort) / max(len(cohort), 1):.1f}%)"
             for c in later]
    print(f"  [{label}] cohort (cycle {REFERENCE_CYCLE}) = {len(cohort):,} | " + " | ".join(parts))


# ============================================================================
# SORT + FLATTEN
# ============================================================================
def sort_cycle_data(info):
    """Sort all parallel lists by cycle index, then date. Duplicates are kept."""
    if not info[LIST_KEYS[0]]:
        return
    rows = list(zip(*(info[k] for k in LIST_KEYS)))
    rows.sort(key=lambda r: (int(r[0]) if str(r[0]).isdigit() else 9999, r[4] or ""))   # r[4] = Date of Administration
    for k, col in zip(LIST_KEYS, zip(*rows)):
        info[k] = list(col)


def flatten(info):
    row = {k: v for k, v in info.items() if not k.startswith("_")}
    for k in LIST_KEYS:
        row[k] = " | ".join(str(x) for x in info[k])
    return row


# ============================================================================
# LGA COHORT % (reference cycle = 100%)
#
#   Cohort  = children with ADMINISTRATION_SUCCESS in REFERENCE_CYCLE
#   Cycle N = cohort children who were ALSO administered in cycle N
#   % = Cycle N count / Cohort * 100
#   All cycles = cohort children administered in EVERY cycle (from reference onward)
# ============================================================================
def build_lga_cohort():
    if UI_CYCLES:
        print("  LGA cohort sheet skipped: a cycle is selected in the UI (needs all cycles).")
        return None

    all_cycles = sorted({c for i in people.values() for c in i["Cycle Index List"] if c})
    cycles = [c for c in all_cycles if c >= REFERENCE_CYCLE]
    if REFERENCE_CYCLE not in cycles:
        print(f"  LGA cohort sheet skipped: reference cycle {REFERENCE_CYCLE} not found in data "
              f"(cycles found: {all_cycles}).")
        return None
    later = [c for c in cycles if c != REFERENCE_CYCLE]

    def new_group():
        g = {"cohort": 0, "all": 0}
        g.update({c: 0 for c in later})
        return g

    groups = defaultdict(new_group)
    for info in people.values():
        done = {c for c, s in zip(info["Cycle Index List"], info["Status List"])
                if s == "ADMINISTRATION_SUCCESS" and c}
        if REFERENCE_CYCLE not in done:
            continue
        g = groups[(info["State"], info["LGA"])]
        g["cohort"] += 1
        for c in later:
            if c in done:
                g[c] += 1
        if all(c in done for c in cycles):
            g["all"] += 1

    def pct(n, d):
        return round(100.0 * n / d, 2) if d else 0.0

    def make_row(state, lga, g):
        row = {"State": state, "LGA": lga,
               f"Cohort (Cycle {REFERENCE_CYCLE} Administered)": g["cohort"]}
        for c in later:
            row[f"Cycle {c} Administered"] = g[c]
            row[f"Cycle {c} %"] = pct(g[c], g["cohort"])
        row["Administered in All Cycles"] = g["all"]
        row["All Cycles %"] = pct(g["all"], g["cohort"])
        return row

    rows = [make_row(s, l, g) for (s, l), g in sorted(groups.items())]

    total = new_group()
    for g in groups.values():
        for k, v in g.items():
            total[k] += v
    rows.append(make_row("TOTAL", "", total))

    return pd.DataFrame(rows)


# ============================================================================
# EXPORT (summary sheets; the main report is written with save_excel)
# ============================================================================
def write_summary_xlsx(path, summary_df=None, review_df=None):
    """LGA Cohort % and Fuzzy Merge Review in one small workbook. Returns the path, or None if nothing to write."""
    if summary_df is None and review_df is None:
        return None
    with pd.ExcelWriter(path, engine="openpyxl") as xw:
        if summary_df is not None:
            summary_df.to_excel(xw, sheet_name=SUMMARY_SHEET_NAME, index=False)
        if review_df is not None:
            review_df.to_excel(xw, sheet_name=REVIEW_SHEET_NAME, index=False)
    return path


# ============================================================================
# MAIN
# ============================================================================
if __name__ == "__main__":
    print("=" * 70)
    print("COHORT REPORT (fuzzy merge)")
    print(f"  Campaign     : {CAMPAIGN_NUMBER}")
    print(f"  Tenant prefix: {TENANT_ID}")
    print(f"  Cycle(s)     : {','.join(UI_CYCLES) if UI_CYCLES else 'ALL'}")
    print(f"  Reference cyc: {REFERENCE_CYCLE}")
    print(f"  Fuzzy merge  : {'ON' if FUZZY_MERGE else 'OFF'}")
    print(f"  Date filter  : {'ON ' + str(start_date_str) + ' -> ' + str(end_date_str) if USE_DATE_FILTER else 'OFF'}")
    print("=" * 70 + "\n")

    fetch_project_tasks()
    individual_fallback()
    if DECRYPT_BENEFICIARY_ID:
        decrypt_beneficiary_ids()
    if HEAD_NAME_FALLBACK:
        head_name_fallback()
    print("[Cohort check] how the cohort grows at each stage")
    print_data_quality("before merge")
    cohort_snapshot("before merge")
    if FUZZY_MERGE:
        merge_fuzzy()
        cohort_snapshot("after fuzzy merge")
    print()

    print("[Step 4/4] Sorting cycles and exporting...")
    for info in tqdm(people.values(), desc="  Sorting cycles"):
        sort_cycle_data(info)

    print("  Building LGA cohort percentages...")
    summary_df = build_lga_cohort()
    review_df = build_fuzzy_review()

    df = pd.DataFrame([flatten(i) for i in people.values()])
    df = df[[c for c in FINAL_COLUMNS if c in df.columns]].sort_values("Child Name").reset_index(drop=True)

    output_dir = os.environ.get("REPORT_OUT_DIR") or os.path.join(file_path, "FINAL_REPORTS", "COHORT")
    os.makedirs(output_dir, exist_ok=True)
    file_path_out = os.path.join(output_dir, "COHORT_REPORT.xlsx")

    print(f"  Writing {len(df):,} rows ...")
    written_output = save_excel(df, file_path_out, group_col="Individual ID")

    summary_path = write_summary_xlsx(os.path.join(output_dir, "COHORT_SUMMARY.xlsx"), summary_df, review_df)

    # === QUALITY SUMMARY ===
    def blank(s):
        return s.apply(lambda v: v is None or (isinstance(v, str) and v.strip() == "")).sum()

    n = max(len(df), 1)
    print("\n" + "=" * 70)
    print("SUMMARY")
    print("=" * 70)
    print(f"  Total rows (children)             : {len(df):,}")
    if "Merged Records Count" in df.columns:
        print(f"  Rows built from merged records    : {(df['Merged Records Count'] > 1).sum():,}")
    if review_df is not None:
        print(f"  Fuzzy merges to review            : {len(review_df):,}")
    for col in ["Child Name", "Household Head Name", "Beneficiary ID (Child)", "Gender"]:
        if col in df.columns:
            m = blank(df[col])
            print(f"  {col:<28}: {m:>8,} blank ({100 * m / n:.2f}%)")
    if summary_df is not None:
        t = summary_df.iloc[-1]
        print(f"  Cohort (cycle {REFERENCE_CYCLE} administered)  : "
              f"{int(t[f'Cohort (Cycle {REFERENCE_CYCLE} Administered)']):,}")
        print(f"  Administered in all cycles        : "
              f"{int(t['Administered in All Cycles']):,} ({t['All Cycles %']}%)")

    if isinstance(written_output, list):
        print(f"\n  Output : split into {len(written_output)} files")
        for f in written_output:
            print(f"    - {f}")
    else:
        print(f"\n  Output : {written_output}")
    if summary_path:
        print(f"  Summary: {summary_path}")
    print("=" * 70)