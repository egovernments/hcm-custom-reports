import json
import os
from datetime import datetime


def get_custom_dates_of_reports():
    """Reporting window for this run.

    The window is taken from the environment first (REPORT_START_DATE /
    REPORT_END_DATE), which the UI sets per run. Two runs can therefore use two
    different windows at the same time. The on-disk reports_date_config.json is
    only a fallback for running a script by hand; it is shared, so relying on it
    while another run is in flight would silently apply the wrong window.

    Returns (lteTime, gteTime, start_date_str, end_date_str) - note lte first.
    """
    start_date_str = os.environ.get("REPORT_START_DATE")
    end_date_str = os.environ.get("REPORT_END_DATE")

    if not (start_date_str and end_date_str):
        engine = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        # resolve from __file__, not the working directory: a bare relative open()
        # only worked because the UI happened to chdir into _engine first
        with open(os.path.join(engine, "reports_date_config.json")) as fh:
            cfg = json.load(fh)
        start_date_str = cfg["start_date"]
        end_date_str = cfg["end_date"]

    date_format = "%Y-%m-%d %H:%M:%S%z"
    start_date = datetime.strptime(start_date_str, date_format)
    end_date = datetime.strptime(end_date_str, date_format)
    gte_time = start_date.timestamp() * 1000
    lte_time = end_date.timestamp() * 1000
    print("Reports start date:", start_date)
    print("Reports end date:", end_date)

    return int(lte_time), int(gte_time), start_date_str, end_date_str
