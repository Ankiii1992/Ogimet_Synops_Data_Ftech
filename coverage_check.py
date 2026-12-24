"""One-off check: which years Ogimet has SYNOP data for, per station.

For each station it walks back from the current year, asking Ogimet for one
sample week per year (mid-January, then mid-July if January is empty). It
stops after 3 empty years in a row, so stations that started recently cost
only a few requests. Results go to data/station_coverage.json. Nothing is
written to Google Sheets.

The run is resumable: finished station-years are kept in the JSON file and
skipped on the next run, and the script stops by itself before GitHub's
6-hour job limit so progress is committed.
"""
import importlib.util
import json
import os
import random
import sys
import time
from datetime import datetime, timezone
from io import StringIO

import pandas as pd
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "data", "station_coverage.json")
FIRST_YEAR = 2000
EMPTY_STOP = 3            # stop walking back after this many empty years in a row
DELAY = (12, 18)          # seconds between Ogimet requests
MAX_RUNTIME = 5.5 * 3600  # stop before the 6 h job limit
SAMPLES = [(1, 15), (7, 15)]  # (month, day) of the sample week; 2nd only if 1st is empty
SPOT_YEARS = [2010, 2005, 2000]  # extra checks for stations that seem to start late

spec = importlib.util.spec_from_file_location("prod", os.path.join(HERE, "3 hourly_data fetch_production.py"))
prod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prod)
STATIONS = prod.STATIONS

HEADERS = {"User-Agent": "Mozilla/5.0", "Cache-Control": "no-cache"}
START = time.time()


def load():
    if os.path.exists(OUT):
        with open(OUT, encoding="utf-8") as f:
            return json.load(f)
    return {"generated": None, "stations": {}}


def save(cov):
    cov["generated"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")
    for s in cov["stations"].values():
        yrs = sorted(int(y) for y, v in s["years"].items() if v.get("reports", 0) > 0)
        s["first_year"] = yrs[0] if yrs else None
        s["last_year"] = yrs[-1] if yrs else None
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(cov, f, indent=1, sort_keys=True)
        f.write("\n")


def sample(station_id, year, month, day):
    """Number of reports Ogimet returns for the 7 days ending on year-month-day."""
    url = (f"https://www.ogimet.com/cgi-bin/gsynres?lang=en&ind={station_id}"
           f"&ano={year}&mes={month:02d}&day={day + 3:02d}&hora=21&ndays=7&decoded=yes")
    for attempt in range(3):
        try:
            r = requests.get(url, headers=HEADERS, timeout=40)
            if r.status_code != 200:
                raise RuntimeError(f"HTTP {r.status_code}")
            try:
                tables = pd.read_html(StringIO(r.text), header=0)
            except ValueError:  # no tables at all
                tables = []
            df = next((t for t in tables if "Date" in t.columns and "T (C)" in t.columns), None)
            if df is not None:
                return len(df), None
            text = " ".join(r.text.split())
            # Ogimet sends "Status: 403 Forbidden" (with HTTP 200) when it is limiting us, and some
            # replies stop half-way. Only a complete page (it ends with the copyright footer) means "no data".
            if "Forbidden" in text or "Copyright" not in text[-400:]:
                raise RuntimeError("Ogimet sent a 'try later' or incomplete page")
            return 0, None
        except Exception as e:
            wait = 120 * (attempt + 1)
            print(f"      ! {e}; waiting {wait}s")
            time.sleep(wait)
    return None, "failed after 3 attempts"


def check_year(sid, st, year):
    """Sample one year; returns the stored entry, or None if Ogimet kept failing."""
    total = 0
    for month, day in SAMPLES:
        n, _ = sample(sid, year, month, day)
        time.sleep(random.uniform(*DELAY))
        if n is None:
            return None
        total += n
        if n > 0:
            break
    st["years"][str(year)] = {"reports": total}
    print(f"   {year}: {total} reports in sample week")
    return st["years"][str(year)]


def main():
    cov = load()
    this_year = datetime.now(timezone.utc).year
    # Earlier runs could store "0 reports" for replies that were really "try later" or cut off:
    # ask again for every empty year, keep the years that returned reports.
    for st in cov["stations"].values():
        st["years"] = {y: v for y, v in st["years"].items() if v.get("reports", 0) > 0}
    for sid, name in STATIONS.items():
        st = cov["stations"].setdefault(name, {"id": sid, "years": {}})
        empty_run = 0
        print(f"-> {name} ({sid})")
        for year in range(this_year, FIRST_YEAR - 1, -1):
            if time.time() - START > MAX_RUNTIME:
                print("Time limit reached; saving progress for the next run.")
                save(cov)
                return 2
            done = st["years"].get(str(year))
            if done is None:
                done = check_year(sid, st, year)
                if done is None:  # Ogimet kept failing: leave this year for the next run
                    print(f"   {year}: failed, will retry next run")
                    save(cov)
                    continue
                save(cov)
            empty_run = empty_run + 1 if done.get("reports", 0) == 0 else 0
            if empty_run >= EMPTY_STOP:
                break
        # Spot-check a few old years in case the station had a long gap before its "first" year
        found = [int(y) for y, v in st["years"].items() if v.get("reports", 0) > 0]
        if found and min(found) > FIRST_YEAR:
            for year in SPOT_YEARS:
                if year < min(found) and str(year) not in st["years"] and not time.time() - START > MAX_RUNTIME:
                    if check_year(sid, st, year) is not None:
                        save(cov)
    save(cov)
    print("Coverage check complete.")
    for name, s in cov["stations"].items():
        print(f"   {name:20s} {s['first_year']} - {s['last_year']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
