"""Backfill SYNOP history from Ogimet into yearly Google Sheets and JSON files.

For every station and year it fetches Ogimet week by week (Ogimet refuses
much longer ranges), parses the pages with the same code as the live
3-hourly job, and then:

  * writes the year to the spreadsheet "Synops_<year>", one tab per station,
    with the same columns as the live job (newest row at the top). Rows
    already in a tab are kept; only missing timestamps are added.
  * writes data/history/<Station>/<year>.json   (3-hourly records)
  * updates data/daily/<Station>.json            (one line per IMD day:
    max from the 12 UTC report, min and 24 h rain from the 03 UTC report,
    RH at 08:30 and 17:30 IST)

Which years to fetch comes from data/station_coverage.json (written by
coverage_check.py), so years before a station started are skipped.

Progress is kept per station in data/backfill_progress/<Station>.json, so
the job can stop and resume, and several jobs can run side by side. It stops by itself before GitHub's 6-hour limit and leaves a file
named .backfill_more when there is work left, so the workflow can start
the next run.

Settings (environment variables):
  BACKFILL_YEARS     e.g. "2001-2026" or "2025" (default: all covered years)
  BACKFILL_STATIONS  comma-separated names, or "all" (default)
  BACKFILL_SHEETS    "yes" (default) to write Google Sheets, "no" for JSON only
  BACKFILL_DELAY     seconds between Ogimet requests, e.g. "22-25" (default; Ogimet allows 1 per 20 s per IP)
  BACKFILL_GROUP     this job's group number, 0-based (default 0)
  BACKFILL_GROUPS    how many parallel jobs share the stations (default 1)
"""
import importlib.util
import json
import os
import random
import sys
import time
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "data")
COVERAGE = os.path.join(DATA, "station_coverage.json")
PROGRESS_DIR = os.path.join(DATA, "backfill_progress")  # one file per station, so parallel jobs never share a file
MORE_FLAG = os.path.join(HERE, ".backfill_more")
MAX_RUNTIME = 5.4 * 3600
WEEK = 7  # days per Ogimet request

spec = importlib.util.spec_from_file_location("prod", os.path.join(HERE, "3 hourly_data fetch_production.py"))
prod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prod)

from json_export import df_to_records, slug  # noqa: E402

HEADERS = {"User-Agent": "Mozilla/5.0", "Cache-Control": "no-cache"}
START = time.time()


# ---------------------------------------------------------------- settings
def parse_range(text, lo, hi):
    text = (text or "").strip()
    if not text or text == "all":
        return list(range(hi, lo - 1, -1))
    if "-" in text:
        a, b = (int(x) for x in text.split("-", 1))
        return list(range(max(a, b), min(a, b) - 1, -1))
    return [int(text)]


DELAY = tuple(float(x) for x in os.environ.get("BACKFILL_DELAY", "22-25").split("-"))
WRITE_SHEETS = os.environ.get("BACKFILL_SHEETS", "yes").lower() != "no"


def load_json(path, default):
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    return default


def save_json(path, obj, compact=False):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        if compact:
            json.dump(obj, f, separators=(",", ":"))
        else:
            json.dump(obj, f, indent=1, sort_keys=True)
            f.write("\n")


def progress_path(name):
    return os.path.join(PROGRESS_DIR, slug(name) + ".json")


def out_of_time():
    return time.time() - START > MAX_RUNTIME


# ---------------------------------------------------------------- Ogimet
NO_DATA = "NO DATA FOUND"
LIMIT = "Limit for old data queries exceeded"  # Ogimet: one old-data query per 20 s per IP


def ask_ogimet(station_id, name, end, ndays=WEEK, hour=21):
    """One Ogimet query, retried by the kind of answer.

    Returns a DataFrame (empty = Ogimet says NO DATA FOUND), or None if it kept refusing.
    """
    url = prod.ogimet_url(station_id, end.year, end.month, end.day, hour, ndays)
    for attempt in range(12):
        why, wait = None, 0
        try:
            r = requests.get(url, headers=HEADERS, timeout=45)
            text = r.text or ""
            if r.status_code == 200:
                df = prod.parse_ogimet(text, name)
                if df is not None:
                    return df
                if NO_DATA in text:
                    return pd.DataFrame()
            if LIMIT in text:
                why, wait = "Ogimet limit (1 query per 20 s)", 25
            elif r.status_code in (403, 429) or "403 Forbidden" in text:
                why, wait = "403 Forbidden (asked too often)", [120, 300, 600][min(attempt, 2)]
            else:
                why, wait = f"unexpected reply (HTTP {r.status_code}, {len(text)} bytes)", 60
        except Exception as e:
            why, wait = f"network error: {e}", 60
        print(f"      ! {name} {end}: {why}; retrying in {wait}s")
        time.sleep(wait)
    return None


def year_windows(year):
    """(start, end) pairs: each month as day 1 -> day 29 (28 days), then day 29 -> month end.

    Ogimet only returns the part of a window inside the month where it STARTS, and refuses
    windows longer than about 28 days (tested: 28 days OK, 31 refused). Every window starts at
    00:00 inside its month. The current month stops at today 00:00 (Ogimet refuses future ends).
    """
    today = datetime.now(timezone.utc).date()
    out = []
    for month in range(1, 13):
        first = date(year, month, 1)
        nxt = date(year + (month == 12), month % 12 + 1, 1)
        for start, end in ((first, min(first + timedelta(days=28), nxt)), (first + timedelta(days=28), nxt)):
            if start >= nxt or start >= today:
                continue
            end = min(end if end > start else start + timedelta(days=1), today)
            if end <= start:
                continue
            out.append((start, end))
        if first >= today:
            break
    return out


def fetch_year(station_id, name, year, on_quarter=None):
    """All reports for one calendar year (UTC). None if Ogimet kept refusing.

    on_quarter(df_so_far) is called after each 3 months so results are saved as they come.
    """
    parts, quarter = [], 1
    for start, end in year_windows(year):
        # Ogimet: "N days before <end> at 00:00" -> start..end inclusive, all inside start's month
        df = ask_ogimet(station_id, name, end, ndays=(end - start).days, hour=0)
        time.sleep(random.uniform(*DELAY))
        if df is None:
            return None
        if not df.empty:
            df = df[df["Timestamp_UTC"].dt.month == start.month]
        print(f"   {name} {year} {start:%d %b} to {end:%d %b}: {len(df)} reports")
        if not df.empty:
            parts.append(df)
        q = (start.month - 1) // 3 + 1
        if on_quarter and parts and q > quarter:
            quarter = q
            on_quarter(_clean_year(parts, year))
    return _clean_year(parts, year) if parts else pd.DataFrame()


def _clean_year(parts, year):
    df = pd.concat(parts, ignore_index=True)
    df = df[df["Timestamp_UTC"].dt.year == year]
    return df.drop_duplicates(subset=["Timestamp_UTC"]).sort_values("Timestamp_UTC")


def year_has_data(station_id, name, year):
    """Quick look (mid-January, then mid-July) before skipping a year. None if Ogimet kept refusing."""
    for m in (1, 7):
        df = ask_ogimet(station_id, name, date(year, m, 22), ndays=WEEK, hour=0)  # 15-22, inside the month
        time.sleep(random.uniform(*DELAY))
        if df is None:
            return None
        if not df.empty:
            return True
    return False


# ---------------------------------------------------------------- outputs
def write_history_json(name, year, proc):
    path = os.path.join(DATA, "history", slug(name), f"{year}.json")
    recs = df_to_records(proc)
    save_json(path, [recs[k] for k in sorted(recs)], compact=True)
    return path


def _num(v):
    try:
        f = float(v)
        return None if pd.isna(f) else round(f, 1)
    except (TypeError, ValueError):
        return None


def update_daily_json(name, proc):
    """IMD-day summary: min, 24 h rain and RH 08:30 from 03 UTC; max and RH 17:30 from 12 UTC."""
    path = os.path.join(DATA, "daily", slug(name) + ".json")
    days = {d["d"]: d for d in load_json(path, [])}
    t = pd.to_datetime(proc["Timestamp_UTC"].str.replace(" UTC", "", regex=False), errors="coerce")
    df = proc.assign(_t=t).dropna(subset=["_t"])
    for _, r in df.iterrows():
        ts = r["_t"]
        if ts.hour not in (3, 12) or ts.minute:
            continue
        key = ts.strftime("%Y-%m-%d")  # 03 and 12 UTC fall on the same IST date
        rec = days.setdefault(key, {"d": key})
        if ts.hour == 3:
            rec["tn"] = _num(r.get("Tmin"))
            rec["rain"] = _num(r.get("Cumulative_Rain"))
            rec["rh8"] = _num(r.get("Humidity"))
        else:
            rec["tx"] = _num(r.get("Tmax"))
            rec["rh17"] = _num(r.get("Humidity"))
    save_json(path, [days[k] for k in sorted(days)], compact=True)


def with_retry(what, fn):
    """Retry Google Sheets calls on temporary errors (429, 5xx, network)."""
    waits = [15, 30, 60, 120, 240]
    for attempt in range(len(waits) + 1):
        try:
            return fn()
        except Exception as e:
            code = getattr(getattr(e, "response", None), "status_code", None)
            temporary = code in (429, 500, 502, 503, 504) or code is None
            if not temporary or attempt == len(waits):
                raise
            print(f"      ! Google Sheets {what}: {e}; retrying in {waits[attempt]}s")
            time.sleep(waits[attempt])


class Sheets:
    def __init__(self):
        import gspread
        from oauth2client.service_account import ServiceAccountCredentials
        scope = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
        creds = ServiceAccountCredentials.from_json_keyfile_name(prod.JSON_FILE, scope)
        self.gspread = gspread
        self.client = gspread.authorize(creds)
        self.books = {}

    def book(self, year):
        if year not in self.books:
            try:
                self.books[year] = with_retry("open", lambda: self.client.open(f"Synops_{year}"))
            except self.gspread.exceptions.SpreadsheetNotFound:
                self.books[year] = None
        return self.books[year]

    def write(self, year, name, proc):
        return with_retry(f"write {name} {year}", lambda: self._write(year, name, proc))

    def _write(self, year, name, proc):
        sh = self.book(year)
        cols = proc.columns.tolist()
        rows = proc.sort_values("Timestamp_UTC", ascending=False).fillna("").values.tolist()
        tab = name[:31]
        try:
            ws = sh.worksheet(tab)
            existing = ws.get_all_values()
        except self.gspread.exceptions.WorksheetNotFound:
            ws = sh.add_worksheet(title=tab, rows=str(len(rows) + 50), cols=str(len(cols) + 2))
            existing = []
        if existing:
            # Keep what is already there (e.g. rows from the live job) and add the missing timestamps
            header = existing[0]
            have = {r[0] for r in existing[1:] if r}
            old = [dict(zip(header, r)) for r in existing[1:] if r]
            new = [dict(zip(cols, r)) for r in rows if r[0] not in have]
            if not new and len(header) >= len(cols):
                return 0
            merged = sorted(old + new, key=lambda d: d.get("Timestamp_UTC", ""), reverse=True)
            rows_out = [[d.get(c, "") for c in cols] for d in merged]
        else:
            rows_out, new = rows, rows
        need = len(rows_out) + 1
        if ws.row_count < need or ws.col_count < len(cols):
            ws.resize(rows=max(ws.row_count, need + 50), cols=max(ws.col_count, len(cols)))
        ws.update(values=[cols] + rows_out, range_name="A1")
        return len(new)


# ---------------------------------------------------------------- main
def main():
    if os.path.exists(MORE_FLAG):
        os.remove(MORE_FLAG)
    cov = load_json(COVERAGE, None)
    if not cov:
        print("data/station_coverage.json is missing: run the coverage check first.")
        return 1
    this_year = datetime.now(timezone.utc).year
    years = parse_range(os.environ.get("BACKFILL_YEARS"), 2000, this_year)
    wanted = os.environ.get("BACKFILL_STATIONS", "all").strip()
    stations = [(sid, n) for sid, n in prod.STATIONS.items()
                if wanted in ("", "all") or n in [w.strip() for w in wanted.split(",")]]
    group, groups = int(os.environ.get("BACKFILL_GROUP", "0")), int(os.environ.get("BACKFILL_GROUPS", "1"))
    stations = [st for i, st in enumerate(stations) if i % groups == group]
    print("Stations in this job: " + ", ".join(n for _, n in stations))
    progress = {n: load_json(progress_path(n), {}) for _, n in stations}
    sheets = Sheets() if WRITE_SHEETS else None
    missing_books = set()

    # Recent years first, so the most useful history arrives soonest
    for year in years:
        if sheets and sheets.book(year) is None:
            missing_books.add(year)
            print(f"== {year}: spreadsheet Synops_{year} not found (or not shared); skipping this year")
            continue
        for sid, name in stations:
            st = cov["stations"].get(name)
            if not st or st.get("first_year") is None:
                if year == years[0]:
                    print(f"   {name}: not in the coverage results; skipped")
                continue
            done = progress[name].get(str(year))
            if done and (done.get("complete") or done.get("probe") == "no data"):
                continue
            if year < st["first_year"] - 1:
                # Before the first year found: look once with the exact reading before skipping
                if out_of_time():
                    open(MORE_FLAG, "w").close()
                    return 0
                found = year_has_data(sid, name, year)
                if found is None:
                    open(MORE_FLAG, "w").close()
                    continue
                if not found:
                    print(f"   {name} {year}: NO DATA FOUND (checked January and July)")
                    progress[name][str(year)] = {"probe": "no data"}
                    save_json(progress_path(name), progress[name])
                    continue
                print(f"   {name} {year}: has data after all; fetching the year")
            if out_of_time():
                print("Time limit reached; progress saved for the next run.")
                open(MORE_FLAG, "w").close()
                return 0
            print(f"== {year} {name}")

            def save_part(df, _y=year, _n=name):
                proc_part = prod.process_rainfall(df)
                write_history_json(_n, _y, proc_part)
                update_daily_json(_n, proc_part)
                if sheets:
                    try:
                        sheets.write(_y, _n, proc_part)
                    except Exception as e:  # the year-end save will write everything again
                        print(f"   {_n} {_y}: sheet save skipped for now ({e})")
                print(f"   {_n} {_y}: saved {len(df)} reports so far")

            raw = fetch_year(sid, name, year, on_quarter=save_part)
            if raw is None:
                print(f"   {name} {year}: Ogimet kept failing; will retry next run")
                open(MORE_FLAG, "w").close()
                continue
            # The current year counts as done once fetched; the live 3-hourly job keeps it up to date
            entry = {"rows": int(len(raw)), "complete": True,
                     "at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")}
            if raw.empty:
                print(f"   {name} {year}: no reports")
            else:
                proc = prod.process_rainfall(raw)
                write_history_json(name, year, proc)
                update_daily_json(name, proc)
                if sheets:
                    try:
                        entry["sheet_rows_added"] = sheets.write(year, name, proc)
                    except Exception as e:
                        print(f"   {name} {year}: Google Sheets still failing ({e}); will redo this year next round")
                        open(MORE_FLAG, "w").close()
                        continue
                print(f"   {name} {year}: {len(raw)} reports, "
                      f"{(raw['Condition'] != '').sum()} with a condition")
            progress[name][str(year)] = entry
            save_json(progress_path(name), progress[name])

    if missing_books:
        print("Spreadsheets to create and share: " + ", ".join(f"Synops_{y}" for y in sorted(missing_books)))
    print("Backfill pass finished.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
