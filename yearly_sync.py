"""Keep the yearly sheets and the history JSON in step with the live 3-hourly job.

Called by "3 hourly_data fetch_production.py" after it has written the monthly sheet.
Each run it reads every station tab of this month's monthly sheet in one request,
adds the fetched rows, and then:

  * adds any missing rows to the yearly spreadsheet "Synops_<year>" (same tabs and columns),
  * merges the 3-hourly records into data/history/<Station>/<year>.json,
  * updates data/daily_live/<Station>.json (one line per IMD day, same format as data/daily/).

Because it works from the whole monthly tab, a missed run is filled in by the next one.

data/daily/<Station>.json belongs to the backfill job; the live job writes its days to
data/daily_live/ instead, so the two jobs never change the same file. The website reads both.
"""
import json
import os
import time

import pandas as pd

from json_export import df_to_records, slug

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "data")


def _retry(what, fn):
    """Retry Google Sheets calls on temporary errors (429, 5xx, network)."""
    for wait in (15, 30, 60, 0):
        try:
            return fn()
        except Exception as e:  # gspread APIError or a network error
            code = getattr(getattr(e, "response", None), "status_code", None)
            if wait == 0 or (code is not None and code != 429 and code < 500):
                raise
            print(f"   [!] {what}: {e} - retrying in {wait} s")
            time.sleep(wait)


def _year_of(ts):
    return str(ts)[:4]


# ---------------------------------------------------------------- read the monthly sheet
def monthly_frames(sh, names):
    """All rows of each station tab in this month's monthly sheet, as DataFrames."""
    titles = {ws.title for ws in sh.worksheets()}
    tabs = [n[:31] for n in names if n[:31] in titles]
    if not tabs:
        return {}
    res = _retry("read monthly sheet", lambda: sh.values_batch_get([f"'{t}'" for t in tabs]))
    out = {}
    for tab, vr in zip(tabs, res.get("valueRanges", [])):
        vals = vr.get("values", [])
        if len(vals) < 2:
            continue
        header = vals[0]
        rows = [r + [""] * (len(header) - len(r)) for r in vals[1:] if r and r[0]]
        out[tab] = pd.DataFrame([r[: len(header)] for r in rows], columns=header)
    return out


def combine(fetched, monthly):
    """Monthly-sheet rows plus freshly fetched rows (fetched wins on the same timestamp)."""
    out = {}
    for name in set(fetched) | set(monthly):
        parts = [df for df in (monthly.get(name[:31]), fetched.get(name)) if df is not None and not df.empty]
        if not parts:
            continue
        cols = list(dict.fromkeys(c for df in parts for c in df.columns))
        df = pd.concat([p.astype(object).reindex(columns=cols) for p in parts], ignore_index=True)
        df = df.drop_duplicates("Timestamp_UTC", keep="last").sort_values("Timestamp_UTC", ascending=False)
        out[name] = df.reset_index(drop=True)
    return out


# ---------------------------------------------------------------- yearly sheets
TEXT_COLS = {"Timestamp_UTC", "Timestamp_IST", "Station", "Wind_Dir", "Condition"}


def _cell(col, v):
    """Numbers read back from the monthly sheet come as text; store them as numbers, like the backfill does."""
    if col in TEXT_COLS or not isinstance(v, str) or v == "":
        return v
    try:
        f = float(v)
        return int(f) if f.is_integer() and "." not in v else f
    except ValueError:
        return v


def write_yearly(client, frames, cols):
    by_year = {}
    for name, df in frames.items():
        for year, part in df.groupby(df["Timestamp_UTC"].map(_year_of)):
            by_year.setdefault(year, {})[name] = part
    for year, stations in sorted(by_year.items()):
        try:
            sh = _retry(f"open Synops_{year}", lambda: client.open(f"Synops_{year}"))
        except Exception as e:
            print(f"   [!] Yearly sheet Synops_{year} not available: {e}")
            continue
        titles = {ws.title: ws for ws in sh.worksheets()}
        tabs = [n[:31] for n in stations if n[:31] in titles]
        res = _retry(f"read Synops_{year}", lambda: sh.values_batch_get([f"'{t}'!A:A" for t in tabs])) if tabs else {}
        have = {t: {r[0] for r in vr.get("values", [])[1:] if r} for t, vr in zip(tabs, res.get("valueRanges", []))}
        for name, part in stations.items():
            tab = name[:31]
            ws = titles.get(tab)
            if ws is None:
                ws = _retry(f"add tab {tab}", lambda: sh.add_worksheet(title=tab, rows="3200", cols=str(len(cols) + 2)))
                _retry(f"header {tab}", lambda: ws.update(values=[cols], range_name="A1"))
                have[tab] = set()
            new = part[~part["Timestamp_UTC"].isin(have.get(tab, set()))]
            if new.empty:
                continue
            rows = [[_cell(c, v) for c, v in zip(cols, r)]
                    for r in new.reindex(columns=cols).sort_values("Timestamp_UTC", ascending=False).astype(object).where(lambda d: d.notna(), "").values.tolist()]
            # The live rows are newer than everything already in the yearly tab, so they go on top (row 2)
            _retry(f"write {tab} {year}", lambda: ws.insert_rows(rows, row=2))
            print(f"   -> Synops_{year} / {tab}: added {len(rows)} rows")
            time.sleep(1)


# ---------------------------------------------------------------- JSON files
def _load(path, default):
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    return default


def _save(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, separators=(",", ":"))


def _num(v):
    try:
        f = float(v)
        return None if pd.isna(f) else round(f, 1)
    except (TypeError, ValueError):
        return None


def write_history(name, df):
    for year, part in df.groupby(df["Timestamp_UTC"].map(_year_of)):
        path = os.path.join(DATA, "history", slug(name), f"{year}.json")
        recs = {r["t"]: r for r in _load(path, [])}
        recs.update(df_to_records(part))
        _save(path, [recs[k] for k in sorted(recs)])


def write_daily_live(name, df):
    """IMD-day summary: min, 24 h rain and RH 08:30 from 03 UTC; max and RH 17:30 from 12 UTC."""
    path = os.path.join(DATA, "daily_live", slug(name) + ".json")
    days = {d["d"]: d for d in _load(path, [])}
    t = pd.to_datetime(df["Timestamp_UTC"].astype(str).str.replace(" UTC", "", regex=False), errors="coerce")
    for (_, r), ts in zip(df.iterrows(), t):
        if pd.isna(ts) or ts.hour not in (3, 12) or ts.minute:
            continue
        key = ts.strftime("%Y-%m-%d")  # 03 and 12 UTC fall on the same IST date
        rec = days.setdefault(key, {"d": key})
        if ts.hour == 3:
            rec.update(tn=_num(r.get("Tmin")), rain=_num(r.get("Cumulative_Rain")), rh8=_num(r.get("Humidity")))
        else:
            rec.update(tx=_num(r.get("Tmax")), rh17=_num(r.get("Humidity")))
    _save(path, [days[k] for k in sorted(days)])


# ---------------------------------------------------------------- entry point
def sync(client, monthly_sheet, fetched, all_names=()):
    """fetched: {station_name: DataFrame from process_rainfall()}; all_names: every station,
    so a station with nothing new this run still gets its monthly rows copied."""
    cols = next(iter(fetched.values())).columns.tolist()
    names = list(dict.fromkeys(list(all_names) + list(fetched)))
    try:
        monthly = monthly_frames(monthly_sheet, names)
    except Exception as e:
        print(f"   [!] Could not read the monthly sheet, using fetched rows only: {e}")
        monthly = {}
    frames = combine(fetched, monthly)
    for name, df in frames.items():
        try:
            write_history(name, df)
            write_daily_live(name, df)
        except Exception as e:
            print(f"   [!] JSON history for {name} failed: {e}")
    try:
        write_yearly(client, frames, cols)
    except Exception as e:
        print(f"   [!] Yearly sheet update failed: {e}")
