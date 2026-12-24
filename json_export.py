"""Merge SYNOP observations into per-station JSON files under data/obs/.

Used by:
  - "3 hourly_data fetch_production.py" (call export_frames(all_data_frames) after the Sheets update)
  - seed_from_sheets.py (one-time import of history from the monthly Google Sheets)

Record format (3-hourly, keyed by UTC time):
  {"t": "2026-12-20T03:00Z", "T": 21.4, "Tx": null, "Tn": null, "Td": 9.8,
   "H": 52, "D": "NNW", "W": 7, "P": 1015.2, "R": 0.0, "C": "Haze", "N": 2}
"""
import json
import os
import re

import pandas as pd

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
OBS_DIR = os.path.join(DATA_DIR, "obs")

COLS = {  # sheet/DataFrame column -> compact key
    "Temp": "T", "Tmax": "Tx", "Tmin": "Tn", "DewPoint": "Td",
    "Humidity": "H", "Wind_Dir": "D", "WindSpd": "W", "Pressure": "P",
    "Reported Rain": "R", "Condition": "C", "Cloud": "N",
}


def slug(name):
    return re.sub(r"[^A-Za-z0-9]+", "_", name).strip("_")


def _num(v):
    try:
        f = float(v)
        return None if pd.isna(f) else round(f, 2)
    except (TypeError, ValueError):
        return None


def _iso(ts):
    """'2026-12-20 03:00 UTC' (or a datetime) -> '2026-12-20T03:00Z'."""
    t = pd.to_datetime(str(ts).replace(" UTC", ""), errors="coerce")
    return None if pd.isna(t) else t.strftime("%Y-%m-%dT%H:%MZ")


def df_to_records(df):
    out = {}
    for _, row in df.iterrows():
        t = _iso(row.get("Timestamp_UTC"))
        if not t:
            continue
        rec = {"t": t}
        for col, key in COLS.items():
            v = row.get(col)
            if key in ("D", "C"):
                v = str(v).strip() if v is not None and str(v).strip() not in ("", "nan", "None") else None
                rec[key] = v
            else:
                rec[key] = _num(v)
        out[t] = rec
    return out


def merge_station(name, records):
    os.makedirs(OBS_DIR, exist_ok=True)
    path = os.path.join(OBS_DIR, slug(name) + ".json")
    existing = {}
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            existing = {r["t"]: r for r in json.load(f)}
    existing.update(records)  # newer fetch wins
    merged = [existing[k] for k in sorted(existing)]
    with open(path, "w", encoding="utf-8") as f:
        json.dump(merged, f, separators=(",", ":"))
    return len(merged)


def export_frames(frames):
    """frames: {station_name: DataFrame as produced by process_rainfall()}."""
    for name, df in frames.items():
        n = merge_station(name, df_to_records(df))
        print(f"   -> JSON {name}: {n} records")
