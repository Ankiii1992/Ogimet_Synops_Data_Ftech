"""One-time import: read every 'Synops_<Month>_<Year>' spreadsheet the service account can see
and merge all station tabs into data/obs/*.json. Safe to re-run (merges by timestamp)."""
import gspread
import pandas as pd
from oauth2client.service_account import ServiceAccountCredentials

from json_export import df_to_records, merge_station

scope = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
creds = ServiceAccountCredentials.from_json_keyfile_name("service_account.json", scope)
client = gspread.authorize(creds)

collected = {}
for sh in client.openall():
    if not sh.title.startswith("Synops_"):
        continue
    print("Reading", sh.title)
    for ws in sh.worksheets():
        rows = ws.get_all_values()
        if len(rows) < 2:
            continue
        df = pd.DataFrame(rows[1:], columns=rows[0])
        collected.setdefault(ws.title, {}).update(df_to_records(df))

for station, recs in collected.items():
    print(f"{station}: {merge_station(station, recs)} records")
