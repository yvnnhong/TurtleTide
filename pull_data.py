import requests
import json
import pandas as pd
from datetime import datetime

species = [
    "Dermochelys coriacea",
    "Chelonia mydas",
    "Caretta caretta",
    "Eretmochelys imbricata"
]

all_records = []
for name in species:
    url = "https://api.obis.org/v3/occurrence"
    params = {
        "scientificname": name,
        "size": 2000,  # adjust if you want more or less
        "fields": "decimalLatitude,decimalLongitude,scientificName,eventDate,depth,sst,sss,basisOfRecord,dataset_id,year,month"
    }
    r = requests.get(url, params=params)
    data = r.json()
    all_records.extend(data.get("results", []))
    print(f"{name}: {len(data.get('results', []))} records")

df = pd.DataFrame(all_records)
df = df.dropna(subset=["decimalLatitude", "decimalLongitude"])
df = df.rename(columns={
    "decimalLatitude": "latitude",
    "decimalLongitude": "longitude",
    "scientificName": "scientific_name",
    "eventDate": "event_date",
    "sst": "sea_surface_temp",
    "sss": "sea_surface_salinity",
    "dataset_id": "dataset_id"
})

# Sightings JSON
df.to_json("sightings.json", orient="records", date_format="iso")
print(f"Saved {len(df)} sightings to sightings.json")

# Simple monthly anomaly-style summary for the line chart
if "year" in df.columns and "month" in df.columns:
    monthly = df.groupby(["year", "month"]).size().reset_index(name="sighting_count")
    monthly.to_json("anomalies.json", orient="records")
    print("Saved anomalies.json")