import requests
import json
import time

species = [
    "Dermochelys coriacea",
    "Chelonia mydas",
    "Caretta caretta",
    "Eretmochelys imbricata"
]

start_date = "1980-01-01"
all_records = []

for name in species:
    print(f"\nChecking total for {name} since {start_date}...")
    # Get total first
    r = requests.get("https://api.obis.org/v3/occurrence", params={
        "scientificname": name,
        "startdate": start_date,
        "size": 1
    }, timeout=30)
    total = r.json().get("total", 0)
    print(f"  Total available: {total}")

    after = None
    fetched = 0
    while True:
        params = {
            "scientificname": name,
            "startdate": start_date,
            "size": 10000,
            "fields": "decimalLatitude,decimalLongitude,scientificName,eventDate,year,month,depth,sst,sss,basisOfRecord,dataset_id,id"
        }
        if after:
            params["after"] = after

        r = requests.get("https://api.obis.org/v3/occurrence", params=params, timeout=60)
        r.raise_for_status()
        data = r.json()
        results = data.get("results", [])
        if not results:
            break

        all_records.extend(results)
        fetched += len(results)
        print(f"  Fetched {fetched}/{total}")

        # next page starts after the last id
        after = results[-1].get("id")
        if len(results) < 10000:
            break
        time.sleep(0.5)

print(f"\nTotal records collected: {len(all_records)}")

# Keep only records with coordinates
cleaned = []
for rec in all_records:
    lat = rec.get("decimalLatitude")
    lon = rec.get("decimalLongitude")
    if lat is not None and lon is not None:
        cleaned.append({
            "latitude": lat,
            "longitude": lon,
            "scientific_name": rec.get("scientificName"),
            "event_date": rec.get("eventDate"),
            "year": rec.get("year"),
            "month": rec.get("month"),
            "depth": rec.get("depth"),
            "sea_surface_temp": rec.get("sst"),
            "sea_surface_salinity": rec.get("sss"),
            "basis_of_record": rec.get("basisOfRecord"),
            "dataset_id": rec.get("dataset_id")
        })

with open("historical_sightings.json", "w") as f:
    json.dump(cleaned, f)

print(f"Saved {len(cleaned)} records with coordinates to historical_sightings.json")