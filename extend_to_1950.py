import json
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from pathlib import Path

SOURCE = Path("frontend/src/data/turtletide.json")
SPECIES = [
    "Dermochelys coriacea",
    "Chelonia mydas",
    "Caretta caretta",
    "Eretmochelys imbricata",
]
WATER = {
    "North Atlantic Ocean": "North Atlantic",
    "South Atlantic Ocean": "South Atlantic",
    "North Pacific Ocean": "North Pacific",
    "South Pacific Ocean": "South Pacific",
    "Indian Ocean": "Indian Ocean",
    "Mediterranean Sea": "North Atlantic",
    "Gulf of Mexico": "North Atlantic",
    "Caribbean Sea": "North Atlantic",
}

def fallback(lat, lon):
    if lat is None or lon is None:
        return None
    lat, lon = float(lat), float(lon)
    if 20 <= lon < 147:
        return "Indian Ocean"
    if lon >= 147 or lon <= -100:
        return "North Pacific" if lat >= 0 else "South Pacific"
    return "North Atlantic" if lat >= 0 else "South Atlantic"

def num(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None

records = []
for name in SPECIES:
    query = urllib.parse.urlencode({
        "scientificname": name,
        "startdate": "1950-01-01",
        "enddate": "1979-12-31",
        "size": 10000,
    })
    with urllib.request.urlopen("https://api.obis.org/v3/occurrence?" + query, timeout=120) as response:
        page = json.load(response)
    print(name, page["total"])
    records.extend(row for row in page["results"] if not row.get("dropped"))

snap = json.loads(SOURCE.read_text(encoding="utf-8"))
names = [item["scientific"] for item in snap["species"]]
basin_index = {name: index for index, name in enumerate(snap["basins"])}
monthly = defaultdict(int)
points = []
skipped = 0
for row in records:
    name = row.get("scientificName")
    year = num(row.get("date_year")) or num(row.get("year"))
    month = num(row.get("month"))
    if name not in names or year is None or month is None or not 1950 <= year <= 1979 or not 1 <= month <= 12:
        skipped += 1
        continue
    basin = WATER.get(row.get("waterBody") or "") or fallback(row.get("decimalLatitude"), row.get("decimalLongitude"))
    if basin not in basin_index:
        skipped += 1
        continue
    species_index = names.index(name)
    basin_id = basin_index[basin]
    monthly[(species_index, basin_id, year, month)] += 1
    lat, lon = row.get("decimalLatitude"), row.get("decimalLongitude")
    if lat is not None and lon is not None:
        points.append([round(float(lat), 2), round(float(lon), 2), species_index, year, month, basin_id])

before = Counter()
for species_index, basin_id, year, month, count in snap["monthly"]:
    before[species_index] += count
snap["monthly"] = [[*key, count] for key, count in sorted(monthly.items())] + snap["monthly"]
snap["points"] = points + snap["points"]
after = Counter()
for species_index, basin_id, year, month, count in snap["monthly"]:
    after[species_index] += count
for index, item in enumerate(snap["species"]):
    item["count"] = after[index]
    print(item["common"], before[index], "->", after[index])
snap["generated"] = "1950-01-01"
SOURCE.write_text(json.dumps(snap, separators=(",", ":")), encoding="utf-8")
print("added", sum(monthly.values()), "skipped", skipped)