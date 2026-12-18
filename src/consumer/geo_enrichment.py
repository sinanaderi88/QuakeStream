import json
from pathlib import Path

from shapely.geometry import Point, shape


PROJECT_ROOT = Path(__file__).resolve().parents[2]
GEOJSON_PATH = (
    PROJECT_ROOT
    / "data"
    / "reference"
    / "ne_110m_admin_0_countries.geojson"
)


class ContinentEnricher:
    def __init__(self, geojson_path=GEOJSON_PATH):
        self.geojson_path = Path(geojson_path)
        self.countries = self._load_countries()

    def _load_countries(self):
        with self.geojson_path.open(encoding="utf-8") as file:
            geojson = json.load(file)

        countries = []

        for feature in geojson["features"]:
            properties = feature["properties"]
            continent = properties.get("CONTINENT")

            if not continent or continent == "Seven seas (open ocean)":
                continue

            geometry = shape(feature["geometry"])
            countries.append((geometry, continent))

        return countries

    def get_continent(self, longitude, latitude):
        if longitude is None or latitude is None:
            return "Unknown"

        if not (-180 <= longitude <= 180):
            return "Unknown"

        if not (-90 <= latitude <= 90):
            return "Unknown"

        point = Point(longitude, latitude)

        for geometry, continent in self.countries:
            if geometry.covers(point):
                return continent

        return "Unknown"
