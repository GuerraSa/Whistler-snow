import sys
import types
import unittest
from datetime import datetime
from unittest import mock

# cred.py is git-ignored; the test needs no real token
sys.modules.setdefault("cred", types.SimpleNamespace(NOTION_TOKEN="test", GEMINI_API_KEY="test"))

# internal_tools is a private package that CI cannot install; these tests use FakeClient
sys.modules.setdefault("internal_tools", types.SimpleNamespace(NotionClient=object))

from jobs import weather


class FakeClient:
    class Props:
        title = date = select = rich_text = number = relation = staticmethod(lambda value: value)

    def __init__(self, rows, refused=()):
        self.rows, self.payloads, self.added, self.refused = rows, [], [], refused

    def query_datasource(self, payload=None, strict=False):
        self.payloads.append(payload)
        return self.rows

    def add_row(self, properties):
        if properties["Time of Day"] in self.refused:
            return None
        self.added.append(properties)
        return {"id": "new-page"}


class TestExistingForecasts(unittest.TestCase):
    def test_keys_match_what_upload_checks(self):
        # Shape of a real Notion row: date-only start, select name
        row = {"properties": {"Forecast Date": {"date": {"start": "2026-11-25", "end": None, "time_zone": None}},
                              "Time of Day": {"select": {"name": "AM"}}}}
        client = FakeClient([row])
        keys = weather.fetch_existing_forecasts(client, "1480m - 2026-11-25 09:00")
        self.assertEqual(keys, {("2026-11-25", "AM")})
        self.assertEqual(client.payloads[0]["filter"]["title"], {"equals": "1480m - 2026-11-25 09:00"})

    def test_empty_fields_do_not_crash(self):
        row = {"properties": {"Forecast Date": {"date": None}, "Time of Day": {"select": None}}}
        self.assertEqual(weather.fetch_existing_forecasts(FakeClient([row]), "t"), {(None, None)})


# Made-up report: every AM cell has no value, every PM cell has a real 0
SNOW_FORECAST_HTML = """
<div class="location-subheader-issued__value"><b>9 am 25 Nov 2026</b></div>
<table class="forecast-table__table">
  <tr data-row="days"><td data-date="2026-11-25" colspan="2">Wednesday</td></tr>
  <tr data-row="time"><td>AM</td><td>PM</td></tr>
  <tr data-row="phrases"><td><span class="forecast-table__phrase">clear</span></td>
                         <td><span class="forecast-table__phrase">cloudy</span></td></tr>
  <tr data-row="snow"><td></td><td><span class="snow-amount__value">0</span></td></tr>
  <tr data-row="rain"><td></td><td><span class="rain-amount__value">0</span></td></tr>
  <tr data-row="temperature-max"><td></td><td><span class="temp-value">0</span></td></tr>
  <tr data-row="temperature-min"><td></td><td><span class="temp-value">0</span></td></tr>
  <tr data-row="freezing-level"><td></td><td><span class="level-value">0</span></td></tr>
</table>
"""


class TestSnowForecastUpload(unittest.TestCase):
    def test_missing_temperatures_stay_empty_and_real_zeros_stay_zero(self):
        client = FakeClient([])
        with mock.patch.object(weather.scraper, "scrape_dynamic_content", return_value=SNOW_FORECAST_HTML), \
                mock.patch.object(weather, "NotionClient", return_value=client), \
                mock.patch("builtins.print"):  # the messages have emoji, which a Windows log file can refuse
            weather._process_snow_forecast("https://example.com", "1480m")

        fields = ("Time of Day", "High", "Low", "Freezing Level (m)", "Precipitation Amount")
        self.assertEqual([tuple(row[f] for f in fields) for row in client.added],
                         [("AM", None, None, None, 0), ("PM", 0, 0, 0, 0)])

    def test_refused_row_is_reported_not_counted_as_added(self):
        client = FakeClient([], refused={"PM"})
        with mock.patch.object(weather.scraper, "scrape_dynamic_content", return_value=SNOW_FORECAST_HTML), \
                mock.patch.object(weather, "NotionClient", return_value=client), \
                mock.patch("builtins.print") as printed:
            weather._process_snow_forecast("https://example.com", "1480m")

        output = "\n".join(str(call.args[0]) for call in printed.call_args_list)
        self.assertIn("Uploaded 2026-11-25 (AM)", output)
        self.assertNotIn("Uploaded 2026-11-25 (PM)", output)
        self.assertIn("Not added: 2026-11-25 (PM)", output)
        self.assertIn("added 1, failed 1", output)


SNOW_TABLE = """
<div class="about-weather-summary__content">Weather (Next 3 days): Turning colder.</div>
<table class="forecast-table__table">
  <tr data-row="days"><td data-date="2025-01-01" colspan="2"></td><td data-date="2025-01-02"></td></tr>
  <tr data-row="time"><td>AM</td><td>night</td><td>AM</td></tr>
  <tr data-row="phrases"><td><span class="forecast-table__phrase">Showers</span></td>
    <td><span class="forecast-table__phrase">Snow</span></td>
    <td><span class="forecast-table__phrase">Clear</span></td></tr>
  <tr data-row="snow"><td></td><td><span class="snow-amount__value">8</span></td><td></td></tr>
  <tr data-row="rain"><td><span class="rain-amount__value">3</span></td><td></td><td></td></tr>
  <tr data-row="temperature-max"><td><span class="temp-value">4</span></td>
    <td><span class="temp-value">-1</span></td><td><span class="temp-value">-3</span></td></tr>
  <tr data-row="temperature-min"><td><span class="temp-value">1</span></td>
    <td><span class="temp-value">-5</span></td><td><span class="temp-value">-7</span></td></tr>
  <tr data-row="freezing-level"><td><span class="level-value">2300</span></td>
    <td><span class="level-value">1200</span></td><td><span class="level-value">900</span></td></tr>
</table>
"""

RWDI_CARDS = """
<div class="alpine__card">
  <h3 class="alpine__card-period">Tonight</h3>
  <p class="alpine__card-summary">Flurries</p>
  <p class="alpine__card-temps">Low -6</p>
</div>
<div class="alpine__card">
  <h3 class="alpine__card-period">Thursday</h3>
  <p class="alpine__card-summary">Sunny</p>
  <p class="alpine__card-temps">High 2 Low -4</p>
</div>
"""


class TestForecastReports(unittest.TestCase):
    def check_report(self, elevation, header, body, expected):
        client = FakeClient([])
        title = expected[0]["Elevation + Update Time"]

        def run(html):
            client.added.clear()
            with mock.patch.object(weather.scraper, "scrape_dynamic_content", return_value=html), \
                    mock.patch.object(weather, "NotionClient", return_value=client), \
                    mock.patch.object(weather, "get_forecast_relation_id", return_value="page-" + elevation) as lookup, \
                    mock.patch.object(weather, "datetime", wraps=datetime) as clock, \
                    mock.patch("builtins.print"):
                clock.now.return_value = datetime(2025, 1, 2, tzinfo=weather.utils.WHISTLER_TZ)
                weather.update_forecast(elevation)
            if html != body:
                lookup.assert_called_once_with(elevation)
                self.assertEqual(client.payloads[-1], {
                    "filter": {"property": "Elevation + Update Time", "title": {"equals": title}}
                })

        run(header + body)
        self.assertEqual(client.added, expected)
        client.rows = [{"properties": {
            "Forecast Date": {"date": {"start": row["Forecast Date"]}},
            "Time of Day": {"select": {"name": row["Time of Day"]}},
        }} for row in client.added]

        run(header + body)
        self.assertEqual(client.added, [])
        client.rows = client.rows[:1]
        run(header + body)
        self.assertEqual(client.added, expected[1:])
        client.rows = []
        run(body)
        self.assertEqual(client.added, [])

    def test_snow_tables(self):
        header = '<div class="location-subheader-issued__value"><b>9 am 1 Jan 2025</b></div>'
        for elevation in ("1480m", "2248m"):
            with self.subTest(elevation=elevation):
                common = {
                    "Elevation + Update Time": elevation + " - 2025-01-01 09:00",
                    "Report Date": "2025-01-01T09:00:00-08:00",
                    "Forecast Elevation": ["page-" + elevation],
                    "Forecast Type": "AM", "Synopsis": "Turning colder.",
                }
                self.check_report(elevation, header, SNOW_TABLE, [
                    {**common, "Forecast Date": "2025-01-01", "Time of Day": "AM",
                     "Daily Summary": "Showers", "High": 4, "Low": 1, "Freezing Level (m)": 2300,
                     "Precipitation Type": "Rain", "Precipitation Amount": 3},
                    {**common, "Forecast Date": "2025-01-01", "Time of Day": "Night",
                     "Daily Summary": "Snow", "High": -1, "Low": -5, "Freezing Level (m)": 1200,
                     "Precipitation Type": "Snow", "Precipitation Amount": 8},
                    {**common, "Forecast Date": "2025-01-02", "Time of Day": "AM",
                     "Daily Summary": "Clear", "High": -3, "Low": -7, "Freezing Level (m)": 900,
                     "Precipitation Type": "None", "Precipitation Amount": 0},
                ])

    def test_rwdi_cards(self):
        header = '<div class="alpine__time-container">Issued Wed Jan 1 · 3:00pm</div>'
        common = {
            "Elevation + Update Time": "1800m - 2025-01-01 15:00",
            "Report Date": "2025-01-01T15:00:00-08:00",
            "Forecast Elevation": ["page-1800m"],
        }
        self.check_report("1800m", header, RWDI_CARDS, [
            {**common, "Forecast Date": "2025-01-01", "Time of Day": "Tonight",
             "Daily Summary": "Flurries", "High": None, "Low": -6},
            {**common, "Forecast Date": "2025-01-02", "Time of Day": "Thursday",
             "Daily Summary": "Sunny", "High": 2, "Low": -4},
        ])


if __name__ == "__main__":
    unittest.main()
