import sys
import types
import unittest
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


if __name__ == "__main__":
    unittest.main()
