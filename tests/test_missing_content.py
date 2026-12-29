import sys
import types
import unittest
from unittest import mock

# Same stand-ins as test_weather.py: this file loads first
sys.modules.setdefault("cred", types.SimpleNamespace(NOTION_TOKEN="test", GEMINI_API_KEY="test"))
sys.modules.setdefault("internal_tools", types.SimpleNamespace(NotionClient=object))

from jobs import conditions, history, weather

# Made-up pages
ISSUED = """
<div class="location-subheader-issued__value"><b>9 am 25 Nov 2026</b></div>
<div data-countdown><span class="hours">1</span><span class="minutes">30</span></div>
"""


def run(job, html, *args):
    """Runs a job on a made-up page. Returns (result, printed text, NotionClient mock)."""
    module = sys.modules[job.__module__]
    with mock.patch.object(module.scraper, "scrape_dynamic_content", return_value=html), \
            mock.patch.object(module, "NotionClient") as client, \
            mock.patch("builtins.print") as printed:
        result = job(*args)
    return result, " ".join(str(c.args[0]) for c in printed.call_args_list), client


class TestMissingContent(unittest.TestCase):
    def test_snowfall_history(self):
        pages = {"<div></div>": "no history table found",
                 '<div id="content_history">Date\nSnowfall\nSeason</div>': "no 'Base' heading found"}
        for html, warning in pages.items():
            with self.subTest(warning):
                _, output, client = run(history.update_snow_history, html)
                self.assertIn(f"Snowfall history page: {warning}", output)
                client.assert_not_called()

    def test_snow_forecast_keeps_countdown(self):
        for table in ("", '<table class="forecast-table__table"><tr data-row="time"><td>AM</td></tr></table>'):
            with self.subTest(table=table):
                minutes, output, client = run(weather._process_snow_forecast, ISSUED + table,
                                              "https://example.com", "1480m")
                self.assertEqual(minutes, 90)
                self.assertIn("1480m forecast page: no forecast table found", output)
                client.assert_not_called()

    def test_1800m_forecast_without_cards(self):
        html = '<div class="alpine__time-container">Issued Wed Nov 25 · 3:00pm</div>'
        _, output, client = run(weather._process_rwdi_1800m, html, "https://example.com", "1800m")
        self.assertIn("1800m forecast page: no forecast cards found", output)
        client.assert_not_called()

    def test_station_without_temperature_or_webcams(self):
        station = {"id": "station-id", "properties": {
            "Name": {"title": [{"text": {"content": "Test Station"}}]},
            "WhistlerPeak URL": {"url": "https://example.com"}}}
        client = mock.MagicMock()
        client.query_datasource.return_value = [station]
        playwright = mock.MagicMock()
        browser = playwright.return_value.__enter__.return_value.chromium.launch.return_value
        page = browser.new_context.return_value.new_page.return_value
        page.locator.return_value.first.count.return_value = 0

        with mock.patch.object(conditions.scraper, "sync_playwright", playwright), \
                mock.patch.object(conditions, "NotionClient", return_value=client), \
                mock.patch("builtins.print") as printed:
            conditions.sync_conditions()

        self.assertIn(mock.call("⚠️ No temperature or webcam images found for Test Station. Nothing uploaded."),
                      printed.call_args_list)
        client.add_row.assert_not_called()


if __name__ == "__main__":
    unittest.main()
