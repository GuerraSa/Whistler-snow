import sys
import types
import unittest
from datetime import datetime
from unittest import mock

import pandas as pd

# cred.py is git-ignored; the test needs no real token
sys.modules.setdefault("cred", types.SimpleNamespace(NOTION_TOKEN="test", GEMINI_API_KEY="test"))

# internal_tools is a private package that CI cannot install; these tests use FakeClient
sys.modules.setdefault("internal_tools", types.SimpleNamespace(NotionClient=object))

from jobs import history


class FakeClient:
    class Props:
        title = date = number = relation = staticmethod(lambda value: value)

    def __init__(self, existing):
        self.query_datasource = mock.Mock(return_value=existing)
        self.added = []

    def add_row(self, properties):
        self.added.append(properties)
        return True


class TestSnowHistory(unittest.TestCase):
    def import_rows(self, client, rows):
        html = f'<div id="content_history">Date\nSnowfall\nSeason\nBase\n{rows}</div>'
        with mock.patch.object(history.scraper, "scrape_dynamic_content", return_value=html), \
                mock.patch.object(history, "NotionClient", return_value=client), \
                mock.patch.object(history, "datetime") as clock:
            clock.now.return_value = datetime(2026, 1, 5)
            history.update_snow_history()

    def test_only_new_days_with_snowfall_and_base_are_added(self):
        client = FakeClient(pd.DataFrame({"Date": ["2026-01-03"]}))
        self.import_rows(client, (
            "Jan 04\n5cm\n105cm\n80cm\n"
            "Jan 03\n3cm\n100cm\n78cm\n"
            "Jan 02\ncm\n97cm\n75cm\n"
            "Jan 01\n2cm\n97cm\ncm\n"
            "Dec 31\n0cm\n0cm\n0cm"
        ))
        client.query_datasource.assert_called_once_with(return_df=True, strict=True)
        self.assertEqual([
            (row["Date"], row["date"], row["Snow (cm)"], row["Season (cm)"], row["Base (cm)"])
            for row in client.added
        ], [
            ("2026-01-04", "2026-01-04", 5, 105, 80),
            ("2025-12-31", "2025-12-31", 0, 0, 0),
        ])

    def test_empty_database_accepts_day_with_unreadable_season_total(self):
        client = FakeClient(pd.DataFrame())
        self.import_rows(client, "Jan 04\n5cm\ncm\n80cm")
        self.assertEqual(len(client.added), 1)
        self.assertIsNone(client.added[0]["Season (cm)"])

    def test_missing_date_column_stops_before_writing(self):
        client = FakeClient(pd.DataFrame({"Name": ["2026-01-03"]}))
        with self.assertRaisesRegex(ValueError, "Date"):
            self.import_rows(client, "Jan 04\n5cm\n105cm\n80cm")
        self.assertEqual(client.added, [])
