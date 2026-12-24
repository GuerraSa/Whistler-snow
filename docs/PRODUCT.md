# Whistler Snow

## What it is

A Python service that reads public web pages about Whistler Blackcomb and adds what it finds to Notion: forecasts for three elevations, daily snowfall, webcam and temperature reports, and the list of lifts. It saves the owner from checking several sites, and it builds a history.

## Who uses it

- The owner, who reads the results in Notion. `service.py` runs in the background and repeats the jobs at least every hour.

## In scope

- Forecasts for 1480m, 1800m and 2248m (`jobs/weather.py`).
- Daily snowfall history (`jobs/history.py`).
- Temperature, webcam links and a one-word sky condition from Gemini (`jobs/conditions.py`).
- Lift names with bottom and top elevation (`jobs/lifts.py`).

## Out of scope (for now)

Things an agent must not build without asking, even if they seem useful.

- Whether a lift is open, and lift wait times. No job reads them, although the README mentions status and `config.py` has a wait times database.
- Changing or deleting rows that are already in Notion.
- Other resorts.
- A website or app of its own: Notion is the screen.
