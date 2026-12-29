# History

What was merged or built, one paragraph each, newest first: pull request, DECISIONS numbers, and how it was checked. `NEXT.md` stays short by moving its finished items here.

**A changed page prints a warning (2026-12-29):** pull request #6. The snowfall history, both forecast parsers and the webcam job now say which part of the page was missing, instead of adding nothing without a word; the lift job already did. New `tests/test_missing_content.py` fails on the old code for each of them.

**Rows Notion refused are reported (2026-12-29):** pull request #5. Each job counts a row only when `add_row` returned one, prints "Not added" for a refused one, and ends with how many were added and how many failed. Webcam stations that raised an error count as failed too. Checked with a test on a made-up forecast that fails on the old code. Not run against the live Notion.

**Phase 0's CI item settled (2026-12-29):** pull request #4. CI passed on pull request #3, on GitHub and on GitLab. `AGENTS.md` no longer says the checks run on the owner's machine, which a public repo never does here, and the template paragraph below names the GitLab file. Docs only.

**Missing temperatures stay empty (2026-12-27):** pull request #3. A snow forecast cell with no high, low or freezing level is now sent to Notion as an empty number instead of 0; missing snow and rain still count as 0. Rows already in Notion were not changed. Checked with a test on a made-up report that fails on the old code, and by reading the pinned `internal_tools`, which sends `None` as an empty number. Not run against the live Notion.

**Project template added (2026-12-24):** added to an existing project on branch `adopt-template`: AGENTS.md, the agents, the docs, `TODO.md`, `scripts/checks.sh`, GitHub Actions (`checks.yml`) and GitLab (`.gitlab-ci.yml`). No own-runner files. DECISIONS #1 to #9 come from the template, the later ones from this project. The app's code did not change.

**Before the template (2025-12-06 to 2026-11-28):** started on 2025-12-06, with lift elevations as the first data in Notion. Weather stations, forecasts and snowfall history followed in December 2025, and the service wrapper on 2025-12-31. In January and February 2026 it moved to the shared `NotionClient`. On 2026-11-25 duplicate rows were fixed, every job was made to run again, tests were added and `requirements.txt` was tracked. The season page was updated on 2026-11-28.
