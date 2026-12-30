# Roadmap

Phases in order. Build only what the current phase needs. Tick an item when it's merged, with a sub-bullet saying when and where (pull request, DECISIONS numbers).

## Before the template (done)
- [x] Lift elevations to Notion, and the first Notion functions (2025-12-08 to 2025-12-10)
- [x] Forecasts for three elevations and snowfall history (2025-12-16 to 2025-12-28)
- [x] A service that keeps running after a crash and picks its own waiting time (2025-12-31)
- [x] Moved to the shared `NotionClient` (2026-01-28, 2026-02-02)
- [x] `requirements.txt` tracked, with `internal_tools` pinned to a commit (2026-11-25)
- [x] No duplicate rows, one failing job no longer stops the others, first tests (2026-11-25)

## Phase 0 — Set up (2026-12-24)
- [x] `scripts/checks.sh` runs the project's checks
- [x] This branch (`adopt-template`) merged
- [x] The ruleset on GitHub (`scripts/setup-github.sh`, DECISIONS #2)
- [x] CI passes on a pull request (`docs/CI.md`)
  - 2026-12-27, pull request #3: GitHub's `checks` job and GitLab's pipeline both passed.

**Done when:** the branch is merged through a pull request with both reviews and CI, and the ruleset is active.

## Phase 1 — Tests for the page parsers
Only the date helpers and the duplicate check have tests. The parsers read pages that can change without notice.
- [x] Snowfall history: rows, days with no numbers yet, days already in Notion
- [ ] Lift list: rows, header, lifts already in Notion
- [ ] Forecasts: the snow-forecast.com table (1480m, 2248m) and the 1800m cards, including a page with no issue time

**Done when:** `scripts/checks.sh` tests each parser with a small made-up HTML page and a fake Notion client, without the network.
