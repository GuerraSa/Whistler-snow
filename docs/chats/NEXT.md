# Start here

Last updated: 2026-12-24. **Where we are:** the four jobs and the service work, and duplicate rows were fixed on 2026-11-25. The project template was added on branch `adopt-template`, not merged yet.

**Next:**

1. Review and merge the `adopt-template` branch.
2. The first item in `TODO.md`: jobs say a row was added when Notion refused it.
3. Phase 1 in `docs/ROADMAP.md`: tests for the page parsers.

How we got here, newest first: `docs/chats/history.md`, and each chat's report in `docs/chats/`.

## Waiting on the owner

- [ ] Decide about lift status and wait times: should a job read them, or should the README stop mentioning open/close status? Recommended: correct the README, and build it only if you want it.
- [ ] Run `scripts/setup-github.sh` after the merge.

## Due

Remind the owner of each one on or after its date, and tick it once done.

Nothing.

## Known problems

- `SEASON_PAGE_ID` in `config.py` must be changed by hand each season, or new snowfall rows are linked to the old one.
- The parsers depend on the layout of other people's websites. When a page changes, the job prints a message and adds nothing.
- The tests replace `internal_tools` with a stand-in, so they don't show whether a new version of it still fits.
