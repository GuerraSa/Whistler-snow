# TODO

Small open items: bugs and requests that aren't in a phase of `docs/ROADMAP.md` yet, most important first. `aihub workflow --auto` does the first unchecked one, so each is a task an agent can finish alone: a short line, with where in the code and "Done when:" indented below it. What waits on the owner goes in `docs/chats/NEXT.md` instead.

- [ ] Report rows that Notion refused instead of saying they were added
  Where: jobs/history.py:87, jobs/lifts.py:81, jobs/weather.py:146 and 197, jobs/conditions.py:124. `add_row` returns None when a row isn't created, but every job ignores that and prints that the row was added. Reproduced for snowfall history: one refused row ended in "Added 1 new records".
  Done when: each job counts a row only when `add_row` returned one and prints how many failed, with a test for one job.
- [ ] Leave a missing temperature or freezing level empty instead of 0
  Where: core/utils.py:16, used at jobs/weather.py:140. `clean_notion_number("-")` returns 0, so a forecast cell with no value becomes 0 degrees or a freezing level of 0 m. For snow and rain, 0 is right.
  Done when: a missing high, low or freezing level is sent as an empty number, missing snow and rain stay 0, and a test covers both.
- [ ] Read decimals in forecast numbers
  Where: core/utils.py:21. The pattern matches whole numbers only, so "0.5" is read as 0 and 5 and becomes 2. Reproduced with the function; not checked whether the site prints decimals.
  Done when: tests show "0.5" is 0.5, "10-15" still gives the middle of the range, and "-3" stays -3.
