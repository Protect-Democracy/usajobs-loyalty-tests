# Questionnaire re-checks

`../raw_questionnaires/` holds each questionnaire as it looked the **first** time the
pipeline scraped it. Those texts are never overwritten, so they're the record of what
a posting originally asked.

The texts, there and here, are rows of the Parquet files in each folder's `packed/`, under the
names used below. `../questionnaire_store.py` reads them (`python questionnaire_store.py cat
questionnaire_rechecks/2026-12-17/<name>.txt`).

Agencies do edit questionnaires after posting. In late September 2026 many replaced the
Merit Hiring Plan essay question

> How would you help advance the President's Executive Orders and policy priorities in
> this role? ...

with

> In this role, you will be expected to professionally and efficiently implement
> executive direction. Provide an example where you implemented leadership direction on
> a strategy or policy decision that differed from your own recommendation.

This directory records what questionnaires say now, without touching the originals.

## Daily refresh

`../refresh_open_questionnaires.py` runs daily in GitHub Actions
(`.github/workflows/daily-questionnaire-refresh.yml`) and re-fetches the questionnaire
of every currently-open posting:

- `current_status.csv`: one row per questionnaire of a currently-open posting, with its
  current flags: `has_loyalty_q` (the old wording), `has_new_wording`, and
  `has_question_5` (OPM's "This position supports [agency]'s mission and current
  priorities..." question, or the EEOC's "How would you help advance the Agency's policy
  priorities in this role?", counted since 2026-12-17). The file is rewritten each run, but a row only changes when
  that questionnaire's text or fetch result changes, so the git history shows real
  changes only.
  - `fetch_status` is `ok`, `failed` (flags carried over from the last known text),
    `skipped_blocked_domain`, or `posting_not_listed`. `skipped_blocked_domain` applies
    to portals such as `jobs.faa.gov` that block automated access; their flags come from
    the latest stored copy, which the re-check below keeps current.
    `posting_not_listed` is a questionnaire of a posting kept open although USAJobs
    didn't list it today (below); it isn't re-fetched.
  - `checked_date` is the day the flags were last confirmed against the questionnaire
    itself: today for a fetched one, the last re-check for a blocked portal.
  - `text_file` is where the current text lives: a dated folder here, or
    `raw_questionnaires/` if it hasn't changed since first scraped.
- `changes_log.csv`: append-only, one row per questionnaire per day it changed, with
  its flags before and after.
- `<YYYY-MM-DD>/`: the text of every questionnaire that changed that day, using the
  same file names as `raw_questionnaires/` so the two can be diffed.
- `open_postings.csv`: one row per currently-open posting (agency, title, open and close
  dates, USAJOBS link) with `questionnaire_found` and whether any of its questionnaires
  has the old question, the new wording, or Question 5. Built from `current_status.csv`.
  `listed_today` is `False` for a posting kept although USAJobs didn't list it today
  (`not_listed_since` says from when), and `checked_date` is the oldest `checked_date`
  of its questionnaires: its flags are only as fresh as that. `reopened_date` is set for a
  posting that closed and was reopened under the same control number: the open date its
  USAJobs page shows, at least two days after `original_close_date` (the close date it was
  first collected with). `position_open_date` stays the first open date. `page_open_date`
  is the open date read from the page, for postings past their first close date (blank if
  not read).
- `last_run.json`: date and counts for the latest run, and `warnings`: problems with
  today's data. The workflow opens an "Open postings data warnings" issue for them, and
  the daily email shows them at the top.

## New essay questions

The flags above only find wording already known. `../new_questions.py` runs at the end of
the daily refresh and looks for prompts that aren't in `../known_prompts.txt` (every prompt
stored up to the day it was built) and either are asked by at least 3 departments in at
least 10 open questionnaires, or use mostly the same words as a tracked question without
matching it. Each is reported once: a row in `new_questions.csv` (created with the first
one) and a line in that day's `last_run.json` warnings. It misses a new question asked by
only one or two departments that doesn't resemble a tracked one, and any prompt without
one of the script's cue phrases.

A reworded second sentence of OPM's Question 5 ("Describe how your skills and experience would help
the agency advance those priorities in this role", with the agency named or "these" for "those")
is not reported when the same questionnaire has the template's first sentence ("mission and current
priorities"): the tracker already counts that questionnaire as Question 5, so the rewording changes
no count. Four were reported 2026-12-18 to 2026-12-22 before this rule.

## Postings missing from the listing

USAJobs search sometimes leaves out open postings for a day. On 2026-10-23 it left out
124 postings that were listed the day before and the day after, 112 of them at the FAA,
and the daily email undercounted. So a posting that was open in the last run, isn't in
today's listing, and whose close date hasn't passed is looked up on its own USAJobs
page:

- the page says "This job announcement has closed": dropped (`closed_early` in
  `link_changes_log.csv`). Agencies close postings early, e.g. when a set number of
  applications has come in.
- the page shows the posting without saying that: kept as open, with its last
  re-checked flags (`kept_page_open`). Its questionnaires on blocked portals
  (jobs.faa.gov) stay `skipped_blocked_domain`, so that evening's local re-check still
  reads them. (On 2026-10-23 it didn't: the 22 FAA postings missing from the listing
  weren't on that evening's list, so 2026-10-24 reported their 2026-10-22 text even
  though the listing had them again.)
- the page can't be read: kept (`kept_page_unreadable`) for up to three days out of the
  listing, then dropped (`dropped_page_unreadable`).

Replaying 2026-10-23 this way: of the 204 postings missing from that day's listing
before their close date, 103 had closed early and 101 (all FAA) were open, 20 of them
with the Loyalty Q (page lookups on 2026-10-26).

A day with 25 or more kept postings gets a warning in `last_run.json`.

USAStaffing questionnaires are fetched from
`apply.usastaffing.gov/public/api/viewquestionnaire/<id>`. That's the JSON the public
ViewQuestionnaire page loads to draw itself, rendered to text. Monster questionnaires
come from the Monster preview page.

The site's tracker (`../generate_website_json.py`) reports each posting's latest
re-checked status, and the workflow rebuilds it after the refresh.
`../check_tracker_matches_email.py` then checks that every open posting's tracker status
agrees with `open_postings.csv`, and the workflow opens an "Email and tracker do not
match" issue if any don't.

## Blocked portals (jobs.faa.gov)

The daily refresh can't fetch some portals with plain requests (`skipped_blocked_domain`,
e.g. `jobs.faa.gov`). Its bot check turns away headless browsers, from a home IP or
GitHub's, but lets a real Chrome window in (tested 2026-10-27). So the daily workflow
runs the refresh with `--check-blocked-portals` on a virtual display (`xvfb-run`).
Before it decides each questionnaire's answers, it re-checks every one on today's list,
new and reopened postings included, through `../recheck_blocked_portals.py`. That
script saves any copy whose text changed to `<YYYY-MM-DD>/`, and the refresh uses it
right away. Before 2026-10-28 the only re-check was the same script run on a laptop in
the evening (the loyalty-q-reports FAA job). It was turned off on 2026-10-29: when both
ran, each saved copies the other then counted as failures, because jobs.faa.gov lists a
posting's locations in a different order on each load and the script won't overwrite a
copy saved the same day.

If the re-check fails, the refresh still runs: those questionnaires keep their last
flags, `last_run.json` records the failure (`blocked_portal_check`), and their
`checked_date` shows how old they are. When the newest check is older than yesterday,
`last_run.json` gets a warning (and so an issue and a line at the top of the email). On
2026-10-24 the email reported 22 FAA postings with the Loyalty Q from the 2026-10-22
check; that evening's check found all 22 had switched to the new wording.

Until 2026-10-27 most FAA questionnaires were never checked at all. The scraper can't get
past jobs.faa.gov's bot check, took that as a broken link, and added the link to
`../questionnaire_known_bad.txt` (4,900 FAA lines), and the refresh dropped blacklisted
links. That hid 136 of the 182 open FAA postings' questionnaires; one had the Loyalty Q.
The refresh now keeps blacklisted links on blocked portals and the Chrome re-check reads
them, and the scraper no longer blacklists them. A blocked-portal questionnaire that has
never been read (the re-check failed and there's no saved copy) gets its own warning, since
its posting counts as not having the question.

## Questionnaires not linked from the posting

Some USAStaffing postings don't link their questionnaire and don't show a "Preview job
questionnaire" button, and USAJobs marks some of them as not using USAStaffing. When a
posting still has no link, the refresh tries every 7-9 digit number in its announcement
number (e.g. `DE-13101174-27-ALK`) and keeps a guess only if the questionnaire's own control
number or announcement number is the posting's. It does this only for a posting whose
Apply button goes to USAStaffing: on 2026-10-27 the guess matched questionnaires for 476
open postings, but 394 of them had no Apply button, so their applicants may never see the
questionnaire. One was a Navy police officer "public notice flyer" (882412600) that takes
applications by email; its questionnaire has the Loyalty Q.
That leaves 82 postings, 1 with the Loyalty Q. Others (e.g. ICE Health Service Corps)
have no number to go on; a one-off scan of questionnaire IDs that day found 380 more, none
with the Loyalty Q (198 of them have no Apply button either).

USAStaffing numbers questionnaires in order, about 1,500-2,000 a day, and each one's
public JSON names its posting's control number. `../scan_usastaffing_ids.py` runs daily
at 06:30 UTC in its own workflow (`usastaffing-id-scan.yml`), before the refresh, and appends each new ID to `usastaffing_ids.csv` (`qid`,
`control_number`, `close_date`; rows closed more than 90 days are dropped): it re-tries
the last 2,000 IDs it doesn't have and goes on until 500 in a row don't exist, about
3,000 requests. That morning's refresh adds those questionnaires to the open postings
they belong to that apply through USAStaffing, and verifies each against its control
number like any other inferred link. The table was seeded from scans of IDs
12,370,000-13,104,000 on 2026-10-27/28.

USAStaffing refuses clients that ask too fast: a home IP was blocked (403) after about
300,000 requests at 28 a second, and on 2026-10-28 a GitHub runner after about 1,700 at 4
workers, when the scan ran before the refresh (the refresh and the jobs.faa.gov check
weren't affected). So it runs with 2 workers, on a runner of its own. Until 2026-11-10
it ran after the refresh, so the email always used the previous day's scan; on 2026-11-09
USAStaffing refused that runner after about 520 requests, and the next email went out
without that day's questionnaires (30 open postings it listed with none had one in the
next scan, none with the Loyalty Q). Blocks are per runner and short-lived, so a blocked
scan now waits 10 minutes and re-dispatches itself on a fresh runner, up to 3 attempts,
all before the 09:00 refresh. `usastaffing_ids_last_scan.json` records whether the last
attempt finished; if it didn't, or isn't from today, `last_run.json` warns (and so the email).

- `blocked_portal_checks.csv`: append-only, one row per questionnaire per re-check,
  with its flags, so each has a date it was last verified even when nothing changed.

## Struck-through questions

Some agencies strike the old question through instead of removing it. On 2026-11-02 GSA's
three open postings (Monster `jnum` 112834, 112847, 112848) showed it wrapped in `<s>`, after
"As of 9/18/2026, this question is no longer used by GSA. Do not respond to this optional
question." Until then the tracker read only the text, so it counted them.

Struck-through text (`<s>`, `<strike>`, `<del>`, or a `line-through` style) now doesn't count
as asked: `questionnaire_utils.remove_struck_through` replaces it with
`[struck-through text removed]` in USAStaffing and Monster text, and the jobs.faa.gov re-check
does the same in the page before reading it. The stored copy keeps the marker, so it shows
something was struck, and `last_run.json` counts the day's questionnaires that had any
(`questionnaires_with_struck_through_text`).

## Inferred links that name another posting

Before 2026-11-02 the scraper's guessed links (`inferred_from_announcement`,
`inferred_from_posting_html` in `questionnaire_links.csv`) weren't checked against the
questionnaire's own control number. A guess from a number in the announcement can land on an
earlier posting's questionnaire: 881742600 reused announcement MCFT-26-12891436-DHAS and was
credited with 12891436, which belongs to 858413000, so the site called it "EO question
removed after posting" though its own questionnaire (13045665) never asked it.

`../check_inferred_link_owners.py` runs daily after the ID scan. It records the owner of every
guessed USAStaffing link in `inferred_link_owners.csv` (from `usastaffing_ids.csv`, else the
questionnaire's JSON) and, for a link whose owner is another posting, adds a row to
`inferred_link_corrections.csv`, which `../generate_website_json.py` applies:

- `replaced`: USAStaffing's data names a questionnaire of the posting's own. The link is
  replaced by it; its text, fetched that day, is in `inferred_link_corrections/` and gives its
  flag. For a closed posting that's the questionnaire as of the check, not necessarily as
  applicants saw it.
- `kept_shared`: no questionnaire of its own is known and the owner has the same announcement
  number (one announcement split across postings sharing a questionnaire). Left alone.
- `dropped`: no questionnaire of its own is known and the owner's announcement number differs
  (often a re-announcement, `-019R` vs `-019`). The link is dropped.

The first run (2026-11-03, `--git-history`, which also searches old versions of
`usastaffing_ids.csv`) checked all 32,932 guessed USAStaffing links: 32,545 name their own
posting, 341 point to questionnaires that no longer exist (not checkable), and 46 name another
posting: 25 replaced, 12 kept_shared, 9 dropped. That changed 16 postings' site status (one open:
881742600) and 16 more postings' questionnaire link only. 4,691 guessed links on jobs.faa.gov and Monster can't be checked:
those questionnaires don't name a posting.

## One-off re-check, 2026-09-28

Before the daily refresh existed, the open postings first scraped with the old
question were re-checked by hand. `recheck_log.csv` records that run: one row per
posting, with `method` (`usastaffing_api`, `browser`, `browser_cdp`, or
`monster_requests`), `result`, and `recheck_file`. The texts are in `2026-09-28/`.
