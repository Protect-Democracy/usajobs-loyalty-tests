# Handoff: how this system runs and what to do when it breaks

Read this first. The README says what the project is; this says how it runs day to day,
what it depends on, and what each failure looks like.

Written 2026-12-02, from the code, the workflows, and the run history of that day. Where
something below could not be checked, it says so. Re-checked 2026-12-23: the three daily
schedules and the last three runs of each (all succeeded), and that day's `last_run.json`
(dated that day, no warnings, no failures). Changed since: the failure-issue assignee, the
daily email's handover, and what the new-question warnings mean.

**Contents:** [What it does](#what-it-does) · [The daily run](#the-daily-run) ·
[How questionnaires that aren't linked get found](#how-questionnaires-that-arent-linked-get-found)
(the least obvious part) · [Holding a run for review](#holding-a-run-for-review) ·
[Where things live](#where-things-live) · [Every script, one line each](#every-script-one-line-each) ·
[The other repo: the daily email](#the-other-repo-the-daily-email) ·
[Running it yourself](#running-it-yourself) · [Secrets and accounts](#secrets-and-accounts) ·
[What each failure looks like](#what-each-failure-looks-like) · [Known quirks](#known-quirks)

## What it does

Every day it collects federal job postings from USAJobs, downloads each posting's
application questionnaire, and finds the postings that ask the "Loyalty Q" (*How would
you help advance the President's Executive Orders and policy priorities in this role?*).
It publishes the result as a static site and records every change to a questionnaire.

Counts are of postings (one USAJobs announcement / control number each), not positions.

## The daily run

All times UTC. Everything runs in GitHub Actions; nothing needs a laptop.

| When | Workflow | What it does |
|---|---|---|
| 06:30 | `usastaffing-id-scan.yml` | Walks new USAStaffing questionnaire IDs (about 3,000 requests) to learn which posting each belongs to. Commits `usastaffing_ids.csv` through a `usastaffing-ids` branch and PR that it merges itself. If USAStaffing refuses the runner (HTTP 403) it keeps what it found, waits 10 minutes, and re-runs itself on a fresh runner, up to 3 attempts, all before 09:00. |
| 07:00 | `daily-data-update.yml` | Collects current postings (Search API) and the last 7 days of historical postings. Runs `test_data_integrity.py`. Pushes branch `data-updates`, opens a PR, auto-merges it if tests pass. |
| 09:00 | `daily-questionnaire-analysis.yml` | Extracts questionnaires, re-fetches the questionnaire of **every open posting**, rebuilds the website JSON, runs the checks, pushes branch `questionnaire-updates`, merges its PR, then dispatches `deploy-site.yml`. If the repository variable `PUBLISH_MODE` is `hold`, it stops before the merge and leaves the PR open with a summary (see "Holding a run for review"). |
| after 09:00, and on **every push to `main`** | `deploy-site.yml` | Publishes `src/public/` to Netlify. It fires on any push to `main`, not only the 09:00 run (also by hand), so merging any pull request redeploys the site. That republishes whatever JSON is committed on `main`; only the 09:00 run changes it. |
| on pull requests into `main` that change more than the daily data files | `tests.yml` | Runs `./run_tests.sh`. The daily workflows' own pull requests are skipped (`paths-ignore`): each runs its data checks before merging. |
| after 07:00 and 09:00 runs | `notify-on-pipeline-failure.yml` | Safety net. If either daily workflow ends in failure, including a killed runner, it opens an issue. |
| from 06:00 ET | (private repo) | The emailed report, sent once the day's `last_run.json` is dated today. See "The other repo" below. |

Scheduled runs started 8 to 21 minutes late on 2026-12-02; that is normal for GitHub.

**Healthy-day check:** `src/generate_site/questionnaire_rechecks/last_run.json` has
today's `date`, `"warnings": []`, `failed` near 0, and `blocked_portal_check.failed` 0.

## How questionnaires that aren't linked get found

This is the least obvious part of the system. Most postings link their questionnaire
directly, and the pipeline just fetches it. Some don't: they have no "Preview job
questionnaire" button, or USAJobs wrongly marks them as not using USAStaffing. If nothing
were done, those postings would silently count as "has no questionnaire", and could hide
a posting that asks the Loyalty Q. So when a posting has no link, the code goes looking.
The daily refresh does this from scratch for every open posting every day, so a link an
agency adds, removes or swaps shows up as a change. In order
(`questionnaire_links_for_posting` in `questionnaire_utils.py`), stopping at the first that
finds a link:

1. **Links in the posting's text.** The normal case; nothing is guessed.
2. **Guess from the announcement number.** About 89% of USAStaffing announcement numbers
   contain the questionnaire ID as a 7 to 9 digit token (`26-DC-12855055-AUSA` becomes
   questionnaire `12855055`).
3. **Read the posting's own USAJobs page** for a questionnaire link or an agency portal
   link (`discover_questionnaire_url_from_usajobs_posting`).
4. **Try every 7 to 9 digit number in the announcement number** (`guess_any`). Daily
   refresh only, and only for a posting whose Apply button goes to USAStaffing. It exists
   because USAJobs mislabels some USAStaffing postings as not using it.

Separately, for postings whose Apply button goes to USAStaffing, the refresh also adds:

5. **Questionnaires from the ID table.** USAStaffing numbers questionnaires in order, and
   each one's public JSON names the posting it belongs to. `scan_usastaffing_ids.py` walks
   the new IDs every day and records `qid -> control number` in
   `questionnaire_rechecks/usastaffing_ids.csv`. This is the only way to find questionnaires
   for postings whose announcement number has nothing to guess from (for example ICE Health
   Service Corps). It is why the 06:30 scan exists and why it must finish before 09:00.

Methods 4 and 5 are limited to Apply-to-USAStaffing postings on purpose. On 2026-10-27 the
guess matched 476 open postings, but 394 had no Apply button, so their applicants may never
see that questionnaire. One was a Navy police officer notice that takes applications by
email, and its questionnaire has the Loyalty Q.

**A guess is never trusted on its own.** Reused announcement numbers make guesses land on
someone else's questionnaire (881742600 was credited with a questionnaire that belonged
to 858413000, and the site wrongly reported its question as removed). Two checks:

- The scraped text must contain the posting's announcement number, or the guess is
  discarded (`questionnaire_text_matches_announcement`).
- Every guessed USAStaffing link is checked against the questionnaire's own control number
  by `check_inferred_link_owners.py`, which writes `inferred_link_owners.csv` and
  `inferred_link_corrections.csv`. A link naming another posting is `replaced` by that
  posting's own questionnaire if one is known, `kept_shared` if the owner has the same
  announcement number (one announcement split across postings sharing a questionnaire),
  or `dropped`. `generate_website_json.py` applies the corrections.

**Guesses are marked** in `questionnaire_links.csv` (`inferred_from_announcement`,
`inferred_from_posting_html`), so you can always tell a found link from a guessed one.

**What it can't do:** questionnaires on other portals (jobs.faa.gov, Monster) don't name a
posting, so guesses there can't be verified against a control number (4,691 as of
2026-11-03).

**A related trap:** `questionnaire_known_bad.txt` can hide a live questionnaire. The scraper
once added links to it just for failing to load, including 4,900 FAA lines it couldn't read
past a bot check, which hid 136 of 182 open FAA postings' questionnaires until 2026-10-27.
The refresh now keeps blacklisted USAStaffing links (verified against the control number)
and blocked-portal links, and drops only blacklisted Monster links.

**If it breaks:** USAStaffing refuses fast clients (HTTP 403), which is why the scan uses 2
workers and retries on a fresh runner. If today's scan didn't finish, `last_run.json` warns
and the email says so; postings without a link may be missing a questionnaire until the
next scan. Don't speed the scan up.

The numbers behind each method, with dates, are in
`src/generate_site/questionnaire_rechecks/README.md`, sections "Questionnaires not linked
from the posting" and "Inferred links that name another posting". Update those when the
numbers change; this section describes how it works, not how many.

## Where things live

| Path | What it is |
|---|---|
| `src/generate_data/` | Collects job postings from the USAJobs APIs into `data/*.parquet`. |
| `src/generate_site/` | Everything about questionnaires: scraping, the daily re-check, the website JSON, tests. |
| `src/generate_site/questionnaire_rechecks/` | The daily re-check's output. Its own `README.md` defines every file and column. |
| `src/generate_site/raw_questionnaires/` | Each questionnaire as first scraped. Never overwritten. The texts are rows in `packed/*.parquet` (290,731 on 2026-12-17). |
| `src/generate_site/questionnaire_store.py` | The only code that reads or writes questionnaire texts. See "How questionnaire texts are stored" below. |
| `src/public/` | The site Netlify serves (`index.html` plus generated JSON). |
| `src/job_fields.py` | Flattens a raw posting into the columns the pipeline uses. Stdlib only, on purpose. |
| `data/` | Parquet files, stored in Git LFS (`git lfs pull` after cloning). |
| `*_baseline.json` | The previous run's counts. The tests compare today against them and then overwrite them. |

`questionnaire_known_bad.txt` lists questionnaire URLs the scraper judged broken; the
extractor appends to it automatically and skips them. It is a silent exclusion that has
hidden live questionnaires before (see below), so if a posting has no questionnaire and
you expected one, look there.

## How questionnaire texts are stored

Until 2026-12-17 every questionnaire was its own `.txt`: 304,877 files, 5 GB, about 1,200 more
a day. They are now rows (`name`, `text`) in Parquet files under
`raw_questionnaires/packed/` and `questionnaire_rechecks/packed/`, about 30 times smaller.

- **Names didn't change.** `questionnaire_rechecks/2026-12-17/usastaffing_123.txt` in a `text_file`
  column is still that text's name; `python questionnaire_store.py cat <path>` prints it.
- **New texts are still written as `.txt` first**, so a run that dies keeps its work. The daily
  workflow's "Pack today's questionnaire texts" step moves them into one new Parquet file per folder
  before committing. A `.txt` you see on `main` just hasn't been packed yet. It reads normally, and
  the next run packs it.
- **Parquet files already there are never changed**, only added to. They are in plain git, not
  Git LFS (`.gitattributes` says why).
- **Don't glob for `*.txt`.** You would see only what isn't packed yet. Use `questionnaire_store`
  in Python, or DuckDB: `select name from 'raw_questionnaires/packed/*.parquet' where text ilike '%...%'`.
- **The old `.txt` files are in git history.** `python questionnaire_store.py verify <commit>`
  checks every `.txt` a commit had against the store, using git's own hashes.

## Every script, one line each

`daily` = runs in the scheduled workflows. `manual` = you run it by hand. `test` = part of
`run_tests.sh` (offline, also run on pull requests that change code or docs).

**`src/generate_data/`: collecting postings**

| File | Status | What it does |
|---|---|---|
| `run_data_pipeline.py` | daily (07:00) | Entry point: current postings plus the last 7 days of historical ones. |
| `collect_current_data.py` | daily | USAJobs Search API, one occupational series at a time (the API caps a query at 10,000 results). |
| `collect_data.py` | daily | USAJobs Historical API into the yearly parquet files. |
| `cap_alert.py` | daily | Tripwire: an exact count of 500 or 10,000 looks like silent pagination truncation and opens an issue. |
| `test_collect_data_units.py`, `test_data_integrity.py` | test | Collector unit tests (API mocked); today's data vs `data_baseline.json`. |
| `run_single.sh`, `run_parallel.sh`, `monitor_parallel.sh` | manual | Historical backfill for a date range or several years in tmux, and a progress display. |

**`src/generate_site/`: questionnaires and the site**

| File | Status | What it does |
|---|---|---|
| `run_questionnaire_pipeline.py` | daily (09:00) | Entry point: runs `extract_questionnaires.py`, then `generate_website_json.py`. (The workflow then runs the refresh and rebuilds the JSON once more with today's re-check.) |
| `extract_questionnaires.py` | daily | Finds questionnaire links in the new postings (`questionnaire_links.csv`) and scrapes each questionnaire once into `raw_questionnaires/`. |
| `questionnaire_store.py` | daily | Reads and writes questionnaire texts; `pack` moves the day's `.txt` files into Parquet. |
| `new_questions.py` | daily, inside the refresh | Reports essay questions not seen before (`questionnaire_rechecks/README.md`, "New essay questions"). |
| `questionnaire_utils.py` | daily | Shared fetching, text cleanup, and `questionnaire_links_for_posting`, the "how unlinked questionnaires get found" logic. |
| `refresh_open_questionnaires.py` | daily | Re-fetches every open posting's questionnaire and finds its links from scratch; writes `questionnaire_rechecks/`. |
| `recheck_blocked_portals.py` | daily | Reads portals that block scripts (jobs.faa.gov) through a real Chrome on a virtual display; called by the refresh with `--check-blocked-portals`. |
| `scan_usastaffing_ids.py` | daily (06:30) | Walks new USAStaffing questionnaire IDs to learn which posting owns each. |
| `check_inferred_link_owners.py` | daily, test | Checks every guessed link against the questionnaire's own control number and writes corrections. |
| `generate_website_json.py`, `generate_all_jobs_data.py` | daily | Build `src/public/*.json` and `all_jobs_clean.csv` (the first runs the second as a subprocess). |
| `mirror_listings.py` | daily | Fetches close dates from the `usajobs_historical` mirror; the build fails if the mirror is more than 7 days stale. |
| `check_tracker_matches_email.py` | daily, test | Checks the site's counts agree with the data the email reads. |
| `test_*.py` | test | Unit tests and the artifact/baseline checks. `test_inference_fallback.py` is the exception: it scrapes live pages with Chromium and runs only by hand or on manual dispatch. |
| `backfill_blocked_portal_questionnaires.py` | manual | Backfills blocked-portal questionnaires from a Chrome you started yourself (the README's "Known limitations" has the steps). |
| `build_snapshot.py`, `refresh_snapshot.py`, `extract_snapshot.py` | manual | Before/after checks for refactoring the site build, the daily re-check, and the extraction. See "Running it yourself". |

`src/job_fields.py` flattens a raw posting into the pipeline's columns. `.github/scripts/` holds
the workflows' helpers (`gh_api_retry.sh`, `review_summary.py`).

## The other repo: the daily email

`Protect-Democracy/loyalty-q-reports` (private) holds a Google Apps Script that emails a
report each morning, plus two ad-hoc Python reports. It reads two files from this repo's
`main` branch over raw.githubusercontent.com: `questionnaire_rechecks/open_postings.csv`
and `questionnaire_rechecks/last_run.json`. **So renaming or moving either file, or
changing their columns, breaks the email without breaking anything here.** The
`check_tracker_matches_email.py` step in the 09:00 workflow guards the counts, not the
file names.

The email holds itself back, rather than sending stale numbers, if `last_run.json` isn't
dated today or more than 5% of fetches failed; if that persists to noon ET the owner gets
a "report held" message. That repo's README covers deploying and changing recipients.

## Running it yourself

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
playwright install chromium
git lfs install && git lfs pull
./run_tests.sh          # all offline tests; leaves the tree clean
```

`USAJOBS_API_TOKEN` (in `.env`) is only needed to collect current postings.

Before refactoring the big files, run `python build_snapshot.py save before` in
`src/generate_site`, and `compare before` afterwards. It rebuilds the site from the same
inputs and shows every row or number that changed. `save` needs the mirror bucket
reachable (see "Secrets and accounts"). Details are in `docs/CONTRIBUTING.md`.

Before changing `refresh_open_questionnaires.py` (the daily re-check of every open posting),
run `python refresh_snapshot.py save before` in `src/generate_site`, and `compare before`
afterwards. `save` records real HTTP responses for a sample of 200 postings (about 30 seconds,
needs the network) and keeps the output; `compare` replays them offline with the date frozen and
shows every output file that changed. It writes nothing in the repo. It does not cover the
Chrome check of blocked portals, and the sample includes a few made-up failures so the failure
paths run (the top of `refresh_snapshot.py` lists exactly what and what is not covered).
`save --sample-size 1500` makes a wider check (about 2 minutes); `extract_snapshot.py save --scale 4` likewise.

`python extract_snapshot.py save before` / `compare before` does the same for
`extract_questionnaires.py` (finding questionnaire links in the job data, scraping the
questionnaires): it keeps a sample of job rows and a sample of recorded responses, runs the real
code in a temporary folder, and diffs `questionnaire_links.csv`, the scraped texts and
`questionnaire_known_bad.txt`. It does not cover `main()`'s choice of what to scrape, the browser
fallback, or anything the sample doesn't reach (see the top of the file).

`src/generate_site/test_inference_fallback.py` is a live test (it scrapes real USAStaffing
pages with Chromium) and is not in `run_tests.sh`. It scrapes into a temporary folder, so it
leaves nothing in the repo. Run it with `MAX_INFERRED_SCRAPES=3` for a quick check.

## Holding a run for review

For the first few daily runs after a refactor (or any time you want to look before it goes live),
set the repository variable `PUBLISH_MODE` to `hold`:

    gh variable set PUBLISH_MODE --body hold -R Protect-Democracy/usajobs-loyalty-tests

The daily run then does everything except publish. Its pull request ("Questionnaire analysis
update") stays open, with a comment listing what it would change against what is live now: counts,
postings that gained or lost the Loyalty Q or Question 5, postings that appeared or dropped out,
which recorded fields changed and how many, and the run's warnings
(`.github/scripts/review_summary.py`).

Nothing is published while it is held: the site deploys on a push to `main`, and the email
(which reads `main`) waits for today's data to be there, then sends a "held" alert to the alert
address. To publish, read the comment, and merge the pull request. The site deploys, and the email
sends within the hour. To see the email first, download the pull request's `open_postings.csv` and
run `node apps_script/test/report.test.js path/to/open_postings.csv` in the private reports repo; it
writes `sample_email.html`.

**Do not forget to turn it off.** While `PUBLISH_MODE` is `hold`, nobody publishes unless a person
merges the pull request: the site and the email stop updating. Check with
`gh variable list -R Protect-Democracy/usajobs-loyalty-tests`; if `PUBLISH_MODE` is listed and you are
not deliberately holding, run `gh variable delete PUBLISH_MODE -R Protect-Democracy/usajobs-loyalty-tests`.
(If the email says "report held" every day, this is the first thing to check.)

Things to know: the next day's run starts again from `main`, so a held run that is never merged is
replaced by the next one, and the "changed today" counts compare with the last *published* state, not
yesterday's held one. To go back to publishing automatically: `gh variable delete PUBLISH_MODE`.
The data-update workflow (`daily-data-update.yml`) also merges to `main` on its own; it does not
produce the site JSON or the email data, so it is not held.

## Secrets and accounts

| What | Where | Used for |
|---|---|---|
| `USAJOBS_API_TOKEN` | repo secret | Search API (current postings) |
| `NETLIFY_AUTH_TOKEN`, `NETLIFY_SITE_ID` | repo secrets | Deploying the site |
| `GITHUB_TOKEN` | automatic | PRs, merges, issues |
| `ISSUE_ASSIGNEE` | repo variable (set 2026-12-23) | Who failure issues are assigned to |

**Tied to one person: change these when ownership changes.**

- Failure issues are assigned to `abigailhaddad-2` unless the repository variable
  `ISSUE_ASSIGNEE` is set (Settings, Secrets and variables, Actions, Variables). It was set
  to the new owner's GitHub login on 2026-12-23; before that every failure went to
  `abigailhaddad-2`. To change it, edit the variable; the seven workflow spots read it. An
  invalid login makes issue creation fail. Deleting it sends them back to `abigailhaddad-2`.
- `mirror_listings.py` downloads parquet files from a public Cloudflare R2 bucket
  (default URL in `mirror_listings.py`; override with the `USAJOBS_MIRROR_URL` environment variable) filled nightly by the personal project
  `github.com/abigailhaddad/usajobs_historical`. It supplies each posting's latest close
  date. **If the bucket is unreachable, the site build fails by design** (the local dates
  are known to be stale). It also fails if the bucket is readable but its newest listing is
  more than 7 days old (`check_mirror_is_current`), which means that project's nightly job has
  stopped; the project's own workflows were succeeding on 2026-12-02. That project and bucket need an owner, or the URL needs
  pointing at one the new owner controls (set `USAJOBS_MIRROR_URL` in the workflows). If `generate_website_json.py` fails locally with
  "Connection refused" on `r2.dev`, your DNS is probably blocking it. On 2026-12-02 NextDNS
  on the maintainer's Mac answered `0.0.0.0` for every `*.r2.dev` name (check with
  `dscacheutil -q host -a name pub-317c58882ec04f329b63842c1eb65b0c.r2.dev`; `dig @1.1.1.1`
  returned real addresses). Allow `r2.dev` in the filter. The bucket itself was fine and CI
  built the site that day.
- The Netlify site is `usajobsloyaltytests.netlify.app`. `deploy-site.yml` deploys it on every
  push to `main` and after the 09:00 run, using `NETLIFY_AUTH_TOKEN`, a personal access token
  of whoever made it. When that person's Netlify account is removed, the deploy step fails
  and the site stops updating (the data keeps refreshing). To fix: make a token under a
  Netlify user who belongs to the team that owns the site (User settings, Applications,
  Personal access tokens) and replace the secret; `NETLIFY_SITE_ID` stays. Which team
  owns the site, and whose token is in the secret, is not recorded anywhere in the repo.
- The daily email is a Google Apps Script in a personal Protect Democracy account. If that
  account is switched off, the email stops with no error. The new owner copies the script into
  their own account: step by step in `HANDOVER.md` in `Protect-Democracy/loyalty-q-reports`
  (private), which also covers the recipient list and the one saved date to set.
- Check whose email `USAJOBS_API_TOKEN` was requested under (USAJOBS issues API keys to an
  email address: confirm at developer.usajobs.gov), and request a new one if that person is leaving.

## What each failure looks like

Failures open a GitHub issue labelled `automated`. Close it when fixed.

| Issue title | Meaning | What to do |
|---|---|---|
| Daily Data Update Failed | Collection or `test_data_integrity.py` failed. The PR is not merged. | Read the run log. Tests failing means the data changed shape; do not merge the PR until you know why. |
| Historical collection incomplete | The USAJobs historical API returned an error (usually 503) mid-pull. | Usually nothing: the next run re-pulls the last 7 days. Check that the dates named in the issue now have normal row counts. |
| Current collection incomplete | Some occupational series weren't fetched in full, so `data/current_listing.csv` wasn't written. **The 09:00 refresh fails and the email is held** until a complete collection succeeds. | Re-run Daily Data Update (Actions, "Run workflow"). Persisting: the Search API is down or the token expired. |
| Current API Empty | The Search API returned 0 jobs. | Check the `USAJOBS_API_TOKEN` secret and the API status. |
| Open Questionnaire Refresh Failed | The 09:00 re-check step failed; `questionnaire_rechecks/` was not updated. | Look for USAStaffing blocking the runner. The re-check re-fetches every open posting daily, so one missed day heals itself. Two in a row: investigate. |
| Open postings data warnings | Re-check finished, but something is degraded: many fetch failures, FAA questionnaires not re-checked, postings missing from the USAJobs listing, or the ID scan didn't finish. The text of the issue says which. | The same warnings are at the top of that day's email. Usually clears next day. |
| A question not seen before is spreading / Possible new rewording | `new_questions.py` found an essay prompt not in `known_prompts.txt` that is asked in 3+ departments and 10+ questionnaires, or that uses mostly the same words as a tracked question. It appears once, at the top of that day's email and in `last_run.json`, and is recorded in `new_questions.csv`. Since 2026-12-23 a reworded *second sentence* of OPM's Question 5 is not reported when the same questionnaire has the first sentence (it is already counted). | Open the example link. If it is a real new version of a tracked question, extend the matching pattern in `refresh_open_questionnaires.py` (`LOYALTY_Q`, `NEW_WORDING` or `QUESTION_5`) so it is counted, with a test; if it is something else, nothing to do (it will not repeat). Only a new wording of the Loyalty Q or Question 5 changes counts. |
| Pagination Cap Hit | A collection returned exactly 500 or 10,000 rows, the signature of silent truncation. | Investigate before trusting the day's counts. A real coincidence is possible. |
| Daily Questionnaire Analysis Failed | A step of the 09:00 workflow failed. | Read the run log. |
| Email and tracker do not match | `check_tracker_matches_email.py` found different open-posting counts between the site and the email's data. | Do not publish numbers until explained. |

## Known quirks

- **jobs.faa.gov** turns away headless browsers. The 09:00 run fetches it through a real
  Chrome on a virtual display (`xvfb-run`), and that works from a GitHub runner. If
  `xvfb-run` or Chrome were missing from the runner image, the refresh would continue but
  FAA questionnaires would keep their last check and the run would warn. The old
  laptop-based FAA job was retired on 2026-10-29 and is not needed.
- **Agencies edit questionnaires after posting** and re-open postings under the same
  control number. That's why the daily re-check exists and why `raw_questionnaires/` is
  never overwritten.
- **The USAJobs search sometimes omits open postings for a day** (124 of them on
  2026-10-23). The pipeline keeps them open if their own page still says so.
- **`main`'s commit IDs don't match GitHub's pull-request records for older PRs.** For
  PRs from before about November 2025 through at least September 2026, GitHub lists a
  merge commit that is not in `main`'s history, while `main` has a commit with the same
  "Merge pull request #N" message under a different ID. The work is on `main`; the history
  was rewritten at some point (the two share a common ancestor from 2025-11-06). Don't
  look for old PRs' commit IDs in `git log`; search by PR number instead. Found while
  cleaning up branches on 2026-12-02. Branches whose PR head GitHub still holds
  (`refs/pull/N/head`) were deleted that day; names and IDs are not otherwise recorded
  in the repo.
- **Inferred-link corrections are applied the same day** (since 2026-12-02). Before that,
  `check_inferred_link_owners.py` ran after the final site rebuild, so a link found to
  belong to another posting stayed published a day longer (posting 894199000 was published
  on 2026-12-02 with another posting's questionnaire link). The check now runs before the
  rebuild in `daily-questionnaire-analysis.yml`. Keep it there.
- **Tests that rewrite files:** `test_questionnaire_artifacts.py` and
  `test_data_integrity.py` overwrite their baseline JSON at the end of a run. In CI that
  is intended. Locally, use `./run_tests.sh`, which restores them.

## Things nobody has verified

- Whether the branch protection on `main` still lets `--admin` merges through, if
  settings are changed. The 09:00 run depends on it.
- Whether Git LFS storage or bandwidth quota is close to a limit.
- Who owns the personal project `usajobs_historical`, which fills the bucket the site build
  reads (see "Tied to one person"), and whose email the USAJOBS key was requested under.
