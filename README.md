# USAJobs Essay Site

Tracks the use of essay questions in federal job applications. Every day it collects
postings from USAJobs, downloads each posting's application questionnaire, and finds the
ones that ask *"How would you help advance the President's Executive Orders and policy
priorities in this role?"* (the "Loyalty Q"). The result is a static site, rebuilt daily.

**Dashboard (updated daily):** https://usajobsloyaltytests.netlify.app/

Counts are of postings: one USAJOBS announcement (control number) each, not positions.
Postings an agency later canceled are included.

This site uses data from the [USAJobs API](https://developer.usajobs.gov/) but **is not an
official USAJobs project**.

## Taking over, or something broke?

Read **[docs/HANDOFF.md](./docs/HANDOFF.md)**. It has the daily schedule, what each
workflow does, which secrets and accounts it depends on, and what each automated failure
issue means and how to fix it.

## How it runs

Everything runs in GitHub Actions, daily (times UTC):

```
06:30  usastaffing-id-scan         learn which posting each new questionnaire ID belongs to
07:00  daily-data-update           collect postings -> data/*.parquet   (tests, PR, auto-merge)
09:00  daily-questionnaire-analysis  re-fetch every open posting's questionnaire,
                                   rebuild the site JSON, run checks, merge, then:
       deploy-site                 publish src/public/ to Netlify
```

If a run fails, an issue labelled `automated` is opened. The daily email built on this data
lives in a separate private repo (see HANDOFF).

## Run it locally

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
playwright install chromium
git lfs install && git lfs pull          # data/*.parquet is in Git LFS (brew install git-lfs)
./run_tests.sh                           # all offline tests; leaves your working tree clean
```

`USAJOBS_API_TOKEN` in a `.env` file is needed only to collect current postings
(get one at https://developer.usajobs.gov/). Historical collection needs no token.

To run the pipelines by hand:

```bash
cd src/generate_data && python run_data_pipeline.py          # collect postings
cd src/generate_site && python run_questionnaire_pipeline.py # questionnaire analysis
```

**Careful with the second one.** Run locally (not in GitHub Actions), if its extraction
step dies partway after finding new links, it will `git commit` and `git push`
`questionnaire_links.csv` on whatever branch you have checked out. Run it from a scratch
branch, or expect a push. (It never does this in CI.)

Historical backfill, one year or several:

```bash
src/generate_data/run_single.sh range 2024-01-01 2024-12-31
src/generate_data/run_parallel.sh 2020 2021 2022
```

Logs go to `logs/` (not committed). Warning marker files written there are what turn into
GitHub issues.

## Data

| Path | Contents |
|---|---|
| `data/historical_jobs_YEAR.parquet` | Historical postings by year (Git LFS) |
| `data/current_jobs_YEAR.parquet` | Currently open postings by year (Git LFS) |
| `data/current_listing.csv` | Today's list of open postings and their questionnaire links |
| `src/generate_site/raw_questionnaires/` | Each questionnaire as first scraped; never overwritten |
| `src/generate_site/questionnaire_rechecks/` | The daily re-check of every open posting; its own `README.md` defines each file |
| `src/public/` | The published site |

## Known limitations

- **Some agency portals block scripted access.** The FAA hosts its questionnaires at
  `jobs.faa.gov`, which turns away headless browsers. The daily run fetches them through a
  real Chrome window on a virtual display, which works from a GitHub runner. If that ever
  stops working, the run keeps the last check and says so in `last_run.json` warnings. To
  backfill by hand, start Chrome with `--remote-debugging-port=9222`, load the portal once,
  then run `python3 src/generate_site/backfill_blocked_portal_questionnaires.py`.
  Details are in that script's docstring.
- **Agencies edit questionnaires after posting**, which is why the daily re-check exists.
  Closed postings keep the questionnaire as it was last checked.
- **The USAJobs search sometimes omits open postings for a day.** They stay counted as open
  if their own USAJobs page still says so.

## Contributing

See [docs/CONTRIBUTING.md](./docs/CONTRIBUTING.md).

## License

Licensed under the [LGPL 3.0](https://www.gnu.org/licenses/lgpl-3.0.en.html); see
[LICENSE.txt](./LICENSE.txt).
