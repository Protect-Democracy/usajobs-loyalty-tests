#!/usr/bin/env python3
"""Before/after check for extract_questionnaires.py (finding questionnaire links, scraping questionnaires).

Run this before you change extract_questionnaires.py, the link-finding in job_fields.py or
questionnaire_utils.py, or anything else the extraction uses, and again after:

    cd src/generate_site
    python extract_snapshot.py save before        # needs the network, a few minutes
    ...edit code...
    python extract_snapshot.py compare before     # offline, about a minute

Exit status 0 means the extraction produced identical output; 1 means something changed, and
the differences are printed. An intended change shows up as a difference; read it and decide.
(refresh_snapshot.py does the same for refresh_open_questionnaires.py, build_snapshot.py for
the site build.)

How it works. `save` takes a sample of job rows from the parquet files in data/ (chosen by a
fixed hash), keeps it, and runs the real extraction in a throwaway folder: first
extract_all_links_to_csv() over the sample, then scrape_questionnaire_worker() on a sample of the
links it found, while recording every HTTP response. `compare` runs the same steps against the
kept sample with the recorded responses served instead of the network, the clock frozen and
sleeps removed, and diffs every output file: questionnaire_links.csv, the scraped text files
(raw_questionnaires/) and questionnaire_known_bad.txt. It writes nothing in the repo: the run
happens in a temporary folder, and everything (the sample, the starting files) is pinned in the
snapshot, so `compare` doesn't depend on what changed in the checkout since `save`.

The starting folder holds 30 of the real questionnaire_links.csv rows for sampled postings and
10 of their real scraped texts, so "already known" and "already scraped" are exercised; and the
real questionnaire_known_bad.txt.

The sample includes current-jobs rows with a questionnaire link in their text, rows that mention
a questionnaire but have no link (the USAJobs-page fallback and the announcement-number guess),
rows with a Monster link, and historical-jobs rows (which are searched row by row).

Made-up responses. The live sites rarely fail, and a normal day never returns another
posting's questionnaire, so after recording, `save` edits the recording: 3 USAStaffing questionnaire
fetches become HTTP 500 (-> failed), 2 more on guessed links (-> failed and blacklisted), 2 become 400 (-> "doesn't exist", blacklisted), and for 4
guessed links the posting's announcement number is replaced inside the response (-> announcement
mismatch, discarded), and three Monster pages are replaced by pages of 454, 499 and 504 characters
(the code rejects under 500; a rejected page is also served on the new host, which the code tries next). Copies of some sampled postings under new control numbers are added so the
"second posting for the same questionnaire" rule runs. The counts are in meta.json. `save --scale N`
multiplies every sample size by N (a wider check, slower). They test what the code does with a failure,
not what the live sites do.

What is NOT covered:
- main(): its choice of which links to scrape (newest first, skipping known-bad and already-scraped),
  the time limit, the thread pool, and Ctrl+C handling. The scraping call here is one link at a time.
- The Playwright (browser) fallback. It is replaced by one that always fails, in the recording
  and in the replay, so a questionnaire whose API fetch fails comes out as failed.
- Anything the sample doesn't reach, and live-site behaviour.

If a replayed run asks for a URL that wasn't recorded, that request counts as a connection failure
and is listed at the end: a changed set of requests is itself a change in behaviour.

Snapshots live outside the repo, in ~/.cache/loyalty-extract-snapshots/<name> (override with --dir).
"""
import argparse
import base64
import contextlib
import gzip
import hashlib
import io
import json
import os
import shutil
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import questionnaire_store  # noqa: E402
from refresh_snapshot import API_PREFIX, Http, _order, describe_diff, normalized  # noqa: E402

DEFAULT_ROOT = Path.home() / '.cache' / 'loyalty-extract-snapshots'
DATA = HERE / '../../data'
FROZEN = datetime(2026, 12, 2, 12, 0, 0)
SCRAPE_SAMPLE = 80
SCALE = 1   # set from --scale: multiplies every sample size below
CURRENT_PARQUET, HISTORICAL_PARQUET = 'current_jobs_2026.parquet', 'historical_jobs_2026.parquet'


def by_hash(df, key, n):
    return df.loc[sorted(df.index, key=lambda i: _order(df.at[i, key]))[:n]]


def build_inputs(snap):
    """Sample parquet files, plus the starting links csv, scraped texts and known-bad list."""
    data = snap / 'data'
    data.mkdir()
    cur = pd.read_parquet(DATA / CURRENT_PARQUET)
    cur = cur[pd.to_datetime(cur['positionOpenDate']) >= '2025-06-01']
    has_links = cur['questionnaireLinks'].fillna('').map(lambda s: s not in ('', '[]'))
    key = 'usajobsControlNumber'
    parts = [
        by_hash(cur[has_links & ~cur['hasMonsterLink'].fillna(False).astype(bool)], key, 120 * SCALE),
        by_hash(cur[has_links & cur['hasMonsterLink'].fillna(False).astype(bool)], key, 30 * SCALE),
        by_hash(cur[~has_links & cur['mentionsQuestionnaire'].fillna(False).astype(bool)], key, 80 * SCALE),
        by_hash(cur[~has_links & ~cur['mentionsQuestionnaire'].fillna(False).astype(bool)], key, 40 * SCALE),
    ]
    # A second posting for the same questionnaire: copies of some sampled postings under a new control
    # number (same announcement and page, so they find the same link). A copy of a posting with a link
    # in its text is credited that link from its own text; a copy of a guessed one is not credited again.
    copies = pd.concat([parts[0].head(5 * SCALE), parts[2].head(15 * SCALE)]).copy()
    for col in (key, 'usajobs_control_number'):
        if col in copies:
            was_text = not pd.api.types.is_numeric_dtype(copies[col])
            copies[col] = pd.to_numeric(copies[col]).astype('int64') + 1_000_000_000
            if was_text:
                copies[col] = copies[col].astype(str)
    sample = pd.concat(parts + [copies])
    sample.to_parquet(data / CURRENT_PARQUET)
    hist = pd.read_parquet(DATA / HISTORICAL_PARQUET)
    hist = hist[pd.to_datetime(hist['positionOpenDate']) >= '2025-06-01']
    by_hash(hist, 'usajobsControlNumber', 60).to_parquet(data / HISTORICAL_PARQUET)

    start = snap / 'start'
    (start / 'raw_questionnaires').mkdir(parents=True)
    shutil.copy2(HERE / 'questionnaire_known_bad.txt', start / 'questionnaire_known_bad.txt')
    cns = set(sample[key].astype(str))
    links = pd.read_csv(HERE / 'questionnaire_links.csv', dtype=str, keep_default_na=False)
    mine = links[links['usajobs_control_number'].isin(cns)]
    seed_rows = by_hash(mine.reset_index(drop=True), 'usajobs_control_number', 30 * SCALE)
    seed_rows.to_csv(start / 'questionnaire_links.csv', index=False)
    n_texts = 0
    for url in seed_rows['questionnaire_url']:
        src = HERE / 'raw_questionnaires' / _filename(url)
        if n_texts < 10 * SCALE and questionnaire_store.exists(src):
            (start / 'raw_questionnaires' / src.name).write_bytes(questionnaire_store.read_bytes(src))
            n_texts += 1
    return len(sample), len(seed_rows), n_texts


def _filename(url):
    from questionnaire_utils import get_questionnaire_filename
    return get_questionnaire_filename(url)


def run_extraction(snap, work, mode):
    """Run the extraction steps in `work` (a copy of start/ plus data/). Returns (results, missing)."""
    shutil.copytree(snap / 'start', work, dirs_exist_ok=True)
    shutil.copytree(snap / 'data', work / 'data')
    os.chdir(work)
    import extract_questionnaires as e
    import questionnaire_utils

    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return FROZEN

    e.datetime = Frozen
    time.sleep = lambda s: None

    def no_browser():
        raise RuntimeError('browser disabled in the snapshot check')
    e.sync_playwright = no_browser
    e.scraped_count = e.failed_count = 0

    results = []
    http = Http(mode, snap / 'http.json.gz')
    with http, contextlib.redirect_stdout(io.StringIO()):   # the extraction prints a line per posting
        csv_file = e.extract_all_links_to_csv(str(work / 'data'))
        links = pd.read_csv(csv_file)
        if mode == 'record':
            (snap / 'links_found.csv').write_text(links.to_csv(index=False))
        else:
            links = pd.read_csv(snap / 'links_found.csv')
        rows = pick_scrape_sample(links)
        for i, row in enumerate(rows, 1):
            q, ok = e.scrape_questionnaire_worker((row, str(work / 'raw_questionnaires'), i, len(rows), True, None))
            results.append({'url': q['questionnaire_url'], 'ok': ok, 'status': q.get('scrape_status'),
                            'text_sha1': hashlib.sha1((q.get('questionnaire_text') or '').encode()).hexdigest()})
    results.append({'counters': [e.scraped_count, e.failed_count]})
    (work / 'results.json').write_text(json.dumps(results, indent=1))
    return http.missing


def pick_scrape_sample(links):
    """Links to scrape: Monster, inferred, and directly linked, chosen by hash, one row per URL."""
    links = links.drop_duplicates('questionnaire_url').reset_index(drop=True)
    inferred = links['inferred_from_announcement'].fillna(False).astype(bool) | \
        links['inferred_from_posting_html'].fillna(False).astype(bool)
    monster = links['questionnaire_url'].str.contains('applygovt|monster|previewVacancy', regex=True, case=False)
    picks = [by_hash(links[monster], 'questionnaire_url', 20 * SCALE),
             by_hash(links[inferred & ~monster], 'questionnaire_url', 30 * SCALE),
             by_hash(links[~inferred & ~monster], 'questionnaire_url', SCRAPE_SAMPLE * SCALE)]
    out = pd.concat(picks).drop_duplicates('questionnaire_url').head(SCRAPE_SAMPLE * SCALE)
    return [r.to_dict() for _, r in out.iterrows()]


def inject_faults(snap):
    """Edit the recording so the failure branches run (see the docstring)."""
    path = snap / 'http.json.gz'
    with gzip.open(path, 'rt') as f:
        log = json.load(f)
    links = pd.read_csv(snap / 'links_found.csv')
    inferred = links[links['inferred_from_announcement'].fillna(False).astype(bool)
                     | links['inferred_from_posting_html'].fillna(False).astype(bool)]
    announcement = dict(zip(inferred['questionnaire_url'].map(lambda u: u.rstrip('/').split('/')[-1]),
                            inferred['announcement_number']))
    scraped = {r['questionnaire_url'] for r in pick_scrape_sample(links)}
    qids = {u.rstrip('/').split('/')[-1] for u in scraped if 'apply.usastaffing.gov/ViewQuestionnaire/' in u}
    keys = sorted((k for k in log if k.startswith('GET ' + API_PREFIX) and k.rsplit('/', 1)[-1] in qids), key=_order)
    plain = [k for k in keys if k.rsplit('/', 1)[-1] not in announcement]
    counts = {'http_500': 0, 'http_400': 0, 'announcement_replaced': 0}
    for i, key in enumerate(plain[:5]):
        for out in log[key]:
            out['status'], out['body'] = (500, '') if i < 3 else (400, '')
            counts['http_500' if i < 3 else 'http_400'] += 1
    guessed = [k for k in keys if k.rsplit('/', 1)[-1] in announcement]
    for key in guessed[4:6]:   # guessed links that fail (-> failed, and blacklisted because guessed)
        for out in log[key]:
            out['status'], out['body'] = 500, ''
            counts['http_500_on_guessed'] = counts.get('http_500_on_guessed', 0) + 1
    for key in guessed[:4]:
        number = str(announcement[key.rsplit('/', 1)[-1]])
        for out in log[key]:
            body = base64.b64decode(out['body']).decode()
            if number in body:
                out['body'] = base64.b64encode(body.replace(number, 'MADE-UP').encode()).decode()
                counts['announcement_replaced'] += 1
    # Monster pages whose text is just under and just over the 500-character minimum.
    from questionnaire_utils import monster_on_new_host
    monster = sorted((k for k in log if 'previewVacancyQuestions' in k and k.startswith('GET ')
                      and 'body' in log[k][0] and log[k][0]['status'] == 200), key=_order)
    for key, n in zip(monster, (454, 499, 504)):
        text = ('word ' * 200)[:n]
        for out in log[key]:
            out['body'] = base64.b64encode(f'<html><body><p>{text}</p></body></html>'.encode()).decode()
        moved = monster_on_new_host(key[4:])
        if moved != key[4:]:   # a page judged too small on the old host is tried on the new host: same answer there
            log['GET ' + moved] = json.loads(json.dumps(log[key]))
        counts[f'monster_page_{n}_chars'] = 1
    with gzip.open(path, 'wt') as f:
        json.dump(log, f)
    return counts


def manifest(work, start):
    hashes, changed = {}, []
    for p in sorted(work.rglob('*')):
        if p.is_file() and 'data' not in p.relative_to(work).parts[:1]:
            rel = str(p.relative_to(work))
            hashes[rel] = hashlib.sha256(normalized(p, work)).hexdigest()
            q = start / rel
            if not q.exists() or hashlib.sha256(q.read_bytes()).hexdigest() != hashes[rel]:
                changed.append(rel)
    return hashes, changed


def save(args):
    global SCALE
    SCALE = args.scale
    snap = args.root / args.name
    if snap.exists():
        shutil.rmtree(snap)
    snap.mkdir(parents=True)
    n_rows, n_seed, n_texts = build_inputs(snap)
    print(f'{n_rows} sampled job rows; starting files: {n_seed} link rows, {n_texts} scraped texts. '
          'Recording from the live sites...', flush=True)
    with tempfile.TemporaryDirectory() as d:
        run_extraction(snap, Path(d) / 'w', 'record')
    faults = inject_faults(snap)
    print(f'recorded; added made-up failures: {faults}', flush=True)
    with tempfile.TemporaryDirectory() as d:
        work = Path(d) / 'w'
        run_extraction(snap, work, 'replay')
        hashes, changed = manifest(work, snap / 'start')
        for rel in changed:
            (snap / 'expected' / rel).parent.mkdir(parents=True, exist_ok=True)
            (snap / 'expected' / rel).write_bytes(normalized(work / rel, work))
    results = json.loads((snap / 'expected' / 'results.json').read_text())
    statuses = pd.Series([r['status'] for r in results if 'status' in r]).value_counts().to_dict()
    (snap / 'meta.json').write_text(json.dumps({'scale': SCALE, 'faults': faults, 'scrape_statuses': statuses, 'hashes': hashes,
                                               'changed_vs_start': changed}, indent=1))
    print(f'scrape outcomes: {statuses}')
    print(f'Saved snapshot "{args.name}" in {snap}: {len(hashes)} output files, {len(changed)} new or changed.')


def compare(args):
    global SCALE
    snap = args.root / args.name
    meta = json.loads((snap / 'meta.json').read_text())
    SCALE = meta.get('scale', 1)
    with tempfile.TemporaryDirectory() as d:
        work = Path(d) / 'w'
        missing = run_extraction(snap, work, 'replay')
        hashes, _ = manifest(work, snap / 'start')
        problems = 0
        for rel in sorted(set(hashes) | set(meta['hashes'])):
            if hashes.get(rel) == meta['hashes'].get(rel):
                continue
            problems += 1
            if rel not in hashes:
                print(f'  {rel}: no longer written')
            elif rel not in meta['hashes']:
                print(f'  {rel}: new file')
            else:
                describe_diff(rel, snap / 'expected' / rel, work / rel, work)
        if missing:
            problems += 1
            print(f'\n{len(missing)} request(s) were not in the recording (counted as connection failures):')
            for k in sorted(missing)[:15]:
                print('  ' + k)
    if problems:
        print(f'\nDIFFERENT: {problems} difference(s) from snapshot "{args.name}".')
        sys.exit(1)
    print(f'IDENTICAL: all {len(hashes)} output files match snapshot "{args.name}" '
          f'({len(meta["changed_vs_start"])} of them new or changed relative to the starting files).')


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('action', choices=['save', 'compare'])
    p.add_argument('name')
    p.add_argument('--dir', dest='root', type=Path, default=DEFAULT_ROOT)
    p.add_argument('--scale', type=int, default=1,
                   help='on save: multiply every sample size by this (a wider check, slower)')
    args = p.parse_args()
    (save if args.action == 'save' else compare)(args)


if __name__ == '__main__':
    main()
