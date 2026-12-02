#!/usr/bin/env python3
"""Before/after check for refresh_open_questionnaires.py (the daily re-check of every open posting).

Run this before you change refresh_open_questionnaires.py, questionnaire_utils.py's
fetch/link-finding code, or anything else the re-check uses, and again after:

    cd src/generate_site
    python refresh_snapshot.py save before        # needs the network, a few minutes
    ...edit code...
    python refresh_snapshot.py compare before     # offline, about a minute

Exit status 0 means the re-check produced identical output; 1 means something
changed, and the differences are printed. An intended change shows up as a difference;
read it and decide.

How it works. `save` picks a sample of today's open postings (SAMPLE_SIZE, chosen by a
fixed hash so the same checkout gives the same sample), runs the real re-check on them
against the live sites while recording every HTTP response, and keeps the output. `compare`
runs the re-check again with those recorded responses served instead of the network, today's
date frozen to the day of the save, sleeps removed, and diffs every output file.
Nothing live is touched by `compare`, and `compare` never writes to this checkout: the run
happens on a copy of questionnaire_rechecks/ taken at save time.

The sample includes postings from each path through the code: postings that mention a
questionnaire, USAStaffing postings that don't, the rest, postings with the Loyalty Q or
Question 5 today, reopened postings, and a few postings made to look as if they dropped out
of today's listing (so the "missing from the listing" page check runs).

Made-up responses. A normal day never fails or returns another posting's questionnaire, and a
code path nothing reaches can't be checked. So after recording, `save` edits the recording: 3
questionnaire fetches become HTTP 500 (failed), 2 become 400 (invalid), 55 get another control
number (not_this_posting where verified), and of the postings made to look unlisted, 2 get a page
saying the announcement closed and 1 an unreadable page, and the open date on recorded USAJobs pages is
rewritten to 1, 2 and 3 days after the posting's first close date, three postings each, so the edge of the
"reopened" rule is tested. The counts are in meta.json. These test
what the code does with a failure, not what the live sites do.

What is NOT covered:
- The Chrome re-check of blocked portals (--check-blocked-portals needs a display and a
  real browser). In the replay those questionnaires come out as skipped_blocked_domain.
- Anything the sample doesn't reach. A code path no sampled posting takes is not tested. The real Chrome path is not reached.
- Row order: a change in the order rows are written is reported ("same lines, different order").
  That is a real change in output, though usually a harmless one.
- Live-site behaviour. This checks that a code change doesn't change what the code does with
  the same responses, not that the live sites still answer the same way.

Inputs read from the checkout rather than the snapshot (all_jobs_clean.csv, data/*.parquet,
questionnaire_links.csv, questionnaire_known_bad.txt, the listing's source rows): their
hashes are saved and `compare` warns if they changed since `save`, because then a
difference may come from the data and not your edit. Run both in the same sitting.

If a replayed run asks for a URL that wasn't recorded, that request counts as a connection
failure and is listed at the end: a changed set of requests is itself a change in behaviour.

Snapshots live outside the repo, in ~/.cache/loyalty-refresh-snapshots/<name>
(override with --dir). `save --sample-size N` samples N postings instead of 200 (a wider check, slower). The seed copy of questionnaire_rechecks/ makes each ~200 MB.
"""
import argparse
import base64
import csv
import difflib
import gzip
import hashlib
import io
import json
import shutil
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from requests.structures import CaseInsensitiveDict

HERE = Path(__file__).resolve().parent
DEFAULT_ROOT = Path.home() / '.cache' / 'loyalty-refresh-snapshots'
RECHECKS = HERE / 'questionnaire_rechecks'
API_PREFIX = 'https://apply.usastaffing.gov/public/api/viewquestionnaire/'
LISTING = HERE / '../../data/current_listing.csv'
SAMPLE_SIZE = 200
EXTRA_UNLISTED = 5
# Read from the checkout during the run; hashed so `compare` can warn if they moved.
CHECKOUT_INPUTS = ['all_jobs_clean.csv', 'questionnaire_links.csv', 'questionnaire_known_bad.txt',
                   '../../data/current_jobs_2024.parquet', '../../data/current_jobs_2025.parquet',
                   '../../data/current_jobs_2026.parquet']


def digest(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


def normalized(path, out):
    """A file's bytes with this run's temp folder replaced, so two runs can be compared
    (the status file records absolute paths of the text files it saved)."""
    return path.read_bytes().replace(str(out).encode(), b'<WORK>')


def checkout_input_hashes():
    return {p: digest(HERE / p) for p in CHECKOUT_INPUTS if (HERE / p).exists()}


# ---------------------------------------------------------------- sample

def _order(cn):
    return hashlib.md5(str(cn).encode()).hexdigest()


def pick_sample(listing, open_postings, status, size=SAMPLE_SIZE):
    k = size / SAMPLE_SIZE   # the strata below are sized for SAMPLE_SIZE; scale them
    """Control numbers to run on, chosen by hash within each stratum so the choice is stable."""
    cns = lambda df: sorted(df['usajobs_control_number'].astype(str), key=_order)
    flagged = open_postings[(open_postings['has_loyalty_q'] == 'True') | (open_postings['has_question_5'] == 'True')]
    reopened = open_postings[open_postings['reopened_date'] != '']
    blocked = [cn for ids in status.loc[status['fetch_status'] == 'skipped_blocked_domain', 'usajobs_control_numbers']
               for cn in ids.split(';')]
    strata = [
        ('blocked', sorted(blocked, key=_order), int(10 * k)),
        ('flagged', cns(flagged), int(30 * k)),
        ('reopened', cns(reopened), int(20 * k)),
        ('mentions', cns(listing[listing['mentions_questionnaire'] == 'True']), int(60 * k)),
        ('usastaffing', cns(listing[(listing['uses_usastaffing'] == 'True')
                                    & (listing['mentions_questionnaire'] != 'True')]), int(40 * k)),
        ('other', cns(listing), size),
    ]
    listed = set(listing['usajobs_control_number'].astype(str))
    chosen = []
    for _name, ordered, want in strata:
        taken = 0
        for cn in ordered:
            if taken >= want or len(chosen) >= size:
                break
            if cn in listed and cn not in chosen:
                chosen.append(cn)
                taken += 1
    return chosen


def build_inputs(snap, frozen_date, size=SAMPLE_SIZE):
    """Write the sample listing and the seed (a copy of questionnaire_rechecks/ whose
    open_postings.csv is cut down to the sample, plus a few postings missing from today's listing)."""
    listing = pd.read_csv(LISTING, dtype=str, keep_default_na=False)
    dates = set(listing['listed_date'])
    if dates != {frozen_date}:
        raise SystemExit(f'{LISTING} is from {sorted(dates)}, not {frozen_date}')
    open_postings = pd.read_csv(RECHECKS / 'open_postings.csv', dtype=str, keep_default_na=False)
    status = pd.read_csv(RECHECKS / 'current_status.csv', dtype=str, keep_default_na=False)
    sample = pick_sample(listing, open_postings, status, size)
    sample_set = set(sample)
    listing[listing['usajobs_control_number'].isin(sample_set)].to_csv(snap / 'listing.csv', index=False)

    seed = snap / 'seed'
    if seed.exists():
        shutil.rmtree(seed)
    shutil.copytree(RECHECKS, seed)
    # Postings open last run that aren't in the sample: most dropped (else every one of the
    # ~11,000 would be fetched as "missing from the listing"); a few kept and removed from the
    # listing, so that path runs. Their close dates must be in the future.
    in_sample = open_postings['usajobs_control_number'].isin(sample_set)
    future = open_postings['position_close_date'] > frozen_date
    extras = sorted(open_postings.loc[~in_sample & future, 'usajobs_control_number'], key=_order)[:EXTRA_UNLISTED]
    keep = in_sample | open_postings['usajobs_control_number'].isin(extras)
    seeded = open_postings[keep].copy()
    # Blank the remembered page open date on some postings so their USAJobs pages are read again
    # (otherwise last run's answer carries over and the reopened rule never runs on live pages).
    has_page = seeded.index[(seeded['page_open_date'] != '') & seeded['usajobs_control_number'].isin(sample_set)]
    for i in sorted(has_page, key=lambda i: _order(seeded.at[i, 'usajobs_control_number']))[:int(40 * size / SAMPLE_SIZE)]:
        seeded.at[i, 'page_open_date'] = ''
    seeded.to_csv(seed / 'open_postings.csv', index=False)

    # Make the seed look as if some questionnaires changed since last run, so the change-detection
    # path (new text saved, log rows written) runs: a stale hash on 8 fetchable questionnaires,
    # and the Loyalty Q flag cleared on 2 of those that have it.
    ok = status[(status['fetch_status'] == 'ok') & status['usajobs_control_numbers'].map(
        lambda ids: any(c in sample_set for c in ids.split(';')))]
    stale = sorted(ok['questionnaire_url'], key=_order)[:8]
    cleared = sorted(ok.loc[ok['has_loyalty_q'] == 'True', 'questionnaire_url'], key=_order)[:2]
    status.loc[status['questionnaire_url'].isin(stale), 'text_sha1'] = 'stale'
    status.loc[status['questionnaire_url'].isin(cleared), ['has_loyalty_q', 'text_sha1']] = ['False', 'stale']
    status.to_csv(seed / 'current_status.csv', index=False)
    return len(sample), extras


# ---------------------------------------------------------------- HTTP record / replay

class Http:
    """Patches requests.Session.request, which requests.get and Session.get both go through."""

    def __init__(self, mode, path):
        self.mode, self.path = mode, path
        self.lock = threading.Lock()
        self.log = {}          # key -> list of outcomes, in the order they happened
        self.missing = set()
        self.real = requests.Session.request
        if mode == 'replay':
            with gzip.open(path, 'rt') as f:
                self.log = json.load(f)
        self.used = {}

    @staticmethod
    def key(method, url, params):
        if params:
            url = requests.Request(method, url, params=params).prepare().url
        return f'{method.upper()} {url}'

    def __enter__(self):
        http = self

        def request(session, method, url, **kw):
            key = http.key(method, url, kw.get('params'))
            if http.mode == 'record':
                try:
                    resp = http.real(session, method, url, **kw)
                except requests.RequestException as e:
                    with http.lock:
                        http.log.setdefault(key, []).append({'exc': type(e).__name__})
                    raise
                out = {'status': resp.status_code, 'url': resp.url, 'encoding': resp.encoding,
                       'content_type': resp.headers.get('content-type', ''),
                       'body': base64.b64encode(resp.content).decode()}
                with http.lock:
                    http.log.setdefault(key, []).append(out)
                return resp
            with http.lock:
                outcomes = http.log.get(key)
                if not outcomes:
                    http.missing.add(key)
                    raise requests.ConnectionError(f'not recorded: {key}')
                n = http.used.get(key, 0)
                http.used[key] = n + 1
                out = outcomes[min(n, len(outcomes) - 1)]   # more calls than recorded: repeat the last
            if 'exc' in out:
                raise requests.ConnectionError(f'recorded {out["exc"]}')
            resp = requests.Response()
            resp.status_code = out['status']
            resp._content = base64.b64decode(out['body'])
            resp.encoding = out['encoding']
            resp.url = out['url']
            resp.headers = CaseInsensitiveDict({'content-type': out['content_type']})
            return resp

        requests.Session.request = request
        return self

    def __exit__(self, *exc):
        requests.Session.request = self.real
        if self.mode == 'record':
            with gzip.open(self.path, 'wt') as f:
                json.dump(self.log, f)


# ---------------------------------------------------------------- running the re-check

def run_refresh(snap, workdir, frozen_date, mode):
    """Run refresh_open_questionnaires.main() on a copy of the seed. Returns (out_dir, stdout, missing urls)."""
    sys.path.insert(0, str(HERE))
    import os
    os.chdir(HERE)
    import refresh_open_questionnaires as r

    out = workdir / 'out'
    shutil.copytree(snap / 'seed', out)

    frozen = datetime.fromisoformat(f'{frozen_date}T12:00:00+00:00')

    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return frozen if tz else frozen.replace(tzinfo=None)

    r.datetime = Frozen
    r.CURRENT_LISTING = snap / 'listing.csv'
    r.USASTAFFING_IDS = out / 'usastaffing_ids.csv'
    r.USASTAFFING_ID_SCAN = out / 'usastaffing_ids_last_scan.json'
    time.sleep = lambda s: None
    sys.argv = ['refresh_open_questionnaires.py', '--out-dir', str(out)]

    buf = io.StringIO()
    real_stdout = sys.stdout
    http = Http(mode, snap / 'http.json.gz')
    sys.stdout = buf
    try:
        with http:
            r.main()
    finally:
        sys.stdout = real_stdout
    return out, buf.getvalue(), http.missing


def manifest(out, seed):
    """{relative path: sha256} for every file in the output, and the files that differ from the seed."""
    hashes, changed = {}, []
    for p in sorted(out.rglob('*')):
        if p.is_file():
            rel = str(p.relative_to(out))
            hashes[rel] = hashlib.sha256(normalized(p, out)).hexdigest()
            q = seed / rel
            if not q.exists() or hashlib.sha256(q.read_bytes()).hexdigest() != hashes[rel]:
                changed.append(rel)
    return hashes, changed


def describe_diff(rel, expected_path, actual_path, out, limit=12):
    a = expected_path.read_text(errors='replace').splitlines() if expected_path and expected_path.exists() else []
    b = (normalized(actual_path, out).decode(errors='replace').splitlines()
         if actual_path and actual_path.exists() else [])
    if sorted(a) == sorted(b):
        print(f'  {rel}: same lines, different order')
        return
    diff = [l for l in difflib.unified_diff(a, b, 'before', 'after', lineterm='', n=0)
            if not l.startswith(('---', '+++', '@@'))]
    print(f'  {rel}: {sum(l[0] == "-" for l in diff)} lines removed, {sum(l[0] == "+" for l in diff)} added')
    for l in diff[:limit]:
        print('     ' + (l if len(l) < 220 else l[:217] + '...'))
    if len(diff) > limit:
        print(f'     ... {len(diff) - limit} more')


def reopen_boundary_faults(log):
    """The reopened rule counts a posting as reopened when its page's open date is at least 2 days
    after the first close date. Live pages rarely sit on that edge, so rewrite the open date on
    recorded pages to first close + 1, +2 and +3 days (three postings each): +1 must not count,
    +2 and +3 must."""
    import re
    pages = {k: v for k, v in log.items()
             if k.startswith('GET https://www.usajobs.gov/job/') and v and 'body' in v[0]
             and re.search(rb'"DateDisplay":\s*"Open \d\d/\d\d/\d{4} to', base64.b64decode(v[0]['body']))}
    cns = {int(k.rsplit('/', 1)[-1]): k for k in pages if k.rsplit('/', 1)[-1].isdigit()}
    jobs = pd.read_csv(HERE / 'all_jobs_clean.csv', usecols=['usajobs_control_number', 'position_close_date'],
                       low_memory=False).drop_duplicates('usajobs_control_number')
    jobs = jobs[jobs['usajobs_control_number'].isin(cns)]
    first_close = dict(zip(jobs['usajobs_control_number'], pd.to_datetime(jobs['position_close_date'], format='mixed')))
    done = {1: 0, 2: 0, 3: 0}
    for cn in sorted(first_close, key=lambda c: _order(c)):
        days = min(done, key=lambda d: done[d])
        if done[days] >= 3 or pd.isna(first_close[cn]):
            continue
        new = (first_close[cn] + pd.Timedelta(days=days)).strftime('%m/%d/%Y')
        for out in log[cns[cn]]:
            body = re.sub(rb'("DateDisplay":\s*"Open )\d\d/\d\d/\d{4}( to)',
                          lambda m: m.group(1) + new.encode() + m.group(2), base64.b64decode(out['body']), count=1)
            out['body'] = base64.b64encode(body).decode()
        done[days] += 1
    return {f'reopen_page_first_close_plus_{d}_days': n for d, n in done.items()}


def inject_faults(path, unlisted):
    """The live sites rarely fail or return another posting's questionnaire, so a recording of a normal
    day never runs those branches. Edit the recording: a few USAStaffing questionnaire responses become
    HTTP 500 (-> failed) or 400 (-> invalid), and many get a different control and announcement number
    (-> not_this_posting, for the ones that are verified). These are made-up responses, labelled in
    meta.json; they test what the code does with a failure, not what the sites do."""
    with gzip.open(path, 'rt') as f:
        log = json.load(f)
    keys = sorted((k for k in log if k.startswith('GET ' + API_PREFIX)), key=_order)
    counts = {'http_500': 0, 'http_400': 0, 'other_control_number': 0}
    for i, key in enumerate(keys[:60]):
        for out in log[key]:
            if 'body' not in out:
                continue
            if i < 3:
                out['status'], out['body'] = 500, ''
                counts['http_500'] += 1
            elif i < 5:
                out['status'], out['body'] = 400, ''
                counts['http_400'] += 1
            elif out['status'] == 200:
                body = json.loads(base64.b64decode(out['body']))
                body['controlNumber'], body['announcementNumber'] = 1, 'MADE-UP'
                out['body'] = base64.b64encode(json.dumps(body).encode()).decode()
                counts['other_control_number'] += 1
    # Of the postings made to look unlisted, the first two get a page that says the announcement
    # closed and the third an unreadable page, so those outcomes are reached too.
    for i, cn in enumerate(unlisted[:3]):
        for out in log.get(f'GET https://www.usajobs.gov/job/{cn}', []):
            if i < 2:
                out['status'] = 200
                out['body'] = base64.b64encode(b'<html><body>This job announcement has closed</body></html>').decode()
                counts['unlisted_page_closed'] = counts.get('unlisted_page_closed', 0) + 1
            else:
                out['status'], out['body'] = 500, ''
                counts['unlisted_page_unreadable'] = counts.get('unlisted_page_unreadable', 0) + 1
    counts.update(reopen_boundary_faults(log))
    with gzip.open(path, 'wt') as f:
        json.dump(log, f)
    return counts


def save(args):
    snap = args.root / args.name
    if snap.exists():
        shutil.rmtree(snap)
    snap.mkdir(parents=True)
    frozen_date = datetime.now(timezone.utc).date().isoformat()
    n, extras = build_inputs(snap, frozen_date, args.sample_size)
    print(f'{n} sampled postings, {len(extras)} made to look unlisted; recording from the live sites...', flush=True)
    with tempfile.TemporaryDirectory() as d:
        run_refresh(snap, Path(d), frozen_date, 'record')
    faults = inject_faults(snap / 'http.json.gz', extras)
    print(f'recorded; added made-up failures to the recording: {faults}', flush=True)
    with tempfile.TemporaryDirectory() as d:
        # The expected output comes from replaying the recording (faults included), the same way compare does.
        out, stdout, _ = run_refresh(snap, Path(d), frozen_date, 'replay')
        hashes, changed = manifest(out, snap / 'seed')
        expected = snap / 'expected'
        for rel in changed:
            (expected / rel).parent.mkdir(parents=True, exist_ok=True)
            (expected / rel).write_bytes(normalized(out / rel, out))
    (snap / 'meta.json').write_text(json.dumps({
        'frozen_date': frozen_date, 'faults': faults, 'hashes': hashes, 'changed_vs_seed': changed,
        'checkout_inputs': checkout_input_hashes()}, indent=1))
    (snap / 'stdout.txt').write_text(stdout)
    print(stdout.rsplit('{', 1)[0].strip())
    print(f'\nSaved snapshot "{args.name}" in {snap}: {len(hashes)} output files, {len(changed)} new or changed.')


def compare(args):
    snap = args.root / args.name
    meta = json.loads((snap / 'meta.json').read_text())
    moved = [p for p, h in checkout_input_hashes().items() if meta['checkout_inputs'].get(p) != h]
    if moved:
        print('WARNING: these checkout files changed since the snapshot was saved, so a difference below '
              'may come from the data rather than your edit:\n  ' + '\n  '.join(moved) + '\n')
    with tempfile.TemporaryDirectory() as d:
        out, stdout, missing = run_refresh(snap, Path(d), meta['frozen_date'], 'replay')
        hashes, changed = manifest(out, snap / 'seed')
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
                describe_diff(rel, snap / 'expected' / rel, out / rel, out)
        if missing:
            problems += 1
            print(f'\n{len(missing)} request(s) were not in the recording (counted as connection failures):')
            for k in sorted(missing)[:15]:
                print('  ' + k)
    if problems:
        print(f'\nDIFFERENT: {problems} difference(s) from snapshot "{args.name}".')
        sys.exit(1)
    print(f'IDENTICAL: all {len(hashes)} output files match snapshot "{args.name}" '
          f'({len(meta["changed_vs_seed"])} of them new or changed relative to the seed).')


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('action', choices=['save', 'compare'])
    p.add_argument('name')
    p.add_argument('--dir', dest='root', type=Path, default=DEFAULT_ROOT)
    p.add_argument('--sample-size', type=int, default=SAMPLE_SIZE,
                   help=f'postings to sample on save (default {SAMPLE_SIZE}); a bigger sample covers more, takes longer')
    args = p.parse_args()
    (save if args.action == 'save' else compare)(args)


if __name__ == '__main__':
    main()
