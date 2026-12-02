#!/usr/bin/env python3
"""Before/after check for refactoring: does the site build still produce the same output?

Run this before you change generate_website_json.py, extract_questionnaires.py,
questionnaire_utils.py or anything else the site build uses, and again after:

    cd src/generate_site
    python build_snapshot.py save before          # build now, keep the outputs as "before"
    ...edit code...
    python build_snapshot.py compare before       # rebuild, diff against "before"

Exit status 0 means every output is identical; 1 means something changed, and the
differences are printed. An intended change shows up as a difference; read it and
decide.

What it covers: generate_website_json.py and everything it imports, run over the
files in this checkout (data/*.parquet, questionnaire_links.csv, raw_questionnaires/,
questionnaire_rechecks/). It compares job_postings.json, analysis_data.json,
all_jobs_clean.csv and all_jobs_stats.json (ignoring the
generation_date inside it).

What it does not cover: extract_questionnaires.py's scraping and the collectors. They
fetch live pages, so their output can't be compared offline. Their unit tests are in
run_tests.sh. refresh_open_questionnaires.py has its own record-and-replay check:
refresh_snapshot.py.

The build downloads close dates from the usajobs_historical mirror, and that changes
every night. So `save` fetches the mirror files once and keeps them with the snapshot;
`compare` replays those same files and never touches the network. The mirror is served
to the build from a throwaway server on 127.0.0.1 inside this script, which exits with it.

The build overwrites tracked files (src/public/*.json and two files here). This script
restores them when it finishes, so your working tree is left as it was.

Snapshots live outside the repo, in ~/.cache/loyalty-build-snapshots/<name>
(override with --dir). A build takes about two minutes and needs git lfs to have
pulled the parquet files.
"""
import argparse
import collections
import hashlib
import http.server
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
LIVE_MIRROR = os.environ.get(
    'USAJOBS_MIRROR_URL', 'https://pub-317c58882ec04f329b63842c1eb65b0c.r2.dev/data')
# The files the build writes, relative to this directory.
OUTPUTS = ['../public/job_postings.json', '../public/analysis_data.json',
           'all_jobs_clean.csv', 'all_jobs_stats.json']
# Fields that change on every build and nothing else, so they are ignored. Keep this
# list short: anything listed here can no longer be caught by the comparison.
VOLATILE = {'all_jobs_stats.json': ['generation_date']}
DEFAULT_ROOT = Path.home() / '.cache' / 'loyalty-build-snapshots'


class MirrorCache(http.server.BaseHTTPRequestHandler):
    """Serves mirror files from a folder. When `fetch_missing` is set (save), a file not
    yet in the folder is downloaded from the live mirror first; otherwise (compare) a
    missing file is a 404, so a compare can never pick up newer data."""
    folder = None
    fetch_missing = False

    def do_GET(self):
        name = Path(self.path).name
        path = self.folder / name
        if not path.exists() and self.fetch_missing and name.endswith('.parquet'):
            resp = requests.get(f'{LIVE_MIRROR}/{name}', timeout=300)
            if resp.status_code == 200:
                path.write_bytes(resp.content)
        if not path.exists():
            self.send_error(404)
            return
        body = path.read_bytes()
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def run_build(mirror_folder, fetch_missing):
    """Run generate_website_json.py against the cached mirror; return its exit code."""
    handler = type('Handler', (MirrorCache,), {'folder': mirror_folder, 'fetch_missing': fetch_missing})
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        env = dict(os.environ, USAJOBS_MIRROR_URL=f'http://127.0.0.1:{server.server_address[1]}')
        return subprocess.run([sys.executable, 'generate_website_json.py'], cwd=HERE, env=env).returncode
    finally:
        server.shutdown()
        server.server_close()


def build_into(dest, mirror_folder, fetch_missing):
    """Build, copy the outputs to dest, and put the tracked outputs back as they were."""
    # A kill (not just Ctrl-C) must still restore the tracked outputs.
    signal.signal(signal.SIGTERM, lambda *args: sys.exit(1))
    originals = Path(dest) / '_originals'
    originals.mkdir(parents=True, exist_ok=True)
    for rel in OUTPUTS:
        shutil.copy2(HERE / rel, originals / Path(rel).name)
    try:
        code = run_build(mirror_folder, fetch_missing)
        if code != 0:
            sys.exit(f'The build failed (exit {code}); nothing saved or compared.')
        for rel in OUTPUTS:
            shutil.copy2(HERE / rel, Path(dest) / Path(rel).name)
    finally:
        for rel in OUTPUTS:
            shutil.copy2(originals / Path(rel).name, HERE / rel)
        shutil.rmtree(originals)


def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def without_volatile(path):
    """A JSON file's content with its build-time fields removed, at any depth."""
    drop = set(VOLATILE[Path(path).name])
    def clean(x):
        if isinstance(x, dict):
            return {k: clean(v) for k, v in x.items() if k not in drop}
        if isinstance(x, list):
            return [clean(v) for v in x]
        return x
    return clean(json.load(open(path)))


def describe_row_changes(before_rows, after_rows, limit=10):
    canon = lambda r: json.dumps(r, sort_keys=True)
    b, a = collections.Counter(map(canon, before_rows)), collections.Counter(map(canon, after_rows))
    gone, new = list((b - a).elements()), list((a - b).elements())
    lines = [f'  rows only in before: {len(gone):,}; only in after: {len(new):,}']
    after_by_link = {r.get('usajobs_link'): r for r in map(json.loads, new)}
    for s in gone[:limit]:
        r = json.loads(s)
        m = after_by_link.get(r.get('usajobs_link'))
        if m:
            lines.append(f"  {r.get('usajobs_link')}: " +
                         '; '.join(f'{k}: {r[k]!r} -> {m.get(k)!r}' for k in r if r[k] != m.get(k)))
        else:
            lines.append(f"  {r.get('usajobs_link')}: row gone")
    if len(gone) > limit:
        lines.append(f'  ... and {len(gone) - limit:,} more')
    return lines


def compare(before_dir, after_dir):
    """Print differences between two folders of outputs; return the number of files that differ."""
    differing = 0
    for rel in OUTPUTS:
        name = Path(rel).name
        b, a = Path(before_dir) / name, Path(after_dir) / name
        if sha256(b) == sha256(a):
            print(f'same       {name}')
            continue
        if name in VOLATILE and without_volatile(b) == without_volatile(a):
            print(f'same       {name} (ignoring {", ".join(VOLATILE[name])})')
            continue
        differing += 1
        print(f'DIFFERENT  {name}')
        if name == 'job_postings.json':
            print('\n'.join(describe_row_changes(json.load(open(b)), json.load(open(a)))))
        elif name == 'analysis_data.json':
            jb, ja = json.load(open(b)), json.load(open(a))
            print('  top-level keys that differ: ' + ', '.join(k for k in set(jb) | set(ja) if jb.get(k) != ja.get(k)))
        else:
            print(f'  {b.stat().st_size:,} bytes before, {a.stat().st_size:,} after')
    return differing


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('command', choices=['save', 'compare'])
    ap.add_argument('name', help='snapshot name, e.g. "before"')
    ap.add_argument('--dir', type=Path, help=f'snapshot folder (default {DEFAULT_ROOT}/<name>)')
    args = ap.parse_args()
    snap = args.dir or DEFAULT_ROOT / args.name
    saved, mirror = snap / 'outputs', snap / 'mirror'

    if args.command == 'save':
        if snap.exists() and any(snap.iterdir()):
            sys.exit(f'{snap} already exists; pick another name or delete it.')
        saved.mkdir(parents=True)
        mirror.mkdir()
        build_into(saved, mirror, fetch_missing=True)
        print(f'\nSaved to {snap}. Files in the mirror snapshot: {sorted(p.name for p in mirror.iterdir())}')
        return

    if not saved.exists():
        sys.exit(f'No snapshot at {snap}; run `save {args.name}` first.')
    fresh = snap / '_compare'
    shutil.rmtree(fresh, ignore_errors=True)
    fresh.mkdir()
    try:
        build_into(fresh, mirror, fetch_missing=False)
        n = compare(saved, fresh)
    finally:
        shutil.rmtree(fresh, ignore_errors=True)
    print('\nIDENTICAL' if n == 0 else f'\n{n} file(s) differ.')
    sys.exit(0 if n == 0 else 1)


if __name__ == '__main__':
    main()
