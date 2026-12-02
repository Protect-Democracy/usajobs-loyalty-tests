#!/usr/bin/env python3
"""Markdown summary of what today's questionnaire run changes, for a person to read before
the change is published.

    python .github/scripts/review_summary.py [--base origin/main]

Compares the working tree (today's run) with the same files at --base (what is live now):
questionnaire_rechecks/open_postings.csv and last_run.json, which the daily email is built from,
and src/public/analysis_data.json's size. Prints markdown to stdout; the workflow posts it on the
pull request when PUBLISH_MODE is 'hold' (see docs/HANDOFF.md, "Holding a run for review").

It only describes the change. It does not decide whether the change is right.
"""
import argparse
import io
import json
import subprocess
import sys
from pathlib import Path

import pandas as pd

RECHECKS = 'src/generate_site/questionnaire_rechecks'
FLAGS = ['has_loyalty_q', 'has_question_5']
SHOW = 25


def at_base(base, path):
    out = subprocess.run(['git', 'show', f'{base}:{path}'], capture_output=True)
    if out.returncode:
        raise SystemExit(f'cannot read {path} at {base}: {out.stderr.decode().strip()}')
    return out.stdout


def ids(df, flag):
    return set(df.loc[df[flag] == 'True', 'usajobs_control_number'])


def listing(title, items, df):
    items = sorted(items)
    lines = [f'**{title}: {len(items)}**']
    for i in items[:SHOW]:
        row = df[df['usajobs_control_number'] == i].iloc[0]
        lines.append(f'- {i} · {row.get("hiring_agency", "")} · {row.get("position_title", "")}')
    if len(items) > SHOW:
        lines.append(f'- … and {len(items) - SHOW} more')
    return lines


def site_summary(base):
    """What the site shows (src/public/analysis_data.json, in Git LFS) now and at base."""
    path = 'src/public/analysis_data.json'
    new = json.loads(Path(path).read_text())
    smudged = subprocess.run(['git', 'lfs', 'smudge'], input=at_base(base, path), capture_output=True).stdout
    try:
        old = json.loads(smudged)
    except ValueError:
        return ['**Site data (`analysis_data.json`):** the live copy could not be read '
                '(run `git lfs fetch origin main` first), so it is not compared.']
    out = ['**Site data (`analysis_data.json`), live now vs this run:**']
    for key in ('overview', 'open_now'):
        for k in sorted(set(old.get(key, {})) | set(new.get(key, {}))):
            a, b = old.get(key, {}).get(k), new.get(key, {}).get(k)
            if a == b:
                continue
            if isinstance(a, list) and isinstance(b, list):
                out.append(f'- {key}.{k}: {len(a):,} -> {len(b):,} entries, '
                           f'{sum(1 for x, y in zip(a, b) if x != y):,} of the shared ones changed')
            else:
                out.append(f'- {key}.{k}: {str(a)[:80]} -> {str(b)[:80]}')
    for key in sorted(set(old) | set(new)):
        if isinstance(new.get(key), list) or isinstance(old.get(key), list):
            a, b = old.get(key) or [], new.get(key) or []
            if len(a) != len(b) or a != b:
                changed = sum(1 for x, y in zip(a, b) if x != y)
                out.append(f'- {key}: {len(a):,} -> {len(b):,} entries, {changed:,} of the shared ones changed')
    if len(out) == 1:
        out.append('- identical')
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--base', default='origin/main')
    args = ap.parse_args()

    new = pd.read_csv(f'{RECHECKS}/open_postings.csv', dtype=str, keep_default_na=False)
    old = pd.read_csv(io.BytesIO(at_base(args.base, f'{RECHECKS}/open_postings.csv')), dtype=str, keep_default_na=False)
    new_run = json.loads(Path(f'{RECHECKS}/last_run.json').read_text())
    old_run = json.loads(at_base(args.base, f'{RECHECKS}/last_run.json'))

    out = [f'## Held for review: data for {new_run["date"]} (live now: {old_run["date"]})', '']
    out.append('Nothing below is published yet. Merging this pull request publishes it: the site deploys '
               'and the email goes out within the hour.')
    out.append('')
    out.append('| | live now | this run |')
    out.append('|---|---:|---:|')
    for label, a, b in [
        ('open postings', len(old), len(new)),
        ('with the Loyalty Q', len(ids(old, 'has_loyalty_q')), len(ids(new, 'has_loyalty_q'))),
        ('with Question 5', len(ids(old, 'has_question_5')), len(ids(new, 'has_question_5'))),
    ]:
        out.append(f'| {label} | {a:,} | {b:,} |')
    for key in ['questionnaires', 'fetched_ok', 'failed', 'skipped_blocked_domain', 'changed_today',
                'links_added', 'links_removed', 'postings_no_longer_listed', 'open_postings_reopened']:
        out.append(f'| {key} | {old_run.get(key, "–"):,} | {new_run.get(key, "–"):,} |'
                   if isinstance(old_run.get(key), int) and isinstance(new_run.get(key), int)
                   else f'| {key} | {old_run.get(key, "–")} | {new_run.get(key, "–")} |')
    out.append('')

    warnings = new_run.get('warnings') or []
    out.append(f'**Warnings in this run: {len(warnings)}**' + ('' if warnings else ' (none)'))
    out.extend(f'- {w}' for w in warnings)
    out.append('')

    joined = new.merge(old, on='usajobs_control_number', how='outer', suffixes=('_new', '_old'), indicator=True)
    for flag in FLAGS:
        a, b = ids(old, flag), ids(new, flag)
        for title, items in [(f'{flag}: newly true', b - a), (f'{flag}: no longer true', a - b)]:
            out.extend(listing(title, items, pd.concat([new, old])))
            out.append('')
    new_ids, old_ids = set(new['usajobs_control_number']), set(old['usajobs_control_number'])
    out.extend(listing('Postings that appeared', new_ids - old_ids, new))
    out.append('')
    out.extend(listing('Postings that dropped out', old_ids - new_ids, old))
    out.append('')

    both = joined[joined['_merge'] == 'both']
    cols = [c[:-4] for c in joined.columns if c.endswith('_new') and c[:-4] + '_old' in joined.columns]
    out.append('**Postings in both whose recorded fields changed, by field:**')
    changed_any = False
    for c in cols:
        n = int((both[f'{c}_new'] != both[f'{c}_old']).sum())
        if n:
            changed_any = True
            out.append(f'- {c}: {n:,}')
    if not changed_any:
        out.append('- none')
    out.append('')

    out.extend(site_summary(args.base))
    print('\n'.join(out))


if __name__ == '__main__':
    main()
