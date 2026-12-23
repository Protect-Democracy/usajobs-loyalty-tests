#!/usr/bin/env python3
"""Notice essay questions nobody has seen before.

The tracker's flags only find wording it already knows. This looks at every prompt in
open postings' questionnaires that asks for a written answer and reports one that isn't
in known_prompts.txt and either

  spreading:  is asked in at least MIN_DEPARTMENTS departments and MIN_QUESTIONNAIRES
              questionnaires, or
  rewording:  uses mostly the same words as a tracked question (in any order) without
              matching it, however rare.

Each prompt is reported once: it is recorded in
questionnaire_rechecks/new_questions.csv and added to that day's last_run.json warnings,
which open a GitHub issue and appear at the top of the daily email.

Limits: a prompt is only noticed if it contains one of the CUE phrases, and a new
question asked by only one or two departments is missed unless it resembles a tracked one.

    python new_questions.py --seed    # rebuild known_prompts.txt from every stored questionnaire
"""
import argparse
import csv
import html
import re
from pathlib import Path

import questionnaire_store

HERE = Path(__file__).resolve().parent
KNOWN_PROMPTS = HERE / 'known_prompts.txt'
REPORT_COLUMNS = ['first_reported', 'rule', 'departments', 'questionnaires', 'example_url', 'prompt']

MIN_DEPARTMENTS = 3
MIN_QUESTIONNAIRES = 10
MIN_WORD_OVERLAP = 0.7

CUE = re.compile(
    r"\bhow (would|will|has|have|do|did|does|can) (you|your)\b"
    r"|\bdescribe (how|a|an|your|the|one)\b"
    r"|\bprovide (a |an |one |two |specific |concrete )+(\w+ )?examples?\b"
    r"|\bexplain (how|why)\b|\bwhy (do|are) you\b|\bwhat (does|has|makes|would|will) "
    r"|\bin this role\b|\byou will be expected to\b", re.IGNORECASE)

TRACKED = [
    "How would you help advance the President's Executive Orders and policy priorities in this role?",
    'In this role, you will be expected to professionally and efficiently implement executive direction.',
    'Describe how your skills and experience would help the agency advance those priorities in this role.',
]


# OPM's Question 5 is two sentences: "This position supports [agency]'s mission and current priorities,
# including [...]." then "Describe how your skills and experience would help the agency advance those
# priorities in this role." Agencies fill in the brackets and sometimes reword the second sentence
# ("help GSA advance these priorities", "advance at least one of these priorities"). The tracker
# already counts that questionnaire as Question 5 through the first sentence, so the reworded second
# sentence changes no count and is not reported (2026-12-23: four such rewordings were reported
# 12-18 to 12-22, each in a questionnaire already counted).
Q5_LEAD_IN = re.compile(r"mission\s+and\s+current\s+priorities", re.IGNORECASE)
Q5_SECOND_SENTENCE = re.compile(r"skills\s+and\s+experience\s+would\s+help\b.{1,80}?\badvance\b.{1,80}?"
                                r"\bpriorities\s+in\s+this\s+role", re.IGNORECASE)


def key_of(sentence):
    """Letters only, lowercased, so numbering, punctuation and spacing don't make a prompt new."""
    return re.sub(r'[^a-z]+', ' ', sentence.lower()).strip()


def prompts(text):
    """{key: sentence} for every sentence in a questionnaire that asks for a written answer."""
    text = html.unescape(html.unescape(text)).replace('’', "'").replace('\xa0', ' ')
    found = {}
    for sentence in re.split(r'(?<=[.?!])\s+|\n', text):
        if 30 <= len(sentence) <= 500 and CUE.search(sentence):
            sentence = re.sub(r'^(\[\d+\]|\d+|Answer to this question is required)[.)]?\s*', '',
                              ' '.join(sentence.split()))
            found[key_of(sentence)] = sentence
    return found


def resembles_tracked(key):
    words = set(key.split())
    return any(len(words & set(key_of(t).split())) / len(words | set(key_of(t).split())) >= MIN_WORD_OVERLAP
               for t in TRACKED)


def unfamiliar(questionnaires, known, is_tracked):
    """Prompts worth reporting. questionnaires: (url, departments, text) for each open one.
    is_tracked(sentence) says whether the tracker's own patterns already count it."""
    seen = {}
    for url, departments, text in questionnaires:
        has_lead_in = bool(Q5_LEAD_IN.search(text))
        for key, sentence in prompts(text).items():
            if key in known:
                continue
            if has_lead_in and Q5_SECOND_SENTENCE.search(sentence):
                continue
            hit = seen.setdefault(key, {'prompt': sentence, 'example_url': url,
                                        'departments': set(), 'questionnaires': 0})
            hit['departments'] |= set(departments)
            hit['questionnaires'] += 1
    found = {}
    for key, hit in seen.items():
        if resembles_tracked(key) and not is_tracked(hit['prompt']):
            rule = 'rewording'
        elif len(hit['departments']) >= MIN_DEPARTMENTS and hit['questionnaires'] >= MIN_QUESTIONNAIRES:
            rule = 'spreading'
        else:
            continue
        found[key] = {**hit, 'rule': rule, 'departments': len(hit['departments'])}
    return found


def report(found, report_path, today):
    """Record prompts not reported before and return today's warning lines."""
    rows = []
    if report_path.exists():
        with open(report_path, newline='', encoding='utf-8') as f:
            rows = list(csv.DictReader(f))
    reported = {key_of(r['prompt']) for r in rows}
    new = [{'first_reported': today, **{c: hit[c] for c in REPORT_COLUMNS[1:]}}
           for key, hit in sorted(found.items()) if key not in reported]
    if new:
        with open(report_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=REPORT_COLUMNS)
            writer.writeheader()
            writer.writerows(rows + new)
    # A second run on the same day must show the same warnings as the first.
    lead = {'spreading': 'A question not seen before is spreading', 'rewording': 'Possible new rewording'}
    return [f"{lead[r['rule']]} ({int(r['questionnaires']):,} open questionnaires, {r['departments']} "
            f"department(s)): \"{r['prompt']}\" Example: {r['example_url']}"
            for r in rows + new if r['first_reported'] == today]


def check(status, departments_by_posting, is_tracked, report_path, today):
    """Run on the daily refresh's status table (one row per open questionnaire)."""
    texts = questionnaire_store.read_many(f for f in status['text_file'] if f)

    def open_questionnaires():
        for row in status.to_dict('records'):
            if row['text_file'] not in texts:
                continue
            departments = {departments_by_posting[cn] for cn in str(row['usajobs_control_numbers']).split(';')
                           if cn in departments_by_posting}
            yield row['questionnaire_url'], departments, texts[row['text_file']]

    known = set(KNOWN_PROMPTS.read_text(encoding='utf-8').splitlines())
    return report(unfamiliar(open_questionnaires(), known, is_tracked), report_path, today)


def seed():
    keys = set()
    for folder in (HERE / 'raw_questionnaires', HERE / 'questionnaire_rechecks'):
        for _, text in questionnaire_store.texts(folder, recursive=True):
            keys |= set(prompts(text))
    KNOWN_PROMPTS.write_text(''.join(k + '\n' for k in sorted(keys)), encoding='utf-8')
    print(f'{len(keys):,} prompts written to {KNOWN_PROMPTS.name}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--seed', action='store_true', required=True)
    parser.parse_args()
    seed()
