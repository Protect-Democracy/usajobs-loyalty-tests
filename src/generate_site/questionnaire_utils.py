"""Shared utilities for questionnaire processing"""
import json
import re
import time
from pathlib import Path

import requests


# Common paths
# Was RAW_QUESTIONNAIRES_DIR until 2026-12-17, when the texts moved from one .txt each into Parquet
# (questionnaire_store.py). Renamed so that code still globbing *.txt there stops with an
# ImportError; under the old name it would find no files and report that nobody asks the question.
RAW_TEXTS = Path('./raw_questionnaires')
QUESTIONNAIRE_LINKS_CSV = Path('./questionnaire_links.csv')
KNOWN_BAD_URLS_FILE = Path('./questionnaire_known_bad.txt')

USASTAFFING_API_URL = 'https://apply.usastaffing.gov/public/api/viewquestionnaire/{}'
BROWSER_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/124 Safari/537.36',
}


# Monster's federal hiring portal. On 2026-11-07 several agencies' sites
# (Treasury HR "hment", State, DOT, Architect of the Capitol, Library of
# Congress, Copyright Office, NIST academic programs, FCC, FDIC) moved from
# jobs.monstergovt.com to jobs.applygovt.net: the old address answers with a
# 307 to the new host and then an "Access Error" page, so 416 of 496 Monster
# questionnaires failed that day's re-check. GSA and CFTC still answer on the
# old host. A questionnaire keeps the URL it was first seen under (that is its
# identity in current_status.csv); only the fetch follows the move.
MONSTER_OLD_HOST = 'jobs.monstergovt.com'
MONSTER_NEW_HOST = 'jobs.applygovt.net'
MONSTER_HOSTS = (MONSTER_OLD_HOST, MONSTER_NEW_HOST)
_MONSTER_HOST_RE = r'jobs\.(?:monstergovt\.com|applygovt\.net)'


def is_monster_url(url):
    return any(h in url for h in MONSTER_HOSTS)


def monster_on_new_host(url):
    """The same Monster address on jobs.applygovt.net."""
    return url.replace(MONSTER_OLD_HOST, MONSTER_NEW_HOST)


def transform_monster_url(url):
    """Transform Monster dashboard URL to preview format, on the host it came from"""
    if is_monster_url(url) and '/ros/rosDashboard.hms' in url:
        # Handle both /ros/rosDashboard and /nga/ros/rosDashboard patterns
        match = re.search(r'https://(' + _MONSTER_HOST_RE + r')/([^/]+)/(?:nga/)?ros/rosDashboard\.hms\?O=(\d+)&J=(\d+)', url)
        if match:
            host, subdomain, org_id, job_num = match.groups()
            return f'https://{host}/{subdomain}/vacancy/previewVacancyQuestions.hms?orgId={org_id}&jnum={job_num}'
    elif is_monster_url(url) and '/rospost/' in url:
        match = re.search(r'https://(' + _MONSTER_HOST_RE + r')/([^/]+)/rospost/\?O=(\d+)&J=(\d+)', url)
        if match:
            host, subdomain, org_id, job_num = match.groups()
            return f'https://{host}/{subdomain}/vacancy/previewVacancyQuestions.hms?orgId={org_id}&jnum={job_num}'
    return url


def extract_questionnaire_id(url):
    """Extract questionnaire ID and prefix from URL"""
    if 'usastaffing.gov' in url:
        match = re.search(r'ViewQuestionnaire/(\d+)', url)
        file_id = match.group(1) if match else 'unknown'
        return 'usastaffing', file_id
    elif is_monster_url(url):
        # Try jnum first
        match = re.search(r'jnum=(\d+)', url)
        if not match:
            # Try J= format
            match = re.search(r'J=(\d+)', url)
        file_id = match.group(1) if match else str(hash(url))[:8]
        return 'monster', file_id
    elif 'jobs.faa.gov' in url:
        match = re.search(r'Preview/(\d+)', url)
        file_id = match.group(1) if match else 'unknown'
        return 'faa', file_id
    else:
        file_id = str(hash(url))[:8]
        return 'other', file_id


STRUCK_MARKER = '[struck-through text removed]'
_STRUCK_RE = re.compile(
    r'<(s|strike|del)\b[^>]*>.*?</\1\s*>'
    r'|<(\w+)\b[^>]*style\s*=\s*["\'][^"\']*line-through[^"\']*["\'][^>]*>.*?</\2\s*>',
    re.IGNORECASE | re.DOTALL)


def remove_struck_through(html_text):
    """Replace struck-through text (<s>, <strike>, <del>, or a line-through style) with
    STRUCK_MARKER, so a question an agency has struck out doesn't count as asked, while the
    stored text still shows something was struck. (2026-11-02: GSA's open postings show the
    old Loyalty Q wrapped in <s> after a "no longer used by GSA. Do not respond" notice.)"""
    return _STRUCK_RE.sub(f' {STRUCK_MARKER} ', html_text or '')


def _clean_questionnaire_text(s):
    return re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', ' ', remove_struck_through(s))).strip()


def questionnaire_json_to_text(raw):
    """Render USAStaffing's viewquestionnaire JSON as plain text, laid out like raw_questionnaires/*.txt.

    The JSON is what https://apply.usastaffing.gov/ViewQuestionnaire/<id> loads from
    /public/api/viewquestionnaire/<id> to draw itself.
    """
    d = json.loads(raw)
    lines = ['Position Title', _clean_questionnaire_text(d.get('positionTitle')),
             'Agency', _clean_questionnaire_text(d.get('agencyName')),
             'Announcement Number', _clean_questionnaire_text(d.get('announcementNumber')),
             'Open Period', _clean_questionnaire_text(d.get('openPeriod'))]
    for key in ('announcementSections', 'assessmentSections'):
        for section in d.get(key) or []:
            lines.append(_clean_questionnaire_text(section.get('sectionTitle') or section.get('sectionName')))
            for q in section.get('questions') or []:
                lines.append(f"{_clean_questionnaire_text(q.get('displayIdentifier'))}.")
                lines.append(_clean_questionnaire_text(q.get('text')))
                for a in q.get('answers') or []:
                    if a.get('text'):
                        lines.append(' ' + _clean_questionnaire_text(a['text']))
    return '\n'.join(lines) + '\n'


def fetch_usastaffing_questionnaire(url, attempts=3, timeout=30):
    """Fetch a USAStaffing questionnaire as text via the JSON its public page loads.

    Returns (text, invalid). text is None if the fetch failed. invalid is True
    when USAStaffing says the questionnaire doesn't exist (HTTP 400 "Vacancy ID
    is invalid", or 404), which retrying won't change.
    """
    raw, invalid = fetch_usastaffing_questionnaire_json(url, attempts, timeout)
    return (questionnaire_json_to_text(raw) if raw is not None else None), invalid


def fetch_usastaffing_questionnaire_json(url, attempts=3, timeout=30):
    """Like fetch_usastaffing_questionnaire, but returns (raw JSON text, invalid).
    The JSON includes the questionnaire's own USAJOBS controlNumber."""
    qid = url.rstrip('/').split('/')[-1]
    for attempt in range(attempts):
        try:
            resp = requests.get(USASTAFFING_API_URL.format(qid),
                                headers={**BROWSER_HEADERS, 'Accept': 'application/json'}, timeout=timeout)
        except requests.RequestException:
            time.sleep(2 * (attempt + 1))
            continue
        if resp.status_code == 200:
            return resp.text, False
        if resp.status_code in (400, 404):
            return None, True
        time.sleep(2 * (attempt + 1))
    return None, False


def get_questionnaire_filename(url):
    """Get the filename for a questionnaire based on URL"""
    prefix, file_id = extract_questionnaire_id(url)
    return f'{prefix}_{file_id}.txt'


def get_questionnaire_filepath(url):
    """The path of a questionnaire's first-scraped text, for questionnaire_store (it may be packed)"""
    return RAW_TEXTS / get_questionnaire_filename(url)


def questionnaire_exists(url):
    """Check if a questionnaire has already been scraped"""
    # Imported here because usastaffing-id-scan.yml uses this module without pyarrow or the store.
    import questionnaire_store
    return questionnaire_store.exists(get_questionnaire_filepath(url))


def infer_questionnaire_url_from_announcement(announcement_number):
    """Guess a USAStaffing ViewQuestionnaire URL from an announcement number.

    ~89% of USAStaffing announcement numbers embed the questionnaire ID as an
    8-digit token (e.g. '26-DC-12855055-AUSA' -> 12855055). Returns the guessed
    URL or None if no plausible token is found.
    """
    if not announcement_number:
        return None
    # Prefer 8-digit tokens (typical QID length); fall back to 7 or 9.
    for width in (8, 7, 9):
        match = re.search(rf'(?<!\d)(\d{{{width}}})(?!\d)', str(announcement_number))
        if match:
            return f'https://apply.usastaffing.gov/ViewQuestionnaire/{match.group(1)}'
    return None


# Matches literal and JSON-Unicode-escaped ViewQuestionnaire URLs in HTML.
_QID_IN_HTML_RE = re.compile(r'ViewQuestionnaire/(\d+)', re.IGNORECASE)


def discover_qid_from_usajobs_html(html):
    """Extract the first USAStaffing questionnaire QID from a USAJobs posting HTML.

    USAJobs postings that list a questionnaire embed the URL as
    `apply.usastaffing.gov/ViewQuestionnaire/<qid>`, sometimes JSON-escaped
    (\\u0022 etc.). Returns the QID string or None.
    """
    if not html:
        return None
    match = _QID_IN_HTML_RE.search(html)
    return match.group(1) if match else None


def questionnaire_text_matches_announcement(text, announcement_number):
    """Return True iff the scraped questionnaire text plausibly belongs to
    the given announcement number.

    USAStaffing questionnaires render the announcement in a header like
    `Announcement Number\n<ann> Opens in new window`. For inferred URLs
    (guessed from announcement or discovered via USAJobs HTML scraping)
    we verify the questionnaire we actually scraped really is the one for
    this posting, by checking that the source announcement string appears
    somewhere in the scraped text.

    Returns True on match, False on clear mismatch, and None if the check
    is not applicable (no announcement given, empty text, or Monster-style
    text with no announcement header).
    """
    if not announcement_number or not text:
        return None
    # Monster preview pages don't include an announcement header; skip the check.
    if 'Announcement Number' not in text:
        return None
    ann = str(announcement_number).strip()
    if not ann:
        return None
    return ann in text


def discover_qid_from_usajobs_posting(position_uri, session=None, timeout=15):
    """Fetch a USAJobs posting page and return a discovered QID, or None.

    Last-resort fallback for USAStaffing jobs whose announcement number
    does not embed the QID. Caller should rate-limit at the loop level.
    """
    if not position_uri:
        return None
    import requests
    headers = {'User-Agent': 'Mozilla/5.0 (compatible; questionnaire-tracker/1.0)'}
    get = session.get if session else requests.get
    try:
        resp = get(position_uri, headers=headers, timeout=timeout, allow_redirects=True)
    except Exception:
        return None
    if resp.status_code != 200:
        return None
    return discover_qid_from_usajobs_html(resp.text)


# Full-URL questionnaire patterns for agency-branded staffing portals that
# aren't apply.usastaffing.gov or Monster Government (e.g. the FAA hosts its
# own questionnaire preview pages at jobs.faa.gov rather than through
# USAStaffing). Add more entries here as other agency-specific portals are
# identified — each is tried in order against the raw USAJobs posting HTML.
_AGENCY_QUESTIONNAIRE_URL_PATTERNS = [
    re.compile(r'https://jobs\.faa\.gov/Preview/\d+'),
]


def discover_agency_questionnaire_url_from_html(html):
    """Find a non-USAStaffing, agency-branded questionnaire URL in USAJobs posting HTML.

    Returns the matched URL string, or None.
    """
    if not html:
        return None
    for pattern in _AGENCY_QUESTIONNAIRE_URL_PATTERNS:
        match = pattern.search(html)
        if match:
            return match.group(0)
    return None


def discover_questionnaire_url_from_usajobs_posting(position_uri, session=None, timeout=15):
    """Fetch a USAJobs posting page and return any discoverable questionnaire URL.

    Tries the USAStaffing QID pattern first, then known agency-branded portal
    patterns (see _AGENCY_QUESTIONNAIRE_URL_PATTERNS). Last-resort fallback for
    jobs whose announcement number doesn't embed a QID, or that apply through a
    staffing portal other than apply.usastaffing.gov. Caller should rate-limit
    at the loop level.
    """
    if not position_uri:
        return None
    import requests
    headers = {'User-Agent': 'Mozilla/5.0 (compatible; questionnaire-tracker/1.0)'}
    get = session.get if session else requests.get
    try:
        resp = get(position_uri, headers=headers, timeout=timeout, allow_redirects=True)
    except Exception:
        return None
    if resp.status_code != 200:
        return None
    qid = discover_qid_from_usajobs_html(resp.text)
    if qid:
        return f'https://apply.usastaffing.gov/ViewQuestionnaire/{qid}'
    return discover_agency_questionnaire_url_from_html(resp.text)



def announcement_number_guesses(announcement_number):
    """Every USAStaffing ViewQuestionnaire URL an announcement number could point to:
    each distinct 7-9 digit token, 8-digit ones first (e.g. 'DE-13101174-27-ALK' ->
    13101174). Most are wrong for a posting that doesn't use USAStaffing; callers
    verify each against the questionnaire's own control number."""
    tokens = re.findall(r'(?<!\d)(\d{7,9})(?!\d)', str(announcement_number or ''))
    tokens = sorted(dict.fromkeys(tokens), key=lambda t: len(t) != 8)
    return [f'https://apply.usastaffing.gov/ViewQuestionnaire/{t}' for t in tokens]


def questionnaire_links_for_posting(direct_links, mentions_questionnaire, uses_usastaffing, announcement_number,
                                    position_uri, fetch_usajobs_html=True, session=None, guess_any=False):
    """A posting's questionnaire links: the ones in its text, else a guess from its
    announcement number, else one found on its rendered USAJobs page.

    Why this exists, what each fallback is, and how guesses are verified: docs/HANDOFF.md,
    "How questionnaires that aren't linked get found". Read that before changing this.

    Returns (links, inferred_from_announcement, inferred_from_posting_html). Used both
    when a posting is first collected (extract_questionnaires.py) and in the daily
    refresh of every open posting (refresh_open_questionnaires.py), so the two agree.

    Fallback 1 is gated on uses_usastaffing because the guess only makes sense as an
    apply.usastaffing.gov URL. Fallback 2 isn't: that flag is False for jobs that apply
    through an agency-branded portal on another domain (e.g. FAA's jobs.faa.gov),
    which is the case it exists to catch.

    guess_any (the daily refresh, which verifies every guess, and sets it only for a
    posting whose Apply button goes to USAStaffing): a posting still without a link gets
    every number in its announcement number tried, whatever its flags say. USAJobs
    marks some USAStaffing postings as not using it, and many don't mention a
    questionnaire; on 2026-10-27, 82 open postings that apply through USAStaffing (1 with
    the Loyalty Q) had a questionnaire found only this way. It comes last so it can't stand in
    for a link on the posting's page (jobs.faa.gov announcement numbers have numbers too)."""
    links = list(direct_links)
    inferred_from_announcement = inferred_from_posting_html = False
    if not links and mentions_questionnaire and uses_usastaffing:
        guessed = infer_questionnaire_url_from_announcement(announcement_number)
        if guessed:
            links.append(guessed)
            inferred_from_announcement = True
    if not links and mentions_questionnaire and fetch_usajobs_html and isinstance(position_uri, str) and position_uri:
        discovered_url = discover_questionnaire_url_from_usajobs_posting(position_uri, session=session)
        if discovered_url:
            links.append(discovered_url)
            inferred_from_posting_html = True
    if not links and guess_any:
        links = announcement_number_guesses(announcement_number)
        inferred_from_announcement = bool(links)
    return links, inferred_from_announcement, inferred_from_posting_html

def is_blocked_portal(url):
    """True for a questionnaire that plain requests and headless browsers can't read:
    anything that isn't a USAStaffing or Monster questionnaire, e.g. jobs.faa.gov.
    Only a real Chrome window gets through (recheck_blocked_portals.py)."""
    return 'apply.usastaffing.gov/ViewQuestionnaire/' not in url and not is_monster_url(url)


def load_known_bad_urls(path=None):
    """Load the set of URLs previously confirmed to not exist."""
    path = Path(path) if path else KNOWN_BAD_URLS_FILE
    if not path.exists():
        return set()
    with open(path) as f:
        return {line.strip() for line in f if line.strip()}


def append_known_bad_url(url, path=None):
    """Append a URL to the known-bad list so we skip it on future runs."""
    path = Path(path) if path else KNOWN_BAD_URLS_FILE
    with open(path, 'a') as f:
        f.write(url + '\n')


def create_git_commit_message(new_count, scraped_count, failed_count, total_links, total_files):
    """Create standardized git commit message for questionnaire updates"""
    if new_count > 0:
        message = f"""Update questionnaires: {new_count:,} new links found, {scraped_count:,} scraped

- Extracted {new_count:,} new questionnaire links
- Scraped {scraped_count:,} questionnaire files  
- Failed to scrape: {failed_count} files
- Total questionnaire links: {total_links:,}
- Total scraped files: {total_files:,}"""
    else:
        message = f"""Update questionnaires: scraped {scraped_count} previously unscraped files

- No new questionnaire links found
- Scraped {scraped_count} previously unscraped questionnaires
- Failed to scrape: {failed_count} files
- Total questionnaire links: {total_links:,}
- Total scraped files: {total_files:,}"""
    
    # Add attribution footer
    message += """

🤖 Generated with [Claude Code](https://claude.ai/code)

Co-Authored-By: Claude <noreply@anthropic.com>"""
    
    return message