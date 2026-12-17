#!/usr/bin/env python3
"""
Run questionnaire analysis after update_current.py
"""
import subprocess
import sys
import json
import pandas as pd
from pathlib import Path
from questionnaire_utils import (
    transform_monster_url, extract_questionnaire_id, get_questionnaire_filepath,
    create_git_commit_message, QUESTIONNAIRE_LINKS_CSV, RAW_TEXTS
)
import questionnaire_store

# Check existing questionnaires before extraction
existing_csv = Path('questionnaire_links.csv')
existing_count = 0
if existing_csv.exists():
    existing_df = pd.read_csv(existing_csv)
    existing_count = len(existing_df)
    print(f"Existing questionnaire links: {existing_count:,}")

# Run extraction and scraping
print("\nExtracting and scraping questionnaires...")
# Don't capture output so we see progress in real-time
result = subprocess.run([
    sys.executable,
    'extract_questionnaires.py'
])

# Summarise the CSV even if the extraction step failed partway. This script never
# commits or pushes: in CI the workflow does that, and by hand you review and commit.
if existing_csv.exists():
    updated_df = pd.read_csv(existing_csv)
    updated_count = len(updated_df)
    new_count = updated_count - existing_count
    
    print(f"\n=== QUESTIONNAIRE EXTRACTION SUMMARY ===")
    print(f"Previous total: {existing_count:,}")
    print(f"Current total: {updated_count:,}")
    print(f"New questionnaires found: {new_count:,}")
    
    # Count scraped questionnaires
    if RAW_TEXTS.exists():
        print(f"Total scraped questionnaires: {len(questionnaire_store.names(RAW_TEXTS)):,}")

# Generate analysis data
print("\nGenerating analysis data...")
subprocess.run([sys.executable, 'generate_website_json.py'])

print("\nDone! Open src/public/index.html to view results.")

# Check if there are unscraped questionnaires in the CSV
unique_questionnaires_needed = set()
newly_found_scraped = 0

if existing_csv.exists():
    # Get existing questionnaire URLs from before this run
    existing_urls = set()
    if existing_count > 0:
        for _, row in existing_df.iterrows():
            existing_urls.add(row['questionnaire_url'])
    
    # Track which unique questionnaires we need
    for _, row in updated_df.iterrows():
        url = row['questionnaire_url']
        is_new = url not in existing_urls
        
        # Get the file path for this questionnaire
        txt_path = get_questionnaire_filepath(url)
        unique_questionnaires_needed.add(str(txt_path))
        if is_new and questionnaire_store.exists(txt_path):
            newly_found_scraped += 1
    
    # Count how many unique questionnaires we're missing
    unscraped_count = sum(1 for path in unique_questionnaires_needed if not questionnaire_store.exists(path))

print(f"Unique questionnaires still needed: {unscraped_count:,}")
print(f"Newly found links that were scraped: {newly_found_scraped:,}")
