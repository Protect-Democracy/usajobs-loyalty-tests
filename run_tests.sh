#!/usr/bin/env bash
# Run every offline test, the way CI does, from the directories CI uses.
#
#   ./run_tests.sh
#
# Needs the packages in requirements.txt and the parquet files (git lfs pull).
# The tests are offline (the USAJobs API is mocked). The one exception is
# check_inferred_link_owners.py, a CI check rather than a test: it looks up any
# inferred USAStaffing questionnaire not already cached, which is usually none.
# It leaves the working tree as it found it: two of the
# tests rewrite a tracked baseline file for "the next run" (CI commits those;
# you don't want to), so this restores them afterwards.
#
# Not included, on purpose: src/generate_site/test_inference_fallback.py. It scrapes live
# USAStaffing pages with Chromium (into a temporary folder), and CI runs it only on manual
# dispatch.
set -u
cd "$(dirname "$0")"
PY="${PYTHON:-python3}"
BASELINES="src/generate_site/test_questionnaire_baseline.json src/generate_data/data_baseline.json"

if ! git diff --quiet -- $BASELINES; then
  echo "Baseline files already have uncommitted changes; commit or revert them first." >&2
  exit 2
fi

failed=()
run() {  # run <dir> <script>
  echo; echo "=== $1/$2"
  if (cd "$1" && "$PY" "$2"); then echo "--- ok: $2"; else failed+=("$1/$2"); echo "--- FAILED: $2"; fi
}

run src/generate_data test_collect_data_units.py
run src/generate_data test_data_integrity.py
run src/generate_site test_mirror_listings.py
run src/generate_site test_questionnaire_store.py
run src/generate_site test_extraction_units.py
run src/generate_site test_questionnaire_artifacts.py
run src/generate_site check_tracker_matches_email.py
run src/generate_site check_inferred_link_owners.py

git checkout -- $BASELINES

echo
if [ ${#failed[@]} -eq 0 ]; then echo "ALL PASSED"; else echo "FAILED: ${failed[*]}"; exit 1; fi
