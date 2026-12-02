# Contributing

There are multiple ways to contribute to this project. As always, you must adhere to this project's [Code of Conduct](./CODE_OF_CONDUCT.md).

## Bug reports, feature requests, and other issues

If you are having a problem with this project, adding an issue in the Issue Queue will be very helpful. Make sure to give as much information as possible to ensure that the issue can be addressed.

## Documentation contributions

The README says what the project is, and [HANDOFF.md](./HANDOFF.md) says how it runs and why. If you change how something works, update HANDOFF in the same pull request.

## Code contributions

To contribute code to this project, the general process is the following:

- (optional) Fork this project if you don't have access to push to this repo directly.
- Make a branch that starts with `feature/`, `bugfix/`, or `maintenance/`.
- Do your development.
- Push your branch and make a Pull Request.

### Developing

#### Setup

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
playwright install chromium
git lfs install && git lfs pull
```

See the README for the `USAJOBS_API_TOKEN` (only needed to collect current postings) and
[HANDOFF.md](./HANDOFF.md) for how the daily pipeline fits together.

#### Updates

After pulling, rerun `pip install -r requirements.txt` and `git lfs pull`.

#### Code styles and linting

Spacing and line endings are set in `.editorconfig`; an EditorConfig plugin for your editor applies them. There is no linter configured.

#### Writing tests

Tests are plain Python scripts that exit non-zero on failure (no pytest). They sit next to
the code: `src/generate_site/test_*.py` and `src/generate_data/test_*.py`. Keep them
offline: mock the network (see `test_collect_data_units.py`). Add a test for any bug you
fix, using a real example of the bad input.

If you add a test, add it to `run_tests.sh`, and to the matching workflow if CI should
run it.

### Running tests

```bash
./run_tests.sh
```

Runs every offline test and leaves your working tree unchanged. Two tests rewrite a
tracked baseline file at the end of a run, which CI commits on purpose; the script
restores them.

Before changing `extract_questionnaires.py`, `refresh_open_questionnaires.py` or the
website JSON code, run it first and again afterwards. The daily pipeline publishes whatever
those produce.

For anything that could change what the site shows, also compare the build's output
before and after your change:

```bash
cd src/generate_site
python build_snapshot.py save before        # builds the site (about 2 minutes), keeps the outputs
# ...edit code...
python build_snapshot.py compare before     # rebuilds with the same inputs; prints every difference
```

`compare` exits 0 and prints IDENTICAL when nothing changed. A pure refactor should print
exactly that. A change that is meant to alter output shows up as a list of changed rows;
read them. It pins the mirror's close dates so they can't drift between the two runs, and
leaves your working tree as it found it. See the docstring in `build_snapshot.py` for what
it does and doesn't cover. It can't check `refresh_open_questionnaires.py`, which fetches live
pages; that has its own check with the same save/compare commands:

```bash
python refresh_snapshot.py save before      # about 30 seconds, needs the network; records real responses
# ...edit code...
python refresh_snapshot.py compare before   # offline; replays them with the date frozen, diffs every output file
```

The top of `refresh_snapshot.py` lists what the sample covers, the made-up failures it adds, and
what is not covered.

`extract_questionnaires.py` has the same pair (`python extract_snapshot.py save before` /
`compare before`); its docstring says what it covers.
