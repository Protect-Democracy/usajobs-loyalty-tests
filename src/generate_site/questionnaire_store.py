#!/usr/bin/env python3
"""Read and write questionnaire texts. Everything that touches them goes through here.

A text has a path, the same one it has always had (and the one in the text_file columns):

    raw_questionnaires/usastaffing_12855055.txt
    questionnaire_rechecks/2026-12-17/usastaffing_12855055.txt

but until 2026-12-17 each was its own file: 305,000 files, 5 GB, about 1,200 more a day. Now
a path is found in one of two places:

- packed: a row of a Parquet file in the folder's packed/ (raw_questionnaires/packed/*.parquet,
  questionnaire_rechecks/packed/*.parquet). Columns: name (the path inside the folder) and text
  (exactly the file's bytes, which are UTF-8).
- loose: an ordinary .txt file at that path. This is how a text is first written, so a run that is
  killed part way keeps what it had saved.

`pack` moves loose files into a new Parquet file and deletes them; the daily workflow runs it
before committing. A packed file is never rewritten: each pack adds one (about 1 MB a day), so git
stores each text once. Packing is safe to repeat, and a .txt that reaches main some other way
is picked up by the next day's pack.

    python questionnaire_store.py pack              # fold loose .txt files in (both folders)
    python questionnaire_store.py cat <path>        # print one text
    python questionnaire_store.py verify <commit>   # every .txt in that commit, against git's own hashes

To search the texts, without this module:

    duckdb -c "select name from 'raw_questionnaires/packed/*.parquet' where text ilike '%some wording%'"

Not in Git LFS, unlike the other Parquet files here (see .gitattributes): these never change, so
LFS would save nothing, and every workflow run would download them against its quota.
"""
import argparse
import hashlib
import io
import os
import subprocess
import sys
import threading
from collections import namedtuple
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

PACKED = 'packed'
FOLDERS = ('raw_questionnaires', 'questionnaire_rechecks')
SCHEMA = pa.schema([('name', pa.string()), ('text', pa.string())])
# Raw text per Parquet file: compresses about 30x, so ~15 MB (GitHub warns at 50 MB), and fits in
# memory on a small machine.
MAX_PACK_BYTES = 450_000_000
ROW_GROUP = 2000
# The one kind of text that is rewritten in place (check_inferred_link_owners.py). Both copies stay
# packed; the later pack's is the one read. Anything else is kept as first saved.
REWRITTEN = 'inferred_link_corrections/'

Location = namedtuple('Location', 'pack row_group row')
_lock = threading.RLock()
_indexes = {}       # folder -> (pack file names, {name: Location})
_last_group = {}    # (pack, row group) -> texts; only the latest, since one can be 30 MB


def _pack_files(folder):
    return sorted((Path(folder) / PACKED).glob('*.parquet'))


def _index(folder):
    """{name: Location} of every packed text in a folder."""
    folder = os.path.abspath(folder)
    with _lock:
        if folder not in _indexes:
            names = {}
            for pack in _pack_files(folder):        # oldest first, so a later copy wins
                f = pq.ParquetFile(pack)
                for g in range(f.num_row_groups):
                    for i, name in enumerate(f.read_row_group(g, columns=['name'])['name'].to_pylist()):
                        names[name] = Location(pack, g, i)
            _indexes[folder] = names
        return _indexes[folder]


def forget():
    """Drop what is cached, after packed files change on disk."""
    with _lock:
        _indexes.clear()
        _last_group.clear()


def _locate(path):
    """(folder, name) for a path: the nearest parent with a packed/, or (None, None)."""
    path = os.path.abspath(path)
    folder = os.path.dirname(path)
    while folder != os.path.dirname(folder):
        if folder in _indexes or os.path.isdir(os.path.join(folder, PACKED)):
            return folder, os.path.relpath(path, folder).replace(os.sep, '/')
        folder = os.path.dirname(folder)
    return None, None


def _packed_location(path):
    folder, name = _locate(path)
    return _index(folder).get(name) if folder else None


def _packed_text(location):
    key = location[:2]
    with _lock:
        if key not in _last_group:
            texts = pq.ParquetFile(location.pack).read_row_group(location.row_group, columns=['text'])['text']
            _last_group.clear()
            _last_group[key] = texts
        return _last_group[key][location.row].as_py()


def _as_read(text):
    """Line endings as open(path) gives them."""
    return io.StringIO(text, newline=None).read() if '\r' in text else text


def exists(path):
    return os.path.exists(path) or _packed_location(path) is not None


def read_bytes(path):
    """A text exactly as saved. FileNotFoundError if there is none."""
    if os.path.exists(path):
        return Path(path).read_bytes()
    location = _packed_location(path)
    if location is None:
        raise FileNotFoundError(f'No questionnaire text at {path}, loose or packed')
    return _packed_text(location).encode('utf-8')


def read_text(path):
    """What open(path, encoding='utf-8').read() gives for a .txt file."""
    return _as_read(read_bytes(path).decode('utf-8'))


def read_many(paths):
    """{path: text} for those that exist. Much faster than read_text one by one in any old order."""
    paths = list(dict.fromkeys(str(p) for p in paths))
    out, packed = {}, []
    for path in paths:
        if os.path.exists(path):
            out[path] = read_text(path)
        else:
            location = _packed_location(path)
            if location is not None:
                packed.append((location, path))
    for location, path in sorted(packed):
        out[path] = _as_read(_packed_text(location))
    return out


def write_text(path, text):
    """Save a text as a loose file, for `pack` to fold in."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')


def discard(path):
    """Delete a text saved earlier in this run. One already packed is never deleted."""
    if os.path.exists(path):
        os.unlink(path)
    elif exists(path):
        raise ValueError(f'{path} is already packed; packed texts are never deleted')


def loose_names(folder):
    """Names of the .txt files in a folder that aren't packed yet, at any depth."""
    folder = Path(folder)
    return sorted(p.relative_to(folder).as_posix() for p in folder.rglob('*.txt')
                  if p.is_file() and p.relative_to(folder).parts[0] != PACKED)


def names(folder, recursive=False):
    """Every text's name in a folder; only those directly in it unless recursive."""
    found = set(_index(folder)) | set(loose_names(folder))
    return sorted(n for n in found if recursive or '/' not in n)


def subfolders(folder):
    """Names of the folders directly inside a folder that hold texts."""
    loose = {d.name for d in Path(folder).iterdir() if d.is_dir() and d.name != PACKED}
    return sorted(loose | {n.split('/')[0] for n in _index(folder) if '/' in n})


def texts(folder, recursive=False):
    """(name, text) for every text in a folder, read one Parquet row group at a time."""
    index, loose = _index(folder), loose_names(folder)
    wanted = lambda n: recursive or '/' not in n
    skip = set(loose)
    for pack in _pack_files(os.path.abspath(folder)):
        f = pq.ParquetFile(pack)
        for g in range(f.num_row_groups):
            table = f.read_row_group(g)
            for i, name in enumerate(table['name'].to_pylist()):
                if wanted(name) and name not in skip and index[name] == (pack, g, i):
                    yield name, _as_read(table['text'][i].as_py())
    for name in loose:
        if wanted(name):
            yield name, read_text(Path(folder) / name)


def _write_pack(target, rows):
    """Write rows (name, bytes), read them back, and only then put the file in place."""
    target.parent.mkdir(exist_ok=True)
    tmp = target.with_suffix('.tmp')
    table = pa.table({'name': [n for n, _ in rows], 'text': [b.decode('utf-8') for _, b in rows]}, schema=SCHEMA)
    # Whole row groups as one page: questionnaires are mostly the same boilerplate, and
    # zstd only finds a repeat inside a page.
    pq.write_table(table, tmp, compression='zstd', compression_level=19, row_group_size=ROW_GROUP,
                   use_dictionary=False, data_page_size=1 << 25, write_batch_size=64, write_page_checksum=True)
    back = pq.read_table(tmp, page_checksum_verification=True)
    if [(n, t.encode('utf-8')) for n, t in zip(back['name'].to_pylist(), back['text'].to_pylist())] != rows:
        tmp.unlink()
        raise RuntimeError(f'{target} did not read back as written; nothing was deleted')
    os.replace(tmp, target)


def pack(folder, now=None):
    """Move a folder's loose .txt files into new Parquet files. Returns (packed, already packed, conflicts).

    A loose file whose name is already packed is deleted if the text is the same. If it differs
    it's a conflict, left alone and returned: a saved text is the record of what was asked that day.
    """
    folder = Path(folder)
    forget()
    stamp = f'{now or datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}'
    same, conflicts, batch, size, done, part = [], [], [], 0, 0, 0

    def flush():
        nonlocal batch, size, done, part
        if not batch:
            return
        target = folder / PACKED / f'{stamp}-{part:02d}.parquet'
        if target.exists():
            raise FileExistsError(target)
        _write_pack(target, batch)
        for name, _ in batch:
            (folder / name).unlink()
        done, part, batch, size = done + len(batch), part + 1, [], 0

    for name in loose_names(folder):
        content = (folder / name).read_bytes()
        content.decode('utf-8')     # raises, naming the byte, rather than packing a changed text
        location = _index(folder).get(name)
        if location is not None:
            if _packed_text(location).encode('utf-8') == content:
                same.append(name)
                continue
            if not name.startswith(REWRITTEN):
                conflicts.append(name)
                continue
        if size + len(content) > MAX_PACK_BYTES:
            flush()
        batch.append((name, content))
        size += len(content)
    flush()
    for name in same:
        (folder / name).unlink()
    for sub in sorted((d for d in folder.rglob('*') if d.is_dir()), reverse=True):
        if sub.name != PACKED and not any(sub.iterdir()):
            sub.rmdir()
    forget()
    return done, len(same), conflicts


def verify(folder, commit):
    """Check every .txt a commit had in this folder against what the store returns, by git's own
    blob hash (computed by git when it was committed, not from this checkout).
    Returns (checked, problems, names in the store that the commit didn't have)."""
    listing = subprocess.run(['git', 'ls-tree', '-r', '-z', commit, '--', f'{folder}/'],
                             capture_output=True, check=True).stdout.decode('utf-8')
    expected = {}
    for entry in filter(None, listing.split('\0')):
        meta, path = entry.split('\t', 1)
        if path.endswith('.txt'):
            expected[path[len(str(folder)) + 1:]] = meta.split()[2]
    index, problems = _index(folder), []
    have = set(names(folder, recursive=True))
    place = lambda n: (str(index[n].pack), index[n].row_group, index[n].row) if n in index else ('', 0, 0)
    for name in sorted(expected, key=place):
        if name not in have:
            problems.append(f'missing: {name}')
            continue
        content = read_bytes(Path(folder) / name)
        if hashlib.sha1(b'blob %d\0' % len(content) + content).hexdigest() != expected[name]:
            problems.append(f'differs: {name}')
    return len(expected), problems, sorted(have - set(expected))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('pack')
    sub.add_parser('cat').add_argument('path')
    sub.add_parser('verify').add_argument('commit')
    args = parser.parse_args()
    if args.command == 'cat':
        sys.stdout.write(read_text(args.path))
        return
    failed = False
    for folder in FOLDERS:
        if args.command == 'pack':
            packed, same, conflicts = pack(folder)
            print(f'{folder}: {packed:,} texts packed, {same:,} loose copies of packed texts deleted')
            for name in conflicts:
                print(f'  NOT PACKED: {folder}/{name} differs from the copy already packed', file=sys.stderr)
            failed |= bool(conflicts)
        else:
            checked, problems, extra = verify(folder, args.commit)
            print(f'{folder}: {checked:,} texts in {args.commit}, {len(problems):,} missing or different; '
                  f'{len(extra):,} more in the store than in that commit')
            for p in problems[:20]:
                print(f'  {p}', file=sys.stderr)
            failed |= bool(problems)
    sys.exit(1 if failed else 0)


if __name__ == '__main__':
    os.chdir(Path(__file__).resolve().parent)
    main()
