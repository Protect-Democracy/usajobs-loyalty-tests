#!/usr/bin/env python3
"""Tests for questionnaire_store.py: a text must come back exactly as saved, before and after packing."""
import os
import subprocess
import sys
import tempfile
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

import questionnaire_store as store

HERE = Path(__file__).resolve().parent

# Bytes a careless round trip changes: line endings, trailing space, accents, curly quotes, a BOM, nothing at all.
TEXTS = {
    'usastaffing_1.txt': b'Position Title\nAnalyst\n',
    'usastaffing_2.txt': b'line one\r\nline two\r\rold mac\n\n  ',
    'monster_3.txt': 'the President’s “priorities” café \U0001f1fa\U0001f1f8'.encode(),
    'faa_4.txt': b'',
    'other_5.txt': b'\xef\xbb\xbfstarts with a byte order mark, no final newline',
    'temp_backup/usastaffing_1.txt': b'same name, other folder\n',
    '2026-11-02/usastaffing_1.txt': b'first copy that day\n',
    '2026-11-02/usastaffing_1_154501.txt': b'second copy that day\n',
}


def fill(folder, files):
    for name, content in files.items():
        path = Path(folder) / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)


def raises(kind, f, *args):
    try:
        f(*args)
    except kind:
        return True
    return False


def test_same_before_and_after_packing():
    with tempfile.TemporaryDirectory() as d:
        fill(d, TEXTS)
        plain = {n: open(Path(d) / n, encoding='utf-8').read() for n in TEXTS}

        def check():
            assert store.names(d, recursive=True) == sorted(TEXTS)
            assert store.names(d) == sorted(n for n in TEXTS if '/' not in n)
            assert store.subfolders(d) == ['2026-11-02', 'temp_backup']
            for name, content in TEXTS.items():
                path = Path(d) / name
                assert store.exists(path)
                assert store.read_bytes(path) == content, name
                assert store.read_text(path) == plain[name], name
            assert dict(store.texts(d, recursive=True)) == plain
            assert dict(store.texts(d)) == {n: t for n, t in plain.items() if '/' not in n}
            paths = [f'{d}/{n}' for n in TEXTS]
            assert store.read_many(paths + [f'{d}/no_such.txt']) == {f'{d}/{n}': plain[n] for n in TEXTS}
            assert not store.exists(f'{d}/no_such.txt')
            assert raises(FileNotFoundError, store.read_text, f'{d}/no_such.txt')

        check()
        assert store.pack(d) == (len(TEXTS), 0, [])
        assert not list(Path(d).rglob('*.txt')) and not (Path(d) / '2026-11-02').exists()
        check()
        assert store.pack(d) == (0, 0, []), 'packing twice must do nothing'
        check()


def test_packs_only_add():
    with tempfile.TemporaryDirectory() as d:
        fill(d, {'a_1.txt': b'one\n'})
        store.pack(d, datetime(2026, 12, 17))
        first, = (Path(d) / 'packed').iterdir()
        before = first.read_bytes()
        store.write_text(f'{d}/a_2.txt', 'two\n')
        assert store.read_text(f'{d}/a_2.txt') == 'two\n', 'readable before it is packed'
        store.pack(d, datetime(2026, 12, 18))
        assert len(list((Path(d) / 'packed').iterdir())) == 2 and first.read_bytes() == before
        assert dict(store.texts(d)) == {'a_1.txt': 'one\n', 'a_2.txt': 'two\n'}


def test_a_saved_text_is_never_replaced_or_deleted():
    with tempfile.TemporaryDirectory() as d:
        fill(d, {'a_1.txt': b'as first asked\n'})
        store.pack(d, datetime(2026, 12, 17))
        fill(d, {'a_1.txt': b'as first asked\n'})
        assert store.pack(d, datetime(2026, 12, 18)) == (0, 1, [])      # an identical copy just goes
        fill(d, {'a_1.txt': b'edited\n', 'a_2.txt': b'new\n'})
        assert store.pack(d, datetime(2026, 12, 19)) == (1, 0, ['a_1.txt'])
        assert (Path(d) / 'a_1.txt').read_bytes() == b'edited\n', 'a conflict is left for a person'
        store.discard(f'{d}/a_1.txt')
        assert store.read_text(f'{d}/a_1.txt') == 'as first asked\n'
        assert raises(ValueError, store.discard, f'{d}/a_1.txt')


def test_corrections_keep_both_and_read_the_latest():
    name = 'inferred_link_corrections/usastaffing_1.txt'
    with tempfile.TemporaryDirectory() as d:
        for day, content in ((17, b'old\n'), (18, b'new\n')):
            fill(d, {name: content})
            assert store.pack(d, datetime(2026, 12, day)) == (1, 0, [])
        assert store.read_text(f'{d}/{name}') == 'new\n'
        assert list(store.texts(d, recursive=True)) == [(name, 'new\n')]
        assert sum(pq.read_metadata(p).num_rows for p in (Path(d) / 'packed').iterdir()) == 2


def test_nothing_is_deleted_unless_it_reads_back():
    with tempfile.TemporaryDirectory() as d:
        fill(d, {'a_1.txt': b'one\n'})
        real = store.pq.read_table
        store.pq.read_table = lambda *a, **k: real(*a, **k).slice(0, 0)
        try:
            assert raises(RuntimeError, store.pack, d)
        finally:
            store.pq.read_table = real
        fill(d, {'bad.txt': b'\xff not UTF-8'})
        assert raises(UnicodeDecodeError, store.pack, d)
        assert sorted(p.name for p in Path(d).glob('*.txt')) == ['a_1.txt', 'bad.txt']
        assert not list((Path(d) / 'packed').iterdir())


def test_verify_against_git():
    with tempfile.TemporaryDirectory() as d:
        git = lambda *a: subprocess.run(['git', '-c', 'user.name=t', '-c', 'user.email=t@t', *a], cwd=d, check=True,
                                        capture_output=True)
        fill(d, {f'texts/{n}': c for n, c in TEXTS.items()})
        git('init', '-q'); git('add', '.'); git('commit', '-qm', 'x')
        here = os.getcwd()
        os.chdir(d)
        try:
            store.pack('texts')
            assert store.verify('texts', 'HEAD') == (len(TEXTS), [], [])
            # A changed text, a lost one, and one the commit didn't have.
            p, = Path('texts/packed').iterdir()
            rows = [(n, t.encode()) for n, t in zip(*pq.read_table(p).to_pydict().values())]
            rows = [(n, b'changed' if n == 'usastaffing_1.txt' else t) for n, t in rows if n != 'faa_4.txt']
            store._write_pack(p, rows + [('extra.txt', b'')])
            store.forget()
            checked, problems, extra = store.verify('texts', 'HEAD')
            assert sorted(problems) == ['differs: usastaffing_1.txt', 'missing: faa_4.txt'] and extra == ['extra.txt']
        finally:
            os.chdir(here)


def test_the_id_scan_runs_without_the_store():
    """usastaffing-id-scan.yml checks out only two scripts and installs no pyarrow."""
    code = ("import sys; sys.modules['pyarrow'] = sys.modules['questionnaire_store'] = None; "
            "import questionnaire_utils, scan_usastaffing_ids")
    subprocess.run([sys.executable, '-c', code], cwd=HERE, check=True)


def test_the_real_texts():
    """The checkout's own packed files: readable, checksums intact, names that fit the folder."""
    for folder in store.FOLDERS:
        seen = 0
        for p in sorted((HERE / folder / 'packed').glob('*.parquet')):
            assert p.stat().st_size < 50_000_000, f'{p} is over the size GitHub warns about'
            f = pq.ParquetFile(p, page_checksum_verification=True)
            assert f.schema_arrow.names == ['name', 'text']
            for g in range(f.num_row_groups):
                for name in f.read_row_group(g)['name'].to_pylist():
                    assert name.endswith('.txt') and not name.startswith(('/', 'packed/')), name
                    seen += 1
        assert seen, f'no packed texts in {folder}'


if __name__ == '__main__':
    for name, test in list(globals().items()):
        if name.startswith('test_'):
            test()
            print(f'ok  {name}')
    print('All questionnaire store tests passed')
    sys.exit(0)
