#!/usr/bin/env python3
"""Online SQLite backup; restore only to a new, unused database path."""
import argparse
from contextlib import closing
import os
import re
from pathlib import Path
import sqlite3
import tempfile


def copy_database(source: Path, destination: Path):
    source, destination = source.resolve(), destination.absolute()
    if not source.is_file():
        raise FileNotFoundError(source)
    if any(os.path.lexists(str(destination) + suffix) for suffix in ('', '-wal', '-shm', '-journal', '.lock')):
        raise FileExistsError(f'Destination or sidecar already exists: {destination}')
    fd, temporary = tempfile.mkstemp(prefix='.hookflow-', dir=destination.parent)
    os.close(fd)
    try:
        with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True, timeout=5)) as src, closing(sqlite3.connect(temporary)) as dst:
            src.backup(dst, pages=64, sleep=0.1)
            dst.execute('PRAGMA journal_mode=DELETE')
            if dst.execute('PRAGMA integrity_check').fetchall() != [('ok',)]:
                raise RuntimeError('Backup integrity check failed')
            if dst.execute('PRAGMA foreign_key_check').fetchone() is not None:
                raise RuntimeError('Backup foreign key check failed')
        with open(temporary, 'rb') as f:
            os.fsync(f.fileno())
        # Atomic no-clobber publication, on the same filesystem.
        os.link(temporary, destination)
        dirfd = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
        try: os.fsync(dirfd)
        finally: os.close(dirfd)
    finally:
        for suffix in ('', '-wal', '-shm', '-journal'):
            try: os.unlink(temporary + suffix)
            except FileNotFoundError: pass


def rotate_backups(directory: Path, keep: int):
    """Delete only recognized regular backup files after a successful backup."""
    if not 1 <= keep <= 365:
        raise ValueError("keep must be between 1 and 365")
    pattern = re.compile(r"hookflow-\d{8}T\d{6}Z\.db")
    files = sorted((p for p in directory.iterdir()
                    if pattern.fullmatch(p.name) and not p.is_symlink()
                    and p.is_file()), key=lambda p: p.name, reverse=True)
    for p in files[keep:]:
        p.unlink()
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=['backup', 'restore-new'])
    parser.add_argument('source', type=Path)
    parser.add_argument('destination', type=Path)
    parser.add_argument('--keep', type=int, choices=range(1, 366))
    args = parser.parse_args()
    if args.keep is not None and args.operation != 'backup':
        parser.error('--keep requires backup')
    copy_database(args.source, args.destination)
    if args.keep is not None:
        rotate_backups(args.destination.parent, args.keep)
    print(f'Validated copy: {args.destination}')
