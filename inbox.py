"""Executable model. Trusted caller supplies authenticated tenant and source."""
import hashlib
import os
import sqlite3
from contextlib import closing

SCHEMA = """
CREATE TABLE IF NOT EXISTS inbox(
  id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, source TEXT NOT NULL,
  event TEXT NOT NULL, digest BLOB NOT NULL, body BLOB NOT NULL,
  done INTEGER NOT NULL DEFAULT 0, UNIQUE(tenant,source,event));
CREATE INDEX IF NOT EXISTS ready ON inbox(id) WHERE done=0;
CREATE TABLE IF NOT EXISTS effects(
  id INTEGER PRIMARY KEY REFERENCES inbox(id), bytes INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS totals(
  tenant TEXT PRIMARY KEY, count INTEGER NOT NULL);
"""


def connect(path):
    db = sqlite3.connect(path, timeout=10)
    db.execute("PRAGMA synchronous=FULL")
    db.execute("PRAGMA foreign_keys=ON")
    return db


def init(path):
    with closing(connect(path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA)


def ingest(path, tenant, source, event, body, crash=False):
    if not all((tenant, source, event, body)):
        return 400
    if len(body) > 1048576:
        return 413
    key = tenant, source, event
    digest = hashlib.sha256(body).digest()
    with closing(connect(path)) as db, db:
        result = db.execute("""INSERT INTO inbox(tenant,source,event,digest,body)
            VALUES(?,?,?,?,?) ON CONFLICT(tenant,source,event) DO NOTHING""",
                            (*key, digest, body))
        if not result.rowcount:
            old, = db.execute("""SELECT digest FROM inbox WHERE
                tenant=? AND source=? AND event=?""", key).fetchone()
            return 200 if old == digest else 409
    if crash:
        os._exit(17)  # committed, response lost
    return 202


def process(path, crash=False, replay=None):
    with closing(connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("""SELECT id,tenant,length(body) FROM inbox
            WHERE done=0 ORDER BY id LIMIT 1""").fetchone() if replay is None else (
            db.execute("SELECT id,tenant,length(body) FROM inbox WHERE id=?",
                       (replay,)).fetchone())
        if row is None:
            return False
        uid, tenant, size = row
        inserted = db.execute("""INSERT INTO effects VALUES(?,?)
            ON CONFLICT(id) DO NOTHING""", (uid, size))
        if inserted.rowcount:
            db.execute("""INSERT INTO totals VALUES(?,1)
                ON CONFLICT(tenant) DO UPDATE SET count=count+1""", (tenant,))
        if crash:
            os._exit(18)  # interrupt transaction before checkpoint
        db.execute("UPDATE inbox SET done=1 WHERE id=?", (uid,))
    return True
