import hashlib
import json
import logging
import os
import re
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg2
from psycopg2.extras import Json, execute_values


root = Path(__file__).resolve().parents[1]
log = logging.getLogger(__name__)


def sql(name):
    return (root / "sql" / f"{name}.sql").read_text(encoding="utf-8")


def extract(batch):
    if not re.fullmatch(r"[a-z0-9_-]+", batch):
        raise ValueError(f"Invalid batch_id: {batch}")
    data = (root / "sample_data" / f"{batch}.json").read_bytes()
    sha = hashlib.sha256(data).hexdigest()
    features = json.loads(data)["features"]
    with psycopg2.connect("") as db, db.cursor() as cur:
        cur.execute(sql("init"))
        cur.execute("""
            insert into stg.batches (batch_id, sha256) values (%s, %s)
            on conflict do nothing returning batch_id
        """, (batch, sha))
        new = cur.fetchone()
        if new:
            execute_values(cur, "insert into stg.features values %s",
                           [(batch, i, Json(f)) for i, f in enumerate(features, 1)])
        else:
            cur.execute("select sha256 from stg.batches where batch_id = %s", (batch,))
            if cur.fetchone()[0] != sha:
                raise ValueError(f"File changed for batch {batch}")
    log.info("batch=%s raw_rows=%s sha256=%s new=%s", batch, len(features), sha, bool(new))


def transform():
    path = str(root / "dbt")
    with TemporaryDirectory() as tmp:
        env = dict(os.environ, DBT_TARGET_PATH=f"{tmp}/target", DBT_LOG_PATH=f"{tmp}/logs",
                   DBT_SEND_ANONYMOUS_USAGE_STATS="false", DBT_USE_COLORS="false")
        subprocess.run([os.environ.get("DBT_BIN", "dbt"), "run", "--project-dir", path,
                        "--profiles-dir", path], env=env, check=True)


def quality(batch):
    with psycopg2.connect("") as db, db.cursor() as cur:
        cur.execute(sql("quality"), {"batch": batch})
        rows, dup, missing, invalid = cur.fetchone()
    msg = f"batch={batch} rows={rows} duplicate_keys={dup} missing_fields={missing} invalid_values={invalid}"
    log.info(msg)
    if not rows or dup or missing or invalid:
        raise ValueError(msg)


def load(batch):
    args = {"batch": batch}
    with psycopg2.connect("") as db, db.cursor() as cur:
        cur.execute("lock table seismo.applied_batches in exclusive mode")
        cur.execute("select 1 from seismo.applied_batches where batch_id = %(batch)s", args)
        if cur.fetchone():
            log.info("batch=%s already applied, skipped", batch)
            return
        cur.execute(sql("conflicts"), args)
        conflict = cur.fetchone()
        if conflict:
            raise ValueError(f"Conflicting data for revision {conflict}")
        cur.execute(sql("load"), args)
        n = cur.rowcount
        cur.execute("insert into seismo.applied_batches (batch_id) values (%(batch)s)", args)
    log.info("batch=%s added_versions=%s", batch, n)
