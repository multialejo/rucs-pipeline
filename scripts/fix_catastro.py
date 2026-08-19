"""One-off repair for the catastro_sri load anomalies.

1. dedupe  -> builds staging/repair.parquet with the canonical row per
              affected doc_id (most recent FECHA_ACTUALIZACION; tie-break:
              last occurrence in the file).
2. upsert  -> re-upserts the affected doc_ids into catastro_sri.
3. cleanup -> verifies cross-existence and deletes the misplaced docs
              from catastro_ruc.
4. verify  -> final counts and content sampling.
"""
import asyncio
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

import polars as pl
from google.cloud.firestore_v1.async_client import AsyncClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
DELTA = ROOT / "staging" / "delta.parquet"
REPAIR = ROOT / "staging" / "repair.parquet"
MISPLACED_BOUNDARY = 26_500
BATCH_SIZE = 500


def build_repair_parquet() -> pl.DataFrame:
    df = pl.read_parquet(DELTA).with_row_index("idx")
    total = len(df)

    duplicated = (
        df.group_by("doc_id")
        .agg(pl.len().alias("cnt"))
        .filter(pl.col("cnt") > 1)
        .select("doc_id")
    )
    n_dup_ids = len(duplicated)

    misplaced_only = (
        df.filter(pl.col("idx") < MISPLACED_BOUNDARY)
        .select("doc_id")
        .unique()
    )
    n_misplaced = len(misplaced_only)

    affected = pl.concat([duplicated, misplaced_only]).select("doc_id").unique().to_series()
    print(f"delta rows: {total:,}; duplicated doc_ids: {n_dup_ids:,}; "
          f"doc_ids with rows in misplaced range: {n_misplaced:,}; "
          f"affected (to repair): {len(affected):,}", flush=True)

    canonical = (
        df.sort(["FECHA_ACTUALIZACION", "idx"], descending=[True, True], nulls_last=True)
        .group_by("doc_id", maintain_order=True)
        .first()
        .drop("idx")
    )
    print(f"canonical rows (unique doc_ids): {len(canonical):,}", flush=True)

    repair = canonical.filter(pl.col("doc_id").is_in(affected))
    repair.write_parquet(REPAIR, row_group_size=BATCH_SIZE)
    print(f"repair.parquet written: {len(repair):,} records -> {REPAIR}", flush=True)
    return repair


async def upsert_repair(concurrency: int = 2):
    from etl.load import load_to_firestore_from_parquet

    await load_to_firestore_from_parquet(
        str(REPAIR),
        "catastro_sri",
        reset_checkpoint=False,
        checkpoint_db=str(ROOT / "staging" / "checkpoints.db"),
        clear_checkpoints=True,
        max_concurrency=concurrency,
    )


async def cleanup_catastro_ruc():
    db = AsyncClient()
    col_ruc = db.collection("catastro_ruc")
    col_sri = db.collection("catastro_sri")

    ids = [d.id async for d in col_ruc.list_documents()]
    print(f"catastro_ruc docs found: {len(ids):,}", flush=True)
    if not ids:
        db.close()
        return

    missing = []
    for i in range(0, len(ids), BATCH_SIZE):
        chunk = ids[i:i + BATCH_SIZE]
        refs = [col_sri.document(did) for did in chunk]
        snapshots = [s async for s in db.get_all(refs)]
        for did, snap in zip(chunk, snapshots):
            if not snap.exists:
                missing.append(did)
    if missing:
        print(f"ABORT: {len(missing):,} doc_ids of catastro_ruc are missing in "
              f"catastro_sri; nothing deleted. Examples: {missing[:5]}", flush=True)
        db.close()
        sys.exit(1)

    deleted = 0
    for i in range(0, len(ids), BATCH_SIZE):
        chunk = ids[i:i + BATCH_SIZE]
        batch = db.batch()
        for did in chunk:
            batch.delete(col_ruc.document(did))
        await batch.commit()
        deleted += len(chunk)
        print(f"deleted {deleted:,}/{len(ids):,}", flush=True)
    db.close()
    print("catastro_ruc cleanup done.", flush=True)


async def verify():
    import polars as pl

    db = AsyncClient()
    for coll in ("catastro_sri", "catastro_ruc"):
        res = await db.collection(coll).count().get()
        print(f"{coll}: {res[0][0].value:,} docs", flush=True)

    canonical = (
        pl.read_parquet(DELTA)
        .with_row_index("idx")
        .sort(["FECHA_ACTUALIZACION", "idx"], descending=[True, True], nulls_last=True)
        .group_by("doc_id", maintain_order=True)
        .first()
        .drop("idx")
    )
    repair_ids = pl.read_parquet(REPAIR).select("doc_id").to_series().to_list()
    import random

    random.seed(42)
    sample = random.sample(repair_ids, min(15, len(repair_ids)))
    bad = 0
    for did in sample:
        doc = await db.collection("catastro_sri").document(did).get()
        if not doc.exists:
            print("MISSING", did); bad += 1; continue
        expected = canonical.filter(pl.col("doc_id") == did).to_dicts()[0]
        expected.pop("doc_id")
        d = doc.to_dict()
        diffs = [k for k in expected if d.get(k) != expected[k]]
        if diffs:
            bad += 1
            print("DIFF", did, diffs[:6])
    print(f"sample={len(sample)} issues={bad}", flush=True)
    db.close()


if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else "all"
    if step in ("dedupe", "all"):
        build_repair_parquet()
    if step in ("upsert", "all"):
        asyncio.run(upsert_repair())
    if step in ("cleanup", "all"):
        asyncio.run(cleanup_catastro_ruc())
    if step in ("verify", "all"):
        asyncio.run(verify())