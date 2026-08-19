import os
import asyncio
import sqlite3
from pathlib import Path
import polars as pl
import pyarrow.parquet as pq
from google.cloud.firestore_v1.async_client import AsyncClient

BATCH_SIZE = 500
MAX_CONCURRENCY = 20
COMMIT_TIMEOUT = 300


class CheckpointManager:
    """Tracks completed batches in a local SQLite database."""

    def __init__(self, db_path: str = "staging/checkpoints.db"):
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(db_path)
        self._init_db()

    def _init_db(self):
        with self.conn:
            self.conn.execute("""
                CREATE TABLE IF NOT EXISTS completed_chunks (
                    chunk_id INTEGER PRIMARY KEY
                )
            """)

    def is_chunk_completed(self, chunk_id: int) -> bool:
        cursor = self.conn.cursor()
        cursor.execute("SELECT 1 FROM completed_chunks WHERE chunk_id = ?", (chunk_id,))
        return cursor.fetchone() is not None

    def mark_chunk_completed(self, chunk_id: int):
        with self.conn:
            self.conn.execute("INSERT OR IGNORE INTO completed_chunks (chunk_id) VALUES (?)", (chunk_id,))

    def clear(self):
        """Clears checkpoints on restart or successful completion."""
        with self.conn:
            self.conn.execute("DELETE FROM completed_chunks")


async def _commit_batch(
    db: AsyncClient,
    collection: str,
    chunk: list[dict],
    chunk_id: int,
    checkpoint_mgr: CheckpointManager,
    semaphore: asyncio.Semaphore,
    timeout: int = COMMIT_TIMEOUT,
):
    async with semaphore:
        batch = db.batch()
        col_ref = db.collection(collection)

        for record in chunk:
            doc_id = record.pop("doc_id")
            doc_ref = col_ref.document(doc_id)
            batch.set(doc_ref, record, merge=True)

        # Retry strategy with exponential backoff
        for attempt in range(5):
            try:
                await batch.commit(timeout=timeout)
                checkpoint_mgr.mark_chunk_completed(chunk_id)
                return
            except Exception as e:
                if attempt == 4:
                    print(f"\n[ERROR] Critical failure on chunk {chunk_id}: {e}", flush=True)
                    raise e
                await asyncio.sleep(2 ** attempt)


async def load_to_firestore(df_delta: pl.DataFrame, collection_name: str = "catastro_sri", reset_checkpoint: bool = False, checkpoint_db: str = "staging/checkpoints.db", clear_checkpoints: bool = True, max_concurrency: int | None = None):
    _print_mode()
    await _run_streaming_load(
        _in_memory_chunks(df_delta),
        total_records=len(df_delta),
        collection_name=collection_name,
        reset_checkpoint=reset_checkpoint,
        checkpoint_db=checkpoint_db,
        clear_checkpoints=clear_checkpoints,
        max_concurrency=max_concurrency,
    )


async def load_to_firestore_from_parquet(delta_path: str, collection_name: str = "catastro_sri", reset_checkpoint: bool = False, checkpoint_db: str = "staging/checkpoints.db", clear_checkpoints: bool = True, max_concurrency: int | None = None):
    """Streams a persisted delta Parquet file into Firestore in chunks.

    Keeps the full delta off RAM during the load: only one batch of
    ``BATCH_SIZE`` records is materialized at a time from disk, so the
    resident footprint of the load phase drops from the whole DataFrame
    to a single chunk. Checkpoints and retry logic are shared with the
    in-memory loader.

    ``checkpoint_db`` lets callers point at a specific SQLite file (e.g.
    honouring a custom ``--staging-dir``). ``clear_checkpoints`` may be
    disabled so the caller clears checkpoints only after it has updated
    ``previous_catastro.parquet``, closing the window in which a crash
    between the two steps would force a full re-load on retry.

    ``max_concurrency`` caps how many 500-write batch commits run in
    parallel; keep it low (1-2) when Firestore reports 429 quota
    exceeded so the sustained write rate stays under the project's
    quota instead of crashing in bursts.
    """
    _print_mode()
    total_records = pq.ParquetFile(delta_path).metadata.num_rows
    await _run_streaming_load(
        _parquet_chunks(delta_path),
        total_records=total_records,
        collection_name=collection_name,
        reset_checkpoint=reset_checkpoint,
        checkpoint_db=checkpoint_db,
        clear_checkpoints=clear_checkpoints,
        max_concurrency=max_concurrency,
    )


def _print_mode():
    emulator_host = os.getenv("FIRESTORE_EMULATOR_HOST")
    if emulator_host:
        print(f"Emulator mode detected: connecting to {emulator_host}")
    else:
        print("Production mode detected: connecting to GCP Firestore")


def _in_memory_chunks(df_delta: pl.DataFrame):
    for chunk_id, chunk_df in enumerate(df_delta.iter_slices(n_rows=BATCH_SIZE)):
        yield chunk_id, chunk_df.to_dicts()


def _parquet_chunks(delta_path: str):
    parquet_file = pq.ParquetFile(delta_path)
    for chunk_id, batch in enumerate(parquet_file.iter_batches(batch_size=BATCH_SIZE)):
        yield chunk_id, batch.to_pylist()


async def _run_streaming_load(
    chunk_iter,
    total_records: int,
    collection_name: str,
    reset_checkpoint: bool,
    checkpoint_db: str = "staging/checkpoints.db",
    clear_checkpoints: bool = True,
    max_concurrency: int | None = None,
):
    db = AsyncClient()
    semaphore = asyncio.Semaphore(max_concurrency or MAX_CONCURRENCY)
    checkpoint_mgr = CheckpointManager(checkpoint_db)

    if reset_checkpoint:
        checkpoint_mgr.clear()

    total_chunks = (total_records // BATCH_SIZE) + (1 if total_records % BATCH_SIZE != 0 else 0)
    print(f"Starting load of {total_records:,} records in {total_chunks:,} batches...", flush=True)

    tasks = []
    skipped_chunks = 0

    for chunk_id, chunk_dicts in chunk_iter:
        if checkpoint_mgr.is_chunk_completed(chunk_id):
            skipped_chunks += 1
            continue

        task = asyncio.create_task(
            _commit_batch(db, collection_name, chunk_dicts, chunk_id, checkpoint_mgr, semaphore)
        )
        tasks.append(task)

        if len(tasks) >= 100:
            await asyncio.gather(*tasks)
            tasks.clear()
            completed = skipped_chunks + chunk_id + 1
            print(f"Progress: {completed}/{total_chunks} batches synced...", flush=True)

    if tasks:
        await asyncio.gather(*tasks)

    print("Load completed successfully!", flush=True)
    if clear_checkpoints:
        checkpoint_mgr.clear()
