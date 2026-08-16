import os
import asyncio
import sqlite3
from pathlib import Path
import polars as pl
from google.cloud.firestore_v1.async_client import AsyncClient

BATCH_SIZE = 500
MAX_CONCURRENCY = 20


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
                await batch.commit()
                checkpoint_mgr.mark_chunk_completed(chunk_id)
                return
            except Exception as e:
                if attempt == 4:
                    print(f"\n[ERROR] Critical failure on chunk {chunk_id}: {e}")
                    raise e
                await asyncio.sleep(2 ** attempt)


async def load_to_firestore(df_delta: pl.DataFrame, collection_name: str = "catastro_sri", reset_checkpoint: bool = False):
    emulator_host = os.getenv("FIRESTORE_EMULATOR_HOST")
    if emulator_host:
        print(f"Emulator mode detected: connecting to {emulator_host}")
    else:
        print("Production mode detected: connecting to GCP Firestore")

    # In production, GOOGLE_APPLICATION_CREDENTIALS must point to a service
    # account JSON key with Firestore write access. AsyncClient() picks it
    # up automatically; when FIRESTORE_EMULATOR_HOST is set, credentials
    # are bypassed entirely.
    db = AsyncClient()
    semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
    checkpoint_mgr = CheckpointManager()

    if reset_checkpoint:
        checkpoint_mgr.clear()

    total_chunks = (len(df_delta) // BATCH_SIZE) + (1 if len(df_delta) % BATCH_SIZE != 0 else 0)
    print(f"Starting load of {len(df_delta):,} records in {total_chunks:,} batches...")

    tasks = []
    skipped_chunks = 0

    for chunk_id, chunk_df in enumerate(df_delta.iter_slices(n_rows=BATCH_SIZE)):
        if checkpoint_mgr.is_chunk_completed(chunk_id):
            skipped_chunks += 1
            continue

        chunk_dicts = chunk_df.to_dicts()
        task = asyncio.create_task(
            _commit_batch(db, collection_name, chunk_dicts, chunk_id, checkpoint_mgr, semaphore)
        )
        tasks.append(task)

        if len(tasks) >= 100:
            await asyncio.gather(*tasks)
            tasks.clear()
            completed = skipped_chunks + chunk_id + 1
            print(f"Progress: {completed}/{total_chunks} batches synced...")

    if tasks:
        await asyncio.gather(*tasks)

    print("Load completed successfully!")
    checkpoint_mgr.clear()
