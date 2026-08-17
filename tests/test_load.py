import asyncio
import sqlite3
from pathlib import Path
from uuid import uuid4

import polars as pl
import pytest
from google.cloud.firestore_v1.async_client import AsyncClient
from typer.testing import CliRunner

from etl import load as load_module
from etl.__main__ import app
from etl.load import BATCH_SIZE, CheckpointManager, load_to_firestore_from_parquet


def _delta_parquet(path: Path, n_rows: int) -> Path:
    """Builds a delta Parquet with deterministic, unique doc_ids."""
    df = pl.DataFrame({
        "doc_id": [f"{i:06d}_001" for i in range(n_rows)],
        "NUMERO_RUC": [str(i).zfill(13) for i in range(n_rows)],
        "NUMERO_ESTABLECIMIENTO": ["001"] * n_rows,
        "RAZON_SOCIAL": ["TEST"] * n_rows,
    })
    df.write_parquet(path, row_group_size=BATCH_SIZE)
    return path


def _expected_doc_ids(n_rows: int) -> set[str]:
    return {f"{i:06d}_001" for i in range(n_rows)}


def _emulator_doc_ids(collection: str) -> set[str]:
    async def _inner():
        db = AsyncClient()
        try:
            return {doc.id async for doc in db.collection(collection).stream()}
        finally:
            db.close()

    return asyncio.run(_inner())


def _cleanup_collection(collection: str):
    async def _inner():
        db = AsyncClient()
        try:
            col = db.collection(collection)
            ids = [doc.id async for doc in col.stream()]
            for i in range(0, len(ids), BATCH_SIZE):
                batch = db.batch()
                for doc_id in ids[i : i + BATCH_SIZE]:
                    batch.delete(col.document(doc_id))
                if ids[i : i + BATCH_SIZE]:
                    await batch.commit()
        finally:
            db.close()

    asyncio.run(_inner())


def _db_chunks(checkpoint_db: str) -> set[int]:
    conn = sqlite3.connect(checkpoint_db)
    try:
        return {row[0] for row in conn.execute("SELECT chunk_id FROM completed_chunks")}
    finally:
        conn.close()


def _crash_after(delta_path: Path, collection: str, checkpoint_db: str, crash_from: int):
    """Runs a load that "dies" from chunk ``crash_from`` onwards.

    Chunks below ``crash_from`` commit fully and get checkpointed before the
    crash fires (poll barrier), making the resulting checkpoint state
    deterministic: exactly chunks ``0..crash_from-1``.
    """
    original_commit = load_module._commit_batch
    original_concurrency = load_module.MAX_CONCURRENCY
    load_module.MAX_CONCURRENCY = 1

    async def crashing_commit(db, col, chunk, chunk_id, checkpoint_mgr, semaphore):
        if chunk_id >= crash_from:
            while not all(checkpoint_mgr.is_chunk_completed(c) for c in range(crash_from)):
                await asyncio.sleep(0.02)
            raise RuntimeError("simulated process death (OOM)")
        await original_commit(db, col, chunk, chunk_id, checkpoint_mgr, semaphore)

    load_module._commit_batch = crashing_commit
    try:
        with pytest.raises(RuntimeError, match="simulated process death"):
            asyncio.run(load_to_firestore_from_parquet(
                str(delta_path), collection, checkpoint_db=checkpoint_db,
            ))
    finally:
        load_module._commit_batch = original_commit
        load_module.MAX_CONCURRENCY = original_concurrency


# ---------------------------------------------------------------------------
# CheckpointManager unit tests (no emulator required)
# ---------------------------------------------------------------------------


def test_checkpoint_manager_mark_skip_and_clear(tmp_path):
    mgr = CheckpointManager(str(tmp_path / "checkpoints.db"))

    assert not mgr.is_chunk_completed(0)
    mgr.mark_chunk_completed(0)
    assert mgr.is_chunk_completed(0)
    mgr.mark_chunk_completed(0)  # INSERT OR IGNORE: idempotent
    assert mgr.is_chunk_completed(0)
    assert not mgr.is_chunk_completed(1)

    mgr.clear()
    assert not mgr.is_chunk_completed(0)


def test_checkpoint_manager_persists_across_instances(tmp_path):
    db_path = str(tmp_path / "checkpoints.db")
    CheckpointManager(db_path).mark_chunk_completed(7)

    # A new instance reading the same file must see the checkpoint:
    # the resume flow relies on this persistence across process restarts.
    assert CheckpointManager(db_path).is_chunk_completed(7)


# ---------------------------------------------------------------------------
# Resume / idempotency tests against the real Firestore emulator
# ---------------------------------------------------------------------------


def test_resume_after_crash_skips_completed_chunks(emulator_available, tmp_path, monkeypatch):
    """Core scenario: a process dying mid-load must resume without re-sending
    already-committed chunks, converging to the exact final state."""
    collection = f"catastro_test_{uuid4().hex[:8]}"
    checkpoint_db = str(tmp_path / "checkpoints.db")
    delta_path = _delta_parquet(tmp_path / "delta.parquet", n_rows=2500)  # 5 chunks

    try:
        # Run 1: chunks 0-1 commit and are checkpointed; the process "dies"
        # before chunk 2.
        _crash_after(delta_path, collection, checkpoint_db, crash_from=2)
        assert _db_chunks(checkpoint_db) == {0, 1}

        # Run 2: plain resume (unpatched). Only the missing chunks are sent.
        original_commit = load_module._commit_batch
        resumed_commits = []

        async def spy_commit(db, col, chunk, chunk_id, checkpoint_mgr, semaphore):
            resumed_commits.append(chunk_id)
            await original_commit(db, col, chunk, chunk_id, checkpoint_mgr, semaphore)

        monkeypatch.setattr(load_module, "_commit_batch", spy_commit)

        asyncio.run(load_to_firestore_from_parquet(
            str(delta_path), collection, checkpoint_db=checkpoint_db,
        ))

        # Only the chunks that never committed are sent again.
        assert set(resumed_commits) == {2, 3, 4}
        # Checkpoints are cleared once the load completes.
        assert _db_chunks(checkpoint_db) == set()

        # Final state is exact: no duplicates, no missing records.
        assert _emulator_doc_ids(collection) == _expected_doc_ids(2500)
    finally:
        _cleanup_collection(collection)


def test_fully_checkpointed_load_writes_nothing(emulator_available, tmp_path, monkeypatch):
    """A resume with every chunk already checkpointed must write zero docs."""
    collection = f"catastro_test_{uuid4().hex[:8]}"
    checkpoint_db = str(tmp_path / "checkpoints.db")
    delta_path = _delta_parquet(tmp_path / "delta.parquet", n_rows=1500)  # 3 chunks

    mgr = CheckpointManager(checkpoint_db)
    for chunk_id in range(3):
        mgr.mark_chunk_completed(chunk_id)

    original_commit = load_module._commit_batch
    commits = []

    async def spy_commit(db, col, chunk, chunk_id, checkpoint_mgr, semaphore):
        commits.append(chunk_id)
        await original_commit(db, col, chunk, chunk_id, checkpoint_mgr, semaphore)

    monkeypatch.setattr(load_module, "_commit_batch", spy_commit)

    try:
        asyncio.run(load_to_firestore_from_parquet(
            str(delta_path), collection, checkpoint_db=checkpoint_db,
        ))

        assert commits == []
        assert _db_chunks(checkpoint_db) == set()
        assert _emulator_doc_ids(collection) == set()
    finally:
        _cleanup_collection(collection)


# ---------------------------------------------------------------------------
# CLI --resume tests
# ---------------------------------------------------------------------------


def test_run_resume_errors_without_delta(tmp_path):
    runner = CliRunner()
    staging = tmp_path / "staging"
    staging.mkdir()

    result = runner.invoke(app, ["run", "--resume", "--staging-dir", str(staging)])
    assert result.exit_code != 0
    assert "delta.parquet" in result.output


def test_run_resume_rejects_reset_checkpoint(tmp_path):
    runner = CliRunner()
    staging = tmp_path / "staging"
    staging.mkdir()
    _delta_parquet(staging / "delta.parquet", n_rows=100)

    result = runner.invoke(
        app,
        ["run", "--resume", "--reset-checkpoint", "--staging-dir", str(staging)],
    )
    assert result.exit_code != 0
    assert "--reset-checkpoint" in result.output


def test_run_resume_completes_and_promotes_snapshot(emulator_available, tmp_path):
    """End-to-end: a load interrupted after chunk 0 is resumed via the CLI,
    fills the remaining chunks, and promotes the persisted snapshot."""
    runner = CliRunner()
    staging = tmp_path / "staging"
    staging.mkdir()
    collection = f"catastro_test_{uuid4().hex[:8]}"

    delta_path = _delta_parquet(staging / "delta.parquet", n_rows=1500)  # 3 chunks
    # current_catastro.parquet is written by the original `run` before loading,
    # so a resumed run can promote it to previous_catastro.parquet.
    pl.read_parquet(delta_path).write_parquet(staging / "current_catastro.parquet")
    checkpoint_db = str(staging / "checkpoints.db")

    try:
        # Simulate the interrupted original run: chunk 0 committed, rest not.
        _crash_after(delta_path, collection, checkpoint_db, crash_from=1)
        assert _db_chunks(checkpoint_db) == {0}

        result = runner.invoke(
            app,
            ["run", "--resume", "--staging-dir", str(staging), "--collection", collection],
        )
        assert result.exit_code == 0, result.output
        assert "Load completed successfully!" in result.output
        assert _emulator_doc_ids(collection) == _expected_doc_ids(1500)
        # Snapshot promoted and checkpoints cleared after completion.
        assert (staging / "previous_catastro.parquet").exists()
        assert pl.read_parquet(staging / "previous_catastro.parquet").height == 1500
        assert _db_chunks(checkpoint_db) == set()
    finally:
        _cleanup_collection(collection)
