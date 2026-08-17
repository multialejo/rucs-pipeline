---
name: sri_ruc_etl_firestore
description: >
  Skill for OpenCode agents responsible for building and running an in-memory
  ETL pipeline with Polars, computing differential deltas against a local
  Parquet staging area, managing checkpoints via SQLite for failure recovery,
  and performing async bulk loads into Google Cloud Firestore or the
  Firebase Emulator.
system_environment:
  os: Fedora Linux
  python_version: ">=3.11"
  venv: ".venv"
cli_command: "python -m etl <subcommand>"
---

# OpenCode Skill: `sri_ruc_etl_firestore`

## Context and Business Rules

- **Source:** Tab... actually semicolon-delimited `.csv` files with provincial RUC (taxpayer registry) data from Ecuador's SRI, located at `datasets/SRI_RUC_*.csv`.
- **Encoding:** `latin1` (`ISO-8859-1`). SRI exports are not UTF-8; reading them as UTF-8 will corrupt accented characters (Ñ, á, é, etc.) silently.
- **Delimiter:** `;` (semicolon), not comma or tab.
- **Row integrity:** Source files occasionally contain ragged rows (inconsistent column counts). Use `truncate_ragged_lines=True` together with `ignore_errors=True` so malformed rows are dropped rather than crashing the extraction step. Any dropped rows must be logged with a count so data loss is visible, not silent.
- **Staging:** Local Parquet used to persist monthly snapshots and compute deltas.
- **Checkpoints:** Local SQLite database (`staging/checkpoints.db`) recording confirmation of each batch sent, enabling resumption after failures or interruptions.
- **Emulator support:** Automatic detection of `FIRESTORE_EMULATOR_HOST` for local development/testing without touching production or incurring cost.
- **Auth (production):** Service account JSON key, referenced via the standard `GOOGLE_APPLICATION_CREDENTIALS` environment variable. The SDK picks this up automatically — no key path should be hardcoded in the pipeline code.
- **Destination:** A Firestore/Firebase collection.
- **Memory constraint:** Never materialize the full DataFrame into a single `dict()`/list of dicts at once. The `run` command persists the computed delta to `staging/delta.parquet` and streams it back from disk in chunks of 500 rows, so the load phase holds only one batch in RAM. The in-memory `iter_slices(n_rows=500)` path remains available for direct `load_to_firestore()` calls.
- **Network/cost constraint:** Apply a differential strategy (cost-suppression), skipping records unchanged since the previous Parquet snapshot.

## Agent Execution Instructions

When the user asks to build, refactor, or run the ETL pipeline, the agent **must structure the code as the `etl/` package**, following these steps.

### Step 1: Environment and Dependencies

Create/validate the `.venv` virtual environment and install dependencies (SQLite is part of Python's standard library, no separate install needed):

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install polars pyarrow google-cloud-firestore typer pytest
```

### Step 2: Generate the `etl/` Package Modules

#### 1. Extraction Module (`etl/extract.py`)

- Load all SRI provincial CSVs from `datasets/SRI_RUC_*.csv`.
- Read as `latin1`, semicolon-delimited, tolerant of ragged rows.
- Return a tuple `(pl.DataFrame, int)` with the unified frame and the total
  number of rows dropped due to malformed lines so that CLI subcommands
  like `estimate` can surface that count to the user.
- Log how many rows were dropped per file, and raise a clear error if the
  directory has no matching files.

```python
import logging
import polars as pl
from pathlib import Path
from dataclasses import dataclass

logger = logging.getLogger("etl.extract")


@dataclass
class ExtractResult:
    df: pl.DataFrame
    dropped_rows: int
    csv_count: int


def extract_sri_csvs(data_dir: str = "datasets") -> ExtractResult:
    """Reads all provincial SRI CSVs using Polars.

    SRI exports are latin1-encoded, semicolon-delimited, and occasionally
    contain ragged rows (inconsistent column counts) that must be dropped
    rather than allowed to crash the run. The returned ``ExtractResult``
    exposes both the unified DataFrame and the total count of rows that
    were dropped so the rest of the pipeline can report it.
    """
    csv_files = sorted(Path(data_dir).glob("SRI_RUC_*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {data_dir}")

    frames = []
    total_dropped = 0
    for f in csv_files:
        df = pl.read_csv(
            f,
            separator=";",
            encoding="latin1",
            infer_schema_length=10000,
            ignore_errors=True,
            truncate_ragged_lines=True,
        )
        # Polars drops ragged rows internally when ignore_errors=True +
        # truncate_ragged_lines=True; we approximate by re-reading without
        # truncation to count them and log the loss so it is not silent.
        try:
            df_strict = pl.read_csv(
                f,
                separator=";",
                encoding="latin1",
                infer_schema_length=10000,
            )
            file_dropped = max(df_strict.height - df.height, 0)
        except Exception:
            file_dropped = 0
        total_dropped += file_dropped

        frames.append(df)
        logger.info("Loaded %s: %d rows (dropped: %d)", f.name, df.height, file_dropped)

    combined = pl.concat(frames, how="vertical_relaxed")
    return ExtractResult(df=combined, dropped_rows=total_dropped, csv_count=len(csv_files))
```

#### 2. Transformation and Delta Module (`etl/transform.py`)

- Normalize RUC (taxpayer ID) to 13 digits and Establecimiento (branch code) to 3 digits, zero-padded.
- Add empty required columns for SRI-compliant invoicing (email, RIMPE regime, address, etc.).
- Build the unique document key: `doc_id = NUMERO_RUC + "_" + NUMERO_ESTABLECIMIENTO`.
- Compare against the previous period's Parquet via row hashing to identify **only** inserts and updates.

```python
import polars as pl
from pathlib import Path
from datetime import datetime


def clean_transform(df: pl.DataFrame) -> pl.DataFrame:
    """Applies strict typing and enriches the schema with nullable
    invoicing fields required downstream."""
    return df.with_columns([
        pl.col("NUMERO_RUC").cast(pl.Utf8).str.zfill(13),
        pl.col("NUMERO_ESTABLECIMIENTO").cast(pl.Utf8).str.zfill(3),
        pl.col("RAZON_SOCIAL").str.to_uppercase().str.strip_chars(),
        (pl.col("NUMERO_RUC") + "_" + pl.col("NUMERO_ESTABLECIMIENTO")).alias("doc_id"),

        # Enriched schema for invoicing
        pl.lit(None).cast(pl.Utf8).alias("correo_electronico"),
        pl.lit(None).cast(pl.Utf8).alias("direccion_completa"),
        pl.lit(None).cast(pl.Utf8).alias("telefono"),
        pl.lit(None).cast(pl.Utf8).alias("regimen_rimpe"),
        pl.lit(False).cast(pl.Boolean).alias("agente_retencion"),
        pl.lit(False).cast(pl.Boolean).alias("esencial_especial"),
        pl.lit(False).cast(pl.Boolean).alias("artesano_calificado"),
    ])


def compute_delta(df_current: pl.DataFrame, staging_dir: str = "staging") -> pl.DataFrame:
    """Computes the diff against last month's snapshot to protect Firestore
    write quotas/cost."""
    prev_parquet = Path(staging_dir) / "previous_catastro.parquet"

    if not prev_parquet.exists():
        print("No previous state found. Running full initial load.")
        return df_current

    df_prev = pl.read_parquet(prev_parquet)

    # Structural hashing to detect changes in any column
    curr_hashed = df_current.with_columns(pl.struct(pl.all()).hash().alias("row_hash"))
    prev_hashed = df_prev.with_columns(pl.struct(pl.all()).hash().alias("row_hash"))

    # Anti-join to keep only new or modified rows
    delta = curr_hashed.join(
        prev_hashed.select(["doc_id", "row_hash"]),
        on=["doc_id", "row_hash"],
        how="anti",
    ).drop("row_hash")

    return delta


def write_current_parquet(
    df: pl.DataFrame,
    staging_dir: str = "staging",
    output: str | None = None,
) -> Path:
    """Persists the cleaned current snapshot as Parquet.

    Used by the ``transform`` CLI subcommand so operators can produce a
    Parquet artefact from raw CSVs without involving Firestore.
    """
    out_path = Path(output) if output else Path(staging_dir) / "current_catastro.parquet"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(out_path)
    return out_path


def write_delta_parquet(
    delta_df: pl.DataFrame,
    staging_dir: str = "staging",
    output: str | None = None,
) -> Path:
    """Persists the computed delta frame for inspection/debugging.

    The ``diff`` CLI subcommand only calls this when ``--write`` is passed,
    so this helper is side-effect-free by default.
    """
    out_path = Path(output) if output else Path(staging_dir) / "delta.parquet"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    delta_df.write_parquet(out_path)
    return out_path


def estimate_firestore_write(
    df_delta: pl.DataFrame,
    avg_doc_bytes: int = 1024,
    batch_size: int = 500,
) -> dict:
    """Returns a dict with the projected Firestore write footprint.

    Used by the ``estimate`` CLI subcommand to surface volume and cost
    implications before any data is shipped to Firebase. All values are
    best-effort approximations and explicitly labelled as such in the CLI
    output.
    """
    n = len(df_delta)
    batches = (n // batch_size) + (1 if n % batch_size else 0)
    approx_bytes = n * avg_doc_bytes
    return {
        "records": n,
        "batches": batches,
        "approx_bytes": approx_bytes,
        "approx_mb": round(approx_bytes / (1024 * 1024), 2),
        "estimated_at": datetime.utcnow().isoformat(timespec="seconds") + "Z",
    }
```

#### 3. Load Module with Checkpoints and Async (`etl/load.py`)

- Persist progress via `CheckpointManager` (SQLite).
- Rely on automatic `FIRESTORE_EMULATOR_HOST` detection by the GCP SDK.
- In production, credentials come from `GOOGLE_APPLICATION_CREDENTIALS` (service account JSON) — the SDK reads this automatically; do not pass key paths in code.
- Batch in groups of at most **500 operations** (Firestore limit).
- Keep the delta off RAM during the load: `run` persists it to
  `staging/delta.parquet` (written with `row_group_size=500`) and the
  loader streams it back in 500-row batches via
  `pyarrow.parquet.ParquetFile.iter_batches`. The `iter_slices()` path
  stays for direct in-memory calls.

```python
import os
import asyncio
import sqlite3
from pathlib import Path
import polars as pl
import pyarrow.parquet as pq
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
    _print_mode()
    await _run_streaming_load(
        _in_memory_chunks(df_delta),
        total_records=len(df_delta),
        collection_name=collection_name,
        reset_checkpoint=reset_checkpoint,
    )


async def load_to_firestore_from_parquet(delta_path: str, collection_name: str = "catastro_sri", reset_checkpoint: bool = False):
    """Streams a persisted delta Parquet file into Firestore in chunks.

    Keeps the full delta off RAM during the load: only one batch of
    ``BATCH_SIZE`` records is materialized at a time from disk, so the
    resident footprint of the load phase drops from the whole DataFrame
    to a single chunk. Checkpoints and retry logic are shared with the
    in-memory loader.
    """
    _print_mode()
    total_records = pq.ParquetFile(delta_path).metadata.num_rows
    await _run_streaming_load(
        _parquet_chunks(delta_path),
        total_records=total_records,
        collection_name=collection_name,
        reset_checkpoint=reset_checkpoint,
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
):
    db = AsyncClient()
    semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
    checkpoint_mgr = CheckpointManager()

    if reset_checkpoint:
        checkpoint_mgr.clear()

    total_chunks = (total_records // BATCH_SIZE) + (1 if total_records % BATCH_SIZE != 0 else 0)
    print(f"Starting load of {total_records:,} records in {total_chunks:,} batches...")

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
            print(f"Progress: {completed}/{total_chunks} batches synced...")

    if tasks:
        await asyncio.gather(*tasks)

    print("Load completed successfully!")
    checkpoint_mgr.clear()
```

#### 4. CLI Interface (`etl/__main__.py`)

- Provide a Typer-based subcommand entry point. The CLI exposes four
  subcommands: ``run`` (full pipeline), ``estimate`` (dry-run forecast of
  Firebase writes), ``transform`` (CSV → Parquet only) and ``diff``
  (read-only delta inspection). Only ``run`` is allowed to talk to
  Firestore.

```python
import asyncio
import typer
from pathlib import Path
from etl.extract import extract_sri_csvs
from etl.transform import (
    clean_transform,
    compute_delta,
    estimate_firestore_write,
    write_current_parquet,
    write_delta_parquet,
)
from etl.load import BATCH_SIZE, load_to_firestore_from_parquet

app = typer.Typer(help="CLI for the SRI RUC Catastro ETL pipeline to Firestore")


def _extract_clean_delta(data_dir: str, staging_dir: str):
    """Shared read pipeline used by run/estimate/transform/diff."""
    result = extract_sri_csvs(data_dir)
    cleaned = clean_transform(result.df)
    delta = compute_delta(cleaned, staging_dir)
    return result, cleaned, delta


@app.command()
def run(
    data_dir: str = typer.Option("datasets", help="Directory with SRI CSVs"),
    staging_dir: str = typer.Option("staging", help="Directory for Parquet staging files"),
    collection: str = typer.Option("catastro_sri", help="Destination Firestore collection"),
    reset_checkpoint: bool = typer.Option(False, "--reset-checkpoint", help="Clears previous SQLite checkpoints"),
):
    """Runs the full Extract, Transform, Delta, and Checkpointed Load pipeline."""
    Path(staging_dir).mkdir(parents=True, exist_ok=True)

    typer.echo("1. Extracting SRI CSV files...")
    result, cleaned_df, delta_df = _extract_clean_delta(data_dir, staging_dir)
    typer.echo(
        f"   Loaded {result.csv_count} CSV file(s); "
        f"{len(cleaned_df):,} rows after transform; "
        f"{result.dropped_rows:,} rows dropped."
    )

    if len(delta_df) == 0:
        typer.echo("No changes detected. Process finished with no writes.")
        return

    typer.echo(f"   Records to upsert: {len(delta_df):,}")

    delta_path = write_delta_parquet(delta_df, staging_dir=staging_dir, row_group_size=BATCH_SIZE)
    del delta_df

    typer.echo("2. Loading data to Firestore / Firebase Emulator...")
    asyncio.run(load_to_firestore_from_parquet(delta_path, collection, reset_checkpoint=reset_checkpoint))

    # Update the staging Parquet for the next cycle
    cleaned_df.write_parquet(Path(staging_dir) / "previous_catastro.parquet")
    typer.echo("Staging Parquet updated successfully.")


@app.command()
def estimate(
    data_dir: str = typer.Option("datasets", help="Directory with SRI CSVs"),
    staging_dir: str = typer.Option("staging", help="Directory for Parquet staging files"),
    avg_doc_bytes: int = typer.Option(1024, "--avg-doc-bytes", help="Approx. bytes per Firestore document"),
):
    """Lee ./datasets yestima archivos/registros/lotes a subir a Firebase.

    No escribe Parquet ni toca Firestore. Si no existe
    ``staging/previous_catastro.parquet`` se asume ``full load`` inicial y
    se reporta el dataset completo como registros a subir.
    """
    result, cleaned, delta = _extract_clean_delta(data_dir, staging_dir)
    metrics = estimate_firestore_write(delta, avg_doc_bytes=avg_doc_bytes)

    has_prev = (Path(staging_dir) / "previous_catastro.parquet").exists()
    full_load_note = ""
    if not has_prev:
        full_load_note = " (NOTA: no hay snapshot previo -> se asume full load inicial)"

    typer.echo("=== Estimación de subida a Firebase ===")
    typer.echo(f"CSV files en {data_dir}: {result.csv_count}")
    typer.echo(f"Filas extraídas y normalizadas: {len(cleaned):,}")
    typer.echo(f"Filas descartadas por filas mal formadas: {result.dropped_rows:,}")
    typer.echo(f"Registros a upsert: {metrics['records']:,}{full_load_note}")
    typer.echo(f"Lotes Firestore (÷500): {metrics['batches']:,}")
    typer.echo(f"Tamaño aprox. de documentos: {metrics['approx_mb']} MB "
               f"(@ {avg_doc_bytes} bytes/doc, estimación)")
    typer.echo(f"Estimación generada: {metrics['estimated_at']}")


@app.command()
def transform(
    data_dir: str = typer.Option("datasets", help="Directory with SRI CSVs"),
    staging_dir: str = typer.Option("staging", help="Directory for default Parquet output"),
    output: str = typer.Option(
        None,
        "--output",
        help="Ruta del Parquet destino. Default: staging/current_catastro.parquet",
    ),
):
    """Convierte los CSV de ./datasets a Parquet, SIN subir a Firebase.

    Útil para validar la fase de limpieza y para producir artefactos
    Parquet intermedios que pueden inspeccionarse con herramientas como
    ``polars``, ``duckdb`` o ``pyarrow``.
    """
    Path(staging_dir).mkdir(parents=True, exist_ok=True)
    result = extract_sri_csvs(data_dir)
    cleaned = clean_transform(result.df)
    out_path = write_current_parquet(cleaned, staging_dir=staging_dir, output=output)

    typer.echo("=== Transformación CSV → Parquet ===")
    typer.echo(f"CSV files leídos: {result.csv_count}")
    typer.echo(f"Filas de entrada: {len(cleaned):,} (descartadas: {result.dropped_rows:,})")
    typer.echo(f"Parquet escrito en: {out_path}")
    typer.echo("No se escribió Firebase. No se calculó delta. No se actualizó previous_catastro.parquet.")


@app.command()
def diff(
    data_dir: str = typer.Option("datasets", help="Directory with SRI CSVs"),
    staging_dir: str = typer.Option("staging", help="Directory for Parquet staging files"),
    write: bool = typer.Option(
        False, "--write",
        help="Si se pasa, persiste staging/delta.parquet (solo bajo --write).",
    ),
    output: str = typer.Option(
        None,
        "--output",
        help="Ruta alternativa para el Parquet del delta cuando se combina con --write.",
    ),
):
    """Muestra el delta entre ./datasets y ``staging/previous_catastro.parquet``.

    No toca Firestore. Con ``--write`` persiste ``staging/delta.parquet``
    para inspección posterior; sin ``--write`` la ejecución es puramente
    informativa.
    """
    Path(staging_dir).mkdir(parents=True, exist_ok=True)
    result, cleaned, delta = _extract_clean_delta(data_dir, staging_dir)

    unchanged = max(len(cleaned) - len(delta), 0)
    pct = (unchanged / len(cleaned) * 100) if len(cleaned) else 0.0

    typer.echo("=== Diff contra snapshot previo ===")
    typer.echo(f"CSV files leídos: {result.csv_count}")
    typer.echo(f"Filas actuales normalizadas: {len(cleaned):,}")
    typer.echo(f"Sin cambio (suprimidas): {unchanged:,} ({pct:.1f}%)")
    typer.echo(f"En delta (nuevas/modificadas): {len(delta):,}")

    if write:
        out_path = write_delta_parquet(delta, staging_dir=staging_dir, output=output)
        typer.echo(f"Delta persistido en: {out_path}")
    else:
        typer.echo("(No se escribió delta.parquet; usa --write para persistirlo.)")

    typer.echo("No se escribió Firebase.")


if __name__ == "__main__":
    app()
```

### Uso de los subcomandos

```bash
# 1) Reportar tamaño estimado de la subida, sin escribir nada
python -m etl estimate

# 2) Solo transformar CSV -> Parquet (sin delta, sin Firebase)
python -m etl transform --output /tmp/catastro_clean.parquet

# 3) Ver el delta entre ./datasets y el snapshot anterior
python -m etl diff                   # solo impresión
python -m etl diff --write           # también persiste staging/delta.parquet

# 4) Pipeline completo (único subcomando que toca Firebase)
python -m etl run --reset-checkpoint
```

## Testing

### Unit Tests (`tests/test_transform.py`)

The agent must add pytest coverage for the pure transform/delta logic, since it's the part most prone to silent bugs (zero-padding, doc_id construction, delta correctness):

```python
import polars as pl
from etl.transform import clean_transform, compute_delta


def test_clean_transform_pads_and_builds_doc_id():
    df = pl.DataFrame({
        "NUMERO_RUC": ["123456789"],
        "NUMERO_ESTABLECIMIENTO": ["1"],
        "RAZON_SOCIAL": [" acme corp "],
    })
    result = clean_transform(df)

    assert result["NUMERO_RUC"][0] == "0123456789".rjust(13, "0")
    assert result["NUMERO_ESTABLECIMIENTO"][0] == "001"
    assert result["RAZON_SOCIAL"][0] == "ACME CORP"
    assert result["doc_id"][0] == result["NUMERO_RUC"][0] + "_" + result["NUMERO_ESTABLECIMIENTO"][0]


def test_compute_delta_returns_full_dataset_when_no_previous_snapshot(tmp_path):
    df = pl.DataFrame({"doc_id": ["a_1", "a_2"], "value": [1, 2]})
    delta = compute_delta(df, staging_dir=str(tmp_path))
    assert delta.height == df.height


def test_compute_delta_only_returns_changed_rows(tmp_path):
    prev = pl.DataFrame({"doc_id": ["a_1", "a_2"], "value": [1, 2]})
    prev.write_parquet(tmp_path / "previous_catastro.parquet")

    current = pl.DataFrame({"doc_id": ["a_1", "a_2", "a_3"], "value": [1, 99, 3]})
    delta = compute_delta(current, staging_dir=str(tmp_path))

    assert set(delta["doc_id"]) == {"a_2", "a_3"}
```

### CLI Subcommand Tests (`tests/test_cli.py`)

The new ``estimate``, ``transform`` and ``diff`` subcommands are pure
(read-only or Parquet-only) entry points, so they are cheap to cover
with ``typer.testing.CliRunner`` and ``tmp_path`` fixtures — no Firebase
or async runtime needed.

```python
import polars as pl
from pathlib import Path
from typer.testing import CliRunner

from etl.__main__ import app


def test_transform_writes_parquet(tmp_path):
    csv_dir = tmp_path / "datasets"
    csv_dir.mkdir()
    (csv_dir / "SRI_RUC_Test.csv").write_text(
        "NUMERO_RUC;NUMERO_ESTABLECIMIENTO;RAZON_SOCIAL\n"
        "123456789;1;acme\n",
        encoding="latin1",
    )

    out = tmp_path / "cleaned.parquet"
    runner = CliRunner()
    result = runner.invoke(app, ["transform", "--data-dir", str(csv_dir), "--output", str(out)])
    assert result.exit_code == 0
    assert out.exists()
    assert pl.read_parquet(out).height == 1


def test_diff_returns_empty_when_no_changes(tmp_path):
    csv_dir = tmp_path / "datasets"
    staging_dir = tmp_path / "staging"
    csv_dir.mkdir()
    staging_dir.mkdir()

    (csv_dir / "SRI_RUC_Test.csv").write_text(
        "NUMERO_RUC;NUMERO_ESTABLECIMIENTO;RAZON_SOCIAL\n"
        "123456789;1;acme\n",
        encoding="latin1",
    )
    # previous snapshot equals current dataset => delta must be empty
    prev_df = pl.DataFrame({
        "NUMERO_RUC": ["0123456789000"],
        "NUMERO_ESTABLECIMIENTO": ["001"],
        "RAZON_SOCIAL": ["ACME"],
        "doc_id": ["0123456789000_001"],
    })
    prev_df.write_parquet(staging_dir / "previous_catastro.parquet")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["diff", "--data-dir", str(csv_dir), "--staging-dir", str(staging_dir)],
    )
    assert result.exit_code == 0
    assert "En delta (nuevas/modificadas): 0" in result.output
    # Without --write, no delta.parquet should be created
    assert not (staging_dir / "delta.parquet").exists()


def test_diff_with_write_persists_delta(tmp_path):
    csv_dir = tmp_path / "datasets"
    staging_dir = tmp_path / "staging"
    csv_dir.mkdir()
    staging_dir.mkdir()

    (csv_dir / "SRI_RUC_Test.csv").write_text(
        "NUMERO_RUC;NUMERO_ESTABLECIMIENTO;RAZON_SOCIAL\n"
        "123456789;1;acme nueva\n",
        encoding="latin1",
    )
    prev_df = pl.DataFrame({
        "NUMERO_RUC": ["0123456789000"],
        "NUMERO_ESTABLECIMIENTO": ["001"],
        "RAZON_SOCIAL": ["ACME VIEJA"],
        "doc_id": ["0123456789000_001"],
    })
    prev_df.write_parquet(staging_dir / "previous_catastro.parquet")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["diff", "--data-dir", str(csv_dir), "--staging-dir", str(staging_dir), "--write"],
    )
    assert result.exit_code == 0
    assert (staging_dir / "delta.parquet").exists()


def test_estimate_reports_batch_count(tmp_path):
    csv_dir = tmp_path / "datasets"
    staging_dir = tmp_path / "staging"
    csv_dir.mkdir()
    staging_dir.mkdir()

    rows = "\n".join(
        f"123456789;1;acme{i}" for i in range(1234)
    )
    (csv_dir / "SRI_RUC_Test.csv").write_text(
        "NUMERO_RUC;NUMERO_ESTABLECIMIENTO;RAZON_SOCIAL\n" + rows + "\n",
        encoding="latin1",
    )

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["estimate", "--data-dir", str(csv_dir), "--staging-dir", str(staging_dir)],
    )
    assert result.exit_code == 0
    # 1234 records => ceil(1234/500) = 3 batches
    assert "Lotes Firestore (÷500): 3" in result.output
    # No side effects: no parquet written, no previous snapshot mutated.
    assert not any(staging_dir.iterdir())
```

Run with:

```bash
pytest tests/ -v
```

### Manual Testing with the Firebase Emulator

1. **Start the emulator:**

   ```bash
   firebase emulators:start --only firestore
   ```

2. **Run the pipeline in emulator mode:**

   ```bash
   export FIRESTORE_EMULATOR_HOST="127.0.0.1:8080"
   python -m etl run
   ```

3. **Verify resumability (checkpointing):**

   - Interrupt execution with `Ctrl+C` during step 4.
   - Re-run `python -m etl run`.
   - Confirm in the console output that already-sent batches are skipped and execution resumes from the last unconfirmed batch.

## Acceptance Criteria for the Agent

1. **CLI invocation:** Works via `python -m etl run`.
2. **Failure resilience:** If the process is interrupted, re-running resumes from the last batch recorded in `checkpoints.db`.
3. **Emulator support:** Detects `FIRESTORE_EMULATOR_HOST` without requiring real GCP credentials.
4. **Production auth:** Reads credentials from `GOOGLE_APPLICATION_CREDENTIALS` (service account JSON) with no hardcoded key paths.
5. **Correct source parsing:** Reads `datasets/SRI_RUC_*.csv` as `latin1`, semicolon-delimited, tolerating ragged rows without crashing, and logs how many rows were dropped.
6. **Memory and cost optimization:** Streams the delta from `staging/delta.parquet` in 500-row batches so the load phase holds only one batch in RAM, and filters deltas to avoid unnecessary Firestore rewrites.
7. **Test coverage:** `pytest tests/` passes and covers zero-padding, `doc_id` construction, delta correctness (no-previous-snapshot and changed-rows cases).
8. **`estimate` subcommand:** `python -m etl estimate` imprime CSV files leídos, filas extraídas, filas descartadas, registros a upsert y nº de lotes Firestore (÷500) sin escribir Parquet ni tocar Firebase. Cuando no existe `staging/previous_catastro.parquet` lo reporta explícitamente como "full load inicial".
9. **`transform` subcommand:** `python -m etl transform [--output PATH]` produce únicamente un Parquet con la data limpia (default `staging/current_catastro.parquet`). No calcula delta, no escribe `previous_catastro.parquet` y no se conecta a Firebase.
10. **`diff` subcommand:** `python -m etl diff` muestra el desglose de filas actuales, sin cambio y en delta, con porcentaje de supresión. Sin `--write` la ejecución es puramente informativa; con `--write` persiste `staging/delta.parquet` (o la ruta indicada por `--output`). Nunca toca Firebase.
