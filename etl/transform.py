import polars as pl
from pathlib import Path
from datetime import datetime, timezone


def clean_transform(df: pl.DataFrame) -> pl.DataFrame:
    """Applies strict typing and enriches the schema with nullable
    invoicing fields required downstream."""
    typed = df.with_columns([
        pl.col("NUMERO_RUC").cast(pl.Utf8).str.zfill(13),
        pl.col("NUMERO_ESTABLECIMIENTO").cast(pl.Utf8).str.zfill(3),
        pl.col("RAZON_SOCIAL").str.to_uppercase().str.strip_chars(),
    ])

    result = typed.with_columns([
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

    _validate_unique_doc_ids(result)
    return result


def _validate_unique_doc_ids(df: pl.DataFrame) -> None:
    """Fails fast on duplicated doc_ids.

    A doc_id collision means two rows map to the same Firestore document,
    so the loader's ``merge=True`` upserts silently overwrite one of them.
    """
    dup_rows = df.filter(pl.col("doc_id").is_duplicated())
    if dup_rows.height:
        n_ids = dup_rows["doc_id"].n_unique()
        raise ValueError(
            f"Found {dup_rows.height:,} rows with duplicated doc_id "
            f"({n_ids:,} unique doc_ids). Each doc_id must be unique or "
            "Firestore silently overwrites rows; deduplicate the source data "
            "before loading."
        )


def compute_delta(df_current: pl.DataFrame, staging_dir: str = "staging") -> pl.DataFrame:
    """Computes the diff against last month's snapshot to protect Firestore
    write quotas/cost."""
    prev_parquet = Path(staging_dir) / "previous_catastro.parquet"

    if not prev_parquet.exists():
        print("No previous state found. Running full initial load.")
        return df_current

    df_prev = pl.read_parquet(prev_parquet)

    # Align schemas: previous snapshots may pre-date enriched fields; pad
    # them with sensible defaults so the structural hash only flags real
    # data changes rather than schema drift.
    for col_name, dtype in zip(df_current.columns, df_current.dtypes):
        if col_name not in df_prev.columns:
            if dtype == pl.Boolean:
                fill_value = pl.lit(False)
            elif dtype.is_numeric():
                fill_value = pl.lit(0)
            else:
                fill_value = pl.lit(None)
            df_prev = df_prev.with_columns(fill_value.cast(dtype).alias(col_name))

    df_prev = df_prev.select(df_current.columns)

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
    row_group_size: int = 500,
) -> Path:
    """Persists the computed delta frame for inspection/debugging.

    The ``diff`` CLI subcommand only calls this when ``--write`` is passed,
    so this helper is side-effect-free by default. ``row_group_size`` keeps
    row groups aligned with Firestore batch sizes so the loader can stream
    the file back from disk without loading it into memory.
    """
    out_path = Path(output) if output else Path(staging_dir) / "delta.parquet"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    delta_df.write_parquet(out_path, row_group_size=row_group_size)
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
        "estimated_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
    }
