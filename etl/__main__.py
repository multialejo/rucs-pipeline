import asyncio
import typer
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

from etl.extract import extract_sri_csvs
from etl.transform import (
    clean_transform,
    compute_delta,
    estimate_firestore_write,
    write_current_parquet,
    write_delta_parquet,
)
from etl.load import BATCH_SIZE, CheckpointManager, load_to_firestore_from_parquet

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
    resume: bool = typer.Option(False, "--resume", help="Reanuda la carga desde staging/delta.parquet sin re-transformar (RAM moderada)"),
    concurrency: int = typer.Option(
        2,
        "--concurrency",
        help="Lotes de 500 escrituras en paralelo. Bajo si Firestore responde 429 Quota exceeded (1-2 evita ráfagas que exceden la cuota; 20 es el máximo).",
    ),
):
    """Runs the full Extract, Transform, Delta, and Checkpointed Load pipeline.

    Con ``--resume`` salta las fases de extracción/transformación/delta y
    reanuda la carga desde el ``staging/delta.parquet`` ya persistido,
    saltando los lotes marcados como completados en ``checkpoints.db``.
    Útil tras una interrupción o muerte por OOM: los reintentos solo
    re-hacen la fase de carga en streaming, de RAM mínima.
    """
    Path(staging_dir).mkdir(parents=True, exist_ok=True)
    checkpoint_db = str(Path(staging_dir) / "checkpoints.db")

    if resume and reset_checkpoint:
        typer.echo("ERROR: --resume no puede combinarse con --reset-checkpoint.", err=True)
        raise typer.Exit(code=1)

    if resume:
        delta_path = Path(staging_dir) / "delta.parquet"
        if not delta_path.exists():
            typer.echo(
                f"ERROR: no existe {delta_path}. Ejecuta `python -m etl run` (sin --resume) "
                "para generar el delta antes de reanudar.",
                err=True,
            )
            raise typer.Exit(code=1)

        typer.echo(f"[resume] Reanudando carga desde {delta_path} (sin extraer/transformar)...")
        asyncio.run(load_to_firestore_from_parquet(
            str(delta_path),
            collection,
            reset_checkpoint=False,
            checkpoint_db=checkpoint_db,
            clear_checkpoints=False,
            max_concurrency=concurrency,
        ))

        # Promote the snapshot persisted by the original run only after the
        # load completed, then clear checkpoints (crash-safe ordering).
        current_path = Path(staging_dir) / "current_catastro.parquet"
        if current_path.exists():
            current_path.replace(Path(staging_dir) / "previous_catastro.parquet")
            typer.echo("Snapshot previo actualizado desde current_catastro.parquet.")
        else:
            typer.echo(
                "NOTA: no se encontró current_catastro.parquet; el snapshot previo no se "
                "actualizó. El próximo `run` recomputará el delta completo (upsert idempotente)."
            )
        CheckpointManager(checkpoint_db).clear()
        return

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

    # Persist the cleaned snapshot before the load so a later `--resume` can
    # promote it to previous_catastro.parquet once the load completes.
    write_current_parquet(cleaned_df, staging_dir=staging_dir)

    typer.echo("2. Loading data to Firestore / Firebase Emulator...")
    asyncio.run(load_to_firestore_from_parquet(
        str(delta_path),
        collection,
        reset_checkpoint=reset_checkpoint,
        checkpoint_db=checkpoint_db,
        clear_checkpoints=False,
        max_concurrency=concurrency,
    ))

    # Update the staging Parquet for the next cycle, then clear checkpoints:
    # checkpoints must survive until the snapshot is updated so a crash in
    # between still resumes cheaply on the next run.
    cleaned_df.write_parquet(Path(staging_dir) / "previous_catastro.parquet")
    CheckpointManager(checkpoint_db).clear()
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
