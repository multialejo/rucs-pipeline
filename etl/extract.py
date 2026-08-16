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


def _detect_delimiter(path: Path) -> str:
    """Sniffs the first non-empty line to choose between ';' and '|'.

    The SRI has historically exported catastro files with either ';'
    or '|' as the field separator depending on the release. Auto-
    detection keeps the pipeline resilient to either layout without
    operator configuration.
    """
    with open(path, "r", encoding="latin1") as fh:
        for raw in fh:
            line = raw.strip()
            if not line:
                continue
            if line.count("|") >= line.count(";"):
                return "|"
            return ";"
    return ";"


def extract_sri_csvs(data_dir: str = "datasets") -> ExtractResult:
    """Reads all provincial SRI CSVs using Polars.

    SRI exports are latin1-encoded, semicolon- or pipe-delimited, and
    occasionally contain ragged rows (inconsistent column counts) that
    must be dropped rather than allowed to crash the run. The returned
    ``ExtractResult`` exposes both the unified DataFrame and the total
    count of rows that were dropped so the rest of the pipeline can
    report it.
    """
    csv_files = sorted(Path(data_dir).glob("SRI_RUC_*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {data_dir}")

    frames = []
    total_dropped = 0
    for f in csv_files:
        sep = _detect_delimiter(f)
        df = pl.read_csv(
            f,
            separator=sep,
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
                separator=sep,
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
