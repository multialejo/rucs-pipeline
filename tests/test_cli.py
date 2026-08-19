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
        "NUMERO_RUC": ["0000123456789"],
        "NUMERO_ESTABLECIMIENTO": ["001"],
        "RAZON_SOCIAL": ["ACME"],
        "doc_id": ["0000123456789_001"],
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
        "NUMERO_RUC": ["0000123456789"],
        "NUMERO_ESTABLECIMIENTO": ["001"],
        "RAZON_SOCIAL": ["ACME VIEJA"],
        "doc_id": ["0000123456789_001"],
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
        f"123456789;{i:03d};acme{i}" for i in range(1234)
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
