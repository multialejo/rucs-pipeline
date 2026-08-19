import polars as pl
import pytest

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


def test_clean_transform_rejects_duplicated_doc_ids():
    df = pl.DataFrame({
        "NUMERO_RUC": ["123456789", "123456789"],
        "NUMERO_ESTABLECIMIENTO": ["1", "1"],
        "RAZON_SOCIAL": ["acme corp", "acme corp"],
    })
    with pytest.raises(ValueError, match="duplicated doc_id"):
        clean_transform(df)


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
