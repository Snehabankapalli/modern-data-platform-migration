from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine

from scripts.sample_ingestion import (
    SourceConfig,
    apply_validations,
    extract_incremental,
    load_batch,
    load_validation_rules,
)


def test_incremental_boundary_and_batch_size():
    engine = create_engine("sqlite://")
    source = SourceConfig("customers", "sqlite://", "customers", batch_size=1)
    rows = pd.DataFrame({"id": [3, 1, 2], "updated_at": ["03", "01", "02"]})
    rows.to_sql("customers", engine, index=False)
    chunks = list(extract_incremental(engine, source, "01"))
    assert [chunk.id.tolist() for chunk in chunks] == [[2], [3]]


def test_customer_contract():
    rules = load_validation_rules(Path("data_quality/validation_rules.yml"))["customers"]
    rows = pd.DataFrame({"id": [1, 2], "updated_at": ["01", "02"], "email": ["a@example.org", None]})
    clean, rejected = apply_validations(rows, rules)
    assert clean.id.tolist() == [1] and rejected == 1
    with pytest.raises(ValueError, match="email"):
        apply_validations(rows.drop(columns="email"), rules)


@pytest.mark.parametrize("mode", ["merge", "overwrite", "typo"])
def test_unsupported_mode_stops_before_writing(mode):
    with pytest.raises(ValueError, match="append"):
        load_batch(None, pd.DataFrame({"id": [1]}), "raw", "orders", mode)
