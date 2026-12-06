import warnings

import pytest

import intake
from intake.source.derived import AliasSource


def test_alias_source_emits_deprecation_warning():
    msg = "old_dataset is deprecated; use new_dataset instead."
    with pytest.warns(DeprecationWarning, match="old_dataset is deprecated"):
        src = AliasSource("new_dataset", warning=msg)
    assert src.warning == msg


def test_alias_source_no_warning_by_default():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        src = AliasSource("new_dataset")
    assert src.warning is None
    assert not any(issubclass(w.category, DeprecationWarning) for w in caught)


def test_alias_source_warning_from_yaml_catalog(tmp_path):
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("a,b\n1,2\n", encoding="utf-8")

    cat_path = tmp_path / "catalog.yml"
    cat_path.write_text(
        f"""
sources:
  new_data:
    driver: csv
    args:
      urlpath: "{csv_path.as_posix()}"
  old_data:
    driver: intake.source.derived.AliasSource
    args:
      target: new_data
      warning: "old_data has been renamed to new_data"
""",
        encoding="utf-8",
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        cat = intake.open_catalog(str(cat_path))
    assert not any(issubclass(w.category, DeprecationWarning) for w in caught)

    with pytest.warns(DeprecationWarning, match="old_data has been renamed to new_data"):
        alias = cat.old_data
    df = alias.read()
    assert df["a"].tolist() == [1]
