"""Unit tests for the loadpulse_data v2.1.0 package."""

from __future__ import annotations

import importlib.resources
import inspect
import re
import sys
import traceback
import warnings

import pandas as pd
import pyarrow.parquet as pq

import loadpulse_data
from loadpulse_data import (
    ALL_COLUMNS,
    DATA_FILENAME,
    TRAIN_COLUMNS,
    VALID_DAY_TYPES,
    VALID_REGIONS,
    get_contiguous_segments,
    get_dataset_info,
    load_aemo_data,
)

EXPECTED_COUNTS = {
    "NSW1": 244_382,
    "QLD1": 244_382,
    "SA1": 244_382,
    "TAS1": 183_014,
    "VIC1": 244_382,
}
EXPECTED_MISSING = {
    "NSW1": 4,
    "QLD1": 4,
    "SA1": 4,
    "TAS1": 0,
    "VIC1": 4,
}
EXPECTED_TOTAL_ROWS = 1_160_542
EXPECTED_DATASET_VERSION = "v2.1.0+src.937f330e39c2+raw.ba37ed923620"
EXPECTED_PARQUET_SHA256 = "37c9e185b74ce871750857355eef774c77c6262f8841538f5ff4e154d958bd91"
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def test_get_dataset_info() -> None:
    info = get_dataset_info()
    required_keys = {
        "package_version",
        "dataset_version",
        "pipeline_version",
        "parquet_sha256",
        "master_sources_sha256",
        "input_raw_parquet_sha256",
        "external_holidays_sha256",
        "generated_at_utc",
        "total_rows",
        "n_columns",
        "data_file",
        "regions",
    }
    assert required_keys.issubset(info.keys()), f"Missing keys: {required_keys - info.keys()}"
    assert "external_emergency_sha256" not in info
    assert info["package_version"] == "2.1.0"
    assert loadpulse_data.__version__ == "2.1.0"
    assert info["pipeline_version"] == "2.1.0"
    assert info["dataset_version"] == EXPECTED_DATASET_VERSION
    assert info["total_rows"] == EXPECTED_TOTAL_ROWS
    assert info["n_columns"] == 25
    assert info["data_file"] == DATA_FILENAME
    assert DATA_FILENAME == "AU_AEMO_NEM_hourly_1999_2026_full_qc.parquet"
    assert info["parquet_sha256"] == EXPECTED_PARQUET_SHA256

    for sha_key in (
        "parquet_sha256",
        "master_sources_sha256",
        "input_raw_parquet_sha256",
        "external_holidays_sha256",
    ):
        assert isinstance(info[sha_key], str)
        assert SHA256_RE.match(info[sha_key]), f"Invalid SHA-256 for {sha_key}: {info[sha_key]!r}"

    assert isinstance(info["generated_at_utc"], str) and len(info["generated_at_utc"]) > 0
    assert tuple(info["regions"].keys()) == VALID_REGIONS
    for region in ("NSW1", "QLD1", "SA1", "VIC1"):
        assert info["regions"][region]["start_utc"] == "1999-01-01T00:00:00+00:00"
    assert info["regions"]["TAS1"]["start_utc"] == "2006-01-01T00:00:00+00:00"

    for region in VALID_REGIONS:
        reg_info = info["regions"][region]
        assert reg_info["rows"] == EXPECTED_COUNTS[region]
        assert reg_info["missing_hours"] == EXPECTED_MISSING[region]


def test_full_load_and_primary_key_uniqueness() -> None:
    frames = []
    total = 0
    for region in VALID_REGIONS:
        df = load_aemo_data(region)
        assert len(df) == EXPECTED_COUNTS[region]
        assert df["timestamp_utc"].is_monotonic_increasing
        assert df["timestamp_utc"].duplicated().sum() == 0
        assert (df["region_id"].astype(str) == region).all()
        assert list(df.index) == list(range(len(df)))
        total += len(df)
        frames.append(df[["region_id", "timestamp_utc"]])

    assert total == EXPECTED_TOTAL_ROWS
    combined = pd.concat(frames, ignore_index=True)
    assert combined.duplicated(subset=["region_id", "timestamp_utc"]).sum() == 0


def test_missing_values_preserved_and_droppable() -> None:
    for region in VALID_REGIONS:
        df = load_aemo_data(region)
        nan_mask = df["load_mw"].isna()
        assert int(nan_mask.sum()) == EXPECTED_MISSING[region]
        assert int((df["is_missing"] == 1).sum()) == EXPECTED_MISSING[region]
        assert (df.loc[nan_mask, "is_missing"] == 1).all()
        assert (df.loc[nan_mask, "quality_flag"].astype(str) == "MISSING").all()

    nsw_clean = load_aemo_data("NSW1", drop_missing=True)
    assert len(nsw_clean) == EXPECTED_COUNTS["NSW1"] - EXPECTED_MISSING["NSW1"]
    assert int(nsw_clean["load_mw"].isna().sum()) == 0
    assert int((nsw_clean["is_missing"] == 1).sum()) == 0


def test_column_views_and_emergency_removal() -> None:
    assert "exclude_emergency" not in inspect.signature(load_aemo_data).parameters
    assert "exclude_emergency" not in inspect.signature(get_contiguous_segments).parameters

    removed_cols = {"is_emergency_closure", "emergency_event_category", "emergency_scope"}
    assert removed_cols.isdisjoint(TRAIN_COLUMNS)
    assert removed_cols.isdisjoint(ALL_COLUMNS)

    df_train = load_aemo_data("NSW1", start="2025-01-01", end="2025-01-02")
    assert len(TRAIN_COLUMNS) == 13
    assert list(df_train.columns) == TRAIN_COLUMNS

    df_full = load_aemo_data("NSW1", start="2025-01-01", end="2025-01-02", full_qc=True)
    assert len(ALL_COLUMNS) == 25
    assert list(df_full.columns) == ALL_COLUMNS

    ref = importlib.resources.files("loadpulse_data").joinpath("data", DATA_FILENAME)
    with importlib.resources.as_file(ref) as parquet_path:
        schema = pq.read_schema(parquet_path)
    assert list(df_full.columns) == list(schema.names)


def test_day_type_pure_three_classes_and_priority() -> None:
    expected_classes = set(VALID_DAY_TYPES)
    assert expected_classes == {"WEEKDAY", "WEEKEND", "PUBLIC_HOLIDAY"}

    for region in VALID_REGIONS:
        df = load_aemo_data(region)
        observed_classes = set(df["day_type"].astype(str).unique())
        assert observed_classes == expected_classes

        hol = df["is_public_holiday"] == 1
        wknd = df["is_weekend"] == 1
        assert (df.loc[hol, "day_type"].astype(str) == "PUBLIC_HOLIDAY").all()
        assert (df.loc[(~hol) & wknd, "day_type"].astype(str) == "WEEKEND").all()
        assert (df.loc[(~hol) & (~wknd), "day_type"].astype(str) == "WEEKDAY").all()


def test_year_filtering_single_multi_and_validation() -> None:
    df_2024 = load_aemo_data("NSW1", year=2024)
    assert len(df_2024) == 8784
    assert set(df_2024["timestamp_utc"].dt.year.unique()) == {2024}

    df_2324 = load_aemo_data("NSW1", year=[2023, 2024])
    assert len(df_2324) == 8760 + 8784
    assert set(df_2324["timestamp_utc"].dt.year.unique()) == {2023, 2024}

    df_range = load_aemo_data("NSW1", year=range(2023, 2025))
    assert len(df_range) == len(df_2324)

    df_dedup = load_aemo_data("NSW1", year=[2024, 2024])
    assert len(df_dedup) == 8784

    df_combo = load_aemo_data("NSW1", start="2024-06-01", end="2024-06-30", year=2024)
    assert len(df_combo) == 30 * 24

    for bad_year in ("2024", True, False, [], 0, -2024, [2024, "2023"], [2024, True]):
        raised = False
        try:
            load_aemo_data("NSW1", year=bad_year)  # type: ignore[arg-type]
        except ValueError:
            raised = True
        assert raised, f"Expected ValueError for year={bad_year!r}"


def test_date_slicing_and_timestamp_inputs() -> None:
    df_2025 = load_aemo_data("NSW1", start="2025-01-01", end="2025-12-31")
    assert df_2025["timestamp_utc"].min() == pd.Timestamp("2025-01-01 00:00:00+00:00")
    assert df_2025["timestamp_utc"].max() == pd.Timestamp("2025-12-31 23:00:00+00:00")
    assert len(df_2025) == 8760

    df_ts = load_aemo_data(
        "NSW1",
        start=pd.Timestamp("2025-01-01 00:00:00", tz="UTC"),
        end=pd.Timestamp("2025-01-02 10:00:00", tz="Australia/Sydney"),
    )
    assert df_ts["timestamp_utc"].min() == pd.Timestamp("2025-01-01 00:00:00+00:00")
    assert df_ts["timestamp_utc"].max() == pd.Timestamp("2025-01-01 23:00:00+00:00")
    assert len(df_ts) == 24

    for bad_kwargs in (
        {"start": "2025-05-02", "end": "2025-05-01"},
        {"start": ""},
        {"end": "not-a-timestamp"},
    ):
        raised = False
        try:
            load_aemo_data("NSW1", **bad_kwargs)
        except ValueError:
            raised = True
        assert raised, f"Expected ValueError for {bad_kwargs!r}"


def test_exclude_covid() -> None:
    df_no_covid = load_aemo_data("NSW1", exclude_covid=True)
    assert int((df_no_covid["is_covid_period"] == 1).sum()) == 0
    assert len(df_no_covid) == EXPECTED_COUNTS["NSW1"] - 28_609


def test_zero_indexed_dow() -> None:
    df_iso = load_aemo_data("NSW1", start="2025-01-01", end="2025-01-14")
    df_zero = load_aemo_data("NSW1", start="2025-01-01", end="2025-01-14", zero_indexed_dow=True)
    assert str(df_iso["day_of_week"].dtype) == "int8"
    assert str(df_zero["day_of_week"].dtype) == "int8"
    assert set(df_iso["day_of_week"].unique()).issubset({1, 2, 3, 4, 5, 6, 7})
    assert set(df_zero["day_of_week"].unique()).issubset({0, 1, 2, 3, 4, 5, 6})
    assert (df_zero["day_of_week"] == (df_iso["day_of_week"] - 1)).all()


def test_wp1_aliases() -> None:
    df_train_alias = load_aemo_data("NSW1", include_wp1_aliases=True)
    expected_tail = ["load_value", "date", "hour", "timezone", "is_dst_transition", "unit"]
    assert len(df_train_alias.columns) == 19
    assert list(df_train_alias.columns) == TRAIN_COLUMNS + expected_tail
    assert df_train_alias["load_value"].rename(None).equals(df_train_alias["load_mw"].rename(None))
    assert df_train_alias["date"].rename(None).equals(df_train_alias["local_date"].rename(None))
    assert df_train_alias["hour"].rename(None).equals(df_train_alias["local_hour"].rename(None))
    assert (df_train_alias["timezone"] == "Australia/Sydney").all()
    assert (df_train_alias["unit"] == "MW").all()

    df_full_alias = load_aemo_data(
        "NSW1", start="2025-01-01", end="2025-01-02", full_qc=True, include_wp1_aliases=True
    )
    assert len(df_full_alias.columns) == 30
    assert len(set(df_full_alias.columns)) == 30


def test_contiguous_segments_strict_hourly() -> None:
    expected_cols = ["segment_id", "region_id", "start_utc", "end_utc", "n_hours", "n_days"]
    one_hour = pd.Timedelta(hours=1)

    for region in VALID_REGIONS:
        full_df = load_aemo_data(region)
        segs = get_contiguous_segments(region, min_hours=24)
        assert list(segs.columns) == expected_cols
        assert len(segs) >= 1
        assert (segs["n_hours"] >= 24).all()
        assert segs["n_hours"].is_monotonic_decreasing
        assert list(segs["segment_id"]) == list(range(len(segs)))

        for row in segs.itertuples(index=False):
            sub = full_df.loc[
                (full_df["timestamp_utc"] >= row.start_utc)
                & (full_df["timestamp_utc"] <= row.end_utc)
            ]
            assert len(sub) == row.n_hours
            assert int((sub["is_missing"] == 1).sum()) == 0
            assert int(sub["load_mw"].isna().sum()) == 0
            if len(sub) > 1:
                assert (sub["timestamp_utc"].diff().iloc[1:] == one_hour).all()


def test_contiguous_segments_min_hours_and_exclusions() -> None:
    segs_all = get_contiguous_segments("NSW1", min_hours=1)
    assert int(segs_all["n_hours"].sum()) == EXPECTED_COUNTS["NSW1"] - EXPECTED_MISSING["NSW1"]

    full_df = load_aemo_data("NSW1")
    segs_no_covid = get_contiguous_segments("NSW1", exclude_covid=True, min_hours=24)
    for row in segs_no_covid.itertuples(index=False):
        sub = full_df.loc[
            (full_df["timestamp_utc"] >= row.start_utc)
            & (full_df["timestamp_utc"] <= row.end_utc)
        ]
        assert int((sub["is_covid_period"] == 1).sum()) == 0
        assert int((sub["is_missing"] == 1).sum()) == 0

    for bad_min in (0, -1, True):
        raised = False
        try:
            get_contiguous_segments("NSW1", min_hours=bad_min)  # type: ignore[arg-type]
        except ValueError:
            raised = True
        assert raised, f"Expected ValueError for min_hours={bad_min!r}"


def test_invalid_region_and_case_normalization() -> None:
    for bad_region in ("WA1", "XYZ", "NSW1,VIC1", "", "   ", None, ["NSW1"], 123):
        for fn in (load_aemo_data, get_contiguous_segments):
            raised = False
            try:
                fn(bad_region)  # type: ignore[arg-type]
            except ValueError:
                raised = True
            assert raised, f"Expected ValueError from {fn.__name__} for {bad_region!r}"

    df_lower = load_aemo_data(" nsw1 ", start="2025-01-01", end="2025-01-01")
    assert len(df_lower) == 24
    assert (df_lower["region_id"].astype(str) == "NSW1").all()

    segs_lower = get_contiguous_segments("tas1", min_hours=24)
    assert (segs_lower["region_id"] == "TAS1").all()


def test_empty_slice_returns_expected_schema() -> None:
    df_empty_train = load_aemo_data("NSW1", start="2099-01-01", end="2099-01-02")
    assert df_empty_train.empty
    assert list(df_empty_train.columns) == TRAIN_COLUMNS

    df_empty_full = load_aemo_data(
        "NSW1", start="2099-01-01", end="2099-01-02", full_qc=True, include_wp1_aliases=True
    )
    assert df_empty_full.empty
    assert len(df_empty_full.columns) == 30


def main() -> int:
    tests = [
        obj
        for name, obj in globals().items()
        if name.startswith("test_") and callable(obj)
    ]

    passed = 0
    total_warnings = 0

    for test_fn in tests:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            try:
                test_fn()
                status = "PASS"
                passed += 1
            except Exception:
                status = "FAIL"
                traceback.print_exc()
        n_warn = len(caught)
        total_warnings += n_warn
        print(f"{status} {test_fn.__name__} (warnings={n_warn})")
        for w in caught:
            print(f"  WARNING: {w.category.__name__}: {w.message} ({w.filename}:{w.lineno})")

    info = get_dataset_info()
    print("-" * 60)
    print(f"Total tests:       {len(tests)}")
    print(f"Passed:            {passed}")
    print(f"Captured warnings: {total_warnings}")
    print(f"dataset_version:   {info['dataset_version']}")
    print(f"Package location:  {loadpulse_data.__file__}")

    if passed != len(tests) or total_warnings > 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
