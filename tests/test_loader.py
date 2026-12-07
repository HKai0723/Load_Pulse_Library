"""Unit tests for the loadpulse_data v2.2.0 package."""

from __future__ import annotations

import importlib.resources
import inspect
import re
import sys
import traceback
import warnings

import pandas as pd
import pyarrow.parquet as pq
import pytest

import loadpulse_data
from loadpulse_data import (
    ALL_COLUMNS,
    DATA_FILENAME,
    PV_ACTUAL_END_UTC,
    PV_ACTUAL_START_UTC,
    QC_COLUMNS,
    TRAIN_COLUMNS,
    VALID_DAY_TYPES,
    VALID_METRICS,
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
EXPECTED_PV_MISSING = {
    "NSW1": 28,
    "QLD1": 28,
    "SA1": 30,
    "TAS1": 28,
    "VIC1": 29,
}
EXPECTED_TOTAL_ROWS = 1_160_542
EXPECTED_DATASET_VERSION = "v2.1.0+src.937f330e39c2+raw.ba37ed923620"
EXPECTED_PARQUET_SHA256 = "bc05f8646b403edcc44d7251636132895ebf940e56451a001dd6a856274a14e0"
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def test_get_dataset_info() -> None:
    info = get_dataset_info()
    required_keys = {
        "package_version",
        "dataset_version",
        "pipeline_version",
        "cleaning_policy",
        "parquet_sha256",
        "base_full_qc_sha256",
        "rooftop_pv_bundle_sha256",
        "rooftop_pv_hourly_sha256",
        "generated_at_utc",
        "pv_actual_start_utc",
        "pv_actual_end_utc",
        "total_rows",
        "n_columns",
        "data_file",
        "regions",
    }
    assert required_keys.issubset(info.keys()), f"Missing keys: {required_keys - info.keys()}"
    assert "external_emergency_sha256" not in info
    assert info["package_version"] == "2.2.0"
    assert loadpulse_data.__version__ == "2.2.0"
    assert info["pipeline_version"] == "2.2.0"
    assert info["cleaning_policy"] == "DAILY > MEASUREMENT > NaN (SATELLITE strictly excluded)"
    assert info["dataset_version"] == EXPECTED_DATASET_VERSION
    assert info["total_rows"] == EXPECTED_TOTAL_ROWS
    assert info["n_columns"] == 30
    assert info["data_file"] == DATA_FILENAME
    assert DATA_FILENAME == "AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet"
    assert info["parquet_sha256"] == EXPECTED_PARQUET_SHA256
    assert info["parquet_sha256"][:12] == "bc05f8646b40"
    assert info["pv_actual_start_utc"] == "2016-07-31T14:00:00+00:00"
    assert info["pv_actual_end_utc"] == "2026-11-17T13:00:00+00:00"
    assert PV_ACTUAL_START_UTC == pd.Timestamp("2016-07-31T14:00:00+00:00")
    assert PV_ACTUAL_END_UTC == pd.Timestamp("2026-11-17T13:00:00+00:00")

    for sha_key in (
        "parquet_sha256",
        "base_full_qc_sha256",
        "rooftop_pv_bundle_sha256",
        "rooftop_pv_hourly_sha256",
    ):
        assert isinstance(info[sha_key], str)
        assert SHA256_RE.match(info[sha_key]), f"Invalid SHA-256 for {sha_key}: {info[sha_key]!r}"

    assert isinstance(info["generated_at_utc"], str) and len(info["generated_at_utc"]) > 0
    assert tuple(info["regions"].keys()) == VALID_REGIONS
    for region in ("NSW1", "QLD1", "SA1", "VIC1"):
        assert info["regions"][region]["start_utc"] == "1999-01-01T00:00:00+00:00"
    assert info["regions"]["TAS1"]["start_utc"] == "2006-01-01T00:00:00+00:00"

    total_pv_missing = 0
    for region in VALID_REGIONS:
        reg_info = info["regions"][region]
        assert reg_info["rows"] == EXPECTED_COUNTS[region]
        assert reg_info["missing_hours"] == EXPECTED_MISSING[region]
        assert reg_info["pv_missing_hours"] == EXPECTED_PV_MISSING[region]
        total_pv_missing += reg_info["pv_missing_hours"]
    assert total_pv_missing == 143


def test_full_load_backward_compatible_and_primary_key_uniqueness() -> None:
    frames = []
    total = 0
    for region in VALID_REGIONS:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            df = load_aemo_data(region)
        assert len(caught) == 0, f"Unexpected warnings for default load_mw query: {caught}"
        assert len(df) == EXPECTED_COUNTS[region]
        assert df["timestamp_utc"].is_monotonic_increasing
        assert df["timestamp_utc"].duplicated().sum() == 0
        assert (df["region_id"].astype(str) == region).all()
        assert list(df.index) == list(range(len(df)))
        assert list(df.columns) == TRAIN_COLUMNS
        total += len(df)
        frames.append(df[["region_id", "timestamp_utc"]])

    assert total == EXPECTED_TOTAL_ROWS
    combined = pd.concat(frames, ignore_index=True)
    assert combined.duplicated(subset=["region_id", "timestamp_utc"]).sum() == 0

    # Pre-2016 load_mw query must succeed with zero warnings
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        df_2000 = load_aemo_data("NSW1", year=2000)
        df_pre = load_aemo_data("NSW1", start="1999-01-01", end="2015-12-31")
    assert len(caught) == 0
    assert len(df_2000) == 8784
    assert len(df_pre) > 0


def test_missing_values_preserved_and_droppable() -> None:
    for region in VALID_REGIONS:
        df = load_aemo_data(region)
        nan_mask = df["load_mw"].isna()
        assert int(nan_mask.sum()) == EXPECTED_MISSING[region]

        df_qc = load_aemo_data(region, include_qc=True)
        assert int((df_qc["is_missing"] == 1).sum()) == EXPECTED_MISSING[region]
        assert (df_qc.loc[nan_mask, "is_missing"] == 1).all()
        assert (df_qc.loc[nan_mask, "quality_flag"].astype(str) == "MISSING").all()

    nsw_clean = load_aemo_data("NSW1", drop_missing=True)
    assert len(nsw_clean) == EXPECTED_COUNTS["NSW1"] - EXPECTED_MISSING["NSW1"]
    assert int(nsw_clean["load_mw"].isna().sum()) == 0


def test_default_hides_all_qc_and_explicit_qc_shows_all() -> None:
    assert "exclude_emergency" not in inspect.signature(load_aemo_data).parameters
    assert "exclude_emergency" not in inspect.signature(get_contiguous_segments).parameters
    assert VALID_METRICS == ("load_mw", "rooftop_pv_mw", "gross_load_mw")

    removed_cols = {"is_emergency_closure", "emergency_event_category", "emergency_scope"}
    assert removed_cols.isdisjoint(TRAIN_COLUMNS)
    assert removed_cols.isdisjoint(ALL_COLUMNS)

    # All electricity and PV QC columns must be hidden by default across all metric selections
    for metric_arg in (None, "load_mw", "rooftop_pv_mw", "gross_load_mw", ["load_mw", "rooftop_pv_mw"], "all"):
        df_default = load_aemo_data("NSW1", start="2024-01-01", end="2024-01-02", metrics=metric_arg)
        assert set(QC_COLUMNS).isdisjoint(df_default.columns), (
            f"QC columns leaked for metrics={metric_arg!r}: {set(QC_COLUMNS) & set(df_default.columns)}"
        )
        for pv_qc_col in ("pv_quality_flag", "pv_mean_qi", "pv_interval_count"):
            assert pv_qc_col not in df_default.columns
        for elec_qc_col in ("is_missing", "quality_flag", "raw_interval_min", "sample_count", "source_file", "version"):
            assert elec_qc_col not in df_default.columns

    df_train = load_aemo_data("NSW1", start="2025-01-01", end="2025-01-02")
    assert len(TRAIN_COLUMNS) == 11
    assert list(df_train.columns) == TRAIN_COLUMNS

    # Explicit include_qc=True or full_qc=True exposes all 17 QC columns
    df_qc = load_aemo_data("NSW1", start="2025-01-01", end="2025-01-02", metrics="all", include_qc=True)
    df_full = load_aemo_data("NSW1", start="2025-01-01", end="2025-01-02", metrics="all", full_qc=True)
    assert len(QC_COLUMNS) == 17
    assert len(ALL_COLUMNS) == 30
    assert list(df_qc.columns) == ALL_COLUMNS
    assert list(df_full.columns) == ALL_COLUMNS
    assert set(QC_COLUMNS).issubset(df_qc.columns)

    ref = importlib.resources.files("loadpulse_data").joinpath("data", DATA_FILENAME)
    with importlib.resources.as_file(ref) as parquet_path:
        schema = pq.read_schema(parquet_path)
    assert list(df_full.columns) == list(schema.names)

    for bad_flag in ("yes", 1):
        with pytest.raises(ValueError):
            load_aemo_data("NSW1", include_qc=bad_flag)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            load_aemo_data("NSW1", full_qc=bad_flag)  # type: ignore[arg-type]


def test_pv_and_gross_load_metrics_and_identity() -> None:
    for region in VALID_REGIONS:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            df_all = load_aemo_data(region, start=PV_ACTUAL_START_UTC, metrics="all")
            df_pv = load_aemo_data(region, start=PV_ACTUAL_START_UTC, metrics="rooftop_pv_mw")
            df_gross = load_aemo_data(region, start=PV_ACTUAL_START_UTC, metrics="gross_load_mw")
            df_pair = load_aemo_data(
                region, start="2024-01-01", end="2024-01-31", metrics=["load_mw", "rooftop_pv_mw"]
            )
        assert len(caught) == 0, f"Unexpected warning on post-boundary PV query for {region}"

        assert len(df_all) == 90_264
        assert "rooftop_pv_mw" in df_pv.columns
        assert "load_mw" not in df_pv.columns
        assert "gross_load_mw" not in df_pv.columns
        assert "gross_load_mw" in df_gross.columns
        assert "load_mw" not in df_gross.columns
        assert "load_mw" in df_pair.columns and "rooftop_pv_mw" in df_pair.columns

        valid = df_all.dropna(subset=["rooftop_pv_mw", "gross_load_mw"])
        assert len(valid) == 90_264 - EXPECTED_PV_MISSING[region]
        assert (valid["rooftop_pv_mw"] >= 0.0).all()
        diff = (valid["gross_load_mw"] - (valid["load_mw"] + valid["rooftop_pv_mw"])).abs().max()
        assert diff < 1e-9

    for bad_metrics in ("invalid_metric", "", [], 123, True, ["load_mw", "unknown"]):
        with pytest.raises(ValueError):
            load_aemo_data("NSW1", start="2024-01-01", metrics=bad_metrics)  # type: ignore[arg-type]


def test_pv_boundary_guardrails_error_and_warning() -> None:
    # 1. Wholly pre-boundary queries for PV/gross_load must raise ValueError
    pre_cases = [
        {"year": 2015, "metrics": "rooftop_pv_mw"},
        {"year": 2015, "metrics": "gross_load_mw"},
        {"start": "2010-01-01", "end": "2016-07-31T13:00:00+00:00", "metrics": "rooftop_pv_mw"},
        {"end": "2016-07-30", "metrics": "gross_load_mw"},
        {"year": 2016, "end": "2016-06-30", "metrics": "all"},
        {"year": [2014, 2015], "metrics": ["load_mw", "gross_load_mw"]},
    ]
    for kwargs in pre_cases:
        with pytest.raises(ValueError) as exc_info:
            load_aemo_data("NSW1", **kwargs)
        msg = str(exc_info.value)
        assert "2016-07-31T14:00:00Z" in msg
        assert "2016-08-01 00:00" in msg

    # 2. Exact boundary start must succeed with zero warnings
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        df_exact = load_aemo_data(
            "NSW1",
            start="2016-07-31T14:00:00+00:00",
            end="2016-07-31T16:00:00+00:00",
            metrics="all",
        )
    assert len(caught) == 0
    assert len(df_exact) == 3
    assert df_exact["rooftop_pv_mw"].notna().all()
    assert df_exact["gross_load_mw"].notna().all()

    # 3. Cross-boundary queries must emit UserWarning and keep pre-boundary PV/gross_load as NaN
    with pytest.warns(UserWarning) as w_rec:
        df_cross = load_aemo_data(
            "NSW1",
            start="2016-07-31T13:00:00+00:00",
            end="2016-07-31T15:00:00+00:00",
            metrics="all",
        )
    assert any("2016-07-31T14:00:00Z" in str(w.message) for w in w_rec)
    assert len(df_cross) == 3
    assert pd.isna(df_cross.loc[0, "rooftop_pv_mw"])
    assert pd.isna(df_cross.loc[0, "gross_load_mw"])
    assert pd.notna(df_cross.loc[0, "load_mw"])
    assert df_cross.loc[1:, "rooftop_pv_mw"].notna().all()
    assert df_cross.loc[1:, "gross_load_mw"].notna().all()

    with pytest.warns(UserWarning):
        df_2016 = load_aemo_data("NSW1", year=2016, metrics="rooftop_pv_mw")
    pre_mask = df_2016["timestamp_utc"] < PV_ACTUAL_START_UTC
    post_mask = df_2016["timestamp_utc"] >= PV_ACTUAL_START_UTC
    assert df_2016.loc[pre_mask, "rooftop_pv_mw"].isna().all()
    assert df_2016.loc[post_mask, "rooftop_pv_mw"].notna().any()

    with pytest.warns(UserWarning):
        df_full_span = load_aemo_data("TAS1", metrics="gross_load_mw")
    assert len(df_full_span) == EXPECTED_COUNTS["TAS1"]


def test_pv_missing_hours_honest_nan_no_zero_fill() -> None:
    total_missing = 0
    for region in VALID_REGIONS:
        df = load_aemo_data(region, start=PV_ACTUAL_START_UTC, metrics="all", include_qc=True)
        pv_na = df["rooftop_pv_mw"].isna()
        gross_na = df["gross_load_mw"].isna()
        assert pv_na.equals(gross_na)
        assert int(pv_na.sum()) == EXPECTED_PV_MISSING[region]
        assert (df.loc[pv_na, "pv_quality_flag"].astype(str) == "MISSING").all()
        assert df.loc[pv_na, "load_mw"].notna().all()
        assert (df.loc[pv_na, "pv_interval_count"] == 0).all()
        total_missing += int(pv_na.sum())

        df_dropped = load_aemo_data(region, start=PV_ACTUAL_START_UTC, metrics="all", drop_missing=True)
        assert len(df_dropped) == len(df) - EXPECTED_PV_MISSING[region]
        assert int(df_dropped["rooftop_pv_mw"].isna().sum()) == 0
        assert int(df_dropped["gross_load_mw"].isna().sum()) == 0

    assert total_missing == 143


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
        with pytest.raises(ValueError):
            load_aemo_data("NSW1", year=bad_year)  # type: ignore[arg-type]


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
        with pytest.raises(ValueError):
            load_aemo_data("NSW1", **bad_kwargs)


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
    assert len(df_train_alias.columns) == 17
    assert list(df_train_alias.columns) == TRAIN_COLUMNS + expected_tail
    assert df_train_alias["load_value"].rename(None).equals(df_train_alias["load_mw"].rename(None))
    assert df_train_alias["date"].rename(None).equals(df_train_alias["local_date"].rename(None))
    assert df_train_alias["hour"].rename(None).equals(df_train_alias["local_hour"].rename(None))
    assert (df_train_alias["timezone"] == "Australia/Sydney").all()
    assert (df_train_alias["unit"] == "MW").all()

    df_pv_alias = load_aemo_data(
        "NSW1", start="2025-01-01", end="2025-01-02", metrics="rooftop_pv_mw", include_wp1_aliases=True
    )
    assert len(df_pv_alias.columns) == 17
    assert "load_value" in df_pv_alias.columns

    df_full_alias = load_aemo_data(
        "NSW1",
        start="2025-01-01",
        end="2025-01-02",
        metrics="all",
        full_qc=True,
        include_wp1_aliases=True,
    )
    assert len(df_full_alias.columns) == 35
    assert len(set(df_full_alias.columns)) == 35


def test_contiguous_segments_strict_hourly_and_pv_metric() -> None:
    expected_cols = ["segment_id", "region_id", "start_utc", "end_utc", "n_hours", "n_days"]
    one_hour = pd.Timedelta(hours=1)

    for region in VALID_REGIONS:
        full_df = load_aemo_data(region, include_qc=True)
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

    # PV contiguous segments must exclude PV missing hours and emit zero warnings
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        pv_segs = get_contiguous_segments("NSW1", min_hours=1, metric="rooftop_pv_mw")
    assert len(caught) == 0
    assert int(pv_segs["n_hours"].sum()) == 90_264 - EXPECTED_PV_MISSING["NSW1"]
    assert pv_segs["start_utc"].min() >= PV_ACTUAL_START_UTC


def test_contiguous_segments_min_hours_and_exclusions() -> None:
    segs_all = get_contiguous_segments("NSW1", min_hours=1)
    assert int(segs_all["n_hours"].sum()) == EXPECTED_COUNTS["NSW1"] - EXPECTED_MISSING["NSW1"]

    full_df = load_aemo_data("NSW1", include_qc=True)
    segs_no_covid = get_contiguous_segments("NSW1", exclude_covid=True, min_hours=24)
    for row in segs_no_covid.itertuples(index=False):
        sub = full_df.loc[
            (full_df["timestamp_utc"] >= row.start_utc)
            & (full_df["timestamp_utc"] <= row.end_utc)
        ]
        assert int((sub["is_covid_period"] == 1).sum()) == 0
        assert int((sub["is_missing"] == 1).sum()) == 0

    for bad_min in (0, -1, True):
        with pytest.raises(ValueError):
            get_contiguous_segments("NSW1", min_hours=bad_min)  # type: ignore[arg-type]

    for bad_metric in ("unknown", 123):
        with pytest.raises(ValueError):
            get_contiguous_segments("NSW1", metric=bad_metric)  # type: ignore[arg-type]


def test_invalid_region_and_case_normalization() -> None:
    for bad_region in ("WA1", "XYZ", "NSW1,VIC1", "", "   ", None, ["NSW1"], 123):
        for fn in (load_aemo_data, get_contiguous_segments):
            with pytest.raises(ValueError):
                fn(bad_region)  # type: ignore[arg-type]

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
        "NSW1",
        start="2099-01-01",
        end="2099-01-02",
        metrics="all",
        full_qc=True,
        include_wp1_aliases=True,
    )
    assert df_empty_full.empty
    assert len(df_empty_full.columns) == 35


def main() -> int:
    return pytest.main([__file__])


if __name__ == "__main__":
    sys.exit(main())
