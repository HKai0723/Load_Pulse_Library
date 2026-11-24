"""AEMO NEM 五大調度區逐小時負載資料讀取與稽核工具模組。"""

from __future__ import annotations

import hashlib
import importlib.metadata
import importlib.resources
import numbers
import re
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

_PACKAGE_VERSION_FALLBACK = "2.1.0"

DATA_FILENAME = "AU_AEMO_NEM_hourly_1999_2026_full_qc.parquet"

VALID_REGIONS: tuple[str, ...] = ("NSW1", "QLD1", "SA1", "TAS1", "VIC1")

VALID_DAY_TYPES: tuple[str, ...] = ("WEEKDAY", "WEEKEND", "PUBLIC_HOLIDAY")

TRAIN_COLUMNS: list[str] = [
    "region_id",
    "timestamp_utc",
    "local_date",
    "local_hour",
    "day_of_week",
    "is_weekend",
    "is_dst",
    "load_mw",
    "day_type",
    "is_public_holiday",
    "is_covid_period",
    "is_missing",
    "quality_flag",
]

ALL_COLUMNS: list[str] = [
    *TRAIN_COLUMNS,
    "iana_tz",
    "timestamp_local",
    "raw_interval_min",
    "sample_count",
    "expected_samples",
    "is_partial_hour",
    "is_duplicate",
    "is_dst_transition",
    "holiday_name",
    "source_file",
    "source_file_sha256",
    "version",
]

WP1_ALIAS_COLUMNS: list[str] = [
    "load_value",
    "date",
    "hour",
    "timezone",
    "is_dst_transition",
    "unit",
]

_META_KEYS: tuple[str, ...] = (
    "pipeline_version",
    "master_sources_sha256",
    "input_raw_parquet_sha256",
    "external_holidays_sha256",
    "generated_at_utc",
)

_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@contextmanager
def _data_path() -> Iterator[Path]:
    """透過 importlib.resources 定位內嵌 Parquet 檔案實體路徑。"""
    ref = importlib.resources.files("loadpulse_data").joinpath("data", DATA_FILENAME)
    with importlib.resources.as_file(ref) as path:
        if not path.is_file():
            raise FileNotFoundError(
                f"找不到內嵌資料檔 {DATA_FILENAME}（解析路徑：{path}）。"
            )
        yield path


def _sha256_file(path: Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    """分塊計算檔案 SHA-256 十六進位雜湊值。"""
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def _validate_region(region: Any) -> str:
    """強制單一調度區檢核，防止跨時區誤混。"""
    if not isinstance(region, str):
        raise ValueError(
            f"region 必須為單一調度區字串 {VALID_REGIONS}，收到型別 {type(region).__name__}: {region!r}。"
        )
    normalized = region.strip().upper()
    if normalized not in VALID_REGIONS:
        raise ValueError(
            f"無效的調度區 region={region!r}；必須為 {VALID_REGIONS} 之一（禁止跨區同時載入以避免時區混淆）。"
        )
    return normalized


def _to_utc(value: str | pd.Timestamp | datetime | None, *, is_end: bool) -> pd.Timestamp | None:
    """將輸入時間正規化為 UTC Timestamp；純日期 end 自動延伸至 23:59:59+00:00。"""
    if value is None:
        return None

    date_only = False
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise ValueError("時間參數不可為空字串。")
        date_only = _DATE_ONLY_RE.match(stripped) is not None
        try:
            ts = pd.Timestamp(stripped)
        except (ValueError, TypeError) as exc:
            raise ValueError(f"無法解析時間字串 {value!r}：{exc}") from exc
    elif isinstance(value, (pd.Timestamp, datetime)):
        ts = pd.Timestamp(value)
    else:
        raise ValueError(
            f"時間參數僅支援 str、pd.Timestamp 或 None，收到 {type(value).__name__}: {value!r}。"
        )

    if pd.isna(ts):
        raise ValueError(f"時間參數不可為 NaT：{value!r}。")

    if is_end and date_only:
        ts = ts + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)

    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def _normalize_years(year: int | Sequence[int] | None) -> list[int] | None:
    """驗證並正規化年份參數為不重複的整數清單。"""
    if year is None:
        return None
    if isinstance(year, (bool, str, bytes)):
        raise ValueError(f"year 必須為整數或整數序列，收到 {type(year).__name__}: {year!r}。")
    if isinstance(year, numbers.Integral):
        y = int(year)
        if y < 1:
            raise ValueError(f"year 必須為正整數，收到 {year!r}。")
        return [y]
    if isinstance(year, Iterable):
        years: list[int] = []
        seen: set[int] = set()
        for item in year:
            if isinstance(item, bool) or not isinstance(item, numbers.Integral):
                raise ValueError(
                    f"year 序列內所有元素皆須為整數，收到 {type(item).__name__}: {item!r}。"
                )
            y = int(item)
            if y < 1:
                raise ValueError(f"year 序列內所有年份皆須為正整數，收到 {item!r}。")
            if y not in seen:
                seen.add(y)
                years.append(y)
        if not years:
            raise ValueError("year 序列不可為空。")
        return years
    raise ValueError(f"year 必須為整數、整數序列或 None，收到 {type(year).__name__}: {year!r}。")


def load_aemo_data(
    region: str,
    start: str | pd.Timestamp | None = None,
    end: str | pd.Timestamp | None = None,
    year: int | Sequence[int] | None = None,
    full_qc: bool = False,
    exclude_covid: bool = False,
    drop_missing: bool = False,
    zero_indexed_dow: bool = False,
    include_wp1_aliases: bool = False,
) -> pd.DataFrame:
    """讀取單一澳洲 AEMO NEM 調度區的逐小時負載資料。

    Args:
        region: 調度區代碼，不分大小寫，必須為 NSW1、QLD1、SA1、TAS1、VIC1 之一。
        start: 起始 UTC 時間（含），支援 ISO 字串或 pd.Timestamp；無時區字串視為 UTC。
        end: 結束 UTC 時間（含）；若為純日期字串如 "2025-12-31"，自動延伸至 23:59:59+00:00。
        year: 指定篩選的單一 UTC 年份（例如 2024）或年份序列（例如 [2023, 2024]）。
        full_qc: 若為 True 輸出全部 25 個稽核欄位；預設 False 僅輸出 13 個主訓練欄位。
        exclude_covid: 若為 True，排除 is_covid_period == 1 之列。
        drop_missing: 若為 True，移除 is_missing == 1 之缺失列；預設 False 忠實保留 NaN。
        zero_indexed_dow: 若為 True，將 day_of_week 由 ISO 1–7 轉為 0=Mon..6=Sun（int8）。
        include_wp1_aliases: 若為 True，額外附加下游診斷介面相容之別名欄位。

    Returns:
        依 timestamp_utc 升冪排序並重設索引的 DataFrame。
    """
    region_norm = _validate_region(region)
    start_ts = _to_utc(start, is_end=False)
    end_ts = _to_utc(end, is_end=True)
    years = _normalize_years(year)

    if start_ts is not None and end_ts is not None and start_ts > end_ts:
        raise ValueError(
            f"起始時間 start ({start_ts.isoformat()}) 不可晚於結束時間 end ({end_ts.isoformat()})。"
        )

    with _data_path() as parquet_path:
        table = pq.read_table(parquet_path, filters=[("region_id", "==", region_norm)])

    df = table.to_pandas()
    df = df.sort_values("timestamp_utc", kind="mergesort").reset_index(drop=True)

    mask = pd.Series(True, index=df.index, dtype=bool)
    if start_ts is not None:
        mask &= df["timestamp_utc"] >= start_ts
    if end_ts is not None:
        mask &= df["timestamp_utc"] <= end_ts
    if years is not None:
        mask &= df["timestamp_utc"].dt.year.isin(years)
    if exclude_covid:
        mask &= df["is_covid_period"] == 0
    if drop_missing:
        mask &= df["is_missing"] == 0

    df = df.loc[mask].reset_index(drop=True)

    if zero_indexed_dow:
        df["day_of_week"] = (df["day_of_week"].astype("int16") - 1).astype("int8")

    selected_cols = list(ALL_COLUMNS) if full_qc else list(TRAIN_COLUMNS)
    out = df[selected_cols].copy()

    if include_wp1_aliases:
        out["load_value"] = df["load_mw"]
        out["date"] = df["local_date"]
        out["hour"] = df["local_hour"]
        out["timezone"] = df["iana_tz"].astype(str)
        if "is_dst_transition" not in out.columns:
            out["is_dst_transition"] = df["is_dst_transition"]
        out["unit"] = "MW"

    return out.reset_index(drop=True)


def get_contiguous_segments(
    region: str,
    exclude_covid: bool = False,
    min_hours: int = 24,
) -> pd.DataFrame:
    """查詢指定調度區內所有嚴格連續 1 小時步長且無缺值的時間區段。

    Args:
        region: 調度區代碼（NSW1、QLD1、SA1、TAS1、VIC1）。
        exclude_covid: 若為 True，排除 COVID-19 期間並重新切分連續區段。
        min_hours: 最短連續小時數門檻（預設 24）。

    Returns:
        含 segment_id、region_id、start_utc、end_utc、n_hours、n_days 之摘要表，
        依 n_hours 降冪排序（同長度依 start_utc 升冪）。
    """
    region_norm = _validate_region(region)
    if isinstance(min_hours, bool) or not isinstance(min_hours, int) or min_hours < 1:
        raise ValueError(f"min_hours 必須為大於等於 1 的整數，收到 {min_hours!r}。")

    df = load_aemo_data(
        region_norm,
        exclude_covid=exclude_covid,
        drop_missing=True,
    )
    df = df.loc[df["is_missing"] == 0].reset_index(drop=True)

    empty_columns = {
        "segment_id": pd.Series(dtype="int64"),
        "region_id": pd.Series(dtype="str"),
        "start_utc": pd.Series(dtype="datetime64[ms, UTC]"),
        "end_utc": pd.Series(dtype="datetime64[ms, UTC]"),
        "n_hours": pd.Series(dtype="int64"),
        "n_days": pd.Series(dtype="float64"),
    }
    if df.empty:
        return pd.DataFrame(empty_columns)

    seg_key = (df["timestamp_utc"].diff() != pd.Timedelta(hours=1)).cumsum()
    grouped = df.groupby(seg_key, sort=False)["timestamp_utc"].agg(
        start_utc="min",
        end_utc="max",
        n_hours="size",
    )
    grouped = grouped.loc[grouped["n_hours"] >= min_hours].copy()
    if grouped.empty:
        return pd.DataFrame(empty_columns)

    grouped["n_days"] = (grouped["n_hours"] / 24.0).round(2)
    grouped = grouped.sort_values(
        ["n_hours", "start_utc"], ascending=[False, True]
    ).reset_index(drop=True)

    grouped.insert(0, "region_id", region_norm)
    grouped.insert(0, "segment_id", range(len(grouped)))
    grouped["segment_id"] = grouped["segment_id"].astype("int64")
    grouped["n_hours"] = grouped["n_hours"].astype("int64")
    return grouped[["segment_id", "region_id", "start_utc", "end_utc", "n_hours", "n_days"]]


def get_dataset_info() -> dict[str, Any]:
    """讀取內嵌 Parquet 元數據、檔案 SHA-256 與各調度區覆蓋範圍統計。"""
    try:
        package_version = importlib.metadata.version("loadpulse-data")
    except importlib.metadata.PackageNotFoundError:
        package_version = _PACKAGE_VERSION_FALLBACK

    with _data_path() as parquet_path:
        parquet_sha256 = _sha256_file(parquet_path)
        schema = pq.read_schema(parquet_path)
        raw_meta = schema.metadata or {}
        meta = {
            key: (
                raw_meta[key.encode("utf-8")].decode("utf-8")
                if key.encode("utf-8") in raw_meta
                else None
            )
            for key in _META_KEYS
        }
        table = pq.read_table(
            parquet_path,
            columns=["region_id", "timestamp_utc", "is_missing", "version"],
        )

    df = table.to_pandas()
    versions = sorted(str(v) for v in df["version"].dropna().unique())
    if len(versions) == 1:
        dataset_version: str | list[str] | None = versions[0]
    elif versions:
        dataset_version = versions
    else:
        dataset_version = None

    regions: dict[str, dict[str, Any]] = {}
    grouped = df.groupby("region_id", observed=True)
    for region_id in VALID_REGIONS:
        if region_id not in grouped.groups:
            continue
        sub = grouped.get_group(region_id)
        regions[region_id] = {
            "rows": int(len(sub)),
            "start_utc": sub["timestamp_utc"].min().isoformat(),
            "end_utc": sub["timestamp_utc"].max().isoformat(),
            "missing_hours": int(sub["is_missing"].sum()),
        }

    return {
        "package_version": package_version,
        "dataset_version": dataset_version,
        "pipeline_version": meta["pipeline_version"],
        "parquet_sha256": parquet_sha256,
        "master_sources_sha256": meta["master_sources_sha256"],
        "input_raw_parquet_sha256": meta["input_raw_parquet_sha256"],
        "external_holidays_sha256": meta["external_holidays_sha256"],
        "generated_at_utc": meta["generated_at_utc"],
        "total_rows": int(len(df)),
        "n_columns": int(len(schema.names)),
        "data_file": DATA_FILENAME,
        "regions": regions,
    }
