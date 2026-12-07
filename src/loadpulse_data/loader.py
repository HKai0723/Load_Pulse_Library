"""AEMO NEM 五大調度區逐小時電力負載與屋頂太陽能實測資料讀取與稽核工具模組。"""

from __future__ import annotations

import hashlib
import importlib.metadata
import importlib.resources
import numbers
import re
import warnings
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

_PACKAGE_VERSION_FALLBACK = "2.2.0"

DATA_FILENAME = "AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet"

VALID_REGIONS: tuple[str, ...] = ("NSW1", "QLD1", "SA1", "TAS1", "VIC1")

VALID_DAY_TYPES: tuple[str, ...] = ("WEEKDAY", "WEEKEND", "PUBLIC_HOLIDAY")

VALID_METRICS: tuple[str, ...] = ("load_mw", "rooftop_pv_mw", "gross_load_mw")

PV_ACTUAL_START_UTC: pd.Timestamp = pd.Timestamp("2016-07-31T14:00:00+00:00")
PV_ACTUAL_END_UTC: pd.Timestamp = pd.Timestamp("2026-11-17T13:00:00+00:00")

_PREFIX_COLUMNS: list[str] = [
    "region_id",
    "timestamp_utc",
    "local_date",
    "local_hour",
    "day_of_week",
    "is_weekend",
    "is_dst",
]

_SUFFIX_COLUMNS: list[str] = [
    "day_type",
    "is_public_holiday",
    "is_covid_period",
]

TRAIN_COLUMNS: list[str] = [
    *_PREFIX_COLUMNS,
    "load_mw",
    *_SUFFIX_COLUMNS,
]

QC_COLUMNS: list[str] = [
    "is_missing",
    "quality_flag",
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
    "pv_quality_flag",
    "pv_mean_qi",
    "pv_interval_count",
]

ALL_COLUMNS: list[str] = [
    *_PREFIX_COLUMNS,
    *VALID_METRICS,
    *_SUFFIX_COLUMNS,
    *QC_COLUMNS,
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
    "cleaning_policy",
    "base_full_qc_sha256",
    "rooftop_pv_bundle_sha256",
    "rooftop_pv_hourly_sha256",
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


def _normalize_metrics(metrics: str | Sequence[str] | None) -> list[str]:
    """驗證並正規化電力指標參數為不重複的指標清單。"""
    if metrics is None:
        return ["load_mw"]
    if isinstance(metrics, (bool, bytes)):
        raise ValueError(
            f"metrics 必須為指標字串、指標序列、'all' 或 None，收到 {type(metrics).__name__}: {metrics!r}。"
        )
    if isinstance(metrics, str):
        norm = metrics.strip().lower()
        if norm == "all":
            return list(VALID_METRICS)
        if norm in VALID_METRICS:
            return [norm]
        raise ValueError(
            f"無效的電力指標 metrics={metrics!r}；僅支援 {VALID_METRICS} 或 'all'。"
        )
    if isinstance(metrics, Iterable):
        selected: list[str] = []
        seen: set[str] = set()
        for item in metrics:
            if not isinstance(item, str):
                raise ValueError(
                    f"metrics 序列內所有元素皆須為字串，收到 {type(item).__name__}: {item!r}。"
                )
            norm = item.strip().lower()
            if norm == "all":
                for m in VALID_METRICS:
                    if m not in seen:
                        seen.add(m)
                        selected.append(m)
            elif norm in VALID_METRICS:
                if norm not in seen:
                    seen.add(norm)
                    selected.append(norm)
            else:
                raise ValueError(
                    f"metrics 序列包含無效指標 {item!r}；僅支援 {VALID_METRICS} 或 'all'。"
                )
        if not selected:
            raise ValueError("metrics 序列不可為空。")
        return selected
    raise ValueError(
        f"metrics 必須為指標字串、指標序列、'all' 或 None，收到 {type(metrics).__name__}: {metrics!r}。"
    )


def _check_pv_boundary(
    selected_metrics: list[str],
    region_min_ts: pd.Timestamp,
    region_max_ts: pd.Timestamp,
    start_ts: pd.Timestamp | None,
    end_ts: pd.Timestamp | None,
    years: list[int] | None,
) -> None:
    """針對 rooftop_pv_mw / gross_load_mw 執行太陽能實測起始邊界防呆檢核。"""
    pv_requested = [m for m in selected_metrics if m in ("rooftop_pv_mw", "gross_load_mw")]
    if not pv_requested:
        return

    pv_msg_base = (
        "AEMO 屋頂太陽能純電錶實測（rooftop_pv_mw / gross_load_mw）自 "
        "2016-07-31T14:00:00Z（NEM 2016-08-01 00:00）起始，"
        "1999–2016-07 僅提供 load_mw（電網調度淨負載）。"
    )

    if years is None:
        eff_start = start_ts if start_ts is not None else region_min_ts
        eff_end = end_ts if end_ts is not None else region_max_ts
    else:
        intervals: list[tuple[pd.Timestamp, pd.Timestamp]] = []
        for y in years:
            y_clamped = max(1700, min(2260, y))
            y_start = pd.Timestamp(year=y_clamped, month=1, day=1, tz="UTC")
            y_end = pd.Timestamp(
                year=y_clamped, month=12, day=31, hour=23, minute=59, second=59, tz="UTC"
            )
            lo = max(y_start, start_ts) if start_ts is not None else y_start
            hi = min(y_end, end_ts) if end_ts is not None else y_end
            if lo <= hi:
                intervals.append((lo, hi))
        if intervals:
            eff_start = min(lo for lo, _ in intervals)
            eff_end = max(hi for _, hi in intervals)
        else:
            if (end_ts is not None and end_ts < PV_ACTUAL_START_UTC) or max(years) < 2016:
                raise ValueError(
                    f"查詢區間完全早於太陽能實測起始時間（2016-07-31T14:00:00+00:00），"
                    f"無法查詢 {', '.join(pv_requested)}。{pv_msg_base}"
                )
            return

    if eff_end < PV_ACTUAL_START_UTC:
        raise ValueError(
            f"查詢區間 [{eff_start.isoformat()} ~ {eff_end.isoformat()}] 完全早於太陽能實測起始時間 "
            f"2016-07-31T14:00:00+00:00，無法查詢 {', '.join(pv_requested)}。{pv_msg_base}"
        )

    if eff_start < PV_ACTUAL_START_UTC:
        warnings.warn(
            f"查詢區間 [{eff_start.isoformat()} ~ {eff_end.isoformat()}] 橫跨太陽能實測起始邊界 "
            f"2016-07-31T14:00:00Z（NEM 2016-08-01 00:00）：邊界前時段無太陽能電錶實測紀錄，"
            f"{', '.join(pv_requested)} 將誠實保持為 NaN，不進行補 0 或內插。",
            UserWarning,
            stacklevel=3,
        )


def load_aemo_data(
    region: str,
    start: str | pd.Timestamp | datetime | None = None,
    end: str | pd.Timestamp | datetime | None = None,
    year: int | Sequence[int] | None = None,
    full_qc: bool = False,
    exclude_covid: bool = False,
    drop_missing: bool = False,
    zero_indexed_dow: bool = False,
    include_wp1_aliases: bool = False,
    metrics: str | Sequence[str] | None = None,
    include_qc: bool = False,
) -> pd.DataFrame:
    """讀取單一澳洲 AEMO NEM 調度區的逐小時電力負載與屋頂太陽能實測資料。

    Args:
        region: 調度區代碼，不分大小寫，必須為 NSW1、QLD1、SA1、TAS1、VIC1 之一。
        start: 起始 UTC 時間（含），支援 ISO 字串或 pd.Timestamp；無時區字串視為 UTC。
        end: 結束 UTC 時間（含）；若為純日期字串如 "2025-12-31"，自動延伸至 23:59:59+00:00。
        year: 指定篩選的單一 UTC 年份（例如 2024）或年份序列（例如 [2023, 2024]）。
        full_qc: 舊版相容參數，與 include_qc 等效；任一為 True 時附帶輸出全部 17 個 QC／稽核欄位。
        exclude_covid: 若為 True，排除 is_covid_period == 1 之列。
        drop_missing: 若為 True，移除所選指標存在 NaN 之缺失列；預設 False 誠實保留 NaN。
        zero_indexed_dow: 若為 True，將 day_of_week 由 ISO 1–7 轉為 0=Mon..6=Sun（int8）。
        include_wp1_aliases: 若為 True，額外附加下游診斷介面相容之別名欄位。
        metrics: 欲查詢的電力指標，可為 "load_mw"（預設）、"rooftop_pv_mw"、"gross_load_mw"、
            "all" 或上述指標名稱組成之序列；僅查詢 load_mw 時不觸發太陽能邊界防呆。
        include_qc: 若為 True 附帶輸出全部電力與太陽能 QC／稽核欄位；預設 False 隱藏所有 QC 欄位。

    Returns:
        依 timestamp_utc 升冪排序並重設索引的 DataFrame。
    """
    if not isinstance(full_qc, bool):
        raise ValueError(f"full_qc 必須為 bool，收到 {type(full_qc).__name__}: {full_qc!r}。")
    if not isinstance(include_qc, bool):
        raise ValueError(f"include_qc 必須為 bool，收到 {type(include_qc).__name__}: {include_qc!r}。")

    region_norm = _validate_region(region)
    start_ts = _to_utc(start, is_end=False)
    end_ts = _to_utc(end, is_end=True)
    years = _normalize_years(year)
    selected_metrics = _normalize_metrics(metrics)
    show_qc = full_qc or include_qc

    if start_ts is not None and end_ts is not None and start_ts > end_ts:
        raise ValueError(
            f"起始時間 start ({start_ts.isoformat()}) 不可晚於結束時間 end ({end_ts.isoformat()})。"
        )

    with _data_path() as parquet_path:
        table = pq.read_table(parquet_path, filters=[("region_id", "==", region_norm)])

    df = table.to_pandas()
    df = df.sort_values("timestamp_utc", kind="mergesort").reset_index(drop=True)

    region_min_ts = df["timestamp_utc"].iloc[0]
    region_max_ts = df["timestamp_utc"].iloc[-1]
    _check_pv_boundary(selected_metrics, region_min_ts, region_max_ts, start_ts, end_ts, years)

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
        mask &= df[selected_metrics].notna().all(axis=1)

    df = df.loc[mask].reset_index(drop=True)

    if zero_indexed_dow:
        df["day_of_week"] = (df["day_of_week"].astype("int16") - 1).astype("int8")

    selected_cols = [*_PREFIX_COLUMNS, *selected_metrics, *_SUFFIX_COLUMNS]
    if show_qc:
        selected_cols.extend(QC_COLUMNS)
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
    metric: str = "load_mw",
) -> pd.DataFrame:
    """查詢指定調度區內指定電力指標所有嚴格連續 1 小時步長且無缺值的時間區段。

    Args:
        region: 調度區代碼（NSW1、QLD1、SA1、TAS1、VIC1）。
        exclude_covid: 若為 True，排除 COVID-19 期間並重新切分連續區段。
        min_hours: 最短連續小時數門檻（預設 24）。
        metric: 檢查連續性的目標指標，須為 "load_mw"（預設）、"rooftop_pv_mw" 或 "gross_load_mw"。

    Returns:
        含 segment_id、region_id、start_utc、end_utc、n_hours、n_days 之摘要表，
        依 n_hours 降冪排序（同長度依 start_utc 升冪）。
    """
    region_norm = _validate_region(region)
    if isinstance(min_hours, bool) or not isinstance(min_hours, int) or min_hours < 1:
        raise ValueError(f"min_hours 必須為大於等於 1 的整數，收到 {min_hours!r}。")
    if not isinstance(metric, str):
        raise ValueError(f"metric 必須為單一指標字串 {VALID_METRICS}，收到 {type(metric).__name__}: {metric!r}。")
    metric_norm = metric.strip().lower()
    if metric_norm not in VALID_METRICS:
        raise ValueError(f"無效的電力指標 metric={metric!r}；僅支援 {VALID_METRICS}。")

    start_arg = PV_ACTUAL_START_UTC if metric_norm in ("rooftop_pv_mw", "gross_load_mw") else None
    df = load_aemo_data(
        region_norm,
        start=start_arg,
        metrics=metric_norm,
        exclude_covid=exclude_covid,
        drop_missing=True,
    )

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
            columns=["region_id", "timestamp_utc", "is_missing", "rooftop_pv_mw", "version"],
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
        pv_sub = sub.loc[sub["timestamp_utc"] >= PV_ACTUAL_START_UTC]
        regions[region_id] = {
            "rows": int(len(sub)),
            "start_utc": sub["timestamp_utc"].min().isoformat(),
            "end_utc": sub["timestamp_utc"].max().isoformat(),
            "missing_hours": int(sub["is_missing"].sum()),
            "pv_missing_hours": int(pv_sub["rooftop_pv_mw"].isna().sum()),
        }

    return {
        "package_version": package_version,
        "dataset_version": dataset_version,
        "pipeline_version": meta["pipeline_version"],
        "cleaning_policy": meta["cleaning_policy"],
        "parquet_sha256": parquet_sha256,
        "base_full_qc_sha256": meta["base_full_qc_sha256"],
        "rooftop_pv_bundle_sha256": meta["rooftop_pv_bundle_sha256"],
        "rooftop_pv_hourly_sha256": meta["rooftop_pv_hourly_sha256"],
        "generated_at_utc": meta["generated_at_utc"],
        "pv_actual_start_utc": PV_ACTUAL_START_UTC.isoformat(),
        "pv_actual_end_utc": PV_ACTUAL_END_UTC.isoformat(),
        "total_rows": int(len(df)),
        "n_columns": int(len(schema.names)),
        "data_file": DATA_FILENAME,
        "regions": regions,
    }
