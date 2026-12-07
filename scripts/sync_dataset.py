"""Maintainer script to sync the embedded Parquet dataset from upstream Load_Pulse."""

from __future__ import annotations

import argparse
import hashlib
import os
import shutil
import sys
import tempfile
from pathlib import Path

import pyarrow.parquet as pq

DEFAULT_SOURCE = Path(
    r"C:\school\Load_Pulse\data\processed\AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet"
)
DEFAULT_DEST = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "loadpulse_data"
    / "data"
    / "AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet"
)

EXPECTED_COLUMNS: list[str] = [
    "region_id",
    "timestamp_utc",
    "local_date",
    "local_hour",
    "day_of_week",
    "is_weekend",
    "is_dst",
    "load_mw",
    "rooftop_pv_mw",
    "gross_load_mw",
    "day_type",
    "is_public_holiday",
    "is_covid_period",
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

REQUIRED_META_KEYS: tuple[str, ...] = (
    "pipeline_version",
    "cleaning_policy",
    "base_full_qc_sha256",
    "rooftop_pv_bundle_sha256",
    "rooftop_pv_hourly_sha256",
    "generated_at_utc",
)


def _sha256_file(path: Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def _inspect_parquet(path: Path) -> dict[str, object]:
    schema = pq.read_schema(path)
    raw_meta = schema.metadata or {}
    meta: dict[str, str | None] = {}
    for key in REQUIRED_META_KEYS:
        raw_val = raw_meta.get(key.encode("utf-8"))
        meta[key] = raw_val.decode("utf-8") if raw_val is not None else None

    table = pq.read_table(path, columns=["version"])
    df = table.to_pandas()
    versions = sorted(str(v) for v in df["version"].dropna().unique())
    version_str = ", ".join(versions) if versions else "<none>"

    pf = pq.ParquetFile(path)
    return {
        "columns": list(schema.names),
        "meta": meta,
        "version": version_str,
        "num_rows": int(pf.metadata.num_rows),
        "size_bytes": path.stat().st_size,
        "sha256": _sha256_file(path),
    }


def _format_mb(size_bytes: int) -> str:
    return f"{size_bytes / (1024 * 1024):.2f} MB"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Sync AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet into loadpulse_data."
    )
    parser.add_argument(
        "--source",
        type=Path,
        default=DEFAULT_SOURCE,
        help="Path to upstream processed parquet file.",
    )
    parser.add_argument(
        "--dest",
        type=Path,
        default=DEFAULT_DEST,
        help="Destination path inside src/loadpulse_data/data/.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect and compare source and destination without copying.",
    )
    args = parser.parse_args(argv)

    source: Path = args.source
    dest: Path = args.dest

    if not source.is_file():
        print(f"ERROR: Source parquet file not found: {source}", file=sys.stderr)
        return 1

    src_info = _inspect_parquet(source)
    if src_info["columns"] != EXPECTED_COLUMNS:
        print(
            "ERROR: Source schema columns do not match expected 30 columns.\n"
            f"  Expected: {EXPECTED_COLUMNS}\n"
            f"  Actual:   {src_info['columns']}",
            file=sys.stderr,
        )
        return 1

    src_meta: dict[str, str | None] = src_info["meta"]  # type: ignore[assignment]
    missing_meta = [k for k in REQUIRED_META_KEYS if not src_meta.get(k)]
    if missing_meta:
        print(
            f"ERROR: Source parquet missing required metadata keys: {missing_meta}",
            file=sys.stderr,
        )
        return 1

    if dest.is_file():
        dst_info = _inspect_parquet(dest)
        print("Current embedded dataset:")
        print(f"  path:    {dest}")
        print(f"  version: {dst_info['version']}")
        print(f"  rows:    {dst_info['num_rows']}")
        print(f"  size:    {dst_info['size_bytes']} bytes ({_format_mb(int(dst_info['size_bytes']))})")
        print(f"  sha256:  {dst_info['sha256']}")
    else:
        dst_info = None
        print(f"Current embedded dataset: <not present at {dest}>")

    print("\nSource dataset:")
    print(f"  path:    {source}")
    print(f"  version: {src_info['version']}")
    print(f"  rows:    {src_info['num_rows']}")
    print(f"  size:    {src_info['size_bytes']} bytes ({_format_mb(int(src_info['size_bytes']))})")
    print(f"  sha256:  {src_info['sha256']}")
    for key in REQUIRED_META_KEYS:
        print(f"  meta.{key}: {src_meta[key]}")

    if dst_info is not None and dst_info["sha256"] == src_info["sha256"]:
        print("\nStatus: Destination is already up to date (identical SHA-256).")
        return 0

    if args.dry_run:
        print("\nDry-run mode: no files modified.")
        return 0

    dest.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".sync_", suffix=".tmp", dir=str(dest.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        shutil.copy2(source, tmp_path)
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise

    verified_sha = _sha256_file(dest)
    if verified_sha != src_info["sha256"]:
        print(
            f"ERROR: Post-copy SHA-256 mismatch! expected={src_info['sha256']} actual={verified_sha}",
            file=sys.stderr,
        )
        return 1

    print("\nSync completed successfully:")
    print(f"  previous version: {dst_info['version'] if dst_info else '<none>'}")
    print(f"  updated version:  {src_info['version']}")
    print(f"  updated size:     {dest.stat().st_size} bytes ({_format_mb(dest.stat().st_size)})")
    print(f"  verified sha256:  {verified_sha}")
    print(
        "\nReminder: Update version in pyproject.toml and src/loadpulse_data/__init__.py "
        "if publishing a new release, then reinstall the package."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
