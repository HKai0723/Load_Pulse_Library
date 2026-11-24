# 變更紀錄（Changelog）

本文件紀錄 `loadpulse-data` 套件與內嵌 AEMO NEM 逐小時負載資料集之版本異動。

## 2026-11-24 (v2.1.0)

### 新增
- 同步並內嵌上游 `v2.1.0` 清洗資料檔 `src/loadpulse_data/data/AU_AEMO_NEM_hourly_1999_2026_full_qc.parquet`（共 `1,160,542` 筆、25 欄）。
- `load_aemo_data()` 新增 `year: int | Sequence[int] | None = None` 參數，支援依 `timestamp_utc` 之 UTC 年份篩選單一年度或跨多年度資料（例如 `year=2024` 或 `year=[2023, 2024]`）。
- `loadpulse_data` 新增匯出常數 `VALID_DAY_TYPES = ("WEEKDAY", "WEEKEND", "PUBLIC_HOLIDAY")`。
- `get_dataset_info()` 新增 `parquet_sha256` 欄位，直接回報目前內嵌 Parquet 資料檔之 SHA-256 校驗碼；全欄位與統計摘要同步升級至 `v2.1.0`（`package_version == "2.1.0"`、`total_rows == 1160542`、`n_columns == 25`）。
- 建立繁體中文變更紀錄 `CHANGELOG.md` 並於 `README.md` 加入導覽連結。

### 修正
- 資料起始時間對齊完整 UTC 年度邊界：`NSW1`、`QLD1`、`SA1`、`VIC1` 統一自 `1999-01-01 00:00:00+00:00` 起算，`TAS1` 統一自 `2006-01-01 00:00:00+00:00` 起算，消除 1998 年與 2005 年不完整起始年份造成的跨區年份統計偏差。
- `day_type` 改採純三分類定義（`WEEKDAY`、`WEEKEND`、`PUBLIC_HOLIDAY`），並明確規範國定假日（`is_public_holiday == 1`）優先於週末（`is_weekend == 1`）。
- 同步更新 `scripts/sync_dataset.py` 預設來源／目的路徑與 25 欄 Schema 檢核清單，並更新 `README.md`、`USAGE_GUIDE.md` 與 `tests/test_loader.py` 對應範例與斷言。

### 移除
- 移除舊版資料檔 `src/loadpulse_data/data/AU_AEMO_NEM_hourly_1998_2026_full_qc.parquet`，確保套件內僅保留單一最新資料檔。
- 移除所有緊急停班事件相關欄位（`is_emergency_closure`、`emergency_event_category`、`emergency_scope`）與元資料鍵（`external_emergency_sha256`），主訓練欄位（`TRAIN_COLUMNS`）精簡為 13 欄，完整稽核欄位（`ALL_COLUMNS`）精簡為 25 欄。
- 移除 `load_aemo_data()` 與 `get_contiguous_segments()` 之 `exclude_emergency` 參數。

## 2026-11-23 (v2.0.0)

### 新增
- 初版發布 `loadpulse-data` 套件，內嵌 `AU_AEMO_NEM_hourly_1998_2026_full_qc.parquet`。
- 提供單區強制檢核讀取 `load_aemo_data()`、嚴格連續無缺口區段查詢 `get_contiguous_segments()` 與版本指紋檢視 `get_dataset_info()`。
- 建立維護者同步腳本 `scripts/sync_dataset.py`、單元測試 `tests/test_loader.py` 與使用手冊 `USAGE_GUIDE.md`。
