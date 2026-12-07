# LoadPulse Data (`loadpulse-data`) 完整使用手冊

本手冊適用於使用 `loadpulse-data`（`v2.2.0`）進行澳洲電力負載與屋頂太陽能預測、時序特徵工程、異常診斷與統計分析的建模團隊與研究人員。

---

## 目錄

1. [套件定位與資料集概覽](#1-套件定位與資料集概覽)
2. [完整 API 函式規格書（Function Reference）](#2-完整-api-函式規格書function-reference)
3. [完整資料字典（預設指標欄 vs. 17 欄 QC 稽核欄）](#3-完整資料字典預設指標欄-vs-17-欄-qc-稽核欄)
4. [7 大資料物理與領域避坑注意事項](#4-7-大資料物理與領域避坑注意事項)
5. [7 套可直接複製執行的完整程式碼範例（Cookbook）](#5-7-套可直接複製執行的完整程式碼範例cookbook)
6. [常見問題 FAQ](#6-常見問題-faq)

---

## 1. 套件定位與資料集概覽

### 1.1 套件定位

`loadpulse-data` 將上游資料工程專案 [HKai0723/Load_Pulse](https://github.com/HKai0723/Load_Pulse) 所產出的澳洲國家電力市場（Australian Energy Market Operator, AEMO NEM）五大調度區逐小時混合主資料檔，封裝為可直接透過 `pip install` 安裝的標準 Python 套件：

- **零路徑相依**：資料檔 `AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet`（`12.37 MiB` / `12.97 MB`）直接內嵌於套件中，透由 `importlib.resources` 定位，安裝後於任何工作目錄皆可立即讀取。
- **三電力指標支援**：透過 `metrics=` 參數支援查詢 `load_mw`（電網調度淨負載，預設）、`rooftop_pv_mw`（屋頂太陽能純電錶實測發電量）與 `gross_load_mw`（還原總消耗量 `= load_mw + rooftop_pv_mw`），並透過 `metrics="all"` 一次取得全部三項指標。
- **太陽能實測邊界防呆**：屋頂太陽能純電錶實測紀錄自 `2016-07-31T14:00:00+00:00`（`2016-07-31T14:00:00Z` / NEM `2016-08-01 00:00`）起始。僅查詢 `load_mw` 時維持 1999–2026 全時段零阻礙讀取；請求 `rooftop_pv_mw` 或 `gross_load_mw` 且整個查詢區間早於該邊界時主動拋出 `ValueError`，橫跨邊界時發出 `UserWarning` 提醒。
- **預設隱藏所有 QC 欄位**：預設查詢結果不回傳任何既有電力 QC／稽核欄位（含 `is_missing`、`quality_flag`、`raw_interval_min`、`sample_count` 等）以及太陽能 QC 欄位（`pv_quality_flag`、`pv_mean_qi`、`pv_interval_count`）；僅當呼叫端明確設定 `include_qc=True`（或舊版等效參數 `full_qc=True`）時才一併附帶回傳。
- **單區防呆讀取與高效能切片**：強制單一調度區（`NSW1`、`QLD1`、`SA1`、`TAS1` 或 `VIC1`），底層使用 PyArrow predicate pushdown（`filters=[("region_id", "==", region)]`）僅讀取目標調度區資料，並支援 `year=` 按年切片。

### 1.2 安裝與更新

```bash
# 安裝套件（需 Python >= 3.10）
pip install git+https://github.com/HKai0723/Load_Pulse_Library.git

# 強制更新至最新版本與最新內嵌資料集
pip install --upgrade --force-reinstall git+https://github.com/HKai0723/Load_Pulse_Library.git
```

### 1.3 各調度區資料統計摘要

現行內嵌混合版資料檔 `AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet`（`pipeline_version == "2.2.0"`，內嵌列 `version == "v2.1.0+src.937f330e39c2+raw.ba37ed923620"`）總計 `1,160,542` 筆逐小時紀錄、共 `30` 欄，主鍵 `(region_id, timestamp_utc)` 嚴格唯一。

#### (A) 電網調度淨負載 `load_mw`（1999–2026，`TAS1` 自 2006 起）

| 調度區代碼 | 代表州別 | IANA 時區 | 總筆數 | 起始時間（UTC） | 結束時間（UTC） | `load_mw` 缺值小時數 | 負載最小值（MW） | 負載最大值（MW） | 負載平均值（MW） |
| :--- | :--- | :--- | ---: | :--- | :--- | ---: | ---: | ---: | ---: |
| `NSW1` | 新南威爾斯州 | `Australia/Sydney` | 244,382 | `1999-01-01T00:00:00+00:00` | `2026-11-17T13:00:00+00:00` | 4 | 2,588.47 | 14,509.95 | 8,109.21 |
| `QLD1` | 昆士蘭州 | `Australia/Brisbane` | 244,382 | `1999-01-01T00:00:00+00:00` | `2026-11-17T13:00:00+00:00` | 4 | 2,291.76 | 11,069.23 | 5,816.51 |
| `SA1` | 南澳州 | `Australia/Adelaide` | 244,382 | `1999-01-01T00:00:00+00:00` | `2026-11-17T13:00:00+00:00` | 4 | -280.12 | 3,358.57 | 1,400.96 |
| `TAS1` | 塔斯馬尼亞州 | `Australia/Hobart` | 183,014 | `2006-01-01T00:00:00+00:00` | `2026-11-17T13:00:00+00:00` | 0 | 567.49 | 1,750.06 | 1,125.39 |
| `VIC1` | 維多利亞州 | `Australia/Melbourne` | 244,382 | `1999-01-01T00:00:00+00:00` | `2026-11-17T13:00:00+00:00` | 4 | 1,266.76 | 10,466.43 | 5,299.18 |

#### (B) 屋頂太陽能實測 `rooftop_pv_mw` 與還原總消耗量 `gross_load_mw`（`2016-07-31T14:00:00+00:00` ~ `2026-11-17T13:00:00+00:00`，每區 90,264 小時，五區共 451,320 筆）

| 調度區代碼 | 有效紀錄期筆數 | PV 缺值小時數（`MISSING`） | `rooftop_pv_mw` 範圍（MW） | `rooftop_pv_mw` 均值（MW） | `gross_load_mw` 範圍（MW） | `gross_load_mw` 均值（MW） |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `NSW1` | 90,264 | 28 | `0.00` ~ `6,503.25` | 636.48 | `5,293.30` ~ `15,333.93` | 8,328.67 |
| `QLD1` | 90,264 | 28 | `0.00` ~ `5,474.83` | 671.37 | `4,746.71` ~ `12,582.38` | 6,825.76 |
| `SA1` | 90,264 | 30 | `0.00` ~ `2,062.10` | 256.57 | `23.82` ~ `3,965.07` | 1,544.59 |
| `TAS1` | 90,264 | 28 | `0.00` ~ `302.83` | 30.91 | `586.04` ~ `1,754.60` | 1,144.95 |
| `VIC1` | 90,264 | 29 | `0.00` ~ `4,284.23` | 418.64 | `2,987.43` ~ `11,596.72` | 5,277.74 |

---

## 2. 完整 API 函式規格書（Function Reference）

套件 `loadpulse_data` 公開匯出以下函式與常數：

```python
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
    __version__,
    get_contiguous_segments,
    get_dataset_info,
    load_aemo_data,
)
```

| 常數 / 屬性 | 型別 | 內容說明 |
| :--- | :--- | :--- |
| `__version__` | `str` | 套件版本字串（`"2.2.0"`） |
| `VALID_REGIONS` | `tuple[str, ...]` | 合法調度區代碼：`("NSW1", "QLD1", "SA1", "TAS1", "VIC1")` |
| `VALID_DAY_TYPES` | `tuple[str, ...]` | 合法日型分類：`("WEEKDAY", "WEEKEND", "PUBLIC_HOLIDAY")` |
| `VALID_METRICS` | `tuple[str, ...]` | 合法電力指標：`("load_mw", "rooftop_pv_mw", "gross_load_mw")` |
| `PV_ACTUAL_START_UTC` | `pd.Timestamp` | 太陽能純電錶實測起始 UTC 時間：`2016-07-31T14:00:00+00:00`（對應 NEM `2016-08-01 00:00`） |
| `PV_ACTUAL_END_UTC` | `pd.Timestamp` | 太陽能實測資料對齊結束 UTC 時間：`2026-11-17T13:00:00+00:00` |
| `TRAIN_COLUMNS` | `list[str]` | 預設查詢（`metrics=None` 且 `include_qc=False`）回傳的 11 個欄位名稱清單 |
| `QC_COLUMNS` | `list[str]` | 全部 17 個電力與太陽能 QC／稽核欄位名稱清單 |
| `ALL_COLUMNS` | `list[str]` | 完整 30 個欄位名稱清單（對應 Parquet Schema 順序） |
| `DATA_FILENAME` | `str` | 內嵌 Parquet 檔名 `"AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet"` |

---

### 2.1 `load_aemo_data()`

#### 函式簽名

```python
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
) -> pd.DataFrame
```

#### 參數規格

| 參數 | 型別 | 預設值 | 詳細行為與注意事項 |
| :--- | :--- | :--- | :--- |
| `region` | `str` | 必填 | 調度區代碼。自動去除前後空白並轉為大寫（例如 `"nsw1"` 與 `" NSW1 "` 皆視為 `"NSW1"`），必須屬於 `VALID_REGIONS`。 |
| `start` | `str \| pd.Timestamp \| datetime \| None` | `None` | 起始 UTC 時間篩選下界（包含該時點 `timestamp_utc >= start`）。無時區資訊之字串／Timestamp 一律視為 UTC；含時區之輸入則自動轉換為 UTC。 |
| `end` | `str \| pd.Timestamp \| datetime \| None` | `None` | 結束 UTC 時間篩選上界（包含該時點 `timestamp_utc <= end`）。若傳入純日期字串（`YYYY-MM-DD`，如 `"2025-12-31"`），自動延伸至當日 `"2025-12-31T23:59:59+00:00"`。 |
| `year` | `int \| Sequence[int] \| None` | `None` | 依 `timestamp_utc` 之 UTC 年份篩選單一年度（例如 `year=2024`）或多年份序列（例如 `year=[2023, 2024]`）。可與 `start`/`end` 交集併用；嚴格拒絕字串、布林值、空序列與非正整數。 |
| `full_qc` | `bool` | `False` | 舊版相容參數，與 `include_qc` 完全等效；任一為 `True` 時附帶輸出全部 17 個 `QC_COLUMNS`。 |
| `exclude_covid` | `bool` | `False` | `True` 時過濾並僅保留 `is_covid_period == 0` 之資料列（排除 `2020-01-30` 至 `2023-05-05` 疫情期間）。 |
| `drop_missing` | `bool` | `False` | `False`（預設）忠實保留所選指標的原始缺失 `NaN`，不進行任何補 `0` 或內插；`True` 時移除所選 `metrics` 中任一欄位為 `NaN` 的列。 |
| `zero_indexed_dow` | `bool` | `False` | `False`（預設）維持 ISO 8601 慣例（`1=星期一` 至 `7=星期日`）；`True` 時轉換為 `0=星期一` 至 `6=星期日`，型別維持 `int8`。 |
| `include_wp1_aliases` | `bool` | `False` | `True` 時額外附加下游診斷相容別名欄：`load_value`（複製 `load_mw`）、`date`、`hour`、`timezone`、`is_dst_transition`（僅於尚未存在時附加）、`unit`（`"MW"`）。 |
| `metrics` | `str \| Sequence[str] \| None` | `None` | 指定欲讀取的電力指標：`None` 等效 `"load_mw"`（向後相容）；亦可傳入 `"rooftop_pv_mw"`、`"gross_load_mw"`、`"all"`（展開為三指標），或由指標名稱組成的序列（如 `["load_mw", "rooftop_pv_mw"]`）。 |
| `include_qc` | `bool` | `False` | `False`（預設）隱藏全部 17 個電力與太陽能 QC 欄位；`True` 時附帶輸出全部 `QC_COLUMNS`。 |

#### 太陽能實測起始邊界防呆規則

當 `metrics` 包含 `rooftop_pv_mw` 或 `gross_load_mw`（包含 `metrics="all"`）時，函式會自動依查詢有效時間區間檢核 `PV_ACTUAL_START_UTC = 2016-07-31T14:00:00+00:00`（NEM `2016-08-01 00:00`）：

1. **僅查詢 `load_mw`（預設）**：不觸發任何太陽能邊界檢查，1999–2026 全時段正常回傳。
2. **整個查詢區間皆早於 `2016-07-31T14:00:00+00:00`**（例如 `year=2015` 或 `end="2016-07-30"`）：主動拋出 `ValueError`，明確說明 AEMO 屋頂太陽能純電錶實測自 `2016-07-31T14:00:00Z`（NEM `2016-08-01 00:00`）起始，1999–2016-07 僅提供 `load_mw`。
3. **查詢區間橫跨邊界**（起點早於 `2016-07-31T14:00:00+00:00` 且終點晚於或等於該時間，例如 `year=2016` 或未指定起止時間且 `metrics="all"`）：發出 `UserWarning` 提醒邊界前時段無實測紀錄故維持 `NaN`，並正常回傳查詢結果。
4. **查詢起點晚於或等於 `2016-07-31T14:00:00+00:00`**：正常回傳且無任何警告，紀錄期內 143 小時缺值（`MISSING`）誠實維持 `NaN`。

#### 回傳值與欄位數

- 型別：`pd.DataFrame`（依 `timestamp_utc` 升冪排序並 `reset_index(drop=True)`）。
- 欄位數量：
  - `metrics=None`（1 個指標）、`include_qc=False`：`11` 欄（`TRAIN_COLUMNS`）
  - `metrics="all"`（3 個指標）、`include_qc=False`：`13` 欄
  - `metrics="all"`、`include_qc=True`（或 `full_qc=True`）：`30` 欄（`ALL_COLUMNS`）
  - 額外啟用 `include_wp1_aliases=True`：在 `include_qc=False` 時再加 `6` 欄；在 `include_qc=True` 時再加 `5` 欄（因 `is_dst_transition` 已存在於 `QC_COLUMNS`）。

#### 例外處理

| 例外類型 | 觸發條件 |
| :--- | :--- |
| `ValueError` | `region` 非字串或無效代碼；`start`／`end` 格式錯誤或 `start > end`；`year` 非法；`metrics` 包含無效指標或為空序列；`include_qc`／`full_qc` 非 `bool`；查詢 `rooftop_pv_mw`／`gross_load_mw` 且整個時間區間早於 `2016-07-31T14:00:00+00:00`。 |
| `FileNotFoundError` | 套件內嵌 `.parquet` 資料檔遺失或損毀無法定位時。 |

---

### 2.2 `get_contiguous_segments()`

#### 函式簽名

```python
def get_contiguous_segments(
    region: str,
    exclude_covid: bool = False,
    min_hours: int = 24,
    metric: str = "load_mw",
) -> pd.DataFrame
```

#### 參數規格與行為

| 參數 | 型別 | 預設值 | 詳細行為與注意事項 |
| :--- | :--- | :--- | :--- |
| `region` | `str` | 必填 | 調度區代碼（同 `load_aemo_data`，不分大小寫）。 |
| `exclude_covid` | `bool` | `False` | `True` 時先排除 `is_covid_period == 1` 之列，再依時間連續性重新切分區段。 |
| `min_hours` | `int` | `24` | 最短連續小時數門檻（須為 `>= 1` 之整數）。 |
| `metric` | `str` | `"load_mw"` | 欲檢查連續無缺口的電力指標，須為 `"load_mw"`、`"rooftop_pv_mw"` 或 `"gross_load_mw"`。當指定太陽能相關指標時，自動從 `PV_ACTUAL_START_UTC` 起算並排除所有 PV 缺值小時。 |

回傳包含 `segment_id`、`region_id`、`start_utc`、`end_utc`、`n_hours`、`n_days` 之 `DataFrame`，依 `n_hours` 降冪排序（同長度依 `start_utc` 升冪）。

---

### 2.3 `get_dataset_info()`

```python
def get_dataset_info() -> dict[str, Any]
```

不需任何參數，讀取內嵌 Parquet 檔案的檔案 SHA-256、Schema Metadata 與各調度區統計，回傳字典鍵名如下：

| 鍵名 | 型別 | 說明 |
| :--- | :--- | :--- |
| `package_version` | `str` | 已安裝 `loadpulse-data` 套件版本（`"2.2.0"`） |
| `dataset_version` | `str` | 資料集版本指紋（`"v2.1.0+src.937f330e39c2+raw.ba37ed923620"`） |
| `pipeline_version` | `str \| None` | 上游建置管線版本（`"2.2.0"`） |
| `cleaning_policy` | `str \| None` | 屋頂太陽能清洗策略（`"DAILY > MEASUREMENT > NaN (SATELLITE strictly excluded)"`） |
| `parquet_sha256` | `str` | 內嵌 Parquet 檔案 SHA-256（前 12 碼 `bc05f8646b40`） |
| `base_full_qc_sha256` | `str \| None` | 基礎電力負載 Parquet SHA-256 校驗碼 |
| `rooftop_pv_bundle_sha256` | `str \| None` | 上游屋頂太陽能原始檔群集 SHA-256 校驗碼 |
| `rooftop_pv_hourly_sha256` | `str \| None` | 上游屋頂太陽能逐小時 Parquet SHA-256 校驗碼 |
| `generated_at_utc` | `str \| None` | Parquet 資料檔產出時間（ISO 8601 UTC 字串） |
| `pv_actual_start_utc` | `str` | `"2016-07-31T14:00:00+00:00"` |
| `pv_actual_end_utc` | `str` | `"2026-11-17T13:00:00+00:00"` |
| `total_rows` | `int` | 內嵌資料檔總列數（`1160542`） |
| `n_columns` | `int` | 內嵌資料檔總欄數（`30`） |
| `data_file` | `str` | `"AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet"` |
| `regions` | `dict[str, dict]` | 各區包含 `rows`、`start_utc`、`end_utc`、`missing_hours`、`pv_missing_hours` |

---

## 3. 完整資料字典（預設指標欄 vs. 17 欄 QC 稽核欄）

### 3.1 預設輸出基礎欄位與三電力指標（共 10 基礎欄 + 所選指標 1~3 欄）

預設（`include_qc=False`）僅輸出以下時序／特徵／指標欄位，**不含任何 QC 欄位**：

| 順序群組 | 欄位名稱 | Pandas 型別 | 單位 / 值域 | 業務定義與建模說明 |
| :--- | :--- | :--- | :--- | :--- |
| 基礎（前） | `region_id` | `category` | `NSW1`, `QLD1`, `SA1`, `TAS1`, `VIC1` | AEMO NEM 調度區代碼。 |
| 基礎（前） | `timestamp_utc` | `datetime64[ms, UTC]` | `1999-01-01 00:00` ~ `2026-11-17 13:00` UTC（`TAS1` 自 `2006-01-01`） | 嚴格單調遞增且無重複之 UTC 整點時戳（唯一時序主鍵）。 |
| 基礎（前） | `local_date` | `string` | `YYYY-MM-DD`（`1999-01-01` ~ `2026-11-18`） | 對應調度區當地民用日期字串。 |
| 基礎（前） | `local_hour` | `int8` | `0` – `23` | 對應調度區當地整數小時（`SA1` 實際對應當地 `:30` 分）。 |
| 基礎（前） | `day_of_week` | `int8` | 預設 `1`–`7`；`zero_indexed_dow=True` 時 `0`–`6` | 當地星期幾（ISO 8601 或 0 起始索引）。 |
| 基礎（前） | `is_weekend` | `int8` | `0`, `1` | 當地日期是否為週末（週六／週日為 `1`）。 |
| 基礎（前） | `is_dst` | `int8` | `0`, `1` | 該小時在當地是否處於夏令時間（`QLD1` 全期為 `0`）。 |
| 指標（選） | `load_mw` | `float64` | MW（含負值；缺失為 `NaN`） | **電網調度淨負載**（`TOTALDEMAND`）。`metrics=None` 時預設輸出。 |
| 指標（選） | `rooftop_pv_mw` | `float64` | MW（`>= 0`；`2016-07-31T14:00Z` 前或缺失時為 `NaN`） | **屋頂太陽能實測發電量**（純電錶實測：`DAILY > MEASUREMENT > NaN`）。 |
| 指標（選） | `gross_load_mw` | `float64` | MW（`= load_mw + rooftop_pv_mw`；PV 缺失時為 `NaN`） | **還原總消耗量**（真實終端總用電需求）。 |
| 基礎（後） | `day_type` | `category` | `WEEKDAY`, `WEEKEND`, `PUBLIC_HOLIDAY` | 純三分類日型標籤，採**國定假日優先於週末**規則，詳見 [3.4 節](#34-day_type-純三分類判定規則與分布)。 |
| 基礎（後） | `is_public_holiday` | `int8` | `0`, `1` | 當地日期是否為該州法定國定假日（`1=是`）。 |
| 基礎（後） | `is_covid_period` | `int8` | `0`, `1` | 是否落於 COVID-19 期間（當地日期 `2020-01-30` 至 `2023-05-05`）。 |

---

### 3.2 全部 17 個 QC 與溯源欄位（僅 `include_qc=True` 或 `full_qc=True` 輸出）

| # | 欄位名稱 | Pandas 型別 | 單位 / 值域 | 業務定義與稽核用途 |
| ---: | :--- | :--- | :--- | :--- |
| 1 | `is_missing` | `int8` | `0`, `1` | 電力負載 `load_mw` 是否完全缺乏原始 AEMO 樣本（全集 16 筆）。 |
| 2 | `quality_flag` | `category` | `OK`, `PARTIAL_HOUR`, `MISSING` | 電力負載小時聚合品質標籤（`OK`: 1,160,502；`PARTIAL_HOUR`: 24；`MISSING`: 16）。 |
| 3 | `iana_tz` | `category` | 5 州標準 IANA 時區名稱 | 該調度區 IANA 時區名稱。 |
| 4 | `timestamp_local` | `string` | ISO 8601 含時區偏移字串 | 當地帶時區偏移之精確時戳（可識別 `SA1` 半點時間與 DST 切換重複小時）。 |
| 5 | `raw_interval_min` | `int8` | `30`, `5` | 原始 AEMO 調度結算粒度（`2021-09-30 14:00 UTC` 前為 `30`，之後為 `5`）。 |
| 6 | `sample_count` | `int8` | `0` – `12` | 該小時視窗內實際收錄的電力負載原始筆數。 |
| 7 | `expected_samples` | `int8` | `2`, `12` | 該小時預期應有的電力負載原始筆數。 |
| 8 | `is_partial_hour` | `int8` | `0`, `1` | 電力負載是否為部分樣本缺漏小時（全集 24 筆）。 |
| 9 | `is_duplicate` | `int8` | `0` | 電力負載是否曾偵測重複時戳（現行版本已完成去重，全集為 `0`）。 |
| 10 | `is_dst_transition` | `int8` | `0`, `1` | 該小時是否剛好發生夏令時間切換。 |
| 11 | `holiday_name` | `category` | 字串或 `NaN` | 國定假日名稱（非假日為 `NaN`）。 |
| 12 | `source_file` | `category` | 原始 CSV 月檔名 | 上游 AEMO 電力負載原始月檔案名稱。 |
| 13 | `source_file_sha256` | `category` | 64 字元 SHA-256 | 對應 `source_file` 原始檔案之 SHA-256 校驗碼。 |
| 14 | `version` | `category` | `v2.1.0+src.937f330e39c2+raw.ba37ed923620` | 基礎電力負載序列版本指紋。 |
| 15 | `pv_quality_flag` | `category` | `NO_RECORD`, `OK`, `DEGRADED_QI`, `MISSING`, `PARTIAL` | 屋頂太陽能實測品質旗標：`NO_RECORD`（709,222 筆，2016-08 前）、`OK`（443,387 筆）、`DEGRADED_QI`（7,779 筆）、`MISSING`（143 筆，含純衛星時段）、`PARTIAL`（11 筆）。 |
| 16 | `pv_mean_qi` | `float64` | `0.7` – `1.0`（或 `NaN`） | 屋頂太陽能小時內有效半小時觀測之平均品質指標（Quality Indicator）。 |
| 17 | `pv_interval_count` | `int8` | `0`, `1`, `2` | 屋頂太陽能小時內採計的 30 分鐘實測筆數（`2`: 451,166；`1`: 11；`0`: 709,365）。 |

---

### 3.3 `include_wp1_aliases=True` 附加別名欄位對照表

設定 `include_wp1_aliases=True` 時，函式會保留已選欄位並在右側附加以下別名欄：

| 附加別名欄 | 來源對映 | 型別 | 備註 |
| :--- | :--- | :--- | :--- |
| `load_value` | 複製自 `load_mw` | `float64` | 負載數值（保留 `NaN`） |
| `date` | 複製自 `local_date` | `string` | 當地日期（`YYYY-MM-DD`） |
| `hour` | 複製自 `local_hour` | `int8` | 當地小時（`0`–`23`） |
| `timezone` | 轉字串自 `iana_tz` | `str` | 如 `"Australia/Sydney"` |
| `is_dst_transition` | 複製自 `is_dst_transition` | `int8` | 若已開啟 `include_qc=True` / `full_qc=True`，則不重複附加 |
| `unit` | 常數 `"MW"` | `str` | 全欄位固定填入 `"MW"` |

---

### 3.4 `day_type` 純三分類判定規則與分布

`day_type` 採純三分類（`WEEKDAY`、`WEEKEND`、`PUBLIC_HOLIDAY`），並嚴格採取**國定假日優先於週末**的判定順序。全資料集 `1,160,542` 筆實測分布如下：

| 優先順序 | `day_type` 類別 | `is_public_holiday` | `is_weekend` | 全集筆數 | 說明 |
| :---: | :--- | :---: | :---: | ---: | :--- |
| 1 | `PUBLIC_HOLIDAY` | `1` | `0` 或 `1` | 36,158 | 法定國定假日（含平日假日 29,814 筆與落於週末之假日 6,344 筆；優先於 `WEEKEND`）。 |
| 2 | `WEEKEND` | `0` | `1` | 325,301 | 一般週末（非國定假日之週六或週日）。 |
| 3 | `WEEKDAY` | `0` | `0` | 799,083 | 一般工作日（模型訓練之常態基準日）。 |

---

## 4. 7 大資料物理與領域避坑注意事項

### 坑 1：`SA1` 淨負載可合法下探至 `-280.12 MW`（比較 `load_mw` vs. `gross_load_mw`）

- **現象**：南澳州（`SA1`）屋頂太陽能滲透率極高，晴朗正午淨負載 `load_mw` 可低至 **`-280.1192 MW`**（`2025-12-25 03:00 UTC`）。相對地，加回屋頂太陽能實測後的還原總消耗量 `gross_load_mw` 在 `SA1` 有效紀錄期內最小值為 **`+23.82 MW`**（恆正）。
- **避坑**：不可將 `load_mw <= 0` 視為異常值過濾或歸零，也不可直接套用未保護的 MAPE 或 `log(load_mw)`；若研究終端用電行為或需嚴格正值消耗量，請搭配 `metrics=["load_mw", "rooftop_pv_mw", "gross_load_mw"]` 進行拆解分析。

### 坑 2：`SA1` 半小時民用時差（`UTC+09:30 / +10:30`）與夏令時間切換日

- **現象**：`SA1` 整點 UTC 對應的 `timestamp_local` 落在 `:30`；實行夏令時間的四州（`NSW1`, `SA1`, `TAS1`, `VIC1`）在春秋切換日會出現重複小時或跳過小時。
- **避坑**：**嚴禁使用 `(local_date, local_hour)` 作為索引或 Lag 依據**，所有時序對齊與索引皆應以唯一單調遞增的 `timestamp_utc` 為準。

### 坑 3：完整起始年份邊界（四州 `1999-01-01` vs. `TAS1` `2006-01-01` vs. 太陽能 `2016-07-31T14:00Z`）

- **現象**：
  - `load_mw`：`NSW1`、`QLD1`、`SA1`、`VIC1` 自 `1999-01-01T00:00:00+00:00` 起算；`TAS1` 自 `2006-01-01T00:00:00+00:00` 起算。
  - `rooftop_pv_mw` 與 `gross_load_mw`：五州皆統一自 **`2016-07-31T14:00:00+00:00`**（NEM `2016-08-01 00:00`）起算，至 `2026-11-17T13:00:00+00:00` 止（每區 `90,264` 小時）。
- **避坑**：查詢屋頂太陽能或還原總消耗量時，請明確設定 `start="2016-07-31T14:00:00+00:00"`（或 `year=range(2017, 2027)`）；若查詢區間全數早於該邊界將觸發 `ValueError`，橫跨邊界則會觸發 `UserWarning`。

### 坑 4：太陽能純電錶實測政策與 `143` 小時誠實 `NaN`（嚴禁補 `0`）

- **現象**：上游 AEMO 屋頂太陽能僅採計純電錶實測（`DAILY > MEASUREMENT > NaN`），**嚴格排除所有 `SATELLITE` 衛星推估值**。因此在 `2016-07-31T14:00:00+00:00` 至 `2026-11-17T13:00:00+00:00` 有效紀錄期內，尚存 **143 小時** 缺失時段（`NSW1: 28`、`QLD1: 28`、`SA1: 30`、`TAS1: 28`、`VIC1: 29`，含純衛星時段）。
- **避坑**：這些 `MISSING` 時段（例如 `2017-12-31 14:00 UTC` 起連續缺失）可能是白天高日照時段，**絕對不可將缺失的 `rooftop_pv_mw` 補 `0`**（會與夜間自然為 0 混淆，並讓 `gross_load_mw` 被嚴重低估），亦不可未經區段檢核直接線性內插。請保留 `NaN` 並在訓練／評估時正確遮罩，或透過 `get_contiguous_segments(region, metric="rooftop_pv_mw")` 選取連續片段。

### 坑 5：`2021-10-01` 全市場 30 分鐘改 5 分鐘結算制度切換

- **現象**：澳洲電力市場於 `2021-09-30 14:00:00+00:00`（AEST `2021-10-01 00:00`）由 30 分鐘結算改為 5 分鐘結算（在 `include_qc=True` 下 `raw_interval_min` 由 `30` 變為 `5`）。注意 AEMO 屋頂太陽能實際資料仍以 30 分鐘彙總（`pv_interval_count` 滿額為 `2`）。
- **避坑**：進行 2021 年前後跨期模型評估時，應檢查結算制度切換帶來的概念飄移。

### 坑 6：`is_covid_period`（`2020-01-30 ~ 2023-05-05`）結構性需求變動

- **現象**：資料集標記 `is_covid_period == 1` 反映疫情封控造成的負載型態改變。
- **避坑**：可使用 `exclude_covid=True` 進行敏感度分析，但須注意 `get_contiguous_segments(..., exclude_covid=True)` 會在疫情起訖邊界切出斷點。

### 坑 7：真實缺值保留 `NaN` 不插補，嚴禁跨越缺口計算 Lag／滾動特徵

- **現象**：`load_mw` 在 1999–2001 年共有 16 筆缺失；`rooftop_pv_mw` 與 `gross_load_mw` 在 2016–2026 年共有 143 筆缺失。
- **避坑**：使用 `drop_missing=True` 後時間軸會跳躍，**切勿直接執行 `df[col].shift(24)`**；應先以 `(df["timestamp_utc"].diff() != pd.Timedelta(hours=1)).cumsum()` 建立連續區段鍵分組，再計算 Lag 或滾動視窗特徵。

---

## 5. 7 套可直接複製執行的完整程式碼範例（Cookbook）

以下範例皆可獨立複製執行（相容 Python 3.10+ 與 `pandas >= 2.0` / `3.0`）。

### 範例 1：基礎單區按年載入 `load_mw`（100% 向後相容，無 QC 欄）

```python
from loadpulse_data import load_aemo_data

train_df = load_aemo_data("NSW1", year=range(2018, 2024))
val_df = load_aemo_data("NSW1", year=2024)
test_df = load_aemo_data("NSW1", year=2025)

print("Columns (11):", list(train_df.columns))
print(f"Train: {len(train_df):,} rows | Val (2024): {len(val_df):,} rows | Test (2025): {len(test_df):,} rows")
```

### 範例 2：載入三電力指標並驗證 `gross_load_mw == load_mw + rooftop_pv_mw`

```python
from loadpulse_data import PV_ACTUAL_START_UTC, load_aemo_data

df_pv = load_aemo_data("SA1", start=PV_ACTUAL_START_UTC, metrics="all")
valid = df_pv.dropna(subset=["rooftop_pv_mw", "gross_load_mw"])

max_diff = (valid["gross_load_mw"] - (valid["load_mw"] + valid["rooftop_pv_mw"])).abs().max()
print("Columns (13):", list(df_pv.columns))
print("Valid PV rows:", len(valid), "| Missing PV rows (honest NaN):", int(df_pv["rooftop_pv_mw"].isna().sum()))
print("Max identity diff:", max_diff)
```

### 範例 3：太陽能起始邊界防呆（`ValueError` 與 `UserWarning` 處理示範）

```python
import warnings
from loadpulse_data import load_aemo_data

# 1. 整個區間早於 2016-07-31T14:00:00+00:00 時主動拋出 ValueError
try:
    load_aemo_data("NSW1", year=2015, metrics="rooftop_pv_mw")
except ValueError as err:
    print("Blocked pre-PV query:", err)

# 2. 橫跨邊界時發出 UserWarning 並保留邊界前為 NaN
with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter("always")
    df_2016 = load_aemo_data("NSW1", year=2016, metrics=["load_mw", "rooftop_pv_mw"])
    print("Caught warning:", caught[0].message)
    print("2016 non-null PV hours:", int(df_2016["rooftop_pv_mw"].notna().sum()))
```

### 範例 4：使用 `get_contiguous_segments()` 截取 PV／總用電連續無缺口序列

```python
import numpy as np
from numpy.lib.stride_tricks import sliding_window_view
from loadpulse_data import get_contiguous_segments, load_aemo_data

segments = get_contiguous_segments("SA1", metric="gross_load_mw", min_hours=168)
print(segments.head())

longest = segments.iloc[0]
seq_df = load_aemo_data(
    "SA1",
    start=longest["start_utc"],
    end=longest["end_utc"],
    metrics="gross_load_mw",
)
assert seq_df["gross_load_mw"].isna().sum() == 0

lookback, horizon = 168, 24
values = seq_df["gross_load_mw"].to_numpy(dtype=np.float32)
windows = sliding_window_view(values, window_shape=lookback + horizon)
X, y = windows[:, :lookback], windows[:, lookback:]
print("Sequence tensors:", X.shape, y.shape)
```

### 範例 5：安全建立 Lag 與滑動視窗特徵（保證不跨缺口）

```python
import pandas as pd
from loadpulse_data import PV_ACTUAL_START_UTC, load_aemo_data

df = load_aemo_data(
    "NSW1",
    start=PV_ACTUAL_START_UTC,
    metrics=["load_mw", "rooftop_pv_mw", "gross_load_mw"],
    drop_missing=True,
)

df["seg_id"] = (df["timestamp_utc"].diff() != pd.Timedelta(hours=1)).cumsum()
grouped = df.groupby("seg_id", sort=False)["gross_load_mw"]
df["gross_lag_1h"] = grouped.shift(1)
df["gross_lag_24h"] = grouped.shift(24)
df["gross_roll_mean_24h"] = grouped.transform(lambda s: s.shift(1).rolling(24, min_periods=24).mean())

model_df = df.dropna(subset=["gross_lag_24h", "gross_roll_mean_24h"]).reset_index(drop=True)
print("Contiguous segments:", int(df["seg_id"].nunique()), "| Training rows:", len(model_df))
```

### 範例 6：開啟 `include_qc=True` 稽核電力與太陽能品質旗標

```python
from loadpulse_data import PV_ACTUAL_START_UTC, load_aemo_data

qc_df = load_aemo_data(
    "VIC1",
    start=PV_ACTUAL_START_UTC,
    metrics="all",
    include_qc=True,
)

print("Columns (30):", len(qc_df.columns))
print("PV quality flag distribution:")
print(qc_df["pv_quality_flag"].value_counts())

print("\nPV missing timestamps in VIC1:")
print(qc_df.loc[qc_df["rooftop_pv_mw"].isna(), ["timestamp_utc", "load_mw", "pv_quality_flag", "pv_interval_count"]].head())
```

### 範例 7：透過 `get_dataset_info()` 檢核套件與 SHA-256 資料版本

```python
import json
from loadpulse_data import get_dataset_info

info = get_dataset_info()

print("套件版本:", info["package_version"])
print("管線版本:", info["pipeline_version"])
print("清洗策略:", info["cleaning_policy"])
print("總資料列數:", f"{info['total_rows']:,}", "| 總欄數:", info["n_columns"])
print("內嵌 Parquet SHA-256:", info["parquet_sha256"])
print("太陽能實測起訖 (UTC):", info["pv_actual_start_utc"], "~", info["pv_actual_end_utc"])
print("\n各調度區摘要:")
print(json.dumps(info["regions"], indent=2, ensure_ascii=False))
```

---

## 6. 常見問題 FAQ

### Q1：為何預設不再回傳 `is_missing` 與 `quality_flag` 等 QC 欄位？
為保持特徵視圖潔淨並避免模型訓練或下游客戶端意外將稽核／溯源欄位（含電力 `quality_flag`、`source_file` 及太陽能 `pv_quality_flag`、`pv_mean_qi`、`pv_interval_count`）混入訓練特徵，`v2.2.0` 預設隱藏全部 17 個 QC 欄位；需要診斷或稽核時只需傳入 `include_qc=True`（或 `full_qc=True`）即可取得完整欄位。

### Q2：為何 `rooftop_pv_mw` 與 `gross_load_mw` 在 2016-08 之前沒有數值，且 2016-08 之後仍有 143 小時 `NaN`？
AEMO 屋頂太陽能純電錶實測（`DAILY` 與 `MEASUREMENT`）自 `2016-07-31T14:00:00Z`（NEM `2016-08-01 00:00`）起始。本資料集嚴格遵守純實測原則（`DAILY > MEASUREMENT > NaN`，排除衛星估測 `SATELLITE`），故邊界前無紀錄且紀錄期內 143 小時純缺漏／純衛星時段皆誠實保留為 `NaN`，絕不補 `0` 或內插。

### Q3：為何強制每次呼叫只能讀取單一調度區？
五個調度區橫跨不同時區與夏令時間制度（如 `SA1` 半小時偏移、`QLD1` 無夏令時間）且各自定義州別國定假日，單區讀取可從源頭避免多區混合導致的時區錯位與 `.shift()` 污染。

### Q4：專案維護者該如何從上游同步 `v2.2.0` 資料集？
於本專案根目錄執行維護腳本進行比對與複製（支援 `--dry-run` 預覽）：

```bash
python scripts/sync_dataset.py --dry-run
python scripts/sync_dataset.py
```

腳本會檢核來源檔是否具備完整 30 欄 Schema 與必要 Metadata，原子寫入至 `src/loadpulse_data/data/AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet` 並二次校驗 SHA-256（前 12 碼 `bc05f8646b40`），再執行 `python -B -m pytest` 驗證全部測試通過。
