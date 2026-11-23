# LoadPulse Data (`loadpulse-data`) 完整使用手冊

本手冊適用於使用 `loadpulse-data`（`v2.0.0`）進行澳洲電力負載預測、時序特徵工程、異常診斷與統計分析的建模團隊與研究人員。

---

## 目錄

1. [套件定位與資料集概覽](#1-套件定位與資料集概覽)
2. [完整 API 函式規格書（Function Reference）](#2-完整-api-函式規格書function-reference)
3. [完整資料字典（14 欄訓練版 vs. 28 欄 `full_qc` 版）](#3-完整資料字典14-欄訓練版-vs-28-欄-full_qc-版)
4. [6 大資料物理與領域避坑注意事項](#4-6-大資料物理與領域避坑注意事項)
5. [6 套可直接複製執行的完整程式碼範例（Cookbook）](#5-6-套可直接複製執行的完整程式碼範例cookbook)
6. [常見問題 FAQ](#6-常見問題-faq)

---

## 1. 套件定位與資料集概覽

### 1.1 套件定位

`loadpulse-data` 將上游資料工程專案 [HKai0723/Load_Pulse](https://github.com/HKai0723/Load_Pulse) 所產出的澳洲國家電力市場（Australian Energy Market Operator, AEMO NEM）五大調度區逐小時淨調度負載主資料檔，封裝為可直接透過 `pip install` 安裝的標準 Python 套件：

- **零路徑相依**：資料檔 `AU_AEMO_NEM_hourly_1998_2026_full_qc.parquet`（約 10.65 MB）直接內嵌於套件中，透由 `importlib.resources` 定位，安裝後於任何工作目錄皆可立即讀取。
- **單區防呆讀取**：所有讀取介面強制要求一次僅指定單一調度區（`NSW1`、`QLD1`、`SA1`、`TAS1` 或 `VIC1`），從源頭杜絕多州混合造成的時區錯置與標籤衝突。
- **單一 Parquet 雙視圖設計**：
  - **預設訓練版（14 欄，`full_qc=False`）**：精簡收錄建模與基準評估所需之時戳、週期特徵、負載目標值、特殊日旗標與缺失狀態欄。
  - **完整稽核版（28 欄，`full_qc=True`）**：額外展開 IANA 時區、當地帶時區偏移時戳、原始結算粒度（30 分鐘 / 5 分鐘）、樣本完整度、夏令時間切換旗標、國定假日名稱、災害事件分類／範圍與每列原始檔案 SHA-256 溯源欄位，供誤差歸因與資料稽核使用。
- **高效能分區篩選**：底層使用 PyArrow predicate pushdown（`filters=[("region_id", "==", region)]`）僅讀取目標調度區資料，不需將五區 `1,168,495` 筆資料全部載入記憶體。

### 1.2 安裝與更新

```bash
# 安裝套件（需 Python >= 3.10）
pip install git+https://github.com/HKai0723/Load_Pulse_Library.git

# 強制更新至最新版本與最新內嵌資料集
pip install --upgrade --force-reinstall git+https://github.com/HKai0723/Load_Pulse_Library.git
```

### 1.3 各調度區資料統計摘要

現行內嵌資料版本為 `v2.0.0+src.937f330e39c2+raw.ba37ed923620`，總計 `1,168,495` 筆逐小時紀錄，主鍵 `(region_id, timestamp_utc)` 嚴格唯一：

| 調度區代碼 | 代表州別 | IANA 時區 | 總筆數 | 起始時間（UTC） | 結束時間（UTC） | 缺值小時數 | 最長連續無缺口時數 | 負載最小值（MW） | 負載最大值（MW） | 負載平均值（MW） |
| :--- | :--- | :--- | ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `NSW1` | 新南威爾斯州 | `Australia/Sydney` | 244,991 | `1998-12-06T15:00:00+00:00` | `2026-11-17T13:00:00+00:00` | 4 | 224,495 | 2,588.47 | 14,509.95 | 8,106.79 |
| `QLD1` | 昆士蘭州 | `Australia/Brisbane` | 244,991 | `1998-12-06T15:00:00+00:00` | `2026-11-17T13:00:00+00:00` | 4 | 224,495 | 2,023.65 | 11,069.23 | 5,813.10 |
| `SA1` | 南澳州 | `Australia/Adelaide` | 244,991 | `1998-12-06T15:00:00+00:00` | `2026-11-17T13:00:00+00:00` | 4 | 224,495 | -280.12 | 3,358.57 | 1,400.82 |
| `TAS1` | 塔斯馬尼亞州 | `Australia/Hobart` | 188,531 | `2005-05-16T03:00:00+00:00` | `2026-11-17T13:00:00+00:00` | 0 | 188,531 | 567.49 | 1,750.06 | 1,126.45 |
| `VIC1` | 維多利亞州 | `Australia/Melbourne` | 244,991 | `1998-12-06T15:00:00+00:00` | `2026-11-17T13:00:00+00:00` | 4 | 224,495 | 1,266.76 | 10,466.43 | 5,295.87 |

---

## 2. 完整 API 函式規格書（Function Reference）

套件 `loadpulse_data` 公開匯出以下函式與常數：

```python
from loadpulse_data import (
    ALL_COLUMNS,
    DATA_FILENAME,
    TRAIN_COLUMNS,
    VALID_REGIONS,
    __version__,
    get_contiguous_segments,
    get_dataset_info,
    load_aemo_data,
)
```

| 常數 / 屬性 | 型別 | 內容說明 |
| :--- | :--- | :--- |
| `__version__` | `str` | 套件版本字串（`"2.0.0"`） |
| `VALID_REGIONS` | `tuple[str, ...]` | 合法調度區代碼：`("NSW1", "QLD1", "SA1", "TAS1", "VIC1")` |
| `TRAIN_COLUMNS` | `list[str]` | 預設訓練版 14 個欄位名稱清單（依序） |
| `ALL_COLUMNS` | `list[str]` | 完整稽核版 28 個欄位名稱清單（依序） |
| `DATA_FILENAME` | `str` | 內嵌 Parquet 檔名 `"AU_AEMO_NEM_hourly_1998_2026_full_qc.parquet"` |

---

### 2.1 `load_aemo_data()`

#### 函式簽名

```python
def load_aemo_data(
    region: str,
    start: str | pd.Timestamp | None = None,
    end: str | pd.Timestamp | None = None,
    full_qc: bool = False,
    exclude_covid: bool = False,
    exclude_emergency: bool = False,
    drop_missing: bool = False,
    zero_indexed_dow: bool = False,
    include_wp1_aliases: bool = False,
) -> pd.DataFrame
```

#### 參數規格

| 參數 | 型別 | 預設值 | 詳細行為與注意事項 |
| :--- | :--- | :--- | :--- |
| `region` | `str` | 必填 | 調度區代碼。自動去除前後空白並轉為大寫（例如 `"nsw1"` 與 `" NSW1 "` 皆視為 `"NSW1"`），必須屬於 `VALID_REGIONS`。 |
| `start` | `str \| pd.Timestamp \| None` | `None` | 起始 UTC 時間篩選下界（包含該時點 `timestamp_utc >= start`）。支援 ISO 字串、`datetime` 或 `pd.Timestamp`；無時區資訊之字串／Timestamp 一律視為 UTC，含時區之輸入則自動轉換為 UTC。設為 `None` 時不限制起始時間。 |
| `end` | `str \| pd.Timestamp \| None` | `None` | 結束 UTC 時間篩選上界（包含該時點 `timestamp_utc <= end`）。**特殊處理**：若傳入不含時間部分的純日期字串（符合 `YYYY-MM-DD`，例如 `"2025-12-31"`），函式會自動將其延伸至當日 `"2025-12-31T23:59:59+00:00"`，以完整納入該 UTC 日期的全部 24 小時（`00:00` 至 `23:00`）。若輸入已包含時間部分（如 `"2025-12-31 12:00"`）或為 `pd.Timestamp`，則依精確時點截斷。 |
| `full_qc` | `bool` | `False` | `False` 僅回傳 `TRAIN_COLUMNS`（14 欄）；`True` 回傳 `ALL_COLUMNS`（28 欄完整稽核與溯源欄位）。 |
| `exclude_covid` | `bool` | `False` | `True` 時過濾並僅保留 `is_covid_period == 0` 之資料列（排除 `2020-01-30` 至 `2023-05-05` 疫情期間）。 |
| `exclude_emergency` | `bool` | `False` | `True` 時過濾並僅保留 `is_emergency_closure == 0` 之資料列（排除森林大火、氣旋水患、大規模停電等緊急停班事件期間）。 |
| `drop_missing` | `bool` | `False` | `False`（預設）忠實保留 `is_missing == 1` 且 `load_mw = NaN` 的原始缺失小時，不進行任何內插或填補；`True` 時移除 `is_missing == 1` 之列。 |
| `zero_indexed_dow` | `bool` | `False` | `False`（預設）維持 ISO 8601 慣例（`1=星期一` 至 `7=星期日`）；`True` 時轉換為 `0=星期一` 至 `6=星期日`，型別維持 `int8`。 |
| `include_wp1_aliases` | `bool` | `False` | `True` 時額外附加下游診斷與介面相容別名欄：`load_value`、`date`、`hour`、`timezone`、`is_dst_transition`（僅於尚未存在時附加）、`unit`。 |

#### 回傳值

- 型別：`pd.DataFrame`
- 排序與索引：嚴格依 `timestamp_utc` 升冪排序，並以 `reset_index(drop=True)` 重設為 `0..N-1` 連續整數索引。
- 欄位數量：
  - `full_qc=False, include_wp1_aliases=False`：`14` 欄
  - `full_qc=True, include_wp1_aliases=False`：`28` 欄
  - `full_qc=False, include_wp1_aliases=True`：`20` 欄（`14 + 6`）
  - `full_qc=True, include_wp1_aliases=True`：`33` 欄（`28 + 5`，因 `ALL_COLUMNS` 已含 `is_dst_transition`，不重複新增）
- 空查詢區間：若篩選條件沒有符合資料列，回傳 0 列但保留完全相同欄位結構與順序的空 `DataFrame`。

#### 例外處理

| 例外類型 | 觸發條件 |
| :--- | :--- |
| `ValueError` | `region` 非字串、空白字串、無效代碼（如 `"XYZ"`）或試圖同時傳入多區（如 `"NSW1,VIC1"`、list）；`start` 或 `end` 為空字串、`NaT`、無效時間格式或不支援型別；`start` 晚於 `end`。 |
| `FileNotFoundError` | 套件內嵌 `.parquet` 資料檔遺失或損毀無法定位時。 |

---

### 2.2 `get_contiguous_segments()`

#### 函式簽名

```python
def get_contiguous_segments(
    region: str,
    exclude_covid: bool = False,
    exclude_emergency: bool = False,
    min_hours: int = 24,
) -> pd.DataFrame
```

#### 參數規格

| 參數 | 型別 | 預設值 | 詳細行為與注意事項 |
| :--- | :--- | :--- | :--- |
| `region` | `str` | 必填 | 調度區代碼（同 `load_aemo_data`，不分大小寫）。 |
| `exclude_covid` | `bool` | `False` | `True` 時先排除 `is_covid_period == 1` 之資料列，再依時間連續性重新切分區段（因此疫情起始與結束邊界會產生斷點）。 |
| `exclude_emergency` | `bool` | `False` | `True` 時先排除 `is_emergency_closure == 1` 之資料列，再重新切分連續區段。 |
| `min_hours` | `int` | `24` | 最短連續小時數門檻（須為 `>= 1` 之整數）。僅保留 `n_hours >= min_hours` 的連續區段。 |

#### 內部邏輯與回傳值

1. 載入目標調度區資料並移除 `is_missing == 1`（及指定的疫情／緊急事件列）。
2. 依相鄰列之嚴格 1 小時步長條件 `timestamp_utc.diff() == pd.Timedelta(hours=1)` 切分所有連續無缺口區段。
3. 過濾 `n_hours >= min_hours`，依 `n_hours` 降冪排序（同長度則依 `start_utc` 升冪），並賦予從 `0` 起算的 `segment_id`。

回傳 `pd.DataFrame` 包含以下 6 個欄位：

| 欄位名稱 | 型別 | 說明 |
| :--- | :--- | :--- |
| `segment_id` | `int64` | 區段流水編號（依長度降冪由 `0` 起編） |
| `region_id` | `str` | 正規化後的調度區代碼（如 `"NSW1"`） |
| `start_utc` | `datetime64[ms, UTC]` | 該連續區段第一筆有效小時的 UTC 時戳 |
| `end_utc` | `datetime64[ms, UTC]` | 該連續區段最後一筆有效小時的 UTC 時戳 |
| `n_hours` | `int64` | 該區段包含的連續小時總數（等同 `int((end_utc - start_utc).total_seconds() // 3600) + 1`） |
| `n_days` | `float64` | 連續天數（`round(n_hours / 24, 2)`） |

#### 例外處理

| 例外類型 | 觸發條件 |
| :--- | :--- |
| `ValueError` | 無效的 `region`；`min_hours` 非整數、為 `bool` 型別（如 `True`）或小於 `1`。 |

---

### 2.3 `get_dataset_info()`

#### 函式簽名

```python
def get_dataset_info() -> dict[str, Any]
```

#### 說明與回傳結構

不需任何參數。讀取內嵌 Parquet 檔案的 Schema Metadata 與各調度區筆數統計，回傳皆為原生 Python 型別的字典，適合用於模型訓練紀錄（experiment tracking）、CI 檢查或驗證目前執行環境中的資料版本是否一致：

| 鍵名 | 型別 | 說明 |
| :--- | :--- | :--- |
| `package_version` | `str` | 已安裝 `loadpulse-data` 套件版本（來自 `importlib.metadata`） |
| `dataset_version` | `str` | 資料集版本指紋（來自資料表 `version` 欄，如 `"v2.0.0+src.937f330e39c2+raw.ba37ed923620"`） |
| `pipeline_version` | `str \| None` | 上游建置管線版本（`"2.0.0"`） |
| `master_sources_sha256` | `str \| None` | 上游原始來源清單綜合 SHA-256 雜湊值（64 字元十六進位） |
| `input_raw_parquet_sha256` | `str \| None` | 上游合併原始 Parquet SHA-256 雜湊值 |
| `external_holidays_sha256` | `str \| None` | 外部國定假日參考檔 SHA-256 雜湊值 |
| `external_emergency_sha256` | `str \| None` | 外部緊急停班事件參考檔 SHA-256 雜湊值 |
| `generated_at_utc` | `str \| None` | Parquet 資料檔產出時間（ISO 8601 UTC 字串） |
| `total_rows` | `int` | 內嵌資料檔總列數（`1168495`） |
| `n_columns` | `int` | 內嵌資料檔總欄數（`28`） |
| `data_file` | `str` | 內嵌資料檔名稱（`"AU_AEMO_NEM_hourly_1998_2026_full_qc.parquet"`） |
| `regions` | `dict[str, dict]` | 以五個調度區為鍵的巢狀字典，每區含 `rows`（`int`）、`start_utc`（ISO 字串）、`end_utc`（ISO 字串）、`missing_hours`（`int`） |

---

## 3. 完整資料字典（14 欄訓練版 vs. 28 欄 `full_qc` 版）

### 3.1 預設訓練版 14 欄（`TRAIN_COLUMNS`，`full_qc=False`）

| # | 欄位名稱 | Pandas 型別 | 單位 / 值域 | 業務定義與建模說明 |
| ---: | :--- | :--- | :--- | :--- |
| 1 | `region_id` | `category` | `NSW1`, `QLD1`, `SA1`, `TAS1`, `VIC1` | AEMO NEM 調度區代碼。因以 PyArrow `region_id` dictionary 儲存，單區讀取後類別清單仍保留五州定義。 |
| 2 | `timestamp_utc` | `datetime64[ms, UTC]` | `1998-12-06 15:00` ~ `2026-11-17 13:00` UTC | 嚴格單調遞增且無重複的 UTC 整點時戳（每筆代表該小時聚合視窗，唯一時序主鍵）。 |
| 3 | `local_date` | `string` | `YYYY-MM-DD`（`1998-12-07` ~ `2026-11-18`） | 對應調度區當地民用日期字串。用於對齊當地日曆節慶、日統計與作息週期。 |
| 4 | `local_hour` | `int8` | `0` – `23` | 對應調度區當地小時（整數部分；留意 `SA1` 實際對應當地 `:30` 分）。 |
| 5 | `day_of_week` | `int8` | 預設 `1`–`7`；`zero_indexed_dow=True` 時 `0`–`6` | 當地星期幾。預設依 ISO 8601（`1=週一` .. `7=週日`）；啟用 `zero_indexed_dow=True` 則轉為 Python 習慣之 `0=週一` .. `6=週日`。 |
| 6 | `is_weekend` | `int8` | `0`, `1` | 當地日期是否為週末（週六或週日為 `1`，週一至週五為 `0`）。 |
| 7 | `is_dst` | `int8` | `0`, `1` | 該小時在當地是否處於夏令時間（Daylight Saving Time）。`QLD1` 全期為 `0`。 |
| 8 | `load_mw` | `float64` | MW（含負值；缺失時為 `NaN`） | **預測目標值**：該調度區該小時之平均淨調度電力負載（`TOTALDEMAND`，Megawatts）。`SA1` 因太陽能滲透率高可下探負值。 |
| 9 | `day_type` | `category` | 5 類：`WEEKDAY`, `WEEKEND`, `PUBLIC_HOLIDAY`, `EMERGENCY_CLOSURE`, `BOTH` | 綜合日型分類標籤，判定規則詳見 [3.4 節](#34-day_type-五分類判定規則與分布)。 |
| 10 | `is_public_holiday` | `int8` | `0`, `1` | 當地日期是否為該州法定國定假日（`1=是`）。 |
| 11 | `is_emergency_closure` | `int8` | `0`, `1` | 當地日期是否受重大天然災害或緊急停班事件影響（`1=是`）。COVID-19 期間全數設為 `0`。 |
| 12 | `is_covid_period` | `int8` | `0`, `1` | 是否落於 WHO 認定之 COVID-19 全球緊急狀態期間（當地日期 `2020-01-30` 至 `2023-05-05`，`1=是`）。 |
| 13 | `is_missing` | `int8` | `0`, `1` | 該小時是否完全缺乏原始 AEMO 樣本（`1=缺失`，此時 `load_mw` 為 `NaN`）。全資料共 16 筆。 |
| 14 | `quality_flag` | `category` | `OK`, `PARTIAL_HOUR`, `MISSING` | 小時聚合品質標籤：`OK`（樣本完整）、`PARTIAL_HOUR`（部分樣本缺漏但仍有均值）、`MISSING`（無樣本）。 |

---

### 3.2 進階稽核與溯源額外 14 欄（僅 `full_qc=True` 輸出）

| # | 欄位名稱 | Pandas 型別 | 單位 / 值域 | 業務定義與稽核用途 |
| ---: | :--- | :--- | :--- | :--- |
| 15 | `iana_tz` | `category` | `Australia/Sydney`, `Australia/Brisbane`, `Australia/Adelaide`, `Australia/Hobart`, `Australia/Melbourne` | 該調度區標準 IANA 時區名稱。 |
| 16 | `timestamp_local` | `string` | ISO 8601 含時區偏移字串（如 `1998-12-07T02:00:00+11:00`） | 當地帶時區偏移之精確時戳。可藉此識別 `SA1` 半點時間與秋季夏令切換重複小時。 |
| 17 | `raw_interval_min` | `int8` | `30`, `5` | 原始 AEMO 調度資料時間解析度（分鐘）。`2021-09-30 14:00 UTC` 前為 `30`，之後為 `5`。 |
| 18 | `sample_count` | `int8` | `0` – `12`（實測值含 `0, 1, 2, 12`） | 該小時視窗內實際收錄到的原始結算筆數。 |
| 19 | `expected_samples` | `int8` | `2`, `12` | 該小時預期應有的原始筆數（30 分鐘制為 `2`；5 分鐘制為 `12`）。 |
| 20 | `is_partial_hour` | `int8` | `0`, `1` | `0 < sample_count < expected_samples` 時為 `1`（全資料集共 29 筆，皆集中於歷史 30 分鐘制時期）。 |
| 21 | `is_duplicate` | `int8` | `0` | 原始檔匯入後是否曾偵測到重複時戳（現行版本已完成去重，全集為 `0`）。 |
| 22 | `is_dst_transition` | `int8` | `0`, `1` | 該小時是否剛好發生夏令時間切換（`is_dst` 由 `0→1` 或 `1→0` 之轉折小時）。`NSW1`/`SA1`/`VIC1` 各 56 次、`TAS1` 43 次、`QLD1` 0 次。 |
| 23 | `holiday_name` | `category` | 字串或 `NaN`（如 `Christmas Day`, `New Year's Day`, `Australia Day`, `Good Friday`, `ANZAC Day` 等） | 若 `is_public_holiday == 1`，紀錄對應之國定假日名稱；非假日為 `NaN`。 |
| 24 | `emergency_event_category` | `category` | `BUSHFIRE`, `CYCLONE_FLOOD`, `STORM_BLACKOUT`, `OTHER_EMERGENCY`, 或 `NaN` | 重大緊急停班事件大類（全資料各類別小時數：`BUSHFIRE` 5,208、`CYCLONE_FLOOD` 1,176、`STORM_BLACKOUT` 1,104、`OTHER_EMERGENCY` 144）。 |
| 25 | `emergency_scope` | `category` | `STATEWIDE`, `METRO_CAPITAL`, 或 `NaN` | 緊急事件影響範圍：`STATEWIDE`（全州，7,152 筆）或 `METRO_CAPITAL`（首府都會區，480 筆）。 |
| 26 | `source_file` | `category` | 如 `AU_AEMO_NSW1_RAW_199812.csv` 等（共 1,603 個月檔） | 該筆小時紀錄所來自的上游 AEMO 原始月檔案名稱。 |
| 27 | `source_file_sha256` | `category` | 64 字元十六進位 SHA-256 | 對應 `source_file` 原始 CSV 檔案的 SHA-256 校驗碼，支援端到端溯源稽核。 |
| 28 | `version` | `category` | `v2.0.0+src.937f330e39c2+raw.ba37ed923620` | 資料集主版本識別字串（結合管線語意版本與來源／原始資料 SHA-256 前綴）。 |

---

### 3.3 `include_wp1_aliases=True` 附加別名欄位對照表

當 downstream 診斷工具或既有研究管線期望舊版 WP1 介面欄位名稱時，可設定 `include_wp1_aliases=True`，函式會保留原欄位並在右側附加以下欄位：

| 附加別名欄 | 來源對映 | 型別 | 備註 |
| :--- | :--- | :--- | :--- |
| `load_value` | 複製自 `load_mw` | `float64` | 負載數值（保留 `NaN`） |
| `date` | 複製自 `local_date` | `string` | 當地日期（`YYYY-MM-DD`） |
| `hour` | 複製自 `local_hour` | `int8` | 當地小時（`0`–`23`） |
| `timezone` | 轉字串自 `iana_tz` | `str` | 如 `"Australia/Sydney"` |
| `is_dst_transition` | 複製自 `is_dst_transition` | `int8` | 若 `full_qc=True` 已包含此欄，則不重複附加 |
| `unit` | 常數 `"MW"` | `str` | 全欄位固定填入 `"MW"` |

---

### 3.4 `day_type` 五分類判定規則與分布

`day_type` 整合了週末、國定假日與緊急停班三個布林旗標，全資料集 `1,168,495` 筆實測分布與判定規則如下：

| `day_type` 類別 | `is_emergency_closure` | `is_public_holiday` | `is_weekend` | 全集筆數 | 說明 |
| :--- | :---: | :---: | :---: | ---: | :--- |
| `BOTH` | `1` | `1` | `0`（註） | 168 | **同時命中法定國定假日與緊急停班事件**（例如 2019-12-25 NSW1 聖誕節森林大火、2016-12-27 SA1 Proclamation Day 大停電、2026-01-26 VIC1 國慶日森林大火）。 |
| `EMERGENCY_CLOSURE` | `1` | `0` | `0` 或 `1` | 7,464 | 非國定假日但發生緊急停班或重大災害（含平日 5,424 筆與週末 2,040 筆）。 |
| `PUBLIC_HOLIDAY` | `0` | `1` | `0` 或 `1` | 36,296 | 非緊急停班之法定國定假日（含平日 29,880 筆與週末 6,416 筆）。 |
| `WEEKEND` | `0` | `0` | `1` | 325,335 | 一般週末（非假日且非緊急事件）。 |
| `WEEKDAY` | `0` | `0` | `0` | 799,232 | 一般工作日（模型訓練之常態基準日）。 |

> 註：在目前 1998–2026 年已收錄事件中，7 日次（合計 168 小時）的 `BOTH` 皆發生於非週末的法定假日。

---

## 4. 6 大資料物理與領域避坑注意事項

在設計特徵工程、資料清洗規則或評測基準前，請務必確認已掌握以下六項電力物理與資料工程特性：

### 坑 1：`SA1` 淨負載可合法下探至 `-280.12 MW`（非異常值）

- **現象**：南澳州（`SA1`）屋頂太陽能（Distributed PV）滲透率極高，在晴朗週末或假日正午用電低谷時段，發電量會超過州內總用電需求並透過跨區聯網線反向外送。全資料集中 `SA1` 最低 `load_mw` 為 **`-280.1192 MW`**（發生於 `2025-12-25 03:00 UTC`，即當地聖誕節正午 `13:30+10:30`）。
- **避坑**：**絕對不可將 `load_mw <= 0` 視為負值錯誤、感測器故障或異常值加以過濾／歸零**；亦不可不經平移即直接對 `SA1` 的 `load_mw` 套用 `log(y)` 變換或計算未保護的 MAPE（分母接近 0 會爆炸）。評估 `SA1` 模型請改用 MAE、RMSE、sMAPE 或 NMAE（以裝機／峰值負載正規化）。

### 坑 2：`SA1` 半小時民用時差（`UTC+09:30 / +10:30`）與夏令時間切換日（`is_dst_transition`）

- **現象**：
  1. `SA1` 採用澳洲中部時間（ACST `UTC+09:30` / ACDT `UTC+10:30`），相較東澳四區有 30 分鐘時差，因此該州整點 UTC 對映的 `timestamp_local` 皆落在 `:30`（例如 `1999-03-28T02:30:00+09:30`），而 `local_hour` 僅記錄整數小時 `2`。
  2. 在實行夏令時間的四個州（`NSW1`, `SA1`, `TAS1`, `VIC1`），每年秋季調回標準時間時，當地時間的某個小時（如 `02` 點）會重複出現兩次（先 `+10:30/+11:00`，下一小時為 `+09:30/+10:00`）；春季撥快時則會直接跳過 `02` 點（如 `01:30+09:30` 下一小時為 `03:30+10:30`）。切換當小時標記為 `is_dst_transition == 1`。
  3. `QLD1`（`Australia/Brisbane`）全年度不實行夏令時間，`is_dst` 與 `is_dst_transition` 恆為 `0`。
- **避坑**：**嚴禁使用 `(local_date, local_hour)` 作為資料表索引、合併鍵或 Lag 位移依據**，否則在夏令時間切換日會發生重複鍵錯誤或 23/25 小時日長錯位。所有時序對齊與索引皆應以唯一單調遞增的 `timestamp_utc` 為準。

### 坑 3：`TAS1` 歷史資料自 `2005-05-16` 併網起算

- **現象**：塔斯馬尼亞州（`TAS1`）於 2005 年 5 月正式加入 AEMO NEM 市場，因此其資料起點為 **`2005-05-16 03:00:00+00:00`**（當地時間 `2005-05-16T13:00:00+10:00`），總計 `188,531` 筆；其餘四州皆自 `1998-12-06 15:00:00+00:00`（當地 `1998-12-07`）起算，總計 `244,991` 筆。
- **避坑**：執行跨州遷移學習或跨區比較實驗時，若要對齊五州完全相同的歷史訓練視窗，訓練起點不可早於 `2005-05-16`；對 `TAS1` 查詢更早區間會回傳較少資料或空 `DataFrame`。

### 坑 4：`2021-10-01` 全市場 30 分鐘改 5 分鐘結算制度切換（Five-Minute Settlement）

- **現象**：澳洲電力市場於當地 AEST **`2021-10-01 00:00:00+10:00`**（即 **`2021-09-30 14:00:00+00:00`**；對應 `SA1` 當地時間 `2021-09-30 23:30:00+09:30`）起正式由 30 分鐘結算改為 5 分鐘結算。在 `full_qc=True` 下可觀察到 `raw_interval_min` 由 `30`（`expected_samples=2`）切換為 `5`（`expected_samples=12`）。
- **避坑**：雖然本資料集已一致聚合為逐小時平均功率（MW），但結算制度切換後（疊加近年屋頂太陽能快速成長），短週期瞬時波動與調度平滑程度已與早期 30 分鐘時代不同；若發現模型在 2021 年前後存在概念飄移（Concept Drift），應優先檢查此時間斷點。

### 坑 5：`is_covid_period`（`2020-01-30 ~ 2023-05-05`）保留國定假日但刻意不收錄緊急停班

- **現象**：在 WHO 疫情全球公衛緊急狀態期間（當地日期 `2020-01-30` 至 `2023-05-05`；UTC `2020-01-29 13:00` 至 `2023-05-05 14:00`），資料集正常標註各州 `is_public_holiday`，但經人工稽核設計刻意將該期間所有列的 `is_emergency_closure` 保持為 `0`，不將疫情封城與天然災害停班事件混為一談。
- **避坑**：若模型對商業用電結構突變敏感，建議針對疫情前後進行敏感度測試（可透過 `exclude_covid=True` 進行對照實驗，並留意 `get_contiguous_segments(..., exclude_covid=True)` 會將資料切分為疫情前、疫情後兩段連續區段）。

### 坑 6：真實缺值小時（`is_missing == 1`）保留 `NaN` 不插補，嚴禁跨越缺口計算 Lag／滾動特徵

- **現象**：全資料集共有 16 筆原始 AEMO 系統未提供任何樣本之缺值小時（`NSW1`、`QLD1`、`SA1`、`VIC1` 各 4 筆，位於 `1999-05-13 04:00`、`2000-05-13 01:00`、`2001-04-08 13:00` 及 `2001-04-08 14:00` UTC；`TAS1` 為 0 筆）。預設載入（`drop_missing=False`）會忠實保留這些列並維持 `load_mw = NaN` 與 `is_missing = 1`。
- **避坑**：
  - 若直接使用 `drop_missing=True` 刪除缺值列，**時間軸將隱性跳躍 1~2 小時**，此時直接做 `df["load_mw"].shift(24)` 會導致前一天同小時對位永久錯位或跨越缺口！
  - 正確做法為：以嚴格 1 小時連續區段鍵（`seg_key`）先對連續片段分組再執行 `.shift()` / `.rolling()`，或直接透過 `get_contiguous_segments()` 鎖定目標連續區段（例如 `2001-04-08 15:00+00:00` 之後長達 `224,495` 小時完全無缺口的區間）。

---

## 5. 6 套可直接複製執行的完整程式碼範例（Cookbook）

以下 6 套範例皆可獨立複製執行（相容 Python 3.10+ 與 `pandas >= 2.0` / `3.0`）。

### 範例 1：基礎單區載入與時序切分（Train / Val / Test）

```python
import pandas as pd
from loadpulse_data import load_aemo_data

# 1. 讀取 NSW1 2018–2025 年訓練版 14 欄資料（純日期 end 自動包含至 23:59:59+00:00）
df = load_aemo_data("NSW1", start="2018-01-01", end="2025-12-31")

# 2. 嚴格依 timestamp_utc 進行時序切分（不可隨機洗牌）
train_end = pd.Timestamp("2023-12-31 23:00:00", tz="UTC")
val_end = pd.Timestamp("2024-12-31 23:00:00", tz="UTC")

train_df = df[df["timestamp_utc"] <= train_end].copy()
val_df = df[(df["timestamp_utc"] > train_end) & (df["timestamp_utc"] <= val_end)].copy()
test_df = df[df["timestamp_utc"] > val_end].copy()

print(f"Train: {len(train_df):,} rows | Val: {len(val_df):,} rows | Test: {len(test_df):,} rows")
print("Missing in 2018-2025 NSW1:", int(df["is_missing"].sum()))
```

### 範例 2：使用 `get_contiguous_segments()` 截取嚴格連續無缺口序列供序列模型訓練

```python
import numpy as np
from numpy.lib.stride_tricks import sliding_window_view
from loadpulse_data import get_contiguous_segments, load_aemo_data

# 1. 查詢 SA1 在排除 COVID-19 與緊急停班後、長度 >= 168 小時的連續區段
segments = get_contiguous_segments(
    "SA1",
    exclude_covid=True,
    exclude_emergency=True,
    min_hours=168,
)
print(segments.head())

# 2. 選取最長連續區段（segment_id == 0）並精確切片讀取
longest = segments.iloc[0]
seq_df = load_aemo_data(
    "SA1",
    start=longest["start_utc"],
    end=longest["end_utc"],
    exclude_covid=True,
    exclude_emergency=True,
)
assert seq_df["load_mw"].isna().sum() == 0

# 3. 以滑動視窗產生序列模型張量：過去 168 小時預測未來 24 小時
lookback, horizon = 168, 24
values = seq_df["load_mw"].to_numpy(dtype=np.float32)
windows = sliding_window_view(values, window_shape=lookback + horizon)
X = windows[:, :lookback]
y = windows[:, lookback:]
print("Sequence tensors:", X.shape, y.shape)
```

### 範例 3：安全建立 Lag 與滑動視窗特徵（保證不跨缺口）

```python
import pandas as pd
from loadpulse_data import load_aemo_data

# 讀取涵蓋早期 1999-2001 缺值區的 NSW1 歷史資料，並先去除缺失列再做嚴格連續分組
df = load_aemo_data("NSW1", start="1999-01-01", end="2002-01-01", drop_missing=True)

# 關鍵：當相鄰兩列時間間隔 != 1 小時，即建立新的連續區段識別碼 seg_id
seg_key = (df["timestamp_utc"].diff() != pd.Timedelta(hours=1)).cumsum()
df["seg_id"] = seg_key

# 所有滯後項與滾動統計皆只在同一個連續區段內計算，絕不跨越缺口
grouped = df.groupby("seg_id", sort=False)["load_mw"]
df["lag_1h"] = grouped.shift(1)
df["lag_24h"] = grouped.shift(24)
df["lag_168h"] = grouped.shift(168)
df["roll_mean_24h"] = grouped.transform(lambda s: s.shift(1).rolling(24, min_periods=24).mean())

# 建模前再丟棄因視窗期產生的前緣 NaN
model_df = df.dropna(subset=["lag_168h", "roll_mean_24h"]).reset_index(drop=True)
print("Identified contiguous segments:", int(df["seg_id"].nunique()))
print("Ready training rows:", len(model_df))
```

### 範例 4：切換 `full_qc=True` 做誤差歸因與災害／節日排查

```python
from loadpulse_data import load_aemo_data

# 載入 VIC1 2019–2026 完整 28 欄稽核版
qc_df = load_aemo_data("VIC1", start="2019-01-01", end="2026-11-18", full_qc=True)

# 1. 檢查同時命中法定假日與緊急停班的特殊時段（BOTH）
both_events = qc_df[qc_df["day_type"] == "BOTH"]
print("BOTH 事件日清單：")
print(
    both_events[["local_date", "holiday_name", "emergency_event_category", "emergency_scope"]]
    .drop_duplicates()
)

# 2. 統計各緊急災害類別與部分小時（PARTIAL_HOUR）分佈
print("\n緊急停班類別小時數：")
print(qc_df["emergency_event_category"].value_counts(dropna=True))

# 3. 追蹤任意異常小時對應的原始 AEMO 檔案與 SHA-256
sample_transition = qc_df[qc_df["is_dst_transition"] == 1].head(3)
print("\n夏令時間切換日溯源：")
print(sample_transition[["timestamp_utc", "timestamp_local", "is_dst", "source_file"]])
```

### 範例 5：啟用 `zero_indexed_dow=True` 與 `include_wp1_aliases=True` 對接下游診斷介面

```python
from loadpulse_data import load_aemo_data

# 產生 0=Mon..6=Sun 星期編碼，並附帶 load_value / date / hour / timezone / unit 別名欄
df_wp1 = load_aemo_data(
    "SA1",
    start="2025-12-20",
    end="2025-12-27",
    zero_indexed_dow=True,
    include_wp1_aliases=True,
)

print("Columns (20):", list(df_wp1.columns))
print("day_of_week unique:", sorted(df_wp1["day_of_week"].unique().tolist()))
print("SA1 負載最小值時點：")
print(
    df_wp1.loc[
        df_wp1["load_value"].idxmin(),
        ["date", "hour", "timezone", "load_value", "unit", "day_type"],
    ]
)
```

### 範例 6：透過 `get_dataset_info()` 檢核套件與 SHA-256 資料版本

```python
import json
from loadpulse_data import get_dataset_info

info = get_dataset_info()

print("套件版本:", info["package_version"])
print("資料集版本:", info["dataset_version"])
print("建置管線版本:", info["pipeline_version"])
print("產出時間 (UTC):", info["generated_at_utc"])
print("總資料列數:", f"{info['total_rows']:,}")
print("\n上游 SHA-256 指紋：")
for key in (
    "master_sources_sha256",
    "input_raw_parquet_sha256",
    "external_holidays_sha256",
    "external_emergency_sha256",
):
    print(f"  {key}: {info[key]}")

print("\n各調度區摘要：")
print(json.dumps(info["regions"], indent=2, ensure_ascii=False))
```

---

## 6. 常見問題 FAQ

### Q1：為何強制每次呼叫只能讀取單一調度區，不支援一次讀取五區或傳入 `region=["NSW1", "VIC1"]`？

AEMO NEM 五個調度區橫跨不同時區與日光節約制度（例如 `NSW1`/`VIC1`/`TAS1` 為 `UTC+10/+11`、`QLD1` 全年固定 `UTC+10`、`SA1` 為半小時偏移 `UTC+09:30/+10:30`），且各州的國定假日（`is_public_holiday`）與緊急停班事件（`is_emergency_closure`）皆為州別獨立定義。若允許單一 `DataFrame` 混入多區，下游在執行 `.shift()`、`local_hour` 統計或時序切分時極易因忘記先做 `groupby("region_id")` 而產生靜默資料污染。若模型確實需要多州聯合訓練，請顯式以迴圈分別呼叫 `load_aemo_data(region)` 並明確在應用層管理區段與時區對齊。

### Q2：為何資料集只提供 `load_mw`，不包含批發電價（`RRP`）或天氣觀測值？

1. **防止目標洩漏（Data Leakage）**：批發電價（`RRP`）與當期電力供需是同步撮合出清的結果，屬於未來同時期市場訊號，而非預測發電或用電時可用的事前已知條件。將同小時電價納入負載預測輸入會造成嚴重的資料洩漏與線下虛高指標。
2. **維持單一職責與可組合性**：本套件專注提供經過嚴格品質稽核與版本指紋控管的標準負載基準（Benchmark Ground Truth）；氣溫、輻照度等氣象外部特徵可由建模端另行透過 `timestamp_utc` 或 `(region_id, timestamp_utc)` 安全合併。

### Q3：如何更新套件資料版本？專案維護者該如何同步上游資料？

- **一般建模與研究使用者**：執行以下指令即可從 GitHub 取得最新發行的套件與內嵌 Parquet 資料，再透過 `get_dataset_info()` 確認 `dataset_version` 與 SHA-256 指紋已更新：
  ```bash
  pip install --upgrade --force-reinstall git+https://github.com/HKai0723/Load_Pulse_Library.git
  ```
- **套件維護者（從上游 `Load_Pulse` 同步資料時）**：
  1. 先於上游倉庫產出最新的 `AU_AEMO_NEM_hourly_1998_2026_full_qc.parquet`。
  2. 於本專案根目錄執行維護腳本進行比對與複製（支援 `--dry-run` 預覽）：
     ```bash
     python scripts/sync_dataset.py --dry-run
     python scripts/sync_dataset.py
     ```
  3. 腳本會驗證來源檔是否具備完整 28 欄 Schema 與必要 Metadata，安全原子寫入至 `src/loadpulse_data/data/` 並二次校驗 SHA-256，最後依提示同步遞增 `pyproject.toml` 與 `src/loadpulse_data/__init__.py` 的套件版號並重新執行 `python -W always tests/test_loader.py` 驗證。
