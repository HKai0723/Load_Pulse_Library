# loadpulse-data

澳洲國家電力市場（AEMO NEM）五大調度區（`NSW1`、`QLD1`、`SA1`、`TAS1`、`VIC1`）1999–2026（`TAS1` 自 2006 起）逐小時電力負載與屋頂太陽能實測資料集標準 Python 封裝套件（`v2.2.0`），內嵌經品質檢核之混合版 Parquet 主資料檔 `AU_AEMO_NEM_hourly_1999_2026_with_pv.parquet`（`1,160,542` 筆、30 欄，SHA-256 前 12 碼 `bc05f8646b40`）。

> **完整規格與使用教學**：請優先查閱 [**USAGE_GUIDE.md**](USAGE_GUIDE.md)（完整 API 規格、30 欄資料字典、純三分類 `day_type` 規則、領域避坑指南、建模範例與 FAQ），版本異動紀錄請見 [**CHANGELOG.md**](CHANGELOG.md)。

## 快速安裝與更新

從 GitHub 直接安裝至目前 Python 環境（需 Python `>= 3.10`）：

```bash
pip install git+https://github.com/HKai0723/Load_Pulse_Library.git
```

當套件與內嵌資料集發布新版本時，使用以下指令強制更新至最新版本：

```bash
pip install --upgrade --force-reinstall git+https://github.com/HKai0723/Load_Pulse_Library.git
```

## 三大電力指標與涵蓋時間範圍

| 指標欄位 | 物理意義 | 有效時間範圍（UTC / NEM） | 缺失值政策 |
| :--- | :--- | :--- | :--- |
| `load_mw` | 電網調度淨負載（`TOTALDEMAND`） | `1999-01-01T00:00:00Z` ~ `2026-11-17T13:00:00Z`（`TAS1` 自 `2006-01-01T00:00:00Z`） | 原生缺失保留 `NaN`（全集 16 小時） |
| `rooftop_pv_mw` | 屋頂太陽能純電錶實測發電量（`DAILY > MEASUREMENT > NaN`，嚴格排除衛星推估值） | `2016-07-31T14:00:00Z`（NEM `2016-08-01 00:00`）~ `2026-11-17T13:00:00Z` | 紀錄期內缺值（共 143 小時）誠實回傳 `NaN`，嚴禁補 `0` 或內插 |
| `gross_load_mw` | 還原總消耗量（`= load_mw + rooftop_pv_mw`） | `2016-07-31T14:00:00Z`（NEM `2016-08-01 00:00`）~ `2026-11-17T13:00:00Z` | 同 `rooftop_pv_mw`，缺值誠實回傳 `NaN` |

### 邊界防呆與預設隱藏 QC 欄位

- **太陽能實測起始邊界防呆（`2016-07-31T14:00:00+00:00` / NEM `2016-08-01 00:00`）**：
  - 僅查詢 `load_mw`（預設行為）時，1999–2026 全時段正常回傳，**不觸發**任何太陽能邊界檢查。
  - 請求 `rooftop_pv_mw` 或 `gross_load_mw` 且**整個時間區間皆早於 `2016-07-31T14:00:00+00:00`** 時，主動拋出 `ValueError`。
  - 請求 `rooftop_pv_mw` 或 `gross_load_mw` 且時間區間**橫跨邊界**時，發出 `UserWarning` 提醒邊界前時段無實測紀錄故維持 `NaN`，並正常回傳結果。
- **預設隱藏所有 QC 欄位**：預設查詢結果**不包含**任何電力品質欄（`is_missing`、`quality_flag`、`raw_interval_min`、`sample_count` 等）與太陽能品質欄（`pv_quality_flag`、`pv_mean_qi`、`pv_interval_count`）；僅當明確設定 `include_qc=True`（或舊版等效參數 `full_qc=True`）時才一併附帶回傳。

## 快速上手範例

### 1. 預設查詢 `load_mw`（1999–2026 向後相容，不含 QC 欄）

```python
from loadpulse_data import load_aemo_data

df = load_aemo_data("NSW1", year=2024)
print(df.shape)
print(df[["timestamp_utc", "local_date", "local_hour", "load_mw", "day_type"]].head())
```

### 2. 查詢三電力指標（`load_mw`、`rooftop_pv_mw`、`gross_load_mw`）

```python
from loadpulse_data import load_aemo_data

df_pv = load_aemo_data(
    "SA1",
    start="2024-01-01",
    end="2024-12-31",
    metrics="all",
)
print(df_pv.columns.tolist())
print(df_pv[["timestamp_utc", "load_mw", "rooftop_pv_mw", "gross_load_mw"]].head())
```

### 3. 顯式開啟 QC 稽核欄位（`include_qc=True`）

```python
from loadpulse_data import get_dataset_info, load_aemo_data

df_qc = load_aemo_data(
    "NSW1",
    start="2016-07-31T14:00:00+00:00",
    end="2024-12-31",
    metrics=["load_mw", "rooftop_pv_mw", "gross_load_mw"],
    include_qc=True,
)
print("Columns with QC:", len(df_qc.columns))  # 30 欄
print("PV quality flags:", df_qc["pv_quality_flag"].value_counts().to_dict())
print("Dataset SHA-256[:12]:", get_dataset_info()["parquet_sha256"][:12])
```

## 延伸閱讀與上游資料工程

- 完整使用手冊：[USAGE_GUIDE.md](USAGE_GUIDE.md)
- 版本變更紀錄：[CHANGELOG.md](CHANGELOG.md)
- 上游原始資料處理與品質稽核管線：[HKai0723/Load_Pulse](https://github.com/HKai0723/Load_Pulse)
