# loadpulse-data

澳洲國家電力市場（AEMO NEM）五大調度區（`NSW1`、`QLD1`、`SA1`、`TAS1`、`VIC1`）1999–2026（`TAS1` 自 2006 起）逐小時淨調度負載資料集標準 Python 封裝套件（`v2.1.0`），內嵌經品質檢核之 Parquet 主資料檔（`1,160,542` 筆），提供單區防呆讀取、按年篩選、13／25 欄雙欄位視圖切換與連續無缺口區段查詢介面。

> **完整規格與使用教學**：請優先查閱 [**USAGE_GUIDE.md**](USAGE_GUIDE.md)（完整 API 規格、13／25 欄資料字典、純三分類 `day_type` 規則、6 項領域避坑指南、6 套建模範例與 FAQ），版本異動紀錄請見 [**CHANGELOG.md**](CHANGELOG.md)。

## 快速安裝與更新

從 GitHub 直接安裝至目前 Python 環境（需 Python `>= 3.10`）：

```bash
pip install git+https://github.com/HKai0723/Load_Pulse_Library.git
```

當套件與內嵌資料集發布新版本時，使用以下指令強制更新至最新版本：

```bash
pip install --upgrade --force-reinstall git+https://github.com/HKai0723/Load_Pulse_Library.git
```

## 5 行快速上手（含按年讀取 `year=`）

```python
from loadpulse_data import load_aemo_data

df = load_aemo_data("NSW1", year=2024)
print(df.shape)
print(df[["timestamp_utc", "local_date", "local_hour", "load_mw", "day_type"]].head())
```

## 延伸閱讀與上游資料工程

- 完整使用手冊：[USAGE_GUIDE.md](USAGE_GUIDE.md)
- 版本變更紀錄：[CHANGELOG.md](CHANGELOG.md)
- 上游原始資料處理與品質稽核管線：[HKai0723/Load_Pulse](https://github.com/HKai0723/Load_Pulse)
