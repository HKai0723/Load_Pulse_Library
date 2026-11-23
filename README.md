# loadpulse-data

澳洲國家電力市場（AEMO NEM）五大調度區（`NSW1`、`QLD1`、`SA1`、`TAS1`、`VIC1`）1998–2026 逐小時淨調度負載資料集標準 Python 封裝套件（`v2.0.0`），內嵌經品質檢核之 Parquet 主資料檔並提供單區防呆讀取、雙欄位視圖切換與連續無缺口區段查詢介面。

> **完整規格與使用教學**：請優先查閱 [**USAGE_GUIDE.md**](USAGE_GUIDE.md)，內含完整 API 函式規格、14 欄／28 欄完整資料字典、6 項電力領域避坑指南、6 套可直接複製執行的建模範例與常見問題 FAQ。

## 快速安裝與更新

從 GitHub 直接安裝至目前 Python 環境（需 Python `>= 3.10`）：

```bash
pip install git+https://github.com/HKai0723/Load_Pulse_Library.git
```

當套件與內嵌資料集發布新版本時，使用以下指令強制更新至最新版本：

```bash
pip install --upgrade --force-reinstall git+https://github.com/HKai0723/Load_Pulse_Library.git
```

## 5 行快速上手

```python
from loadpulse_data import load_aemo_data

df = load_aemo_data("NSW1", start="2025-01-01", end="2025-12-31")
print(df.shape)
print(df[["timestamp_utc", "local_date", "local_hour", "load_mw", "day_type"]].head())
```

## 延伸閱讀與上游資料工程

- 完整使用手冊：[USAGE_GUIDE.md](USAGE_GUIDE.md)
- 上游原始資料處理與品質稽核管線：[HKai0723/Load_Pulse](https://github.com/HKai0723/Load_Pulse)
