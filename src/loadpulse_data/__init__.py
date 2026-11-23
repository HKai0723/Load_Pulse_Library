"""LoadPulse Data: 澳洲 AEMO NEM 五大調度區逐小時負載資料集封裝套件。"""

from __future__ import annotations

from loadpulse_data.loader import (
    ALL_COLUMNS,
    DATA_FILENAME,
    TRAIN_COLUMNS,
    VALID_REGIONS,
    get_contiguous_segments,
    get_dataset_info,
    load_aemo_data,
)

__version__ = "2.0.0"

__all__ = [
    "ALL_COLUMNS",
    "DATA_FILENAME",
    "TRAIN_COLUMNS",
    "VALID_REGIONS",
    "__version__",
    "get_contiguous_segments",
    "get_dataset_info",
    "load_aemo_data",
]
