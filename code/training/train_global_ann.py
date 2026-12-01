# -*- coding: utf-8 -*-
"""
Huấn luyện Mô hình Mạng Nơ-ron Toàn cục (Global ANN — Residual MLP + Direct Multi-Horizon)
dự báo nồng độ PM2.5 trước 24 giờ và đa tầm nhìn 1..168 giờ trên 11 tỉnh thành Việt Nam.

Cấu hình chốt cuối cùng:
1. Dữ liệu & Tiền xử lý (Gold Lakehouse Parquet — Zero Data Leakage):
   - Nạp trực tiếp từ `lakehouse_storage/gold/global_ann_features/` (39 đặc trưng sạch VIF thấp).
   - Khử nhiễm bẩn nội suy đường thẳng dài (> 6h) bằng `apply_meteorology_diurnal_imputation`
     (Chu kỳ Ngày-Đêm + Khí tượng ERA5 + Dị thường Trạm Lân cận, fit duy nhất trên 70% Train).
   - Chia tập theo trục thời gian chuẩn 70% Train / 10% Val / 20% Test.

2. Kiến trúc & Hàm mất mát chống hụt đỉnh:
   - `SpatioTemporalGlobalANN`: Residual MLP (`hidden_dim=64`, `n_layers=3`, `dropout=0.20`)
     + `station_embedding` (8 chiều) + Neo quán tính chuẩn `y_pred = lag0 + delta_pred`.
   - Hàm mất mát: Peak-Weighted Asymmetric `WrappedLoss` (`station_year`, `huber_delta=30.0`,
     `peak_threshold=50.0`, `peak_alpha=0.60`, `peak_beta=0.35`, loại 100% nhãn nội suy).
   - Pha 2B: `Telescoping Direct Multi-Horizon` dự báo trực tiếp Ngày 1..7 (`+24h .. +168h`).

Cách chạy:
    # Chạy huấn luyện chuẩn với cấu hình chốt:
    C:\\Users\\tuf\\AppData\\Local\\Programs\\Python\\Python311\\python.exe -X utf8 code/training/train_global_ann.py

    # Tùy chọn chạy kèm Optuna HPO:
    C:\\Users\\tuf\\AppData\\Local\\Programs\\Python\\Python311\\python.exe -X utf8 code/training/train_global_ann.py --tune --n-trials 15
"""

from __future__ import annotations

import argparse
import copy
import io
import json
import random
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

if "pytest" not in sys.modules and hasattr(sys.stdout, "buffer") and getattr(sys.stdout, "encoding", "").lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import numpy as np
try:
    import optuna
    optuna.logging.set_verbosity(optuna.logging.WARNING)
except ImportError:
    optuna = None
import pandas as pd
import torch
import torch.nn as nn
import torch.nn.functional as F
from sklearn.linear_model import Ridge
from sklearn.preprocessing import StandardScaler
from torch.utils.data import DataLoader, TensorDataset

CURRENT_DIR = Path(__file__).resolve().parent
if str(CURRENT_DIR) not in sys.path:
    sys.path.insert(0, str(CURRENT_DIR))

from common import (
    BASE_DIR,
    GOLD_FEATURES_DIR,
    HORIZON,
    OUTPUT_DIR as PROVINCE_OUTPUT_DIR,
    OUTPUT_SUFFIX,
    PM25_LAGS,
    ROLL_WINDOWS,
    SILVER_PROVINCE_DIR,
    THERMO_DERIVED_COLS,
    TRAIN_FRAC,
    VAL_FRAC,
    WEATHER_COLS,
    metrics,
    slugify,
)

GLOBAL_ANN_DIR = BASE_DIR / "output" / f"global_ann{OUTPUT_SUFFIX}"

EXTRA_POLLUTANT_LAG0_COLS = ["pm10_lag0", "aqi_lag0"]
EXTRA_PM25_DYNAMICS_COLS = ["pm25_diff_1h", "pm25_diff_24h", "pm25_std24"]
EXTRA_PM25_LAG_COLS = ["pm25_lag48"]
TRAJECTORY_24H_COLS = [
    "blh_mean_24h",
    "blh_min_24h",
    "wind_mean_24h",
    "vent_mean_24h",
    "rh_mean_24h",
    "rain_hours_24h",
]
CYCLIC_TIME_COLS = ["hour_sin", "hour_cos", "dow_sin", "dow_cos", "day_of_year_sin", "day_of_year_cos"]
SPATIAL_COORD_COLS = ["latitude_norm", "longitude_norm"]

# Các cột dư thừa / tổ hợp tuyến tính tuyệt đối (VIF = inf) & nhóm gây overfit
REDUNDANT_COLLINEAR_COLS = {
    "pm25_diff_1h",
    "dew_point_deficit",
    "hour",
    "day_of_week",
    "wind_direction_10m",
    "dow_sin",
    "dow_cos",
    "is_weekend",
}

DEFAULT_BEST_CONFIG: Dict = {
    "hidden_dim": 128,
    "n_layers": 2,
    "station_emb_dim": 8,
    "activation": "gelu",
    "norm_type": "batchnorm",
    "dropout": 0.40,
    "learning_rate": 0.002747252027555541,
    "weight_decay": 1.58420796888742e-05,
    "batch_size": 256,
    "huber_delta": 25.0,
    "peak_threshold": 50.0,
    "peak_alpha": 0.10,
    "peak_beta": 0.30,
    "wrapped_lr": 0.02,
    "seed": 42,
}


# ============================================================
# TIỆN ÍCH CỐ ĐỊNH SEED & THIẾT BỊ TÍNH TOÁN
# ============================================================

def set_seed(seed: int = 42) -> None:
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)


def resolve_device(device_arg: str = "auto") -> torch.device:
    if device_arg == "auto":
        return torch.device("cuda" if torch.cuda.is_available() else "cpu")
    return torch.device(device_arg)


# ============================================================
# 1. NẠP DỮ LIỆU GOLD PARQUET & KHỬ NỐI THẲNG VẬT LÝ (GIẢI PHÁP 3)
# ============================================================

def _to_naive_utc(series: pd.Series) -> pd.Series:
    """Chuẩn hóa cột thời gian Parquet (tz-aware UTC hoặc tz-naive) về tz-naive UTC."""
    s = pd.to_datetime(series)
    if getattr(s.dt, "tz", None) is not None:
        s = s.dt.tz_convert("UTC").dt.tz_localize(None)
    return s


def apply_meteorology_diurnal_imputation(
    feats: pd.DataFrame,
    station_meta: pd.DataFrame,
    max_linear_gap: int = 6,
    blend_tau: float = 6.0,
) -> pd.DataFrame:
    """
    Khử nhiễm bẩn đặc trưng đầu vào từ các khoảng nội suy tuyến tính dài (> 6 giờ)
    bằng Chu kỳ Ngày-Đêm + Khí tượng ERA5 + Dị thường Trạm Lân cận kèm pha trộn biên mũ
    (fit 100% trên mẫu đo thật thuộc 70% tập Train -> Zero Data Leakage).
    """
    for col in ("origin_time", "target_time", "datetime"):
        if col in feats.columns:
            feats[col] = _to_naive_utc(feats[col])
    feats = feats.sort_values(["station_id", "origin_time"]).reset_index(drop=True)

    if SILVER_PROVINCE_DIR.exists():
        sil_orig = pd.read_parquet(
            SILVER_PROVINCE_DIR,
            columns=["province_name", "datetime", "is_inserted"],
        )
        sil_orig["province_name"] = sil_orig["province_name"].astype(str)
        sil_orig["datetime"] = _to_naive_utc(sil_orig["datetime"])
        feats = feats.merge(
            sil_orig.rename(columns={"datetime": "origin_time", "is_inserted": "_orig_sil_ins"}),
            on=["province_name", "origin_time"],
            how="left",
        )
    else:
        feats["_orig_sil_ins"] = np.nan

    d1_orig = feats.groupby("station_id", sort=False)["pm25_lag0"].diff()
    d2_orig = d1_orig.groupby(feats["station_id"], sort=False).diff().abs()
    lin_orig = (
        (d2_orig < 1e-4)
        .groupby(feats["station_id"], sort=False)
        .transform(lambda s: s.rolling(2, min_periods=1).sum() >= 2)
    )
    orig_is_interp = np.where(
        feats["_orig_sil_ins"].notna(),
        feats["_orig_sil_ins"].to_numpy() == 1,
        lin_orig.to_numpy(),
    ).astype(np.int8)
    feats["origin_is_inserted"] = orig_is_interp

    d1_y = feats.groupby("station_id", sort=False)["y"].diff()
    d2_y = d1_y.groupby(feats["station_id"], sort=False).diff().abs()
    lin_y = (
        (d2_y < 1e-4)
        .groupby(feats["station_id"], sort=False)
        .transform(lambda s: s.rolling(2, min_periods=1).sum() >= 2)
    )
    feats["target_is_inserted"] = (
        (feats["target_is_inserted"].fillna(0).to_numpy() == 1) | lin_y.to_numpy()
    ).astype(np.int8)

    run_id = (
        feats["origin_is_inserted"]
        != feats.groupby("station_id", sort=False)["origin_is_inserted"].shift(1)
    ).cumsum()
    feats["origin_gap_hours"] = (
        feats.groupby(["station_id", run_id], sort=False)["origin_is_inserted"].transform("sum")
        * feats["origin_is_inserted"]
    ).astype(np.int32)

    uniq_target_times = np.sort(feats["target_time"].unique())
    tr_end = pd.Timestamp(uniq_target_times[int(len(uniq_target_times) * TRAIN_FRAC) - 1])

    wea_origin_cols = [
        "temperature_2m",
        "relative_humidity_2m",
        "dew_point_2m",
        "surface_pressure",
        "precipitation",
        "wind_speed_10m",
        "boundary_layer_height",
        "ventilation_coef",
        "wind_dir_sin",
        "wind_dir_cos",
    ]
    grp = feats.groupby("station_id", sort=False)
    for c in wea_origin_cols:
        feats[f"_orig_{c}"] = grp[c].shift(HORIZON).bfill()

    feats["_orig_month"] = feats["origin_time"].dt.month
    feats["_orig_hour"] = feats["origin_time"].dt.hour
    auth_tr = feats[(feats["origin_is_inserted"] == 0) & (feats["target_time"] <= tr_end)]

    clim_smh = auth_tr.groupby(["station_idx", "_orig_month", "_orig_hour"])["pm25_lag0"].mean().rename("_clim_smh")
    clim_sh = auth_tr.groupby(["station_idx", "_orig_hour"])["pm25_lag0"].mean().rename("_clim_sh")
    feats = feats.merge(clim_smh, on=["station_idx", "_orig_month", "_orig_hour"], how="left")
    feats = feats.merge(clim_sh, on=["station_idx", "_orig_hour"], how="left")
    feats["_clim_base"] = feats["_clim_smh"].fillna(feats["_clim_sh"])

    piv_pm = feats.pivot(index="origin_time", columns="station_idx", values="pm25_lag0").sort_index()
    piv_clim = feats.pivot(index="origin_time", columns="station_idx", values="_clim_base").sort_index()
    piv_auth = (
        feats.pivot(index="origin_time", columns="station_idx", values="origin_is_inserted").sort_index() == 0
    ).astype(np.float64)

    anom_mat = (piv_pm - piv_clim).to_numpy(dtype=np.float64)
    auth_mat = piv_auth.to_numpy(dtype=np.float64)

    st_sorted = station_meta.sort_values("station_idx").reset_index(drop=True)
    lats = st_sorted["latitude"].to_numpy(dtype=np.float64)
    lons = st_sorted["longitude"].to_numpy(dtype=np.float64)
    dist_deg = np.sqrt((lats[:, None] - lats[None, :]) ** 2 + (lons[:, None] - lons[None, :]) ** 2)
    w_spatial = np.exp(-dist_deg / 1.5)
    np.fill_diagonal(w_spatial, 0.0)

    neigh_anom_mat = ((anom_mat * auth_mat) @ w_spatial.T) / np.maximum(auth_mat @ w_spatial.T, 1e-6)
    neigh_df = (
        pd.DataFrame(neigh_anom_mat, index=piv_pm.index, columns=piv_pm.columns)
        .stack()
        .rename("_neigh_anom")
        .reset_index()
    )
    feats = feats.merge(neigh_df, on=["origin_time", "station_idx"], how="left")
    feats = feats.sort_values(["station_id", "origin_time"]).reset_index(drop=True)

    reg_feats = ["_neigh_anom"] + [f"_orig_{c}" for c in wea_origin_cols]
    feats["_pm25_phys"] = feats["_clim_base"].to_numpy(dtype=np.float64).copy()
    for s_idx in range(len(st_sorted)):
        m_tr = (
            (feats["station_idx"] == s_idx)
            & (feats["origin_is_inserted"] == 0)
            & (feats["target_time"] <= tr_end)
        )
        m_all = feats["station_idx"] == s_idx
        if int(m_tr.sum()) < 50:
            continue
        sc = StandardScaler()
        x_tr_s = sc.fit_transform(feats.loc[m_tr, reg_feats].to_numpy(dtype=np.float64))
        y_tr_s = (feats.loc[m_tr, "pm25_lag0"] - feats.loc[m_tr, "_clim_base"]).to_numpy(dtype=np.float64)
        ridge = Ridge(alpha=50.0).fit(x_tr_s, y_tr_s)
        pred_res = ridge.predict(sc.transform(feats.loc[m_all, reg_feats].to_numpy(dtype=np.float64)))
        feats.loc[m_all, "_pm25_phys"] = np.clip(
            feats.loc[m_all, "_clim_base"].to_numpy(dtype=np.float64) + pred_res,
            1.0,
            500.0,
        )

    pm25_clean = feats["pm25_lag0"].to_numpy(dtype=np.float64).copy()
    pm10_clean = feats["pm10_lag0"].to_numpy(dtype=np.float64).copy()
    aqi_clean = feats["aqi_lag0"].to_numpy(dtype=np.float64).copy()
    phys_arr = feats["_pm25_phys"].to_numpy(dtype=np.float64)
    gap_arr = feats["origin_gap_hours"].to_numpy(dtype=np.int32)

    std_before = float(feats.loc[feats["origin_gap_hours"] > max_linear_gap, "pm25_std24"].mean())
    n_replaced = 0
    for s_idx in range(len(st_sorted)):
        idxs = np.where(feats["station_idx"].to_numpy() == s_idx)[0]
        in_long = gap_arr[idxs] > max_linear_gap
        if not in_long.any():
            continue
        padded = np.concatenate([[False], in_long, [False]])
        starts = np.where(padded[1:] & (~padded[:-1]))[0]
        ends = np.where((~padded[1:]) & padded[:-1])[0]
        for st_i, en_i in zip(starts, ends):
            seg_global = idxs[st_i:en_i]
            seg_len = en_i - st_i
            pre_global = idxs[max(st_i - 1, 0)]
            dt_pre = np.arange(1, seg_len + 1, dtype=np.float64)
            # Causal past-only boundary blending (zero future leakage across Forecast Origin / gap end)
            w_pre = np.exp(-dt_pre / blend_tau) if st_i > 0 else np.zeros(seg_len)
            r_pre = pm25_clean[pre_global] - phys_arr[pre_global]
            new_pm25 = np.clip(phys_arr[seg_global] + w_pre * r_pre, 1.0, 500.0)
            old_pm25 = np.maximum(pm25_clean[seg_global], 1.0)
            scale_ratio = new_pm25 / old_pm25
            pm25_clean[seg_global] = new_pm25
            pm10_clean[seg_global] = np.clip(pm10_clean[seg_global] * scale_ratio, 1.0, 600.0)
            aqi_clean[seg_global] = np.clip(aqi_clean[seg_global] * scale_ratio, 1.0, 500.0)
            n_replaced += seg_len

    feats["pm25_lag0"] = pm25_clean
    feats["pm10_lag0"] = pm10_clean
    feats["aqi_lag0"] = aqi_clean

    grp = feats.groupby("station_id", sort=False)
    for lag in PM25_LAGS:
        if lag > 0:
            feats[f"pm25_lag{lag}"] = grp["pm25_lag0"].shift(lag).bfill()
    feats["pm25_lag48"] = grp["pm25_lag0"].shift(48).bfill()
    for w in ROLL_WINDOWS:
        feats[f"pm25_roll{w}"] = grp["pm25_lag0"].transform(lambda s: s.rolling(w, min_periods=1).mean())
    feats["pm25_diff_1h"] = feats["pm25_lag0"] - feats["pm25_lag1"]
    feats["pm25_diff_24h"] = feats["pm25_lag0"] - feats["pm25_lag24"]
    feats["pm25_std24"] = (
        grp["pm25_lag0"].transform(lambda s: s.rolling(24, min_periods=2).std()).fillna(0.0)
    )
    y_reconstructed = grp["pm25_lag0"].shift(-HORIZON)
    feats["y"] = np.where(y_reconstructed.notna(), y_reconstructed, feats["y"])

    std_after = float(feats.loc[feats["origin_gap_hours"] > max_linear_gap, "pm25_std24"].mean())
    tmp_cols = [c for c in feats.columns if c.startswith("_")]
    feats = feats.drop(columns=tmp_cols)
    print(
        f"[GIẢI PHÁP 3 - MET-DIURNAL IMPUTATION] Đã thay thế {n_replaced:,} giờ nối thẳng dài (>{max_linear_gap}h) "
        f"bằng Chu kỳ Ngày-Đêm + Khí tượng ERA5 + Láng giềng (pm25_std24 trong gap phục hồi: {std_before:.2f} -> {std_after:.2f})."
    )
    return feats


def load_features_dataset(
    use_parquet: bool = True,
    provinces: Optional[List[str]] = None,
    gold_features_dir: Optional[Path] = None,
) -> Tuple[pd.DataFrame, pd.DataFrame, List[str], List[str], List[str]]:
    """Nạp bộ 39 đặc trưng sạch trực tiếp từ Gold Lakehouse Parquet."""
    parquet_dir = gold_features_dir or GOLD_FEATURES_DIR
    if not parquet_dir.exists():
        raise FileNotFoundError(f"Không tìm thấy Gold Parquet Lakehouse tại: {parquet_dir}")

    print(f"[*] Nạp dữ liệu từ Gold Lakehouse ({parquet_dir})...")
    lakehouse_dir = str(Path(__file__).resolve().parents[1] / "lakehouse")
    if lakehouse_dir not in sys.path:
        sys.path.insert(0, lakehouse_dir)
    from delta_io import get_lakehouse_schema_names, read_lakehouse_pandas

    raw_continuous_cols = (
        [f"pm25_lag{l}" for l in PM25_LAGS]
        + EXTRA_PM25_LAG_COLS
        + [f"pm25_roll{w}" for w in ROLL_WINDOWS]
        + EXTRA_PM25_DYNAMICS_COLS
        + EXTRA_POLLUTANT_LAG0_COLS
        + WEATHER_COLS
        + THERMO_DERIVED_COLS
        + TRAJECTORY_24H_COLS
        + ["hour", "day_of_week"]
        + CYCLIC_TIME_COLS
        + SPATIAL_COORD_COLS
    )
    continuous_cols = [c for c in raw_continuous_cols if c not in REDUNDANT_COLLINEAR_COLS]
    binary_and_station_cols = [c for c in ["is_weekend"] if c not in REDUNDANT_COLLINEAR_COLS]
    all_feature_cols = continuous_cols + binary_and_station_cols

    required_precomputed_cols = (
        ["pm25_diff_24h"]
        + EXTRA_PM25_LAG_COLS
        + TRAJECTORY_24H_COLS
        + ["day_of_year_sin", "day_of_year_cos"]
    )
    meta_cols = [
        "station_id", "station_code", "station_name", "province_id",
        "province_name", "latitude", "longitude", "station_idx",
    ]
    # Kiểm tra schema Delta/Parquet qua snapshot metadata trước khi Projection Pushdown
    pa_schema_cols = get_lakehouse_schema_names(parquet_dir)
    missing_precomputed = [c for c in required_precomputed_cols if c not in pa_schema_cols]
    if missing_precomputed:
        raise ValueError(
            f"Gold Lakehouse table tại {parquet_dir} thiếu các cột tính sẵn trên Catalyst Gold: {missing_precomputed}. "
            "Hãy build lại Gold bằng `code/lakehouse/build_lakehouse_spark.py`."
        )

    projected_cols = list(dict.fromkeys(meta_cols + ["origin_time", "target_time", "y"] + all_feature_cols))
    if "target_is_inserted" in pa_schema_cols:
        projected_cols.append("target_is_inserted")
    cols_to_read = [c for c in projected_cols if c in pa_schema_cols]

    parquet_filters = [("province_name", "in", provinces)] if provinces is not None else None
    feats = read_lakehouse_pandas(parquet_dir, columns=cols_to_read, filters=parquet_filters)

    for col in ("province_name", "station_code", "station_id"):
        if col in feats.columns:
            feats[col] = feats[col].astype(str)
    for col in ("target_time", "origin_time", "datetime"):
        if col in feats.columns:
            feats[col] = _to_naive_utc(feats[col])

    feats = feats.sort_values(["station_id", "origin_time"]).reset_index(drop=True)
    feats = feats.dropna(subset=["pm25_lag48"]).reset_index(drop=True)

    if "target_is_inserted" not in feats.columns:
        if SILVER_PROVINCE_DIR.exists():
            sil_flags = pd.read_parquet(
                SILVER_PROVINCE_DIR,
                columns=["province_name", "datetime", "is_inserted"],
            )
            sil_flags["province_name"] = sil_flags["province_name"].astype(str)
            sil_flags["datetime"] = _to_naive_utc(sil_flags["datetime"])
            sil_flags = sil_flags.rename(columns={"datetime": "target_time", "is_inserted": "target_is_inserted"})
            feats = feats.merge(sil_flags, on=["province_name", "target_time"], how="left")
            feats["target_is_inserted"] = feats["target_is_inserted"].fillna(0).astype(np.int8)
        else:
            feats["target_is_inserted"] = np.int8(0)

    station_meta = feats[meta_cols].drop_duplicates().sort_values("station_idx").reset_index(drop=True)
    feats = apply_meteorology_diurnal_imputation(feats, station_meta)

    print(
        f"[THÀNH CÔNG] Đã nạp {len(feats):,} mẫu từ Gold Parquet Lakehouse "
        f"(Projection Pushdown: {len(cols_to_read)}/70 cột -> {len(all_feature_cols)} đặc trưng)."
    )
    return feats, station_meta, continuous_cols, binary_and_station_cols, all_feature_cols


# ============================================================
# 2. CHIA TẬP DỮ LIỆU THEO THỜI GIAN (70% TRAIN / 10% VAL / 20% TEST)
# ============================================================

@dataclass
class SpatioTemporalSplitData:
    X_train: torch.Tensor
    y_train: torch.Tensor
    lag0_train: torch.Tensor
    X_val: torch.Tensor
    y_val: torch.Tensor
    lag0_val: torch.Tensor
    X_test: torch.Tensor
    y_test: torch.Tensor
    lag0_test: torch.Tensor
    df_train: pd.DataFrame
    df_val: pd.DataFrame
    df_test: pd.DataFrame
    train_end: pd.Timestamp
    val_end: pd.Timestamp
    scaler: StandardScaler
    continuous_cols: List[str]
    all_feature_cols: List[str]
    station_meta: pd.DataFrame
    mask_train: Optional[torch.Tensor] = None
    mask_val: Optional[torch.Tensor] = None
    mask_test: Optional[torch.Tensor] = None
    year_train: Optional[torch.Tensor] = None
    train_years: Optional[List[int]] = None


def prepare_spatiotemporal_splits(
    feats: pd.DataFrame,
    station_meta: pd.DataFrame,
    continuous_cols: List[str],
    all_feature_cols: List[str],
) -> SpatioTemporalSplitData:
    """Chia dữ liệu theo trục thời gian chuẩn 70% Train / 10% Val / 20% Test (Zero Data Leakage)."""
    feats_sorted = feats.sort_values(["target_time", "station_idx"]).reset_index(drop=True)
    times = np.sort(feats_sorted["target_time"].unique())
    n_times = len(times)
    n_stations = len(station_meta)

    if len(feats_sorted) != n_times * n_stations:
        raise ValueError(
            f"Dữ liệu không đồng bộ lưới trạm: {len(feats_sorted)} dòng != {n_times} giờ x {n_stations} trạm"
        )

    train_idx_end = int(n_times * TRAIN_FRAC)
    val_idx_end = int(n_times * (TRAIN_FRAC + VAL_FRAC))
    train_end = pd.Timestamp(times[train_idx_end - 1])
    val_end = pd.Timestamp(times[val_idx_end - 1])

    df_train = feats_sorted[feats_sorted["target_time"] <= train_end].copy().reset_index(drop=True)
    df_val = (
        feats_sorted[(feats_sorted["target_time"] > train_end) & (feats_sorted["target_time"] <= val_end)]
        .copy()
        .reset_index(drop=True)
    )
    df_test = feats_sorted[feats_sorted["target_time"] > val_end].copy().reset_index(drop=True)

    scaler = StandardScaler()
    scaler.fit(df_train[continuous_cols].to_numpy(dtype=np.float32))

    def _to_tensors(df_split: pd.DataFrame) -> Tuple[torch.Tensor, torch.Tensor, torch.Tensor, torch.Tensor]:
        df_scaled = df_split[all_feature_cols].copy()
        df_scaled[continuous_cols] = scaler.transform(df_split[continuous_cols].to_numpy(dtype=np.float32))
        t_steps = len(df_split) // n_stations
        x_arr = df_scaled.to_numpy(dtype=np.float32).reshape(t_steps, n_stations, len(all_feature_cols))
        y_arr = df_split["y"].to_numpy(dtype=np.float32).reshape(t_steps, n_stations)
        lag0_arr = df_split["pm25_lag0"].to_numpy(dtype=np.float32).reshape(t_steps, n_stations)
        if "target_is_inserted" in df_split.columns:
            mask_arr = (df_split["target_is_inserted"].fillna(0).to_numpy() == 0).astype(np.float32).reshape(t_steps, n_stations)
        else:
            mask_arr = np.ones((t_steps, n_stations), dtype=np.float32)
        return (
            torch.from_numpy(x_arr),
            torch.from_numpy(y_arr),
            torch.from_numpy(lag0_arr),
            torch.from_numpy(mask_arr),
        )

    X_train, y_train, lag0_train, mask_train = _to_tensors(df_train)
    X_val, y_val, lag0_val, mask_val = _to_tensors(df_val)
    X_test, y_test, lag0_test, mask_test = _to_tensors(df_test)

    train_step_years = df_train["target_time"].dt.year.to_numpy()[::n_stations]
    train_years = sorted(int(yr) for yr in np.unique(train_step_years))
    year_to_idx = {yr: idx for idx, yr in enumerate(train_years)}
    year_train = torch.tensor([year_to_idx[int(yr)] for yr in train_step_years], dtype=torch.long)

    n_train_masked = int((mask_train == 0).sum().item())
    if n_train_masked > 0:
        print(
            f"[MASK LOSS] Sẽ loại {n_train_masked:,}/{mask_train.numel():,} mẫu nội suy "
            f"(is_inserted == 1) khỏi hàm loss huấn luyện."
        )

    return SpatioTemporalSplitData(
        X_train=X_train, y_train=y_train, lag0_train=lag0_train,
        X_val=X_val, y_val=y_val, lag0_val=lag0_val,
        X_test=X_test, y_test=y_test, lag0_test=lag0_test,
        df_train=df_train, df_val=df_val, df_test=df_test,
        train_end=train_end, val_end=val_end,
        scaler=scaler,
        continuous_cols=continuous_cols,
        all_feature_cols=all_feature_cols,
        station_meta=station_meta,
        mask_train=mask_train, mask_val=mask_val, mask_test=mask_test,
        year_train=year_train, train_years=train_years,
    )


# ============================================================
# 3. KIẾN TRÚC CHỐT: GLOBAL ANN (RESIDUAL MLP + DIRECT MULTI-HORIZON)
# ============================================================

def make_activation(name: str) -> nn.Module:
    name = name.lower()
    if name == "gelu":
        return nn.GELU()
    if name == "silu":
        return nn.SiLU()
    if name == "relu":
        return nn.ReLU()
    raise ValueError(f"Hàm kích hoạt không hỗ trợ: {name}")


class ResidualMLPBlock(nn.Module):
    """Khối MLP có kết nối tắt (Residual Skip-Connection), chuẩn hóa và Dropout."""

    def __init__(
        self,
        dim: int,
        activation: str = "relu",
        dropout: float = 0.2,
        norm_type: str = "layernorm",
    ) -> None:
        super().__init__()
        self.fc1 = nn.Linear(dim, dim)
        self.norm1 = nn.LayerNorm(dim) if norm_type == "layernorm" else nn.BatchNorm1d(dim)
        self.act1 = make_activation(activation)
        self.drop1 = nn.Dropout(dropout)

        self.fc2 = nn.Linear(dim, dim)
        self.norm2 = nn.LayerNorm(dim) if norm_type == "layernorm" else nn.BatchNorm1d(dim)
        self.drop2 = nn.Dropout(dropout)
        self.norm_type = norm_type

    def _apply_norm(self, norm_layer: nn.Module, x: torch.Tensor) -> torch.Tensor:
        if self.norm_type == "batchnorm":
            b, n, d = x.shape
            return norm_layer(x.reshape(b * n, d)).reshape(b, n, d)
        return norm_layer(x)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        residual = x
        out = self.drop1(self.act1(self._apply_norm(self.norm1, self.fc1(x))))
        out = self.drop2(self._apply_norm(self.norm2, self.fc2(out)))
        return out + residual


class SpatioTemporalGlobalANN(nn.Module):
    """
    Mạng Global ANN (Residual MLP) kèm nhánh Telescoping Direct Multi-Horizon (7 ngày: +24h .. +168h).
    """

    def __init__(
        self,
        num_features: int,
        num_stations: int,
        hidden_dim: int = 64,
        n_layers: int = 3,
        station_emb_dim: int = 8,
        activation: str = "relu",
        dropout: float = 0.20,
        norm_type: str = "layernorm",
    ) -> None:
        super().__init__()
        self.num_features = num_features
        self.num_stations = num_stations
        self.hidden_dim = hidden_dim

        self.station_embedding = nn.Embedding(num_stations, station_emb_dim)

        in_total_dim = num_features + station_emb_dim
        self.input_proj = nn.Linear(in_total_dim, hidden_dim)
        self.input_norm = nn.LayerNorm(hidden_dim)
        self.input_act = make_activation(activation)
        self.input_drop = nn.Dropout(dropout)

        self.blocks = nn.ModuleList(
            [
                ResidualMLPBlock(
                    dim=hidden_dim,
                    activation=activation,
                    dropout=dropout,
                    norm_type=norm_type,
                )
                for _ in range(n_layers)
            ]
        )

        self.head = nn.Linear(hidden_dim, 1)

        # Lưu RNG state trước khi tạo horizon_heads để bảo toàn tuyệt đối chuỗi ngẫu nhiên Pha 1 (+24h)
        _rng_state = torch.get_rng_state()
        self.num_horizons = 7
        self.horizon_heads = nn.ModuleList([nn.Linear(hidden_dim, 1) for _ in range(self.num_horizons)])
        torch.set_rng_state(_rng_state)

        init_gamma = (
            torch.tensor([3.0 - 0.45 * h for h in range(self.num_horizons)], dtype=torch.float32)
            .unsqueeze(1)
            .expand(self.num_horizons, num_stations)
            .clone()
        )
        self.horizon_gamma_logits = nn.Parameter(init_gamma)
        w_init = torch.zeros(self.num_horizons, self.num_horizons, num_stations, dtype=torch.float32)
        for h_i in range(self.num_horizons):
            for k_i in range(h_i):
                w_init[h_i, k_i, :] = 0.25 * (0.7 ** (h_i - 1 - k_i))
            w_init[h_i, h_i, :] = 0.85
        self.horizon_tele_weights = nn.Parameter(w_init)

    def encode_trunk(self, x: torch.Tensor) -> torch.Tensor:
        bsz, n_st, _ = x.shape
        st_indices = torch.arange(n_st, device=x.device).unsqueeze(0).expand(bsz, n_st)
        st_emb = self.station_embedding(st_indices)
        h_in = torch.cat([x, st_emb], dim=-1)
        h = self.input_drop(self.input_act(self.input_norm(self.input_proj(h_in))))
        for block in self.blocks:
            h = block(h)
        return h

    def forward_direct_horizon(
        self,
        x_target_day: torch.Tensor,
        lag0: torch.Tensor,
        roll24: torch.Tensor,
        prev_deltas: torch.Tensor,
        h_idx: int,
    ) -> torch.Tensor:
        """Telescoping Direct Multi-Horizon cho ngày thứ h_idx + 1 (+24*(h_idx+1) giờ)."""
        h_trunk = self.encode_trunk(x_target_day)
        if h_idx == 0:
            return lag0 + self.head(h_trunk).squeeze(-1)
        delta_h = self.horizon_heads[h_idx](h_trunk).squeeze(-1)
        gamma = torch.sigmoid(self.horizon_gamma_logits[h_idx]).unsqueeze(0)
        anchor = gamma * lag0 + (1.0 - gamma) * roll24
        w_h = self.horizon_tele_weights[h_idx]
        tele_sum = w_h[h_idx].unsqueeze(0) * delta_h
        for k_i in range(h_idx):
            tele_sum = tele_sum + w_h[k_i].unsqueeze(0) * prev_deltas[:, k_i, :]
        return anchor + tele_sum

    def forward(
        self,
        x: torch.Tensor,
        lag0: torch.Tensor,
    ) -> torch.Tensor:
        h = self.encode_trunk(x)
        return lag0 + self.head(h).squeeze(-1)


def load_model_weights_from_ckpt(model: SpatioTemporalGlobalANN, ckpt: Dict) -> SpatioTemporalGlobalANN:
    sd = ckpt["model_state_dict"]
    has_mh = any(k.startswith("horizon_heads.") for k in sd.keys())
    model.load_state_dict(sd, strict=has_mh)
    model.eval()
    return model


# ============================================================
# 4. EARLY STOPPING & PEAK-WEIGHTED WRAPPED HUBER LOSS
# ============================================================

class EarlyStopping:
    """Dừng sớm theo Validation RMSE Patience và tự động khôi phục Best Checkpoint."""

    def __init__(self, patience: int = 50, min_delta: float = 1e-3, min_epochs: int = 20) -> None:
        self.patience = patience
        self.min_delta = min_delta
        self.min_epochs = min_epochs
        self.best_val_rmse: float = float("inf")
        self.best_epoch: int = 0
        self.best_state_dict: Optional[Dict[str, torch.Tensor]] = None
        self.wait_count: int = 0
        self.stop_reason: str = "Hoàn thành toàn bộ số epochs tối đa"

    def step(self, epoch: int, val_rmse: float, model: nn.Module) -> bool:
        if val_rmse < self.best_val_rmse - self.min_delta:
            self.best_val_rmse = val_rmse
            self.best_epoch = epoch
            self.best_state_dict = copy.deepcopy(model.state_dict())
            self.wait_count = 0
            return False

        self.wait_count += 1
        if epoch >= self.min_epochs and self.wait_count >= self.patience:
            self.stop_reason = (
                f"Early Stopping [Patience]: Val RMSE không cải thiện sau {self.patience} epochs "
                f"(tốt nhất tại epoch {self.best_epoch}: {self.best_val_rmse:.4f})"
            )
            return True
        return False

    def restore_best_weights(self, model: nn.Module) -> None:
        if self.best_state_dict is not None:
            model.load_state_dict(self.best_state_dict)


class WrappedLoss(nn.Module):
    """
    Peak-Weighted Asymmetric Wrapped Huber Loss theo nhóm (station x year) —
    Hossen, Peng, & Chen (2025), PLOS ONE 20(2): e0314327, kết hợp phạt bất đối xứng
    chống hụt đỉnh ở ngưỡng PM2.5 > peak_threshold.
    """

    def __init__(
        self,
        num_stations: int,
        num_years: int = 1,
        huber_delta: float = 30.0,
        peak_threshold: float = 50.0,
        peak_alpha: float = 0.60,
        peak_beta: float = 0.35,
        s_min: float = -6.0,
        s_max: float = 12.0,
    ) -> None:
        super().__init__()
        self.num_stations = int(num_stations)
        self.num_years = max(int(num_years), 1)
        self.huber_delta = float(huber_delta)
        self.peak_threshold = float(peak_threshold)
        self.peak_alpha = float(peak_alpha)
        self.peak_beta = float(peak_beta)
        self.s_min = float(s_min)
        self.s_max = float(s_max)
        self.log_inv_o = nn.Parameter(torch.zeros((self.num_years, self.num_stations), dtype=torch.float32))

    def forward(
        self,
        pred: torch.Tensor,
        target: torch.Tensor,
        mask: torch.Tensor,
        year_idx: torch.Tensor,
    ) -> torch.Tensor:
        elem_loss = F.huber_loss(pred, target, delta=self.huber_delta, reduction="none")
        if self.peak_alpha > 0.0 or self.peak_beta > 0.0:
            high_prob = torch.sigmoid((target - self.peak_threshold) / 15.0)
            w = 1.0 + self.peak_alpha * high_prob
            if self.peak_beta > 0.0:
                under_high = ((pred < target) & (target > self.peak_threshold)).to(elem_loss.dtype)
                w = w * (1.0 + self.peak_beta * under_high)
            elem_loss = elem_loss * w

        s_grid = self.log_inv_o.clamp(self.s_min, self.s_max)[year_idx]
        wrapped_elem = torch.exp(-s_grid) * elem_loss + s_grid
        return (wrapped_elem * mask).sum() / mask.sum().clamp_min(1.0)

    @torch.no_grad()
    def export_summary(self, station_meta: pd.DataFrame, train_years: Optional[List[int]] = None) -> Dict:
        s_np = self.log_inv_o.detach().clamp(self.s_min, self.s_max).cpu().numpy()
        o_np = np.exp(-s_np)
        sigma_np = np.exp(0.5 * s_np)
        provs = station_meta.sort_values("station_idx")["province_name"].tolist()
        years = list(train_years) if train_years else list(range(self.num_years))

        records = [
            {
                "year": int(yr),
                "province": prov,
                "o_weight": float(o_np[y_idx, s_idx]),
                "log_inv_o": float(s_np[y_idx, s_idx]),
                "implied_scale": float(sigma_np[y_idx, s_idx]),
            }
            for y_idx, yr in enumerate(years)
            for s_idx, prov in enumerate(provs)
        ]
        return {
            "base_loss_type": "huber",
            "wrapped_mode": "station_year",
            "num_groups": int(self.log_inv_o.numel()),
            "o_min": float(o_np.min()),
            "o_max": float(o_np.max()),
            "o_mean": float(o_np.mean()),
            "weights": records,
        }


def evaluate_model_rmse(
    model: SpatioTemporalGlobalANN,
    X: torch.Tensor,
    y: torch.Tensor,
    lag0: torch.Tensor,
    device: torch.device,
    mask: Optional[torch.Tensor] = None,
) -> Tuple[float, np.ndarray]:
    model.eval()
    with torch.no_grad():
        preds = model(X.to(device), lag0.to(device))
        preds_np = np.clip(preds.cpu().numpy(), 0.0, None)
        y_np = y.cpu().numpy()
        if mask is not None:
            m_bool = mask.cpu().numpy() > 0.5
            score = float(np.sqrt(np.mean((y_np[m_bool] - preds_np[m_bool]) ** 2))) if m_bool.any() else 0.0
        else:
            score = float(np.sqrt(np.mean((y_np - preds_np) ** 2)))
    return score, preds_np


# ============================================================
# 5. HUẤN LUYỆN PHA 2 (+24H) & PHA 2B (DIRECT MULTI-HORIZON)
# ============================================================

def compute_extended_horizon_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> Dict[str, float]:
    """Computes RMSE, MAE, Bias (Mean Error), Pearson r, and R2 for any horizon array."""
    yt = np.asarray(y_true, dtype=np.float64).ravel()
    yp = np.asarray(y_pred, dtype=np.float64).ravel()
    diff = yp - yt
    rmse = float(np.sqrt(np.mean(diff ** 2)))
    mae = float(np.mean(np.abs(diff)))
    bias = float(np.mean(diff))
    ss_res = float(np.sum(diff ** 2))
    ss_tot = float(np.sum((yt - np.mean(yt)) ** 2))
    r2 = 1.0 - ss_res / max(ss_tot, 1e-12)
    std_t, std_p = float(np.std(yt)), float(np.std(yp))
    pearson_r = float(np.corrcoef(yt, yp)[0, 1]) if (std_t > 1e-12 and std_p > 1e-12) else 0.0
    return {"rmse": rmse, "mae": mae, "bias": bias, "pearson_r": pearson_r, "r2": r2}


def train_and_evaluate_direct_multi_horizon(
    model: SpatioTemporalGlobalANN,
    data: SpatioTemporalSplitData,
    device: torch.device,
    max_epochs: int = 25,
    huber_delta: float = 30.0,
    peak_threshold: float = 50.0,
    peak_alpha: float = 0.60,
    peak_beta: float = 0.35,
    station_weights: Optional[torch.Tensor] = None,
    verbose: bool = True,
) -> Dict:
    """Huấn luyện & đánh giá 7 nhánh Telescoping Direct Multi-Horizon (+24h .. +168h)."""
    all_cols = data.all_feature_cols
    poll_cols = [c for c in all_cols if c.startswith("pm25_") or c in ("pm10_lag0", "aqi_lag0")]
    met_idx = [all_cols.index(c) for c in all_cols if c not in poll_cols]
    n_st = data.X_train.shape[1]
    n_horizons = model.num_horizons

    roll24_tr = torch.from_numpy(data.df_train["pm25_roll24"].to_numpy(dtype=np.float32).reshape(-1, n_st)).to(device)
    roll24_va = torch.from_numpy(data.df_val["pm25_roll24"].to_numpy(dtype=np.float32).reshape(-1, n_st)).to(device)
    roll24_te = torch.from_numpy(data.df_test["pm25_roll24"].to_numpy(dtype=np.float32).reshape(-1, n_st)).to(device)

    X_tr_d, y_tr_d, l0_tr_d = data.X_train.to(device), data.y_train.to(device), data.lag0_train.to(device)
    m_tr_d = data.mask_train.to(device) if data.mask_train is not None else torch.ones_like(y_tr_d)
    X_va_d, y_va_d, l0_va_d = data.X_val.to(device), data.y_val.to(device), data.lag0_val.to(device)
    X_te_d, y_te_d, l0_te_d = data.X_test.to(device), data.y_test.to(device), data.lag0_test.to(device)

    def _precompute_daily_deltas(X_t: torch.Tensor, l0_t: torch.Tensor) -> torch.Tensor:
        t_len = X_t.shape[0] - 24 * (n_horizons - 1)
        deltas = []
        model.eval()
        with torch.no_grad():
            for k_i in range(n_horizons):
                shift = 24 * k_i
                x_k = X_t[:t_len].clone()
                if shift > 0:
                    x_k[:, :, met_idx] = X_t[shift : shift + t_len, :, met_idx]
                deltas.append(model(x_k, l0_t[:t_len]) - l0_t[:t_len])
        return torch.stack(deltas, dim=1)

    pad_ctx = 24 * (n_horizons - 1)

    def _build_eval_horizon_inputs(
        X_prev: torch.Tensor, l0_prev: torch.Tensor, r24_prev: torch.Tensor,
        X_cur: torch.Tensor, l0_cur: torch.Tensor, r24_cur: torch.Tensor, h_i: int,
    ) -> Tuple[torch.Tensor, torch.Tensor, torch.Tensor, torch.Tensor]:
        t_cur = X_cur.shape[0]
        X_ctx = torch.cat([X_prev[-pad_ctx:], X_cur], dim=0)
        l0_ctx = torch.cat([l0_prev[-pad_ctx:], l0_cur], dim=0)
        r24_ctx = torch.cat([r24_prev[-pad_ctx:], r24_cur], dim=0)

        orig_s = pad_ctx - 24 * h_i
        l0_orig = l0_ctx[orig_s : orig_s + t_cur]
        r24_orig = r24_ctx[orig_s : orig_s + t_cur]
        x_target_h = X_ctx[orig_s : orig_s + t_cur].clone()
        if h_i > 0:
            x_target_h[:, :, met_idx] = X_cur[:, :, met_idx]

        if h_i == 0:
            prev_deltas = torch.empty((t_cur, 0, n_st), dtype=X_cur.dtype, device=device)
        else:
            d_list = []
            model.eval()
            with torch.no_grad():
                for k_i in range(h_i):
                    x_k = X_ctx[orig_s : orig_s + t_cur].clone()
                    if k_i > 0:
                        x_k[:, :, met_idx] = X_ctx[orig_s + 24 * k_i : orig_s + 24 * k_i + t_cur, :, met_idx]
                    d_list.append(model(x_k, l0_orig) - l0_orig)
            prev_deltas = torch.stack(d_list, dim=1)
        return x_target_h, l0_orig, r24_orig, prev_deltas

    d_tr = _precompute_daily_deltas(X_tr_d, l0_tr_d)
    t_tr = d_tr.shape[0]

    set_seed(42)
    for h_i in range(n_horizons):
        model.horizon_heads[h_i].load_state_dict(model.head.state_dict())
    trunk_flags = [p.requires_grad for p in model.parameters()]
    for name, p in model.named_parameters():
        if not name.startswith("horizon_"):
            p.requires_grad_(False)

    if verbose:
        print("\n" + "=" * 78)
        print("PHA 2B: HUẤN LUYỆN & ĐÁNH GIÁ DIRECT MULTI-HORIZON (NGÀY 1..7: +24H -> +168H)")
        print("=" * 78)

    horizon_reports: List[Dict] = []
    single_origin_preds: List[torch.Tensor] = []

    model.eval()
    with torch.no_grad():
        x_va_0, l0_va_0, r24_va_0, d_va_0 = _build_eval_horizon_inputs(X_tr_d, l0_tr_d, roll24_tr, X_va_d, l0_va_d, roll24_va, 0)
        x_te_0, l0_te_0, r24_te_0, d_te_0 = _build_eval_horizon_inputs(X_va_d, l0_va_d, roll24_va, X_te_d, l0_te_d, roll24_te, 0)
        p_va_0 = torch.clamp(model.forward_direct_horizon(x_va_0, l0_va_0, r24_va_0, d_va_0, 0), 0.0)
        p_te_0 = torch.clamp(model.forward_direct_horizon(x_te_0, l0_te_0, r24_te_0, d_te_0, 0), 0.0)
        if p_te_0.shape[0] >= 24:
            single_origin_preds.append(p_te_0[0:24])
        va_r0 = float(torch.sqrt(torch.mean((y_va_d - p_va_0) ** 2)).item())
        m0 = compute_extended_horizon_metrics(y_te_d.cpu().numpy(), p_te_0.cpu().numpy())
        te_r0 = m0["rmse"]
        te_m0 = m0["mae"]
        b_r0 = float(torch.sqrt(torch.mean((y_te_d - l0_te_0) ** 2)).item())
        imp0 = 100.0 * (b_r0 - te_r0) / b_r0
    if verbose:
        print(
            f"  Ngày 1 (+ 24h) | Val RMSE: {va_r0:6.2f} | Test Base: {b_r0:6.2f} "
            f"-> Direct Test RMSE: {te_r0:6.2f} | MAE: {te_m0:5.2f} "
            f"| Bias: {m0['bias']:+5.2f} | r: {m0['pearson_r']:.3f} ({imp0:+.2f}%)"
        )
    horizon_reports.append({
        "day": 1, "horizon_hours": 24, "val_rmse": va_r0, "test_baseline_rmse": b_r0,
        "test_direct_rmse": te_r0, "test_direct_mae": te_m0,
        "test_direct_bias": m0["bias"],
        "test_direct_pearson_r": m0["pearson_r"],
        "test_direct_r2": m0["r2"],
        "test_rmse_improvement_pct": imp0,
    })

    for h_i in range(1, n_horizons):
        shift = 24 * h_i
        x_tr_h = X_tr_d[:t_tr].clone()
        x_tr_h[:, :, met_idx] = X_tr_d[shift : shift + t_tr, :, met_idx]
        y_tr_h = y_tr_d[shift : shift + t_tr]
        m_tr_h = m_tr_d[shift : shift + t_tr]

        x_va_h, l0_va_h, r24_va_h, d_va_h = _build_eval_horizon_inputs(X_tr_d, l0_tr_d, roll24_tr, X_va_d, l0_va_d, roll24_va, h_i)
        x_te_h, l0_te_h, r24_te_h, d_te_h = _build_eval_horizon_inputs(X_va_d, l0_va_d, roll24_va, X_te_d, l0_te_d, roll24_te, h_i)

        opt_h = torch.optim.AdamW([
            {"params": model.horizon_heads[h_i].parameters(), "lr": 2e-3, "weight_decay": 1e-4},
            {"params": [model.horizon_gamma_logits, model.horizon_tele_weights], "lr": 1e-2, "weight_decay": 0.0},
        ])
        best_va_h = float("inf")
        best_sd_h = None

        for _ in range(1, max_epochs + 1):
            model.train()
            perm = torch.randperm(t_tr, device=device)
            for start_i in range(0, t_tr, 256):
                idx = perm[start_i : start_i + 256]
                opt_h.zero_grad()
                pred_h = model.forward_direct_horizon(
                    x_tr_h[idx], l0_tr_d[:t_tr][idx], roll24_tr[:t_tr][idx], d_tr[idx], h_i
                )
                l_elem = F.huber_loss(pred_h, y_tr_h[idx], delta=huber_delta, reduction="none")
                if peak_alpha > 0.0 or peak_beta > 0.0:
                    high_p = torch.sigmoid((y_tr_h[idx] - peak_threshold) / 15.0)
                    w_pk = 1.0 + peak_alpha * high_p
                    if peak_beta > 0.0:
                        w_pk = w_pk * (1.0 + peak_beta * ((pred_h < y_tr_h[idx]) & (y_tr_h[idx] > peak_threshold)).to(l_elem.dtype))
                    l_elem = l_elem * w_pk
                if station_weights is not None:
                    l_elem = l_elem * station_weights.unsqueeze(0)
                loss_h = (l_elem * m_tr_h[idx]).sum() / m_tr_h[idx].sum().clamp_min(1.0)
                loss_h.backward()
                opt_h.step()

            model.eval()
            with torch.no_grad():
                p_va_h = torch.clamp(model.forward_direct_horizon(x_va_h, l0_va_h, r24_va_h, d_va_h, h_i), 0.0)
                va_r_h = float(torch.sqrt(torch.mean((y_va_d - p_va_h) ** 2)).item())
                if va_r_h < best_va_h:
                    best_va_h = va_r_h
                    best_sd_h = {
                        "head": copy.deepcopy(model.horizon_heads[h_i].state_dict()),
                        "gamma": model.horizon_gamma_logits.data[h_i].clone(),
                        "tele": model.horizon_tele_weights.data[h_i].clone(),
                    }

        if best_sd_h is not None:
            model.horizon_heads[h_i].load_state_dict(best_sd_h["head"])
            model.horizon_gamma_logits.data[h_i].copy_(best_sd_h["gamma"])
            model.horizon_tele_weights.data[h_i].copy_(best_sd_h["tele"])

        model.eval()
        with torch.no_grad():
            p_te_h = torch.clamp(model.forward_direct_horizon(x_te_h, l0_te_h, r24_te_h, d_te_h, h_i), 0.0)
            if p_te_h.shape[0] >= 24 * (h_i + 1):
                single_origin_preds.append(p_te_h[24 * h_i : 24 * (h_i + 1)])
            ext_h = compute_extended_horizon_metrics(y_te_d.cpu().numpy(), p_te_h.cpu().numpy())
            te_r_h = ext_h["rmse"]
            te_m_h = ext_h["mae"]
            b_r_h = float(torch.sqrt(torch.mean((y_te_d - l0_te_h) ** 2)).item())
            imp_h = 100.0 * (b_r_h - te_r_h) / b_r_h
        if verbose:
            print(
                f"  Ngày {h_i + 1} (+{24 * (h_i + 1):3d}h) | Val RMSE: {best_va_h:6.2f} | Test Base: {b_r_h:6.2f} -> "
                f"Direct Test RMSE: {te_r_h:6.2f} | MAE: {te_m_h:5.2f} | Bias: {ext_h['bias']:+5.2f} | r: {ext_h['pearson_r']:.3f} ({imp_h:+.2f}%)"
            )
        horizon_reports.append({
            "day": h_i + 1, "horizon_hours": 24 * (h_i + 1), "val_rmse": best_va_h,
            "test_baseline_rmse": b_r_h, "test_direct_rmse": te_r_h,
            "test_direct_mae": te_m_h, "test_direct_bias": ext_h["bias"],
            "test_direct_pearson_r": ext_h["pearson_r"], "test_direct_r2": ext_h["r2"],
            "test_rmse_improvement_pct": imp_h,
        })

    single_origin_168h_summary = None
    if len(single_origin_preds) == n_horizons and y_te_d.shape[0] >= 24 * n_horizons:
        traj_pred = torch.cat(single_origin_preds, dim=0)
        traj_true = y_te_d[: 24 * n_horizons]
        traj_base = l0_te_d[:24].repeat(n_horizons, 1)
        traj_rmse = float(torch.sqrt(torch.mean((traj_true - traj_pred) ** 2)).item())
        traj_mae = float(torch.mean(torch.abs(traj_true - traj_pred)).item())
        traj_base_rmse = float(torch.sqrt(torch.mean((traj_true - traj_base) ** 2)).item())
        traj_imp = 100.0 * (traj_base_rmse - traj_rmse) / traj_base_rmse
        if verbose:
            print(
                f"  -> Quỹ đạo 168h từ 1 gốc duy nhất (11 tỉnh) | Base RMSE: {traj_base_rmse:6.2f} -> "
                f"Direct 168h RMSE: {traj_rmse:6.2f} | MAE: {traj_mae:5.2f} ({traj_imp:+.2f}%)"
            )
        single_origin_168h_summary = {
            "baseline_168h_rmse": traj_base_rmse,
            "direct_168h_rmse": traj_rmse,
            "direct_168h_mae": traj_mae,
            "improvement_pct": traj_imp,
        }

    for p, flag in zip(model.parameters(), trunk_flags):
        p.requires_grad_(flag)
    model.eval()
    return {
        "n_horizons": n_horizons,
        "horizons": horizon_reports,
        "mean_test_direct_rmse_days_1_to_7": float(np.mean([r["test_direct_rmse"] for r in horizon_reports])),
        "mean_test_baseline_rmse_days_1_to_7": float(np.mean([r["test_baseline_rmse"] for r in horizon_reports])),
        "single_origin_168h_trajectory": single_origin_168h_summary,
    }


def train_ann_with_config(
    data: SpatioTemporalSplitData,
    config: Dict,
    max_epochs: int,
    patience: int,
    device: torch.device,
    trial: Optional[optuna.Trial] = None,
    verbose: bool = True,
) -> Tuple[SpatioTemporalGlobalANN, float, int, str, List[Dict]]:
    """Huấn luyện SpatioTemporalGlobalANN với Peak-Weighted Wrapped Huber + Direct Multi-Horizon."""
    set_seed(int(config.get("seed", 42)))
    n_features = data.X_train.shape[-1]
    n_stations = data.X_train.shape[1]

    model = SpatioTemporalGlobalANN(
        num_features=n_features,
        num_stations=n_stations,
        hidden_dim=int(config["hidden_dim"]),
        n_layers=int(config["n_layers"]),
        station_emb_dim=int(config["station_emb_dim"]),
        activation=str(config["activation"]),
        dropout=float(config["dropout"]),
        norm_type=str(config["norm_type"]),
    ).to(device)

    year_train_tensor = data.year_train if data.year_train is not None else torch.zeros((data.X_train.shape[0],), dtype=torch.long)
    n_train_years = len(data.train_years) if data.train_years else max(int(year_train_tensor.max().item()) + 1, 1)

    wrapped_criterion = WrappedLoss(
        num_stations=n_stations,
        num_years=n_train_years,
        huber_delta=float(config.get("huber_delta", 30.0)),
        peak_threshold=float(config.get("peak_threshold", 50.0)),
        peak_alpha=float(config.get("peak_alpha", 0.60)),
        peak_beta=float(config.get("peak_beta", 0.35)),
    ).to(device)

    base_lr = float(config["learning_rate"])
    wrapped_lr = float(config.get("wrapped_lr", 0.02))
    wd = float(config["weight_decay"])
    no_decay_keywords = ("bias", "norm", "station_embedding")
    decay_params, no_decay_params = [], []
    for name, param in model.named_parameters():
        if not param.requires_grad or name.startswith("horizon_"):
            continue
        if param.ndim < 2 or any(kw in name.lower() for kw in no_decay_keywords):
            no_decay_params.append(param)
        else:
            decay_params.append(param)

    optimizer = torch.optim.AdamW(
        [
            {"params": decay_params, "lr": base_lr, "base_lr": base_lr, "weight_decay": wd},
            {"params": no_decay_params, "lr": base_lr, "base_lr": base_lr, "weight_decay": 0.0},
            {"params": wrapped_criterion.parameters(), "lr": wrapped_lr, "base_lr": wrapped_lr, "weight_decay": 0.0},
        ],
        lr=base_lr,
    )
    scheduler = torch.optim.lr_scheduler.ReduceLROnPlateau(
        optimizer, mode="min", factor=0.5, patience=max(5, patience // 3), min_lr=1e-5
    )

    mask_train_tensor = data.mask_train if data.mask_train is not None else torch.ones_like(data.y_train)
    loader = DataLoader(
        TensorDataset(data.X_train, data.y_train, data.lag0_train, mask_train_tensor, year_train_tensor),
        batch_size=int(config["batch_size"]),
        shuffle=True,
    )

    early_stopper = EarlyStopping(patience=patience, min_delta=1e-3, min_epochs=min(20, max_epochs // 4))
    warmup_epochs = min(8, max(2, max_epochs // 15))
    history: List[Dict] = []
    best_wrapped_state: Optional[Dict[str, torch.Tensor]] = None

    for epoch in range(1, max_epochs + 1):
        if epoch <= warmup_epochs:
            warmup_scale = epoch / warmup_epochs
            for pg in optimizer.param_groups:
                pg["lr"] = float(pg.get("base_lr", base_lr)) * warmup_scale

        model.train()
        wrapped_criterion.train()
        batch_losses: List[float] = []
        for bx, by, blag0, bmask, byear in loader:
            bx, by, blag0, bmask, byear = bx.to(device), by.to(device), blag0.to(device), bmask.to(device), byear.to(device)
            optimizer.zero_grad()
            loss = wrapped_criterion(model(bx, blag0), by, bmask, byear)
            loss.backward()
            nn.utils.clip_grad_norm_(model.parameters(), max_norm=2.0)
            nn.utils.clip_grad_norm_(wrapped_criterion.parameters(), max_norm=2.0)
            optimizer.step()
            batch_losses.append(float(loss.item()))

        train_loss = float(np.mean(batch_losses))
        train_rmse, _ = evaluate_model_rmse(model, data.X_train, data.y_train, data.lag0_train, device)
        val_rmse, _ = evaluate_model_rmse(model, data.X_val, data.y_val, data.lag0_val, device)

        if epoch > warmup_epochs:
            scheduler.step(val_rmse)

        current_lr = float(optimizer.param_groups[0]["lr"])
        overfit_ratio = val_rmse / max(train_rmse, 1e-6)
        history.append({
            "epoch": epoch, "train_loss": train_loss, "train_rmse": train_rmse,
            "val_rmse": val_rmse, "lr": current_lr, "overfit_ratio": overfit_ratio,
        })

        if trial is not None:
            trial.report(val_rmse, step=epoch)
            if trial.should_prune():
                raise optuna.TrialPruned()

        should_stop = early_stopper.step(epoch, val_rmse, model)
        if early_stopper.best_epoch == epoch:
            best_wrapped_state = copy.deepcopy(wrapped_criterion.state_dict())

        if verbose and (epoch == 1 or epoch % 10 == 0 or should_stop or epoch == max_epochs):
            marker = " *BEST*" if early_stopper.best_epoch == epoch else ""
            with torch.no_grad():
                o_vals = torch.exp(-wrapped_criterion.log_inv_o.clamp(wrapped_criterion.s_min, wrapped_criterion.s_max))
            print(
                f"  Epoch {epoch:03d}/{max_epochs:03d} | Train RMSE: {train_rmse:6.2f} | "
                f"Val RMSE: {val_rmse:6.2f} | LR: {current_lr:.2e} | Gap: {overfit_ratio:.2f} | "
                f"o:[{o_vals.min().item():.2e},{o_vals.max().item():.2e}]{marker}"
            )

        if should_stop:
            break

    early_stopper.restore_best_weights(model)
    if best_wrapped_state is not None:
        wrapped_criterion.load_state_dict(best_wrapped_state)
    model._wrapped_loss_summary = wrapped_criterion.export_summary(
        station_meta=data.station_meta, train_years=data.train_years
    )

    if trial is None:
        with torch.no_grad():
            o_learned = torch.exp(-wrapped_criterion.log_inv_o.clamp(wrapped_criterion.s_min, wrapped_criterion.s_max))
            station_w_vec = o_learned.mean(dim=0)
            station_w_vec = (station_w_vec / station_w_vec.mean().clamp_min(1e-8)).detach()
        model._direct_multi_horizon_summary = train_and_evaluate_direct_multi_horizon(
            model=model,
            data=data,
            device=device,
            max_epochs=25,
            huber_delta=float(config.get("huber_delta", 30.0)),
            peak_threshold=float(config.get("peak_threshold", 50.0)),
            peak_alpha=float(config.get("peak_alpha", 0.60)),
            peak_beta=float(config.get("peak_beta", 0.35)),
            station_weights=station_w_vec,
            verbose=verbose,
        )
    else:
        model._direct_multi_horizon_summary = None

    return model, early_stopper.best_val_rmse, early_stopper.best_epoch, early_stopper.stop_reason, history


def run_hyperparameter_search(
    data: SpatioTemporalSplitData,
    n_trials: int,
    tune_epochs: int,
    tune_patience: int,
    device: torch.device,
) -> Tuple[Dict, pd.DataFrame]:
    """Tối ưu hóa siêu tham số tự động bằng Optuna TPE (chỉ chạy khi truyền --tune)."""
    print("\n" + "=" * 78)
    print(f"PHA 1: TỐI ƯU HÓA HYPER-PARAMETER VỚI OPTUNA ({n_trials} trials | GLOBAL ANN)")
    print("=" * 78)

    def objective(trial: optuna.Trial) -> float:
        cfg = {
            "hidden_dim": trial.suggest_categorical("hidden_dim", [64, 128, 192]),
            "n_layers": trial.suggest_int("n_layers", 1, 3),
            "station_emb_dim": trial.suggest_categorical("station_emb_dim", [8, 16, 32]),
            "activation": trial.suggest_categorical("activation", ["gelu", "silu", "relu"]),
            "norm_type": trial.suggest_categorical("norm_type", ["layernorm", "batchnorm"]),
            "dropout": trial.suggest_float("dropout", 0.10, 0.50, step=0.05),
            "learning_rate": trial.suggest_float("learning_rate", 2e-4, 3e-3, log=True),
            "weight_decay": trial.suggest_float("weight_decay", 1e-5, 1e-2, log=True),
            "batch_size": trial.suggest_categorical("batch_size", [64, 128, 256]),
            "huber_delta": trial.suggest_categorical("huber_delta", [15.0, 20.0, 25.0, 30.0]),
            "peak_threshold": float(DEFAULT_BEST_CONFIG["peak_threshold"]),
            "peak_alpha": trial.suggest_float("peak_alpha", 0.0, 0.60, step=0.10),
            "peak_beta": trial.suggest_float("peak_beta", 0.0, 0.40, step=0.05),
            "wrapped_lr": float(DEFAULT_BEST_CONFIG["wrapped_lr"]),
            "seed": int(DEFAULT_BEST_CONFIG["seed"]),
        }
        _, best_val_rmse, best_ep, _, _ = train_ann_with_config(
            data=data, config=cfg, max_epochs=tune_epochs, patience=tune_patience,
            device=device, trial=trial, verbose=False,
        )
        trial.set_user_attr("best_epoch", best_ep)
        print(
            f"  [Trial {trial.number + 1:02d}/{n_trials:02d}] Val RMSE = {best_val_rmse:6.3f} (ep {best_ep:02d}) | "
            f"dim={cfg['hidden_dim']}, L={cfg['n_layers']}, drop={cfg['dropout']:.2f}, "
            f"delta={cfg['huber_delta']:.0f}, peak=({cfg['peak_alpha']:.2f},{cfg['peak_beta']:.2f})"
        )
        return best_val_rmse

    study = optuna.create_study(
        direction="minimize",
        sampler=optuna.samplers.TPESampler(seed=42),
        pruner=optuna.pruners.MedianPruner(n_startup_trials=4, n_warmup_steps=12),
    )
    search_keys = [
        "hidden_dim", "n_layers", "station_emb_dim", "activation", "norm_type",
        "dropout", "learning_rate", "weight_decay", "batch_size", "huber_delta", "peak_alpha", "peak_beta",
    ]
    study.enqueue_trial({k: DEFAULT_BEST_CONFIG[k] for k in search_keys})
    study.optimize(objective, n_trials=n_trials, show_progress_bar=False)

    best_cfg = dict(DEFAULT_BEST_CONFIG)
    best_cfg.update(study.best_trial.params)
    trials_df = pd.DataFrame([
        {
            "trial_number": t.number,
            "state": str(t.state.name),
            "val_rmse": t.value if t.value is not None else np.nan,
            "best_epoch": t.user_attrs.get("best_epoch", None),
            **t.params,
        }
        for t in study.trials
    ])
    print("-" * 78)
    print(f"Best Trial: #{study.best_trial.number + 1} | Best Val RMSE: {study.best_value:.4f}")
    return best_cfg, trials_df


# ============================================================
# 6. PHÂN TÍCH ĐÓNG GÓP ĐẶC TRƯNG & THEO TỈNH (GRADIENT ATTRIBUTION)
# ============================================================

def analyze_province_and_station_contributions(
    model: SpatioTemporalGlobalANN,
    data: SpatioTemporalSplitData,
    device: torch.device,
) -> Dict:
    """Định lượng đóng góp của từng đặc trưng và từng tỉnh bằng Gradient x Input & Train Gradient Energy."""
    model.eval()
    station_meta = data.station_meta.sort_values("station_idx").reset_index(drop=True)
    n_stations = len(station_meta)
    provinces = sorted(station_meta["province_name"].unique().tolist())
    prov_to_indices = {p: station_meta.index[station_meta["province_name"] == p].tolist() for p in provinces}

    X_test_grad = data.X_test.clone().detach().to(device).requires_grad_(True)
    lag0_test_grad = data.lag0_test.clone().detach().to(device).requires_grad_(True)
    model.zero_grad()
    model(X_test_grad, lag0_test_grad).sum().backward()

    grad_x = (X_test_grad.grad.detach().abs() * X_test_grad.detach().abs()).cpu().numpy()
    grad_lag0 = (lag0_test_grad.grad.detach().abs() * lag0_test_grad.detach().abs()).cpu().numpy()

    station_grad_raw = grad_x.sum(axis=(0, 2)) + grad_lag0.sum(axis=0)
    station_grad_pct = 100.0 * station_grad_raw / max(float(station_grad_raw.sum()), 1e-12)
    prov_grad_pct = {p: float(station_grad_pct[prov_to_indices[p]].sum()) for p in provinces}

    feat_grad_raw = grad_x.sum(axis=(0, 1))
    if "pm25_lag0" in data.all_feature_cols:
        feat_grad_raw[data.all_feature_cols.index("pm25_lag0")] += grad_lag0.sum()
    feat_importance_pct = 100.0 * feat_grad_raw / max(float(feat_grad_raw.sum()), 1e-12)
    feature_importance_df = (
        pd.DataFrame({"feature": data.all_feature_cols, "importance_pct": feat_importance_pct})
        .sort_values("importance_pct", ascending=False)
        .reset_index(drop=True)
    )

    X_train_g = data.X_train.clone().detach().to(device).requires_grad_(True)
    lag0_train_g = data.lag0_train.clone().detach().to(device).requires_grad_(True)
    model.zero_grad()
    F.smooth_l1_loss(model(X_train_g, lag0_train_g), data.y_train.to(device), reduction="sum", beta=15.0).backward()
    train_grad_energy_station = (
        X_train_g.grad.detach().abs().sum(dim=(0, 2)).cpu().numpy()
        + lag0_train_g.grad.detach().abs().sum(dim=0).cpu().numpy()
    )
    train_grad_energy_pct = 100.0 * train_grad_energy_station / max(float(train_grad_energy_station.sum()), 1e-12)

    station_contrib_df = station_meta[["station_idx", "station_id", "station_code", "province_name", "station_name"]].copy()
    station_contrib_df["sample_share_pct"] = 100.0 / n_stations
    station_contrib_df["gradient_saliency_share_pct"] = station_grad_pct
    station_contrib_df["train_gradient_energy_pct"] = train_grad_energy_pct
    station_contrib_df["composite_decision_pct"] = (
        0.65 * station_contrib_df["gradient_saliency_share_pct"]
        + 0.35 * station_contrib_df["train_gradient_energy_pct"]
    )
    station_contrib_df = station_contrib_df.sort_values("composite_decision_pct", ascending=False).reset_index(drop=True)

    prov_rows = []
    for p in provinces:
        idxs = prov_to_indices[p]
        grad_pct = prov_grad_pct[p]
        train_e_pct = float(train_grad_energy_pct[idxs].sum())
        prov_rows.append({
            "province_name": p,
            "n_stations": len(idxs),
            "station_ids": ";".join(station_meta.loc[idxs, "station_id"].tolist()),
            "station_codes": ";".join(station_meta.loc[idxs, "station_code"].tolist()),
            "sample_share_pct": 100.0 * len(idxs) / n_stations,
            "gradient_saliency_share_pct": grad_pct,
            "train_gradient_energy_pct": train_e_pct,
            "composite_decision_pct": 0.65 * grad_pct + 0.35 * train_e_pct,
        })
    province_contrib_df = pd.DataFrame(prov_rows).sort_values("composite_decision_pct", ascending=False).reset_index(drop=True)

    lag_cols = [c for c in data.all_feature_cols if c.startswith("pm25_") or c in EXTRA_POLLUTANT_LAG0_COLS]
    weather_thermo_cols = WEATHER_COLS + THERMO_DERIVED_COLS + TRAJECTORY_24H_COLS
    time_space_cols = CYCLIC_TIME_COLS + SPATIAL_COORD_COLS
    feat_map = dict(zip(feature_importance_df["feature"], feature_importance_df["importance_pct"]))
    feature_group_pct = {
        "pm25_lags_and_pollutants_pct": float(sum(feat_map.get(c, 0.0) for c in lag_cols)),
        "weather_and_thermodynamics_pct": float(sum(feat_map.get(c, 0.0) for c in weather_thermo_cols)),
        "time_and_spatial_coords_pct": float(sum(feat_map.get(c, 0.0) for c in time_space_cols)),
    }

    return {
        "province_contrib_df": province_contrib_df,
        "station_contrib_df": station_contrib_df,
        "feature_importance_df": feature_importance_df,
        "feature_group_pct": feature_group_pct,
    }


def load_existing_province_best_rmse(province_name: str) -> Tuple[Optional[str], Optional[float]]:
    p_file = PROVINCE_OUTPUT_DIR / slugify(province_name) / "metrics.json"
    if not p_file.exists():
        return None, None
    try:
        m = json.loads(p_file.read_text(encoding="utf-8"))
        best_model, best_rmse = None, float("inf")
        for m_name, res in m.get("results", {}).items():
            r = float(res["test"]["rmse"])
            if r < best_rmse:
                best_rmse, best_model = r, m_name
        return best_model, best_rmse
    except Exception:
        return None, None


def plot_learning_curve(history_df: pd.DataFrame, best_epoch: int, best_val_rmse: float, out_path: Path) -> None:
    if history_df.empty:
        return
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return

    out_path.parent.mkdir(parents=True, exist_ok=True)
    epochs = history_df["epoch"].to_numpy()
    fig, axes = plt.subplots(1, 2, figsize=(14, 5.2))

    ax1 = axes[0]
    ax1.plot(epochs, history_df["train_rmse"], label="Train RMSE", color="#2563eb", linewidth=2.0)
    ax1.plot(epochs, history_df["val_rmse"], label="Validation RMSE", color="#dc2626", linewidth=2.0)
    ax1.fill_between(epochs, history_df["train_rmse"], history_df["val_rmse"], color="#fca5a5", alpha=0.18, label="Generalization Gap")
    ax1.axvline(best_epoch, color="#111827", linestyle=":", linewidth=1.5, label=f"Best Epoch = {best_epoch} (Val={best_val_rmse:.2f})")
    ax1.scatter([best_epoch], [best_val_rmse], color="#dc2626", s=55, zorder=5)
    ax1.set_title("Learning Curve — RMSE theo Epoch (GLOBAL ANN)")
    ax1.set_xlabel("Epoch")
    ax1.set_ylabel("RMSE (µg/m³)")
    ax1.legend(fontsize=8.5)
    ax1.grid(True, linestyle="--", alpha=0.35)

    ax2 = axes[1]
    l1 = ax2.plot(epochs, history_df["train_loss"], label="Peak-Weighted Wrapped Loss", color="#7c3aed", linewidth=2.0)
    ax2.axvline(best_epoch, color="#111827", linestyle=":", linewidth=1.3)
    ax2.set_title("Training Loss & Lịch điều chỉnh Learning Rate")
    ax2.set_xlabel("Epoch")
    ax2.set_ylabel("Train Loss", color="#7c3aed")
    ax2.tick_params(axis="y", labelcolor="#7c3aed")
    ax2.grid(True, linestyle="--", alpha=0.35)

    ax2_lr = ax2.twinx()
    l2 = ax2_lr.plot(epochs, history_df["lr"], label="Learning Rate", color="#ea580c", linestyle="-.", linewidth=1.8)
    ax2_lr.set_ylabel("Learning Rate (log scale)", color="#ea580c")
    ax2_lr.set_yscale("log")
    ax2_lr.tick_params(axis="y", labelcolor="#ea580c")
    ax2.legend(l1 + l2, [l.get_label() for l in l1 + l2], loc="upper right", fontsize=8.5)

    plt.tight_layout()
    plt.savefig(out_path, dpi=180)
    plt.close(fig)


# ============================================================
# 7. PIPELINE CHÍNH & GIAO DIỆN CLI TINH GỌN
# ============================================================

def run_pipeline(args: argparse.Namespace) -> None:
    t0 = time.perf_counter()
    out_dir = Path(args.output_dir) if args.output_dir else GLOBAL_ANN_DIR
    out_dir.mkdir(parents=True, exist_ok=True)
    device = resolve_device(args.device)

    print("=" * 78)
    print("MÔ HÌNH GLOBAL ANN (RESIDUAL MLP + DIRECT MULTI-HORIZON) — DỰ BÁO PM2.5")
    print("=" * 78)
    print(f"Thiết bị thực thi : {device} (PyTorch {torch.__version__})")
    print(f"Thư mục lưu đầu ra: {out_dir}")

    feats, station_meta, continuous_cols, _, all_feature_cols = load_features_dataset()
    data = prepare_spatiotemporal_splits(feats, station_meta, continuous_cols, all_feature_cols)

    n_train, n_val, n_test = len(data.df_train), len(data.df_val), len(data.df_test)
    n_total = n_train + n_val + n_test
    print("\n--- CHIA TẬP DỮ LIỆU THEO THỜI GIAN (70% TRAIN | 10% VAL | 20% TEST) ---")
    print(
        f"Tổng mẫu sử dụng: {n_total:,} mẫu ({len(all_feature_cols)} đặc trưng + Embedding station_id)\n"
        f"  - Train (70%): {n_train:,} mẫu ({n_train/n_total:.1%}) | {data.df_train['target_time'].min()} -> {data.train_end}\n"
        f"  - Val   (10%): {n_val:,} mẫu ({n_val/n_total:.1%}) | {data.df_val['target_time'].min()} -> {data.val_end}\n"
        f"  - Test  (20%): {n_test:,} mẫu ({n_test/n_total:.1%}) | {data.df_test['target_time'].min()} -> {data.df_test['target_time'].max()}"
    )

    if args.tune and args.n_trials > 0 and optuna is not None:
        best_config, trials_df = run_hyperparameter_search(
            data=data, n_trials=args.n_trials, tune_epochs=args.tune_epochs,
            tune_patience=args.tune_patience, device=device,
        )
        trials_df.to_csv(out_dir / "optuna_trials.csv", index=False, encoding="utf-8-sig")
    else:
        best_config = dict(DEFAULT_BEST_CONFIG)

    if args.seed is not None:
        best_config["seed"] = int(args.seed)

    print(f"\n[CẤU HÌNH HUẤN LUYỆN]: {json.dumps(best_config, ensure_ascii=False)}")
    print("\n" + "=" * 78)
    print(f"PHA 2: HUẤN LUYỆN GLOBAL ANN (max_epochs={args.epochs}, patience={args.patience})")
    print("=" * 78)

    model, best_val_rmse, best_epoch, stop_reason, history = train_ann_with_config(
        data=data, config=best_config, max_epochs=args.epochs,
        patience=args.patience, device=device, trial=None, verbose=True,
    )
    print("-" * 78)
    print(f"Kết thúc huấn luyện: {stop_reason}")
    print(f"Đã khôi phục trọng số tốt nhất tại Epoch {best_epoch} (Best Val RMSE = {best_val_rmse:.4f})")

    history_df = pd.DataFrame(history)
    history_df.to_csv(out_dir / "epoch_history.csv", index=False, encoding="utf-8-sig")
    plot_learning_curve(history_df, best_epoch, best_val_rmse, out_dir / "plots" / "learning_curve.png")

    _, pred_val_grid = evaluate_model_rmse(model, data.X_val, data.y_val, data.lag0_val, device)
    global_base_val_m = metrics(data.df_val["y"].to_numpy(dtype=np.float64), data.df_val["pm25_lag0"].to_numpy(dtype=np.float64))
    global_ann_val_m = metrics(data.df_val["y"].to_numpy(dtype=np.float64), pred_val_grid.reshape(-1).astype(np.float64))

    _, pred_test_grid = evaluate_model_rmse(model, data.X_test, data.y_test, data.lag0_test, device)
    y_test_flat = data.df_test["y"].to_numpy(dtype=np.float64)
    base_test_flat = data.df_test["pm25_lag0"].to_numpy(dtype=np.float64)
    pred_test_flat = pred_test_grid.reshape(-1).astype(np.float64)

    global_base_test_m = metrics(y_test_flat, base_test_flat)
    global_ann_test_m = metrics(y_test_flat, pred_test_flat)
    global_imp_pct = 100.0 * (global_base_test_m["rmse"] - global_ann_test_m["rmse"]) / global_base_test_m["rmse"]

    auth_test_mask = (
        data.df_test["target_is_inserted"].to_numpy() == 0
        if "target_is_inserted" in data.df_test.columns
        else np.ones(len(y_test_flat), dtype=bool)
    )
    global_ann_test_auth_m = metrics(y_test_flat[auth_test_mask], pred_test_flat[auth_test_mask])
    global_base_test_auth_m = metrics(y_test_flat[auth_test_mask], base_test_flat[auth_test_mask])
    auth_imp_pct = 100.0 * (global_base_test_auth_m["rmse"] - global_ann_test_auth_m["rmse"]) / global_base_test_auth_m["rmse"]

    print("\n" + "=" * 78)
    print("KẾT QUẢ ĐÁNH GIÁ TOÀN CỤC TRÊN TẬP VALIDATION & TEST (70% TRAIN | 10% VAL | 20% TEST)")
    print("=" * 78)
    print(f"{'Mô hình':<28}{'RMSE':>10}{'MAE':>10}{'R2':>10}{'So với Baseline':>18}")
    print(f"{'Val  Baseline (24h)':<28}{global_base_val_m['rmse']:>10.2f}{global_base_val_m['mae']:>10.2f}{global_base_val_m['r2']:>10.3f}")
    print(f"{'Val  Global ANN':<28}{global_ann_val_m['rmse']:>10.2f}{global_ann_val_m['mae']:>10.2f}{global_ann_val_m['r2']:>10.3f}")
    print(f"{'Test Baseline (24h)':<28}{global_base_test_m['rmse']:>10.2f}{global_base_test_m['mae']:>10.2f}{global_base_test_m['r2']:>10.3f}")
    print(f"{'Test Global ANN (All)':<28}{global_ann_test_m['rmse']:>10.2f}{global_ann_test_m['mae']:>10.2f}{global_ann_test_m['r2']:>10.3f}{global_imp_pct:>+16.2f}%")
    print(f"{'Test Global ANN (Đo thật)':<28}{global_ann_test_auth_m['rmse']:>10.2f}{global_ann_test_auth_m['mae']:>10.2f}{global_ann_test_auth_m['r2']:>10.3f}{auth_imp_pct:>+16.2f}%")

    pred_df = data.df_test[
        ["station_id", "station_code", "station_name", "province_id", "province_name", "latitude", "longitude", "origin_time", "target_time", "y"]
    ].rename(columns={"y": "y_true"}).copy()
    pred_df["y_baseline"] = base_test_flat
    pred_df["y_global_ann"] = pred_test_flat
    pred_df.to_csv(out_dir / "predictions.csv", index=False, encoding="utf-8-sig")

    print("\n" + "=" * 78)
    print("ĐÁNH GIÁ CHI TIẾT THEO TỪNG TỈNH TRÊN TẬP TEST")
    print("=" * 78)
    print(f"{'Tỉnh/Thành':<13}{'Số mẫu':>7}{'Base RMSE':>11}{'Global ANN':>12}{'Cải thiện':>11}{'Best Local ML (RMSE)':>24}")

    per_province_metrics, provinces_beat_baseline = {}, 0
    for prov in sorted(station_meta["province_name"].unique()):
        mask = (pred_df["province_name"] == prov).to_numpy()
        bm = metrics(y_test_flat[mask], base_test_flat[mask])
        am = metrics(y_test_flat[mask], pred_test_flat[mask])
        imp = 100.0 * (bm["rmse"] - am["rmse"]) / bm["rmse"]
        if imp > 0:
            provinces_beat_baseline += 1
        best_local_name, best_local_rmse = load_existing_province_best_rmse(prov)
        local_str = f"{best_local_name} ({best_local_rmse:.2f})" if best_local_name and best_local_rmse is not None else "N/A"
        print(f"{prov:<13}{int(mask.sum()):>7}{bm['rmse']:>11.2f}{am['rmse']:>12.2f}{imp:>+10.1f}%{local_str:>24}")
        per_province_metrics[prov] = {
            "n_test": int(mask.sum()), "baseline": bm, "global_ann": am,
            "rmse_improvement_pct": imp, "beats_baseline": bool(imp > 0),
            "best_single_province_model": best_local_name, "best_single_province_rmse": best_local_rmse,
        }
    print(f"-> Global ANN vượt Baseline tại {provinces_beat_baseline}/{len(per_province_metrics)} tỉnh thành.")

    per_station_metrics = {}
    for _, srow in station_meta.iterrows():
        st_id = srow["station_id"]
        mask = (pred_df["station_id"] == st_id).to_numpy()
        bm = metrics(y_test_flat[mask], base_test_flat[mask])
        am = metrics(y_test_flat[mask], pred_test_flat[mask])
        per_station_metrics[st_id] = {
            "station_id": st_id, "station_code": srow["station_code"], "province_name": srow["province_name"],
            "n_test": int(mask.sum()), "baseline": bm, "global_ann": am,
            "rmse_improvement_pct": 100.0 * (bm["rmse"] - am["rmse"]) / bm["rmse"],
        }

    contrib = analyze_province_and_station_contributions(model, data, device)
    contrib["province_contrib_df"].to_csv(out_dir / "province_contribution_summary.csv", index=False, encoding="utf-8-sig")
    contrib["station_contrib_df"].to_csv(out_dir / "station_id_contribution_pct.csv", index=False, encoding="utf-8-sig")
    contrib["feature_importance_df"].to_csv(out_dir / "feature_importance_pct.csv", index=False, encoding="utf-8-sig")

    print("\n--- TỶ TRỌNG ĐÓNG GÓP THEO NHÓM ĐẶC TRƯNG (%) ---")
    for grp_name, grp_val in contrib["feature_group_pct"].items():
        print(f"  - {grp_name:<35}: {grp_val:6.2f}%")

    wrapped_summary = getattr(model, "_wrapped_loss_summary", None)
    torch.save(
        {
            "model_type": "ann",
            "model_state_dict": model.state_dict(),
            "best_config": best_config,
            "best_epoch": best_epoch,
            "best_val_rmse": best_val_rmse,
            "stop_reason": stop_reason,
            "continuous_cols": continuous_cols,
            "all_feature_cols": all_feature_cols,
            "scaler_mean": data.scaler.mean_.tolist(),
            "scaler_scale": data.scaler.scale_.tolist(),
            "station_meta": station_meta.to_dict(orient="records"),
            "wrapped_loss_weights": wrapped_summary,
        },
        out_dir / "best_ann_model.pt",
    )

    elapsed_sec = time.perf_counter() - t0
    summary = {
        "model_type": "GlobalANN (Residual MLP + Direct Multi-Horizon)",
        "device": str(device),
        "elapsed_seconds": round(elapsed_sec, 2),
        "n_total_samples": n_total,
        "n_stations": len(station_meta),
        "n_provinces": int(station_meta["province_name"].nunique()),
        "split_scheme": "chronological_70_10_20",
        "split_ratio": {
            "train": round(n_train / n_total, 4),
            "val": round(n_val / n_total, 4),
            "test": round(n_test / n_total, 4),
        },
        "n_train": n_train, "n_val": n_val, "n_test": n_test,
        "train_end": str(data.train_end), "val_end": str(data.val_end),
        "best_hyperparameters": best_config,
        "wrapped_loss_weights": wrapped_summary,
        "best_epoch": best_epoch,
        "max_epochs": args.epochs,
        "early_stopping_patience": args.patience,
        "stop_reason": stop_reason,
        "global_metrics": {
            "baseline_val": global_base_val_m,
            "baseline_test": global_base_test_m,
            "baseline_test_authentic": global_base_test_auth_m,
            "global_ann_val": global_ann_val_m,
            "global_ann_test": global_ann_test_m,
            "global_ann_test_authentic": global_ann_test_auth_m,
            "test_rmse_improvement_pct": global_imp_pct,
            "test_authentic_rmse_improvement_pct": auth_imp_pct,
            "provinces_beating_baseline": f"{provinces_beat_baseline}/{len(per_province_metrics)}",
        },
        "direct_multi_horizon_metrics": getattr(model, "_direct_multi_horizon_summary", None),
        "feature_group_contribution_pct": contrib["feature_group_pct"],
        "province_decision_contribution_pct": contrib["province_contrib_df"].to_dict(orient="records"),
        "station_id_decision_contribution_pct": contrib["station_contrib_df"].to_dict(orient="records"),
        "per_province_test_metrics": per_province_metrics,
        "per_station_id_test_metrics": per_station_metrics,
    }
    (out_dir / "metrics.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n" + "=" * 78)
    print(f"HOÀN TẤT TRONG {elapsed_sec:.1f} GIÂY! Kết quả đã lưu tại: {out_dir}")
    print("=" * 78)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Huấn luyện mô hình Global ANN (Residual MLP + Direct Multi-Horizon) dự báo PM2.5."
    )
    parser.add_argument("--tune", action="store_true", help="Bật tối ưu siêu tham số bằng Optuna HPO (mặc định: TẮT).")
    parser.add_argument("--n-trials", type=int, default=15, help="Số trials Optuna khi bật --tune (mặc định: 15).")
    parser.add_argument("--tune-epochs", type=int, default=60, help="Số epochs tối đa mỗi trial Optuna (mặc định: 60).")
    parser.add_argument("--tune-patience", type=int, default=15, help="Patience mỗi trial Optuna (mặc định: 15).")
    parser.add_argument("--epochs", type=int, default=80, help="Số epochs tối đa khi huấn luyện chính thức (mặc định: 80).")
    parser.add_argument("--patience", type=int, default=50, help="Early Stopping Patience khi huấn luyện chính thức (mặc định: 50).")
    parser.add_argument("--device", type=str, default="auto", choices=["auto", "cuda", "cpu"], help="Thiết bị chạy PyTorch.")
    parser.add_argument("--output-dir", type=str, default=None, help="Thư mục lưu kết quả (mặc định: output/global_ann_4y/).")
    parser.add_argument("--seed", type=int, default=None, help="Random seed cố định (mặc định: 42).")
    return parser.parse_args()


if __name__ == "__main__":
    run_pipeline(parse_args())
