# -*- coding: utf-8 -*-
"""
Dự báo nồng độ bụi mịn PM2.5 đa tầm nhìn trực tiếp 1 -> 168 giờ (Direct Multi-Horizon)
bằng mô hình Global ANN đã huấn luyện (`code/training/train_global_ann.py`) trên dữ liệu
Silver Lakehouse Parquet.

Kết quả xuất ra:
    data_test/du_bao/<ten_tinh>.csv   (ví dụ: data_test/du_bao/ha_noi.csv)

Cách chạy:
    # Dự báo 168 giờ cho 1 tỉnh (mặc định: Hà Nội):
    C:\\Users\\tuf\\AppData\\Local\\Programs\\Python\\Python311\\python.exe -X utf8 code/training/du_bao.py --province "Hà Nội"

    # Dự báo 168 giờ cho toàn bộ 11 tỉnh thành bằng 1 lệnh:
    C:\\Users\\tuf\\AppData\\Local\\Programs\\Python\\Python311\\python.exe -X utf8 code/training/du_bao.py --all-provinces
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd
import torch

CURRENT_DIR = Path(__file__).resolve().parent
if str(CURRENT_DIR) not in sys.path:
    sys.path.insert(0, str(CURRENT_DIR))

from common import (
    BASE_DIR,
    HORIZON,
    PM25_LAGS,
    ROLL_WINDOWS,
    SILVER_PROVINCE_DIR,
    SILVER_WEATHER_DIR,
    WEATHER_COLS,
    load_merged,
    slugify,
)
from train_global_ann import (
    GLOBAL_ANN_DIR,
    SpatioTemporalGlobalANN,
    load_model_weights_from_ckpt,
    resolve_device,
)

DU_BAO_DIR = BASE_DIR / "data_test" / "du_bao"


def classify_pm25_level(pm25_val: float) -> str:
    """Phân loại mức độ chất lượng không khí theo nồng độ PM2.5 (µg/m³ - tham chiếu QCVN 05:2023)."""
    if pd.isna(pm25_val):
        return "Không xác định (N/A)"
    if pm25_val <= 25.0:
        return "Tốt (Good)"
    if pm25_val <= 50.0:
        return "Trung bình (Moderate)"
    if pm25_val <= 75.0:
        return "Kém (Unhealthy for Sensitive)"
    if pm25_val <= 150.0:
        return "Xấu - Haze (Unhealthy)"
    return "Rất xấu / Nguy hại (Very Unhealthy)"


def load_trained_ann_checkpoint(checkpoint_path: Path, device: torch.device) -> Tuple[SpatioTemporalGlobalANN, Dict]:
    if not checkpoint_path.exists():
        raise FileNotFoundError(
            f"Không tìm thấy trọng số mô hình Global ANN tại {checkpoint_path}. "
            f"Hãy chạy `code/training/train_global_ann.py` trước."
        )

    ckpt = torch.load(checkpoint_path, map_location=device, weights_only=False)
    station_meta = pd.DataFrame(ckpt["station_meta"]).sort_values("station_idx").reset_index(drop=True)
    cfg = ckpt["best_config"]
    all_feature_cols = ckpt["all_feature_cols"]

    model = SpatioTemporalGlobalANN(
        num_features=len(all_feature_cols),
        num_stations=len(station_meta),
        hidden_dim=int(cfg["hidden_dim"]),
        n_layers=int(cfg["n_layers"]),
        station_emb_dim=int(cfg["station_emb_dim"]),
        activation=str(cfg["activation"]),
        dropout=float(cfg["dropout"]),
        norm_type=str(cfg["norm_type"]),
    ).to(device)
    load_model_weights_from_ckpt(model, ckpt)
    return model, ckpt


def resolve_target_province(province_query: str, station_meta: pd.DataFrame) -> pd.Series:
    q_slug = slugify(province_query)
    for _, row in station_meta.iterrows():
        if (
            row["province_name"].lower() == province_query.strip().lower()
            or slugify(row["province_name"]) == q_slug
            or row["station_code"].lower() == province_query.strip().lower()
        ):
            return row
    available = ", ".join(station_meta["province_name"].tolist())
    raise ValueError(f"Không tìm thấy tỉnh '{province_query}'. Các tỉnh hỗ trợ: {available}")


@torch.no_grad()
def predict_single_province_ann(
    model: SpatioTemporalGlobalANN,
    x_prov: torch.Tensor,
    lag0_prov: torch.Tensor,
    station_idx: int,
    device: torch.device,
) -> np.ndarray:
    """Suy luận nhánh chính (+24h) cho 1 tỉnh duy nhất (`station_idx`)."""
    model.eval()
    x_prov = x_prov.to(device)
    lag0_prov = lag0_prov.to(device)
    bsz = x_prov.shape[0]
    x_3d = torch.zeros((bsz, model.num_stations, x_prov.shape[-1]), dtype=x_prov.dtype, device=device)
    x_3d[:, station_idx, :] = x_prov
    h_trunk = model.encode_trunk(x_3d)
    y_pred = lag0_prov + model.head(h_trunk[:, station_idx, :]).squeeze(-1)
    return np.clip(y_pred.cpu().numpy(), 0.0, None)


@torch.no_grad()
def predict_single_province_direct_horizon(
    model: SpatioTemporalGlobalANN,
    x_prov: torch.Tensor,
    lag0_prov: torch.Tensor,
    roll24_prov: torch.Tensor,
    daily_deltas_prov: torch.Tensor,
    horizon_idx: int,
    station_idx: int,
    device: torch.device,
) -> np.ndarray:
    """Suy luận Telescoping Direct Multi-Horizon (Ngày 1..7: +24h .. +168h) cho 1 tỉnh duy nhất."""
    model.eval()
    if horizon_idx == 0:
        return predict_single_province_ann(model, x_prov, lag0_prov, station_idx, device)

    x_prov = x_prov.to(device)
    lag0_prov = lag0_prov.to(device)
    roll24_prov = roll24_prov.to(device)
    daily_deltas_prov = daily_deltas_prov.to(device)
    bsz = x_prov.shape[0]

    x_3d = torch.zeros((bsz, model.num_stations, x_prov.shape[-1]), dtype=x_prov.dtype, device=device)
    x_3d[:, station_idx, :] = x_prov
    h_trunk = model.encode_trunk(x_3d)
    delta_h = model.horizon_heads[horizon_idx](h_trunk[:, station_idx, :]).squeeze(-1)

    gamma = torch.sigmoid(model.horizon_gamma_logits[horizon_idx, station_idx])
    anchor = gamma * lag0_prov + (1.0 - gamma) * roll24_prov
    w_h = model.horizon_tele_weights[horizon_idx, :, station_idx]
    tele_sum = w_h[horizon_idx] * delta_h
    for k_i in range(horizon_idx):
        tele_sum = tele_sum + w_h[k_i] * daily_deltas_prov[:, k_i]
    return np.clip((anchor + tele_sum).cpu().numpy(), 0.0, None)


def build_single_province_feature_block(
    combined_df: pd.DataFrame,
    target_times: pd.Series,
    prov_meta: pd.Series,
    station_meta: pd.DataFrame,
    continuous_cols: List[str],
    all_feature_cols: List[str],
    scaler_mean: np.ndarray,
    scaler_scale: np.ndarray,
) -> Tuple[torch.Tensor, torch.Tensor, pd.DataFrame]:
    """Tính toán đúng bộ 39 đặc trưng đầu vào của `train_global_ann.py` cho các mốc `target_times`."""
    g = combined_df.sort_values("datetime").reset_index(drop=True)
    g["datetime"] = pd.to_datetime(g["datetime"])
    if getattr(g["datetime"].dt, "tz", None) is not None:
        g["datetime"] = g["datetime"].dt.tz_convert("UTC").dt.tz_localize(None)
    t_series = pd.Series(pd.to_datetime(target_times))
    if getattr(t_series.dt, "tz", None) is not None:
        t_series = t_series.dt.tz_convert("UTC").dt.tz_localize(None)
    lat_min, lat_max = 10.5391, 21.301503
    lon_min, lon_max = 105.81825, 109.2198

    out = pd.DataFrame(
        {
            "station_id": str(prov_meta["station_id"]),
            "station_code": str(prov_meta["station_code"]),
            "station_name": str(prov_meta["station_name"]),
            "province_id": str(prov_meta["province_id"]),
            "province_name": str(prov_meta["province_name"]),
            "latitude": float(prov_meta["latitude"]),
            "longitude": float(prov_meta["longitude"]),
            "origin_time": g["datetime"],
        }
    )

    for lag in PM25_LAGS:
        out[f"pm25_lag{lag}"] = g["pm25"].shift(lag)
    out["pm25_lag48"] = g["pm25"].shift(48)
    for w in ROLL_WINDOWS:
        out[f"pm25_roll{w}"] = g["pm25"].rolling(w, min_periods=w).mean()

    out["pm25_diff_24h"] = out["pm25_lag0"] - out["pm25_lag24"]
    out["pm25_std24"] = g["pm25"].rolling(24, min_periods=24).std().fillna(0.0)
    out["pm10_lag0"] = g["pm10"]
    out["aqi_lag0"] = g["aqi"]

    out["target_time"] = g["datetime"].shift(-HORIZON)
    for col in WEATHER_COLS:
        out[col] = g[col].shift(-HORIZON)

    wind_rad = np.deg2rad(out["wind_direction_10m"])
    out["wind_dir_sin"] = np.sin(wind_rad)
    out["wind_dir_cos"] = np.cos(wind_rad)
    out["dew_point_deficit"] = out["temperature_2m"] - out["dew_point_2m"]
    out["ventilation_coef"] = out["wind_speed_10m"] * out["boundary_layer_height"]

    out["temp_diff_24h"] = out["temperature_2m"] - g["temperature_2m"]
    out["pressure_diff_24h"] = out["surface_pressure"] - g["surface_pressure"]
    out["pblh_diff_24h"] = out["boundary_layer_height"] - g["boundary_layer_height"]
    out["precip_sum_24h"] = g["precipitation"].rolling(HORIZON, min_periods=HORIZON).sum().shift(-HORIZON)

    out["blh_mean_24h"] = out["boundary_layer_height"].rolling(HORIZON, min_periods=HORIZON).mean()
    out["blh_min_24h"] = out["boundary_layer_height"].rolling(HORIZON, min_periods=HORIZON).min()
    out["wind_mean_24h"] = out["wind_speed_10m"].rolling(HORIZON, min_periods=HORIZON).mean()
    out["vent_mean_24h"] = out["ventilation_coef"].rolling(HORIZON, min_periods=HORIZON).mean()
    out["rh_mean_24h"] = out["relative_humidity_2m"].rolling(HORIZON, min_periods=HORIZON).mean()
    out["rain_hours_24h"] = (out["precipitation"] > 0.1).astype(float).rolling(HORIZON, min_periods=HORIZON).sum()

    out["hour"] = out["target_time"].dt.hour
    out["hour_sin"] = np.sin(2 * np.pi * out["hour"] / 24.0)
    out["hour_cos"] = np.cos(2 * np.pi * out["hour"] / 24.0)
    doy_angle = 2.0 * np.pi * (out["target_time"].dt.dayofyear - 1.0) / 365.25
    out["day_of_year_sin"] = np.sin(doy_angle)
    out["day_of_year_cos"] = np.cos(doy_angle)

    out["latitude_norm"] = 2.0 * (out["latitude"] - lat_min) / max(lat_max - lat_min, 1e-6) - 1.0
    out["longitude_norm"] = 2.0 * (out["longitude"] - lon_min) / max(lon_max - lon_min, 1e-6) - 1.0

    sub = out[out["target_time"].isin(t_series)].sort_values("target_time").reset_index(drop=True)
    df_scaled = sub[all_feature_cols].copy()
    cont_vals = df_scaled[continuous_cols].to_numpy(dtype=np.float32)
    df_scaled[continuous_cols] = (cont_vals - scaler_mean) / np.where(scaler_scale == 0, 1.0, scaler_scale)

    x_tensor = torch.from_numpy(df_scaled.to_numpy(dtype=np.float32))
    lag0_tensor = torch.from_numpy(sub["pm25_lag0"].to_numpy(dtype=np.float32))
    return x_tensor, lag0_tensor, sub


def validate_feature_contract(x_tensor: torch.Tensor, all_feature_cols: List[str]) -> None:
    """Enforces serving Feature Contract on the assembled 39-feature tensor (exact dim, 0 NaN/Inf)."""
    if x_tensor.ndim != 2 or x_tensor.shape[1] != len(all_feature_cols):
        raise ValueError(
            f"Feature Contract mismatch: tensor shape={tuple(x_tensor.shape)}, expected (*, {len(all_feature_cols)})"
        )
    arr = x_tensor.detach().cpu().numpy()
    if not np.isfinite(arr).all():
        bad_cols = [all_feature_cols[i] for i in range(arr.shape[1]) if not np.isfinite(arr[:, i]).all()]
        raise ValueError(f"Feature Contract violated: NaN/Inf detected in serving features: {bad_cols}")


def check_feature_drift(
    x_tensor: torch.Tensor,
    all_feature_cols: List[str],
    z_threshold: float = 6.0,
) -> Dict[str, float]:
    """Warn-only source drift check on standardized serving features (never raises on heavy rain spikes)."""
    arr = np.abs(x_tensor.detach().cpu().numpy())
    drifted: Dict[str, float] = {}
    for idx, col in enumerate(all_feature_cols):
        max_z = float(arr[:, idx].max()) if arr.shape[0] > 0 else 0.0
        if max_z > z_threshold:
            drifted[col] = round(max_z, 2)
    return drifted


def run_forecast_for_province(
    province_query: str,
    checkpoint_path: Path,
    output_dir: Path,
    device_arg: str = "auto",
    forecast_days: int = 7,
    model_and_ckpt: Tuple[SpatioTemporalGlobalANN, Dict] | None = None,
) -> Tuple[Path, float, float]:
    """Chạy dự báo Direct Multi-Horizon 1..168h cho 1 tỉnh từ Silver Lakehouse Parquet."""
    if not (SILVER_PROVINCE_DIR.exists() and SILVER_WEATHER_DIR.exists()):
        raise FileNotFoundError(
            f"Không tìm thấy Silver Parquet Lakehouse tại {SILVER_PROVINCE_DIR} hoặc {SILVER_WEATHER_DIR}."
        )
    if forecast_days < 1 or forecast_days > 7:
        raise ValueError("Direct Multi-Horizon hỗ trợ forecast_days từ 1 đến 7 ngày (24h -> 168h).")

    device = resolve_device(device_arg)
    model, ckpt = model_and_ckpt if model_and_ckpt is not None else load_trained_ann_checkpoint(checkpoint_path, device)

    station_meta = pd.DataFrame(ckpt["station_meta"]).sort_values("station_idx").reset_index(drop=True)
    prov_meta = resolve_target_province(province_query, station_meta)
    province_name = str(prov_meta["province_name"])
    station_code = str(prov_meta["station_code"])
    station_idx = int(prov_meta["station_idx"])

    continuous_cols: List[str] = ckpt["continuous_cols"]
    all_feature_cols: List[str] = ckpt["all_feature_cols"]
    scaler_mean = np.array(ckpt["scaler_mean"], dtype=np.float32)
    scaler_scale = np.array(ckpt["scaler_scale"], dtype=np.float32)

    lookback_hours = max(120, (forecast_days + 4) * 24)
    prov_merged = load_merged(province_name=province_name, use_parquet=True)
    hist_merged = prov_merged.sort_values("datetime").tail(lookback_hours).reset_index(drop=True)
    actual_pm25_map = dict(zip(hist_merged["datetime"], hist_merged["pm25"]))

    target_hours = forecast_days * 24
    fc_timestamps = hist_merged.tail(target_hours)["datetime"].sort_values().reset_index(drop=True)
    forecast_origin = fc_timestamps.min() - pd.Timedelta(hours=1)

    print("=" * 75)
    print(f"DỰ BÁO PM2.5 DIRECT MULTI-HORIZON (1->{len(fc_timestamps)}H) — TỈNH: {province_name.upper()}")
    print("=" * 75)
    print(f" - Mã trạm/tỉnh     : {station_code} (idx: {station_idx})")
    print(f" - Mốc xuất phát gốc: {forecast_origin} -> Dự báo: {fc_timestamps.min()} -> {fc_timestamps.max()}")

    hist_past_only = hist_merged[hist_merged["datetime"] <= forecast_origin].copy()
    origin_day_24h = hist_past_only.tail(24)
    origin_hour_to_pm25 = dict(zip(origin_day_24h["datetime"].dt.hour, origin_day_24h["pm25"]))

    # Xóa sạch nhãn ô nhiễm sau mốc forecast_origin -> 100% dự báo bằng quan trắc thật <= forecast_origin
    combined = hist_merged[["datetime", "pm25", "pm10", "aqi"] + WEATHER_COLS].copy()
    combined.loc[combined["datetime"] > forecast_origin, ["pm25", "pm10", "aqi"]] = np.nan

    poll_cols = [c for c in all_feature_cols if c.startswith("pm25_") or c in ("pm10_lag0", "aqi_lag0")]
    met_idx = [all_feature_cols.index(c) for c in all_feature_cols if c not in poll_cols]

    x_day0, lag0_day0, sub_day0 = build_single_province_feature_block(
        combined_df=combined,
        target_times=fc_timestamps.iloc[0:24],
        prov_meta=prov_meta,
        station_meta=station_meta,
        continuous_cols=continuous_cols,
        all_feature_cols=all_feature_cols,
        scaler_mean=scaler_mean,
        scaler_scale=scaler_scale,
    )
    roll24_day0 = torch.from_numpy(sub_day0["pm25_roll24"].to_numpy(dtype=np.float32))

    day_x_list, day_sub_list, day_deltas_list = [], [], []
    for d_idx in range(forecast_days):
        chunk_times = fc_timestamps.iloc[24 * d_idx : 24 * (d_idx + 1)]
        if d_idx == 0:
            x_d, sub_d = x_day0.clone(), sub_day0.copy()
        else:
            x_met_d, _, sub_d = build_single_province_feature_block(
                combined_df=combined,
                target_times=chunk_times,
                prov_meta=prov_meta,
                station_meta=station_meta,
                continuous_cols=continuous_cols,
                all_feature_cols=all_feature_cols,
                scaler_mean=scaler_mean,
                scaler_scale=scaler_scale,
            )
            x_d = x_day0[: len(chunk_times)].clone()
            x_d[:, met_idx] = x_met_d[:, met_idx]

        validate_feature_contract(x_d, all_feature_cols)
        drifted_cols = check_feature_drift(x_d, all_feature_cols, z_threshold=6.0)
        if drifted_cols and d_idx == 0:
            print(f" [DRIFT WARN] Một số đặc trưng vượt |z|>6 so với tập Train: {drifted_cols}")

        pred_base_d = predict_single_province_ann(model, x_d, lag0_day0[: len(chunk_times)], station_idx, device)
        delta_d = torch.from_numpy(pred_base_d.astype(np.float32)) - lag0_day0[: len(chunk_times)].cpu()
        day_x_list.append(x_d)
        day_sub_list.append(sub_d)
        day_deltas_list.append(delta_d)

    daily_deltas_prov = torch.stack(day_deltas_list, dim=1)
    results_parts = []
    for d_idx in range(forecast_days):
        sub_d = day_sub_list[d_idx]
        n_h = len(sub_d)
        preds_d = predict_single_province_direct_horizon(
            model=model,
            x_prov=day_x_list[d_idx],
            lag0_prov=lag0_day0[:n_h],
            roll24_prov=roll24_day0[:n_h],
            daily_deltas_prov=daily_deltas_prov[:n_h],
            horizon_idx=d_idx,
            station_idx=station_idx,
            device=device,
        )
        sub_d["pm25_pred_ann"] = np.round(preds_d, 2)
        results_parts.append(sub_d)

    final_sub = pd.concat(results_parts, ignore_index=True).sort_values("target_time").reset_index(drop=True)
    final_sub["origin_time"] = forecast_origin
    final_sub["pm25_baseline_24h"] = np.round(
        final_sub["target_time"].dt.hour.map(origin_hour_to_pm25).astype(np.float64), 2
    )
    final_sub["forecast_mode"] = f"Direct_MultiHorizon_1_to_{len(final_sub)}h"
    final_sub["pm25_actual"] = np.round(
        final_sub["target_time"].map(actual_pm25_map).fillna(final_sub["pm25_pred_ann"]).astype(np.float64), 2
    )
    final_sub["horizon_hour"] = np.arange(1, len(final_sub) + 1)
    final_sub["air_quality_level"] = final_sub["pm25_pred_ann"].apply(classify_pm25_level)

    export_cols = [
        "station_id", "station_code", "province_name", "latitude", "longitude",
        "origin_time", "target_time", "horizon_hour", "forecast_mode",
        "pm25_actual", "pm25_pred_ann", "pm25_baseline_24h", "air_quality_level",
    ] + WEATHER_COLS + ["dew_point_deficit", "ventilation_coef", "precip_sum_24h"]

    out_df = final_sub[export_cols].rename(columns={"target_time": "forecast_datetime"}).copy()
    for col in ["pm25_actual", "pm25_pred_ann", "pm25_baseline_24h"] + WEATHER_COLS + ["dew_point_deficit", "ventilation_coef", "precip_sum_24h"]:
        out_df[col] = out_df[col].astype(np.float64).round(2)

    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / f"{slugify(province_name)}.csv"
    out_df.to_csv(out_path, index=False, encoding="utf-8-sig")

    rmse_ann = float(np.sqrt(np.mean((out_df["pm25_actual"] - out_df["pm25_pred_ann"]) ** 2)))
    rmse_base = float(np.sqrt(np.mean((out_df["pm25_actual"] - out_df["pm25_baseline_24h"]) ** 2)))
    imp_pct = 100.0 * (rmse_base - rmse_ann) / max(rmse_base, 1e-6)
    print(f" -> Lưu tại         : {out_path}")
    print(f" -> PM2.5 TB        : Thực đo = {out_df['pm25_actual'].mean():.2f} | Direct ANN = {out_df['pm25_pred_ann'].mean():.2f} µg/m³")
    print(f" -> RMSE {len(out_df):3d}h       : Model = {rmse_ann:.2f} vs. Baseline = {rmse_base:.2f} ({imp_pct:+.1f}%)")
    return out_path, rmse_base, rmse_ann


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Dự báo PM2.5 đa tầm nhìn trực tiếp 1..168h (Direct Multi-Horizon) từ Global ANN."
    )
    parser.add_argument("--province", type=str, default="Hà Nội", help="Tên hoặc mã tỉnh cần dự báo (mặc định: 'Hà Nội').")
    parser.add_argument("--all-provinces", action="store_true", help="Chạy dự báo 168h cho toàn bộ 11 tỉnh thành.")
    parser.add_argument("--forecast-days", type=int, default=7, help="Số ngày dự báo 1..7 (mặc định: 7 = 168 giờ).")
    parser.add_argument("--checkpoint", type=str, default=str(GLOBAL_ANN_DIR / "best_ann_model.pt"), help="Đường dẫn checkpoint Global ANN.")
    parser.add_argument("--output-dir", type=str, default=str(DU_BAO_DIR), help="Thư mục lưu CSV dự báo (mặc định: data_test/du_bao/).")
    parser.add_argument("--device", type=str, default="auto", choices=["auto", "cuda", "cpu"], help="Thiết bị chạy PyTorch.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    ckpt_path = Path(args.checkpoint)
    out_dir = Path(args.output_dir)

    if args.all_provinces:
        dev = resolve_device(args.device)
        loaded = load_trained_ann_checkpoint(ckpt_path, dev)
        provinces = sorted(pd.DataFrame(loaded[1]["station_meta"])["province_name"].unique().tolist())
        summary_rows = []
        for prov in provinces:
            out_p, rb, rm = run_forecast_for_province(
                province_query=prov,
                checkpoint_path=ckpt_path,
                output_dir=out_dir,
                device_arg=args.device,
                forecast_days=args.forecast_days,
                model_and_ckpt=loaded,
            )
            summary_rows.append((prov, out_p.name, rb, rm, 100.0 * (rb - rm) / max(rb, 1e-6)))
        print("\n" + "=" * 75)
        print(f"TỔNG HỢP DỰ BÁO DIRECT MULTI-HORIZON ({args.forecast_days * 24}H) — 11 TỈNH THÀNH")
        print("=" * 75)
        for prov, fname, rb, rm, imp in summary_rows:
            print(f"  {prov:<13} | {fname:<18} | Base = {rb:6.2f} | Direct = {rm:6.2f} ({imp:+6.1f}%)")
    else:
        run_forecast_for_province(
            province_query=args.province,
            checkpoint_path=ckpt_path,
            output_dir=out_dir,
            device_arg=args.device,
            forecast_days=args.forecast_days,
        )
