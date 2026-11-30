# -*- coding: utf-8 -*-
"""
Phân tích sai số chuyên sâu trên tập Validation (01/2025 -> 06/2025)
sử dụng checkpoint đã được chọn theo Validation (`best_ann_model.pt`).

Quy ước sai số (Residual):
    e_{t,i} = y_{t,i} - y_hat_{t,i}
    - e > 0 : mô hình dự báo THẤP HƠN thực tế (under-prediction)
    - e < 0 : mô hình dự báo CAO HƠN thực tế (over-prediction)

Xuất bảng dự báo Validation chuẩn:
    timestamp | province | y_true | y_pred | residual | abs_error

Và phân tích sai số theo 5 chiều:
    1. Theo tỉnh (RMSE, MAE, Bias, % cải thiện so với baseline)
    2. Theo tháng / mùa (2025-01 -> 2025-06; Đông-Xuân vs Chuyển mùa/Hè)
    3. Theo mức PM2.5 thực tế (Thấp / Trung bình / Cao / Đỉnh ô nhiễm)
    4. Theo trạng thái thiếu dữ liệu (Quan sát thật vs Nội suy `is_inserted`)
    5. Theo thời điểm (Residual theo ngày/giờ & Tự tương quan ACF của Residual)

Chạy:
    python code/validation_error_analysis.py
    python code/validation_error_analysis.py --checkpoint output/global_gat/best_ann_model.pt
"""

from __future__ import annotations

import argparse
import io
import sys
from pathlib import Path
from typing import Dict, List, Tuple

if "pytest" not in sys.modules and hasattr(sys.stdout, "buffer") and getattr(sys.stdout, "encoding", "").lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import torch

CURRENT_DIR = Path(__file__).resolve().parent
BASE_DIR = CURRENT_DIR.parent
TRAINING_DIR = CURRENT_DIR / "training"
if str(TRAINING_DIR) not in sys.path:
    sys.path.insert(0, str(TRAINING_DIR))

from train_global_ann import (
    GLOBAL_ANN_DIR,
    SpatioTemporalGlobalANN,
    load_features_dataset,
    load_model_weights_from_ckpt,
    resolve_device,
)

plt.rcParams["font.sans-serif"] = ["DejaVu Sans", "Arial", "Segoe UI"]
plt.rcParams["axes.unicode_minus"] = False


def calc_group_stats(df: pd.DataFrame) -> Dict[str, float]:
    e = df["residual"].to_numpy(dtype=np.float64)
    y_true = df["y_true"].to_numpy(dtype=np.float64)
    y_base = df["y_baseline"].to_numpy(dtype=np.float64)
    rmse = float(np.sqrt(np.mean(e ** 2))) if len(e) else np.nan
    mae = float(np.mean(np.abs(e))) if len(e) else np.nan
    bias = float(np.mean(e)) if len(e) else np.nan
    base_rmse = float(np.sqrt(np.mean((y_true - y_base) ** 2))) if len(e) else np.nan
    imp_pct = float(100.0 * (base_rmse - rmse) / base_rmse) if base_rmse and base_rmse > 1e-9 else np.nan
    under_pct = float(100.0 * np.mean(e > 0)) if len(e) else np.nan
    return {
        "n_samples": int(len(df)),
        "mean_y_true": float(np.mean(y_true)) if len(e) else np.nan,
        "rmse": rmse,
        "mae": mae,
        "bias": bias,
        "baseline_rmse": base_rmse,
        "rmse_imp_vs_base_pct": imp_pct,
        "pct_underpredict_e_gt_0": under_pct,
    }


def run_validation_inference(checkpoint_path: Path, device: torch.device) -> Tuple[pd.DataFrame, Dict]:
    ckpt = torch.load(checkpoint_path, map_location=device, weights_only=False)
    station_meta = pd.DataFrame(ckpt["station_meta"]).sort_values("station_idx").reset_index(drop=True)
    best_config = ckpt["best_config"]
    continuous_cols: List[str] = ckpt["continuous_cols"]
    all_feature_cols: List[str] = ckpt["all_feature_cols"]
    scaler_mean = np.array(ckpt["scaler_mean"], dtype=np.float32)
    scaler_scale = np.array(ckpt["scaler_scale"], dtype=np.float32)
    model_type = str(ckpt.get("model_type", best_config.get("model_type", "ann")))

    # Nạp Gold Parquet và trích đúng tập Validation (10% theo phân chia 70/10/20)
    feats, _, _, _, _ = load_features_dataset(use_parquet=True)
    feats_sorted = feats.sort_values(["target_time", "station_idx"]).reset_index(drop=True)
    times = np.sort(feats_sorted["target_time"].unique())
    train_end = pd.Timestamp(times[int(len(times) * 0.70) - 1])
    val_end = pd.Timestamp(times[int(len(times) * 0.80) - 1])
    df_val = feats_sorted[(feats_sorted["target_time"] > train_end) & (feats_sorted["target_time"] <= val_end)].copy().reset_index(drop=True)

    n_stations = len(station_meta)
    t_steps = len(df_val) // n_stations
    if len(df_val) != t_steps * n_stations or t_steps == 0:
        raise ValueError(f"Tập Validation không khớp lưới {n_stations} trạm: {len(df_val)} dòng.")

    # Chuẩn hóa bằng đúng scaler lưu trong checkpoint (chỉ fit trên Train)
    df_scaled = df_val[all_feature_cols].copy()
    cont_vals = df_scaled[continuous_cols].to_numpy(dtype=np.float32)
    df_scaled[continuous_cols] = (cont_vals - scaler_mean) / np.where(scaler_scale == 0, 1.0, scaler_scale)

    x_val = torch.from_numpy(df_scaled.to_numpy(dtype=np.float32).reshape(t_steps, n_stations, len(all_feature_cols))).to(device)
    lag0_val = torch.from_numpy(df_val["pm25_lag0"].to_numpy(dtype=np.float32).reshape(t_steps, n_stations)).to(device)

    model = SpatioTemporalGlobalANN(
        num_features=len(all_feature_cols),
        num_stations=n_stations,
        hidden_dim=int(best_config["hidden_dim"]),
        n_layers=int(best_config["n_layers"]),
        station_emb_dim=int(best_config["station_emb_dim"]),
        activation=str(best_config["activation"]),
        dropout=float(best_config["dropout"]),
        norm_type=str(best_config["norm_type"]),
    ).to(device)
    load_model_weights_from_ckpt(model, ckpt)

    with torch.no_grad():
        pred_grid = model(x_val, lag0_val)
        pred_flat = np.clip(pred_grid.cpu().numpy().reshape(-1), 0.0, None).astype(np.float64)

    y_true = df_val["y"].to_numpy(dtype=np.float64)
    y_base = df_val["pm25_lag0"].to_numpy(dtype=np.float64)
    residual = y_true - pred_flat  # e = y_true - y_pred

    val_df = pd.DataFrame({
        "timestamp": pd.to_datetime(df_val["target_time"]),
        "origin_time": pd.to_datetime(df_val["origin_time"]),
        "province": df_val["province_name"].astype(str),
        "y_true": y_true,
        "y_pred": pred_flat,
        "y_baseline": y_base,
        "residual": residual,
        "abs_error": np.abs(residual),
    })

    # Ghép cờ thiếu dữ liệu (is_inserted & pm25_gap_hours) từ Silver Parquet tại cả target_time và origin_time
    silver_path = BASE_DIR / "lakehouse_storage" / "silver" / "tedp_province"
    if silver_path.exists():
        sil = pd.read_parquet(
            silver_path,
            columns=["province_name", "datetime", "is_inserted", "pm25_imputed", "pm25_gap_hours"],
        )
        sil["datetime"] = pd.to_datetime(sil["datetime"])
        if getattr(sil["datetime"].dt, "tz", None) is not None:
            sil["datetime"] = sil["datetime"].dt.tz_convert("UTC").dt.tz_localize(None)
        sil["province_name"] = sil["province_name"].astype(str)

        # Trạng thái tại target_time (nhãn y_true)
        sil_tgt = sil.rename(columns={
            "province_name": "province",
            "datetime": "timestamp",
            "is_inserted": "target_is_inserted",
            "pm25_imputed": "target_pm25_imputed",
            "pm25_gap_hours": "target_gap_hours",
        })
        val_df = val_df.merge(sil_tgt, on=["province", "timestamp"], how="left")

        # Trạng thái tại origin_time (đầu vào pm25_lag0)
        sil_org = sil[["province_name", "datetime", "is_inserted", "pm25_gap_hours"]].rename(columns={
            "province_name": "province",
            "datetime": "origin_time",
            "is_inserted": "origin_is_inserted",
            "pm25_gap_hours": "origin_gap_hours",
        })
        val_df = val_df.merge(sil_org, on=["province", "origin_time"], how="left")
    else:
        val_df["target_is_inserted"] = 0
        val_df["origin_is_inserted"] = 0
        val_df["target_gap_hours"] = 0
        val_df["origin_gap_hours"] = 0

    meta_info = {
        "checkpoint": str(checkpoint_path),
        "model_type": model_type,
        "best_epoch": int(ckpt.get("best_epoch", -1)),
        "n_features": len(all_feature_cols),
    }
    return val_df, meta_info


def analyze_and_plot(val_df: pd.DataFrame, meta: Dict, out_dir: Path) -> None:
    plots_dir = out_dir / "plots"
    plots_dir.mkdir(parents=True, exist_ok=True)

    # Xuất bảng dự báo chuẩn theo đúng 6 cột yêu cầu
    core_cols = ["timestamp", "province", "y_true", "y_pred", "residual", "abs_error"]
    val_df[core_cols].to_csv(out_dir / "val_predictions_table.csv", index=False, encoding="utf-8-sig")

    overall = calc_group_stats(val_df)
    print("\n" + "=" * 82)
    print(
        f"PHÂN TÍCH SAI SỐ TẬP VALIDATION ({meta['model_type'].upper()} | best_epoch={meta['best_epoch']} "
        f"| {meta['n_features']} features)"
    )
    print("=" * 82)
    print(
        f"Tổng thể Validation ({overall['n_samples']:,} mẫu): "
        f"RMSE={overall['rmse']:.3f} | MAE={overall['mae']:.3f} | "
        f"Bias(e)={overall['bias']:+.3f} | Base RMSE={overall['baseline_rmse']:.3f} "
        f"({overall['rmse_imp_vs_base_pct']:+.2f}%)"
    )

    # --------------------------------------------------------
    # 1. PHÂN TÍCH THEO TỈNH
    # --------------------------------------------------------
    prov_rows = []
    for prov, grp in val_df.groupby("province"):
        row = {"province": prov}
        row.update(calc_group_stats(grp))
        prov_rows.append(row)
    prov_df = pd.DataFrame(prov_rows).sort_values("rmse", ascending=False).reset_index(drop=True)
    prov_df.to_csv(out_dir / "01_error_by_province.csv", index=False, encoding="utf-8-sig")

    print("\n[1] THEO TỈNH (sắp xếp theo RMSE giảm dần):")
    print(prov_df[["province", "rmse", "mae", "bias", "baseline_rmse", "rmse_imp_vs_base_pct"]].to_string(index=False))

    fig, axes = plt.subplots(1, 2, figsize=(15, 5.5))
    p_plot = prov_df.iloc[::-1]
    axes[0].barh(p_plot["province"], p_plot["baseline_rmse"], color="#cbd5e1", label="Baseline 24h RMSE")
    axes[0].barh(p_plot["province"], p_plot["rmse"], color="#2563eb", alpha=0.88, label="Model RMSE")
    axes[0].set_title("RMSE theo từng tỉnh (Validation 01-06/2025)")
    axes[0].set_xlabel("RMSE (µg/m³)")
    axes[0].legend()
    axes[0].grid(axis="x", linestyle="--", alpha=0.35)

    b_colors = ["#dc2626" if b > 0 else "#0284c7" for b in p_plot["bias"]]
    axes[1].barh(p_plot["province"], p_plot["bias"], color=b_colors, alpha=0.88)
    axes[1].axvline(0.0, color="#111827", linewidth=1.0)
    axes[1].set_title("Bias trung bình e = y_true - y_pred theo tỉnh (>0: dự báo thấp hơn)")
    axes[1].set_xlabel("Bias (µg/m³)")
    axes[1].grid(axis="x", linestyle="--", alpha=0.35)
    plt.tight_layout()
    plt.savefig(plots_dir / "01_error_by_province.png", dpi=180)
    plt.close(fig)

    # --------------------------------------------------------
    # 2. PHÂN TÍCH THEO THÁNG / MÙA
    # --------------------------------------------------------
    val_df["month"] = val_df["timestamp"].dt.strftime("%Y-%m")
    val_df["season"] = np.where(val_df["timestamp"].dt.month <= 3, "Dong-Xuan (T1-T3)", "Chuyen mua/He (T4-T6)")

    month_rows = []
    for m, grp in val_df.groupby("month"):
        row = {"period": m, "group_type": "month"}
        row.update(calc_group_stats(grp))
        month_rows.append(row)
    for s, grp in val_df.groupby("season"):
        row = {"period": s, "group_type": "season"}
        row.update(calc_group_stats(grp))
        month_rows.append(row)
    month_df = pd.DataFrame(month_rows)
    month_df.to_csv(out_dir / "02_error_by_month_season.csv", index=False, encoding="utf-8-sig")

    print("\n[2] THEO THÁNG & MÙA:")
    print(month_df[["period", "mean_y_true", "rmse", "mae", "bias", "rmse_imp_vs_base_pct"]].to_string(index=False))

    m_only = month_df[month_df["group_type"] == "month"]
    fig, axes = plt.subplots(1, 2, figsize=(14, 5))
    axes[0].plot(m_only["period"], m_only["baseline_rmse"], marker="s", linestyle="--", color="#94a3b8", label="Baseline RMSE")
    axes[0].plot(m_only["period"], m_only["rmse"], marker="o", linewidth=2.2, color="#2563eb", label="Model RMSE")
    axes[0].plot(m_only["period"], m_only["mae"], marker="^", linewidth=1.8, color="#16a34a", label="Model MAE")
    axes[0].set_title("Diễn biến RMSE / MAE theo từng tháng (Validation 2025)")
    axes[0].set_ylabel("µg/m³")
    axes[0].legend()
    axes[0].grid(True, linestyle="--", alpha=0.35)

    axes[1].bar(m_only["period"], m_only["bias"], color=["#dc2626" if b > 0 else "#0284c7" for b in m_only["bias"]], alpha=0.88)
    axes[1].axhline(0.0, color="#111827", linewidth=1.0)
    axes[1].set_title("Bias trung bình theo tháng (>0: dự báo thấp hơn thực tế)")
    axes[1].set_ylabel("Bias (µg/m³)")
    axes[1].grid(axis="y", linestyle="--", alpha=0.35)
    plt.tight_layout()
    plt.savefig(plots_dir / "02_error_by_month.png", dpi=180)
    plt.close(fig)

    # --------------------------------------------------------
    # 3. PHÂN TÍCH THEO MỨC PM2.5 THỰC TẾ
    # --------------------------------------------------------
    bins = [-np.inf, 25.0, 50.0, 100.0, np.inf]
    labels = ["1. Thap (<25)", "2. Trung binh (25-50)", "3. Cao (50-100)", "4. Dinh o nhiem (>=100)"]
    val_df["pm25_level"] = pd.cut(val_df["y_true"], bins=bins, labels=labels, right=False)

    lvl_rows = []
    for lvl in labels:
        grp = val_df[val_df["pm25_level"] == lvl]
        row = {"pm25_level": lvl}
        row.update(calc_group_stats(grp))
        lvl_rows.append(row)
    lvl_df = pd.DataFrame(lvl_rows)
    lvl_df.to_csv(out_dir / "03_error_by_pm25_level.csv", index=False, encoding="utf-8-sig")

    print("\n[3] THEO MỨC PM2.5 THỰC TẾ:")
    print(lvl_df[["pm25_level", "n_samples", "rmse", "mae", "bias", "pct_underpredict_e_gt_0"]].to_string(index=False))

    fig, axes = plt.subplots(1, 2, figsize=(14, 5))
    axes[0].bar(lvl_df["pm25_level"], lvl_df["rmse"], color="#ea580c", alpha=0.88, label="RMSE")
    axes[0].bar(lvl_df["pm25_level"], lvl_df["mae"], color="#fb923c", alpha=0.88, label="MAE")
    axes[0].set_title("RMSE & MAE theo mức độ PM2.5 thực tế")
    axes[0].set_ylabel("µg/m³")
    axes[0].tick_params(axis="x", rotation=15)
    axes[0].legend()
    axes[0].grid(axis="y", linestyle="--", alpha=0.35)

    axes[1].bar(lvl_df["pm25_level"], lvl_df["bias"], color=["#dc2626" if b > 0 else "#0284c7" for b in lvl_df["bias"]], alpha=0.88)
    axes[1].axhline(0.0, color="#111827", linewidth=1.0)
    axes[1].set_title("Bias e = y_true - y_pred theo mức PM2.5 (Dương mạnh ở đỉnh = bỏ lỡ đỉnh)")
    axes[1].set_ylabel("Bias (µg/m³)")
    axes[1].tick_params(axis="x", rotation=15)
    axes[1].grid(axis="y", linestyle="--", alpha=0.35)
    plt.tight_layout()
    plt.savefig(plots_dir / "03_error_by_pm25_level.png", dpi=180)
    plt.close(fig)

    # --------------------------------------------------------
    # 4. PHÂN TÍCH THEO TỶ LỆ THIẾU DỮ LIỆU (QUAN SÁT VS NỘI SUY)
    # --------------------------------------------------------
    t_ins = val_df["target_is_inserted"].fillna(0).astype(int)
    o_ins = val_df["origin_is_inserted"].fillna(0).astype(int)
    val_df["missing_status"] = np.select(
        [
            (o_ins == 0) & (t_ins == 0),
            (o_ins == 1) & (t_ins == 0),
            (o_ins == 0) & (t_ins == 1),
            (o_ins == 1) & (t_ins == 1),
        ],
        [
            "1. Ca 2 quan sat that (0/0)",
            "2. Origin noi suy -> Target that (1/0)",
            "3. Origin that -> Target noi suy (0/1)",
            "4. Ca 2 noi suy (1/1)",
        ],
        default="Khac",
    )

    miss_rows = []
    for status, grp in val_df.groupby("missing_status"):
        row = {"missing_status": status}
        row.update(calc_group_stats(grp))
        miss_rows.append(row)
    miss_df = pd.DataFrame(miss_rows).sort_values("missing_status").reset_index(drop=True)
    miss_df.to_csv(out_dir / "04_error_by_missing_status.csv", index=False, encoding="utf-8-sig")

    print("\n[4] THEO TRẠNG THÁI THIẾU DỮ LIỆU (QUAN SÁT THẬT VS NỘI SUY):")
    print(miss_df[["missing_status", "n_samples", "rmse", "mae", "bias", "rmse_imp_vs_base_pct"]].to_string(index=False))

    fig, ax = plt.subplots(figsize=(10, 4.8))
    x_pos = np.arange(len(miss_df))
    ax.bar(x_pos - 0.18, miss_df["rmse"], width=0.35, color="#2563eb", label="Model RMSE")
    ax.bar(x_pos + 0.18, miss_df["baseline_rmse"], width=0.35, color="#cbd5e1", label="Baseline RMSE")
    ax.set_xticks(x_pos)
    ax.set_xticklabels(miss_df["missing_status"], rotation=15, ha="right")
    ax.set_ylabel("RMSE (µg/m³)")
    ax.set_title("So sánh sai số giữa mẫu quan sát thật và mẫu nội suy (Validation)")
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    plt.tight_layout()
    plt.savefig(plots_dir / "04_error_by_missing_status.png", dpi=180)
    plt.close(fig)

    # --------------------------------------------------------
    # 5. PHÂN TÍCH THEO THỜI ĐIỂM (RESIDUAL THEO THỜI GIAN & ACF)
    # --------------------------------------------------------
    daily_res = val_df.set_index("timestamp").resample("D")["residual"].agg(["mean", "std"]).reset_index()
    hourly_res = val_df.groupby(val_df["timestamp"].dt.hour)["residual"].agg(["mean", "std"]).reset_index()
    hourly_res.columns = ["hour", "mean_residual", "std_residual"]
    hourly_res.to_csv(out_dir / "05_residual_by_hour.csv", index=False, encoding="utf-8-sig")

    # Tính ACF của residual theo từng tỉnh rồi lấy trung bình + pooled ACF từ lag 1..72h
    val_sorted = val_df.sort_values(["province", "timestamp"]).copy()
    acf_rows = []
    for lag in range(1, 73):
        shifted = val_sorted.groupby("province")["residual"].shift(lag)
        valid = pd.DataFrame({"e": val_sorted["residual"], "e_lag": shifted}).dropna()
        acf_val = float(valid["e"].corr(valid["e_lag"]))
        acf_rows.append({"lag_hours": lag, "residual_acf": acf_val})
    acf_df = pd.DataFrame(acf_rows)
    acf_df.to_csv(out_dir / "05_residual_acf.csv", index=False, encoding="utf-8-sig")

    print("\n[5] TỰ TƯƠNG QUAN RESIDUAL (ACF) TẠI CÁC MỐC TRỄ QUAN TRỌNG:")
    for lag_m in [1, 2, 3, 6, 12, 24, 48, 72]:
        val_acf = float(acf_df.loc[acf_df["lag_hours"] == lag_m, "residual_acf"].iloc[0])
        print(f"  - Lag {lag_m:>2}h : ACF = {val_acf:+.4f}")

    fig, axes = plt.subplots(1, 3, figsize=(17, 4.8))
    axes[0].plot(daily_res["timestamp"], daily_res["mean"], color="#2563eb", linewidth=1.2)
    axes[0].axhline(0.0, color="#111827", linestyle="--", linewidth=1.0)
    axes[0].set_title("Residual trung bình theo ngày (01-06/2025)")
    axes[0].set_ylabel("Mean Residual e (µg/m³)")
    axes[0].tick_params(axis="x", rotation=30)
    axes[0].grid(True, linestyle="--", alpha=0.35)

    axes[1].plot(hourly_res["hour"], hourly_res["mean_residual"], marker="o", color="#7c3aed", linewidth=2.0)
    axes[1].axhline(0.0, color="#111827", linestyle="--", linewidth=1.0)
    axes[1].set_title("Residual trung bình theo giờ trong ngày (0-23h)")
    axes[1].set_xlabel("Giờ trong ngày (target_time)")
    axes[1].set_ylabel("Mean Residual e (µg/m³)")
    axes[1].grid(True, linestyle="--", alpha=0.35)

    conf = 1.96 / np.sqrt(len(val_df))
    axes[2].bar(acf_df["lag_hours"], acf_df["residual_acf"], color="#dc2626", alpha=0.8)
    axes[2].axhline(conf, color="#111827", linestyle="--", linewidth=0.9)
    axes[2].axhline(-conf, color="#111827", linestyle="--", linewidth=0.9)
    for m_lag in [24, 48, 72]:
        axes[2].axvline(m_lag, color="#6b7280", linestyle=":", alpha=0.6)
    axes[2].set_title("ACF của Residual (Lag 1h -> 72h)")
    axes[2].set_xlabel("Độ trễ (giờ)")
    axes[2].set_ylabel("Autocorrelation")
    axes[2].grid(True, linestyle="--", alpha=0.35)

    plt.tight_layout()
    plt.savefig(plots_dir / "05_residual_time_and_acf.png", dpi=180)
    plt.close(fig)

    print(f"\n[HOÀN TẤT] Đã xuất bảng dự báo Validation & toàn bộ 5 nhóm phân tích tại: {out_dir}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Phân tích sai số trên tập Validation từ checkpoint tốt nhất.")
    parser.add_argument("--checkpoint", type=Path, default=GLOBAL_ANN_DIR / "best_ann_model.pt")
    parser.add_argument("--output-dir", type=Path, default=BASE_DIR / "output" / "validation_error_analysis")
    parser.add_argument("--device", type=str, default="auto", choices=["auto", "cuda", "cpu"])
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    device = resolve_device(args.device)
    val_df, meta = run_validation_inference(args.checkpoint, device)
    analyze_and_plot(val_df, meta, args.output_dir)


if __name__ == "__main__":
    main()
