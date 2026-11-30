# -*- coding: utf-8 -*-
"""
Kiểm thử Permutation Importance trên mô hình đã huấn luyện (Checkpoint chọn theo Validation)
nhằm phát hiện các đặc trưng hoặc nhóm đặc trưng ĐÁNG NGHI (gây hại/overfit hoặc vô dụng).

Quy trình chuẩn:
    1. Giữ nguyên trọng số mô hình đã train (`best_ann_model.pt`), KHÔNG train lại.
    2. Đánh giá Validation RMSE gốc (base_val_rmse).
    3. Xáo trộn từng nhóm đặc trưng (Group Permutation) và từng đặc trưng đơn lẻ
       (Single-Feature Permutation), lặp nhiều lần (`--n-repeats`, mặc định 5) để lấy mean ± std.
    4. Dự báo lại và đo mức thay đổi:
           delta_rmse = permuted_val_rmse - base_val_rmse
       - delta_rmse >  +0.005 : Đặc trưng CÓ ÍCH (xáo trộn làm sai số tăng).
       - |delta_rmse| <= 0.005: Đáng nghi DƯ THỪA / KHÔNG ĐÓNG GÓP.
       - delta_rmse <  -0.005 : Đáng nghi GÂY HẠI / OVERFIT (xáo trộn lại làm Val RMSE giảm!).

Chạy:
    python code/permutation_importance_test.py
    python code/permutation_importance_test.py --checkpoint output/global_gat/best_ann_model.pt --n-repeats 5
"""

from __future__ import annotations

import argparse
import io
import sys
import time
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

STATIC_SPATIAL_COLS = {"latitude_norm", "longitude_norm"}


@torch.no_grad()
def eval_val_rmse(
    model: torch.nn.Module,
    x_val: torch.Tensor,
    y_val: torch.Tensor,
    lag0_val: torch.Tensor,
    device: torch.device,
) -> Tuple[float, float]:
    """Trả về (Global Val RMSE, Macro Per-Province Val RMSE)."""
    model.eval()
    preds = model(x_val.to(device), lag0_val.to(device))
    preds_np = np.clip(preds.cpu().numpy(), 0.0, None)
    y_np = y_val.cpu().numpy()
    err2 = (y_np - preds_np) ** 2
    global_rmse = float(np.sqrt(np.mean(err2)))
    macro_prov_rmse = float(np.mean(np.sqrt(np.mean(err2, axis=0))))
    return global_rmse, macro_prov_rmse


def permute_columns(
    x_base: torch.Tensor,
    lag0_base: torch.Tensor,
    col_indices: List[int],
    col_names: List[str],
    rng: np.random.Generator,
    also_permute_anchor: bool = False,
) -> Tuple[torch.Tensor, torch.Tensor]:
    """
    Xáo trộn nhóm cột trong X_val (T, N, F):
    - Biến biến thiên theo thời gian: xáo trộn cùng một hoán vị theo trục thời gian T (cho từng trạm)
      để phá vỡ mối quan hệ thời gian nhưng giữ nguyên phân phối từng trạm.
    - Biến tĩnh theo tọa độ (latitude_norm, longitude_norm, station_id_*): xáo trộn theo trục trạm N
      (vì chúng hằng số theo thời gian).
    """
    x_perm = x_base.clone()
    lag0_perm = lag0_base.clone()
    t_steps, n_stations, _ = x_perm.shape

    dyn_indices = [idx for idx, name in zip(col_indices, col_names) if name not in STATIC_SPATIAL_COLS and not name.startswith("station_id_")]
    stat_indices = [idx for idx, name in zip(col_indices, col_names) if name in STATIC_SPATIAL_COLS or name.startswith("station_id_")]

    if dyn_indices or also_permute_anchor:
        # Dùng chung hoán vị thời gian cho các cột trong cùng nhóm để giữ tính đồng bộ khi xáo trộn nhóm
        for s in range(n_stations):
            perm_t = torch.from_numpy(rng.permutation(t_steps))
            if dyn_indices:
                x_perm[:, s, dyn_indices] = x_perm[perm_t, s][:, dyn_indices]
            if also_permute_anchor:
                lag0_perm[:, s] = lag0_perm[perm_t, s]

    if stat_indices:
        # Xáo trộn tọa độ/định danh tĩnh giữa các trạm (đảm bảo khác trạm gốc)
        perm_n = rng.permutation(n_stations)
        if np.all(perm_n == np.arange(n_stations)) and n_stations > 1:
            perm_n = np.roll(perm_n, 1)
        perm_n_t = torch.from_numpy(perm_n)
        x_perm[:, :, stat_indices] = x_perm[:, perm_n_t][:, :, stat_indices]

    return x_perm, lag0_perm


def build_feature_groups(all_feature_cols: List[str]) -> Dict[str, List[str]]:
    groups_def = {
        "1. PM2.5 Lags (trong X)": [c for c in all_feature_cols if c.startswith("pm25_lag")],
        "2. PM2.5 Rolling & Std": [c for c in all_feature_cols if c.startswith("pm25_roll") or c in ("pm25_std24", "pm25_diff_1h", "pm25_diff_24h")],
        "3. Chat o nhiem phu (PM10, AQI)": [c for c in all_feature_cols if c in ("pm10_lag0", "aqi_lag0")],
        "4. Khi tuong co ban (t+24h)": [
            c for c in all_feature_cols
            if c in (
                "temperature_2m", "relative_humidity_2m", "dew_point_2m",
                "surface_pressure", "precipitation", "wind_speed_10m",
                "wind_direction_10m", "boundary_layer_height",
            )
        ],
        "5. Nhiet dong luc & Bien thien 24h": [
            c for c in all_feature_cols
            if c in (
                "wind_dir_sin", "wind_dir_cos", "dew_point_deficit",
                "ventilation_coef", "temp_diff_24h", "pressure_diff_24h",
                "pblh_diff_24h", "precip_sum_24h",
            )
        ],
        "6a. Thoi gian trong ngay (Hour/Dow)": [
            c for c in all_feature_cols
            if c in ("hour", "day_of_week", "is_weekend", "hour_sin", "hour_cos", "dow_sin", "dow_cos")
        ],
        "6b. Chu ky mua vu nam (Day-of-Year)": [
            c for c in all_feature_cols
            if c in ("day_of_year_sin", "day_of_year_cos")
        ],
        "7. Toa do dia ly tinh (Lat/Lon)": [c for c in all_feature_cols if c in STATIC_SPATIAL_COLS],
        "8. One-Hot station_id_*": [c for c in all_feature_cols if c.startswith("station_id_")],
    }
    return {k: v for k, v in groups_def.items() if len(v) > 0}


def classify_status(delta_rmse: float, eps: float = 0.005) -> str:
    if delta_rmse < -eps:
        return "DANG NGHI: GAY HAI / OVERFIT (xao tron lam RMSE giam)"
    if abs(delta_rmse) <= eps:
        return "DANG NGHI: DU THUA / VO DUNG (khong anh huong)"
    if delta_rmse < 0.05:
        return "Tac dong rat nho"
    return "Quan trong (Co ich)"


def main() -> None:
    t0 = time.perf_counter()
    parser = argparse.ArgumentParser(description="Kiểm thử Permutation Importance trên tập Validation.")
    parser.add_argument("--checkpoint", type=Path, default=GLOBAL_ANN_DIR / "best_ann_model.pt")
    parser.add_argument("--output-dir", type=Path, default=BASE_DIR / "output" / "permutation_importance")
    parser.add_argument("--n-repeats", type=int, default=5, help="Số lần lặp xáo trộn mỗi đặc trưng/nhóm (mặc định: 5).")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--device", type=str, default="auto", choices=["auto", "cuda", "cpu"])
    args = parser.parse_args()

    device = resolve_device(args.device)
    out_dir: Path = args.output_dir
    plots_dir = out_dir / "plots"
    plots_dir.mkdir(parents=True, exist_ok=True)

    # 1. Nạp nguyên trạng checkpoint đã train (KHÔNG train lại)
    ckpt = torch.load(args.checkpoint, map_location=device, weights_only=False)
    station_meta = pd.DataFrame(ckpt["station_meta"]).sort_values("station_idx").reset_index(drop=True)
    best_config = ckpt["best_config"]
    continuous_cols: List[str] = ckpt["continuous_cols"]
    all_feature_cols: List[str] = ckpt["all_feature_cols"]
    scaler_mean = np.array(ckpt["scaler_mean"], dtype=np.float32)
    scaler_scale = np.array(ckpt["scaler_scale"], dtype=np.float32)
    model_type = str(ckpt.get("model_type", best_config.get("model_type", "ann")))

    # Nạp đúng tập Validation (10% theo phân chia chuẩn 70/10/20 từ train_global_ann)
    feats, _, _, _, _ = load_features_dataset(use_parquet=True)
    feats_sorted = feats.sort_values(["target_time", "station_idx"]).reset_index(drop=True)
    times = np.sort(feats_sorted["target_time"].unique())
    train_end = pd.Timestamp(times[int(len(times) * 0.70) - 1])
    val_end = pd.Timestamp(times[int(len(times) * 0.80) - 1])
    df_val = feats_sorted[(feats_sorted["target_time"] > train_end) & (feats_sorted["target_time"] <= val_end)].copy().reset_index(drop=True)

    n_stations = len(station_meta)
    t_steps = len(df_val) // n_stations
    df_scaled = df_val[all_feature_cols].copy()
    cont_vals = df_scaled[continuous_cols].to_numpy(dtype=np.float32)
    df_scaled[continuous_cols] = (cont_vals - scaler_mean) / np.where(scaler_scale == 0, 1.0, scaler_scale)

    x_val = torch.from_numpy(df_scaled.to_numpy(dtype=np.float32).reshape(t_steps, n_stations, len(all_feature_cols)))
    y_val = torch.from_numpy(df_val["y"].to_numpy(dtype=np.float32).reshape(t_steps, n_stations))
    lag0_val = torch.from_numpy(df_val["pm25_lag0"].to_numpy(dtype=np.float32).reshape(t_steps, n_stations))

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

    # 2. Đánh giá Validation RMSE gốc
    base_rmse, base_macro_rmse = eval_val_rmse(model, x_val, y_val, lag0_val, device)
    print("\n" + "=" * 86)
    print(
        f"PERMUTATION IMPORTANCE TRÊN TẬP VALIDATION ({model_type.upper()} | "
        f"best_epoch={ckpt.get('best_epoch')} | {len(all_feature_cols)} features | n_repeats={args.n_repeats})"
    )
    print("=" * 86)
    print(f"-> Validation RMSE GỐC       : {base_rmse:.4f} µg/m³")
    print(f"-> Macro Per-Province RMSE   : {base_macro_rmse:.4f} µg/m³")

    col_to_idx = {c: i for i, c in enumerate(all_feature_cols)}
    rng = np.random.default_rng(args.seed)

    # 3A. GROUP PERMUTATION IMPORTANCE
    groups = build_feature_groups(all_feature_cols)
    group_rows = []
    for grp_name, cols in groups.items():
        idxs = [col_to_idx[c] for c in cols]
        deltas, macro_deltas = [], []
        for _ in range(args.n_repeats):
            xp, lp = permute_columns(x_val, lag0_val, idxs, cols, rng, also_permute_anchor=False)
            r_p, mr_p = eval_val_rmse(model, xp, y_val, lp, device)
            deltas.append(r_p - base_rmse)
            macro_deltas.append(mr_p - base_macro_rmse)
        mean_d = float(np.mean(deltas))
        group_rows.append({
            "group": grp_name,
            "n_features": len(cols),
            "base_val_rmse": base_rmse,
            "perm_val_rmse": base_rmse + mean_d,
            "delta_rmse_mean": mean_d,
            "delta_rmse_std": float(np.std(deltas)),
            "delta_macro_prov_rmse": float(np.mean(macro_deltas)),
            "delta_rmse_pct": float(100.0 * mean_d / base_rmse),
            "status": classify_status(mean_d),
        })

    # Thêm phép thử đặc biệt: Xáo trộn cả pm25_lag0 ở X + nhánh neo lag0 (tổng tác động đầu-cuối)
    if "pm25_lag0" in col_to_idx:
        deltas_a, mdeltas_a = [], []
        for _ in range(args.n_repeats):
            xp, lp = permute_columns(x_val, lag0_val, [col_to_idx["pm25_lag0"]], ["pm25_lag0"], rng, also_permute_anchor=True)
            r_p, mr_p = eval_val_rmse(model, xp, y_val, lp, device)
            deltas_a.append(r_p - base_rmse)
            mdeltas_a.append(mr_p - base_macro_rmse)
        mean_da = float(np.mean(deltas_a))
        group_rows.append({
            "group": "0. [End-to-End] pm25_lag0 (X + Neo lag0)",
            "n_features": 1,
            "base_val_rmse": base_rmse,
            "perm_val_rmse": base_rmse + mean_da,
            "delta_rmse_mean": mean_da,
            "delta_rmse_std": float(np.std(deltas_a)),
            "delta_macro_prov_rmse": float(np.mean(mdeltas_a)),
            "delta_rmse_pct": float(100.0 * mean_da / base_rmse),
            "status": classify_status(mean_da),
        })

    group_df = pd.DataFrame(group_rows).sort_values("delta_rmse_mean", ascending=False).reset_index(drop=True)
    group_df.to_csv(out_dir / "01_group_permutation_importance.csv", index=False, encoding="utf-8-sig")

    print("\n[A] KẾT QUẢ XÁO TRỘN THEO NHÓM ĐẶC TRƯNG (sắp xếp theo ΔRMSE giảm dần):")
    for _, r in group_df.iterrows():
        print(
            f"  - {r['group']:<42} ({int(r['n_features']):>2} cột) | "
            f"ΔRMSE = {r['delta_rmse_mean']:+.4f} ± {r['delta_rmse_std']:.4f} "
            f"({r['delta_rmse_pct']:+.2f}%) | {r['status']}"
        )

    # 3B. SINGLE-FEATURE PERMUTATION IMPORTANCE
    feat_rows = []
    for col in all_feature_cols:
        idx = col_to_idx[col]
        deltas, macro_deltas = [], []
        for _ in range(args.n_repeats):
            xp, lp = permute_columns(x_val, lag0_val, [idx], [col], rng, also_permute_anchor=False)
            r_p, mr_p = eval_val_rmse(model, xp, y_val, lp, device)
            deltas.append(r_p - base_rmse)
            macro_deltas.append(mr_p - base_macro_rmse)
        mean_d = float(np.mean(deltas))
        feat_rows.append({
            "feature": col,
            "perm_axis": "stations" if (col in STATIC_SPATIAL_COLS or col.startswith("station_id_")) else "time",
            "base_val_rmse": base_rmse,
            "perm_val_rmse": base_rmse + mean_d,
            "delta_rmse_mean": mean_d,
            "delta_rmse_std": float(np.std(deltas)),
            "delta_macro_prov_rmse": float(np.mean(macro_deltas)),
            "delta_rmse_pct": float(100.0 * mean_d / base_rmse),
            "status": classify_status(mean_d),
        })

    feat_df = pd.DataFrame(feat_rows).sort_values("delta_rmse_mean", ascending=False).reset_index(drop=True)
    feat_df.to_csv(out_dir / "02_feature_permutation_importance.csv", index=False, encoding="utf-8-sig")

    print("\n[B] TOP 10 ĐẶC TRƯNG QUAN TRỌNG NHẤT (ΔRMSE dương lớn nhất):")
    for _, r in feat_df.head(10).iterrows():
        print(
            f"  + {r['feature']:<26} | ΔRMSE = {r['delta_rmse_mean']:+.4f} ± {r['delta_rmse_std']:.4f} "
            f"({r['delta_rmse_pct']:+.2f}%)"
        )

    suspicious_df = feat_df[feat_df["delta_rmse_mean"] <= 0.005].sort_values("delta_rmse_mean", ascending=True)
    print(f"\n[C] CÁC ĐẶC TRƯNG ĐÁNG NGHI (ΔRMSE <= +0.005 — gây hại hoặc dư thừa: {len(suspicious_df)}/{len(feat_df)} biến):")
    for _, r in suspicious_df.iterrows():
        print(
            f"  ! {r['feature']:<26} | ΔRMSE = {r['delta_rmse_mean']:+.4f} ± {r['delta_rmse_std']:.4f} "
            f"| {r['status']}"
        )

    # 4. Vẽ biểu đồ tổng hợp
    fig, axes = plt.subplots(1, 2, figsize=(16, 7.5))

    # Trái: Group Permutation (bỏ dòng End-to-End quá lớn khỏi scale để nhìn rõ các nhóm trong X)
    g_plot = group_df[~group_df["group"].str.startswith("0.")].iloc[::-1]
    g_colors = ["#dc2626" if v < 0 else ("#9ca3af" if v <= 0.005 else "#2563eb") for v in g_plot["delta_rmse_mean"]]
    axes[0].barh(g_plot["group"], g_plot["delta_rmse_mean"], xerr=g_plot["delta_rmse_std"], color=g_colors, alpha=0.88, capsize=3)
    axes[0].axvline(0.0, color="#111827", linewidth=1.0)
    axes[0].set_title(f"Group Permutation Importance trên Validation\n(Base RMSE = {base_rmse:.3f} µg/m³)")
    axes[0].set_xlabel("Thay đổi Validation RMSE: ΔRMSE (µg/m³) — Âm = Đáng nghi gây hại")
    axes[0].grid(axis="x", linestyle="--", alpha=0.35)

    # Phải: Single Feature Permutation (toàn bộ các đặc trưng)
    f_plot = feat_df.iloc[::-1]
    f_colors = ["#dc2626" if v < -0.005 else ("#9ca3af" if v <= 0.005 else "#0284c7") for v in f_plot["delta_rmse_mean"]]
    axes[1].barh(f_plot["feature"], f_plot["delta_rmse_mean"], xerr=f_plot["delta_rmse_std"], color=f_colors, alpha=0.88, capsize=2)
    axes[1].axvline(0.0, color="#111827", linewidth=1.0)
    axes[1].set_title(f"Single-Feature Permutation Importance ({len(feat_df)} đặc trưng)")
    axes[1].set_xlabel("ΔRMSE (µg/m³) — Xanh: Có ích | Xám: Dư thừa | Đỏ: Đáng nghi gây hại")
    axes[1].tick_params(axis="y", labelsize=8)
    axes[1].grid(axis="x", linestyle="--", alpha=0.35)

    plt.tight_layout()
    plt.savefig(plots_dir / "permutation_importance_summary.png", dpi=180)
    plt.close(fig)

    print("\n" + "=" * 86)
    print(f"HOÀN TẤT TRONG {time.perf_counter() - t0:.1f}s | Kết quả lưu tại: {out_dir}")
    print("=" * 86)


if __name__ == "__main__":
    main()
