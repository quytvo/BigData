"""
plot_province_predictions.py
============================
Generates clean, publication-ready line charts comparing Actual PM2.5 vs Global ANN PM2.5
for all 11 provinces:
1. Test Set 6-month Daily Mean (2025-12-31 -> 2026-06-30) from output/global_ann_4y/predictions.csv
   - 11 individual charts: output/global_ann_4y/charts/test_daily/<slug>.png
   - 1 overview grid (4x3): output/global_ann_4y/charts/all_11_provinces_test_daily.png
2. Direct Multi-Horizon 7-day Hourly Forecast (168h: 2026-06-24 -> 2026-06-30) from data_test/du_bao/*.csv
   - 11 individual charts: output/global_ann_4y/charts/forecast_168h/<slug>.png
   - 1 overview grid (4x3): output/global_ann_4y/charts/all_11_provinces_forecast_168h.png
"""

from __future__ import annotations

import sys
import unicodedata
from pathlib import Path
from typing import Dict, List

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PRED_CSV = PROJECT_ROOT / "output" / "global_ann_4y" / "predictions.csv"
FORECAST_DIR = PROJECT_ROOT / "data_test" / "du_bao"
CHARTS_DIR = PROJECT_ROOT / "output" / "global_ann_4y" / "charts"

COLOR_ACTUAL = "#1D4ED8"  # Royal Blue
COLOR_ANN = "#DC2626"     # Crimson Red
COLOR_GRID = "#E5E7EB"


def slugify_vn(text: str) -> str:
    text = text.replace("Đ", "D").replace("đ", "d")
    norm = unicodedata.normalize("NFD", text)
    ascii_str = "".join(ch for ch in norm if unicodedata.category(ch) != "Mn")
    return ascii_str.lower().strip().replace(" ", "_")


def calc_stats(y_true: np.ndarray, y_pred: np.ndarray) -> Dict[str, float]:
    rmse = float(np.sqrt(np.mean((y_true - y_pred) ** 2)))
    mae = float(np.mean(np.abs(y_true - y_pred)))
    ss_res = float(np.sum((y_true - y_pred) ** 2))
    ss_tot = float(np.sum((y_true - np.mean(y_true)) ** 2))
    r2 = 1.0 - ss_res / max(ss_tot, 1e-12)
    return {"rmse": rmse, "mae": mae, "r2": r2}


def style_axes(ax: plt.Axes) -> None:
    ax.grid(True, linestyle="--", linewidth=0.6, color=COLOR_GRID, alpha=0.9)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.set_facecolor("#FFFFFF")


def plot_test_daily_charts() -> List[Path]:
    """Plots 6-month Test Set (Daily Mean) Actual PM2.5 vs Global ANN PM2.5 for all 11 provinces."""
    df = pd.read_csv(PRED_CSV)
    df["target_time"] = pd.to_datetime(df["target_time"])
    df["date"] = df["target_time"].dt.floor("D")

    out_dir = CHARTS_DIR / "test_daily"
    out_dir.mkdir(parents=True, exist_ok=True)
    provinces = sorted(df["province_name"].unique().tolist())

    saved_paths: List[Path] = []

    # 1. Individual high-res chart per province
    for prov in provinces:
        sub_h = df[df["province_name"] == prov].sort_values("target_time")
        st_h = calc_stats(sub_h["y_true"].to_numpy(), sub_h["y_global_ann"].to_numpy())
        daily = sub_h.groupby("date", as_index=False)[["y_true", "y_global_ann"]].mean()

        fig, ax = plt.subplots(figsize=(11, 4.4), dpi=160)
        ax.plot(daily["date"], daily["y_true"], color=COLOR_ACTUAL, linewidth=1.8, label="Actual PM2.5 (Thực đo)")
        ax.plot(daily["date"], daily["y_global_ann"], color=COLOR_ANN, linewidth=1.6, linestyle="--", label="Global ANN PM2.5 (Dự báo +24h)")
        ax.fill_between(daily["date"], daily["y_true"], daily["y_global_ann"], color="#FCA5A5", alpha=0.18)

        style_axes(ax)
        ax.set_title(
            f"{prov} — Actual PM2.5 vs Global ANN PM2.5 (Tập Test: 01–06/2026, TB ngày)\n"
            f"RMSE theo giờ: {st_h['rmse']:.2f} µg/m³  |  MAE: {st_h['mae']:.2f} µg/m³  |  R²: {st_h['r2']:.3f}",
            fontsize=11.5, fontweight="bold", pad=10,
        )
        ax.set_ylabel("PM2.5 (µg/m³)", fontsize=10)
        ax.set_xlabel("Thời gian", fontsize=10)
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%d/%m"))
        ax.xaxis.set_major_locator(mdates.DayLocator(interval=15))
        ax.legend(loc="upper right", frameon=True, facecolor="white", framealpha=0.92, fontsize=9.5)

        fig.tight_layout()
        p_out = out_dir / f"{slugify_vn(prov)}.png"
        fig.savefig(p_out, dpi=160)
        plt.close(fig)
        saved_paths.append(p_out)

    # 2. Combined 4x3 overview grid
    fig, axes = plt.subplots(4, 3, figsize=(19, 14), dpi=150)
    axes_flat = axes.flatten()
    for idx, prov in enumerate(provinces):
        ax = axes_flat[idx]
        sub_h = df[df["province_name"] == prov].sort_values("target_time")
        st_h = calc_stats(sub_h["y_true"].to_numpy(), sub_h["y_global_ann"].to_numpy())
        daily = sub_h.groupby("date", as_index=False)[["y_true", "y_global_ann"]].mean()

        ax.plot(daily["date"], daily["y_true"], color=COLOR_ACTUAL, linewidth=1.4, label="Actual PM2.5")
        ax.plot(daily["date"], daily["y_global_ann"], color=COLOR_ANN, linewidth=1.3, linestyle="--", label="Global ANN PM2.5")
        style_axes(ax)
        ax.set_title(f"{prov} (RMSE={st_h['rmse']:.2f}, R²={st_h['r2']:.2f})", fontsize=10.5, fontweight="bold")
        ax.set_ylabel("µg/m³", fontsize=8.5)
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%m/%y"))
        ax.xaxis.set_major_locator(mdates.MonthLocator(interval=1))
        ax.tick_params(axis="both", labelsize=8)

    # Last empty cell -> Legend & Summary
    ax_leg = axes_flat[-1]
    ax_leg.axis("off")
    handles, labels = axes_flat[0].get_legend_handles_labels()
    ax_leg.legend(handles, labels, loc="center", fontsize=12, frameon=True, facecolor="#F9FAFB", edgecolor="#D1D5DB")
    ax_leg.text(
        0.5, 0.22,
        "Tập Test toàn cục (11 tỉnh | 48,004 giờ)\n31/12/2025 → 30/06/2026\nGlobal RMSE: 22.53 | MAE: 15.92 | R²: 0.652",
        ha="center", va="center", fontsize=10, color="#374151", transform=ax_leg.transAxes,
    )

    fig.suptitle(
        "SO SÁNH ACTUAL PM2.5 VÀ GLOBAL ANN PM2.5 TRÊN TẬP TEST (TRUNG BÌNH NGÀY — 11 TỈNH THÀNH)",
        fontsize=14, fontweight="bold", y=0.992,
    )
    fig.tight_layout(rect=[0, 0, 1, 0.975])
    grid_path = CHARTS_DIR / "all_11_provinces_test_daily.png"
    fig.savefig(grid_path, dpi=150)
    plt.close(fig)
    saved_paths.append(grid_path)
    return saved_paths


def plot_forecast_168h_charts() -> List[Path]:
    """Plots 7-day (168h) hourly Actual PM2.5 vs Direct ANN PM2.5 from data_test/du_bao/*.csv."""
    csv_files = sorted(FORECAST_DIR.glob("*.csv"))
    out_dir = CHARTS_DIR / "forecast_168h"
    out_dir.mkdir(parents=True, exist_ok=True)

    saved_paths: List[Path] = []
    loaded: List[tuple[str, pd.DataFrame, Dict[str, float]]] = []

    for fpath in csv_files:
        df = pd.read_csv(fpath)
        df["forecast_datetime"] = pd.to_datetime(df["forecast_datetime"])
        prov = str(df["province_name"].iloc[0])
        st = calc_stats(df["pm25_actual"].to_numpy(), df["pm25_pred_ann"].to_numpy())
        loaded.append((prov, df, st))

        fig, ax = plt.subplots(figsize=(11, 4.4), dpi=160)
        ax.plot(df["forecast_datetime"], df["pm25_actual"], color=COLOR_ACTUAL, linewidth=1.8, label="Actual PM2.5 (Thực đo)")
        ax.plot(df["forecast_datetime"], df["pm25_pred_ann"], color=COLOR_ANN, linewidth=1.7, linestyle="--", label="Global ANN PM2.5 (Dự báo 1→168h)")
        ax.fill_between(df["forecast_datetime"], df["pm25_actual"], df["pm25_pred_ann"], color="#FCA5A5", alpha=0.18)

        style_axes(ax)
        ax.set_title(
            f"{prov} — Dự báo 7 ngày theo giờ (24/06/2026 → 30/06/2026): Actual vs Global ANN\n"
            f"RMSE 168h: {st['rmse']:.2f} µg/m³  |  MAE 168h: {st['mae']:.2f} µg/m³",
            fontsize=11.5, fontweight="bold", pad=10,
        )
        ax.set_ylabel("PM2.5 (µg/m³)", fontsize=10)
        ax.set_xlabel("Thời gian dự báo (giờ)", fontsize=10)
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%d/%m"))
        ax.xaxis.set_major_locator(mdates.DayLocator(interval=1))
        ax.legend(loc="upper right", frameon=True, facecolor="white", framealpha=0.92, fontsize=9.5)

        fig.tight_layout()
        p_out = out_dir / f"{fpath.stem}.png"
        fig.savefig(p_out, dpi=160)
        plt.close(fig)
        saved_paths.append(p_out)

    # Combined 4x3 overview grid
    loaded.sort(key=lambda x: x[0])
    fig, axes = plt.subplots(4, 3, figsize=(19, 14), dpi=150)
    axes_flat = axes.flatten()
    for idx, (prov, df, st) in enumerate(loaded):
        ax = axes_flat[idx]
        ax.plot(df["forecast_datetime"], df["pm25_actual"], color=COLOR_ACTUAL, linewidth=1.4, label="Actual PM2.5")
        ax.plot(df["forecast_datetime"], df["pm25_pred_ann"], color=COLOR_ANN, linewidth=1.3, linestyle="--", label="Global ANN PM2.5")
        style_axes(ax)
        ax.set_title(f"{prov} (RMSE 168h={st['rmse']:.2f}, MAE={st['mae']:.2f})", fontsize=10.5, fontweight="bold")
        ax.set_ylabel("µg/m³", fontsize=8.5)
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%d/%m"))
        ax.xaxis.set_major_locator(mdates.DayLocator(interval=2))
        ax.tick_params(axis="both", labelsize=8)

    ax_leg = axes_flat[-1]
    ax_leg.axis("off")
    handles, labels = axes_flat[0].get_legend_handles_labels()
    ax_leg.legend(handles, labels, loc="center", fontsize=12, frameon=True, facecolor="#F9FAFB", edgecolor="#D1D5DB")
    ax_leg.text(
        0.5, 0.22,
        "Dự báo Direct Multi-Horizon (168 giờ liên tiếp)\nGốc xuất phát: 23/06/2026 23:00\nDự báo: 24/06/2026 → 30/06/2026",
        ha="center", va="center", fontsize=10, color="#374151", transform=ax_leg.transAxes,
    )

    fig.suptitle(
        "SO SÁNH ACTUAL PM2.5 VÀ GLOBAL ANN PM2.5 — DỰ BÁO 7 NGÀY THEO GIỜ (168H — 11 TỈNH THÀNH)",
        fontsize=14, fontweight="bold", y=0.992,
    )
    fig.tight_layout(rect=[0, 0, 1, 0.975])
    grid_path = CHARTS_DIR / "all_11_provinces_forecast_168h.png"
    fig.savefig(grid_path, dpi=150)
    plt.close(fig)
    saved_paths.append(grid_path)
    return saved_paths


def main() -> None:
    p1 = plot_test_daily_charts()
    p2 = plot_forecast_168h_charts()
    print(f"[OK] Đã tạo {len(p1)} biểu đồ Tập Test (TB ngày) tại: {CHARTS_DIR / 'test_daily'}")
    print(f"[OK] Đã tạo {len(p2)} biểu đồ Dự báo 168h theo giờ tại: {CHARTS_DIR / 'forecast_168h'}")
    print(f"[OK] Ảnh lưới tổng hợp 11 tỉnh:")
    print(f"     - {CHARTS_DIR / 'all_11_provinces_test_daily.png'}")
    print(f"     - {CHARTS_DIR / 'all_11_provinces_forecast_168h.png'}")


if __name__ == "__main__":
    main()
