# -*- coding: utf-8 -*-
"""
Phân tích toàn diện mối quan hệ giữa nồng độ PM2.5 (y = PM2.5 tại t + 24h)
và toàn bộ đặc trưng đầu vào hiện tại (33 đặc trưng đã chọn lọc) theo quy trình chuẩn 6 bước:

    1. EDA (Phân tích dữ liệu khám phá)
    2. Spearman Rank Correlation (Tương quan hạng đơn điệu)
    3. Mutual Information (Thông tin tương hỗ - phát hiện quan hệ phi tuyến)
    4. Kiểm tra đa cộng tuyến (Ma trận tương quan & VIF)
    5. SHAP & Permutation Importance (Huấn luyện trên Train 2024, đánh giá trên Val 2025)
    6. Lag & Cross-Correlation (Tự tương quan ACF & tương quan trễ chéo CCF)

Chạy:
    python code/correlation.py
    python code/correlation.py --sample-size 30000 --max-lag 48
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
import seaborn as sns
from lightgbm import LGBMRegressor
from scipy import stats
from sklearn.feature_selection import mutual_info_regression
from sklearn.inspection import permutation_importance

CURRENT_DIR = Path(__file__).resolve().parent
BASE_DIR = CURRENT_DIR.parent
TRAINING_DIR = CURRENT_DIR / "training"
if str(TRAINING_DIR) not in sys.path:
    sys.path.insert(0, str(TRAINING_DIR))

from common import TRAIN_FRAC, VAL_FRAC, WEATHER_COLS, THERMO_DERIVED_COLS
from train_global_ann import load_features_dataset

try:
    import shap
except ImportError:
    shap = None


plt.rcParams["font.sans-serif"] = ["DejaVu Sans", "Arial", "Segoe UI"]
plt.rcParams["axes.unicode_minus"] = False


# ============================================================
# BƯỚC 1: EDA (EXPLORATORY DATA ANALYSIS)
# ============================================================

def run_eda(
    feats: pd.DataFrame,
    all_feature_cols: List[str],
    continuous_cols: List[str],
    out_dir: Path,
    plots_dir: Path,
) -> pd.DataFrame:
    print("\n" + "=" * 78)
    print("BƯỚC 1/6: EDA — THỐNG KÊ MÔ TẢ, PHÂN PHỐI & KIỂM TRA CHẤT LƯỢNG DỮ LIỆU")
    print("=" * 78)

    cols_to_describe = ["y"] + all_feature_cols
    records = []
    for col in cols_to_describe:
        s = feats[col]
        is_cont = col in continuous_cols or col == "y"
        records.append({
            "feature": col,
            "type": "continuous" if is_cont else "binary_onehot",
            "count": int(s.notna().sum()),
            "missing_cnt": int(s.isna().sum()),
            "missing_pct": float(s.isna().mean() * 100.0),
            "mean": float(s.mean()),
            "std": float(s.std()),
            "min": float(s.min()),
            "q25": float(s.quantile(0.25)),
            "median": float(s.median()),
            "q75": float(s.quantile(0.75)),
            "q95": float(s.quantile(0.95)),
            "max": float(s.max()),
            "skewness": float(s.skew()) if is_cont else np.nan,
            "kurtosis": float(s.kurtosis()) if is_cont else np.nan,
        })

    eda_df = pd.DataFrame(records)
    eda_df.to_csv(out_dir / "01_eda_summary.csv", index=False, encoding="utf-8-sig")

    prov_df = (
        feats.groupby("province_name", observed=True)["y"]
        .agg(["count", "mean", "std", "median", "min", "max"])
        .sort_values("mean", ascending=False)
        .reset_index()
    )
    prov_df.to_csv(out_dir / "01_eda_by_province.csv", index=False, encoding="utf-8-sig")

    y = feats["y"]
    q1, q3 = float(y.quantile(0.25)), float(y.quantile(0.75))
    iqr = q3 - q1
    outlier_pct = float(((y < q1 - 1.5 * iqr) | (y > q3 + 1.5 * iqr)).mean() * 100.0)
    print(
        f"-> Tổng mẫu: {len(feats):,} | Số đặc trưng: {len(all_feature_cols)} "
        f"| NaN tổng: {int(feats[cols_to_describe].isna().sum().sum())}"
    )
    print(
        f"-> Nhãn mục tiêu y (PM2.5 t+24h): mean={y.mean():.2f}, median={y.median():.2f}, "
        f"std={y.std():.2f}, max={y.max():.2f}, skew={y.skew():.2f}, IQR outliers={outlier_pct:.2f}%"
    )

    fig, axes = plt.subplots(1, 2, figsize=(15, 5.5))
    sns.histplot(y.clip(upper=y.quantile(0.995)), bins=60, kde=True, ax=axes[0], color="#2563eb")
    axes[0].axvline(y.mean(), color="#dc2626", linestyle="--", label=f"Mean = {y.mean():.1f}")
    axes[0].axvline(y.median(), color="#16a34a", linestyle="-.", label=f"Median = {y.median():.1f}")
    axes[0].set_title("Phân phối PM2.5 mục tiêu (y tại t+24h, cắt 99.5%)")
    axes[0].set_xlabel("PM2.5 (µg/m³)")
    axes[0].set_ylabel("Tần suất")
    axes[0].legend()

    order = prov_df["province_name"].tolist()
    sns.boxplot(
        data=feats,
        x="province_name",
        y="y",
        order=order,
        showfliers=False,
        ax=axes[1],
        color="#60a5fa",
    )
    axes[1].set_title("Phân bố PM2.5 (y) theo 11 Tỉnh/Thành phố")
    axes[1].set_xlabel("")
    axes[1].set_ylabel("PM2.5 (µg/m³)")
    axes[1].tick_params(axis="x", rotation=35)

    plt.tight_layout()
    plt.savefig(plots_dir / "01_eda_pm25_distribution.png", dpi=180)
    plt.close(fig)
    return eda_df


# ============================================================
# BƯỚC 2: SPEARMAN RANK CORRELATION
# ============================================================

def run_spearman(
    feats: pd.DataFrame,
    all_feature_cols: List[str],
    out_dir: Path,
    plots_dir: Path,
) -> pd.DataFrame:
    print("\n" + "=" * 78)
    print("BƯỚC 2/6: SPEARMAN RANK CORRELATION (VÀ SO SÁNH PEARSON)")
    print("=" * 78)

    y = feats["y"].to_numpy(dtype=np.float64)
    rows = []
    for col in all_feature_cols:
        x = feats[col].to_numpy(dtype=np.float64)
        sp_r, sp_p = stats.spearmanr(x, y)
        pe_r, pe_p = stats.pearsonr(x, y)
        rows.append({
            "feature": col,
            "spearman_rho": float(sp_r),
            "abs_spearman_rho": float(abs(sp_r)),
            "spearman_pvalue": float(sp_p),
            "pearson_r": float(pe_r),
            "pearson_pvalue": float(pe_p),
            "nonlinear_gap": float(abs(abs(sp_r) - abs(pe_r))),
        })

    sp_df = (
        pd.DataFrame(rows)
        .sort_values("abs_spearman_rho", ascending=False)
        .reset_index(drop=True)
    )
    sp_df.to_csv(out_dir / "02_spearman_correlation.csv", index=False, encoding="utf-8-sig")

    print("Top 12 đặc trưng có |Spearman rho| cao nhất với y (PM2.5 t+24h):")
    for _, r in sp_df.head(12).iterrows():
        print(f"  - {r['feature']:<26} Spearman={r['spearman_rho']:+.4f} | Pearson={r['pearson_r']:+.4f}")

    top_plot = sp_df.head(25).iloc[::-1]
    colors = ["#dc2626" if v >= 0 else "#2563eb" for v in top_plot["spearman_rho"]]
    fig, ax = plt.subplots(figsize=(10, 8))
    ax.barh(top_plot["feature"], top_plot["spearman_rho"], color=colors, alpha=0.88)
    ax.axvline(0.0, color="#111827", linewidth=0.9)
    ax.set_title("Top 25 đặc trưng theo tương quan hạng Spearman với PM2.5 (t+24h)")
    ax.set_xlabel("Hệ số Spearman ρ (Đỏ: đồng biến, Xanh: nghịch biến)")
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig(plots_dir / "02_spearman_top25.png", dpi=180)
    plt.close(fig)
    return sp_df


# ============================================================
# BƯỚC 3: MUTUAL INFORMATION (THÔNG TIN TƯƠNG HỖ)
# ============================================================

def run_mutual_information(
    feats: pd.DataFrame,
    all_feature_cols: List[str],
    continuous_cols: List[str],
    sp_df: pd.DataFrame,
    sample_size: int,
    out_dir: Path,
    plots_dir: Path,
) -> pd.DataFrame:
    print("\n" + "=" * 78)
    print("BƯỚC 3/6: MUTUAL INFORMATION (PHÁT HIỆN QUAN HỆ PHI TUYẾN)")
    print("=" * 78)

    if len(feats) > sample_size:
        sample_df = feats.sample(n=sample_size, random_state=42)
    else:
        sample_df = feats
    print(f"-> Tính Mutual Information trên {len(sample_df):,} mẫu đại diện...")

    X_mi = sample_df[all_feature_cols].to_numpy(dtype=np.float64)
    y_mi = sample_df["y"].to_numpy(dtype=np.float64)
    discrete_mask = [col not in continuous_cols for col in all_feature_cols]

    mi_scores = mutual_info_regression(
        X_mi,
        y_mi,
        discrete_features=discrete_mask,
        n_neighbors=5,
        random_state=42,
    )

    mi_df = pd.DataFrame({
        "feature": all_feature_cols,
        "mutual_info": mi_scores,
    }).merge(sp_df[["feature", "spearman_rho", "abs_spearman_rho"]], on="feature", how="left")
    mi_df = mi_df.sort_values("mutual_info", ascending=False).reset_index(drop=True)
    mi_df.to_csv(out_dir / "03_mutual_information.csv", index=False, encoding="utf-8-sig")

    print("Top 12 đặc trưng có Mutual Information cao nhất với PM2.5 (t+24h):")
    for _, r in mi_df.head(12).iterrows():
        print(f"  - {r['feature']:<26} MI={r['mutual_info']:.4f} | |Spearman|={r['abs_spearman_rho']:.4f}")

    fig, axes = plt.subplots(1, 2, figsize=(15, 6.5))
    top_mi = mi_df.head(20).iloc[::-1]
    axes[0].barh(top_mi["feature"], top_mi["mutual_info"], color="#7c3aed", alpha=0.88)
    axes[0].set_title("Top 20 đặc trưng theo Mutual Information")
    axes[0].set_xlabel("Mutual Information (nats)")
    axes[0].grid(axis="x", linestyle="--", alpha=0.4)

    axes[1].scatter(mi_df["abs_spearman_rho"], mi_df["mutual_info"], alpha=0.75, color="#0d9488", s=45)
    for _, r in mi_df.head(12).iterrows():
        axes[1].annotate(r["feature"], (r["abs_spearman_rho"], r["mutual_info"]), fontsize=8, alpha=0.9)
    axes[1].set_title("So sánh |Spearman| vs Mutual Information (Góc trên-trái = Phi tuyến mạnh)")
    axes[1].set_xlabel("|Spearman ρ|")
    axes[1].set_ylabel("Mutual Information")
    axes[1].grid(True, linestyle="--", alpha=0.35)

    plt.tight_layout()
    plt.savefig(plots_dir / "03_mi_vs_spearman.png", dpi=180)
    plt.close(fig)
    return mi_df


# ============================================================
# BƯỚC 4: KIỂM TRA ĐA CỘNG TUYẾN (CORRELATION MATRIX & VIF)
# ============================================================

def compute_vif_matrix(X_df: pd.DataFrame) -> pd.DataFrame:
    """Tính VIF = 1 / (1 - R^2) bằng chuẩn hóa + giải hệ bình phương tối thiểu."""
    X_vals = X_df.to_numpy(dtype=np.float64)
    means = X_vals.mean(axis=0, keepdims=True)
    stds = X_vals.std(axis=0, keepdims=True)
    stds = np.where(stds < 1e-12, 1.0, stds)
    Z = (X_vals - means) / stds

    n_cols = Z.shape[1]
    vifs = []
    for i in range(n_cols):
        y_i = Z[:, i]
        X_other = np.delete(Z, i, axis=1)
        X_other_bias = np.column_stack([np.ones(len(y_i)), X_other])
        coef, _, _, _ = np.linalg.lstsq(X_other_bias, y_i, rcond=None)
        y_hat = X_other_bias @ coef
        ss_res = float(np.sum((y_i - y_hat) ** 2))
        ss_tot = float(np.sum((y_i - y_i.mean()) ** 2))
        r2 = 1.0 - ss_res / max(ss_tot, 1e-12)
        vif = float("inf") if r2 >= 0.999999 else float(1.0 / (1.0 - r2))
        vifs.append({"feature": X_df.columns[i], "r2_with_others": float(r2), "vif": vif})

    return pd.DataFrame(vifs).sort_values("vif", ascending=False).reset_index(drop=True)


def run_multicollinearity(
    feats: pd.DataFrame,
    continuous_cols: List[str],
    sample_size: int,
    out_dir: Path,
    plots_dir: Path,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    print("\n" + "=" * 78)
    print("BƯỚC 4/6: KIỂM TRA ĐA CỘNG TUYẾN (VIF & CẶP TƯƠNG QUAN CAO)")
    print("=" * 78)

    sub_df = feats[continuous_cols]
    if len(sub_df) > sample_size:
        sub_df = sub_df.sample(n=sample_size, random_state=42)

    vif_df = compute_vif_matrix(sub_df)
    vif_df.to_csv(out_dir / "04_vif_multicollinearity.csv", index=False, encoding="utf-8-sig")

    corr_mat = sub_df.corr(method="spearman")
    pairs = []
    cols = corr_mat.columns
    for i in range(len(cols)):
        for j in range(i + 1, len(cols)):
            r_val = float(corr_mat.iloc[i, j])
            if abs(r_val) >= 0.80:
                pairs.append({
                    "feature_1": cols[i],
                    "feature_2": cols[j],
                    "spearman_r": r_val,
                    "abs_r": abs(r_val),
                })
    pairs_df = pd.DataFrame(pairs)
    if not pairs_df.empty:
        pairs_df = pairs_df.sort_values("abs_r", ascending=False).reset_index(drop=True)
    pairs_df.to_csv(out_dir / "04_high_collinear_pairs.csv", index=False, encoding="utf-8-sig")

    severe_cnt = int((vif_df["vif"] >= 10.0).sum())
    print(f"-> Số biến có VIF >= 10 (đa cộng tuyến cao): {severe_cnt}/{len(vif_df)}")
    print("Top 10 biến có VIF cao nhất:")
    for _, r in vif_df.head(10).iterrows():
        vif_str = f"{r['vif']:.2f}" if np.isfinite(r["vif"]) else "inf"
        print(f"  - {r['feature']:<26} VIF={vif_str:<10} (R2_others={r['r2_with_others']:.4f})")

    fig, ax = plt.subplots(figsize=(14, 12))
    sns.heatmap(
        corr_mat,
        cmap="RdBu_r",
        center=0.0,
        vmin=-1.0,
        vmax=1.0,
        square=True,
        cbar_kws={"shrink": 0.75},
        ax=ax,
    )
    ax.set_title(f"Ma trận tương quan Spearman giữa {len(continuous_cols)} đặc trưng số liên tục")
    plt.xticks(fontsize=7.5, rotation=60, ha="right")
    plt.yticks(fontsize=7.5)
    plt.tight_layout()
    plt.savefig(plots_dir / "04_feature_correlation_heatmap.png", dpi=180)
    plt.close(fig)
    return vif_df, pairs_df


# ============================================================
# BƯỚC 5: SHAP & PERMUTATION IMPORTANCE
# ============================================================

def run_shap_and_permutation(
    feats: pd.DataFrame,
    all_feature_cols: List[str],
    out_dir: Path,
    plots_dir: Path,
    skip_shap: bool = False,
) -> pd.DataFrame:
    print("\n" + "=" * 78)
    print("BƯỚC 5/6: SHAP & PERMUTATION IMPORTANCE (TRAIN 2024 -> ĐÁNH GIÁ TRÊN VAL 2025)")
    print("=" * 78)

    feats_sorted = feats.sort_values("target_time").reset_index(drop=True)
    years = feats_sorted["target_time"].dt.year
    df_train = feats_sorted[years == 2024]
    if "target_is_inserted" in df_train.columns:
        df_train = df_train[df_train["target_is_inserted"] == 0]
    df_eval_full = feats_sorted[years == 2025]

    X_train = df_train[all_feature_cols]
    y_train = df_train["y"].to_numpy(dtype=np.float64)
    X_test = df_eval_full[all_feature_cols]
    y_test = df_eval_full["y"].to_numpy(dtype=np.float64)

    model = LGBMRegressor(
        n_estimators=250,
        learning_rate=0.05,
        num_leaves=31,
        subsample_for_bin=50000,
        colsample_bytree=0.85,
        subsample=0.85,
        random_state=42,
        n_jobs=-1,
        verbose=-1,
    )
    model.fit(X_train, y_train)
    test_pred = model.predict(X_test)
    rmse = float(np.sqrt(np.mean((y_test - test_pred) ** 2)))
    print(f"-> LightGBM giải thích trên tập Validation 2025 ({len(X_test):,} mẫu): Val RMSE = {rmse:.3f} µg/m³")

    # Lấy mẫu tối đa 15,000 dòng tập Test để Permutation & SHAP chạy nhanh và ổn định
    if len(X_test) > 15000:
        eval_idx = np.random.RandomState(42).choice(len(X_test), size=15000, replace=False)
        X_eval = X_test.iloc[eval_idx]
        y_eval = y_test[eval_idx]
    else:
        X_eval = X_test
        y_eval = y_test

    perm = permutation_importance(
        model,
        X_eval,
        y_eval,
        n_repeats=5,
        random_state=42,
        scoring="neg_root_mean_squared_error",
        n_jobs=-1,
    )

    if not skip_shap:
        X_shap = X_eval.iloc[:5000] if len(X_eval) > 5000 else X_eval
        if shap is not None:
            explainer = shap.TreeExplainer(model)
            shap_vals = explainer.shap_values(X_shap)
            if isinstance(shap_vals, list):
                shap_vals = shap_vals[0]
        else:
            # Fallback TreeSHAP trực tiếp từ LightGBM nếu thiếu thư viện shap
            contrib = model.predict(X_shap, pred_contrib=True)
            shap_vals = contrib[:, :-1]
        mean_abs_shap = np.abs(shap_vals).mean(axis=0)
    else:
        mean_abs_shap = np.zeros(len(all_feature_cols), dtype=np.float64)

    imp_df = pd.DataFrame({
        "feature": all_feature_cols,
        "mean_abs_shap": mean_abs_shap,
        "perm_importance_rmse_drop": perm.importances_mean,
        "perm_importance_std": perm.importances_std,
        "lgbm_gain_split": model.feature_importances_,
    }).sort_values("mean_abs_shap" if not skip_shap else "perm_importance_rmse_drop", ascending=False).reset_index(drop=True)
    imp_df.to_csv(out_dir / "05_shap_and_permutation_importance.csv", index=False, encoding="utf-8-sig")

    print("Top 12 đặc trưng theo Mean |SHAP| & Permutation Importance:")
    for _, r in imp_df.head(12).iterrows():
        print(
            f"  - {r['feature']:<26} |SHAP|={r['mean_abs_shap']:.3f} | "
            f"Perm_RMSE_Drop={r['perm_importance_rmse_drop']:+.3f}"
        )

    fig, axes = plt.subplots(1, 2, figsize=(15, 7))
    top_s = imp_df.sort_values("mean_abs_shap", ascending=False).head(20).iloc[::-1]
    axes[0].barh(top_s["feature"], top_s["mean_abs_shap"], color="#ea580c", alpha=0.88)
    axes[0].set_title("Top 20 đặc trưng theo Mean |SHAP Value|")
    axes[0].set_xlabel("Mean |SHAP| (tác động trung bình tới µg/m³)")
    axes[0].grid(axis="x", linestyle="--", alpha=0.4)

    top_p = imp_df.sort_values("perm_importance_rmse_drop", ascending=False).head(20).iloc[::-1]
    axes[1].barh(top_p["feature"], top_p["perm_importance_rmse_drop"], color="#0284c7", alpha=0.88)
    axes[1].set_title("Top 20 đặc trưng theo Permutation Importance")
    axes[1].set_xlabel("Mức tăng RMSE khi xáo trộn đặc trưng (µg/m³)")
    axes[1].grid(axis="x", linestyle="--", alpha=0.4)

    plt.tight_layout()
    plt.savefig(plots_dir / "05_shap_and_permutation.png", dpi=180)
    plt.close(fig)
    return imp_df


# ============================================================
# BƯỚC 6: LAG & CROSS-CORRELATION (ACF & CCF)
# ============================================================

def run_lag_cross_correlation(
    feats: pd.DataFrame,
    max_lag: int,
    out_dir: Path,
    plots_dir: Path,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    print("\n" + "=" * 78)
    print(f"BƯỚC 6/6: LAG (ACF) & CROSS-CORRELATION (CCF) TRÊN DẢI ±{max_lag} GIỜ")
    print("=" * 78)

    # Dùng dữ liệu thực đo theo thời gian gốc (target_time và y chính là pm25 thực đo tại thời điểm đó)
    # Kèm theo các biến thời tiết tại cùng thời điểm target_time
    base_df = feats.sort_values(["station_id", "target_time"]).copy()

    # 1. Tự tương quan PM2.5 (ACF) từ lag 0 đến max_lag
    acf_rows = []
    for lag in range(0, max_lag + 1):
        shifted = base_df.groupby("station_id", observed=True)["y"].shift(lag)
        valid = pd.DataFrame({"y": base_df["y"], "y_lag": shifted}).dropna()
        r_pear = float(valid["y"].corr(valid["y_lag"], method="pearson"))
        r_spear = float(valid["y"].corr(valid["y_lag"], method="spearman"))
        acf_rows.append({"lag_hours": lag, "pearson_acf": r_pear, "spearman_acf": r_spear})

    acf_df = pd.DataFrame(acf_rows)
    acf_df.to_csv(out_dir / "06_acf_pm25_lags.csv", index=False, encoding="utf-8-sig")

    # 2. Tương quan chéo (CCF) giữa các biến khí tượng chính và PM2.5
    # lag k > 0 nghĩa là: biến khí tượng tại (t - k) tương quan với PM2.5 tại (t)
    ccf_drivers = [
        "boundary_layer_height",
        "wind_speed_10m",
        "relative_humidity_2m",
        "temperature_2m",
        "surface_pressure",
        "precipitation",
        "ventilation_coef",
        "dew_point_deficit",
    ]
    ccf_drivers = [c for c in ccf_drivers if c in base_df.columns]

    ccf_rows = []
    for drv in ccf_drivers:
        for lag in range(-24, max_lag + 1):
            shifted_drv = base_df.groupby("station_id", observed=True)[drv].shift(lag)
            valid = pd.DataFrame({"y": base_df["y"], "drv": shifted_drv}).dropna()
            r_spear = float(valid["y"].corr(valid["drv"], method="spearman"))
            ccf_rows.append({
                "driver": drv,
                "lag_hours": lag,
                "spearman_ccf": r_spear,
                "abs_ccf": abs(r_spear),
            })

    ccf_df = pd.DataFrame(ccf_rows)
    ccf_df.to_csv(out_dir / "06_ccf_weather_vs_pm25.csv", index=False, encoding="utf-8-sig")

    print("Độ trễ tối ưu (Lag >= 0 giờ trước khi PM2.5 xảy ra) cho từng biến khí tượng:")
    ccf_pos = ccf_df[ccf_df["lag_hours"] >= 0]
    for drv in ccf_drivers:
        sub = ccf_pos[ccf_pos["driver"] == drv]
        best = sub.loc[sub["abs_ccf"].idxmax()]
        print(f"  - {drv:<24} Lag tối ưu = {int(best['lag_hours']):>2}h | Spearman CCF = {best['spearman_ccf']:+.4f}")

    fig, axes = plt.subplots(1, 2, figsize=(15, 5.5))
    axes[0].plot(acf_df["lag_hours"], acf_df["pearson_acf"], marker="o", markersize=3, label="Pearson ACF", color="#2563eb")
    axes[0].plot(acf_df["lag_hours"], acf_df["spearman_acf"], marker="s", markersize=3, label="Spearman ACF", color="#dc2626")
    for mark in [6, 12, 24, 48]:
        if mark <= max_lag:
            axes[0].axvline(mark, color="#6b7280", linestyle="--", alpha=0.5)
    axes[0].set_title(f"Tự tương quan PM2.5 (ACF) từ 0 đến {max_lag} giờ")
    axes[0].set_xlabel("Độ trễ (giờ)")
    axes[0].set_ylabel("Hệ số tương quan")
    axes[0].legend()
    axes[0].grid(True, linestyle="--", alpha=0.35)

    for drv in ccf_drivers[:6]:
        sub = ccf_df[ccf_df["driver"] == drv]
        axes[1].plot(sub["lag_hours"], sub["spearman_ccf"], linewidth=1.8, label=drv)
    axes[1].axhline(0.0, color="#111827", linewidth=0.9)
    axes[1].axvline(0, color="#6b7280", linestyle="--", alpha=0.6)
    axes[1].set_title("Cross-Correlation (CCF): Khí tượng (t - lag) vs PM2.5 (t)")
    axes[1].set_xlabel("Lag (giờ; >0 là khí tượng đi trước PM2.5)")
    axes[1].set_ylabel("Spearman CCF")
    axes[1].legend(fontsize=8)
    axes[1].grid(True, linestyle="--", alpha=0.35)

    plt.tight_layout()
    plt.savefig(plots_dir / "06_lag_and_cross_correlation.png", dpi=180)
    plt.close(fig)
    return acf_df, ccf_df


# ============================================================
# TỔNG HỢP BÁO CÁO MARKDOWN & MAIN
# ============================================================

def write_markdown_report(
    out_dir: Path,
    n_samples: int,
    n_features: int,
    sp_df: pd.DataFrame,
    mi_df: pd.DataFrame,
    vif_df: pd.DataFrame,
    imp_df: pd.DataFrame,
    acf_df: pd.DataFrame,
) -> None:
    lag24_row = acf_df[acf_df["lag_hours"] == 24]
    acf24 = float(lag24_row["spearman_acf"].iloc[0]) if not lag24_row.empty else np.nan
    severe_vif = vif_df[vif_df["vif"] >= 10.0]

    lines = [
        f"# Báo Cáo Phân Tích Tương Quan PM2.5 và {n_features} Đặc Trưng Đầu Vào",
        "",
        f"- **Tổng số mẫu hợp lệ:** {n_samples:,}",
        f"- **Tổng số đặc trưng đầu vào:** {n_features}",
        f"- **Tự tương quan PM2.5 ở mốc 24h (Spearman ACF@24h):** {acf24:.4f}",
        f"- **Số biến liên tục có VIF >= 10 (đa cộng tuyến cao):** {len(severe_vif)}/{len(vif_df)}",
        "",
        "## Top 10 Đặc Trưng Theo Từng Tiêu Chí",
        "",
        "| Hạng | Spearman |ρ| | Mutual Information | Mean |SHAP| | Permutation RMSE Drop |",
        "|---:|---|---|---|---|",
    ]
    for i in range(min(10, len(sp_df))):
        s_row = sp_df.iloc[i]
        m_row = mi_df.iloc[i]
        p_row = imp_df.iloc[i]
        lines.append(
            f"| {i + 1} | `{s_row['feature']}` ({s_row['spearman_rho']:+.3f}) | "
            f"`{m_row['feature']}` ({m_row['mutual_info']:.3f}) | "
            f"`{p_row['feature']}` ({p_row['mean_abs_shap']:.3f}) | "
            f"`{p_row['feature']}` ({p_row['perm_importance_rmse_drop']:+.3f}) |"
        )
    (out_dir / "correlation_report.md").write_text("\n".join(lines), encoding="utf-8")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Kiểm tra mối quan hệ giữa PM2.5 và toàn bộ đặc trưng hiện tại (33 đặc trưng) theo quy trình 6 bước."
    )
    parser.add_argument("--sample-size", type=int, default=25000, help="Số mẫu tối đa cho MI & VIF (mặc định: 25000).")
    parser.add_argument("--max-lag", type=int, default=48, help="Độ trễ tối đa cho ACF/CCF theo giờ (mặc định: 48).")
    parser.add_argument("--no-parquet", action="store_true", help="Ép nạp dữ liệu từ CSV thay vì Gold Parquet.")
    parser.add_argument("--skip-shap", action="store_true", help="Bỏ qua tính SHAP (chỉ giữ Permutation Importance).")
    parser.add_argument("--output-dir", type=str, default=str(BASE_DIR / "output" / "correlation_analysis"))
    return parser.parse_args()


def main() -> None:
    t0 = time.perf_counter()
    args = parse_args()
    out_dir = Path(args.output_dir)
    plots_dir = out_dir / "plots"
    plots_dir.mkdir(parents=True, exist_ok=True)

    print("Đang nạp dữ liệu & bộ đặc trưng hiện tại (33 đặc trưng) từ pipeline Global ANN...")
    feats, station_meta, continuous_cols, binary_and_station_cols, all_feature_cols = load_features_dataset(
        use_parquet=not args.no_parquet
    )

    run_eda(feats, all_feature_cols, continuous_cols, out_dir, plots_dir)
    sp_df = run_spearman(feats, all_feature_cols, out_dir, plots_dir)
    mi_df = run_mutual_information(feats, all_feature_cols, continuous_cols, sp_df, args.sample_size, out_dir, plots_dir)
    vif_df, _ = run_multicollinearity(feats, continuous_cols, args.sample_size, out_dir, plots_dir)
    imp_df = run_shap_and_permutation(feats, all_feature_cols, out_dir, plots_dir, skip_shap=args.skip_shap)
    acf_df, _ = run_lag_cross_correlation(feats, args.max_lag, out_dir, plots_dir)

    write_markdown_report(out_dir, len(feats), len(all_feature_cols), sp_df, mi_df, vif_df, imp_df, acf_df)
    print("\n" + "=" * 78)
    print(f"HOÀN TẤT TOÀN BỘ 6 BƯỚC TRONG {time.perf_counter() - t0:.1f}s")
    print(f"Kết quả CSV, biểu đồ PNG và báo cáo lưu tại: {out_dir}")
    print("=" * 78)


if __name__ == "__main__":
    main()
