"""
benchmark_baselines.py
======================
Fair, apples-to-apples benchmark comparing 5 baseline models against the proposed
Global ANN (Residual MLP + Peak-Weighted Wrapped Huber + Station Embedding) on
the exact same Gold Parquet dataset (239,976 samples, 39 features, 70/10/20 split).

Models compared:
1. Persistence 24h (Naive lag-24h baseline)
2. Ridge Regression (L2 Linear baseline)
3. Random Forest Regressor (Bagging Tree baseline)
4. LightGBM Regressor (or HistGradientBoosting fallback — GBDT baseline)
5. Vanilla MLP with MSE Loss (Deep Learning ablation baseline: no Residual, no Wrapped/Peak loss)
6. Global ANN (Proposed — loaded from output/global_ann_4y/predictions.csv)

Outputs:
- output/global_ann_4y/baseline_comparison.csv
- output/global_ann_4y/baseline_comparison.json
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple

import numpy as np
import pandas as pd
import torch
import torch.nn as nn
from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
from sklearn.linear_model import Ridge
from torch.utils.data import DataLoader, TensorDataset

# Fix console encoding on Windows
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

CURRENT_DIR = Path(__file__).resolve().parent
if str(CURRENT_DIR) not in sys.path:
    sys.path.insert(0, str(CURRENT_DIR))

import train_global_ann as tga  # noqa: E402

try:
    import lightgbm as lgb
    HAS_LIGHTGBM = True
except ImportError:
    HAS_LIGHTGBM = False


class VanillaMLP(nn.Module):
    """Plain 2-layer MLP baseline (no residual skip, no station embedding, MSE loss)."""

    def __init__(self, in_dim: int, hidden_dim: int = 128, dropout: float = 0.2) -> None:
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(in_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(hidden_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(hidden_dim, 1),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.net(x).squeeze(-1)


def compute_eval_metrics(
    y_true_2d: np.ndarray,
    y_pred_2d: np.ndarray,
    y_base_2d: np.ndarray,
    provinces: List[str],
    peak_threshold: float = 50.0,
) -> Dict[str, Any]:
    """Computes global, per-province win count, and high-PM2.5 peak metrics."""
    y_pred_2d = np.clip(y_pred_2d, 0.0, None)
    y_t = y_true_2d.reshape(-1)
    y_p = y_pred_2d.reshape(-1)
    y_b = y_base_2d.reshape(-1)

    rmse = float(np.sqrt(np.mean((y_t - y_p) ** 2)))
    mae = float(np.mean(np.abs(y_t - y_p)))
    ss_res = float(np.sum((y_t - y_p) ** 2))
    ss_tot = float(np.sum((y_t - np.mean(y_t)) ** 2))
    r2 = 1.0 - ss_res / max(ss_tot, 1e-12)
    base_rmse = float(np.sqrt(np.mean((y_t - y_b) ** 2)))
    imp_pct = 100.0 * (base_rmse - rmse) / max(base_rmse, 1e-12)

    wins = 0
    for idx in range(len(provinces)):
        p_rmse = float(np.sqrt(np.mean((y_true_2d[:, idx] - y_pred_2d[:, idx]) ** 2)))
        b_rmse = float(np.sqrt(np.mean((y_true_2d[:, idx] - y_base_2d[:, idx]) ** 2)))
        if p_rmse < b_rmse:
            wins += 1

    peak_mask = y_t > peak_threshold
    peak_recall = float(np.mean(y_p[peak_mask] > peak_threshold) * 100.0) if peak_mask.any() else 0.0
    peak_rmse = float(np.sqrt(np.mean((y_t[peak_mask] - y_p[peak_mask]) ** 2))) if peak_mask.any() else 0.0

    return {
        "test_rmse": round(rmse, 4),
        "test_mae": round(mae, 4),
        "test_r2": round(r2, 4),
        "vs_persistence_pct": round(imp_pct, 2),
        "provinces_beating_persistence": f"{wins}/{len(provinces)}",
        "peak_gt50_recall_pct": round(peak_recall, 2),
        "peak_gt50_rmse": round(peak_rmse, 4),
    }


def _flatten_with_station_onehot(X_3d: torch.Tensor) -> np.ndarray:
    """Converts (T, N_stations, F) -> (T * N_stations, F + N_stations) with station one-hot."""
    t_steps, n_st, n_feat = X_3d.shape
    x_flat = X_3d.numpy().reshape(t_steps * n_st, n_feat)
    eye = np.eye(n_st, dtype=np.float32)
    st_oh = np.tile(eye, (t_steps, 1))
    return np.hstack([x_flat, st_oh])


def train_vanilla_mlp(
    X_tr: np.ndarray,
    y_tr: np.ndarray,
    X_va: np.ndarray,
    y_va: np.ndarray,
    X_te: np.ndarray,
    device: torch.device,
    max_epochs: int = 40,
    patience: int = 8,
    batch_size: int = 512,
) -> Tuple[np.ndarray, float]:
    """Trains a plain MSE Vanilla MLP with Early Stopping on Validation RMSE."""
    tga.set_seed(42)
    model = VanillaMLP(in_dim=X_tr.shape[1], hidden_dim=128, dropout=0.2).to(device)
    optimizer = torch.optim.Adam(model.parameters(), lr=1e-3)
    criterion = nn.MSELoss()

    loader = DataLoader(
        TensorDataset(torch.from_numpy(X_tr), torch.from_numpy(y_tr)),
        batch_size=batch_size,
        shuffle=True,
    )
    X_va_t = torch.from_numpy(X_va).to(device)
    X_te_t = torch.from_numpy(X_te).to(device)

    best_val = float("inf")
    best_state = None
    wait = 0

    for _ in range(1, max_epochs + 1):
        model.train()
        for bx, by in loader:
            bx, by = bx.to(device), by.to(device)
            optimizer.zero_grad()
            loss = criterion(model(bx), by)
            loss.backward()
            optimizer.step()

        model.eval()
        with torch.no_grad():
            va_pred = np.clip(model(X_va_t).cpu().numpy(), 0.0, None)
        va_rmse = float(np.sqrt(np.mean((y_va - va_pred) ** 2)))
        if va_rmse < best_val - 1e-3:
            best_val = va_rmse
            best_state = {k: v.cpu().clone() for k, v in model.state_dict().items()}
            wait = 0
        else:
            wait += 1
            if wait >= patience:
                break

    if best_state is not None:
        model.load_state_dict(best_state)
    model.eval()
    with torch.no_grad():
        te_pred = np.clip(model(X_te_t).cpu().numpy(), 0.0, None)
    return te_pred, best_val


def main() -> None:
    print("=" * 84)
    print("SO SÁNH BENCHMARK CÁC MÔ HÌNH BASELINE VS GLOBAL ANN (70% TRAIN | 10% VAL | 20% TEST)")
    print("=" * 84)

    device = tga.resolve_device("auto")
    feats, station_meta, cont_cols, _, all_cols = tga.load_features_dataset()
    data = tga.prepare_spatiotemporal_splits(feats, station_meta, cont_cols, all_cols)
    provinces = station_meta.sort_values("station_idx")["province_name"].tolist()
    n_st = len(provinces)

    X_tr_all = _flatten_with_station_onehot(data.X_train)
    y_tr_all = data.y_train.numpy().reshape(-1)
    mask_tr = (data.mask_train.numpy().reshape(-1) > 0.5) if data.mask_train is not None else np.ones_like(y_tr_all, dtype=bool)
    X_tr = X_tr_all[mask_tr]
    y_tr = y_tr_all[mask_tr]

    X_va = _flatten_with_station_onehot(data.X_val)
    y_va = data.y_val.numpy().reshape(-1)

    X_te = _flatten_with_station_onehot(data.X_test)
    y_te_2d = data.y_test.numpy()
    base_te_2d = data.lag0_test.numpy()

    results: List[Dict[str, Any]] = []

    # 1. Persistence 24h
    t0 = time.perf_counter()
    m_pers = compute_eval_metrics(y_te_2d, base_te_2d, base_te_2d, provinces)
    results.append({"model": "Persistence 24h (Naive)", "family": "Naive", "val_rmse": round(float(np.sqrt(np.mean((y_va - data.lag0_val.numpy().reshape(-1)) ** 2))), 4), **m_pers, "train_sec": round(time.perf_counter() - t0, 2)})
    print(f"[1/6] Persistence 24h      | Val={results[-1]['val_rmse']:5.2f} | Test RMSE={m_pers['test_rmse']:5.2f} | MAE={m_pers['test_mae']:5.2f} | R2={m_pers['test_r2']:.3f}")

    # 2. Ridge Regression
    t0 = time.perf_counter()
    ridge = Ridge(alpha=100.0, random_state=42)
    ridge.fit(X_tr, y_tr)
    va_pred_ridge = np.clip(ridge.predict(X_va), 0.0, None)
    te_pred_ridge = ridge.predict(X_te).reshape(-1, n_st)
    elapsed = time.perf_counter() - t0
    m_ridge = compute_eval_metrics(y_te_2d, te_pred_ridge, base_te_2d, provinces)
    results.append({"model": "Ridge Regression (L2)", "family": "Linear", "val_rmse": round(float(np.sqrt(np.mean((y_va - va_pred_ridge) ** 2))), 4), **m_ridge, "train_sec": round(elapsed, 2)})
    print(f"[2/6] Ridge Regression     | Val={results[-1]['val_rmse']:5.2f} | Test RMSE={m_ridge['test_rmse']:5.2f} ({m_ridge['vs_persistence_pct']:+.2f}%) | MAE={m_ridge['test_mae']:5.2f} | R2={m_ridge['test_r2']:.3f} | {elapsed:.1f}s")

    # 3. Random Forest
    t0 = time.perf_counter()
    rf = RandomForestRegressor(
        n_estimators=80,
        max_depth=16,
        min_samples_leaf=10,
        max_features=0.5,
        n_jobs=-1,
        random_state=42,
    )
    rf.fit(X_tr, y_tr)
    va_pred_rf = np.clip(rf.predict(X_va), 0.0, None)
    te_pred_rf = rf.predict(X_te).reshape(-1, n_st)
    elapsed = time.perf_counter() - t0
    m_rf = compute_eval_metrics(y_te_2d, te_pred_rf, base_te_2d, provinces)
    results.append({"model": "Random Forest (Bagging)", "family": "Tree Bagging", "val_rmse": round(float(np.sqrt(np.mean((y_va - va_pred_rf) ** 2))), 4), **m_rf, "train_sec": round(elapsed, 2)})
    print(f"[3/6] Random Forest        | Val={results[-1]['val_rmse']:5.2f} | Test RMSE={m_rf['test_rmse']:5.2f} ({m_rf['vs_persistence_pct']:+.2f}%) | MAE={m_rf['test_mae']:5.2f} | R2={m_rf['test_r2']:.3f} | {elapsed:.1f}s")

    # 4. LightGBM (or HistGradientBoosting fallback)
    t0 = time.perf_counter()
    if HAS_LIGHTGBM:
        gbdt_name = "LightGBM (GBDT)"
        gbdt = lgb.LGBMRegressor(
            n_estimators=600,
            learning_rate=0.05,
            num_leaves=63,
            subsample=0.8,
            colsample_bytree=0.8,
            reg_lambda=1.0,
            random_state=42,
            n_jobs=-1,
            verbose=-1,
        )
        gbdt.fit(
            X_tr,
            y_tr,
            eval_set=[(X_va, y_va)],
            callbacks=[lgb.early_stopping(stopping_rounds=30, verbose=False)],
        )
    else:
        gbdt_name = "HistGradientBoosting (GBDT)"
        gbdt = HistGradientBoostingRegressor(
            max_iter=300,
            learning_rate=0.05,
            max_leaf_nodes=63,
            l2_regularization=1.0,
            early_stopping=True,
            validation_fraction=0.1,
            random_state=42,
        )
        gbdt.fit(X_tr, y_tr)
    va_pred_gbdt = np.clip(gbdt.predict(X_va), 0.0, None)
    te_pred_gbdt = gbdt.predict(X_te).reshape(-1, n_st)
    elapsed = time.perf_counter() - t0
    m_gbdt = compute_eval_metrics(y_te_2d, te_pred_gbdt, base_te_2d, provinces)
    results.append({"model": gbdt_name, "family": "GBDT", "val_rmse": round(float(np.sqrt(np.mean((y_va - va_pred_gbdt) ** 2))), 4), **m_gbdt, "train_sec": round(elapsed, 2)})
    print(f"[4/6] {gbdt_name:<20s} | Val={results[-1]['val_rmse']:5.2f} | Test RMSE={m_gbdt['test_rmse']:5.2f} ({m_gbdt['vs_persistence_pct']:+.2f}%) | MAE={m_gbdt['test_mae']:5.2f} | R2={m_gbdt['test_r2']:.3f} | {elapsed:.1f}s")

    # 5. Vanilla MLP (MSE Loss — DL Ablation Baseline)
    t0 = time.perf_counter()
    te_pred_mlp_flat, val_rmse_mlp = train_vanilla_mlp(X_tr, y_tr, X_va, y_va, X_te, device=device)
    elapsed = time.perf_counter() - t0
    te_pred_mlp = te_pred_mlp_flat.reshape(-1, n_st)
    m_mlp = compute_eval_metrics(y_te_2d, te_pred_mlp, base_te_2d, provinces)
    results.append({"model": "Vanilla MLP (MSE, No Residual)", "family": "Deep Learning Baseline", "val_rmse": round(val_rmse_mlp, 4), **m_mlp, "train_sec": round(elapsed, 2)})
    print(f"[5/6] Vanilla MLP (MSE)    | Val={val_rmse_mlp:5.2f} | Test RMSE={m_mlp['test_rmse']:5.2f} ({m_mlp['vs_persistence_pct']:+.2f}%) | MAE={m_mlp['test_mae']:5.2f} | R2={m_mlp['test_r2']:.3f} | {elapsed:.1f}s")

    # 6. Proposed Global ANN (loaded from saved predictions.csv + metrics.json)
    out_dir = tga.GLOBAL_ANN_DIR
    pred_csv = out_dir / "predictions.csv"
    metrics_json = out_dir / "metrics.json"
    if pred_csv.exists() and metrics_json.exists():
        pred_df = pd.read_csv(pred_csv)
        prov_to_idx = {p: i for i, p in enumerate(provinces)}
        pred_df["_st_idx"] = pred_df["province_name"].map(prov_to_idx)
        pred_df = pred_df.sort_values(["target_time", "_st_idx"])
        ann_te_2d = pred_df["y_global_ann"].to_numpy(dtype=np.float32).reshape(-1, n_st)
        ann_meta = json.loads(metrics_json.read_text(encoding="utf-8"))
        ann_val_rmse = float(ann_meta["global_metrics"]["global_ann_val"]["rmse"])
        m_ann = compute_eval_metrics(y_te_2d, ann_te_2d, base_te_2d, provinces)
        results.append({
            "model": "Global ANN (Proposed)",
            "family": "Proposed Deep Learning",
            "val_rmse": round(ann_val_rmse, 4),
            **m_ann,
            "train_sec": float(ann_meta.get("elapsed_seconds", 0.0)),
        })
        print(f"[6/6] Global ANN (Proposed)| Val={ann_val_rmse:5.2f} | Test RMSE={m_ann['test_rmse']:5.2f} ({m_ann['vs_persistence_pct']:+.2f}%) | MAE={m_ann['test_mae']:5.2f} | R2={m_ann['test_r2']:.3f}")

    res_df = pd.DataFrame(results).sort_values("test_rmse").reset_index(drop=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path = out_dir / "baseline_comparison.csv"
    json_path = out_dir / "baseline_comparison.json"
    res_df.to_csv(csv_path, index=False, encoding="utf-8-sig")
    json_path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n" + "=" * 108)
    print("BẢNG TỔNG HỢP SO SÁNH CÁC MÔ HÌNH TRÊN TẬP TEST (48,004 MẪU | 11 TỈNH | +24H)")
    print("=" * 108)
    print(f"{'Mô hình':<32} {'Val RMSE':>8} {'Test RMSE':>10} {'MAE':>7} {'R2':>7} {'vs Base':>9} {'Tỉnh thắng':>11} {'PeakRec':>8} {'PeakRMSE':>9}")
    print("-" * 108)
    for _, r in res_df.iterrows():
        print(
            f"{r['model']:<32} {r['val_rmse']:>8.2f} {r['test_rmse']:>10.2f} {r['test_mae']:>7.2f} "
            f"{r['test_r2']:>7.3f} {r['vs_persistence_pct']:>+8.2f}% {r['provinces_beating_persistence']:>11} "
            f"{r['peak_gt50_recall_pct']:>7.1f}% {r['peak_gt50_rmse']:>9.2f}"
        )
    print("=" * 108)
    print(f"Đã lưu kết quả tại: {csv_path}")


if __name__ == "__main__":
    main()
