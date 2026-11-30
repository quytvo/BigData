# Báo Cáo Phân Tích Tương Quan PM2.5 và 33 Đặc Trưng Đầu Vào

- **Tổng số mẫu hợp lệ:** 279,576
- **Tổng số đặc trưng đầu vào:** 33
- **Tự tương quan PM2.5 ở mốc 24h (Spearman ACF@24h):** 0.7158
- **Số biến liên tục có VIF >= 10 (đa cộng tuyến cao):** 12/33

## Top 10 Đặc Trưng Theo Từng Tiêu Chí

| Hạng | Spearman |ρ| | Mutual Information | Mean |SHAP| | Permutation RMSE Drop |
|---:|---|---|---|---|
| 1 | `pm25_lag0` (+0.716) | `pm25_lag0` (0.435) | `pm25_lag0` (12.368) | `pm25_lag0` (+8.011) |
| 2 | `pm25_lag1` (+0.700) | `pm25_lag1` (0.416) | `precip_sum_24h` (4.584) | `precip_sum_24h` (+1.660) |
| 3 | `pm25_roll6` (+0.685) | `pm25_roll6` (0.385) | `latitude_norm` (3.415) | `latitude_norm` (+0.930) |
| 4 | `aqi_lag0` (+0.670) | `aqi_lag0` (0.357) | `day_of_year_cos` (2.639) | `day_of_year_cos` (+0.811) |
| 5 | `pm10_lag0` (+0.658) | `pm10_lag0` (0.354) | `wind_speed_10m` (2.411) | `wind_speed_10m` (+0.571) |
| 6 | `pm25_roll24` (+0.654) | `pm25_roll24` (0.342) | `pm25_lag1` (1.905) | `pm25_lag1` (+0.448) |
| 7 | `pm25_lag3` (+0.642) | `pm25_lag3` (0.327) | `pm25_lag24` (1.864) | `pm25_lag24` (+0.414) |
| 8 | `pm25_lag24` (+0.616) | `pm25_lag24` (0.304) | `pm25_lag48` (1.823) | `pm25_lag48` (+0.522) |
| 9 | `pm25_lag6` (+0.573) | `pm25_lag6` (0.262) | `day_of_year_sin` (1.568) | `day_of_year_sin` (+0.199) |
| 10 | `pm25_lag48` (+0.555) | `pm25_lag48` (0.229) | `surface_pressure` (1.462) | `surface_pressure` (+0.583) |