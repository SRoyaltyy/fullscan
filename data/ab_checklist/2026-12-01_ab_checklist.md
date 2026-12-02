# A+B1 Feature Checklist — 2026-12-01

- Gate: Market Cap > $80M · ADV > 500,000 shares → **2,620** names
- Export: `finviz_2026-12-01.csv` · prior export for Δ: `2026-11-30`
- score = sum of flags over **30** features

## Framing (per asof trading day)

- **A05/A06/A12/A13** use **exactly two connected sessions**: `pair_day_a` (prev) + `pair_day_b` (asof).
  No multi-day green/red sums.
- **RSI crosses**: cross **up** through 30 or 50 → GOOD; cross **down** through 50 or 70 → BAD.
- **A11 downside structure**: last ~63 sessions split into 3 equal sections; lowest **low** in each;
  GOOD if rising lows or span(highest low − lowest low)/lowest ≤ 12%.
- **B17/B18**: current export EPS/Rev surprise vs **prior export** snapshot (proxy for last 2 prints).
- Analyst last-2 rating actions (upgrade/downgrade) come from quote scrape → merge step (B19).

## Ranked (top 15)

| Rank | Ticker | score | good | bad | pair | Industry |
|-----:|--------|------:|-----:|----:|------|----------|
| 1 | DSGX | +18 | 18 | 0 | 2026-11-30→2026-12-01 | Software - Application |
| 2 | POWW | +17 | 17 | 0 | 2026-11-30→2026-12-01 | Aerospace & Defense |
| 3 | CRON | +17 | 17 | 0 | 2026-11-30→2026-12-01 | Drug Manufacturers - Specialty & Gen |
| 4 | RELY | +16 | 18 | 2 | 2026-11-30→2026-12-01 | Software - Infrastructure |
| 5 | XHR | +16 | 17 | 1 | 2026-11-30→2026-12-01 | REIT - Hotel & Motel |
| 6 | SG | +16 | 18 | 2 | 2026-11-30→2026-12-01 | Restaurants |
| 7 | MAR | +15 | 17 | 2 | 2026-11-30→2026-12-01 | Lodging |
| 8 | TXN | +15 | 17 | 2 | 2026-11-30→2026-12-01 | Semiconductors |
| 9 | AME | +15 | 16 | 1 | 2026-11-30→2026-12-01 | Specialty Industrial Machinery |
| 10 | SHLS | +15 | 16 | 1 | 2026-11-30→2026-12-01 | Solar |
| 11 | HRI | +15 | 16 | 1 | 2026-11-30→2026-12-01 | Rental & Leasing Services |
| 12 | NXPI | +15 | 16 | 1 | 2026-11-30→2026-12-01 | Semiconductors |
| 13 | SWBI | +15 | 15 | 0 | 2026-11-30→2026-12-01 | Aerospace & Defense |
| 14 | CBRL | +15 | 17 | 2 | 2026-11-30→2026-12-01 | Restaurants |
| 15 | FOXA | +15 | 15 | 0 | 2026-11-30→2026-12-01 | Entertainment |

## Full checklist — top 15

### DSGX  ·  score **+18**  ·  Software - Application
price=92.75  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.93 on 2026-12-01; prev RSI=51.18 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 51.18@2026-11-30 → 55.93@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 51.18@2026-11-30 → 55.93@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 51.18@2026-11-30 → 55.93@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=10.905 (G=2.2900 R=0.2100); 2026-11-30:RED:O=91.5100,C=91.3000,body=-0.2100,vol=482500.0; 2026-12-01:GREEN:O=90.4600,C=92.7500,body=+2.2900,vol=573700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=1.189 (Gvol=573700 Rvol=482500); 2026-11-30:RED:O=91.5100,C=91.3000,body=-0.2100,vol=482500.0; 2026-12-01:GREEN:O=90.4600,C=92.7500,body=+2.2900,vol=573700.0 | **GOOD** |
| `A07_rvol` | RVOL=1.631 on 2026-12-01: today_vol=573700 / avg20=351684 (avg window 2026-11-02→2026-11-30, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=-0.025 on 2026-12-01 (price=92.7500, mid=92.8525, upper=97.0338, lower=88.6712; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=92.7500 vs SMA50=87.9301 dist=+5.48% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=92.8525 SMA50=87.9301 SMA80=84.1999 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-28→2026-12-01 (63 bars); S1[2026-08-28→2026-09-28] low=2026-09-10@70.5500; S2[2026-09-29→2026-10-30] low=2026-09-29@77.4500; S3[2026-11-02→2026-12-01] low=2026-11-03@87.7100 | lows=[70.55000305175781, 77.44999694824219, 87.70999908447266] span=24.32% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.7459268573927911 wick_frac=0.25407314260720887 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=0.11413016436402236 wick_frac=0.8858698356359777 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=10.904813805631244 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:GREEN:body=+1.0900:wick=0.9600; 2026-11-25:GREEN:body=+1.0400:wick=1.2800; 2026-11-27:RED:body=-0.3200:wick=1.1700; 2026-11-30:RED:body=-0.2100:wick=1.6300; 2026-12-01:GREEN:body=+2.2900:wick=0.7800 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=3.07 (current export asof; earnings_date=12/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.83 (current export; earnings_date=12/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 775.17 | **NEUTRAL** |
| `B04_income` | 188.01 | **GOOD** |
| `B05_profit_margin` | 24.25 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 102.62 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=102.62 vs prior_export=102.62 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.25 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 6.03 | **GOOD** |
| `B13_short_float` | 1.31 | **NEUTRAL** |
| `B14_earnings_date` | 12/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=3.07 (this export) | prior_export=3.07 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.83 (this export) | prior_export=0.83 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### POWW  ·  score **+17**  ·  Aerospace & Defense
price=2.7899999618530273  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=63.73 on 2026-12-01; prev RSI=60.41 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 60.41@2026-11-30 → 63.73@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 60.41@2026-11-30 → 63.73@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 60.41@2026-11-30 → 63.73@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=2.400 (G=0.1200 R=0.0500); 2026-11-30:RED:O=2.7500,C=2.7000,body=-0.0500,vol=1005800.0; 2026-12-01:GREEN:O=2.6700,C=2.7900,body=+0.1200,vol=1369500.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=1.362 (Gvol=1369500 Rvol=1005800); 2026-11-30:RED:O=2.7500,C=2.7000,body=-0.0500,vol=1005800.0; 2026-12-01:GREEN:O=2.6700,C=2.7900,body=+0.1200,vol=1369500.0 | **GOOD** |
| `A07_rvol` | RVOL=1.546 on 2026-12-01: today_vol=1369500 / avg20=885602 (avg window 2026-11-02→2026-11-30, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.711 on 2026-12-01 (price=2.7900, mid=2.5010, upper=2.9077, lower=2.0943; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=2.7900 vs SMA50=2.3802 dist=+17.22% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=2.5010 SMA50=2.3802 SMA80=2.3138 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-28→2026-12-01 (63 bars); S1[2026-08-28→2026-09-28] low=2026-09-08@2.1000; S2[2026-09-29→2026-10-30] low=2026-10-16@2.1200; S3[2026-11-02→2026-12-01] low=2026-11-10@2.1900 | lows=[2.0999999046325684, 2.119999885559082, 2.190000057220459] span=4.29% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.6 wick_frac=0.4 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=0.29411764705882354 wick_frac=0.7058823529411765 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.4 need>1.4; red_wick_gt_green=False 5d trail=2026-11-24:GREEN:body=+0.2500:wick=0.0700; 2026-11-25:RED:body=-0.1500:wick=0.0200; 2026-11-27:GREEN:body=+0.0100:wick=0.0900; 2026-11-30:RED:body=-0.0500:wick=0.1200; 2026-12-01:GREEN:body=+0.1200:wick=0.0800 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=100.0 (current export asof; earnings_date=11/16/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=6.52 (current export; earnings_date=11/16/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 55.5 | **NEUTRAL** |
| `B04_income` | 4.33 | **GOOD** |
| `B05_profit_margin` | 7.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 3.62 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=3.62 vs prior_export=3.62 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.0 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.81 | **GOOD** |
| `B13_short_float` | 2.62 | **NEUTRAL** |
| `B14_earnings_date` | 11/16/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=100.0 (this export) | prior_export=100.0 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=6.52 (this export) | prior_export=6.52 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CRON  ·  score **+17**  ·  Drug Manufacturers - Specialty & Generic
price=3.3399999141693115  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=53.72 on 2026-12-01; prev RSI=47.01 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 47.01@2026-11-30 → 53.72@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 47.01@2026-11-30 → 53.72@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 47.01@2026-11-30 → 53.72@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=5.000 (G=0.1000 R=0.0200); 2026-11-30:RED:O=3.2500,C=3.2300,body=-0.0200,vol=786900.0; 2026-12-01:GREEN:O=3.2400,C=3.3400,body=+0.1000,vol=1248900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=1.587 (Gvol=1248900 Rvol=786900); 2026-11-30:RED:O=3.2500,C=3.2300,body=-0.0200,vol=786900.0; 2026-12-01:GREEN:O=3.2400,C=3.3400,body=+0.1000,vol=1248900.0 | **GOOD** |
| `A07_rvol` | RVOL=0.944 on 2026-12-01: today_vol=1248900 / avg20=1322486 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.046 on 2026-12-01 (price=3.3400, mid=3.3230, upper=3.6896, lower=2.9564; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=3.3400 vs SMA50=3.3085 dist=+0.95% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=3.3230 SMA50=3.3085 SMA80=3.2915 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-14@3.0900; S2[2026-10-02→2026-10-30] low=2026-10-08@3.1500; S3[2026-11-02→2026-12-01] low=2026-11-20@3.0200 | lows=[3.0899999141693115, 3.1500000953674316, 3.0199999809265137] span=4.30% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.689654605425421 wick_frac=0.310345394574579 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=0.4 wick_frac=0.6 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=5.0 need>1.4; red_wick_gt_green=False 5d trail=2026-11-24:GREEN:body=+0.0200:wick=0.1100; 2026-11-25:GREEN:body=+0.0250:wick=0.0950; 2026-11-27:GREEN:body=+0.0600:wick=0.0150; 2026-11-30:RED:body=-0.0200:wick=0.0300; 2026-12-01:GREEN:body=+0.1000:wick=0.0450 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=20.12 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=24.05 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 206.2 | **NEUTRAL** |
| `B04_income` | 57.83 | **GOOD** |
| `B05_profit_margin` | 28.04 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 4.31 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=4.31 vs prior_export=4.31 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.4 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.29 | **GOOD** |
| `B13_short_float` | 2.23 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=20.12 (this export) | prior_export=20.12 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=24.05 (this export) | prior_export=24.05 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### RELY  ·  score **+16**  ·  Software - Infrastructure
price=23.34000015258789  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=54.58 on 2026-12-01; prev RSI=49.69 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 49.69@2026-11-30 → 54.58@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 49.69@2026-11-30 → 54.58@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 49.69@2026-11-30 → 54.58@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=1.509 (G=0.8000 R=0.5300); 2026-11-30:GREEN:O=21.6000,C=22.4000,body=+0.8000,vol=4414900.0; 2026-12-01:RED:O=23.8700,C=23.3400,body=-0.5300,vol=4314400.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=1.023 (Gvol=4414900 Rvol=4314400); 2026-11-30:GREEN:O=21.6000,C=22.4000,body=+0.8000,vol=4414900.0; 2026-12-01:RED:O=23.8700,C=23.3400,body=-0.5300,vol=4314400.0 | **GOOD** |
| `A07_rvol` | RVOL=1.165 on 2026-12-01: today_vol=4314400 / avg20=3704769 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.279 on 2026-12-01 (price=23.3400, mid=22.3680, upper=25.8514, lower=18.8846; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=23.3400 vs SMA50=22.9439 dist=+1.73% | **GOOD** |
| `A10_sma20_50_80_stack` | bear_aligned_20<50<80 on 2026-12-01: SMA20=22.3680 SMA50=22.9439 SMA80=23.5754 | **BAD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-23@19.5250; S2[2026-10-02→2026-10-30] low=2026-10-02@21.7350; S3[2026-11-02→2026-12-01] low=2026-11-20@19.7900 | lows=[19.524999618530273, 21.735000610351562, 19.790000915527344] span=11.32% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.707963257410802 wick_frac=0.292036742589198 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=0.4206360259278658 wick_frac=0.5793639740721342 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.5094305672015633 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:RED:body=-0.0200:wick=0.8370; 2026-11-25:GREEN:body=+0.7700:wick=0.7000; 2026-11-27:RED:body=-0.1600:wick=0.3800; 2026-11-30:GREEN:body=+0.8000:wick=0.3300; 2026-12-01:RED:body=-0.5300:wick=0.7300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=104.5 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.41 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1899.97 | **NEUTRAL** |
| `B04_income` | 363.73 | **GOOD** |
| `B05_profit_margin` | 19.14 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 32.2 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=32.2 vs prior_export=32.2 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.15 | **GOOD** |
| `B10_insider_transactions` | -6.53 | **BAD** |
| `B11_insider_tx_delta` | delta=0.46999999999999975 (now=-6.53 vs prior=-7.0 on finviz_2026-11-30) | **GOOD** |
| `B12_institutional_transactions` | 9.13 | **GOOD** |
| `B13_short_float` | 10.28 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=104.5 (this export) | prior_export=104.5 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.41 (this export) | prior_export=0.41 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### XHR  ·  score **+16**  ·  REIT - Hotel & Motel
price=22.290000915527344  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=65.96 on 2026-12-01; prev RSI=60.09 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 60.09@2026-11-30 → 65.96@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 60.09@2026-11-30 → 65.96@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 60.09@2026-11-30 → 65.96@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=6.667 (G=0.4000 R=0.0600); 2026-11-30:RED:O=21.8500,C=21.7900,body=-0.0600,vol=1087700.0; 2026-12-01:GREEN:O=21.8900,C=22.2900,body=+0.4000,vol=1395600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=1.283 (Gvol=1395600 Rvol=1087700); 2026-11-30:RED:O=21.8500,C=21.7900,body=-0.0600,vol=1087700.0; 2026-12-01:GREEN:O=21.8900,C=22.2900,body=+0.4000,vol=1395600.0 | **GOOD** |
| `A07_rvol` | RVOL=1.811 on 2026-12-01: today_vol=1395600 / avg20=770429 (avg window 2026-11-02→2026-11-30, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.754 on 2026-12-01 (price=22.2900, mid=21.8365, upper=22.4378, lower=21.2352; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=22.2900 vs SMA50=20.0066 dist=+11.41% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=21.8365 SMA50=20.0066 SMA80=19.5414 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-28→2026-12-01 (63 bars); S1[2026-08-28→2026-09-28] low=2026-09-16@17.1300; S2[2026-09-29→2026-10-30] low=2026-10-08@17.7500; S3[2026-11-02→2026-12-01] low=2026-11-02@20.6000 | lows=[17.1299991607666, 17.75, 20.600000381469727] span=20.26% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.5882372740634362 wick_frac=0.4117627259365639 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=0.1276586246778808 wick_frac=0.8723413753221192 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=6.6667514384715645 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:RED:body=-0.0100:wick=0.2900; 2026-11-25:GREEN:body=+0.1800:wick=0.2900; 2026-11-27:GREEN:body=+0.1600:wick=0.1800; 2026-11-30:RED:body=-0.0600:wick=0.4100; 2026-12-01:GREEN:body=+0.4000:wick=0.2800 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=70.0 (current export asof; earnings_date=11/3/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.7 (current export; earnings_date=11/3/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 1120.31 | **NEUTRAL** |
| `B04_income` | 3.47 | **GOOD** |
| `B05_profit_margin` | 0.31 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 21.8 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=21.8 vs prior_export=21.8 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 2.17 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | -2.76 | **BAD** |
| `B13_short_float` | 3.69 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=70.0 (this export) | prior_export=70.0 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.7 (this export) | prior_export=2.7 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SG  ·  score **+16**  ·  Restaurants
price=13.380000114440918  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=64.93 on 2026-12-01; prev RSI=59.11 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 59.11@2026-11-30 → 64.93@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 59.11@2026-11-30 → 64.93@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 59.11@2026-11-30 → 64.93@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.7100 R=0.0000); 2026-11-30:GREEN:O=11.5300,C=12.5400,body=+1.0100,vol=7524000.0; 2026-12-01:GREEN:O=12.6800,C=13.3800,body=+0.7000,vol=6020900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=99.000 (Gvol=13544900 Rvol=0); 2026-11-30:GREEN:O=11.5300,C=12.5400,body=+1.0100,vol=7524000.0; 2026-12-01:GREEN:O=12.6800,C=13.3800,body=+0.7000,vol=6020900.0 | **GOOD** |
| `A07_rvol` | RVOL=1.188 on 2026-12-01: today_vol=6020900 / avg20=5068399 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.875 on 2026-12-01 (price=13.3800, mid=12.2835, upper=13.5366, lower=11.0304; 20d BB) | **BAD** |
| `A09_above_sma50` | above=True on 2026-12-01: price=13.3800 vs SMA50=10.6972 dist=+25.08% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=12.2835 SMA50=10.6972 SMA80=9.1690 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-02@6.3800; S2[2026-10-02→2026-10-30] low=2026-10-02@8.6750; S3[2026-11-02→2026-12-01] low=2026-11-05@10.8500 | lows=[6.380000114440918, 8.675000190734863, 10.850000381469727] span=70.06% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.7608019670056537 wick_frac=0.2391980329943463 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:RED:body=-0.0100:wick=0.6110; 2026-11-25:RED:body=-0.3500:wick=0.3300; 2026-11-27:RED:body=-0.0400:wick=0.4450; 2026-11-30:GREEN:body=+1.0100:wick=0.2900; 2026-12-01:GREEN:body=+0.7000:wick=0.2400 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=8.78 (current export asof; earnings_date=11/5/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=3.5 (current export; earnings_date=11/5/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 685.39 | **NEUTRAL** |
| `B04_income` | 19.07 | **GOOD** |
| `B05_profit_margin` | 2.78 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 12.3 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.120000000000001 (now=12.3 vs prior_export=12.18 on finviz_2026-11-30) | **GOOD** |
| `B09_analyst_recom` | 2.29 | **GOOD** |
| `B10_insider_transactions` | -0.26 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.26 vs prior=-0.26 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.39 | **GOOD** |
| `B13_short_float` | 20.29 | **GOOD** |
| `B14_earnings_date` | 11/5/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=8.78 (this export) | prior_export=8.78 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=3.5 (this export) | prior_export=3.5 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### MAR  ·  score **+15**  ·  Lodging
price=427.6400146484375  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=63.80 on 2026-12-01; prev RSI=59.50 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 59.50@2026-11-30 → 63.80@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 59.50@2026-11-30 → 63.80@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 59.50@2026-11-30 → 63.80@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=117.005 (G=7.0200 R=0.0600); 2026-11-30:RED:O=421.0100,C=420.9500,body=-0.0600,vol=1416200.0; 2026-12-01:GREEN:O=420.6200,C=427.6400,body=+7.0200,vol=1466100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=1.035 (Gvol=1466100 Rvol=1416200); 2026-11-30:RED:O=421.0100,C=420.9500,body=-0.0600,vol=1416200.0; 2026-12-01:GREEN:O=420.6200,C=427.6400,body=+7.0200,vol=1466100.0 | **GOOD** |
| `A07_rvol` | RVOL=0.910 on 2026-12-01: today_vol=1466100 / avg20=1611769 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.614 on 2026-12-01 (price=427.6400, mid=420.4835, upper=432.1326, lower=408.8344; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=427.6400 vs SMA50=393.2740 dist=+8.74% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=420.4835 SMA50=393.2740 SMA80=375.3258 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-09@320.9100; S2[2026-10-02→2026-10-30] low=2026-10-08@354.6200; S3[2026-11-02→2026-12-01] low=2026-11-20@405.1000 | lows=[320.9100036621094, 354.6199951171875, 405.1000061035156] span=26.23% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.9152588230613138 wick_frac=0.08474117693868619 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=0.009258866801358219 wick_frac=0.9907411331986418 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=117.00508646998983 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:GREEN:body=+2.4400:wick=4.9900; 2026-11-25:GREEN:body=+2.4900:wick=8.1100; 2026-11-27:GREEN:body=+4.5700:wick=1.9000; 2026-11-30:RED:body=-0.0600:wick=6.4200; 2026-12-01:GREEN:body=+7.0200:wick=0.6500 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=6.16 (current export asof; earnings_date=11/2/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.14 (current export; earnings_date=11/2/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 27420.0 | **NEUTRAL** |
| `B04_income` | 2653.0 | **GOOD** |
| `B05_profit_margin` | 9.68 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 431.44 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.7699999999999818 (now=431.44 vs prior_export=430.67 on finviz_2026-11-30) | **GOOD** |
| `B09_analyst_recom` | 2.38 | **GOOD** |
| `B10_insider_transactions` | -0.19 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.19 vs prior=-0.19 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | -1.28 | **BAD** |
| `B13_short_float` | 3.32 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=6.16 (this export) | prior_export=6.16 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.14 (this export) | prior_export=1.14 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### TXN  ·  score **+15**  ·  Semiconductors
price=295.0  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.65 on 2026-12-01; prev RSI=48.94 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 48.94@2026-11-30 → 52.65@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 48.94@2026-11-30 → 52.65@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 48.94@2026-11-30 → 52.65@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=2.189 (G=4.4000 R=2.0100); 2026-11-30:RED:O=286.4500,C=284.4400,body=-2.0100,vol=9651300.0; 2026-12-01:GREEN:O=290.6000,C=295.0000,body=+4.4000,vol=7776100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=0.806 (Gvol=7776100 Rvol=9651300); 2026-11-30:RED:O=286.4500,C=284.4400,body=-2.0100,vol=9651300.0; 2026-12-01:GREEN:O=290.6000,C=295.0000,body=+4.4000,vol=7776100.0 | **BAD** |
| `A07_rvol` | RVOL=0.822 on 2026-12-01: today_vol=7776100 / avg20=9459234 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.135 on 2026-12-01 (price=295.0000, mid=290.7370, upper=322.3948, lower=259.0792; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=295.0000 vs SMA50=288.3402 dist=+2.31% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=290.7370 SMA50=288.3402 SMA80=279.7414 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-03@248.1300; S2[2026-10-02→2026-10-30] low=2026-10-20@272.0100; S3[2026-11-02→2026-12-01] low=2026-11-25@244.8100 | lows=[248.1300048828125, 272.010009765625, 244.80999755859375] span=11.11% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.516430024643246 wick_frac=0.48356997535675394 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=0.3180391513032729 wick_frac=0.6819608486967271 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.189041054293696 need>1.4; red_wick_gt_green=False 5d trail=2026-11-24:RED:body=-18.9000:wick=4.6400; 2026-11-25:GREEN:body=+20.6000:wick=4.9100; 2026-11-27:GREEN:body=+7.2100:wick=8.3100; 2026-11-30:RED:body=-2.0100:wick=4.3100; 2026-12-01:GREEN:body=+4.4000:wick=4.1200 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=7.56 (current export asof; earnings_date=10/21/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.91 (current export; earnings_date=10/21/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 20766.0 | **NEUTRAL** |
| `B04_income` | 7072.0 | **GOOD** |
| `B05_profit_margin` | 34.06 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 339.19 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=339.19 vs prior_export=339.19 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.95 | **GOOD** |
| `B10_insider_transactions` | -1.24 | **BAD** |
| `B11_insider_tx_delta` | delta=0.33000000000000007 (now=-1.24 vs prior=-1.57 on finviz_2026-11-30) | **GOOD** |
| `B12_institutional_transactions` | 0.23 | **GOOD** |
| `B13_short_float` | 2.73 | **NEUTRAL** |
| `B14_earnings_date` | 10/21/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=7.56 (this export) | prior_export=7.56 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.91 (this export) | prior_export=1.91 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### AME  ·  score **+15**  ·  Specialty Industrial Machinery
price=242.88999938964844  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.61 on 2026-12-01; prev RSI=49.90 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 49.90@2026-11-30 → 55.61@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 49.90@2026-11-30 → 55.61@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 49.90@2026-11-30 → 55.61@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=6.8900 R=0.0000); 2026-11-30:GREEN:O=233.6000,C=236.0900,body=+2.4900,vol=3026500.0; 2026-12-01:GREEN:O=238.4900,C=242.8900,body=+4.4000,vol=1927400.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=99.000 (Gvol=4953900 Rvol=0); 2026-11-30:GREEN:O=233.6000,C=236.0900,body=+2.4900,vol=3026500.0; 2026-12-01:GREEN:O=238.4900,C=242.8900,body=+4.4000,vol=1927400.0 | **GOOD** |
| `A07_rvol` | RVOL=1.099 on 2026-12-01: today_vol=1927400 / avg20=1753088 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.609 on 2026-12-01 (price=242.8900, mid=234.6220, upper=248.1990, lower=221.0450; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=242.8900 vs SMA50=242.4782 dist=+0.17% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=234.62_50=242.48_80=242.16 on 2026-12-01: SMA20=234.6220 SMA50=242.4782 SMA80=242.1634 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-02@229.9800; S2[2026-10-02→2026-10-30] low=2026-10-22@234.4300; S3[2026-11-02→2026-12-01] low=2026-11-25@219.9800 | lows=[229.97999572753906, 234.42999267578125, 219.97999572753906] span=6.57% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.6610809293484754 wick_frac=0.3389190706515246 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:RED:body=-1.0800:wick=4.7600; 2026-11-25:GREEN:body=+6.0600:wick=1.9600; 2026-11-27:RED:body=-1.1500:wick=3.8900; 2026-11-30:GREEN:body=+2.4900:wick=1.1000; 2026-12-01:GREEN:body=+4.4000:wick=2.6000 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=4.85 (current export asof; earnings_date=11/3/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=4.63 (current export; earnings_date=11/3/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 8191.59 | **NEUTRAL** |
| `B04_income` | 1631.15 | **GOOD** |
| `B05_profit_margin` | 19.91 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 293.06 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=293.06 vs prior_export=293.06 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.74 | **GOOD** |
| `B10_insider_transactions` | -0.28 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.28 vs prior=-0.28 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.38 | **GOOD** |
| `B13_short_float` | 1.58 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=4.85 (this export) | prior_export=4.85 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=4.63 (this export) | prior_export=4.63 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SHLS  ·  score **+15**  ·  Solar
price=8.479999542236328  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=57.33 on 2026-12-01; prev RSI=49.41 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 49.41@2026-11-30 → 57.33@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 49.41@2026-11-30 → 57.33@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 49.41@2026-11-30 → 57.33@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.9300 R=0.0000); 2026-11-30:GREEN:O=7.4100,C=7.5600,body=+0.1500,vol=7097300.0; 2026-12-01:GREEN:O=7.7000,C=8.4800,body=+0.7800,vol=5571400.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=99.000 (Gvol=12668700 Rvol=0); 2026-11-30:GREEN:O=7.4100,C=7.5600,body=+0.1500,vol=7097300.0; 2026-12-01:GREEN:O=7.7000,C=8.4800,body=+0.7800,vol=5571400.0 | **GOOD** |
| `A07_rvol` | RVOL=0.684 on 2026-12-01: today_vol=5571400 / avg20=8146025 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.287 on 2026-12-01 (price=8.4800, mid=7.9132, upper=9.8855, lower=5.9410; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=8.4800 vs SMA50=7.8756 dist=+7.67% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=7.9132 SMA50=7.8756 SMA80=7.7162 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-02@6.6100; S2[2026-10-02→2026-10-30] low=2026-10-19@6.9800; S3[2026-11-02→2026-12-01] low=2026-11-25@6.2300 | lows=[6.610000133514404, 6.980000019073486, 6.230000019073486] span=12.04% rising_lows=False flatish(≤12%)=False | **NEUTRAL** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.6053314605184507 wick_frac=0.39466853948154934 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:RED:body=-0.0600:wick=0.3850; 2026-11-25:GREEN:body=+0.6600:wick=0.2600; 2026-11-27:GREEN:body=+0.1100:wick=0.1900; 2026-11-30:GREEN:body=+0.1500:wick=0.2350; 2026-12-01:GREEN:body=+0.7800:wick=0.1700 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=14.29 (current export asof; earnings_date=11/4/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=20.72 (current export; earnings_date=11/4/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 647.56 | **NEUTRAL** |
| `B04_income` | 37.83 | **GOOD** |
| `B05_profit_margin` | 5.84 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 11.68 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=11.68 vs prior_export=11.68 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.64 | **GOOD** |
| `B10_insider_transactions` | -0.31 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.31 vs prior=-0.31 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 9.06 | **GOOD** |
| `B13_short_float` | 6.56 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=14.29 (this export) | prior_export=14.29 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=20.72 (this export) | prior_export=20.72 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HRI  ·  score **+15**  ·  Rental & Leasing Services
price=152.1699981689453  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.13 on 2026-12-01; prev RSI=49.02 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 49.02@2026-11-30 → 52.13@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 49.02@2026-11-30 → 52.13@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 49.02@2026-11-30 → 52.13@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=2.8600 R=0.0000); 2026-11-30:GREEN:O=146.4200,C=147.3000,body=+0.8800,vol=395300.0; 2026-12-01:GREEN:O=150.1900,C=152.1700,body=+1.9800,vol=363100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=99.000 (Gvol=758400 Rvol=0); 2026-11-30:GREEN:O=146.4200,C=147.3000,body=+0.8800,vol=395300.0; 2026-12-01:GREEN:O=150.1900,C=152.1700,body=+1.9800,vol=363100.0 | **GOOD** |
| `A07_rvol` | RVOL=0.816 on 2026-12-01: today_vol=363100 / avg20=445245 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.085 on 2026-12-01 (price=152.1700, mid=154.2020, upper=178.0307, lower=130.3733; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=152.1700 vs SMA50=143.0966 dist=+6.34% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=154.20_50=143.10_80=146.70 on 2026-12-01: SMA20=154.2020 SMA50=143.0966 SMA80=146.7034 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-10-01@120.3900; S2[2026-10-02→2026-10-30] low=2026-10-16@120.4100; S3[2026-11-02→2026-12-01] low=2026-11-25@124.3200 | lows=[120.38999938964844, 120.41000366210938, 124.31999969482422] span=3.26% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.17944679367917574 wick_frac=0.8205532063208243 | **BAD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:RED:body=-0.4600:wick=10.0000; 2026-11-25:GREEN:body=+5.4700:wick=9.8400; 2026-11-27:GREEN:body=+5.4100:wick=2.2700; 2026-11-30:GREEN:body=+0.8800:wick=8.5700; 2026-12-01:GREEN:body=+1.9800:wick=5.4700 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=33.82 (current export asof; earnings_date=10/27/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.3 (current export; earnings_date=10/27/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 4916.0 | **NEUTRAL** |
| `B04_income` | 123.0 | **GOOD** |
| `B05_profit_margin` | 2.5 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 205.09 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=205.09 vs prior_export=205.09 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.85 | **GOOD** |
| `B10_insider_transactions` | 0.43 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.43 vs prior=0.43 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 7.96 | **GOOD** |
| `B13_short_float` | 9.15 | **NEUTRAL** |
| `B14_earnings_date` | 10/27/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=33.82 (this export) | prior_export=33.82 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.3 (this export) | prior_export=1.3 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### NXPI  ·  score **+15**  ·  Semiconductors
price=270.2699890136719  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.37 on 2026-12-01; prev RSI=53.99 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 53.99@2026-11-30 → 59.37@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 53.99@2026-11-30 → 59.37@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 53.99@2026-11-30 → 59.37@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=12.4900 R=0.0000); 2026-11-30:GREEN:O=254.9400,C=257.7500,body=+2.8100,vol=5455000.0; 2026-12-01:GREEN:O=260.5900,C=270.2700,body=+9.6800,vol=5607200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=99.000 (Gvol=11062200 Rvol=0); 2026-11-30:GREEN:O=254.9400,C=257.7500,body=+2.8100,vol=5455000.0; 2026-12-01:GREEN:O=260.5900,C=270.2700,body=+9.6800,vol=5607200.0 | **GOOD** |
| `A07_rvol` | RVOL=1.022 on 2026-12-01: today_vol=5607200 / avg20=5488326 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.753 on 2026-12-01 (price=270.2700, mid=255.3035, upper=275.1736, lower=235.4334; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=270.2700 vs SMA50=245.4032 dist=+10.13% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=255.3035 SMA50=245.4032 SMA80=238.6521 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-16@216.6600; S2[2026-10-02→2026-10-30] low=2026-10-14@218.6600; S3[2026-11-02→2026-12-01] low=2026-11-25@227.0900 | lows=[216.66000366210938, 218.66000366210938, 227.08999633789062] span=4.81% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.559552985992332 wick_frac=0.44044701400766795 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:RED:body=-6.9000:wick=7.1000; 2026-11-25:GREEN:body=+9.8400:wick=6.3600; 2026-11-27:GREEN:body=+5.0600:wick=5.7400; 2026-11-30:GREEN:body=+2.8100:wick=6.9400; 2026-12-01:GREEN:body=+9.6800:wick=1.9700 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=1.85 (current export asof; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.58 (current export; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 13798.0 | **NEUTRAL** |
| `B04_income` | 3228.0 | **GOOD** |
| `B05_profit_margin` | 23.39 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 303.09 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=303.09 vs prior_export=303.09 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.84 | **GOOD** |
| `B10_insider_transactions` | -2.71 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-2.71 vs prior=-2.71 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.49 | **GOOD** |
| `B13_short_float` | 2.71 | **NEUTRAL** |
| `B14_earnings_date` | 10/27/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=1.85 (this export) | prior_export=1.85 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.58 (this export) | prior_export=0.58 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SWBI  ·  score **+15**  ·  Aerospace & Defense
price=15.670000076293945  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=57.25 on 2026-12-01; prev RSI=55.89 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 55.89@2026-11-30 → 57.25@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 55.89@2026-11-30 → 57.25@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 55.89@2026-11-30 → 57.25@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.5900 R=0.0000); 2026-11-30:GREEN:O=15.1000,C=15.5300,body=+0.4300,vol=678300.0; 2026-12-01:GREEN:O=15.5100,C=15.6700,body=+0.1600,vol=868900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1547200 Rvol=0); 2026-11-30:GREEN:O=15.1000,C=15.5300,body=+0.4300,vol=678300.0; 2026-12-01:GREEN:O=15.5100,C=15.6700,body=+0.1600,vol=868900.0 | **GOOD** |
| `A07_rvol` | RVOL=1.120 on 2026-12-01: today_vol=868900 / avg20=775720 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.274 on 2026-12-01 (price=15.6700, mid=15.2670, upper=16.7363, lower=13.7977; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=15.6700 vs SMA50=14.6058 dist=+7.29% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=15.2670 SMA50=14.6058 SMA80=14.1881 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-03@12.0900; S2[2026-10-02→2026-10-30] low=2026-10-30@13.1300; S3[2026-11-02→2026-12-01] low=2026-11-02@13.1200 | lows=[12.09000015258789, 13.130000114440918, 13.119999885559082] span=8.60% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.5159081795371827 wick_frac=0.48409182046281735 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:RED:body=-0.5100:wick=0.1700; 2026-11-25:RED:body=-0.2500:wick=0.5700; 2026-11-27:GREEN:body=+0.3200:wick=0.1400; 2026-11-30:GREEN:body=+0.4300:wick=0.1200; 2026-12-01:GREEN:body=+0.1600:wick=0.4800 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=209.09 (current export asof; earnings_date=12/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=14.07 (current export; earnings_date=12/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 551.35 | **NEUTRAL** |
| `B04_income` | 24.48 | **GOOD** |
| `B05_profit_margin` | 4.44 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 17.25 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=17.25 vs prior_export=17.25 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.0 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.14 | **GOOD** |
| `B13_short_float` | 3.58 | **NEUTRAL** |
| `B14_earnings_date` | 12/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=209.09 (this export) | prior_export=209.09 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=14.07 (this export) | prior_export=14.07 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CBRL  ·  score **+15**  ·  Restaurants
price=76.69999694824219  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=65.91 on 2026-12-01; prev RSI=64.37 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 64.37@2026-11-30 → 65.91@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 64.37@2026-11-30 → 65.91@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 64.37@2026-11-30 → 65.91@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=6.120 (G=1.5300 R=0.2500); 2026-11-30:RED:O=75.9800,C=75.7300,body=-0.2500,vol=1051300.0; 2026-12-01:GREEN:O=75.1700,C=76.7000,body=+1.5300,vol=1047800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=0.997 (Gvol=1047800 Rvol=1051300); 2026-11-30:RED:O=75.9800,C=75.7300,body=-0.2500,vol=1051300.0; 2026-12-01:GREEN:O=75.1700,C=76.7000,body=+1.5300,vol=1047800.0 | **BAD** |
| `A07_rvol` | RVOL=1.509 on 2026-12-01: today_vol=1047800 / avg20=694487 (avg window 2026-11-02→2026-11-30, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.733 on 2026-12-01 (price=76.7000, mid=70.5010, upper=78.9541, lower=62.0479; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=76.7000 vs SMA50=64.6098 dist=+18.71% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-01: SMA20=70.5010 SMA50=64.6098 SMA80=60.4717 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-01 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-17@42.8700; S2[2026-10-02→2026-10-30] low=2026-10-02@51.7000; S3[2026-11-02→2026-12-01] low=2026-11-11@63.4800 | lows=[42.869998931884766, 51.70000076293945, 63.47999954223633] span=48.08% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.7285713766707478 wick_frac=0.2714286233292522 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=0.0825082840653862 wick_frac=0.9174917159346138 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=6.1199951171875 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:GREEN:body=+0.1900:wick=1.9300; 2026-11-25:GREEN:body=+0.8300:wick=1.5200; 2026-11-27:GREEN:body=+1.4000:wick=0.7700; 2026-11-30:RED:body=-0.2500:wick=2.7800; 2026-12-01:GREEN:body=+1.5300:wick=0.5700 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=469.95 (current export asof; earnings_date=12/2/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.77 (current export; earnings_date=12/2/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 3318.71 | **NEUTRAL** |
| `B04_income` | 31.68 | **GOOD** |
| `B05_profit_margin` | 0.95 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 54.14 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=54.14 vs prior_export=54.14 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 3.2 | **NEUTRAL** |
| `B10_insider_transactions` | -0.71 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.71 vs prior=-0.71 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.51 | **GOOD** |
| `B13_short_float` | 24.79 | **GOOD** |
| `B14_earnings_date` | 12/2/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=469.95 (this export) | prior_export=469.95 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.77 (this export) | prior_export=1.77 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

### FOXA  ·  score **+15**  ·  Entertainment
price=68.05000305175781  pair=`2026-11-30→2026-12-01`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=57.14 on 2026-12-01; prev RSI=53.89 on 2026-11-30 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 53.89@2026-11-30 → 57.14@2026-12-01 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 53.89@2026-11-30 → 57.14@2026-12-01 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 53.89@2026-11-30 → 57.14@2026-12-01 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=2.7950 R=0.0000); 2026-11-30:GREEN:O=65.3250,C=66.8300,body=+1.5050,vol=9863600.0; 2026-12-01:GREEN:O=66.7600,C=68.0500,body=+1.2900,vol=5435200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-30 + 2026-12-01; ratio=GREEN_vol/RED_vol=99.000 (Gvol=15298800 Rvol=0); 2026-11-30:GREEN:O=65.3250,C=66.8300,body=+1.5050,vol=9863600.0; 2026-12-01:GREEN:O=66.7600,C=68.0500,body=+1.2900,vol=5435200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.564 on 2026-12-01: today_vol=5435200 / avg20=9644619 (avg window 2026-11-02→2026-11-30, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.450 on 2026-12-01 (price=68.0500, mid=66.4730, upper=69.9810, lower=62.9650; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-01: price=68.0500 vs SMA50=64.9624 dist=+4.75% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=66.47_50=64.96_80=65.49 on 2026-12-01: SMA20=66.4730 SMA50=64.9624 SMA80=65.4948 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-28→2026-12-01 (63 bars); S1[2026-08-28→2026-09-28] low=2026-09-28@62.0000; S2[2026-09-29→2026-10-30] low=2026-10-01@60.2600; S3[2026-11-02→2026-12-01] low=2026-11-03@62.1000 | lows=[62.0, 60.2599983215332, 62.099998474121094] span=3.05% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: GREEN body_frac=0.5933575417728996 wick_frac=0.40664245822710043 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-30+2026-12-01: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-24:GREEN:body=+1.4000:wick=1.2520; 2026-11-25:RED:body=-0.0600:wick=2.0900; 2026-11-27:GREEN:body=+0.5850:wick=0.8450; 2026-11-30:GREEN:body=+1.5050:wick=1.2650; 2026-12-01:GREEN:body=+1.2900:wick=0.7150 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=23.12 (current export asof; earnings_date=11/2/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=5.74 (current export; earnings_date=11/2/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 17959.0 | **NEUTRAL** |
| `B04_income` | 2029.0 | **GOOD** |
| `B05_profit_margin` | 11.3 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 81.72 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=81.72 vs prior_export=81.72 on finviz_2026-11-30) | **NEUTRAL** |
| `B09_analyst_recom` | 1.88 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-30) | **NEUTRAL** |
| `B12_institutional_transactions` | 6.74 | **GOOD** |
| `B13_short_float` | 7.73 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=23.12 (this export) | prior_export=23.12 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=5.74 (this export) | prior_export=5.74 (finviz_2026-11-30) | GOOD if latest beat (and better if both beat) | **GOOD** |

CSV: `data/ab_checklist/2026-12-01_ab_checklist.csv`
Columns: `val_*`, `flag_*`, `status_*`, `pair_day_a`, `pair_day_b`.