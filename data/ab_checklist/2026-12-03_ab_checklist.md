# A+B1 Feature Checklist — 2026-12-03

- Gate: Market Cap > $80M · ADV > 500,000 shares → **2,631** names
- Export: `finviz_2026-12-03.csv` · prior export for Δ: `2026-12-02`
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
| 1 | ECVT | +17 | 17 | 0 | 2026-12-02→2026-12-03 | Specialty Chemicals |
| 2 | HLI | +17 | 17 | 0 | 2026-12-02→2026-12-03 | Capital Markets |
| 3 | SEI | +17 | 18 | 1 | 2026-12-02→2026-12-03 | Oil & Gas Equipment & Services |
| 4 | BTSG | +16 | 17 | 1 | 2026-12-02→2026-12-03 | Health Information Services |
| 5 | PACS | +16 | 17 | 1 | 2026-12-02→2026-12-03 | Medical Care Facilities |
| 6 | MH | +16 | 17 | 1 | 2026-12-02→2026-12-03 | Education & Training Services |
| 7 | HNGE | +16 | 17 | 1 | 2026-12-02→2026-12-03 | Health Information Services |
| 8 | SONO | +16 | 17 | 1 | 2026-12-02→2026-12-03 | Consumer Electronics |
| 9 | ARDT | +16 | 17 | 1 | 2026-12-02→2026-12-03 | Medical Care Facilities |
| 10 | ERIC | +15 | 16 | 1 | 2026-12-02→2026-12-03 | Communication Equipment |
| 11 | ADC | +15 | 15 | 0 | 2026-12-02→2026-12-03 | REIT - Retail |
| 12 | KSS | +15 | 17 | 2 | 2026-12-02→2026-12-03 | Department Stores |
| 13 | V | +15 | 15 | 0 | 2026-12-02→2026-12-03 | Credit Services |
| 14 | DG | +15 | 17 | 2 | 2026-12-02→2026-12-03 | Discount Stores |
| 15 | LIN | +15 | 16 | 1 | 2026-12-02→2026-12-03 | Specialty Chemicals |

## Full checklist — top 15

### ECVT  ·  score **+17**  ·  Specialty Chemicals
price=10.109999656677246  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=51.37 on 2026-12-03; prev RSI=47.49 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 47.49@2026-12-02 → 51.37@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 47.49@2026-12-02 → 51.37@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 47.49@2026-12-02 → 51.37@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.3500 R=0.0000); 2026-12-02:GREEN:O=9.8300,C=9.9000,body=+0.0700,vol=889000.0; 2026-12-03:GREEN:O=9.8300,C=10.1100,body=+0.2800,vol=948800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1837800 Rvol=0); 2026-12-02:GREEN:O=9.8300,C=9.9000,body=+0.0700,vol=889000.0; 2026-12-03:GREEN:O=9.8300,C=10.1100,body=+0.2800,vol=948800.0 | **GOOD** |
| `A07_rvol` | RVOL=0.559 on 2026-12-03: today_vol=948800 / avg20=1696279 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.022 on 2026-12-03 (price=10.1100, mid=10.1335, upper=11.1900, lower=9.0770; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=10.1100 vs SMA50=10.0914 dist=+0.18% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=10.13_50=10.09_80=10.16 on 2026-12-03: SMA20=10.1335 SMA50=10.0914 SMA80=10.1576 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-10-01@9.5600; S2[2026-10-06→2026-11-03] low=2026-10-23@9.6650; S3[2026-11-04→2026-12-03] low=2026-11-20@8.9800 | lows=[9.5600004196167, 9.664999961853027, 8.979999542236328] span=7.63% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.607168523543031 wick_frac=0.39283147645696903 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:RED:body=-0.0300:wick=0.3910; 2026-11-30:RED:body=-0.1500:wick=0.1600; 2026-12-01:RED:body=-0.1500:wick=0.1750; 2026-12-02:GREEN:body=+0.0700:wick=0.1550; 2026-12-03:GREEN:body=+0.2800:wick=0.0300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=9.89 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=7.36 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 972.95 | **NEUTRAL** |
| `B04_income` | 34.84 | **GOOD** |
| `B05_profit_margin` | 3.58 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 14.67 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=14.67 vs prior_export=14.67 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 1.83 | **GOOD** |
| `B10_insider_transactions` | 1.96 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=1.96 vs prior=1.96 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.83 | **GOOD** |
| `B13_short_float` | 6.02 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=9.89 (this export) | prior_export=9.89 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=7.36 (this export) | prior_export=7.36 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HLI  ·  score **+17**  ·  Capital Markets
price=139.08999633789062  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.58 on 2026-12-03; prev RSI=51.68 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 51.68@2026-12-02 → 52.58@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 51.68@2026-12-02 → 52.58@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 51.68@2026-12-02 → 52.58@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=7.0700 R=0.0000); 2026-12-02:GREEN:O=135.4800,C=138.5600,body=+3.0800,vol=447200.0; 2026-12-03:GREEN:O=135.1000,C=139.0900,body=+3.9900,vol=558800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1006000 Rvol=0); 2026-12-02:GREEN:O=135.4800,C=138.5600,body=+3.0800,vol=447200.0; 2026-12-03:GREEN:O=135.1000,C=139.0900,body=+3.9900,vol=558800.0 | **GOOD** |
| `A07_rvol` | RVOL=0.927 on 2026-12-03: today_vol=558800 / avg20=602906 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.081 on 2026-12-03 (price=139.0900, mid=139.9170, upper=150.1705, lower=129.6635; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=139.0900 vs SMA50=135.1610 dist=+2.91% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=139.9170 SMA50=135.1610 SMA80=133.6620 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-01→2026-12-03 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-24@125.3400; S2[2026-10-01→2026-11-03] low=2026-10-07@121.8950; S3[2026-11-04→2026-12-03] low=2026-11-25@131.2000 | lows=[125.33999633789062, 121.8949966430664, 131.1999969482422] span=7.63% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.8422716220942092 wick_frac=0.15772837790579078 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:RED:body=-0.2300:wick=2.5200; 2026-11-30:RED:body=-2.0400:wick=0.6650; 2026-12-01:GREEN:body=+0.5000:wick=1.3460; 2026-12-02:GREEN:body=+3.0800:wick=0.5150; 2026-12-03:GREEN:body=+3.9900:wick=0.8300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=13.76 (current export asof; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=10.56 (current export; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2555.72 | **NEUTRAL** |
| `B04_income` | 403.38 | **GOOD** |
| `B05_profit_margin` | 15.78 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 162.89 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=162.89 vs prior_export=162.89 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 2.09 | **GOOD** |
| `B10_insider_transactions` | 0.02 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.02 vs prior=0.02 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.5 | **GOOD** |
| `B13_short_float` | 3.81 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=13.76 (this export) | prior_export=13.76 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=10.56 (this export) | prior_export=10.56 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SEI  ·  score **+17**  ·  Oil & Gas Equipment & Services
price=74.70999908447266  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=61.51 on 2026-12-03; prev RSI=61.15 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 61.15@2026-12-02 → 61.51@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 61.15@2026-12-02 → 61.51@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 61.15@2026-12-02 → 61.51@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=13.724 (G=3.9800 R=0.2900); 2026-12-02:GREEN:O=70.2900,C=74.2700,body=+3.9800,vol=2770000.0; 2026-12-03:RED:O=75.0000,C=74.7100,body=-0.2900,vol=2048700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=1.352 (Gvol=2770000 Rvol=2048700); 2026-12-02:GREEN:O=70.2900,C=74.2700,body=+3.9800,vol=2770000.0; 2026-12-03:RED:O=75.0000,C=74.7100,body=-0.2900,vol=2048700.0 | **GOOD** |
| `A07_rvol` | RVOL=0.704 on 2026-12-03: today_vol=2048700 / avg20=2909182 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=1.034 on 2026-12-03 (price=74.7100, mid=62.4970, upper=74.3096, lower=50.6844; 20d BB) | **BAD** |
| `A09_above_sma50` | above=True on 2026-12-03: price=74.7100 vs SMA50=66.5066 dist=+12.33% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=62.50_50=66.51_80=63.98 on 2026-12-03: SMA20=62.4970 SMA50=66.5066 SMA80=63.9810 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-09-04@53.2600; S2[2026-10-06→2026-11-03] low=2026-10-23@56.1410; S3[2026-11-04→2026-12-03] low=2026-11-05@50.2100 | lows=[53.2599983215332, 56.14099884033203, 50.209999084472656] span=11.81% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.6337574046446985 wick_frac=0.36624259535530146 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=0.09602689996134772 wick_frac=0.9039731000386523 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=13.72407987161611 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:GREEN:body=+0.3300:wick=3.2500; 2026-11-30:GREEN:body=+1.2100:wick=1.6850; 2026-12-01:GREEN:body=+3.9900:wick=1.9050; 2026-12-02:GREEN:body=+3.9800:wick=2.3000; 2026-12-03:RED:body=-0.2900:wick=2.7300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=42.57 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=27.93 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 936.43 | **NEUTRAL** |
| `B04_income` | 72.21 | **GOOD** |
| `B05_profit_margin` | 7.71 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 107.29 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=107.29 vs prior_export=107.29 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 1.07 | **GOOD** |
| `B10_insider_transactions` | 0.15 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.15 vs prior=0.15 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 9.99 | **GOOD** |
| `B13_short_float` | 29.56 | **GOOD** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=42.57 (this export) | prior_export=42.57 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=27.93 (this export) | prior_export=27.93 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### BTSG  ·  score **+16**  ·  Health Information Services
price=67.37999725341797  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=54.16 on 2026-12-03; prev RSI=54.96 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 54.96@2026-12-02 → 54.16@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 54.96@2026-12-02 → 54.16@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 54.96@2026-12-02 → 54.16@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=22.286 (G=1.5600 R=0.0700); 2026-12-02:GREEN:O=66.0800,C=67.6400,body=+1.5600,vol=2099900.0; 2026-12-03:RED:O=67.4500,C=67.3800,body=-0.0700,vol=1722600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=1.219 (Gvol=2099900 Rvol=1722600); 2026-12-02:GREEN:O=66.0800,C=67.6400,body=+1.5600,vol=2099900.0; 2026-12-03:RED:O=67.4500,C=67.3800,body=-0.0700,vol=1722600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.770 on 2026-12-03: today_vol=1722600 / avg20=2237093 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.040 on 2026-12-03 (price=67.3800, mid=67.6258, upper=73.7157, lower=61.5358; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=67.3800 vs SMA50=63.9511 dist=+5.36% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=67.6258 SMA50=63.9511 SMA80=62.1961 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-09-24@54.8700; S2[2026-10-06→2026-11-03] low=2026-10-26@58.0300; S3[2026-11-04→2026-12-03] low=2026-11-20@61.8500 | lows=[54.869998931884766, 58.029998779296875, 61.849998474121094] span=12.72% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.7572812657402743 wick_frac=0.24271873425972565 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=0.024079721593802 wick_frac=0.975920278406198 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=22.285776566757495 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:RED:body=-0.3050:wick=1.0900; 2026-11-30:GREEN:body=+0.7800:wick=1.4200; 2026-12-01:RED:body=-0.1400:wick=1.7160; 2026-12-02:GREEN:body=+1.5600:wick=0.5000; 2026-12-03:RED:body=-0.0700:wick=2.8370 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=14.21 (current export asof; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=8.71 (current export; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 15250.73 | **NEUTRAL** |
| `B04_income` | 338.85 | **GOOD** |
| `B05_profit_margin` | 2.22 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 83.44 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=83.44 vs prior_export=83.44 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 1.2 | **GOOD** |
| `B10_insider_transactions` | -49.63 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-49.63 vs prior=-49.63 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 4.03 | **GOOD** |
| `B13_short_float` | 6.66 | **NEUTRAL** |
| `B14_earnings_date` | 10/30/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=14.21 (this export) | prior_export=14.21 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=8.71 (this export) | prior_export=8.71 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### PACS  ·  score **+16**  ·  Medical Care Facilities
price=46.93000030517578  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.08 on 2026-12-03; prev RSI=46.45 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 46.45@2026-12-02 → 52.08@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 46.45@2026-12-02 → 52.08@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 46.45@2026-12-02 → 52.08@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=2.5300 R=0.0000); 2026-12-02:GREEN:O=44.7000,C=45.3300,body=+0.6300,vol=799200.0; 2026-12-03:GREEN:O=45.0300,C=46.9300,body=+1.9000,vol=842300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1641500 Rvol=0); 2026-12-02:GREEN:O=44.7000,C=45.3300,body=+0.6300,vol=799200.0; 2026-12-03:GREEN:O=45.0300,C=46.9300,body=+1.9000,vol=842300.0 | **GOOD** |
| `A07_rvol` | RVOL=0.976 on 2026-12-03: today_vol=842300 / avg20=862668 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.005 on 2026-12-03 (price=46.9300, mid=46.9500, upper=51.3270, lower=42.5730; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=46.9300 vs SMA50=45.9542 dist=+2.12% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=46.9500 SMA50=45.9542 SMA80=45.0195 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-10-01@40.5500; S2[2026-10-06→2026-11-03] low=2026-10-06@42.4300; S3[2026-11-04→2026-12-03] low=2026-11-19@41.3400 | lows=[40.54999923706055, 42.43000030517578, 41.34000015258789] span=4.64% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.7754055935310701 wick_frac=0.22459440646892995 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:GREEN:body=+1.2300:wick=0.6250; 2026-11-30:RED:body=-1.0000:wick=0.8650; 2026-12-01:RED:body=-1.1100:wick=0.4500; 2026-12-02:GREEN:body=+0.6300:wick=0.4400; 2026-12-03:GREEN:body=+1.9000:wick=0.0750 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=8.81 (current export asof; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.69 (current export; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 5705.05 | **NEUTRAL** |
| `B04_income` | 277.58 | **GOOD** |
| `B05_profit_margin` | 4.87 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 62.5 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=62.5 vs prior_export=62.5 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 1.0 | **GOOD** |
| `B10_insider_transactions` | -2.24 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-2.24 vs prior=-2.24 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 2.4 | **GOOD** |
| `B13_short_float` | 9.61 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=8.81 (this export) | prior_export=8.81 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.69 (this export) | prior_export=2.69 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### MH  ·  score **+16**  ·  Education & Training Services
price=12.880000114440918  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.22 on 2026-12-03; prev RSI=49.03 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 49.03@2026-12-02 → 55.22@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 49.03@2026-12-02 → 55.22@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 49.03@2026-12-02 → 55.22@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=4.313 (G=0.6900 R=0.1600); 2026-12-02:RED:O=12.4800,C=12.3200,body=-0.1600,vol=445700.0; 2026-12-03:GREEN:O=12.1900,C=12.8800,body=+0.6900,vol=468800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=1.052 (Gvol=468800 Rvol=445700); 2026-12-02:RED:O=12.4800,C=12.3200,body=-0.1600,vol=445700.0; 2026-12-03:GREEN:O=12.1900,C=12.8800,body=+0.6900,vol=468800.0 | **GOOD** |
| `A07_rvol` | RVOL=0.602 on 2026-12-03: today_vol=468800 / avg20=779205 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.631 on 2026-12-03 (price=12.8800, mid=11.8735, upper=13.4676, lower=10.2794; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=12.8800 vs SMA50=12.8152 dist=+0.51% | **GOOD** |
| `A10_sma20_50_80_stack` | bear_aligned_20<50<80 on 2026-12-03: SMA20=11.8735 SMA50=12.8152 SMA80=12.8244 | **BAD** |
| `A11_three_section_lows` | window=2026-09-01→2026-12-03 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-10@11.9950; S2[2026-10-01→2026-11-03] low=2026-11-03@12.2000; S3[2026-11-04→2026-12-03] low=2026-11-10@10.2400 | lows=[11.994999885559082, 12.199999809265137, 10.239999771118164] span=19.14% rising_lows=False flatish(≤12%)=False | **NEUTRAL** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.8961040569529009 wick_frac=0.10389594304709909 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=0.35555536717536385 wick_frac=0.6444446328246362 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=4.312507450587702 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:GREEN:body=+0.0300:wick=0.3650; 2026-11-30:RED:body=-0.2900:wick=0.4950; 2026-12-01:RED:body=-0.2000:wick=0.4300; 2026-12-02:RED:body=-0.1600:wick=0.2900; 2026-12-03:GREEN:body=+0.6900:wick=0.0800 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=4.73 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.46 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 2079.99 | **NEUTRAL** |
| `B04_income` | 73.77 | **GOOD** |
| `B05_profit_margin` | 3.55 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 17.5 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=17.5 vs prior_export=17.5 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 1.23 | **GOOD** |
| `B10_insider_transactions` | 0.01 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.01 vs prior=0.01 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.1 | **GOOD** |
| `B13_short_float` | 10.79 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=4.73 (this export) | prior_export=4.73 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.46 (this export) | prior_export=0.46 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HNGE  ·  score **+16**  ·  Health Information Services
price=117.13999938964844  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=56.44 on 2026-12-03; prev RSI=58.19 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 58.19@2026-12-02 → 56.44@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 58.19@2026-12-02 → 56.44@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 58.19@2026-12-02 → 56.44@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=5.670 (G=10.4900 R=1.8500); 2026-12-02:GREEN:O=107.8900,C=118.3800,body=+10.4900,vol=1475800.0; 2026-12-03:RED:O=118.9900,C=117.1400,body=-1.8500,vol=1335000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=1.105 (Gvol=1475800 Rvol=1335000); 2026-12-02:GREEN:O=107.8900,C=118.3800,body=+10.4900,vol=1475800.0; 2026-12-03:RED:O=118.9900,C=117.1400,body=-1.8500,vol=1335000.0 | **GOOD** |
| `A07_rvol` | RVOL=0.954 on 2026-12-03: today_vol=1335000 / avg20=1399700 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.232 on 2026-12-03 (price=117.1400, mid=114.5865, upper=125.6121, lower=103.5609; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=117.1400 vs SMA50=108.8910 dist=+7.58% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=114.5865 SMA50=108.8910 SMA80=102.0720 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-09-11@86.2900; S2[2026-10-06→2026-11-03] low=2026-10-06@96.0201; S3[2026-11-04→2026-12-03] low=2026-11-25@103.0700 | lows=[86.29000091552734, 96.02010345458984, 103.06999969482422] span=19.45% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.9283181443156975 wick_frac=0.07168185568430249 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=0.4146121266733123 wick_frac=0.5853878733266876 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=5.67027379238957 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:GREEN:body=+0.6100:wick=0.8150; 2026-11-30:RED:body=-3.4600:wick=3.2410; 2026-12-01:GREEN:body=+0.4900:wick=3.9700; 2026-12-02:GREEN:body=+10.4900:wick=0.8100; 2026-12-03:RED:body=-1.8500:wick=2.6120 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=23.33 (current export asof; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=4.53 (current export; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 800.82 | **NEUTRAL** |
| `B04_income` | 165.6 | **GOOD** |
| `B05_profit_margin` | 20.68 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 136.62 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=136.62 vs prior_export=136.62 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 1.33 | **GOOD** |
| `B10_insider_transactions` | -17.58 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-17.58 vs prior=-17.58 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 8.08 | **GOOD** |
| `B13_short_float` | 9.24 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=23.33 (this export) | prior_export=23.33 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=4.53 (this export) | prior_export=4.53 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SONO  ·  score **+16**  ·  Consumer Electronics
price=18.670000076293945  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.26 on 2026-12-03; prev RSI=61.85 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 61.85@2026-12-02 → 59.26@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 61.85@2026-12-02 → 59.26@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 61.85@2026-12-02 → 59.26@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=3.550 (G=0.7100 R=0.2000); 2026-12-02:GREEN:O=18.2100,C=18.9200,body=+0.7100,vol=1723900.0; 2026-12-03:RED:O=18.8700,C=18.6700,body=-0.2000,vol=1524100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=1.131 (Gvol=1723900 Rvol=1524100); 2026-12-02:GREEN:O=18.2100,C=18.9200,body=+0.7100,vol=1723900.0; 2026-12-03:RED:O=18.8700,C=18.6700,body=-0.2000,vol=1524100.0 | **GOOD** |
| `A07_rvol` | RVOL=0.789 on 2026-12-03: today_vol=1524100 / avg20=1931395 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.675 on 2026-12-03 (price=18.6700, mid=17.6470, upper=19.1633, lower=16.1307; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=18.6700 vs SMA50=17.4932 dist=+6.73% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=17.6470 SMA50=17.4932 SMA80=16.8115 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-09-09@14.2000; S2[2026-10-06→2026-11-03] low=2026-11-03@15.6300; S3[2026-11-04→2026-12-03] low=2026-11-06@15.4000 | lows=[14.199999809265137, 15.630000114440918, 15.399999618530273] span=10.07% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.771740144502379 wick_frac=0.22825985549762098 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=0.2666676839192708 wick_frac=0.7333323160807291 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.549991416963894 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:GREEN:body=+0.1500:wick=0.3200; 2026-11-30:GREEN:body=+0.0400:wick=0.5400; 2026-12-01:GREEN:body=+0.3300:wick=0.1300; 2026-12-02:GREEN:body=+0.7100:wick=0.2100; 2026-12-03:RED:body=-0.2000:wick=0.5500 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=77.78 (current export asof; earnings_date=11/10/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.21 (current export; earnings_date=11/10/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1546.89 | **NEUTRAL** |
| `B04_income` | 89.6 | **GOOD** |
| `B05_profit_margin` | 5.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 19.67 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=19.67 vs prior_export=19.67 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 1.5 | **GOOD** |
| `B10_insider_transactions` | 0.17 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.17 vs prior=0.17 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | -2.9 | **BAD** |
| `B13_short_float` | 9.99 | **NEUTRAL** |
| `B14_earnings_date` | 11/10/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=77.78 (this export) | prior_export=77.78 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.21 (this export) | prior_export=1.21 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### ARDT  ·  score **+16**  ·  Medical Care Facilities
price=16.260000228881836  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=58.05 on 2026-12-03; prev RSI=53.89 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 53.89@2026-12-02 → 58.05@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 53.89@2026-12-02 → 58.05@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 53.89@2026-12-02 → 58.05@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=63.999 (G=0.6400 R=0.0100); 2026-12-02:RED:O=15.6300,C=15.6200,body=-0.0100,vol=1026300.0; 2026-12-03:GREEN:O=15.6200,C=16.2600,body=+0.6400,vol=1251700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=1.220 (Gvol=1251700 Rvol=1026300); 2026-12-02:RED:O=15.6300,C=15.6200,body=-0.0100,vol=1026300.0; 2026-12-03:GREEN:O=15.6200,C=16.2600,body=+0.6400,vol=1251700.0 | **GOOD** |
| `A07_rvol` | RVOL=0.827 on 2026-12-03: today_vol=1251700 / avg20=1513874 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.102 on 2026-12-03 (price=16.2600, mid=16.5110, upper=18.9773, lower=14.0447; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=16.2600 vs SMA50=13.4274 dist=+21.10% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=16.5110 SMA50=13.4274 SMA80=12.3815 | **GOOD** |
| `A11_three_section_lows` | window=2026-07-28→2026-12-03 (63 bars); S1[2026-07-28→2026-08-26] low=2026-08-21@10.3500; S2[2026-08-27→2026-11-03] low=2026-09-04@10.5010; S3[2026-11-04→2026-12-03] low=2026-11-04@12.1500 | lows=[10.350000381469727, 10.50100040435791, 12.149999618530273] span=17.39% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.8205125383609043 wick_frac=0.17948746163909574 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=0.023810064441124247 wick_frac=0.9761899355588758 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=63.998569521266454 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:GREEN:body=+0.5200:wick=0.0700; 2026-11-30:RED:body=-0.0400:wick=0.5500; 2026-12-01:RED:body=-0.5600:wick=0.2450; 2026-12-02:RED:body=-0.0100:wick=0.4100; 2026-12-03:GREEN:body=+0.6400:wick=0.1400 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=33.62 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.31 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 6454.05 | **NEUTRAL** |
| `B04_income` | 146.22 | **GOOD** |
| `B05_profit_margin` | 2.27 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 18.14 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=18.14 vs prior_export=18.14 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 2.08 | **GOOD** |
| `B10_insider_transactions` | -0.87 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.87 vs prior=-0.87 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.21 | **GOOD** |
| `B13_short_float` | 12.36 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=33.62 (this export) | prior_export=33.62 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.31 (this export) | prior_export=1.31 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### ERIC  ·  score **+15**  ·  Communication Equipment
price=10.430000305175781  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=51.56 on 2026-12-03; prev RSI=47.45 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 47.45@2026-12-02 → 51.56@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 47.45@2026-12-02 → 51.56@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 47.45@2026-12-02 → 51.56@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=12.001 (G=0.1200 R=0.0100); 2026-12-02:RED:O=10.2800,C=10.2700,body=-0.0100,vol=10546800.0; 2026-12-03:GREEN:O=10.3100,C=10.4300,body=+0.1200,vol=6213300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=0.589 (Gvol=6213300 Rvol=10546800); 2026-12-02:RED:O=10.2800,C=10.2700,body=-0.0100,vol=10546800.0; 2026-12-03:GREEN:O=10.3100,C=10.4300,body=+0.1200,vol=6213300.0 | **BAD** |
| `A07_rvol` | RVOL=0.631 on 2026-12-03: today_vol=6213300 / avg20=9848022 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.148 on 2026-12-03 (price=10.4300, mid=10.3690, upper=10.7817, lower=9.9563; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=10.4300 vs SMA50=10.2150 dist=+2.10% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=10.3690 SMA50=10.2150 SMA80=10.1761 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-10-01@9.0400; S2[2026-10-06→2026-11-03] low=2026-10-06@9.3150; S3[2026-11-04→2026-12-03] low=2026-11-20@9.7400 | lows=[9.039999961853027, 9.3149995803833, 9.739999771118164] span=7.74% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.6315765697937058 wick_frac=0.36842343020629426 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=0.08332737286317145 wick_frac=0.9166726271368285 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=12.000858369098712 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:GREEN:body=+0.1100:wick=0.0200; 2026-11-30:RED:body=-0.0900:wick=0.0400; 2026-12-01:RED:body=-0.0200:wick=0.1600; 2026-12-02:RED:body=-0.0100:wick=0.1100; 2026-12-03:GREEN:body=+0.1200:wick=0.0700 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=22.72 (current export asof; earnings_date=10/15/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=6.8 (current export; earnings_date=10/15/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 24551.11 | **NEUTRAL** |
| `B04_income` | 2041.02 | **GOOD** |
| `B05_profit_margin` | 8.31 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 10.53 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=10.53 vs prior_export=10.53 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 3.16 | **NEUTRAL** |
| `B10_insider_transactions` | nan | **NEUTRAL** |
| `B11_insider_tx_delta` | n/a (now=nan, prior_export_date=2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.06 | **GOOD** |
| `B13_short_float` | 2.03 | **NEUTRAL** |
| `B14_earnings_date` | 10/15/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=22.72 (this export) | prior_export=22.72 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=6.8 (this export) | prior_export=6.8 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### ADC  ·  score **+15**  ·  REIT - Retail
price=72.08000183105469  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=60.08 on 2026-12-03; prev RSI=57.83 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 57.83@2026-12-02 → 60.08@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 57.83@2026-12-02 → 60.08@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 57.83@2026-12-02 → 60.08@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.0700 R=0.0000); 2026-12-02:GREEN:O=71.3600,C=71.5700,body=+0.2100,vol=972500.0; 2026-12-03:GREEN:O=71.2200,C=72.0800,body=+0.8600,vol=892500.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1865000 Rvol=0); 2026-12-02:GREEN:O=71.3600,C=71.5700,body=+0.2100,vol=972500.0; 2026-12-03:GREEN:O=71.2200,C=72.0800,body=+0.8600,vol=892500.0 | **GOOD** |
| `A07_rvol` | RVOL=0.596 on 2026-12-03: today_vol=892500 / avg20=1496321 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.522 on 2026-12-03 (price=72.0800, mid=70.7230, upper=73.3223, lower=68.1237; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=72.0800 vs SMA50=68.2920 dist=+5.55% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=70.72_50=68.29_80=69.72 on 2026-12-03: SMA20=70.7230 SMA50=68.2920 SMA80=69.7211 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-10-02@65.0000; S2[2026-10-06→2026-11-03] low=2026-10-21@64.3400; S3[2026-11-04→2026-12-03] low=2026-11-18@68.3600 | lows=[65.0, 64.33999633789062, 68.36000061035156] span=6.25% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.5458881707972728 wick_frac=0.4541118292027272 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:RED:body=-0.1500:wick=0.4700; 2026-11-30:RED:body=-1.1000:wick=0.6300; 2026-12-01:RED:body=-1.0900:wick=0.2700; 2026-12-02:GREEN:body=+0.2100:wick=0.5600; 2026-12-03:GREEN:body=+0.8600:wick=0.1900 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=12.07 (current export asof; earnings_date=10/20/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.12 (current export; earnings_date=10/20/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 810.28 | **NEUTRAL** |
| `B04_income` | 233.25 | **GOOD** |
| `B05_profit_margin` | 28.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 77.39 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=77.39 vs prior_export=77.39 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 1.85 | **GOOD** |
| `B10_insider_transactions` | 2.31 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=2.31 vs prior=2.31 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.03 | **GOOD** |
| `B13_short_float` | 6.53 | **NEUTRAL** |
| `B14_earnings_date` | 10/20/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=12.07 (this export) | prior_export=12.07 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.12 (this export) | prior_export=1.12 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### KSS  ·  score **+15**  ·  Department Stores
price=27.139999389648438  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=61.62 on 2026-12-03; prev RSI=59.90 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 59.90@2026-12-02 → 61.62@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 59.90@2026-12-02 → 61.62@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 59.90@2026-12-02 → 61.62@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=2.216 (G=0.8200 R=0.3700); 2026-12-02:RED:O=26.9900,C=26.6200,body=-0.3700,vol=2831500.0; 2026-12-03:GREEN:O=26.3200,C=27.1400,body=+0.8200,vol=2968200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=1.048 (Gvol=2968200 Rvol=2831500); 2026-12-02:RED:O=26.9900,C=26.6200,body=-0.3700,vol=2831500.0; 2026-12-03:GREEN:O=26.3200,C=27.1400,body=+0.8200,vol=2968200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.625 on 2026-12-03: today_vol=2968200 / avg20=4747602 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.638 on 2026-12-03 (price=27.1400, mid=24.7010, upper=28.5240, lower=20.8780; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=27.1400 vs SMA50=22.7284 dist=+19.41% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=24.7010 SMA50=22.7284 SMA80=20.9450 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-09-16@16.2100; S2[2026-10-06→2026-11-03] low=2026-10-06@19.1500; S3[2026-11-04→2026-12-03] low=2026-11-23@20.9200 | lows=[16.209999084472656, 19.149999618530273, 20.920000076293945] span=29.06% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.6406253725293851 wick_frac=0.3593746274706149 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=0.4683525355635605 wick_frac=0.5316474644364395 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.2162217892012825 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:GREEN:body=+1.0200:wick=0.4900; 2026-11-30:RED:body=-0.2600:wick=0.8600; 2026-12-01:RED:body=-0.7200:wick=0.4200; 2026-12-02:RED:body=-0.3700:wick=0.4200; 2026-12-03:GREEN:body=+0.8200:wick=0.4600 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=293433.33 (current export asof; earnings_date=11/24/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.92 (current export; earnings_date=11/24/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 15493.0 | **NEUTRAL** |
| `B04_income` | 516.0 | **GOOD** |
| `B05_profit_margin` | 3.33 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 22.36 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=22.36 vs prior_export=22.36 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 3.6 | **BAD** |
| `B10_insider_transactions` | -2.06 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-2.06 vs prior=-2.06 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.33 | **GOOD** |
| `B13_short_float` | 30.3 | **GOOD** |
| `B14_earnings_date` | 11/24/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=293433.33 (this export) | prior_export=293433.33 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.92 (this export) | prior_export=1.92 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### V  ·  score **+15**  ·  Credit Services
price=430.3299865722656  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=60.10 on 2026-12-03; prev RSI=62.56 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 62.56@2026-12-02 → 60.10@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 62.56@2026-12-02 → 60.10@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 62.56@2026-12-02 → 60.10@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=11.1200 R=0.0000); 2026-12-02:GREEN:O=428.3300,C=433.1100,body=+4.7800,vol=5708200.0; 2026-12-03:GREEN:O=423.9900,C=430.3300,body=+6.3400,vol=5586400.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=99.000 (Gvol=11294600 Rvol=0); 2026-12-02:GREEN:O=428.3300,C=433.1100,body=+4.7800,vol=5708200.0; 2026-12-03:GREEN:O=423.9900,C=430.3300,body=+6.3400,vol=5586400.0 | **GOOD** |
| `A07_rvol` | RVOL=0.750 on 2026-12-03: today_vol=5586400 / avg20=7445022 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.538 on 2026-12-03 (price=430.3300, mid=421.0940, upper=438.2591, lower=403.9289; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=430.3300 vs SMA50=403.5134 dist=+6.65% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=421.0940 SMA50=403.5134 SMA80=391.4164 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-10-02@356.7500; S2[2026-10-06→2026-11-03] low=2026-10-06@368.1500; S3[2026-11-04→2026-12-03] low=2026-11-19@400.7400 | lows=[356.75, 368.1499938964844, 400.739990234375] span=12.33% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.72899218233454 wick_frac=0.2710078176654601 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-11-27:GREEN:body=+5.8100:wick=3.1800; 2026-11-30:RED:body=-2.2500:wick=2.9400; 2026-12-01:RED:body=-4.2700:wick=1.0100; 2026-12-02:GREEN:body=+4.7800:wick=2.3500; 2026-12-03:GREEN:body=+6.3400:wick=1.7100 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=1.2 (current export asof; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.4 (current export; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 45903.0 | **NEUTRAL** |
| `B04_income` | 23313.0 | **GOOD** |
| `B05_profit_margin` | 50.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 458.67 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=458.67 vs prior_export=458.67 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 1.42 | **GOOD** |
| `B10_insider_transactions` | nan | **NEUTRAL** |
| `B11_insider_tx_delta` | n/a (now=nan, prior_export_date=2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.08 | **GOOD** |
| `B13_short_float` | 1.27 | **NEUTRAL** |
| `B14_earnings_date` | 10/27/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=1.2 (this export) | prior_export=1.2 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.4 (this export) | prior_export=0.4 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### DG  ·  score **+15**  ·  Discount Stores
price=134.02000427246094  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=49.85 on 2026-12-03; prev RSI=48.67 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 48.67@2026-12-02 → 49.85@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | below | RSI 48.67@2026-12-02 → 49.85@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 48.67@2026-12-02 → 49.85@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=3.909 (G=7.3100 R=1.8700); 2026-12-02:RED:O=135.1900,C=133.3200,body=-1.8700,vol=4985800.0; 2026-12-03:GREEN:O=126.7100,C=134.0200,body=+7.3100,vol=5312600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=1.066 (Gvol=5312600 Rvol=4985800); 2026-12-02:RED:O=135.1900,C=133.3200,body=-1.8700,vol=4985800.0; 2026-12-03:GREEN:O=126.7100,C=134.0200,body=+7.3100,vol=5312600.0 | **GOOD** |
| `A07_rvol` | RVOL=2.195 on 2026-12-03: today_vol=5312600 / avg20=2420236 (avg window 2026-11-04→2026-12-02, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=-0.314 on 2026-12-03 (price=134.0200, mid=135.5110, upper=140.2638, lower=130.7582; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=134.0200 vs SMA50=130.5496 dist=+2.66% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=135.5110 SMA50=130.5496 SMA80=128.3207 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-01→2026-12-03 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-30@118.8500; S2[2026-10-01→2026-11-03] low=2026-10-02@117.3050; S3[2026-11-04→2026-12-03] low=2026-12-03@126.7100 | lows=[118.8499984741211, 117.30500030517578, 126.70999908447266] span=8.02% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.9229797773027606 wick_frac=0.07702022269723945 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=0.3339282454271242 wick_frac=0.6660717545728758 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.909103890593381 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:RED:body=-1.1600:wick=2.8600; 2026-11-30:RED:body=-0.7600:wick=1.8100; 2026-12-01:RED:body=-3.5900:wick=1.7500; 2026-12-02:RED:body=-1.8700:wick=3.7300; 2026-12-03:GREEN:body=+7.3100:wick=0.6100 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=23.1 (current export asof; earnings_date=12/3/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.85 (current export; earnings_date=12/3/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 43638.0 | **NEUTRAL** |
| `B04_income` | 1703.4 | **GOOD** |
| `B05_profit_margin` | 3.9 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 143.6 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=143.6 vs prior_export=143.6 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 2.42 | **GOOD** |
| `B10_insider_transactions` | -0.34 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.34 vs prior=-0.34 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | -2.88 | **BAD** |
| `B13_short_float` | 2.29 | **NEUTRAL** |
| `B14_earnings_date` | 12/3/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=23.1 (this export) | prior_export=23.1 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.85 (this export) | prior_export=0.85 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

### LIN  ·  score **+15**  ·  Specialty Chemicals
price=528.1400146484375  pair=`2026-12-02→2026-12-03`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.04 on 2026-12-03; prev RSI=55.82 on 2026-12-02 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 55.82@2026-12-02 → 59.04@2026-12-03 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 55.82@2026-12-02 → 59.04@2026-12-03 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 55.82@2026-12-02 → 59.04@2026-12-03 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=10.5400 R=0.0000); 2026-12-02:DOJI:O=523.1600,C=523.1600,body=+0.0000,vol=1922100.0; 2026-12-03:GREEN:O=517.6000,C=528.1400,body=+10.5400,vol=1915100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-02 + 2026-12-03; ratio=GREEN_vol/RED_vol=2.993 (Gvol=2876150 Rvol=961050); 2026-12-02:DOJI:O=523.1600,C=523.1600,body=+0.0000,vol=1922100.0; 2026-12-03:GREEN:O=517.6000,C=528.1400,body=+10.5400,vol=1915100.0 | **GOOD** |
| `A07_rvol` | RVOL=0.851 on 2026-12-03: today_vol=1915100 / avg20=2250843 (avg window 2026-11-04→2026-12-02, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.516 on 2026-12-03 (price=528.1400, mid=520.6950, upper=535.1176, lower=506.2724; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-03: price=528.1400 vs SMA50=504.5866 dist=+4.67% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-03: SMA20=520.6950 SMA50=504.5866 SMA80=493.7755 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-03 (63 bars); S1[2026-09-04→2026-10-05] low=2026-09-18@454.1900; S2[2026-10-06→2026-11-03] low=2026-10-09@479.0000; S3[2026-11-04→2026-12-03] low=2026-11-20@500.2600 | lows=[454.19000244140625, 479.0, 500.260009765625] span=10.14% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: GREEN body_frac=0.847269854820746 wick_frac=0.15273014517925393 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-02+2026-12-03: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-27:GREEN:body=+7.5900:wick=0.8801; 2026-11-30:RED:body=-2.1000:wick=3.9000; 2026-12-01:RED:body=-5.2200:wick=5.3400; 2026-12-02:DOJI:body=+0.0000:wick=5.9900; 2026-12-03:GREEN:body=+10.5400:wick=1.9000 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=1.59 (current export asof; earnings_date=10/29/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.64 (current export; earnings_date=10/29/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 36238.0 | **NEUTRAL** |
| `B04_income` | 7007.0 | **GOOD** |
| `B05_profit_margin` | 19.34 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 558.37 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=558.37 vs prior_export=558.37 on finviz_2026-12-02) | **NEUTRAL** |
| `B09_analyst_recom` | 1.73 | **GOOD** |
| `B10_insider_transactions` | -3.03 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-3.03 vs prior=-3.03 on finviz_2026-12-02) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.17 | **GOOD** |
| `B13_short_float` | 1.63 | **NEUTRAL** |
| `B14_earnings_date` | 10/29/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=1.59 (this export) | prior_export=1.59 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.64 (this export) | prior_export=2.64 (finviz_2026-12-02) | GOOD if latest beat (and better if both beat) | **GOOD** |

CSV: `data/ab_checklist/2026-12-03_ab_checklist.csv`
Columns: `val_*`, `flag_*`, `status_*`, `pair_day_a`, `pair_day_b`.