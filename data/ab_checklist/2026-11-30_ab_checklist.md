# A+B1 Feature Checklist — 2026-11-30

- Gate: Market Cap > $80M · ADV > 500,000 shares → **2,611** names
- Export: `finviz_2026-11-30.csv` · prior export for Δ: `2026-11-27`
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
| 1 | SG | +19 | 20 | 1 | 2026-11-27→2026-11-30 | Restaurants |
| 2 | PBA | +17 | 17 | 0 | 2026-11-27→2026-11-30 | Oil & Gas Midstream |
| 3 | ENB | +16 | 17 | 1 | 2026-11-27→2026-11-30 | Oil & Gas Midstream |
| 4 | BLLN | +16 | 17 | 1 | 2026-11-27→2026-11-30 | Diagnostics & Research |
| 5 | SUNB | +16 | 18 | 2 | 2026-11-27→2026-11-30 | Rental & Leasing Services |
| 6 | RNW | +16 | 16 | 0 | 2026-11-27→2026-11-30 | Utilities - Renewable |
| 7 | SWBI | +15 | 15 | 0 | 2026-11-27→2026-11-30 | Aerospace & Defense |
| 8 | BMY | +15 | 17 | 2 | 2026-11-27→2026-11-30 | Drug Manufacturers - General |
| 9 | BAM | +15 | 15 | 0 | 2026-11-27→2026-11-30 | Asset Management |
| 10 | CURI | +15 | 16 | 1 | 2026-11-27→2026-11-30 | Broadcasting |
| 11 | HONA | +15 | 17 | 2 | 2026-11-27→2026-11-30 | Aerospace & Defense |
| 12 | CBRL | +15 | 17 | 2 | 2026-11-27→2026-11-30 | Restaurants |
| 13 | MAX | +15 | 16 | 1 | 2026-11-27→2026-11-30 | Internet Content & Information |
| 14 | GLOB | +15 | 17 | 2 | 2026-11-27→2026-11-30 | Information Technology Services |
| 15 | WTRG | +14 | 16 | 2 | 2026-11-27→2026-11-30 | Utilities - Regulated Water |

## Full checklist — top 15

### SG  ·  score **+19**  ·  Restaurants
price=12.539999961853027  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.11 on 2026-11-30; prev RSI=48.20 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 48.20@2026-11-27 → 59.11@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 48.20@2026-11-27 → 59.11@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 48.20@2026-11-27 → 59.11@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=25.250 (G=1.0100 R=0.0400); 2026-11-27:RED:O=11.4300,C=11.3900,body=-0.0400,vol=2957400.0; 2026-11-30:GREEN:O=11.5300,C=12.5400,body=+1.0100,vol=7524000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=2.544 (Gvol=7524000 Rvol=2957400); 2026-11-27:RED:O=11.4300,C=11.3900,body=-0.0400,vol=2957400.0; 2026-11-30:GREEN:O=11.5300,C=12.5400,body=+1.0100,vol=7524000.0 | **GOOD** |
| `A07_rvol` | RVOL=1.545 on 2026-11-30: today_vol=7524000 / avg20=4868416 (avg window 2026-10-30→2026-11-27, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.296 on 2026-11-30 (price=12.5400, mid=12.1880, upper=13.3789, lower=10.9971; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=12.5400 vs SMA50=10.5792 dist=+18.53% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-30: SMA20=12.1880 SMA50=10.5792 SMA80=9.0693 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-02@6.3800; S2[2026-10-01→2026-10-29] low=2026-10-01@8.4800; S3[2026-10-30→2026-11-30] low=2026-11-05@10.8500 | lows=[6.380000114440918, 8.479999542236328, 10.850000381469727] span=70.06% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.7769237089442966 wick_frac=0.22307629105570342 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=0.08247420653257538 wick_frac=0.9175257934674246 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=25.25002980235081 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:RED:body=-0.4200:wick=0.3600; 2026-11-24:RED:body=-0.0100:wick=0.6110; 2026-11-25:RED:body=-0.3500:wick=0.3300; 2026-11-27:RED:body=-0.0400:wick=0.4450; 2026-11-30:GREEN:body=+1.0100:wick=0.2900 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=8.78 (current export asof; earnings_date=11/5/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=3.5 (current export; earnings_date=11/5/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 685.39 | **NEUTRAL** |
| `B04_income` | 19.07 | **GOOD** |
| `B05_profit_margin` | 2.78 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 12.18 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=12.18 vs prior_export=12.18 on finviz_2026-11-27) | **NEUTRAL** |
| `B09_analyst_recom` | 2.29 | **GOOD** |
| `B10_insider_transactions` | -0.26 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.26 vs prior=-0.26 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.64 | **GOOD** |
| `B13_short_float` | 20.29 | **GOOD** |
| `B14_earnings_date` | 11/5/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=8.78 (this export) | prior_export=8.78 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=3.5 (this export) | prior_export=3.5 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### PBA  ·  score **+17**  ·  Oil & Gas Midstream
price=49.939998626708984  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.61 on 2026-11-30; prev RSI=53.56 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 53.56@2026-11-27 → 55.61@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 53.56@2026-11-27 → 55.61@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 53.56@2026-11-27 → 55.61@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=2.133 (G=0.3200 R=0.1500); 2026-11-27:RED:O=49.7200,C=49.5700,body=-0.1500,vol=315300.0; 2026-11-30:GREEN:O=49.6200,C=49.9400,body=+0.3200,vol=1040800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=3.301 (Gvol=1040800 Rvol=315300); 2026-11-27:RED:O=49.7200,C=49.5700,body=-0.1500,vol=315300.0; 2026-11-30:GREEN:O=49.6200,C=49.9400,body=+0.3200,vol=1040800.0 | **GOOD** |
| `A07_rvol` | RVOL=1.111 on 2026-11-30: today_vol=1040800 / avg20=936462 (avg window 2026-10-30→2026-11-27, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.448 on 2026-11-30 (price=49.9400, mid=49.1600, upper=50.9005, lower=47.4195; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=49.9400 vs SMA50=48.2608 dist=+3.48% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=49.16_50=48.26_80=48.33 on 2026-11-30: SMA20=49.1600 SMA50=48.2608 SMA80=48.3344 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-27→2026-11-30 (63 bars); S1[2026-08-27→2026-09-25] low=2026-09-25@44.3400; S2[2026-09-28→2026-10-29] low=2026-10-01@44.1300; S3[2026-10-30→2026-11-30] low=2026-11-24@47.0100 | lows=[44.34000015258789, 44.130001068115234, 47.0099983215332] span=6.53% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.5925910227609884 wick_frac=0.4074089772390116 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=0.33333615903022085 wick_frac=0.6666638409697792 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.1333095976806877 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:RED:body=-0.6200:wick=0.7900; 2026-11-24:GREEN:body=+0.8800:wick=0.6900; 2026-11-25:GREEN:body=+0.9000:wick=0.3600; 2026-11-27:RED:body=-0.1500:wick=0.3000; 2026-11-30:GREEN:body=+0.3200:wick=0.2200 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=21.66 (current export asof; earnings_date=11/5/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=10.39 (current export; earnings_date=11/5/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 5931.4 | **NEUTRAL** |
| `B04_income` | 1397.06 | **GOOD** |
| `B05_profit_margin` | 23.55 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 52.36 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.01999999999999602 (now=52.36 vs prior_export=52.34 on finviz_2026-11-27) | **GOOD** |
| `B09_analyst_recom` | 2.0 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 2.14 | **GOOD** |
| `B13_short_float` | 1.33 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=21.66 (this export) | prior_export=21.66 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=10.39 (this export) | prior_export=10.39 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### ENB  ·  score **+16**  ·  Oil & Gas Midstream
price=47.5099983215332  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.04 on 2026-11-30; prev RSI=47.83 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 47.83@2026-11-27 → 52.04@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 47.83@2026-11-27 → 52.04@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 47.83@2026-11-27 → 52.04@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=2.059 (G=0.3500 R=0.1700); 2026-11-27:RED:O=47.2000,C=47.0300,body=-0.1700,vol=4040900.0; 2026-11-30:GREEN:O=47.1600,C=47.5100,body=+0.3500,vol=7064900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=1.748 (Gvol=7064900 Rvol=4040900); 2026-11-27:RED:O=47.2000,C=47.0300,body=-0.1700,vol=4040900.0; 2026-11-30:GREEN:O=47.1600,C=47.5100,body=+0.3500,vol=7064900.0 | **GOOD** |
| `A07_rvol` | RVOL=1.329 on 2026-11-30: today_vol=7064900 / avg20=5314966 (avg window 2026-10-30→2026-11-27, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.084 on 2026-11-30 (price=47.5100, mid=47.3350, upper=49.4152, lower=45.2548; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=47.5100 vs SMA50=47.3698 dist=+0.30% | **GOOD** |
| `A10_sma20_50_80_stack` | bear_aligned_20<50<80 on 2026-11-30: SMA20=47.3350 SMA50=47.3698 SMA80=48.3508 | **BAD** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-29@46.3800; S2[2026-10-01→2026-10-29] low=2026-10-05@45.4900; S3[2026-10-30→2026-11-30] low=2026-11-24@45.1500 | lows=[46.380001068115234, 45.4900016784668, 45.150001525878906] span=2.72% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.593217599327579 wick_frac=0.40678240067242105 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=0.44737238367715704 wick_frac=0.552627616322843 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.0587905306855157 need>1.4; red_wick_gt_green=False 5d trail=2026-11-23:RED:body=-0.5800:wick=0.3300; 2026-11-24:GREEN:body=+0.7200:wick=0.3900; 2026-11-25:GREEN:body=+0.7000:wick=0.4300; 2026-11-27:RED:body=-0.1700:wick=0.2100; 2026-11-30:GREEN:body=+0.3500:wick=0.2400 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=1.34 (current export asof; earnings_date=11/6/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=52.88 (current export; earnings_date=11/6/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 64674.21 | **NEUTRAL** |
| `B04_income` | 4546.55 | **GOOD** |
| `B05_profit_margin` | 7.03 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 54.82 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.020000000000003126 (now=54.82 vs prior_export=54.8 on finviz_2026-11-27) | **GOOD** |
| `B09_analyst_recom` | 2.12 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.14 | **GOOD** |
| `B13_short_float` | 2.35 | **NEUTRAL** |
| `B14_earnings_date` | 11/6/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=1.34 (this export) | prior_export=1.34 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=52.88 (this export) | prior_export=52.88 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### BLLN  ·  score **+16**  ·  Diagnostics & Research
price=105.66000366210938  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=54.59 on 2026-11-30; prev RSI=41.96 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 41.96@2026-11-27 → 54.59@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 41.96@2026-11-27 → 54.59@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 41.96@2026-11-27 → 54.59@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=905.807 (G=9.0600 R=0.0100); 2026-11-27:RED:O=96.4000,C=96.3900,body=-0.0100,vol=191600.0; 2026-11-30:GREEN:O=96.6000,C=105.6600,body=+9.0600,vol=665100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=3.471 (Gvol=665100 Rvol=191600); 2026-11-27:RED:O=96.4000,C=96.3900,body=-0.0100,vol=191600.0; 2026-11-30:GREEN:O=96.6000,C=105.6600,body=+9.0600,vol=665100.0 | **GOOD** |
| `A07_rvol` | RVOL=0.887 on 2026-11-30: today_vol=665100 / avg20=749506 (avg window 2026-10-30→2026-11-27, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.129 on 2026-11-30 (price=105.6600, mid=103.3220, upper=121.4767, lower=85.1673; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=105.6600 vs SMA50=105.6321 dist=+0.03% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=103.32_50=105.63_80=102.51 on 2026-11-30: SMA20=103.3220 SMA50=105.6321 SMA80=102.5065 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-01@90.5300; S2[2026-10-01→2026-10-29] low=2026-10-13@90.4800; S3[2026-10-30→2026-11-30] low=2026-11-18@85.6800 | lows=[90.52999877929688, 90.4800033569336, 85.68000030517578] span=5.66% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.9710614587268644 wick_frac=0.02893854127313554 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=0.0028334673340768214 wick_frac=0.9971665326659231 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=905.8070175438596 need>1.4; red_wick_gt_green=False 5d trail=2026-11-23:GREEN:body=+3.0700:wick=2.0800; 2026-11-24:GREEN:body=+0.4600:wick=4.9900; 2026-11-25:GREEN:body=+0.7300:wick=5.9300; 2026-11-27:RED:body=-0.0100:wick=3.5200; 2026-11-30:GREEN:body=+9.0600:wick=0.2700 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=119.18 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=6.2 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 436.87 | **NEUTRAL** |
| `B04_income` | 47.83 | **GOOD** |
| `B05_profit_margin` | 10.95 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 129.71 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.710000000000008 (now=129.71 vs prior_export=129.0 on finviz_2026-11-27) | **GOOD** |
| `B09_analyst_recom` | 1.25 | **GOOD** |
| `B10_insider_transactions` | -2.17 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-2.17 vs prior=-2.17 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 8.59 | **GOOD** |
| `B13_short_float` | 14.63 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=119.18 (this export) | prior_export=119.18 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=6.2 (this export) | prior_export=6.2 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SUNB  ·  score **+16**  ·  Rental & Leasing Services
price=79.79000091552734  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=53.10 on 2026-11-30; prev RSI=46.23 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 46.23@2026-11-27 → 53.10@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 46.23@2026-11-27 → 53.10@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 46.23@2026-11-27 → 53.10@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=3.8400 R=0.0000); 2026-11-27:GREEN:O=75.4400,C=76.6300,body=+1.1900,vol=1622700.0; 2026-11-30:GREEN:O=77.1400,C=79.7900,body=+2.6500,vol=10168300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=99.000 (Gvol=11791000 Rvol=0); 2026-11-27:GREEN:O=75.4400,C=76.6300,body=+1.1900,vol=1622700.0; 2026-11-30:GREEN:O=77.1400,C=79.7900,body=+2.6500,vol=10168300.0 | **GOOD** |
| `A07_rvol` | RVOL=3.796 on 2026-11-30: today_vol=10168300 / avg20=2678927 (avg window 2026-10-30→2026-11-27, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.081 on 2026-11-30 (price=79.7900, mid=79.2615, upper=85.8191, lower=72.7039; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=79.7900 vs SMA50=77.8486 dist=+2.49% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-30: SMA20=79.2615 SMA50=77.8486 SMA80=76.7875 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-03@64.8700; S2[2026-10-01→2026-10-29] low=2026-10-01@72.0200; S3[2026-10-30→2026-11-30] low=2026-11-25@70.8100 | lows=[64.87000274658203, 72.0199966430664, 70.80999755859375] span=11.02% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.7690592035792934 wick_frac=0.23094079642070664 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:RED:body=-0.4700:wick=1.8100; 2026-11-24:RED:body=-0.9500:wick=2.6000; 2026-11-25:GREEN:body=+3.0100:wick=0.9800; 2026-11-27:GREEN:body=+1.1900:wick=0.4800; 2026-11-30:GREEN:body=+2.6500:wick=0.5600 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=13.87 (current export asof; earnings_date=12/8/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=3.79 (current export; earnings_date=12/8/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 11468.0 | **NEUTRAL** |
| `B04_income` | 1390.0 | **GOOD** |
| `B05_profit_margin` | 12.12 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 90.35 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0799999999999983 (now=90.35 vs prior_export=90.27 on finviz_2026-11-27) | **GOOD** |
| `B09_analyst_recom` | 2.0 | **GOOD** |
| `B10_insider_transactions` | -0.39 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.39 vs prior=-0.39 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | -1.29 | **BAD** |
| `B13_short_float` | 1.45 | **NEUTRAL** |
| `B14_earnings_date` | 12/8/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=13.87 (this export) | prior_export=13.87 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=3.79 (this export) | prior_export=3.79 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### RNW  ·  score **+16**  ·  Utilities - Renewable
price=6.920000076293945  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.36 on 2026-11-30; prev RSI=54.62 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 54.62@2026-11-27 → 52.36@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 54.62@2026-11-27 → 52.36@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 54.62@2026-11-27 → 52.36@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.0300 R=0.0000); 2026-11-27:GREEN:O=6.9000,C=6.9300,body=+0.0300,vol=792300.0; 2026-11-30:DOJI:O=6.9200,C=6.9200,body=+0.0000,vol=954200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=2.661 (Gvol=1269400 Rvol=477100); 2026-11-27:GREEN:O=6.9000,C=6.9300,body=+0.0300,vol=792300.0; 2026-11-30:DOJI:O=6.9200,C=6.9200,body=+0.0000,vol=954200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.543 on 2026-11-30: today_vol=954200 / avg20=1757525 (avg window 2026-10-30→2026-11-27, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.114 on 2026-11-30 (price=6.9200, mid=6.9270, upper=6.9886, lower=6.8654; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=6.9200 vs SMA50=6.8880 dist=+0.46% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-30: SMA20=6.9270 SMA50=6.8880 SMA80=6.8238 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-27→2026-11-30 (63 bars); S1[2026-08-27→2026-09-25] low=2026-08-31@6.7800; S2[2026-09-28→2026-10-29] low=2026-10-01@6.8300; S3[2026-10-30→2026-11-30] low=2026-11-02@6.8350 | lows=[6.78000020980835, 6.829999923706055, 6.835000038146973] span=0.81% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.5999923706345724 wick_frac=0.40000762936542755 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:GREEN:body=+0.0200:wick=0.0300; 2026-11-24:GREEN:body=+0.0050:wick=0.0200; 2026-11-25:RED:body=-0.0200:wick=0.0400; 2026-11-27:GREEN:body=+0.0300:wick=0.0200; 2026-11-30:DOJI:body=+0.0000:wick=0.0300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=0.82 (current export asof; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=11.68 (current export; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1586.65 | **NEUTRAL** |
| `B04_income` | 136.33 | **GOOD** |
| `B05_profit_margin` | 8.59 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 7.51 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=7.51 vs prior_export=7.51 on finviz_2026-11-27) | **NEUTRAL** |
| `B09_analyst_recom` | 2.5 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.16 | **GOOD** |
| `B13_short_float` | 2.04 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=0.82 (this export) | prior_export=0.82 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=11.68 (this export) | prior_export=11.68 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SWBI  ·  score **+15**  ·  Aerospace & Defense
price=15.529999732971191  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.89 on 2026-11-30; prev RSI=51.14 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 51.14@2026-11-27 → 55.89@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 51.14@2026-11-27 → 55.89@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 51.14@2026-11-27 → 55.89@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.7500 R=0.0000); 2026-11-27:GREEN:O=14.7500,C=15.0700,body=+0.3200,vol=414300.0; 2026-11-30:GREEN:O=15.1000,C=15.5300,body=+0.4300,vol=678300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1092600 Rvol=0); 2026-11-27:GREEN:O=14.7500,C=15.0700,body=+0.3200,vol=414300.0; 2026-11-30:GREEN:O=15.1000,C=15.5300,body=+0.4300,vol=678300.0 | **GOOD** |
| `A07_rvol` | RVOL=0.881 on 2026-11-30: today_vol=678300 / avg20=770286 (avg window 2026-10-30→2026-11-27, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.225 on 2026-11-30 (price=15.5300, mid=15.1460, upper=16.8547, lower=13.4373; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=15.5300 vs SMA50=14.5686 dist=+6.60% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-30: SMA20=15.1460 SMA50=14.5686 SMA80=14.1704 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-03@12.0900; S2[2026-10-01→2026-10-29] low=2026-10-23@13.3200; S3[2026-10-30→2026-11-30] low=2026-11-02@13.1200 | lows=[12.09000015258789, 13.319999694824219, 13.119999885559082] span=10.17% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.7387340922007518 wick_frac=0.2612659077992482 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:GREEN:body=+0.3900:wick=0.3000; 2026-11-24:RED:body=-0.5100:wick=0.1700; 2026-11-25:RED:body=-0.2500:wick=0.5700; 2026-11-27:GREEN:body=+0.3200:wick=0.1400; 2026-11-30:GREEN:body=+0.4300:wick=0.1200 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=209.09 (current export asof; earnings_date=12/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=14.07 (current export; earnings_date=12/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 551.35 | **NEUTRAL** |
| `B04_income` | 24.48 | **GOOD** |
| `B05_profit_margin` | 4.44 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 17.25 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=17.25 vs prior_export=17.25 on finviz_2026-11-27) | **NEUTRAL** |
| `B09_analyst_recom` | 1.0 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.3 | **GOOD** |
| `B13_short_float` | 3.58 | **NEUTRAL** |
| `B14_earnings_date` | 12/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=209.09 (this export) | prior_export=209.09 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=14.07 (this export) | prior_export=14.07 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### BMY  ·  score **+15**  ·  Drug Manufacturers - General
price=62.150001525878906  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.86 on 2026-11-30; prev RSI=49.01 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 49.01@2026-11-27 → 52.86@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 49.01@2026-11-27 → 52.86@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 49.01@2026-11-27 → 52.86@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=1.842 (G=0.7000 R=0.3800); 2026-11-27:RED:O=61.5000,C=61.1200,body=-0.3800,vol=8354700.0; 2026-11-30:GREEN:O=61.4500,C=62.1500,body=+0.7000,vol=21964700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=2.629 (Gvol=21964700 Rvol=8354700); 2026-11-27:RED:O=61.5000,C=61.1200,body=-0.3800,vol=8354700.0; 2026-11-30:GREEN:O=61.4500,C=62.1500,body=+0.7000,vol=21964700.0 | **GOOD** |
| `A07_rvol` | RVOL=2.109 on 2026-11-30: today_vol=21964700 / avg20=10415743 (avg window 2026-10-30→2026-11-27, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.121 on 2026-11-30 (price=62.1500, mid=61.7730, upper=64.8969, lower=58.6491; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=62.1500 vs SMA50=61.2390 dist=+1.49% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=61.77_50=61.24_80=62.81 on 2026-11-30: SMA20=61.7730 SMA50=61.2390 SMA80=62.8061 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-24@60.6000; S2[2026-10-01→2026-10-29] low=2026-10-13@56.1500; S3[2026-10-30→2026-11-30] low=2026-11-19@57.8800 | lows=[60.599998474121094, 56.150001525878906, 57.880001068115234] span=7.93% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.4022997829566132 wick_frac=0.5977002170433867 | **BAD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=0.4578337063779133 wick_frac=0.5421662936220867 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.8421020930582743 need>1.4; red_wick_gt_green=False 5d trail=2026-11-23:GREEN:body=+0.8400:wick=0.8100; 2026-11-24:GREEN:body=+2.1200:wick=0.2800; 2026-11-25:RED:body=-0.6900:wick=0.5500; 2026-11-27:RED:body=-0.3800:wick=0.4500; 2026-11-30:GREEN:body=+0.7000:wick=1.0400 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=22.86 (current export asof; earnings_date=10/29/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.72 (current export; earnings_date=10/29/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 50049.0 | **NEUTRAL** |
| `B04_income` | 9243.0 | **GOOD** |
| `B05_profit_margin` | 18.47 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 65.09 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.04999999999999716 (now=65.09 vs prior_export=65.04 on finviz_2026-11-27) | **GOOD** |
| `B09_analyst_recom` | 2.5 | **GOOD** |
| `B10_insider_transactions` | -0.16 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.16 vs prior=-0.16 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.36 | **GOOD** |
| `B13_short_float` | 2.31 | **NEUTRAL** |
| `B14_earnings_date` | 10/29/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=22.86 (this export) | prior_export=22.86 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.72 (this export) | prior_export=2.72 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### BAM  ·  score **+15**  ·  Asset Management
price=54.29999923706055  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=66.23 on 2026-11-30; prev RSI=64.07 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 64.07@2026-11-27 → 66.23@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 64.07@2026-11-27 → 66.23@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 64.07@2026-11-27 → 66.23@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.7100 R=0.0000); 2026-11-27:GREEN:O=52.9100,C=53.5600,body=+0.6500,vol=794300.0; 2026-11-30:GREEN:O=53.2400,C=54.3000,body=+1.0600,vol=3395300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=99.000 (Gvol=4189600 Rvol=0); 2026-11-27:GREEN:O=52.9100,C=53.5600,body=+0.6500,vol=794300.0; 2026-11-30:GREEN:O=53.2400,C=54.3000,body=+1.0600,vol=3395300.0 | **GOOD** |
| `A07_rvol` | RVOL=1.009 on 2026-11-30: today_vol=3395300 / avg20=3365441 (avg window 2026-10-30→2026-11-27, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.787 on 2026-11-30 (price=54.3000, mid=51.8285, upper=54.9687, lower=48.6883; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=54.3000 vs SMA50=48.1806 dist=+12.70% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=51.83_50=48.18_80=49.10 on 2026-11-30: SMA20=51.8285 SMA50=48.1806 SMA80=49.0981 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-28@43.6200; S2[2026-10-01→2026-10-29] low=2026-10-01@43.7600; S3[2026-10-30→2026-11-30] low=2026-10-30@47.5550 | lows=[43.619998931884766, 43.7599983215332, 47.55500030517578] span=9.02% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.6928409563833048 wick_frac=0.3071590436166952 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:RED:body=-0.8300:wick=0.6100; 2026-11-24:GREEN:body=+1.0900:wick=0.2400; 2026-11-25:GREEN:body=+2.2700:wick=0.6000; 2026-11-27:GREEN:body=+0.6500:wick=0.2200; 2026-11-30:GREEN:body=+1.0600:wick=0.6000 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=0.97 (current export asof; earnings_date=11/6/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.68 (current export; earnings_date=11/6/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 6634.0 | **NEUTRAL** |
| `B04_income` | 4726.0 | **GOOD** |
| `B05_profit_margin` | 71.24 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 57.49 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=57.49 vs prior_export=57.49 on finviz_2026-11-27) | **NEUTRAL** |
| `B09_analyst_recom` | 2.05 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.39 | **GOOD** |
| `B13_short_float` | 5.65 | **NEUTRAL** |
| `B14_earnings_date` | 11/6/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=0.97 (this export) | prior_export=0.97 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.68 (this export) | prior_export=0.68 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CURI  ·  score **+15**  ·  Broadcasting
price=2.7699999809265137  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.90 on 2026-11-30; prev RSI=48.93 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 48.93@2026-11-27 → 52.90@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 48.93@2026-11-27 → 52.90@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 48.93@2026-11-27 → 52.90@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.1700 R=0.0000); 2026-11-27:GREEN:O=2.6000,C=2.6600,body=+0.0600,vol=223600.0; 2026-11-30:GREEN:O=2.6600,C=2.7700,body=+0.1100,vol=683000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=99.000 (Gvol=906600 Rvol=0); 2026-11-27:GREEN:O=2.6000,C=2.6600,body=+0.0600,vol=223600.0; 2026-11-30:GREEN:O=2.6600,C=2.7700,body=+0.1100,vol=683000.0 | **GOOD** |
| `A07_rvol` | RVOL=0.715 on 2026-11-30: today_vol=683000 / avg20=954956 (avg window 2026-10-30→2026-11-27, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.234 on 2026-11-30 (price=2.7700, mid=2.6617, upper=3.1236, lower=2.1999; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=2.7700 vs SMA50=2.7599 dist=+0.37% | **GOOD** |
| `A10_sma20_50_80_stack` | bear_aligned_20<50<80 on 2026-11-30: SMA20=2.6617 SMA50=2.7599 SMA80=2.7894 | **BAD** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-09@2.5900; S2[2026-10-01→2026-10-29] low=2026-10-29@2.5200; S3[2026-10-30→2026-11-30] low=2026-11-11@2.3250 | lows=[2.5899999141693115, 2.5199999809265137, 2.325000047683716] span=11.40% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.6275662021007333 wick_frac=0.37243379789926667 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-11-23:RED:body=-0.1150:wick=0.0700; 2026-11-24:GREEN:body=+0.0600:wick=0.0810; 2026-11-25:GREEN:body=+0.0500:wick=0.1000; 2026-11-27:GREEN:body=+0.0600:wick=0.0500; 2026-11-30:GREEN:body=+0.1100:wick=0.0450 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=166.67 (current export asof; earnings_date=11/11/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=3.74 (current export; earnings_date=11/11/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 78.33 | **NEUTRAL** |
| `B04_income` | 8.61 | **GOOD** |
| `B05_profit_margin` | 10.99 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 4.5 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=4.5 vs prior_export=4.5 on finviz_2026-11-27) | **NEUTRAL** |
| `B09_analyst_recom` | 1.0 | **GOOD** |
| `B10_insider_transactions` | 0.73 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.73 vs prior=0.73 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.33 | **GOOD** |
| `B13_short_float` | 5.25 | **NEUTRAL** |
| `B14_earnings_date` | 11/11/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=166.67 (this export) | prior_export=166.67 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=3.74 (this export) | prior_export=3.74 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HONA  ·  score **+15**  ·  Aerospace & Defense
price=164.74000549316406  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=54.55 on 2026-11-30; prev RSI=57.64 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 57.64@2026-11-27 → 54.55@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 57.64@2026-11-27 → 54.55@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 57.64@2026-11-27 → 54.55@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=2.592 (G=7.3600 R=2.8400); 2026-11-27:GREEN:O=160.2400,C=167.6000,body=+7.3600,vol=1906300.0; 2026-11-30:RED:O=167.5800,C=164.7400,body=-2.8400,vol=5059800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=0.377 (Gvol=1906300 Rvol=5059800); 2026-11-27:GREEN:O=160.2400,C=167.6000,body=+7.3600,vol=1906300.0; 2026-11-30:RED:O=167.5800,C=164.7400,body=-2.8400,vol=5059800.0 | **BAD** |
| `A07_rvol` | RVOL=1.624 on 2026-11-30: today_vol=5059800 / avg20=3115817 (avg window 2026-10-30→2026-11-27, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.426 on 2026-11-30 (price=164.7400, mid=159.7165, upper=171.5116, lower=147.9214; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=164.7400 vs SMA50=160.0630 dist=+2.92% | **GOOD** |
| `A10_sma20_50_80_stack` | bear_aligned_20<50<80 on 2026-11-30: SMA20=159.7165 SMA50=160.0630 SMA80=160.6752 | **BAD** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-10@149.1900; S2[2026-10-01→2026-10-29] low=2026-10-08@149.8800; S3[2026-10-30→2026-11-30] low=2026-11-06@147.4000 | lows=[149.19000244140625, 149.8800048828125, 147.39999389648438] span=1.68% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.9351976082269547 wick_frac=0.06480239177304524 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=0.46103809245433514 wick_frac=0.5389619075456649 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.5915528524301266 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:RED:body=-2.4500:wick=2.1000; 2026-11-24:GREEN:body=+1.2100:wick=3.2200; 2026-11-25:GREEN:body=+5.8400:wick=2.4400; 2026-11-27:GREEN:body=+7.3600:wick=0.5100; 2026-11-30:RED:body=-2.8400:wick=3.3200 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=18.34 (current export asof; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.7 (current export; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 18338.0 | **NEUTRAL** |
| `B04_income` | 1898.0 | **GOOD** |
| `B05_profit_margin` | 10.35 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 187.2 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=187.2 vs prior_export=187.2 on finviz_2026-11-27) | **NEUTRAL** |
| `B09_analyst_recom` | 2.42 | **GOOD** |
| `B10_insider_transactions` | 7.21 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=7.21 vs prior=7.21 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 4.38 | **GOOD** |
| `B13_short_float` | 2.86 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=18.34 (this export) | prior_export=18.34 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.7 (this export) | prior_export=1.7 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CBRL  ·  score **+15**  ·  Restaurants
price=75.7300033569336  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=64.37 on 2026-11-30; prev RSI=66.86 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 66.86@2026-11-27 → 64.37@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 66.86@2026-11-27 → 64.37@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 66.86@2026-11-27 → 64.37@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=5.600 (G=1.4000 R=0.2500); 2026-11-27:GREEN:O=75.1900,C=76.5900,body=+1.4000,vol=370500.0; 2026-11-30:RED:O=75.9800,C=75.7300,body=-0.2500,vol=1051300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=0.352 (Gvol=370500 Rvol=1051300); 2026-11-27:GREEN:O=75.1900,C=76.5900,body=+1.4000,vol=370500.0; 2026-11-30:RED:O=75.9800,C=75.7300,body=-0.2500,vol=1051300.0 | **BAD** |
| `A07_rvol` | RVOL=1.548 on 2026-11-30: today_vol=1051300 / avg20=679104 (avg window 2026-10-30→2026-11-27, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.703 on 2026-11-30 (price=75.7300, mid=70.1535, upper=78.0892, lower=62.2178; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=75.7300 vs SMA50=63.9732 dist=+18.38% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-30: SMA20=70.1535 SMA50=63.9732 SMA80=60.2354 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-17@42.8700; S2[2026-10-01→2026-10-29] low=2026-10-01@51.6500; S3[2026-10-30→2026-11-30] low=2026-11-11@63.4800 | lows=[42.869998931884766, 51.650001525878906, 63.47999954223633] span=48.08% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.6451590220303348 wick_frac=0.35484097796966524 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=0.0825082840653862 wick_frac=0.9174917159346138 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=5.5999755859375 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:GREEN:body=+2.2200:wick=1.8000; 2026-11-24:GREEN:body=+0.1900:wick=1.9300; 2026-11-25:GREEN:body=+0.8300:wick=1.5200; 2026-11-27:GREEN:body=+1.4000:wick=0.7700; 2026-11-30:RED:body=-0.2500:wick=2.7800 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=469.95 (current export asof; earnings_date=12/2/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.77 (current export; earnings_date=12/2/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 3318.71 | **NEUTRAL** |
| `B04_income` | 31.68 | **GOOD** |
| `B05_profit_margin` | 0.95 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 54.14 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=54.14 vs prior_export=54.14 on finviz_2026-11-27) | **NEUTRAL** |
| `B09_analyst_recom` | 3.2 | **NEUTRAL** |
| `B10_insider_transactions` | -0.71 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.71 vs prior=-0.71 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.84 | **GOOD** |
| `B13_short_float` | 24.79 | **GOOD** |
| `B14_earnings_date` | 12/2/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=469.95 (this export) | prior_export=469.95 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.77 (this export) | prior_export=1.77 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### MAX  ·  score **+15**  ·  Internet Content & Information
price=13.59000015258789  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.25 on 2026-11-30; prev RSI=45.86 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 45.86@2026-11-27 → 52.25@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 45.86@2026-11-27 → 52.25@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 45.86@2026-11-27 → 52.25@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.9900 R=0.0000); 2026-11-27:GREEN:O=12.6400,C=13.0300,body=+0.3900,vol=435400.0; 2026-11-30:GREEN:O=12.9900,C=13.5900,body=+0.6000,vol=1231800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1667200 Rvol=0); 2026-11-27:GREEN:O=12.6400,C=13.0300,body=+0.3900,vol=435400.0; 2026-11-30:GREEN:O=12.9900,C=13.5900,body=+0.6000,vol=1231800.0 | **GOOD** |
| `A07_rvol` | RVOL=1.062 on 2026-11-30: today_vol=1231800 / avg20=1159510 (avg window 2026-10-30→2026-11-27, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.394 on 2026-11-30 (price=13.5900, mid=14.1685, upper=15.6372, lower=12.6998; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=13.5900 vs SMA50=12.1396 dist=+11.95% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=14.17_50=12.14_80=12.24 on 2026-11-30: SMA20=14.1685 SMA50=12.1396 SMA80=12.2393 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-29@9.0500; S2[2026-10-01→2026-10-29] low=2026-10-01@9.4400; S3[2026-10-30→2026-11-30] low=2026-11-27@12.5100 | lows=[9.050000190734863, 9.4399995803833, 12.510000228881836] span=38.23% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.5760868311354733 wick_frac=0.4239131688645267 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:RED:body=-0.0400:wick=0.3500; 2026-11-24:RED:body=-0.3200:wick=0.5600; 2026-11-25:RED:body=-0.5200:wick=0.4250; 2026-11-27:GREEN:body=+0.3900:wick=0.3900; 2026-11-30:GREEN:body=+0.6000:wick=0.3200 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=63.18 (current export asof; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=8.05 (current export; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1293.98 | **NEUTRAL** |
| `B04_income` | 108.06 | **GOOD** |
| `B05_profit_margin` | 8.35 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 16.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=16.0 vs prior_export=16.0 on finviz_2026-11-27) | **NEUTRAL** |
| `B09_analyst_recom` | 1.67 | **GOOD** |
| `B10_insider_transactions` | -24.4 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-24.4 vs prior=-24.4 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.16 | **GOOD** |
| `B13_short_float` | 12.58 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=63.18 (this export) | prior_export=63.18 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=8.05 (this export) | prior_export=8.05 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### GLOB  ·  score **+15**  ·  Information Technology Services
price=50.810001373291016  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=64.16 on 2026-11-30; prev RSI=66.05 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 66.05@2026-11-27 → 64.16@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 66.05@2026-11-27 → 64.16@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 66.05@2026-11-27 → 64.16@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=6.049 (G=1.2400 R=0.2050); 2026-11-27:GREEN:O=50.1600,C=51.4000,body=+1.2400,vol=649700.0; 2026-11-30:RED:O=51.0150,C=50.8100,body=-0.2050,vol=1356700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=0.479 (Gvol=649700 Rvol=1356700); 2026-11-27:GREEN:O=50.1600,C=51.4000,body=+1.2400,vol=649700.0; 2026-11-30:RED:O=51.0150,C=50.8100,body=-0.2050,vol=1356700.0 | **BAD** |
| `A07_rvol` | RVOL=0.975 on 2026-11-30: today_vol=1356700 / avg20=1391980 (avg window 2026-10-30→2026-11-27, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.670 on 2026-11-30 (price=50.8100, mid=46.5825, upper=52.8962, lower=40.2688; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=50.8100 vs SMA50=41.7534 dist=+21.69% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-30: SMA20=46.5825 SMA50=41.7534 SMA80=40.6241 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-01→2026-11-30 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-29@33.0000; S2[2026-10-01→2026-10-29] low=2026-10-08@34.6000; S3[2026-10-30→2026-11-30] low=2026-11-20@39.1200 | lows=[33.0, 34.599998474121094, 39.119998931884766] span=18.55% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.6108386325711451 wick_frac=0.38916136742885493 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=0.1459057920844499 wick_frac=0.8540942079155501 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=6.04884720593982 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:GREEN:body=+3.8500:wick=0.3800; 2026-11-24:GREEN:body=+3.8400:wick=1.7600; 2026-11-25:RED:body=-0.0400:wick=1.7400; 2026-11-27:GREEN:body=+1.2400:wick=0.7900; 2026-11-30:RED:body=-0.2050:wick=1.2000 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=0.07 (current export asof; earnings_date=11/19/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.06 (current export; earnings_date=11/19/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2445.11 | **NEUTRAL** |
| `B04_income` | 94.23 | **GOOD** |
| `B05_profit_margin` | 3.85 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 53.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=53.0 vs prior_export=53.0 on finviz_2026-11-27) | **NEUTRAL** |
| `B09_analyst_recom` | 2.2 | **GOOD** |
| `B10_insider_transactions` | 0.94 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.94 vs prior=0.94 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | -11.67 | **BAD** |
| `B13_short_float` | 23.0 | **GOOD** |
| `B14_earnings_date` | 11/19/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=0.07 (this export) | prior_export=0.07 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.06 (this export) | prior_export=0.06 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

### WTRG  ·  score **+14**  ·  Utilities - Regulated Water
price=46.040000915527344  pair=`2026-11-27→2026-11-30`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=60.94 on 2026-11-30; prev RSI=65.94 on 2026-11-27 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 65.94@2026-11-27 → 60.94@2026-11-30 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 65.94@2026-11-27 → 60.94@2026-11-30 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 65.94@2026-11-27 → 60.94@2026-11-30 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_body_sum/RED_body_sum=2.250 (G=0.8100 R=0.3600); 2026-11-27:GREEN:O=45.8300,C=46.6400,body=+0.8100,vol=2812000.0; 2026-11-30:RED:O=46.4000,C=46.0400,body=-0.3600,vol=3891500.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-27 + 2026-11-30; ratio=GREEN_vol/RED_vol=0.723 (Gvol=2812000 Rvol=3891500); 2026-11-27:GREEN:O=45.8300,C=46.6400,body=+0.8100,vol=2812000.0; 2026-11-30:RED:O=46.4000,C=46.0400,body=-0.3600,vol=3891500.0 | **BAD** |
| `A07_rvol` | RVOL=1.673 on 2026-11-30: today_vol=3891500 / avg20=2326485 (avg window 2026-10-30→2026-11-27, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.608 on 2026-11-30 (price=46.0400, mid=45.2540, upper=46.5466, lower=43.9614; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-30: price=46.0400 vs SMA50=42.4204 dist=+8.53% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-30: SMA20=45.2540 SMA50=42.4204 SMA80=41.7806 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-27→2026-11-30 (63 bars); S1[2026-08-27→2026-09-25] low=2026-09-25@39.2400; S2[2026-09-28→2026-10-29] low=2026-10-01@38.1900; S3[2026-10-30→2026-11-30] low=2026-10-30@42.5700 | lows=[39.2400016784668, 38.189998626708984, 42.56999969482422] span=11.47% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: GREEN body_frac=0.9204546439749269 wick_frac=0.07954535602507304 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-27+2026-11-30: RED body_frac=0.44444653756310754 wick_frac=0.5555534624368925 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.249989403636672 need>1.4; red_wick_gt_green=True 5d trail=2026-11-23:GREEN:body=+0.0900:wick=0.7400; 2026-11-24:GREEN:body=+0.9400:wick=0.2400; 2026-11-25:GREEN:body=+0.2400:wick=0.3800; 2026-11-27:GREEN:body=+0.8100:wick=0.0700; 2026-11-30:RED:body=-0.3600:wick=0.4500 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=13.7 (current export asof; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=12.84 (current export; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2599.98 | **NEUTRAL** |
| `B04_income` | 566.63 | **GOOD** |
| `B05_profit_margin` | 21.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 40.33 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=40.33 vs prior_export=40.33 on finviz_2026-11-27) | **NEUTRAL** |
| `B09_analyst_recom` | 3.14 | **NEUTRAL** |
| `B10_insider_transactions` | -0.43 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.43 vs prior=-0.43 on finviz_2026-11-27) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.84 | **GOOD** |
| `B13_short_float` | 2.72 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=13.7 (this export) | prior_export=13.7 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=12.84 (this export) | prior_export=12.84 (finviz_2026-11-27) | GOOD if latest beat (and better if both beat) | **GOOD** |

CSV: `data/ab_checklist/2026-11-30_ab_checklist.csv`
Columns: `val_*`, `flag_*`, `status_*`, `pair_day_a`, `pair_day_b`.