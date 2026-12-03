# A+B1 Feature Checklist — 2026-12-02

- Gate: Market Cap > $80M · ADV > 500,000 shares → **2,631** names
- Export: `finviz_2026-12-02.csv` · prior export for Δ: `2026-12-01`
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
| 1 | HLI | +18 | 18 | 0 | 2026-12-01→2026-12-02 | Capital Markets |
| 2 | DSGX | +17 | 17 | 0 | 2026-12-01→2026-12-02 | Software - Application |
| 3 | HONA | +17 | 17 | 0 | 2026-12-01→2026-12-02 | Aerospace & Defense |
| 4 | CHD | +16 | 17 | 1 | 2026-12-01→2026-12-02 | Household & Personal Products |
| 5 | BTSG | +16 | 17 | 1 | 2026-12-01→2026-12-02 | Health Information Services |
| 6 | RDN | +16 | 17 | 1 | 2026-12-01→2026-12-02 | Insurance - Specialty |
| 7 | ATAT | +16 | 16 | 0 | 2026-12-01→2026-12-02 | Lodging |
| 8 | HNGE | +16 | 17 | 1 | 2026-12-01→2026-12-02 | Health Information Services |
| 9 | FOXA | +16 | 16 | 0 | 2026-12-01→2026-12-02 | Entertainment |
| 10 | LFTO | +16 | 16 | 0 | 2026-12-01→2026-12-02 | Advertising Agencies |
| 11 | EVRG | +16 | 17 | 1 | 2026-12-01→2026-12-02 | Utilities - Regulated Electric |
| 12 | SEI | +15 | 16 | 1 | 2026-12-01→2026-12-02 | Oil & Gas Equipment & Services |
| 13 | FLYW | +15 | 16 | 1 | 2026-12-01→2026-12-02 | Software - Infrastructure |
| 14 | CNP | +15 | 16 | 1 | 2026-12-01→2026-12-02 | Utilities - Regulated Electric |
| 15 | JKHY | +15 | 16 | 1 | 2026-12-01→2026-12-02 | Information Technology Services |

## Full checklist — top 15

### HLI  ·  score **+18**  ·  Capital Markets
price=138.55999755859375  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=51.68 on 2026-12-02; prev RSI=45.42 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 45.42@2026-12-01 → 51.68@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 45.42@2026-12-01 → 51.68@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 45.42@2026-12-01 → 51.68@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=3.5800 R=0.0000); 2026-12-01:GREEN:O=134.5700,C=135.0700,body=+0.5000,vol=339800.0; 2026-12-02:GREEN:O=135.4800,C=138.5600,body=+3.0800,vol=447200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=99.000 (Gvol=787000 Rvol=0); 2026-12-01:GREEN:O=134.5700,C=135.0700,body=+0.5000,vol=339800.0; 2026-12-02:GREEN:O=135.4800,C=138.5600,body=+3.0800,vol=447200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.707 on 2026-12-02: today_vol=447200 / avg20=632951 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.175 on 2026-12-02 (price=138.5600, mid=140.6655, upper=152.6964, lower=128.6346; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=138.5600 vs SMA50=134.9902 dist=+2.64% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-02: SMA20=140.6655 SMA50=134.9902 SMA80=133.5181 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-31→2026-12-02 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-24@125.3400; S2[2026-09-30→2026-11-02] low=2026-10-07@121.8950; S3[2026-11-03→2026-12-02] low=2026-11-25@131.2000 | lows=[125.33999633789062, 121.8949966430664, 131.1999969482422] span=7.63% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.5638001924894567 wick_frac=0.4361998075105433 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-25:GREEN:body=+3.5100:wick=1.3650; 2026-11-27:RED:body=-0.2300:wick=2.5200; 2026-11-30:RED:body=-2.0400:wick=0.6650; 2026-12-01:GREEN:body=+0.5000:wick=1.3460; 2026-12-02:GREEN:body=+3.0800:wick=0.5150 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=13.76 (current export asof; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=10.56 (current export; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2555.72 | **NEUTRAL** |
| `B04_income` | 403.38 | **GOOD** |
| `B05_profit_margin` | 15.78 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 162.89 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=162.89 vs prior_export=162.89 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 2.09 | **GOOD** |
| `B10_insider_transactions` | 0.02 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.02 vs prior=0.02 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.5 | **GOOD** |
| `B13_short_float` | 3.81 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=13.76 (this export) | prior_export=13.76 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=10.56 (this export) | prior_export=10.56 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### DSGX  ·  score **+17**  ·  Software - Application
price=95.11000061035156  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=62.36 on 2026-12-02; prev RSI=55.93 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 55.93@2026-12-01 → 62.36@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 55.93@2026-12-01 → 62.36@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 55.93@2026-12-01 → 62.36@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=4.1200 R=0.0000); 2026-12-01:GREEN:O=90.4600,C=92.7500,body=+2.2900,vol=573700.0; 2026-12-02:GREEN:O=93.2800,C=95.1100,body=+1.8300,vol=601300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1175000 Rvol=0); 2026-12-01:GREEN:O=90.4600,C=92.7500,body=+2.2900,vol=573700.0; 2026-12-02:GREEN:O=93.2800,C=95.1100,body=+1.8300,vol=601300.0 | **GOOD** |
| `A07_rvol` | RVOL=1.664 on 2026-12-02: today_vol=601300 / avg20=361374 (avg window 2026-11-03→2026-12-01, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.488 on 2026-12-02 (price=95.1100, mid=93.0495, upper=97.2682, lower=88.8308; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=95.1100 vs SMA50=88.2397 dist=+7.79% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-02: SMA20=93.0495 SMA50=88.2397 SMA80=84.4311 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-31→2026-12-02 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-10@70.5500; S2[2026-09-30→2026-11-02] low=2026-10-07@78.3600; S3[2026-11-03→2026-12-02] low=2026-11-03@87.7100 | lows=[70.55000305175781, 78.36000061035156, 87.70999908447266] span=24.32% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.6928937504647075 wick_frac=0.30710624953529253 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-25:GREEN:body=+1.0400:wick=1.2800; 2026-11-27:RED:body=-0.3200:wick=1.1700; 2026-11-30:RED:body=-0.2100:wick=1.6300; 2026-12-01:GREEN:body=+2.2900:wick=0.7800; 2026-12-02:GREEN:body=+1.8300:wick=1.0300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=3.07 (current export asof; earnings_date=12/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.83 (current export; earnings_date=12/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 775.17 | **NEUTRAL** |
| `B04_income` | 188.01 | **GOOD** |
| `B05_profit_margin` | 24.25 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 102.62 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=102.62 vs prior_export=102.62 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.25 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 6.03 | **GOOD** |
| `B13_short_float` | 1.31 | **NEUTRAL** |
| `B14_earnings_date` | 12/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=3.07 (this export) | prior_export=3.07 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.83 (this export) | prior_export=0.83 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HONA  ·  score **+17**  ·  Aerospace & Defense
price=166.8000030517578  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.26 on 2026-12-02; prev RSI=59.40 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 59.40@2026-12-01 → 55.26@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 59.40@2026-12-01 → 55.26@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 59.40@2026-12-01 → 55.26@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=1.624 (G=7.0300 R=4.3300); 2026-12-01:GREEN:O=163.6200,C=170.6500,body=+7.0300,vol=3261400.0; 2026-12-02:RED:O=171.1300,C=166.8000,body=-4.3300,vol=3145700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=1.037 (Gvol=3261400 Rvol=3145700); 2026-12-01:GREEN:O=163.6200,C=170.6500,body=+7.0300,vol=3261400.0; 2026-12-02:RED:O=171.1300,C=166.8000,body=-4.3300,vol=3145700.0 | **GOOD** |
| `A07_rvol` | RVOL=1.024 on 2026-12-02: today_vol=3145700 / avg20=3070995 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.462 on 2026-12-02 (price=166.8000, mid=160.8165, upper=173.7806, lower=147.8524; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=166.8000 vs SMA50=160.0850 dist=+4.19% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=160.82_50=160.09_80=160.75 on 2026-12-02: SMA20=160.8165 SMA50=160.0850 SMA80=160.7484 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-02 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-10@149.1900; S2[2026-10-05→2026-11-02] low=2026-10-08@149.8800; S3[2026-11-03→2026-12-02] low=2026-11-06@147.4000 | lows=[149.19000244140625, 149.8800048828125, 147.39999389648438] span=1.68% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.9286647262289662 wick_frac=0.07133527377103373 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=0.46310225357031537 wick_frac=0.5368977464296847 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.623555613505256 need>1.4; red_wick_gt_green=True 5d trail=2026-11-25:GREEN:body=+5.8400:wick=2.4400; 2026-11-27:GREEN:body=+7.3600:wick=0.5100; 2026-11-30:RED:body=-2.8400:wick=3.3200; 2026-12-01:GREEN:body=+7.0300:wick=0.5400; 2026-12-02:RED:body=-4.3300:wick=5.0200 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=18.34 (current export asof; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.7 (current export; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 18338.0 | **NEUTRAL** |
| `B04_income` | 1898.0 | **GOOD** |
| `B05_profit_margin` | 10.35 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 187.2 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=187.2 vs prior_export=187.2 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 2.42 | **GOOD** |
| `B10_insider_transactions` | 7.21 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=7.21 vs prior=7.21 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 4.49 | **GOOD** |
| `B13_short_float` | 2.86 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=18.34 (this export) | prior_export=18.34 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.7 (this export) | prior_export=1.7 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CHD  ·  score **+16**  ·  Household & Personal Products
price=112.87000274658203  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.43 on 2026-12-02; prev RSI=54.13 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 54.13@2026-12-01 → 59.43@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 54.13@2026-12-01 → 59.43@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 54.13@2026-12-01 → 59.43@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=26.286 (G=1.8400 R=0.0700); 2026-12-01:RED:O=111.0000,C=110.9300,body=-0.0700,vol=2131500.0; 2026-12-02:GREEN:O=111.0300,C=112.8700,body=+1.8400,vol=2298300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=1.078 (Gvol=2298300 Rvol=2131500); 2026-12-01:RED:O=111.0000,C=110.9300,body=-0.0700,vol=2131500.0; 2026-12-02:GREEN:O=111.0300,C=112.8700,body=+1.8400,vol=2298300.0 | **GOOD** |
| `A07_rvol` | RVOL=1.159 on 2026-12-02: today_vol=2298300 / avg20=1983636 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.426 on 2026-12-02 (price=112.8700, mid=111.8225, upper=114.2831, lower=109.3619; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=112.8700 vs SMA50=105.3900 dist=+7.10% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-02: SMA20=111.8225 SMA50=105.3900 SMA80=102.7578 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-02 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-11@93.0400; S2[2026-10-05→2026-11-02] low=2026-10-05@94.3900; S3[2026-11-03→2026-12-02] low=2026-11-06@106.3900 | lows=[93.04000091552734, 94.38999938964844, 106.38999938964844] span=14.35% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.9892491201588226 wick_frac=0.010750879841177388 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=0.03999982561383929 wick_frac=0.9600001743861607 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=26.285885558583107 need>1.4; red_wick_gt_green=True 5d trail=2026-11-25:GREEN:body=+0.6300:wick=1.7000; 2026-11-27:GREEN:body=+0.2500:wick=1.1900; 2026-11-30:RED:body=-1.0700:wick=1.1800; 2026-12-01:RED:body=-0.0700:wick=1.6800; 2026-12-02:GREEN:body=+1.8400:wick=0.0200 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=2.26 (current export asof; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.45 (current export; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 6245.6 | **NEUTRAL** |
| `B04_income` | 774.8 | **GOOD** |
| `B05_profit_margin` | 12.41 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 113.82 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=113.82 vs prior_export=113.82 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 2.48 | **GOOD** |
| `B10_insider_transactions` | -30.38 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-30.38 vs prior=-30.38 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.28 | **GOOD** |
| `B13_short_float` | 4.81 | **NEUTRAL** |
| `B14_earnings_date` | 10/30/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=2.26 (this export) | prior_export=2.26 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.45 (this export) | prior_export=1.45 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### BTSG  ·  score **+16**  ·  Health Information Services
price=67.63999938964844  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=54.96 on 2026-12-02; prev RSI=50.90 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 50.90@2026-12-01 → 54.96@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 50.90@2026-12-01 → 54.96@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 50.90@2026-12-01 → 54.96@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=11.143 (G=1.5600 R=0.1400); 2026-12-01:RED:O=66.2200,C=66.0800,body=-0.1400,vol=2031800.0; 2026-12-02:GREEN:O=66.0800,C=67.6400,body=+1.5600,vol=2099900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=1.034 (Gvol=2099900 Rvol=2031800); 2026-12-01:RED:O=66.2200,C=66.0800,body=-0.1400,vol=2031800.0; 2026-12-02:GREEN:O=66.0800,C=67.6400,body=+1.5600,vol=2099900.0 | **GOOD** |
| `A07_rvol` | RVOL=0.897 on 2026-12-02: today_vol=2099900 / avg20=2340778 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.017 on 2026-12-02 (price=67.6400, mid=67.7468, upper=73.9118, lower=61.5817; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=67.6400 vs SMA50=63.7191 dist=+6.15% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-02: SMA20=67.7468 SMA50=63.7191 SMA80=62.0774 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-02 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-24@54.8700; S2[2026-10-05→2026-11-02] low=2026-10-26@58.0300; S3[2026-11-03→2026-12-02] low=2026-11-20@61.8500 | lows=[54.869998931884766, 58.029998779296875, 61.849998474121094] span=12.72% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.7572812657402743 wick_frac=0.24271873425972565 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=0.07543090159453116 wick_frac=0.9245690984054689 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=11.142888283378747 need>1.4; red_wick_gt_green=True 5d trail=2026-11-25:RED:body=-0.3300:wick=1.6600; 2026-11-27:RED:body=-0.3050:wick=1.0900; 2026-11-30:GREEN:body=+0.7800:wick=1.4200; 2026-12-01:RED:body=-0.1400:wick=1.7160; 2026-12-02:GREEN:body=+1.5600:wick=0.5000 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=14.21 (current export asof; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=8.71 (current export; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 15250.73 | **NEUTRAL** |
| `B04_income` | 338.85 | **GOOD** |
| `B05_profit_margin` | 2.22 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 83.44 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=83.44 vs prior_export=83.44 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.2 | **GOOD** |
| `B10_insider_transactions` | -49.63 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-49.63 vs prior=-49.63 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 4.03 | **GOOD** |
| `B13_short_float` | 6.66 | **NEUTRAL** |
| `B14_earnings_date` | 10/30/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=14.21 (this export) | prior_export=14.21 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=8.71 (this export) | prior_export=8.71 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### RDN  ·  score **+16**  ·  Insurance - Specialty
price=36.529998779296875  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.50 on 2026-12-02; prev RSI=49.54 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 49.54@2026-12-01 → 52.50@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 49.54@2026-12-01 → 52.50@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 49.54@2026-12-01 → 52.50@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=1.909 (G=0.4200 R=0.2200); 2026-12-01:GREEN:O=35.8100,C=36.2300,body=+0.4200,vol=1074000.0; 2026-12-02:RED:O=36.7500,C=36.5300,body=-0.2200,vol=698300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=1.538 (Gvol=1074000 Rvol=698300); 2026-12-01:GREEN:O=35.8100,C=36.2300,body=+0.4200,vol=1074000.0; 2026-12-02:RED:O=36.7500,C=36.5300,body=-0.2200,vol=698300.0 | **GOOD** |
| `A07_rvol` | RVOL=0.665 on 2026-12-02: today_vol=698300 / avg20=1050161 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.264 on 2026-12-02 (price=36.5300, mid=36.7295, upper=37.4845, lower=35.9745; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=36.5300 vs SMA50=35.1358 dist=+3.97% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=36.73_50=35.14_80=35.52 on 2026-12-02: SMA20=36.7295 SMA50=35.1358 SMA80=35.5209 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-02 (63 bars); S1[2026-09-03→2026-10-02] low=2026-10-01@30.5300; S2[2026-10-05→2026-11-02] low=2026-10-05@32.7100; S3[2026-11-03→2026-12-02] low=2026-11-06@35.4600 | lows=[30.530000686645508, 32.709999084472656, 35.459999084472656] span=16.15% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.6363610091610554 wick_frac=0.3636389908389446 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=0.431373135668018 wick_frac=0.568626864331982 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.9090719933416562 need>1.4; red_wick_gt_green=False 5d trail=2026-11-25:RED:body=-0.2100:wick=0.2100; 2026-11-27:RED:body=-0.0600:wick=0.3300; 2026-11-30:RED:body=-0.8800:wick=0.0300; 2026-12-01:GREEN:body=+0.4200:wick=0.2400; 2026-12-02:RED:body=-0.2200:wick=0.2900 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=18.91 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=4.72 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1965.92 | **NEUTRAL** |
| `B04_income` | 558.5 | **GOOD** |
| `B05_profit_margin` | 28.41 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 42.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=42.0 vs prior_export=42.0 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.62 | **GOOD** |
| `B10_insider_transactions` | 5.8 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.09999999999999964 (now=5.8 vs prior=5.7 on finviz_2026-12-01) | **GOOD** |
| `B12_institutional_transactions` | -4.27 | **BAD** |
| `B13_short_float` | 6.92 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=18.91 (this export) | prior_export=18.91 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=4.72 (this export) | prior_export=4.72 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### ATAT  ·  score **+16**  ·  Lodging
price=40.75  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=68.86 on 2026-12-02; prev RSI=69.91 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 69.91@2026-12-01 → 68.86@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 69.91@2026-12-01 → 68.86@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 69.91@2026-12-01 → 68.86@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.1050 R=0.0000); 2026-12-01:GREEN:O=40.3000,C=40.8900,body=+0.5900,vol=1202700.0; 2026-12-02:GREEN:O=40.2350,C=40.7500,body=+0.5150,vol=1914300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=99.000 (Gvol=3117000 Rvol=0); 2026-12-01:GREEN:O=40.3000,C=40.8900,body=+0.5900,vol=1202700.0; 2026-12-02:GREEN:O=40.2350,C=40.7500,body=+0.5150,vol=1914300.0 | **GOOD** |
| `A07_rvol` | RVOL=1.601 on 2026-12-02: today_vol=1914300 / avg20=1195734 (avg window 2026-11-03→2026-12-01, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.683 on 2026-12-02 (price=40.7500, mid=38.1630, upper=41.9533, lower=34.3727; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=40.7500 vs SMA50=34.8146 dist=+17.05% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-02: SMA20=38.1630 SMA50=34.8146 SMA80=34.4944 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-02 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-15@31.0800; S2[2026-10-05→2026-11-02] low=2026-10-28@30.0700; S3[2026-11-03→2026-12-02] low=2026-11-03@33.3300 | lows=[31.079999923706055, 30.06999969482422, 33.33000183105469] span=10.84% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.6218628932012531 wick_frac=0.3781371067987469 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-11-25:GREEN:body=+1.0500:wick=0.7900; 2026-11-27:GREEN:body=+0.7750:wick=1.0750; 2026-11-30:RED:body=-1.0900:wick=0.2000; 2026-12-01:GREEN:body=+0.5900:wick=0.3200; 2026-12-02:GREEN:body=+0.5150:wick=0.3500 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=12.36 (current export asof; earnings_date=11/10/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=6.35 (current export; earnings_date=11/10/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 1820.59 | **NEUTRAL** |
| `B04_income` | 281.67 | **GOOD** |
| `B05_profit_margin` | 15.47 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 49.04 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=49.04 vs prior_export=49.04 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.14 | **GOOD** |
| `B10_insider_transactions` | nan | **NEUTRAL** |
| `B11_insider_tx_delta` | n/a (now=nan, prior_export_date=2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.74 | **GOOD** |
| `B13_short_float` | 2.26 | **NEUTRAL** |
| `B14_earnings_date` | 11/10/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=12.36 (this export) | prior_export=12.36 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=6.35 (this export) | prior_export=6.35 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HNGE  ·  score **+16**  ·  Health Information Services
price=118.37999725341797  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=58.19 on 2026-12-02; prev RSI=45.53 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 45.53@2026-12-01 → 58.19@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 45.53@2026-12-01 → 58.19@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 45.53@2026-12-01 → 58.19@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=10.9800 R=0.0000); 2026-12-01:GREEN:O=107.9000,C=108.3900,body=+0.4900,vol=1555500.0; 2026-12-02:GREEN:O=107.8900,C=118.3800,body=+10.4900,vol=1475800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=99.000 (Gvol=3031300 Rvol=0); 2026-12-01:GREEN:O=107.9000,C=108.3900,body=+0.4900,vol=1555500.0; 2026-12-02:GREEN:O=107.8900,C=118.3800,body=+10.4900,vol=1475800.0 | **GOOD** |
| `A07_rvol` | RVOL=0.961 on 2026-12-02: today_vol=1475800 / avg20=1535210 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.318 on 2026-12-02 (price=118.3800, mid=114.7730, upper=126.1025, lower=103.4435; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=118.3800 vs SMA50=108.3938 dist=+9.21% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-02: SMA20=114.7730 SMA50=108.3938 SMA80=101.7204 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-02 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-11@86.2900; S2[2026-10-05→2026-11-02] low=2026-10-06@96.0201; S3[2026-11-03→2026-12-02] low=2026-11-25@103.0700 | lows=[86.29000091552734, 96.02010345458984, 103.06999969482422] span=19.45% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.5190915793724178 wick_frac=0.4809084206275822 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-25:GREEN:body=+2.6600:wick=5.0600; 2026-11-27:GREEN:body=+0.6100:wick=0.8150; 2026-11-30:RED:body=-3.4600:wick=3.2410; 2026-12-01:GREEN:body=+0.4900:wick=3.9700; 2026-12-02:GREEN:body=+10.4900:wick=0.8100 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=23.33 (current export asof; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=4.53 (current export; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 800.82 | **NEUTRAL** |
| `B04_income` | 165.6 | **GOOD** |
| `B05_profit_margin` | 20.68 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 136.62 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=136.62 vs prior_export=136.62 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.33 | **GOOD** |
| `B10_insider_transactions` | -17.58 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-17.58 vs prior=-17.58 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 8.08 | **GOOD** |
| `B13_short_float` | 9.24 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=23.33 (this export) | prior_export=23.33 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=4.53 (this export) | prior_export=4.53 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### FOXA  ·  score **+16**  ·  Entertainment
price=67.98999786376953  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=56.93 on 2026-12-02; prev RSI=57.14 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 57.14@2026-12-01 → 56.93@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 57.14@2026-12-01 → 56.93@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 57.14@2026-12-01 → 56.93@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=2.529 (G=1.2900 R=0.5100); 2026-12-01:GREEN:O=66.7600,C=68.0500,body=+1.2900,vol=5435200.0; 2026-12-02:RED:O=68.5000,C=67.9900,body=-0.5100,vol=5166500.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=1.052 (Gvol=5435200 Rvol=5166500); 2026-12-01:GREEN:O=66.7600,C=68.0500,body=+1.2900,vol=5435200.0; 2026-12-02:RED:O=68.5000,C=67.9900,body=-0.5100,vol=5166500.0 | **GOOD** |
| `A07_rvol` | RVOL=0.548 on 2026-12-02: today_vol=5166500 / avg20=9425134 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.413 on 2026-12-02 (price=67.9900, mid=66.5175, upper=70.0811, lower=62.9539; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=67.9900 vs SMA50=65.0226 dist=+4.56% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=66.52_50=65.02_80=65.61 on 2026-12-02: SMA20=66.5175 SMA50=65.0226 SMA80=65.6111 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-31→2026-12-02 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-29@61.8900; S2[2026-09-30→2026-11-02] low=2026-10-01@60.2600; S3[2026-11-03→2026-12-02] low=2026-11-03@62.1000 | lows=[61.88999938964844, 60.2599983215332, 62.099998474121094] span=3.05% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.6433928591813515 wick_frac=0.35660714081864847 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=0.2833340397575552 wick_frac=0.7166659602424448 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.52940296497973 need>1.4; red_wick_gt_green=True 5d trail=2026-11-25:RED:body=-0.0600:wick=2.0900; 2026-11-27:GREEN:body=+0.5850:wick=0.8450; 2026-11-30:GREEN:body=+1.5050:wick=1.2650; 2026-12-01:GREEN:body=+1.2900:wick=0.7150; 2026-12-02:RED:body=-0.5100:wick=1.2900 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=23.12 (current export asof; earnings_date=11/2/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=5.74 (current export; earnings_date=11/2/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 17959.0 | **NEUTRAL** |
| `B04_income` | 2029.0 | **GOOD** |
| `B05_profit_margin` | 11.3 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 81.72 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=81.72 vs prior_export=81.72 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.88 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 6.74 | **GOOD** |
| `B13_short_float` | 7.73 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=23.12 (this export) | prior_export=23.12 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=5.74 (this export) | prior_export=5.74 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### LFTO  ·  score **+16**  ·  Advertising Agencies
price=26.209999084472656  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=67.89 on 2026-12-02; prev RSI=61.97 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 61.97@2026-12-01 → 67.89@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 61.97@2026-12-01 → 67.89@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 61.97@2026-12-01 → 67.89@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=2.3600 R=0.0000); 2026-12-01:GREEN:O=23.2900,C=23.9700,body=+0.6800,vol=5256200.0; 2026-12-02:GREEN:O=24.5300,C=26.2100,body=+1.6800,vol=10110000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=99.000 (Gvol=15366200 Rvol=0); 2026-12-01:GREEN:O=23.2900,C=23.9700,body=+0.6800,vol=5256200.0; 2026-12-02:GREEN:O=24.5300,C=26.2100,body=+1.6800,vol=10110000.0 | **GOOD** |
| `A07_rvol` | RVOL=5.164 on 2026-12-02: today_vol=10110000 / avg20=1957636 (avg window 2026-11-03→2026-12-01, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.669 on 2026-12-02 (price=26.2100, mid=21.8980, upper=28.3397, lower=15.4563; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=26.2100 vs SMA50=18.3106 dist=+43.14% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=21.90_50=18.31_80=18.57 on 2026-12-02: SMA20=21.8980 SMA50=18.3106 SMA80=18.5664 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-02 (63 bars); S1[2026-09-03→2026-10-02] low=2026-10-01@15.1200; S2[2026-10-05→2026-11-02] low=2026-11-02@13.9550; S3[2026-11-03→2026-12-02] low=2026-11-03@13.9700 | lows=[15.119999885559082, 13.954999923706055, 13.970000267028809] span=8.35% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.5681806571908984 wick_frac=0.4318193428091016 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-11-25:GREEN:body=+1.3300:wick=0.7500; 2026-11-27:GREEN:body=+1.9700:wick=0.8900; 2026-11-30:GREEN:body=+0.6400:wick=2.0600; 2026-12-01:GREEN:body=+0.6800:wick=0.6800; 2026-12-02:GREEN:body=+1.6800:wick=0.9600 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=161.69 (current export asof; earnings_date=11/12/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=7.14 (current export; earnings_date=11/12/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 856.83 | **NEUTRAL** |
| `B04_income` | 134.31 | **GOOD** |
| `B05_profit_margin` | 15.68 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 31.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=31.0 vs prior_export=31.0 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.55 | **GOOD** |
| `B10_insider_transactions` | 1.92 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=1.92 vs prior=1.92 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.36 | **GOOD** |
| `B13_short_float` | 11.48 | **NEUTRAL** |
| `B14_earnings_date` | 11/12/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=161.69 (this export) | prior_export=161.69 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=7.14 (this export) | prior_export=7.14 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### EVRG  ·  score **+16**  ·  Utilities - Regulated Electric
price=88.18000030517578  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=61.38 on 2026-12-02; prev RSI=57.10 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 57.10@2026-12-01 → 61.38@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 57.10@2026-12-01 → 61.38@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 57.10@2026-12-01 → 61.38@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=20.249 (G=0.8100 R=0.0400); 2026-12-01:RED:O=87.4100,C=87.3700,body=-0.0400,vol=1770400.0; 2026-12-02:GREEN:O=87.3700,C=88.1800,body=+0.8100,vol=1810600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=1.023 (Gvol=1810600 Rvol=1770400); 2026-12-01:RED:O=87.4100,C=87.3700,body=-0.0400,vol=1770400.0; 2026-12-02:GREEN:O=87.3700,C=88.1800,body=+0.8100,vol=1810600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.739 on 2026-12-02: today_vol=1810600 / avg20=2450946 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.432 on 2026-12-02 (price=88.1800, mid=87.5090, upper=89.0634, lower=85.9546; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=88.1800 vs SMA50=83.9250 dist=+5.07% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-02: SMA20=87.5090 SMA50=83.9250 SMA80=83.1817 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-31→2026-12-02 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-25@77.1100; S2[2026-09-30→2026-11-02] low=2026-10-01@77.5100; S3[2026-11-03→2026-12-02] low=2026-11-04@83.2400 | lows=[77.11000061035156, 77.51000213623047, 83.23999786376953] span=7.95% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.547297227634984 wick_frac=0.45270277236501605 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=0.03389907218827789 wick_frac=0.9661009278117221 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=20.249475491131033 need>1.4; red_wick_gt_green=False 5d trail=2026-11-25:GREEN:body=+0.4800:wick=0.6700; 2026-11-27:RED:body=-0.4200:wick=0.2000; 2026-11-30:RED:body=-0.9600:wick=0.3400; 2026-12-01:RED:body=-0.0400:wick=1.1400; 2026-12-02:GREEN:body=+0.8100:wick=0.6700 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=10.69 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=8.68 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 6330.8 | **NEUTRAL** |
| `B04_income` | 1063.7 | **GOOD** |
| `B05_profit_margin` | 16.8 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 93.65 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=93.65 vs prior_export=93.65 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.83 | **GOOD** |
| `B10_insider_transactions` | -0.31 | **BAD** |
| `B11_insider_tx_delta` | delta=0.030000000000000027 (now=-0.31 vs prior=-0.34 on finviz_2026-12-01) | **GOOD** |
| `B12_institutional_transactions` | 2.66 | **GOOD** |
| `B13_short_float` | 6.7 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=10.69 (this export) | prior_export=10.69 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=8.68 (this export) | prior_export=8.68 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SEI  ·  score **+15**  ·  Oil & Gas Equipment & Services
price=74.2699966430664  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=61.15 on 2026-12-02; prev RSI=58.45 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 58.45@2026-12-01 → 61.15@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 58.45@2026-12-01 → 61.15@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 58.45@2026-12-01 → 61.15@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=7.9700 R=0.0000); 2026-12-01:GREEN:O=67.0100,C=71.0000,body=+3.9900,vol=3305500.0; 2026-12-02:GREEN:O=70.2900,C=74.2700,body=+3.9800,vol=2770000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=99.000 (Gvol=6075500 Rvol=0); 2026-12-01:GREEN:O=67.0100,C=71.0000,body=+3.9900,vol=3305500.0; 2026-12-02:GREEN:O=70.2900,C=74.2700,body=+3.9800,vol=2770000.0 | **GOOD** |
| `A07_rvol` | RVOL=0.958 on 2026-12-02: today_vol=2770000 / avg20=2890202 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=1.204 on 2026-12-02 (price=74.2700, mid=61.6435, upper=72.1333, lower=51.1537; 20d BB) | **BAD** |
| `A09_above_sma50` | above=True on 2026-12-02: price=74.2700 vs SMA50=66.3610 dist=+11.92% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=61.64_50=66.36_80=63.78 on 2026-12-02: SMA20=61.6435 SMA50=66.3610 SMA80=63.7820 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-02 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-03@50.7900; S2[2026-10-05→2026-11-02] low=2026-10-23@56.1410; S3[2026-11-03→2026-12-02] low=2026-11-05@50.2100 | lows=[50.790000915527344, 56.14099884033203, 50.209999084472656] span=11.81% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.6553006677150783 wick_frac=0.3446993322849216 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-11-25:GREEN:body=+6.0100:wick=1.7350; 2026-11-27:GREEN:body=+0.3300:wick=3.2500; 2026-11-30:GREEN:body=+1.2100:wick=1.6850; 2026-12-01:GREEN:body=+3.9900:wick=1.9050; 2026-12-02:GREEN:body=+3.9800:wick=2.3000 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=42.57 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=27.93 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 936.43 | **NEUTRAL** |
| `B04_income` | 72.21 | **GOOD** |
| `B05_profit_margin` | 7.71 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 107.29 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=107.29 vs prior_export=107.29 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.07 | **GOOD** |
| `B10_insider_transactions` | 0.15 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.15 vs prior=0.15 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 9.99 | **GOOD** |
| `B13_short_float` | 29.56 | **GOOD** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=42.57 (this export) | prior_export=42.57 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=27.93 (this export) | prior_export=27.93 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### FLYW  ·  score **+15**  ·  Software - Infrastructure
price=23.59000015258789  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=66.99 on 2026-12-02; prev RSI=66.99 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 66.99@2026-12-01 → 66.99@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 66.99@2026-12-01 → 66.99@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 66.99@2026-12-01 → 66.99@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=3.167 (G=0.3800 R=0.1200); 2026-12-01:GREEN:O=23.2100,C=23.5900,body=+0.3800,vol=4116900.0; 2026-12-02:RED:O=23.7100,C=23.5900,body=-0.1200,vol=2879400.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=1.430 (Gvol=4116900 Rvol=2879400); 2026-12-01:GREEN:O=23.2100,C=23.5900,body=+0.3800,vol=4116900.0; 2026-12-02:RED:O=23.7100,C=23.5900,body=-0.1200,vol=2879400.0 | **GOOD** |
| `A07_rvol` | RVOL=1.019 on 2026-12-02: today_vol=2879400 / avg20=2824655 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.792 on 2026-12-02 (price=23.5900, mid=22.2312, upper=23.9466, lower=20.5159; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=23.5900 vs SMA50=19.8419 dist=+18.89% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-02: SMA20=22.2312 SMA50=19.8419 SMA80=19.2744 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-31→2026-12-02 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-24@16.6700; S2[2026-09-30→2026-11-02] low=2026-10-01@17.2300; S3[2026-11-03→2026-12-02] low=2026-11-03@18.9850 | lows=[16.670000076293945, 17.229999542236328, 18.985000610351562] span=13.89% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.6333347108620256 wick_frac=0.36666528913797436 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=0.2033879675427537 wick_frac=0.7966120324572463 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.1667037543313095 need>1.4; red_wick_gt_green=False 5d trail=2026-11-25:GREEN:body=+1.1100:wick=0.8300; 2026-11-27:GREEN:body=+0.2400:wick=0.4500; 2026-11-30:RED:body=-0.2900:wick=0.5050; 2026-12-01:GREEN:body=+0.3800:wick=0.2200; 2026-12-02:RED:body=-0.1200:wick=0.4700 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=82.75 (current export asof; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=4.82 (current export; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 763.7 | **NEUTRAL** |
| `B04_income` | 78.95 | **GOOD** |
| `B05_profit_margin` | 10.34 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 23.5 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=23.5 vs prior_export=23.5 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.94 | **GOOD** |
| `B10_insider_transactions` | -15.36 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-15.36 vs prior=-15.36 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.13 | **GOOD** |
| `B13_short_float` | 10.23 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=82.75 (this export) | prior_export=82.75 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=4.82 (this export) | prior_export=4.82 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CNP  ·  score **+15**  ·  Utilities - Regulated Electric
price=41.43000030517578  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.55 on 2026-12-02; prev RSI=55.42 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 55.42@2026-12-01 → 59.55@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 55.42@2026-12-01 → 59.55@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 55.42@2026-12-01 → 59.55@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.0500 R=0.0000); 2026-12-01:GREEN:O=40.3000,C=40.8900,body=+0.5900,vol=7184800.0; 2026-12-02:GREEN:O=40.9700,C=41.4300,body=+0.4600,vol=6444100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=99.000 (Gvol=13628900 Rvol=0); 2026-12-01:GREEN:O=40.3000,C=40.8900,body=+0.5900,vol=7184800.0; 2026-12-02:GREEN:O=40.9700,C=41.4300,body=+0.4600,vol=6444100.0 | **GOOD** |
| `A07_rvol` | RVOL=0.767 on 2026-12-02: today_vol=6444100 / avg20=8399632 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.741 on 2026-12-02 (price=41.4300, mid=40.4305, upper=41.7789, lower=39.0821; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=41.4300 vs SMA50=39.7454 dist=+4.24% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-02: SMA20=40.4305 SMA50=39.7454 SMA80=39.7063 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-31→2026-12-02 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-29@36.3700; S2[2026-09-30→2026-11-02] low=2026-10-01@36.3900; S3[2026-11-03→2026-12-02] low=2026-11-19@38.9700 | lows=[36.369998931884766, 36.38999938964844, 38.970001220703125] span=7.15% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.7532684064621922 wick_frac=0.24673159353780783 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-25:GREEN:body=+0.2400:wick=0.2600; 2026-11-27:RED:body=-0.1800:wick=0.2400; 2026-11-30:RED:body=-0.0600:wick=0.3400; 2026-12-01:GREEN:body=+0.5900:wick=0.0900; 2026-12-02:GREEN:body=+0.4600:wick=0.2600 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=6.34 (current export asof; earnings_date=10/27/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.2 (current export; earnings_date=10/27/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 9823.0 | **NEUTRAL** |
| `B04_income` | 1155.0 | **GOOD** |
| `B05_profit_margin` | 11.76 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 44.32 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=44.32 vs prior_export=44.32 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 2.13 | **GOOD** |
| `B10_insider_transactions` | 0.06 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.06 vs prior=0.06 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | -1.65 | **BAD** |
| `B13_short_float` | 7.1 | **NEUTRAL** |
| `B14_earnings_date` | 10/27/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=6.34 (this export) | prior_export=6.34 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.2 (this export) | prior_export=0.2 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

### JKHY  ·  score **+15**  ·  Information Technology Services
price=180.72000122070312  pair=`2026-12-01→2026-12-02`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=61.68 on 2026-12-02; prev RSI=56.45 on 2026-12-01 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 56.45@2026-12-01 → 61.68@2026-12-02 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 56.45@2026-12-01 → 61.68@2026-12-02 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 56.45@2026-12-01 → 61.68@2026-12-02 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_body_sum/RED_body_sum=5.206 (G=3.5400 R=0.6800); 2026-12-01:RED:O=176.6400,C=175.9600,body=-0.6800,vol=523800.0; 2026-12-02:GREEN:O=177.1800,C=180.7200,body=+3.5400,vol=681200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-01 + 2026-12-02; ratio=GREEN_vol/RED_vol=1.300 (Gvol=681200 Rvol=523800); 2026-12-01:RED:O=176.6400,C=175.9600,body=-0.6800,vol=523800.0; 2026-12-02:GREEN:O=177.1800,C=180.7200,body=+3.5400,vol=681200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.812 on 2026-12-02: today_vol=681200 / avg20=838815 (avg window 2026-11-03→2026-12-01, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.608 on 2026-12-02 (price=180.7200, mid=176.3500, upper=183.5351, lower=169.1649; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-02: price=180.7200 vs SMA50=161.9618 dist=+11.58% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-02: SMA20=176.3500 SMA50=161.9618 SMA80=161.8001 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-01→2026-12-02 (63 bars); S1[2026-09-01→2026-09-30] low=2026-09-30@142.7500; S2[2026-10-01→2026-11-02] low=2026-10-02@141.7400; S3[2026-11-03→2026-12-02] low=2026-11-03@159.0200 | lows=[142.75, 141.74000549316406, 159.02000427246094] span=12.19% rising_lows=False flatish(≤12%)=False | **NEUTRAL** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: GREEN body_frac=0.8194479275206188 wick_frac=0.18055207247938118 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-01+2026-12-02: RED body_frac=0.14498817359278768 wick_frac=0.8550118264072123 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=5.205950991831972 need>1.4; red_wick_gt_green=True 5d trail=2026-11-25:GREEN:body=+3.5700:wick=1.8500; 2026-11-27:RED:body=-0.0400:wick=2.4300; 2026-11-30:RED:body=-3.2400:wick=1.6100; 2026-12-01:RED:body=-0.6800:wick=4.0100; 2026-12-02:GREEN:body=+3.5400:wick=0.7800 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=10.27 (current export asof; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.34 (current export; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2570.86 | **NEUTRAL** |
| `B04_income` | 519.2 | **GOOD** |
| `B05_profit_margin` | 20.2 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 198.63 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=198.63 vs prior_export=198.63 on finviz_2026-12-01) | **NEUTRAL** |
| `B09_analyst_recom` | 1.96 | **GOOD** |
| `B10_insider_transactions` | -0.21 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.21 vs prior=-0.21 on finviz_2026-12-01) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.14 | **GOOD** |
| `B13_short_float` | 6.05 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=10.27 (this export) | prior_export=10.27 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.34 (this export) | prior_export=2.34 (finviz_2026-12-01) | GOOD if latest beat (and better if both beat) | **GOOD** |

CSV: `data/ab_checklist/2026-12-02_ab_checklist.csv`
Columns: `val_*`, `flag_*`, `status_*`, `pair_day_a`, `pair_day_b`.