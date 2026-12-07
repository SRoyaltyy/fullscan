# A+B1 Feature Checklist — 2026-12-04

- Gate: Market Cap > $80M · ADV > 500,000 shares → **2,630** names
- Export: `finviz_2026-12-04.csv` · prior export for Δ: `2026-12-03`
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
| 1 | LUV | +17 | 17 | 0 | 2026-12-03→2026-12-04 | Airlines |
| 2 | LIN | +16 | 17 | 1 | 2026-12-03→2026-12-04 | Specialty Chemicals |
| 3 | BTSG | +16 | 17 | 1 | 2026-12-03→2026-12-04 | Health Information Services |
| 4 | EVER | +16 | 18 | 2 | 2026-12-03→2026-12-04 | Internet Content & Information |
| 5 | HRI | +16 | 16 | 0 | 2026-12-03→2026-12-04 | Rental & Leasing Services |
| 6 | HLI | +16 | 16 | 0 | 2026-12-03→2026-12-04 | Capital Markets |
| 7 | WAY | +16 | 17 | 1 | 2026-12-03→2026-12-04 | Health Information Services |
| 8 | BOBS | +15 | 16 | 1 | 2026-12-03→2026-12-04 | Specialty Retail |
| 9 | LFST | +15 | 16 | 1 | 2026-12-03→2026-12-04 | Medical Care Facilities |
| 10 | CHYM | +15 | 16 | 1 | 2026-12-03→2026-12-04 | Software - Application |
| 11 | V | +15 | 16 | 1 | 2026-12-03→2026-12-04 | Credit Services |
| 12 | KNSA | +15 | 17 | 2 | 2026-12-03→2026-12-04 | Drug Manufacturers - Specialty & Gen |
| 13 | PACS | +15 | 16 | 1 | 2026-12-03→2026-12-04 | Medical Care Facilities |
| 14 | KDP | +15 | 17 | 2 | 2026-12-03→2026-12-04 | Beverages - Non-Alcoholic |
| 15 | CXT | +15 | 16 | 1 | 2026-12-03→2026-12-04 | Business Equipment & Supplies |

## Full checklist — top 15

### LUV  ·  score **+17**  ·  Airlines
price=47.22999954223633  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.45 on 2026-12-04; prev RSI=59.08 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 59.08@2026-12-03 → 59.45@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 59.08@2026-12-03 → 59.45@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 59.08@2026-12-03 → 59.45@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=6.643 (G=0.9300 R=0.1400); 2026-12-03:GREEN:O=46.2000,C=47.1300,body=+0.9300,vol=3559600.0; 2026-12-04:RED:O=47.3700,C=47.2300,body=-0.1400,vol=3453000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=1.031 (Gvol=3559600 Rvol=3453000); 2026-12-03:GREEN:O=46.2000,C=47.1300,body=+0.9300,vol=3559600.0; 2026-12-04:RED:O=47.3700,C=47.2300,body=-0.1400,vol=3453000.0 | **GOOD** |
| `A07_rvol` | RVOL=0.756 on 2026-12-04: today_vol=3453000 / avg20=4566813 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.686 on 2026-12-04 (price=47.2300, mid=46.0165, upper=47.7854, lower=44.2476; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=47.2300 vs SMA50=43.5938 dist=+8.34% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=46.0165 SMA50=43.5938 SMA80=42.4014 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-08→2026-12-04 (63 bars); S1[2026-09-08→2026-10-06] low=2026-09-09@37.7500; S2[2026-10-07→2026-11-04] low=2026-10-20@38.5000; S3[2026-11-05→2026-12-04] low=2026-11-05@43.6703 | lows=[37.75, 38.5, 43.6702995300293] span=15.68% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.7881356480134484 wick_frac=0.21186435198655157 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.12499957425213129 wick_frac=0.8750004257478687 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=6.642888283378746 need>1.4; red_wick_gt_green=True 5d trail=2026-11-30:RED:body=-0.4900:wick=0.3000; 2026-12-01:RED:body=-0.0300:wick=1.4800; 2026-12-02:GREEN:body=+0.0400:wick=0.7800; 2026-12-03:GREEN:body=+0.9300:wick=0.2500; 2026-12-04:RED:body=-0.1400:wick=0.9800 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=15.63 (current export asof; earnings_date=10/21/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.07 (current export; earnings_date=10/21/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 31545.0 | **NEUTRAL** |
| `B04_income` | 1054.0 | **GOOD** |
| `B05_profit_margin` | 3.34 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 51.27 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=51.27 vs prior_export=51.27 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 2.43 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.03 | **GOOD** |
| `B13_short_float` | 4.05 | **NEUTRAL** |
| `B14_earnings_date` | 10/21/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=15.63 (this export) | prior_export=15.63 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.07 (this export) | prior_export=2.07 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### LIN  ·  score **+16**  ·  Specialty Chemicals
price=528.9199829101562  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.54 on 2026-12-04; prev RSI=59.04 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 59.04@2026-12-03 → 59.54@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 59.04@2026-12-03 → 59.54@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 59.04@2026-12-03 → 59.54@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=10.436 (G=10.5400 R=1.0100); 2026-12-03:GREEN:O=517.6000,C=528.1400,body=+10.5400,vol=1915100.0; 2026-12-04:RED:O=529.9300,C=528.9200,body=-1.0100,vol=1885100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=1.016 (Gvol=1915100 Rvol=1885100); 2026-12-03:GREEN:O=517.6000,C=528.1400,body=+10.5400,vol=1915100.0; 2026-12-04:RED:O=529.9300,C=528.9200,body=-1.0100,vol=1885100.0 | **GOOD** |
| `A07_rvol` | RVOL=0.845 on 2026-12-04: today_vol=1885100 / avg20=2230286 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.527 on 2026-12-04 (price=528.9200, mid=521.0795, upper=535.9648, lower=506.1942; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=528.9200 vs SMA50=505.8022 dist=+4.57% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=521.0795 SMA50=505.8022 SMA80=494.3941 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-08→2026-12-04 (63 bars); S1[2026-09-08→2026-10-06] low=2026-09-18@454.1900; S2[2026-10-07→2026-11-04] low=2026-10-09@479.0000; S3[2026-11-05→2026-12-04] low=2026-11-20@500.2600 | lows=[454.19000244140625, 479.0, 500.260009765625] span=10.14% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.847269854820746 wick_frac=0.15273014517925393 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.19274806937439576 wick_frac=0.8072519306256042 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=10.43558133913464 need>1.4; red_wick_gt_green=True 5d trail=2026-11-30:RED:body=-2.1000:wick=3.9000; 2026-12-01:RED:body=-5.2200:wick=5.3400; 2026-12-02:DOJI:body=+0.0000:wick=5.9900; 2026-12-03:GREEN:body=+10.5400:wick=1.9000; 2026-12-04:RED:body=-1.0100:wick=4.2300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=1.59 (current export asof; earnings_date=10/29/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.64 (current export; earnings_date=10/29/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 36238.0 | **NEUTRAL** |
| `B04_income` | 7007.0 | **GOOD** |
| `B05_profit_margin` | 19.34 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 558.37 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=558.37 vs prior_export=558.37 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 1.76 | **GOOD** |
| `B10_insider_transactions` | -3.03 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-3.03 vs prior=-3.03 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.17 | **GOOD** |
| `B13_short_float` | 1.63 | **NEUTRAL** |
| `B14_earnings_date` | 10/29/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=1.59 (this export) | prior_export=1.59 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.64 (this export) | prior_export=2.64 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### BTSG  ·  score **+16**  ·  Health Information Services
price=69.87999725341797  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=60.19 on 2026-12-04; prev RSI=54.16 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 54.16@2026-12-03 → 60.19@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 54.16@2026-12-03 → 60.19@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 54.16@2026-12-03 → 60.19@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=34.857 (G=2.4400 R=0.0700); 2026-12-03:RED:O=67.4500,C=67.3800,body=-0.0700,vol=1722600.0; 2026-12-04:GREEN:O=67.4400,C=69.8800,body=+2.4400,vol=2467900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=1.433 (Gvol=2467900 Rvol=1722600); 2026-12-03:RED:O=67.4500,C=67.3800,body=-0.0700,vol=1722600.0; 2026-12-04:GREEN:O=67.4400,C=69.8800,body=+2.4400,vol=2467900.0 | **GOOD** |
| `A07_rvol` | RVOL=1.137 on 2026-12-04: today_vol=2467900 / avg20=2169614 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.336 on 2026-12-04 (price=69.8800, mid=67.8267, upper=73.9366, lower=61.7169; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=69.8800 vs SMA50=64.2283 dist=+8.80% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=67.8267 SMA50=64.2283 SMA80=62.3236 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-08→2026-12-04 (63 bars); S1[2026-09-08→2026-10-06] low=2026-09-24@54.8700; S2[2026-10-07→2026-11-04] low=2026-10-26@58.0300; S3[2026-11-05→2026-12-04] low=2026-11-20@61.8500 | lows=[54.869998931884766, 58.029998779296875, 61.849998474121094] span=12.72% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.8921368436908966 wick_frac=0.10786315630910338 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.024079721593802 wick_frac=0.975920278406198 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=34.85722070844687 need>1.4; red_wick_gt_green=True 5d trail=2026-11-30:GREEN:body=+0.7800:wick=1.4200; 2026-12-01:RED:body=-0.1400:wick=1.7160; 2026-12-02:GREEN:body=+1.5600:wick=0.5000; 2026-12-03:RED:body=-0.0700:wick=2.8370; 2026-12-04:GREEN:body=+2.4400:wick=0.2950 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=14.21 (current export asof; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=8.71 (current export; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 15250.73 | **NEUTRAL** |
| `B04_income` | 338.85 | **GOOD** |
| `B05_profit_margin` | 2.22 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 83.44 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=83.44 vs prior_export=83.44 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 1.2 | **GOOD** |
| `B10_insider_transactions` | -49.63 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-49.63 vs prior=-49.63 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 4.03 | **GOOD** |
| `B13_short_float` | 6.66 | **NEUTRAL** |
| `B14_earnings_date` | 10/30/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=14.21 (this export) | prior_export=14.21 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=8.71 (this export) | prior_export=8.71 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### EVER  ·  score **+16**  ·  Internet Content & Information
price=28.809999465942383  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.07 on 2026-12-04; prev RSI=58.31 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 58.31@2026-12-03 → 59.07@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 58.31@2026-12-03 → 59.07@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 58.31@2026-12-03 → 59.07@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=1.692 (G=0.6600 R=0.3900); 2026-12-03:GREEN:O=27.9800,C=28.6400,body=+0.6600,vol=363800.0; 2026-12-04:RED:O=29.2000,C=28.8100,body=-0.3900,vol=690800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=0.527 (Gvol=363800 Rvol=690800); 2026-12-03:GREEN:O=27.9800,C=28.6400,body=+0.6600,vol=363800.0; 2026-12-04:RED:O=29.2000,C=28.8100,body=-0.3900,vol=690800.0 | **BAD** |
| `A07_rvol` | RVOL=1.147 on 2026-12-04: today_vol=690800 / avg20=602204 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.442 on 2026-12-04 (price=28.8100, mid=28.3170, upper=29.4324, lower=27.2016; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=28.8100 vs SMA50=24.4946 dist=+17.62% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=28.3170 SMA50=24.4946 SMA80=24.3094 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-08→2026-12-04 (63 bars); S1[2026-09-08→2026-10-06] low=2026-09-23@17.3800; S2[2026-10-07→2026-11-04] low=2026-10-14@19.0218; S3[2026-11-05→2026-12-04] low=2026-11-25@26.7630 | lows=[17.3799991607666, 19.021799087524414, 26.76300048828125] span=53.99% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.5593217599327579 wick_frac=0.4406782400672421 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.2191017677257448 wick_frac=0.7808982322742551 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.6923016730815315 need>1.4; red_wick_gt_green=True 5d trail=2026-11-30:GREEN:body=+1.5900:wick=0.7050; 2026-12-01:RED:body=-0.5600:wick=0.5350; 2026-12-02:GREEN:body=+0.2100:wick=0.4950; 2026-12-03:GREEN:body=+0.6600:wick=0.5200; 2026-12-04:RED:body=-0.3900:wick=1.3900 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=0.51 (current export asof; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=6.32 (current export; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 799.34 | **NEUTRAL** |
| `B04_income` | 113.77 | **GOOD** |
| `B05_profit_margin` | 14.23 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 32.33 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=32.33 vs prior_export=32.33 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 1.62 | **GOOD** |
| `B10_insider_transactions` | -1.61 | **BAD** |
| `B11_insider_tx_delta` | delta=0.010000000000000009 (now=-1.61 vs prior=-1.62 on finviz_2026-12-03) | **GOOD** |
| `B12_institutional_transactions` | 11.27 | **GOOD** |
| `B13_short_float` | 23.25 | **GOOD** |
| `B14_earnings_date` | 11/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=0.51 (this export) | prior_export=0.51 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=6.32 (this export) | prior_export=6.32 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HRI  ·  score **+16**  ·  Rental & Leasing Services
price=152.6699981689453  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=51.94 on 2026-12-04; prev RSI=55.36 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 55.36@2026-12-03 → 51.94@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 55.36@2026-12-03 → 51.94@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 55.36@2026-12-03 → 51.94@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=2.816 (G=6.7300 R=2.3900); 2026-12-03:GREEN:O=150.6300,C=157.3600,body=+6.7300,vol=437200.0; 2026-12-04:RED:O=155.0600,C=152.6700,body=-2.3900,vol=257700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=1.697 (Gvol=437200 Rvol=257700); 2026-12-03:GREEN:O=150.6300,C=157.3600,body=+6.7300,vol=437200.0; 2026-12-04:RED:O=155.0600,C=152.6700,body=-2.3900,vol=257700.0 | **GOOD** |
| `A07_rvol` | RVOL=0.640 on 2026-12-04: today_vol=257700 / avg20=402349 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.029 on 2026-12-04 (price=152.6700, mid=153.3240, upper=175.8945, lower=130.7535; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=152.6700 vs SMA50=144.0652 dist=+5.97% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=153.32_50=144.07_80=146.10 on 2026-12-04: SMA20=153.3240 SMA50=144.0652 SMA80=146.0951 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-08→2026-12-04 (63 bars); S1[2026-09-08→2026-10-06] low=2026-10-01@120.3900; S2[2026-10-07→2026-11-04] low=2026-10-16@120.4100; S3[2026-11-05→2026-12-04] low=2026-11-25@124.3200 | lows=[120.38999938964844, 120.41000366210938, 124.31999969482422] span=3.26% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.7744526854758844 wick_frac=0.22554731452411556 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.32965508822737066 wick_frac=0.6703449117726293 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.8158985130657403 need>1.4; red_wick_gt_green=False 5d trail=2026-11-30:GREEN:body=+0.8800:wick=8.5700; 2026-12-01:GREEN:body=+1.9800:wick=5.4700; 2026-12-02:GREEN:body=+0.1200:wick=6.1700; 2026-12-03:GREEN:body=+6.7300:wick=1.9600; 2026-12-04:RED:body=-2.3900:wick=4.8600 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=33.82 (current export asof; earnings_date=10/27/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.3 (current export; earnings_date=10/27/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 4916.0 | **NEUTRAL** |
| `B04_income` | 123.0 | **GOOD** |
| `B05_profit_margin` | 2.5 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 205.09 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=205.09 vs prior_export=205.09 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 1.85 | **GOOD** |
| `B10_insider_transactions` | 0.43 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.43 vs prior=0.43 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 7.96 | **GOOD** |
| `B13_short_float` | 9.15 | **NEUTRAL** |
| `B14_earnings_date` | 10/27/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=33.82 (this export) | prior_export=33.82 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.3 (this export) | prior_export=1.3 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HLI  ·  score **+16**  ·  Capital Markets
price=140.1300048828125  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=54.35 on 2026-12-04; prev RSI=52.58 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 52.58@2026-12-03 → 54.35@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 52.58@2026-12-03 → 54.35@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 52.58@2026-12-03 → 54.35@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=4.4300 R=0.0000); 2026-12-03:GREEN:O=135.1000,C=139.0900,body=+3.9900,vol=558800.0; 2026-12-04:GREEN:O=139.6900,C=140.1300,body=+0.4400,vol=399600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=99.000 (Gvol=958400 Rvol=0); 2026-12-03:GREEN:O=135.1000,C=139.0900,body=+3.9900,vol=558800.0; 2026-12-04:GREEN:O=139.6900,C=140.1300,body=+0.4400,vol=399600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.724 on 2026-12-04: today_vol=399600 / avg20=552291 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.059 on 2026-12-04 (price=140.1300, mid=139.5625, upper=149.2262, lower=129.8988; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=140.1300 vs SMA50=135.3114 dist=+3.56% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=139.5625 SMA50=135.3114 SMA80=133.8011 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-04 (63 bars); S1[2026-09-02→2026-10-01] low=2026-10-01@123.6900; S2[2026-10-02→2026-11-04] low=2026-10-07@121.8950; S3[2026-11-05→2026-12-04] low=2026-11-25@131.2000 | lows=[123.69000244140625, 121.8949966430664, 131.1999969482422] span=7.63% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.5204367684155228 wick_frac=0.4795632315844772 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-11-30:RED:body=-2.0400:wick=0.6650; 2026-12-01:GREEN:body=+0.5000:wick=1.3460; 2026-12-02:GREEN:body=+3.0800:wick=0.5150; 2026-12-03:GREEN:body=+3.9900:wick=0.8300; 2026-12-04:GREEN:body=+0.4400:wick=1.6250 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=13.76 (current export asof; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=10.56 (current export; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2555.72 | **NEUTRAL** |
| `B04_income` | 403.38 | **GOOD** |
| `B05_profit_margin` | 15.78 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 162.89 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=162.89 vs prior_export=162.89 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 2.09 | **GOOD** |
| `B10_insider_transactions` | 0.02 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.02 vs prior=0.02 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.5 | **GOOD** |
| `B13_short_float` | 3.81 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=13.76 (this export) | prior_export=13.76 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=10.56 (this export) | prior_export=10.56 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### WAY  ·  score **+16**  ·  Health Information Services
price=28.139999389648438  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=53.72 on 2026-12-04; prev RSI=45.41 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 45.41@2026-12-03 → 53.72@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 45.41@2026-12-03 → 53.72@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 45.41@2026-12-03 → 53.72@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=3.500 (G=1.0500 R=0.3000); 2026-12-03:RED:O=27.2400,C=26.9400,body=-0.3000,vol=1030700.0; 2026-12-04:GREEN:O=27.0900,C=28.1400,body=+1.0500,vol=1806200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=1.752 (Gvol=1806200 Rvol=1030700); 2026-12-03:RED:O=27.2400,C=26.9400,body=-0.3000,vol=1030700.0; 2026-12-04:GREEN:O=27.0900,C=28.1400,body=+1.0500,vol=1806200.0 | **GOOD** |
| `A07_rvol` | RVOL=1.275 on 2026-12-04: today_vol=1806200 / avg20=1417123 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.242 on 2026-12-04 (price=28.1400, mid=27.7430, upper=29.3812, lower=26.1048; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=28.1400 vs SMA50=27.4555 dist=+2.49% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=27.7430 SMA50=27.4555 SMA80=26.5757 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-08→2026-12-04 (63 bars); S1[2026-09-08→2026-10-06] low=2026-09-10@22.9550; S2[2026-10-07→2026-11-04] low=2026-11-03@24.1000; S3[2026-11-05→2026-12-04] low=2026-11-24@26.0100 | lows=[22.954999923706055, 24.100000381469727, 26.010000228881836] span=13.31% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.648148104541612 wick_frac=0.35185189545838796 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.33333262690761434 wick_frac=0.6666673730923857 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.5000063578449447 need>1.4; red_wick_gt_green=False 5d trail=2026-11-30:RED:body=-0.5000:wick=0.8200; 2026-12-01:RED:body=-0.2600:wick=0.7000; 2026-12-02:GREEN:body=+0.0500:wick=0.7350; 2026-12-03:RED:body=-0.3000:wick=0.6000; 2026-12-04:GREEN:body=+1.0500:wick=0.5700 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=8.06 (current export asof; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.68 (current export; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1262.71 | **NEUTRAL** |
| `B04_income` | 135.16 | **GOOD** |
| `B05_profit_margin` | 10.7 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 34.82 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=34.82 vs prior_export=34.82 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 1.24 | **GOOD** |
| `B10_insider_transactions` | -0.67 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.67 vs prior=-0.67 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.99 | **GOOD** |
| `B13_short_float` | 10.86 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=8.06 (this export) | prior_export=8.06 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.68 (this export) | prior_export=0.68 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### BOBS  ·  score **+15**  ·  Specialty Retail
price=20.850000381469727  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=61.87 on 2026-12-04; prev RSI=60.13 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 60.13@2026-12-03 → 61.87@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 60.13@2026-12-03 → 61.87@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 60.13@2026-12-03 → 61.87@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=8.625 (G=0.6900 R=0.0800); 2026-12-03:GREEN:O=19.8900,C=20.5800,body=+0.6900,vol=526800.0; 2026-12-04:RED:O=20.9300,C=20.8500,body=-0.0800,vol=768600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=0.685 (Gvol=526800 Rvol=768600); 2026-12-03:GREEN:O=19.8900,C=20.5800,body=+0.6900,vol=526800.0; 2026-12-04:RED:O=20.9300,C=20.8500,body=-0.0800,vol=768600.0 | **BAD** |
| `A07_rvol` | RVOL=0.644 on 2026-12-04: today_vol=768600 / avg20=1192573 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.343 on 2026-12-04 (price=20.8500, mid=20.4855, upper=21.5486, lower=19.4224; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=20.8500 vs SMA50=17.3572 dist=+20.12% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=20.4855 SMA50=17.3572 SMA80=17.2101 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-04 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-28@13.0200; S2[2026-10-02→2026-11-04] low=2026-10-12@13.7600; S3[2026-11-05→2026-12-04] low=2026-11-05@18.1000 | lows=[13.020000457763672, 13.760000228881836, 18.100000381469727] span=39.02% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.6388894285194558 wick_frac=0.36111057148054415 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.1012658533464353 wick_frac=0.8987341466535647 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=8.625014901175405 need>1.4; red_wick_gt_green=True 5d trail=2026-11-30:RED:body=-0.9100:wick=0.2300; 2026-12-01:RED:body=-0.0600:wick=0.9900; 2026-12-02:GREEN:body=+0.1900:wick=0.7200; 2026-12-03:GREEN:body=+0.6900:wick=0.3900; 2026-12-04:RED:body=-0.0800:wick=0.7100 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=5.66 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.15 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 2526.93 | **NEUTRAL** |
| `B04_income` | 142.99 | **GOOD** |
| `B05_profit_margin` | 5.66 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 23.38 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=23.38 vs prior_export=23.38 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 1.38 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.13 | **GOOD** |
| `B13_short_float` | 22.25 | **GOOD** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=5.66 (this export) | prior_export=5.66 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.15 (this export) | prior_export=2.15 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### LFST  ·  score **+15**  ·  Medical Care Facilities
price=14.430000305175781  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.96 on 2026-12-04; prev RSI=50.58 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 50.58@2026-12-03 → 55.96@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 50.58@2026-12-03 → 55.96@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 50.58@2026-12-03 → 55.96@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.9700 R=0.0000); 2026-12-03:GREEN:O=12.6300,C=13.7800,body=+1.1500,vol=13242700.0; 2026-12-04:GREEN:O=13.6100,C=14.4300,body=+0.8200,vol=8912500.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=99.000 (Gvol=22155200 Rvol=0); 2026-12-03:GREEN:O=12.6300,C=13.7800,body=+1.1500,vol=13242700.0; 2026-12-04:GREEN:O=13.6100,C=14.4300,body=+0.8200,vol=8912500.0 | **GOOD** |
| `A07_rvol` | RVOL=0.732 on 2026-12-04: today_vol=8912500 / avg20=12171221 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.381 on 2026-12-04 (price=14.4300, mid=14.0875, upper=14.9873, lower=13.1877; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=14.4300 vs SMA50=13.1623 dist=+9.63% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=14.0875 SMA50=13.1623 SMA80=12.9391 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-08→2026-12-04 (63 bars); S1[2026-09-08→2026-10-06] low=2026-10-02@11.4700; S2[2026-10-07→2026-11-04] low=2026-10-16@11.6800; S3[2026-11-05→2026-12-04] low=2026-12-02@11.6950 | lows=[11.470000267028809, 11.680000305175781, 11.694999694824219] span=1.96% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.8962803607398938 wick_frac=0.10371963926010619 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-30:RED:body=-0.1600:wick=0.3450; 2026-12-01:RED:body=-0.1350:wick=0.2500; 2026-12-02:RED:body=-1.0400:wick=1.4540; 2026-12-03:GREEN:body=+1.1500:wick=0.1700; 2026-12-04:GREEN:body=+0.8200:wick=0.0700 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=62.6 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=5.62 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 1676.89 | **NEUTRAL** |
| `B04_income` | 71.91 | **GOOD** |
| `B05_profit_margin` | 4.29 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 17.33 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=17.33 vs prior_export=17.33 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 1.3 | **GOOD** |
| `B10_insider_transactions` | -37.79 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-37.79 vs prior=-37.79 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 12.33 | **GOOD** |
| `B13_short_float` | 5.5 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=62.6 (this export) | prior_export=62.6 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=5.62 (this export) | prior_export=5.62 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CHYM  ·  score **+15**  ·  Software - Application
price=35.2400016784668  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=66.93 on 2026-12-04; prev RSI=69.05 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 69.05@2026-12-03 → 66.93@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 69.05@2026-12-03 → 66.93@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 69.05@2026-12-03 → 66.93@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=1.929 (G=1.0900 R=0.5650); 2026-12-03:GREEN:O=34.4200,C=35.5100,body=+1.0900,vol=9909000.0; 2026-12-04:RED:O=35.8050,C=35.2400,body=-0.5650,vol=7134700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=1.389 (Gvol=9909000 Rvol=7134700); 2026-12-03:GREEN:O=34.4200,C=35.5100,body=+1.0900,vol=9909000.0; 2026-12-04:RED:O=35.8050,C=35.2400,body=-0.5650,vol=7134700.0 | **GOOD** |
| `A07_rvol` | RVOL=0.816 on 2026-12-04: today_vol=7134700 / avg20=8746075 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.783 on 2026-12-04 (price=35.2400, mid=33.0905, upper=35.8356, lower=30.3454; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=35.2400 vs SMA50=30.3481 dist=+16.12% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=33.09_50=30.35_80=31.13 on 2026-12-04: SMA20=33.0905 SMA50=30.3481 SMA80=31.1297 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-04 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-28@25.9200; S2[2026-10-02→2026-11-04] low=2026-10-02@26.9100; S3[2026-11-05→2026-12-04] low=2026-11-06@29.0400 | lows=[25.920000076293945, 26.90999984741211, 29.040000915527344] span=12.04% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.7032262510367367 wick_frac=0.2967737489632632 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.43798312071586143 wick_frac=0.5620168792841386 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.929208499031132 need>1.4; red_wick_gt_green=False 5d trail=2026-11-30:RED:body=-0.1700:wick=0.5800; 2026-12-01:GREEN:body=+0.2500:wick=0.8300; 2026-12-02:GREEN:body=+0.3400:wick=0.5200; 2026-12-03:GREEN:body=+1.0900:wick=0.4600; 2026-12-04:RED:body=-0.5650:wick=0.7250 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=13.64 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.88 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2346.41 | **NEUTRAL** |
| `B04_income` | 80.25 | **GOOD** |
| `B05_profit_margin` | 3.42 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 42.6 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.10000000000000142 (now=42.6 vs prior_export=42.5 on finviz_2026-12-03) | **GOOD** |
| `B09_analyst_recom` | 1.21 | **GOOD** |
| `B10_insider_transactions` | -16.56 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-16.56 vs prior=-16.56 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 12.6 | **GOOD** |
| `B13_short_float` | 11.27 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=13.64 (this export) | prior_export=13.64 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.88 (this export) | prior_export=1.88 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### V  ·  score **+15**  ·  Credit Services
price=430.9700012207031  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=60.48 on 2026-12-04; prev RSI=60.10 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 60.10@2026-12-03 → 60.48@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 60.10@2026-12-03 → 60.48@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 60.10@2026-12-03 → 60.48@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=1.573 (G=6.3400 R=4.0300); 2026-12-03:GREEN:O=423.9900,C=430.3300,body=+6.3400,vol=5586400.0; 2026-12-04:RED:O=435.0000,C=430.9700,body=-4.0300,vol=4900900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=1.140 (Gvol=5586400 Rvol=4900900); 2026-12-03:GREEN:O=423.9900,C=430.3300,body=+6.3400,vol=5586400.0; 2026-12-04:RED:O=435.0000,C=430.9700,body=-4.0300,vol=4900900.0 | **GOOD** |
| `A07_rvol` | RVOL=0.677 on 2026-12-04: today_vol=4900900 / avg20=7240872 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.534 on 2026-12-04 (price=430.9700, mid=421.5130, upper=439.2320, lower=403.7939; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=430.9700 vs SMA50=404.7732 dist=+6.47% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=421.5130 SMA50=404.7732 SMA80=392.3108 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-08→2026-12-04 (63 bars); S1[2026-09-08→2026-10-06] low=2026-10-02@356.7500; S2[2026-10-07→2026-11-04] low=2026-10-07@369.7200; S3[2026-11-05→2026-12-04] low=2026-11-19@400.7400 | lows=[356.75, 369.7200012207031, 400.739990234375] span=12.33% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.7875753934104928 wick_frac=0.2124246065895073 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.6277243536418993 wick_frac=0.3722756463581007 | **BAD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.573200560372572 need>1.4; red_wick_gt_green=False 5d trail=2026-11-30:RED:body=-2.2500:wick=2.9400; 2026-12-01:RED:body=-4.2700:wick=1.0100; 2026-12-02:GREEN:body=+4.7800:wick=2.3500; 2026-12-03:GREEN:body=+6.3400:wick=1.7100; 2026-12-04:RED:body=-4.0300:wick=2.3900 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=1.2 (current export asof; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.4 (current export; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 45903.0 | **NEUTRAL** |
| `B04_income` | 23313.0 | **GOOD** |
| `B05_profit_margin` | 50.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 460.92 | **NEUTRAL** |
| `B08_target_price_delta` | delta=2.25 (now=460.92 vs prior_export=458.67 on finviz_2026-12-03) | **GOOD** |
| `B09_analyst_recom` | 1.42 | **GOOD** |
| `B10_insider_transactions` | nan | **NEUTRAL** |
| `B11_insider_tx_delta` | n/a (now=nan, prior_export_date=2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.08 | **GOOD** |
| `B13_short_float` | 1.27 | **NEUTRAL** |
| `B14_earnings_date` | 10/27/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=1.2 (this export) | prior_export=1.2 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.4 (this export) | prior_export=0.4 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### KNSA  ·  score **+15**  ·  Drug Manufacturers - Specialty & Generic
price=108.90499877929688  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=69.55 on 2026-12-04; prev RSI=65.65 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 65.65@2026-12-03 → 69.55@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 65.65@2026-12-03 → 69.55@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 65.65@2026-12-03 → 69.55@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=104.623 (G=4.1850 R=0.0400); 2026-12-03:RED:O=105.1400,C=105.1000,body=-0.0400,vol=487200.0; 2026-12-04:GREEN:O=104.7200,C=108.9050,body=+4.1850,vol=1016400.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=2.086 (Gvol=1016400 Rvol=487200); 2026-12-03:RED:O=105.1400,C=105.1000,body=-0.0400,vol=487200.0; 2026-12-04:GREEN:O=104.7200,C=108.9050,body=+4.1850,vol=1016400.0 | **GOOD** |
| `A07_rvol` | RVOL=1.829 on 2026-12-04: today_vol=1016400 / avg20=555585 (avg window 2026-11-05→2026-12-03, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=1.118 on 2026-12-04 (price=108.9050, mid=98.7558, upper=107.8320, lower=89.6795; 20d BB) | **BAD** |
| `A09_above_sma50` | above=True on 2026-12-04: price=108.9050 vs SMA50=88.4073 dist=+23.19% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=98.7558 SMA50=88.4073 SMA80=84.6141 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-04 (63 bars); S1[2026-09-02→2026-10-01] low=2026-10-01@73.1400; S2[2026-10-02→2026-11-04] low=2026-10-26@70.6700; S3[2026-11-05→2026-12-04] low=2026-11-05@87.3000 | lows=[73.13999938964844, 70.66999816894531, 87.30000305175781] span=23.53% rising_lows=False flatish(≤12%)=False | **NEUTRAL** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.6136360331173909 wick_frac=0.3863639668826091 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.015414603742076606 wick_frac=0.9845853962579234 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=104.62254434484073 need>1.4; red_wick_gt_green=True 5d trail=2026-11-30:RED:body=-1.5800:wick=2.9600; 2026-12-01:RED:body=-0.8000:wick=1.9100; 2026-12-02:GREEN:body=+3.2200:wick=0.8390; 2026-12-03:RED:body=-0.0400:wick=2.5550; 2026-12-04:GREEN:body=+4.1850:wick=2.6350 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=50.94 (current export asof; earnings_date=10/27/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=9.71 (current export; earnings_date=10/27/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 945.96 | **NEUTRAL** |
| `B04_income` | 109.57 | **GOOD** |
| `B05_profit_margin` | 11.58 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 111.57 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=111.57 vs prior_export=111.57 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 1.0 | **GOOD** |
| `B10_insider_transactions` | -2.5 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-2.5 vs prior=-2.5 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.27 | **GOOD** |
| `B13_short_float` | 8.9 | **NEUTRAL** |
| `B14_earnings_date` | 10/27/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=50.94 (this export) | prior_export=50.94 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=9.71 (this export) | prior_export=9.71 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### PACS  ·  score **+15**  ·  Medical Care Facilities
price=49.790000915527344  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=60.14 on 2026-12-04; prev RSI=52.08 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 52.08@2026-12-03 → 60.14@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 52.08@2026-12-03 → 60.14@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 52.08@2026-12-03 → 60.14@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=4.3700 R=0.0000); 2026-12-03:GREEN:O=45.0300,C=46.9300,body=+1.9000,vol=842300.0; 2026-12-04:GREEN:O=47.3200,C=49.7900,body=+2.4700,vol=769600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1611900 Rvol=0); 2026-12-03:GREEN:O=45.0300,C=46.9300,body=+1.9000,vol=842300.0; 2026-12-04:GREEN:O=47.3200,C=49.7900,body=+2.4700,vol=769600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.944 on 2026-12-04: today_vol=769600 / avg20=815338 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.663 on 2026-12-04 (price=49.7900, mid=46.9295, upper=51.2458, lower=42.6132; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=49.7900 vs SMA50=46.1208 dist=+7.96% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=46.9295 SMA50=46.1208 SMA80=45.0735 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-08→2026-12-04 (63 bars); S1[2026-09-08→2026-10-06] low=2026-10-01@40.5500; S2[2026-10-07→2026-11-04] low=2026-10-07@42.4300; S3[2026-11-05→2026-12-04] low=2026-11-19@41.3400 | lows=[40.54999923706055, 42.43000030517578, 41.34000015258789] span=4.64% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.947931351587156 wick_frac=0.052068648412844004 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-30:RED:body=-1.0000:wick=0.8650; 2026-12-01:RED:body=-1.1100:wick=0.4500; 2026-12-02:GREEN:body=+0.6300:wick=0.4400; 2026-12-03:GREEN:body=+1.9000:wick=0.0750; 2026-12-04:GREEN:body=+2.4700:wick=0.1750 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=8.81 (current export asof; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.69 (current export; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 5705.05 | **NEUTRAL** |
| `B04_income` | 277.58 | **GOOD** |
| `B05_profit_margin` | 4.87 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 62.5 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=62.5 vs prior_export=62.5 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 1.0 | **GOOD** |
| `B10_insider_transactions` | -2.24 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-2.24 vs prior=-2.24 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 2.4 | **GOOD** |
| `B13_short_float` | 9.61 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=8.81 (this export) | prior_export=8.81 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.69 (this export) | prior_export=2.69 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### KDP  ·  score **+15**  ·  Beverages - Non-Alcoholic
price=35.15999984741211  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=50.49 on 2026-12-04; prev RSI=49.41 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 49.41@2026-12-03 → 50.49@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 49.41@2026-12-03 → 50.49@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 49.41@2026-12-03 → 50.49@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=3.182 (G=0.3500 R=0.1100); 2026-12-03:GREEN:O=34.6400,C=34.9900,body=+0.3500,vol=20694000.0; 2026-12-04:RED:O=35.2700,C=35.1600,body=-0.1100,vol=13718800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=1.508 (Gvol=20694000 Rvol=13718800); 2026-12-03:GREEN:O=34.6400,C=34.9900,body=+0.3500,vol=20694000.0; 2026-12-04:RED:O=35.2700,C=35.1600,body=-0.1100,vol=13718800.0 | **GOOD** |
| `A07_rvol` | RVOL=0.628 on 2026-12-04: today_vol=13718800 / avg20=21828128 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.202 on 2026-12-04 (price=35.1600, mid=35.5945, upper=37.7449, lower=33.4441; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=35.1600 vs SMA50=34.3046 dist=+2.49% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=35.5945 SMA50=34.3046 SMA80=33.3195 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-08→2026-12-04 (63 bars); S1[2026-09-08→2026-10-06] low=2026-09-30@30.0600; S2[2026-10-07→2026-11-04] low=2026-10-07@30.5050; S3[2026-11-05→2026-12-04] low=2026-11-30@33.4900 | lows=[30.059999465942383, 30.5049991607666, 33.4900016784668] span=11.41% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.4430403584845529 wick_frac=0.5569596415154471 | **BAD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.11956562301750195 wick_frac=0.880434376982498 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.1818213344430575 need>1.4; red_wick_gt_green=True 5d trail=2026-11-30:RED:body=-1.3900:wick=0.6800; 2026-12-01:GREEN:body=+0.1000:wick=0.3200; 2026-12-02:GREEN:body=+0.3900:wick=0.2900; 2026-12-03:GREEN:body=+0.3500:wick=0.4400; 2026-12-04:RED:body=-0.1100:wick=0.8100 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=6.74 (current export asof; earnings_date=11/3/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.23 (current export; earnings_date=11/3/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 23128.0 | **NEUTRAL** |
| `B04_income` | 1493.0 | **GOOD** |
| `B05_profit_margin` | 6.46 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 38.84 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.010000000000005116 (now=38.84 vs prior_export=38.83 on finviz_2026-12-03) | **GOOD** |
| `B09_analyst_recom` | 1.92 | **GOOD** |
| `B10_insider_transactions` | -0.04 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.04 vs prior=-0.04 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.5 | **GOOD** |
| `B13_short_float` | 5.24 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=6.74 (this export) | prior_export=6.74 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.23 (this export) | prior_export=0.23 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CXT  ·  score **+15**  ·  Business Equipment & Supplies
price=57.16999816894531  pair=`2026-12-03→2026-12-04`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.16 on 2026-12-04; prev RSI=57.17 on 2026-12-03 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 57.17@2026-12-03 → 55.16@2026-12-04 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 57.17@2026-12-03 → 55.16@2026-12-04 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 57.17@2026-12-03 → 55.16@2026-12-04 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_body_sum/RED_body_sum=6.179 (G=1.7300 R=0.2800); 2026-12-03:GREEN:O=56.0900,C=57.8200,body=+1.7300,vol=805100.0; 2026-12-04:RED:O=57.4500,C=57.1700,body=-0.2800,vol=534200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-03 + 2026-12-04; ratio=GREEN_vol/RED_vol=1.507 (Gvol=805100 Rvol=534200); 2026-12-03:GREEN:O=56.0900,C=57.8200,body=+1.7300,vol=805100.0; 2026-12-04:RED:O=57.4500,C=57.1700,body=-0.2800,vol=534200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.808 on 2026-12-04: today_vol=534200 / avg20=660810 (avg window 2026-11-05→2026-12-03, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.344 on 2026-12-04 (price=57.1700, mid=55.5990, upper=60.1692, lower=51.0288; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-04: price=57.1700 vs SMA50=54.2340 dist=+5.41% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-04: SMA20=55.5990 SMA50=54.2340 SMA80=52.4810 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-02→2026-12-04 (63 bars); S1[2026-09-02→2026-10-01] low=2026-09-18@44.8400; S2[2026-10-02→2026-11-04] low=2026-10-08@47.3100; S3[2026-11-05→2026-12-04] low=2026-11-25@49.5200 | lows=[44.84000015258789, 47.310001373291016, 49.52000045776367] span=10.44% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: GREEN body_frac=0.5290517737173228 wick_frac=0.4709482262826772 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-03+2026-12-04: RED body_frac=0.12785514592532596 wick_frac=0.872144854074674 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=6.178512554324873 need>1.4; red_wick_gt_green=False 5d trail=2026-11-30:GREEN:body=+0.5100:wick=2.2100; 2026-12-01:RED:body=-1.6900:wick=0.5400; 2026-12-02:GREEN:body=+0.9200:wick=1.2800; 2026-12-03:GREEN:body=+1.7300:wick=1.5400; 2026-12-04:RED:body=-0.2800:wick=1.9100 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=6.14 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.42 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1854.9 | **NEUTRAL** |
| `B04_income` | 128.2 | **GOOD** |
| `B05_profit_margin` | 6.91 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 72.71 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=72.71 vs prior_export=72.71 on finviz_2026-12-03) | **NEUTRAL** |
| `B09_analyst_recom` | 1.38 | **GOOD** |
| `B10_insider_transactions` | 0.35 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.35 vs prior=0.35 on finviz_2026-12-03) | **NEUTRAL** |
| `B12_institutional_transactions` | -3.1 | **BAD** |
| `B13_short_float` | 15.84 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=6.14 (this export) | prior_export=6.14 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.42 (this export) | prior_export=0.42 (finviz_2026-12-03) | GOOD if latest beat (and better if both beat) | **GOOD** |

CSV: `data/ab_checklist/2026-12-04_ab_checklist.csv`
Columns: `val_*`, `flag_*`, `status_*`, `pair_day_a`, `pair_day_b`.