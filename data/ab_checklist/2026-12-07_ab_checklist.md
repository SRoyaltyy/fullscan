# A+B1 Feature Checklist — 2026-12-07

- Gate: Market Cap > $80M · ADV > 500,000 shares → **2,634** names
- Export: `finviz_2026-12-07.csv` · prior export for Δ: `2026-12-04`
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
| 1 | CBRL | +17 | 18 | 1 | 2026-11-16→2026-11-17 | Restaurants |
| 2 | CL | +17 | 18 | 1 | 2026-11-16→2026-11-17 | Household & Personal Products |
| 3 | SLDE | +16 | 17 | 1 | 2026-11-16→2026-11-17 | Insurance - Property & Casualty |
| 4 | AES | +15 | 15 | 0 | 2026-11-16→2026-11-17 | Utilities - Diversified |
| 5 | POWW | +15 | 17 | 2 | 2026-11-16→2026-11-17 | Aerospace & Defense |
| 6 | TRP | +14 | 14 | 0 | 2026-11-16→2026-11-17 | Oil & Gas Midstream |
| 7 | SO | +14 | 15 | 1 | 2026-11-16→2026-11-17 | Utilities - Regulated Electric |
| 8 | ELV | +14 | 16 | 2 | 2026-11-16→2026-11-17 | Healthcare Plans |
| 9 | RHP | +14 | 15 | 1 | 2026-11-16→2026-11-17 | REIT - Hotel & Motel |
| 10 | REYN | +14 | 15 | 1 | 2026-11-16→2026-11-17 | Packaging & Containers |
| 11 | PRVA | +14 | 16 | 2 | 2026-11-16→2026-11-17 | Health Information Services |
| 12 | DRH | +14 | 16 | 2 | 2026-11-16→2026-11-17 | REIT - Hotel & Motel |
| 13 | PBH | +14 | 15 | 1 | 2026-11-16→2026-11-17 | Drug Manufacturers - Specialty & Gen |
| 14 | SEZL | +14 | 15 | 1 | 2026-11-16→2026-11-17 | Credit Services |
| 15 | WEN | +13 | 14 | 1 | 2026-11-16→2026-11-17 | Restaurants |

## Full checklist — top 15

### CBRL  ·  score **+17**  ·  Restaurants
price=69.56999969482422  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.63 on 2026-11-17; prev RSI=56.57 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 56.57@2026-11-16 → 59.63@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 56.57@2026-11-16 → 59.63@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 56.57@2026-11-16 → 59.63@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=5.643 (G=1.5800 R=0.2800); 2026-11-16:RED:O=68.2600,C=67.9800,body=-0.2800,vol=454700.0; 2026-11-17:GREEN:O=67.9900,C=69.5700,body=+1.5800,vol=712700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=1.567 (Gvol=712700 Rvol=454700); 2026-11-16:RED:O=68.2600,C=67.9800,body=-0.2800,vol=454700.0; 2026-11-17:GREEN:O=67.9900,C=69.5700,body=+1.5800,vol=712700.0 | **GOOD** |
| `A07_rvol` | RVOL=1.054 on 2026-11-17: today_vol=712700 / avg20=675960 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.377 on 2026-11-17 (price=69.5700, mid=67.9875, upper=72.1807, lower=63.7943; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=69.5700 vs SMA50=59.6402 dist=+16.65% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-17: SMA20=67.9875 SMA50=59.6402 SMA80=58.4516 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-20→2026-11-17 (63 bars); S1[2026-08-20→2026-09-18] low=2026-09-17@42.8700; S2[2026-09-21→2026-10-19] low=2026-09-21@44.1700; S3[2026-10-20→2026-11-17] low=2026-11-11@63.4800 | lows=[42.869998931884766, 44.16999816894531, 63.47999954223633] span=48.08% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.5984856804323324 wick_frac=0.40151431956766753 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.10937462747061488 wick_frac=0.8906253725293851 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=5.642888283378746 need>1.4; red_wick_gt_green=True 5d trail=2026-11-11:GREEN:body=+1.7900:wick=1.2400; 2026-11-12:RED:body=-1.1600:wick=2.3400; 2026-11-13:GREEN:body=+1.2400:wick=0.8600; 2026-11-16:RED:body=-0.2800:wick=2.2800; 2026-11-17:GREEN:body=+1.5800:wick=1.0600 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=1864.71 (current export asof; earnings_date=12/2/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.28 (current export; earnings_date=12/2/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 3348.5 | **NEUTRAL** |
| `B04_income` | 68.35 | **GOOD** |
| `B05_profit_margin` | 2.04 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 67.86 | **NEUTRAL** |
| `B08_target_price_delta` | delta=1.8599999999999994 (now=67.86 vs prior_export=66.0 on finviz_2026-12-04) | **GOOD** |
| `B09_analyst_recom` | 3.2 | **NEUTRAL** |
| `B10_insider_transactions` | -0.71 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.71 vs prior=-0.71 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.51 | **GOOD** |
| `B13_short_float` | 24.7 | **GOOD** |
| `B14_earnings_date` | 12/2/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=1864.71 (this export) | prior_export=1864.71 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.28 (this export) | prior_export=1.28 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CL  ·  score **+17**  ·  Household & Personal Products
price=99.61000061035156  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=62.49 on 2026-11-17; prev RSI=67.92 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 67.92@2026-11-16 → 62.49@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 67.92@2026-11-16 → 62.49@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 67.92@2026-11-16 → 62.49@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=2.538 (G=0.9900 R=0.3900); 2026-11-16:GREEN:O=100.0000,C=100.9900,body=+0.9900,vol=8810200.0; 2026-11-17:RED:O=100.0000,C=99.6100,body=-0.3900,vol=5050900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=1.744 (Gvol=8810200 Rvol=5050900); 2026-11-16:GREEN:O=100.0000,C=100.9900,body=+0.9900,vol=8810200.0; 2026-11-17:RED:O=100.0000,C=99.6100,body=-0.3900,vol=5050900.0 | **GOOD** |
| `A07_rvol` | RVOL=0.973 on 2026-11-17: today_vol=5050900 / avg20=5191430 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.572 on 2026-11-17 (price=99.6100, mid=96.4750, upper=101.9569, lower=90.9931; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=99.6100 vs SMA50=91.4298 dist=+8.95% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-17: SMA20=96.4750 SMA50=91.4298 SMA80=91.4127 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-20→2026-11-17 (63 bars); S1[2026-08-20→2026-09-18] low=2026-09-11@86.3800; S2[2026-09-21→2026-10-19] low=2026-10-02@83.9900; S3[2026-10-20→2026-11-17] low=2026-10-28@90.4700 | lows=[86.37999725341797, 83.98999786376953, 90.47000122070312] span=7.72% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.5469608834935087 wick_frac=0.4530391165064913 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.24840730283842688 wick_frac=0.7515926971615731 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.5384600336476386 need>1.4; red_wick_gt_green=True 5d trail=2026-11-11:GREEN:body=+1.1500:wick=0.1200; 2026-11-12:RED:body=-1.0000:wick=0.4300; 2026-11-13:GREEN:body=+1.1700:wick=0.5300; 2026-11-16:GREEN:body=+0.9900:wick=0.8200; 2026-11-17:RED:body=-0.3900:wick=1.1800 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=4.71 (current export asof; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.61 (current export; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 21284.0 | **NEUTRAL** |
| `B04_income` | 2053.0 | **GOOD** |
| `B05_profit_margin` | 9.65 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 102.79 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.1600000000000108 (now=102.79 vs prior_export=102.63 on finviz_2026-12-04) | **GOOD** |
| `B09_analyst_recom` | 1.96 | **GOOD** |
| `B10_insider_transactions` | -21.26 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-21.26 vs prior=-21.26 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.08 | **GOOD** |
| `B13_short_float` | 2.57 | **NEUTRAL** |
| `B14_earnings_date` | 10/30/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=4.71 (this export) | prior_export=4.71 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.61 (this export) | prior_export=0.61 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SLDE  ·  score **+16**  ·  Insurance - Property & Casualty
price=26.579999923706055  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.53 on 2026-11-17; prev RSI=47.20 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 47.20@2026-11-16 → 52.53@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 47.20@2026-11-16 → 52.53@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 47.20@2026-11-16 → 52.53@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=4.500 (G=0.5400 R=0.1200); 2026-11-16:RED:O=26.1600,C=26.0400,body=-0.1200,vol=857600.0; 2026-11-17:GREEN:O=26.0400,C=26.5800,body=+0.5400,vol=1380500.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=1.610 (Gvol=1380500 Rvol=857600); 2026-11-16:RED:O=26.1600,C=26.0400,body=-0.1200,vol=857600.0; 2026-11-17:GREEN:O=26.0400,C=26.5800,body=+0.5400,vol=1380500.0 | **GOOD** |
| `A07_rvol` | RVOL=1.088 on 2026-11-17: today_vol=1380500 / avg20=1269283 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.243 on 2026-11-17 (price=26.5800, mid=27.0520, upper=28.9929, lower=25.1111; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=26.5800 vs SMA50=25.6769 dist=+3.52% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-17: SMA20=27.0520 SMA50=25.6769 SMA80=24.3876 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-20→2026-11-17 (63 bars); S1[2026-08-20→2026-09-18] low=2026-08-20@22.1900; S2[2026-09-21→2026-10-19] low=2026-10-01@22.2550; S3[2026-10-20→2026-11-17] low=2026-11-06@24.0760 | lows=[22.190000534057617, 22.2549991607666, 24.076000213623047] span=8.50% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.5624995032941532 wick_frac=0.43750049670584684 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.21052455461712466 wick_frac=0.7894754453828754 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=4.500031789426837 need>1.4; red_wick_gt_green=False 5d trail=2026-11-11:RED:body=-0.1100:wick=0.2400; 2026-11-12:RED:body=-0.2400:wick=0.4300; 2026-11-13:RED:body=-0.2900:wick=0.5650; 2026-11-16:RED:body=-0.1200:wick=0.4500; 2026-11-17:GREEN:body=+0.5400:wick=0.4200 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=32.65 (current export asof; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=16.86 (current export; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1484.16 | **NEUTRAL** |
| `B04_income` | 582.99 | **GOOD** |
| `B05_profit_margin` | 39.28 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 31.33 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=31.33 vs prior_export=31.33 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 1.5 | **GOOD** |
| `B10_insider_transactions` | -14.44 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-14.44 vs prior=-14.44 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 10.93 | **GOOD** |
| `B13_short_float` | 10.29 | **NEUTRAL** |
| `B14_earnings_date` | 10/27/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=32.65 (this export) | prior_export=32.65 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=16.86 (this export) | prior_export=16.86 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### AES  ·  score **+15**  ·  Utilities - Diversified
price=14.970000267028809  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=56.60 on 2026-11-17; prev RSI=52.79 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 52.79@2026-11-16 → 56.60@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 52.79@2026-11-16 → 56.60@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 52.79@2026-11-16 → 56.60@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.0700 R=0.0000); 2026-11-16:GREEN:O=14.9100,C=14.9400,body=+0.0300,vol=8840500.0; 2026-11-17:GREEN:O=14.9300,C=14.9700,body=+0.0400,vol=17827300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=99.000 (Gvol=26667800 Rvol=0); 2026-11-16:GREEN:O=14.9100,C=14.9400,body=+0.0300,vol=8840500.0; 2026-11-17:GREEN:O=14.9300,C=14.9700,body=+0.0400,vol=17827300.0 | **GOOD** |
| `A07_rvol` | RVOL=2.126 on 2026-11-17: today_vol=17827300 / avg20=8384669 (avg window 2026-10-20→2026-11-16, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.255 on 2026-11-17 (price=14.9700, mid=14.9405, upper=15.0561, lower=14.8249; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=14.9700 vs SMA50=14.9072 dist=+0.42% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-17: SMA20=14.9405 SMA50=14.9072 SMA80=14.8409 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-20→2026-11-17 (63 bars); S1[2026-08-20→2026-09-18] low=2026-08-20@14.7000; S2[2026-09-21→2026-10-19] low=2026-09-23@14.8000; S3[2026-10-20→2026-11-17] low=2026-10-30@14.8300 | lows=[14.699999809265137, 14.800000190734863, 14.829999923706055] span=0.88% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.75 wick_frac=0.25 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-11-11:RED:body=-0.0200:wick=0.0000; 2026-11-12:RED:body=-0.0200:wick=0.0200; 2026-11-13:RED:body=-0.0400:wick=0.0000; 2026-11-16:GREEN:body=+0.0300:wick=0.0000; 2026-11-17:GREEN:body=+0.0400:wick=0.0400 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=63.19 (current export asof; earnings_date=11/4/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=12.25 (current export; earnings_date=11/4/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 13542.0 | **NEUTRAL** |
| `B04_income` | 1793.0 | **GOOD** |
| `B05_profit_margin` | 13.24 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 15.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=15.0 vs prior_export=15.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 3.0 | **NEUTRAL** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 2.64 | **GOOD** |
| `B13_short_float` | 3.8 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=63.19 (this export) | prior_export=63.19 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=12.25 (this export) | prior_export=12.25 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### POWW  ·  score **+15**  ·  Aerospace & Defense
price=2.5  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=63.18 on 2026-11-17; prev RSI=54.57 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 54.57@2026-11-16 → 63.18@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 54.57@2026-11-16 → 63.18@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 54.57@2026-11-16 → 63.18@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=6.000 (G=0.1200 R=0.0200); 2026-11-16:RED:O=2.3900,C=2.3700,body=-0.0200,vol=1050500.0; 2026-11-17:GREEN:O=2.3800,C=2.5000,body=+0.1200,vol=1631700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=1.553 (Gvol=1631700 Rvol=1050500); 2026-11-16:RED:O=2.3900,C=2.3700,body=-0.0200,vol=1050500.0; 2026-11-17:GREEN:O=2.3800,C=2.5000,body=+0.1200,vol=1631700.0 | **GOOD** |
| `A07_rvol` | RVOL=2.954 on 2026-11-17: today_vol=1631700 / avg20=552397 (avg window 2026-10-20→2026-11-16, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.998 on 2026-11-17 (price=2.5000, mid=2.3680, upper=2.5003, lower=2.2357; 20d BB) | **BAD** |
| `A09_above_sma50` | above=True on 2026-11-17: price=2.5000 vs SMA50=2.2788 dist=+9.71% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-17: SMA20=2.3680 SMA50=2.2788 SMA80=2.2520 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-17→2026-11-17 (63 bars); S1[2026-08-17→2026-09-15] low=2026-09-08@2.1000; S2[2026-09-16→2026-10-19] low=2026-09-18@2.1000; S3[2026-10-20→2026-11-17] low=2026-11-10@2.1900 | lows=[2.0999999046325684, 2.0999999046325684, 2.190000057220459] span=4.29% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.4137927632552526 wick_frac=0.5862072367447474 | **BAD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.09091007610970288 wick_frac=0.9090899238902971 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=5.9999284752107 need>1.4; red_wick_gt_green=True 5d trail=2026-11-11:GREEN:body=+0.0300:wick=0.0200; 2026-11-12:RED:body=-0.0400:wick=0.0350; 2026-11-13:DOJI:body=+0.0000:wick=0.0650; 2026-11-16:RED:body=-0.0200:wick=0.2000; 2026-11-17:GREEN:body=+0.1200:wick=0.1700 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=100.0 (current export asof; earnings_date=11/16/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=6.52 (current export; earnings_date=11/16/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 55.5 | **NEUTRAL** |
| `B04_income` | 4.33 | **GOOD** |
| `B05_profit_margin` | 7.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 3.62 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=3.62 vs prior_export=3.62 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 1.0 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.81 | **GOOD** |
| `B13_short_float` | 2.62 | **NEUTRAL** |
| `B14_earnings_date` | 11/16/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=100.0 (this export) | prior_export=100.0 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=6.52 (this export) | prior_export=6.52 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### TRP  ·  score **+14**  ·  Oil & Gas Midstream
price=64.44000244140625  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=60.33 on 2026-11-17; prev RSI=58.82 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 58.82@2026-11-16 → 60.33@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 58.82@2026-11-16 → 60.33@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 58.82@2026-11-16 → 60.33@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=1.324 (G=0.4900 R=0.3700); 2026-11-16:RED:O=64.5200,C=64.1500,body=-0.3700,vol=1265500.0; 2026-11-17:GREEN:O=63.9500,C=64.4400,body=+0.4900,vol=2171600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=1.716 (Gvol=2171600 Rvol=1265500); 2026-11-16:RED:O=64.5200,C=64.1500,body=-0.3700,vol=1265500.0; 2026-11-17:GREEN:O=63.9500,C=64.4400,body=+0.4900,vol=2171600.0 | **GOOD** |
| `A07_rvol` | RVOL=1.085 on 2026-11-17: today_vol=2171600 / avg20=2000616 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.587 on 2026-11-17 (price=64.4400, mid=63.3325, upper=65.2196, lower=61.4454; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=64.4400 vs SMA50=61.5334 dist=+4.72% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=63.33_50=61.53_80=62.38 on 2026-11-17: SMA20=63.3325 SMA50=61.5334 SMA80=62.3816 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-20→2026-11-17 (63 bars); S1[2026-08-20→2026-09-18] low=2026-09-11@60.3700; S2[2026-09-21→2026-10-19] low=2026-09-29@57.2700; S3[2026-10-20→2026-11-17] low=2026-11-06@60.7800 | lows=[60.369998931884766, 57.27000045776367, 60.779998779296875] span=6.13% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.521277027465749 wick_frac=0.478722972534251 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.4683477068384405 wick_frac=0.5316522931615595 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.3243463378422962 need>1.4; red_wick_gt_green=False 5d trail=2026-11-11:GREEN:body=+0.8000:wick=0.2600; 2026-11-12:DOJI:body=+0.0000:wick=0.6700; 2026-11-13:RED:body=-0.2200:wick=0.2600; 2026-11-16:RED:body=-0.3700:wick=0.4200; 2026-11-17:GREEN:body=+0.4900:wick=0.4500 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=8.03 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.06 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 11717.85 | **NEUTRAL** |
| `B04_income` | 2804.06 | **GOOD** |
| `B05_profit_margin` | 23.93 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 65.75 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=65.75 vs prior_export=65.75 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 3.33 | **NEUTRAL** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.47 | **GOOD** |
| `B13_short_float` | 0.91 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=8.03 (this export) | prior_export=8.03 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.06 (this export) | prior_export=0.06 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SO  ·  score **+14**  ·  Utilities - Regulated Electric
price=93.5999984741211  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=57.16 on 2026-11-17; prev RSI=62.46 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 62.46@2026-11-16 → 57.16@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 62.46@2026-11-16 → 57.16@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 62.46@2026-11-16 → 57.16@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=11.500 (G=1.1500 R=0.1000); 2026-11-16:GREEN:O=93.4900,C=94.6400,body=+1.1500,vol=13104000.0; 2026-11-17:RED:O=93.7000,C=93.6000,body=-0.1000,vol=8982800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=1.459 (Gvol=13104000 Rvol=8982800); 2026-11-16:GREEN:O=93.4900,C=94.6400,body=+1.1500,vol=13104000.0; 2026-11-17:RED:O=93.7000,C=93.6000,body=-0.1000,vol=8982800.0 | **GOOD** |
| `A07_rvol` | RVOL=1.077 on 2026-11-17: today_vol=8982800 / avg20=8339312 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.224 on 2026-11-17 (price=93.6000, mid=93.1530, upper=95.1468, lower=91.1592; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=93.6000 vs SMA50=88.9074 dist=+5.28% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=93.15_50=88.91_80=89.85 on 2026-11-17: SMA20=93.1530 SMA50=88.9074 SMA80=89.8456 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-20→2026-11-17 (63 bars); S1[2026-08-20→2026-09-18] low=2026-09-18@85.4300; S2[2026-09-21→2026-10-19] low=2026-09-29@81.6900; S3[2026-10-20→2026-11-17] low=2026-10-20@89.7000 | lows=[85.43000030517578, 81.69000244140625, 89.69999694824219] span=9.81% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.7098796247456861 wick_frac=0.29012037525431394 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.12194940406963221 wick_frac=0.8780505959303678 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=11.500190737773709 need>1.4; red_wick_gt_green=True 5d trail=2026-11-11:GREEN:body=+0.7500:wick=0.2900; 2026-11-12:RED:body=-1.0700:wick=0.9300; 2026-11-13:GREEN:body=+1.1200:wick=1.2500; 2026-11-16:GREEN:body=+1.1500:wick=0.4700; 2026-11-17:RED:body=-0.1000:wick=0.7200 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=13.39 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=5.59 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 31198.0 | **NEUTRAL** |
| `B04_income` | 4992.0 | **GOOD** |
| `B05_profit_margin` | 16.0 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 98.03 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=98.03 vs prior_export=98.03 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 2.58 | **NEUTRAL** |
| `B10_insider_transactions` | -1.0 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-1.0 vs prior=-1.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.05 | **GOOD** |
| `B13_short_float` | 2.86 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=13.39 (this export) | prior_export=13.39 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=5.59 (this export) | prior_export=5.59 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### ELV  ·  score **+14**  ·  Healthcare Plans
price=433.92999267578125  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.47 on 2026-11-17; prev RSI=63.73 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 63.73@2026-11-16 → 55.47@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 63.73@2026-11-16 → 55.47@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 63.73@2026-11-16 → 55.47@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=1.968 (G=8.0100 R=4.0700); 2026-11-16:GREEN:O=438.2700,C=446.2800,body=+8.0100,vol=2280400.0; 2026-11-17:RED:O=438.0000,C=433.9300,body=-4.0700,vol=1175000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=1.941 (Gvol=2280400 Rvol=1175000); 2026-11-16:GREEN:O=438.2700,C=446.2800,body=+8.0100,vol=2280400.0; 2026-11-17:RED:O=438.0000,C=433.9300,body=-4.0700,vol=1175000.0 | **GOOD** |
| `A07_rvol` | RVOL=0.825 on 2026-11-17: today_vol=1175000 / avg20=1424736 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.295 on 2026-11-17 (price=433.9300, mid=428.2500, upper=447.5018, lower=408.9982; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=433.9300 vs SMA50=415.6624 dist=+4.39% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-17: SMA20=428.2500 SMA50=415.6624 SMA80=406.8119 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-17→2026-11-17 (63 bars); S1[2026-08-17→2026-09-15] low=2026-08-17@388.1200; S2[2026-09-16→2026-10-19] low=2026-10-01@375.7400; S3[2026-10-20→2026-11-17] low=2026-11-02@406.9000 | lows=[388.1199951171875, 375.739990234375, 406.8999938964844] span=8.29% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.8754085675787452 wick_frac=0.12459143242125485 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.47769929508854375 wick_frac=0.5223007049114562 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.968057825832671 need>1.4; red_wick_gt_green=True 5d trail=2026-11-11:GREEN:body=+0.5400:wick=8.0000; 2026-11-12:RED:body=-3.8800:wick=3.9700; 2026-11-13:RED:body=-2.4900:wick=10.3700; 2026-11-16:GREEN:body=+8.0100:wick=1.1400; 2026-11-17:RED:body=-4.0700:wick=4.4500 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=48.28 (current export asof; earnings_date=10/21/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.35 (current export; earnings_date=10/21/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 201831.0 | **NEUTRAL** |
| `B04_income` | 5139.0 | **GOOD** |
| `B05_profit_margin` | 2.55 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 479.62 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=479.62 vs prior_export=479.62 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 1.81 | **GOOD** |
| `B10_insider_transactions` | -1.52 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-1.52 vs prior=-1.52 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | -1.61 | **BAD** |
| `B13_short_float` | 2.26 | **NEUTRAL** |
| `B14_earnings_date` | 10/21/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=48.28 (this export) | prior_export=48.28 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.35 (this export) | prior_export=2.35 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### RHP  ·  score **+14**  ·  REIT - Hotel & Motel
price=136.39999389648438  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.54 on 2026-11-17; prev RSI=63.09 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 63.09@2026-11-16 → 59.54@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 63.09@2026-11-16 → 59.54@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 63.09@2026-11-16 → 59.54@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=4.043 (G=1.9000 R=0.4700); 2026-11-16:GREEN:O=135.7800,C=137.6800,body=+1.9000,vol=449500.0; 2026-11-17:RED:O=136.8700,C=136.4000,body=-0.4700,vol=541600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=0.830 (Gvol=449500 Rvol=541600); 2026-11-16:GREEN:O=135.7800,C=137.6800,body=+1.9000,vol=449500.0; 2026-11-17:RED:O=136.8700,C=136.4000,body=-0.4700,vol=541600.0 | **BAD** |
| `A07_rvol` | RVOL=0.933 on 2026-11-17: today_vol=541600 / avg20=580699 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.394 on 2026-11-17 (price=136.4000, mid=134.3045, upper=139.6174, lower=128.9916; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=136.4000 vs SMA50=126.8956 dist=+7.49% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=134.30_50=126.90_80=127.31 on 2026-11-17: SMA20=134.3045 SMA50=126.8956 SMA80=127.3089 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-17→2026-11-17 (63 bars); S1[2026-08-17→2026-09-15] low=2026-09-15@120.2300; S2[2026-09-16→2026-10-19] low=2026-10-01@117.9600; S3[2026-10-20→2026-11-17] low=2026-10-20@127.8100 | lows=[120.2300033569336, 117.95999908447266, 127.80999755859375] span=8.35% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.562130097376654 wick_frac=0.437869902623346 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.18146790936619966 wick_frac=0.8185320906338003 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=4.042529705863256 need>1.4; red_wick_gt_green=False 5d trail=2026-11-11:RED:body=-0.1100:wick=1.4300; 2026-11-12:RED:body=-3.0700:wick=-0.2650; 2026-11-13:RED:body=-1.7200:wick=0.7300; 2026-11-16:GREEN:body=+1.9000:wick=1.4800; 2026-11-17:RED:body=-0.4700:wick=2.1200 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=32.6 (current export asof; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.5 (current export; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2807.16 | **NEUTRAL** |
| `B04_income` | 277.26 | **GOOD** |
| `B05_profit_margin` | 9.88 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 147.5 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.9300000000000068 (now=147.5 vs prior_export=146.57 on finviz_2026-12-04) | **GOOD** |
| `B09_analyst_recom` | 1.29 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 10.4 | **GOOD** |
| `B13_short_float` | 4.09 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=32.6 (this export) | prior_export=32.6 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.5 (this export) | prior_export=1.5 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### REYN  ·  score **+14**  ·  Packaging & Containers
price=24.90999984741211  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.70 on 2026-11-17; prev RSI=63.27 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 63.27@2026-11-16 → 59.70@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 63.27@2026-11-16 → 59.70@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 63.27@2026-11-16 → 59.70@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=3.273 (G=0.3600 R=0.1100); 2026-11-16:GREEN:O=24.8500,C=25.2100,body=+0.3600,vol=1172300.0; 2026-11-17:RED:O=25.0200,C=24.9100,body=-0.1100,vol=1073300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=1.092 (Gvol=1172300 Rvol=1073300); 2026-11-16:GREEN:O=24.8500,C=25.2100,body=+0.3600,vol=1172300.0; 2026-11-17:RED:O=25.0200,C=24.9100,body=-0.1100,vol=1073300.0 | **GOOD** |
| `A07_rvol` | RVOL=0.870 on 2026-11-17: today_vol=1073300 / avg20=1233827 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.482 on 2026-11-17 (price=24.9100, mid=24.1015, upper=25.7794, lower=22.4236; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=24.9100 vs SMA50=22.8762 dist=+8.89% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=24.10_50=22.88_80=23.81 on 2026-11-17: SMA20=24.1015 SMA50=22.8762 SMA80=23.8114 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-17→2026-11-17 (63 bars); S1[2026-08-17→2026-09-15] low=2026-09-11@21.2650; S2[2026-09-16→2026-10-19] low=2026-10-01@21.4000; S3[2026-10-20→2026-11-17] low=2026-10-21@22.5300 | lows=[21.264999389648438, 21.399999618530273, 22.530000686645508] span=5.95% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.6545440043279535 wick_frac=0.34545599567204655 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.194691161726132 wick_frac=0.805308838273868 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.2726973227909557 need>1.4; red_wick_gt_green=True 5d trail=2026-11-11:RED:body=-0.1800:wick=0.4800; 2026-11-12:RED:body=-0.3300:wick=0.3300; 2026-11-13:GREEN:body=+0.1600:wick=0.2750; 2026-11-16:GREEN:body=+0.3600:wick=0.1900; 2026-11-17:RED:body=-0.1100:wick=0.4550 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=1.64 (current export asof; earnings_date=11/4/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.51 (current export; earnings_date=11/4/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 3799.0 | **NEUTRAL** |
| `B04_income` | 324.0 | **GOOD** |
| `B05_profit_margin` | 8.53 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 26.5 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=26.5 vs prior_export=26.5 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 2.62 | **NEUTRAL** |
| `B10_insider_transactions` | -0.02 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.02 vs prior=-0.02 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.43 | **GOOD** |
| `B13_short_float` | 16.58 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=1.64 (this export) | prior_export=1.64 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.51 (this export) | prior_export=0.51 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### PRVA  ·  score **+14**  ·  Health Information Services
price=24.989999771118164  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=68.24 on 2026-11-17; prev RSI=71.43 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 71.43@2026-11-16 → 68.24@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 71.43@2026-11-16 → 68.24@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | cross_down | RSI 71.43@2026-11-16 → 68.24@2026-11-17 vs 70 | rule: cross_down=BAD | **BAD** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=30.999 (G=0.6200 R=0.0200); 2026-11-16:GREEN:O=24.6400,C=25.2600,body=+0.6200,vol=1556800.0; 2026-11-17:RED:O=25.0100,C=24.9900,body=-0.0200,vol=1099900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=1.415 (Gvol=1556800 Rvol=1099900); 2026-11-16:GREEN:O=24.6400,C=25.2600,body=+0.6200,vol=1556800.0; 2026-11-17:RED:O=25.0100,C=24.9900,body=-0.0200,vol=1099900.0 | **GOOD** |
| `A07_rvol` | RVOL=0.811 on 2026-11-17: today_vol=1099900 / avg20=1355953 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.717 on 2026-11-17 (price=24.9900, mid=23.1000, upper=25.7354, lower=20.4646; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=24.9900 vs SMA50=21.4998 dist=+16.23% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=23.10_50=21.50_80=21.86 on 2026-11-17: SMA20=23.1000 SMA50=21.4998 SMA80=21.8558 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-17→2026-11-17 (63 bars); S1[2026-08-17→2026-09-15] low=2026-09-09@20.1650; S2[2026-09-16→2026-10-19] low=2026-09-24@18.9150; S3[2026-10-20→2026-11-17] low=2026-11-02@20.7400 | lows=[20.165000915527344, 18.915000915527344, 20.739999771118164] span=9.65% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.6666673503039451 wick_frac=0.33333264969605486 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.015444368019583094 wick_frac=0.984555631980417 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=30.99933244325768 need>1.4; red_wick_gt_green=True 5d trail=2026-11-11:RED:body=-0.3300:wick=0.4050; 2026-11-12:RED:body=-0.5100:wick=0.3150; 2026-11-13:GREEN:body=+0.8100:wick=0.3400; 2026-11-16:GREEN:body=+0.6200:wick=0.3100; 2026-11-17:RED:body=-0.0200:wick=1.2750 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=10.5 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=7.57 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 2434.61 | **NEUTRAL** |
| `B04_income` | 34.75 | **GOOD** |
| `B05_profit_margin` | 1.43 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 31.88 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=31.88 vs prior_export=31.88 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 1.17 | **GOOD** |
| `B10_insider_transactions` | -4.85 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-4.85 vs prior=-4.85 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.29 | **GOOD** |
| `B13_short_float` | 3.2 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=10.5 (this export) | prior_export=10.5 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=7.57 (this export) | prior_export=7.57 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### DRH  ·  score **+14**  ·  REIT - Hotel & Motel
price=14.470000267028809  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=60.90 on 2026-11-17; prev RSI=63.25 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 63.25@2026-11-16 → 60.90@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 63.25@2026-11-16 → 60.90@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 63.25@2026-11-16 → 60.90@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=2.000 (G=0.1600 R=0.0800); 2026-11-16:GREEN:O=14.4000,C=14.5600,body=+0.1600,vol=2597200.0; 2026-11-17:RED:O=14.5500,C=14.4700,body=-0.0800,vol=2668900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=0.973 (Gvol=2597200 Rvol=2668900); 2026-11-16:GREEN:O=14.4000,C=14.5600,body=+0.1600,vol=2597200.0; 2026-11-17:RED:O=14.5500,C=14.4700,body=-0.0800,vol=2668900.0 | **BAD** |
| `A07_rvol` | RVOL=0.805 on 2026-11-17: today_vol=2668900 / avg20=3315666 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.312 on 2026-11-17 (price=14.4700, mid=14.2915, upper=14.8635, lower=13.7195; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=14.4700 vs SMA50=13.1991 dist=+9.63% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-17: SMA20=14.2915 SMA50=13.1991 SMA80=13.0032 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-17→2026-11-17 (63 bars); S1[2026-08-17→2026-09-15] low=2026-09-09@11.8500; S2[2026-09-16→2026-10-19] low=2026-09-16@12.0500; S3[2026-10-20→2026-11-17] low=2026-10-20@13.4700 | lows=[11.850000381469727, 12.050000190734863, 13.470000267028809] span=13.67% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.5333356645357358 wick_frac=0.4666643354642643 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.3809519484471006 wick_frac=0.6190480515528994 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.0000119209403238 need>1.4; red_wick_gt_green=False 5d trail=2026-11-11:RED:body=-0.1500:wick=0.0600; 2026-11-12:RED:body=-0.3000:wick=0.0950; 2026-11-13:RED:body=-0.0100:wick=0.2800; 2026-11-16:GREEN:body=+0.1600:wick=0.1400; 2026-11-17:RED:body=-0.0800:wick=0.1300 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=5.12 (current export asof; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.89 (current export; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1148.59 | **NEUTRAL** |
| `B04_income` | 162.03 | **GOOD** |
| `B05_profit_margin` | 14.11 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 15.08 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.08000000000000007 (now=15.08 vs prior_export=15.0 on finviz_2026-12-04) | **GOOD** |
| `B09_analyst_recom` | 2.07 | **GOOD** |
| `B10_insider_transactions` | -0.73 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.73 vs prior=-0.73 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.27 | **GOOD** |
| `B13_short_float` | 5.15 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=5.12 (this export) | prior_export=5.12 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.89 (this export) | prior_export=1.89 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### PBH  ·  score **+14**  ·  Drug Manufacturers - Specialty & Generic
price=48.220001220703125  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=53.02 on 2026-11-17; prev RSI=52.44 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 52.44@2026-11-16 → 53.02@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 52.44@2026-11-16 → 53.02@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 52.44@2026-11-16 → 53.02@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.9300 R=0.0000); 2026-11-16:GREEN:O=46.7000,C=48.0000,body=+1.3000,vol=531100.0; 2026-11-17:GREEN:O=47.5900,C=48.2200,body=+0.6300,vol=597800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1128900 Rvol=0); 2026-11-16:GREEN:O=46.7000,C=48.0000,body=+1.3000,vol=531100.0; 2026-11-17:GREEN:O=47.5900,C=48.2200,body=+0.6300,vol=597800.0 | **GOOD** |
| `A07_rvol` | RVOL=0.955 on 2026-11-17: today_vol=597800 / avg20=626078 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.176 on 2026-11-17 (price=48.2200, mid=47.3355, upper=52.3735, lower=42.2975; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=48.2200 vs SMA50=47.4578 dist=+1.61% | **GOOD** |
| `A10_sma20_50_80_stack` | bear_aligned_20<50<80 on 2026-11-17: SMA20=47.3355 SMA50=47.4578 SMA80=49.0572 | **BAD** |
| `A11_three_section_lows` | window=2026-08-17→2026-11-17 (63 bars); S1[2026-08-17→2026-09-15] low=2026-09-15@46.3800; S2[2026-09-16→2026-10-19] low=2026-09-21@44.4600; S3[2026-10-20→2026-11-17] low=2026-11-06@41.7700 | lows=[46.380001068115234, 44.459999084472656, 41.77000045776367] span=11.04% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.6328525327731764 wick_frac=0.36714746722682357 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-11:RED:body=-0.1000:wick=0.9927; 2026-11-12:GREEN:body=+0.6000:wick=0.8700; 2026-11-13:GREEN:body=+0.5000:wick=0.6800; 2026-11-16:GREEN:body=+1.3000:wick=0.3200; 2026-11-17:GREEN:body=+0.6300:wick=0.7300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=5.32 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.18 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 1167.08 | **NEUTRAL** |
| `B04_income` | 155.1 | **GOOD** |
| `B05_profit_margin` | 13.29 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 65.25 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=65.25 vs prior_export=65.25 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 1.71 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.19 | **GOOD** |
| `B13_short_float` | 7.84 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=5.32 (this export) | prior_export=5.32 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.18 (this export) | prior_export=2.18 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SEZL  ·  score **+14**  ·  Credit Services
price=154.25  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=61.36 on 2026-11-17; prev RSI=69.34 on 2026-11-16 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 69.34@2026-11-16 → 61.36@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 69.34@2026-11-16 → 61.36@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 69.34@2026-11-16 → 61.36@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=1.313 (G=7.9200 R=6.0300); 2026-11-16:GREEN:O=154.0000,C=161.9200,body=+7.9200,vol=788700.0; 2026-11-17:RED:O=160.2800,C=154.2500,body=-6.0300,vol=447500.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=1.762 (Gvol=788700 Rvol=447500); 2026-11-16:GREEN:O=154.0000,C=161.9200,body=+7.9200,vol=788700.0; 2026-11-17:RED:O=160.2800,C=154.2500,body=-6.0300,vol=447500.0 | **GOOD** |
| `A07_rvol` | RVOL=0.693 on 2026-11-17: today_vol=447500 / avg20=645774 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.527 on 2026-11-17 (price=154.2500, mid=141.5625, upper=165.6455, lower=117.4795; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=154.2500 vs SMA50=127.0919 dist=+21.37% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=141.56_50=127.09_80=129.33 on 2026-11-17: SMA20=141.5625 SMA50=127.0919 SMA80=129.3347 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-20→2026-11-17 (63 bars); S1[2026-08-20→2026-09-18] low=2026-09-01@112.4100; S2[2026-09-21→2026-10-19] low=2026-09-24@104.8700; S3[2026-10-20→2026-11-17] low=2026-11-03@121.4100 | lows=[112.41000366210938, 104.87000274658203, 121.41000366210938] span=15.77% rising_lows=False flatish(≤12%)=False | **NEUTRAL** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.5424659681759988 wick_frac=0.45753403182400126 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=0.41962427475598674 wick_frac=0.5803757252440133 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.3134327980525429 need>1.4; red_wick_gt_green=True 5d trail=2026-11-11:GREEN:body=+1.2100:wick=4.3800; 2026-11-12:GREEN:body=+4.0200:wick=5.6700; 2026-11-13:RED:body=-2.5400:wick=4.5300; 2026-11-16:GREEN:body=+7.9200:wick=6.6800; 2026-11-17:RED:body=-6.0300:wick=8.3400 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=6.8 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=7.41 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 581.59 | **NEUTRAL** |
| `B04_income` | 182.58 | **GOOD** |
| `B05_profit_margin` | 31.39 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 188.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=188.0 vs prior_export=188.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 1.67 | **GOOD** |
| `B10_insider_transactions` | -0.75 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.75 vs prior=-0.75 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.22 | **GOOD** |
| `B13_short_float` | 24.09 | **GOOD** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=6.8 (this export) | prior_export=6.8 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=7.41 (this export) | prior_export=7.41 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### WEN  ·  score **+13**  ·  Restaurants
price=8.699999809265137  pair=`2026-11-16→2026-11-17`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=77.07 on 2026-11-17; prev RSI=74.49 on 2026-11-16 | **BAD** |
| `A02_rsi_cross_30` | above | RSI 74.49@2026-11-16 → 77.07@2026-11-17 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 74.49@2026-11-16 → 77.07@2026-11-17 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | above | RSI 74.49@2026-11-16 → 77.07@2026-11-17 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.4700 R=0.0000); 2026-11-16:GREEN:O=8.2800,C=8.4700,body=+0.1900,vol=5941800.0; 2026-11-17:GREEN:O=8.4200,C=8.7000,body=+0.2800,vol=9183700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-16 + 2026-11-17; ratio=GREEN_vol/RED_vol=99.000 (Gvol=15125500 Rvol=0); 2026-11-16:GREEN:O=8.2800,C=8.4700,body=+0.1900,vol=5941800.0; 2026-11-17:GREEN:O=8.4200,C=8.7000,body=+0.2800,vol=9183700.0 | **GOOD** |
| `A07_rvol` | RVOL=1.152 on 2026-11-17: today_vol=9183700 / avg20=7975250 (avg window 2026-10-20→2026-11-16, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.702 on 2026-11-17 (price=8.7000, mid=7.4863, upper=9.2145, lower=5.7580; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-17: price=8.7000 vs SMA50=6.9937 dist=+24.40% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=7.49_50=6.99_80=7.43 on 2026-11-17: SMA20=7.4863 SMA50=6.9937 SMA80=7.4256 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-20→2026-11-17 (63 bars); S1[2026-08-20→2026-09-18] low=2026-09-18@6.6000; S2[2026-09-21→2026-10-19] low=2026-10-05@5.9400; S3[2026-10-20→2026-11-17] low=2026-10-26@6.0000 | lows=[6.599999904632568, 5.940000057220459, 6.0] span=11.11% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: GREEN body_frac=0.6570514079420694 wick_frac=0.34294859205793066 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-16+2026-11-17: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-11-11:GREEN:body=+0.0700:wick=0.1900; 2026-11-12:RED:body=-0.2700:wick=0.0800; 2026-11-13:GREEN:body=+0.1000:wick=0.0800; 2026-11-16:GREEN:body=+0.1900:wick=0.0700; 2026-11-17:GREEN:body=+0.2800:wick=0.2000 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=41.3 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.93 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 2201.18 | **NEUTRAL** |
| `B04_income` | 96.9 | **GOOD** |
| `B05_profit_margin` | 4.4 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 8.04 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=8.04 vs prior_export=8.04 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 2.95 | **NEUTRAL** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.67 | **GOOD** |
| `B13_short_float` | 24.25 | **GOOD** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=41.3 (this export) | prior_export=41.3 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.93 (this export) | prior_export=2.93 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

CSV: `data/ab_checklist/2026-12-07_ab_checklist.csv`
Columns: `val_*`, `flag_*`, `status_*`, `pair_day_a`, `pair_day_b`.