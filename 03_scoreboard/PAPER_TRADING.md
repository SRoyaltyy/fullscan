# Paper trading — Futubull-fee simulation

As of **2026-12-08** · $10,000 starting capital per sleeve · fees per `00_grounding/futubull_fees.json`

Latest book **2026-12-08** ranker: **weighted** (green pile liquid=0, need 8).

Sleeves: `{horizon}_top` = top-N overall buys, `{horizon}_size` = top 3 per size bucket. Fill at signal-day close. Sell only after min-hold (1d=1, 3d=3, 1w=5, 2w=10, 1m=21 **trading sessions** — weekends and NYSE holidays do not count) AND the name has left the book.

| Sleeve | Equity | Return | Cash | Open pos | Trades | Fees paid | Realized P/L | Unrealized P/L | Closed win | Open win |
|--------|--------|--------|------|----------|--------|-----------|--------------|----------------|------------|----------|
| 1d_top | $8,028.55 | -19.71% | $305.18 | 6 | 736 | $1,601.25 | $-1,807.38 | $-164.08 | 35.9% | 0.0% |
| 1d_size | $8,465.17 | -15.35% | $349.18 | 6 | 662 | $1,578.42 | $-1,362.35 | $-172.48 | 38.4% | 0.0% |
| 3d_top | $8,722.37 | -12.78% | $159.65 | 17 | 763 | $1,441.61 | $-1,248.64 | $-28.99 | 34.9% | 17.6% |
| 3d_size | $8,799.04 | -12.01% | $191.44 | 12 | 702 | $1,358.74 | $-1,136.04 | $-64.92 | 34.5% | 0.0% |
| 1w_top | $8,949.53 | -10.50% | $120.62 | 18 | 618 | $1,084.04 | $-913.38 | $-137.09 | 29.3% | 27.8% |
| 1w_size | $8,877.30 | -11.23% | $352.77 | 14 | 598 | $1,045.81 | $-1,038.55 | $-84.15 | 32.9% | 14.3% |
| 2w_top | $10,131.18 | +1.31% | $121.24 | 22 | 420 | $622.08 | $+234.18 | $-103.01 | 42.2% | 31.8% |
| 2w_size | $10,596.10 | +5.96% | $164.63 | 17 | 423 | $609.63 | $+696.30 | $-100.20 | 38.4% | 23.5% |
| 1m_top | $9,342.94 | -6.57% | $154.56 | 18 | 300 | $320.68 | $-612.58 | $-44.47 | 38.3% | 27.8% |
| 1m_size | $9,926.85 | -0.73% | $181.18 | 18 | 250 | $359.47 | $+243.38 | $-316.53 | 38.8% | 27.8% |

Equity curves + positions: `dashboard/index.html`
