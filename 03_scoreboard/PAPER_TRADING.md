# Paper trading — Futubull-fee simulation

As of **2026-12-08** · $10,000 starting capital per sleeve · fees per `00_grounding/futubull_fees.json`

Latest book **2026-12-08** ranker: **weighted** (green pile liquid=0, need 8).

Sleeves: `{horizon}_top` = top-N overall buys, `{horizon}_size` = top 3 per size bucket. Fill at signal-day close. Sell only after min-hold (1d=1, 3d=3, 1w=5, 2w=10, 1m=21 **trading sessions** — weekends and NYSE holidays do not count) AND the name has left the book.

| Sleeve | Equity | Return | Cash | Open pos | Trades | Fees paid | Realized P/L | Unrealized P/L | Closed win | Open win |
|--------|--------|--------|------|----------|--------|-----------|--------------|----------------|------------|----------|
| 1d_top | $8,056.04 | -19.44% | $305.18 | 6 | 736 | $1,601.25 | $-1,807.38 | $-136.58 | 35.9% | 33.3% |
| 1d_size | $8,493.36 | -15.07% | $349.18 | 6 | 662 | $1,578.42 | $-1,362.35 | $-144.29 | 38.4% | 33.3% |
| 3d_top | $8,679.30 | -13.21% | $159.65 | 17 | 763 | $1,441.61 | $-1,248.64 | $-72.06 | 34.9% | 35.3% |
| 3d_size | $8,740.47 | -12.60% | $191.44 | 12 | 702 | $1,358.74 | $-1,136.04 | $-123.49 | 34.5% | 16.7% |
| 1w_top | $8,996.86 | -10.03% | $120.62 | 18 | 618 | $1,084.04 | $-913.38 | $-89.75 | 29.3% | 38.9% |
| 1w_size | $8,776.90 | -12.23% | $352.77 | 14 | 598 | $1,045.81 | $-1,038.55 | $-184.55 | 32.9% | 28.6% |
| 2w_top | $10,190.56 | +1.91% | $121.24 | 22 | 420 | $622.08 | $+234.18 | $-43.62 | 42.2% | 36.4% |
| 2w_size | $10,479.00 | +4.79% | $164.63 | 17 | 423 | $609.63 | $+696.30 | $-217.30 | 38.4% | 41.2% |
| 1m_top | $9,440.45 | -5.60% | $154.56 | 18 | 300 | $320.68 | $-612.58 | $+53.03 | 38.3% | 33.3% |
| 1m_size | $9,945.31 | -0.55% | $181.18 | 18 | 250 | $359.47 | $+243.38 | $-298.07 | 38.8% | 27.8% |

Equity curves + positions: `dashboard/index.html`
