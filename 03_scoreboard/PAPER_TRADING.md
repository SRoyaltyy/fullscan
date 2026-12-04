# Paper trading — Futubull-fee simulation

As of **2026-12-03** · $10,000 starting capital per sleeve · fees per `00_grounding/futubull_fees.json`

Latest book **2026-12-03** ranker: **weighted** (green pile liquid=0, need 8).

Sleeves: `{horizon}_top` = top-N overall buys, `{horizon}_size` = top 3 per size bucket. Fill at signal-day close. Sell only after min-hold (1d=1, 3d=3, 1w=5, 2w=10, 1m=21 **trading sessions** — weekends and NYSE holidays do not count) AND the name has left the book.

| Sleeve | Equity | Return | Cash | Open pos | Trades | Fees paid | Realized P/L | Unrealized P/L | Closed win | Open win |
|--------|--------|--------|------|----------|--------|-----------|--------------|----------------|------------|----------|
| 1d_top | $8,408.23 | -15.92% | $339.14 | 5 | 717 | $1,549.99 | $-1,576.62 | $-15.15 | 36.0% | 0.0% |
| 1d_size | $8,863.14 | -11.37% | $436.15 | 5 | 643 | $1,526.12 | $-1,121.32 | $-15.54 | 38.6% | 0.0% |
| 3d_top | $8,878.12 | -11.22% | $267.41 | 10 | 738 | $1,387.63 | $-1,273.55 | $+151.67 | 34.6% | 30.0% |
| 3d_size | $9,086.43 | -9.14% | $68.65 | 9 | 681 | $1,310.89 | $-854.84 | $-58.73 | 34.8% | 0.0% |
| 1w_top | $9,075.94 | -9.24% | $176.30 | 17 | 601 | $1,077.58 | $-900.53 | $-23.52 | 29.8% | 23.5% |
| 1w_size | $9,076.25 | -9.24% | $131.73 | 12 | 584 | $1,025.60 | $-1,143.57 | $+219.82 | 32.2% | 41.7% |
| 2w_top | $10,186.50 | +1.87% | $182.87 | 23 | 399 | $591.59 | $+94.42 | $+92.08 | 39.4% | 43.5% |
| 2w_size | $10,682.33 | +6.82% | $53.25 | 19 | 409 | $604.81 | $+696.19 | $-13.86 | 38.5% | 21.1% |
| 1m_top | $9,441.99 | -5.58% | $38.81 | 24 | 266 | $277.33 | $-833.17 | $+275.16 | 38.8% | 33.3% |
| 1m_size | $10,256.69 | +2.57% | $33.18 | 19 | 227 | $322.49 | $-63.68 | $+320.37 | 39.4% | 36.8% |

Equity curves + positions: `dashboard/index.html`
