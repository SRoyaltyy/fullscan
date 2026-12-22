# Paper trading — Futubull-fee simulation

As of **2026-12-15** · $10,000 starting capital per sleeve · fees per `00_grounding/futubull_fees.json`

Latest book **2026-12-15** ranker: **weighted** (green pile liquid=0, need 8).

Sleeves: `{horizon}_top` = top-N overall buys, `{horizon}_size` = top 3 per size bucket. Fill at signal-day close. Sell only after min-hold (1d=1, 3d=3, 1w=5, 2w=10, 1m=21 **trading sessions** — weekends and NYSE holidays do not count) AND the name has left the book.

| Sleeve | Equity | Return | Cash | Open pos | Trades | Fees paid | Realized P/L | Unrealized P/L | Closed win | Open win |
|--------|--------|--------|------|----------|--------|-----------|--------------|----------------|------------|----------|
| 1d_top | $7,880.75 | -21.19% | $7,880.75 | 0 | 742 | $1,620.38 | $-2,119.25 | $+0.00 | 35.6% | — |
| 1d_size | $8,308.95 | -16.91% | $8,308.95 | 0 | 668 | $1,598.16 | $-1,691.05 | $+0.00 | 38.0% | — |
| 3d_top | $8,225.42 | -17.75% | $8,225.42 | 0 | 780 | $1,477.01 | $-1,774.58 | $+0.00 | 34.1% | — |
| 3d_size | $8,399.27 | -16.01% | $8,399.27 | 0 | 714 | $1,384.39 | $-1,600.73 | $+0.00 | 33.3% | — |
| 1w_top | $8,719.86 | -12.80% | $8,719.86 | 0 | 636 | $1,106.99 | $-1,280.14 | $+0.00 | 28.6% | — |
| 1w_size | $8,463.63 | -15.36% | $8,463.63 | 0 | 612 | $1,071.18 | $-1,536.37 | $+0.00 | 32.4% | — |
| 2w_top | $10,194.03 | +1.94% | $151.81 | 19 | 423 | $622.47 | $+234.40 | $-40.37 | 42.1% | 47.4% |
| 2w_size | $11,027.62 | +10.28% | $190.49 | 13 | 427 | $609.99 | $+696.82 | $+330.80 | 38.6% | 53.8% |
| 1m_top | $9,428.18 | -5.72% | $159.67 | 16 | 302 | $320.78 | $-616.55 | $+44.73 | 37.8% | 56.2% |
| 1m_size | $10,470.14 | +4.70% | $198.85 | 14 | 254 | $359.74 | $+236.04 | $+234.10 | 37.5% | 50.0% |

Equity curves + positions: `dashboard/index.html`
