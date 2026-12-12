# Paper trading — Futubull-fee simulation

As of **2026-12-11** · $10,000 starting capital per sleeve · fees per `00_grounding/futubull_fees.json`

Latest book **2026-12-11** ranker: **weighted** (green pile liquid=0, need 8).

Sleeves: `{horizon}_top` = top-N overall buys, `{horizon}_size` = top 3 per size bucket. Fill at signal-day close. Sell only after min-hold (1d=1, 3d=3, 1w=5, 2w=10, 1m=21 **trading sessions** — weekends and NYSE holidays do not count) AND the name has left the book.

| Sleeve | Equity | Return | Cash | Open pos | Trades | Fees paid | Realized P/L | Unrealized P/L | Closed win | Open win |
|--------|--------|--------|------|----------|--------|-----------|--------------|----------------|------------|----------|
| 1d_top | $7,880.75 | -21.19% | $7,880.75 | 0 | 742 | $1,620.38 | $-2,119.25 | $+0.00 | 35.6% | — |
| 1d_size | $8,308.95 | -16.91% | $8,308.95 | 0 | 668 | $1,598.16 | $-1,691.05 | $+0.00 | 38.0% | — |
| 3d_top | $8,225.42 | -17.75% | $8,225.42 | 0 | 780 | $1,477.01 | $-1,774.58 | $+0.00 | 34.1% | — |
| 3d_size | $8,399.27 | -16.01% | $8,399.27 | 0 | 714 | $1,384.39 | $-1,600.73 | $+0.00 | 33.3% | — |
| 1w_top | $8,726.54 | -12.73% | $8,575.36 | 5 | 631 | $1,105.40 | $-1,259.12 | $-14.33 | 29.1% | 0.0% |
| 1w_size | $8,478.98 | -15.21% | $7,337.34 | 8 | 604 | $1,059.33 | $-1,450.01 | $-71.01 | 32.9% | 0.0% |
| 2w_top | $9,904.51 | -0.95% | $139.84 | 20 | 422 | $622.32 | $+233.30 | $-328.80 | 41.8% | 25.0% |
| 2w_size | $10,196.78 | +1.97% | $190.49 | 13 | 427 | $609.99 | $+696.82 | $-500.04 | 38.6% | 23.1% |
| 1m_top | $9,162.69 | -8.37% | $159.67 | 16 | 302 | $320.78 | $-616.55 | $-220.76 | 37.8% | 25.0% |
| 1m_size | $9,702.25 | -2.98% | $198.85 | 14 | 254 | $359.74 | $+236.04 | $-533.78 | 37.5% | 14.3% |

Equity curves + positions: `dashboard/index.html`
