# Stock book — 2026-12-25

_Generated 2026-12-25T12:48:45.289425-05:00_

This file is the **human read** of one run. CSV/JSON next to it are the machine files.

## How today's action is built

**BUY is the green pile when it is thick enough** (every horizon, including 1d). A name is all-green when join / general / AB / peer are each ≥ +0.05, sector and news are yellow or missing (not red), and Finviz relvol is not in (0, 0.7) when printed. 1d still requires lattice `bull_eligible` so a hard-red market can empty the sleeve. SELL is core weights on the non-green remainder. The lattice is the thin-pile fallback and still writes the watch list:

1. **Market gate** — raw general factor scoreboard + risk state sets exposure. An extreme confirmed red day closes ordinary longs.
2. **Parent / child route** — sector tape/essay and independent industry/theme absolute + relative strength decide where.
3. **Company route** — News Judge adjudicates; actions, Finviz digest and dossiers form one deduplicated direct-event decision.
4. **Setup / flow gate** — intrinsic AB + join structure, peer RS, price/gap and time-aware relative volume decide whether now.
5. **Rank inside the lane** — standard, group-leader or catalyst. mid_opp cannot grant permission.

The existing red/yellow/green source graph remains visible. Its digest, judge and catalyst cells are now populated before selection. 🔵 / 🚨 / ⚪, Cond, region and featured fades remain gates. A second six-domain row prevents duplicate headlines from voting three times. Longer horizons use the same pile; they do not wait on a separate 1d lattice experiment.

## Today's regime

- Weather risk: **unknown**
- General predict (same-day): +0.00  (MISSING → 0)
- Stand-down: **no** — 0 names qualified through standard,group_leader,catalyst
- Sector predicts this date: 0/11 (missing → sector layer is 0; Finviz week tape still sits in join)
- News tickers in play: 2
- AB coverage: 0 names · peer RS: 0
- Universe after liquidity: 2154
- BUY window: $80M ADV, opportunity $400M–$20B, max 4/sector, 3/industry, 4 large/mega
- News names after digest+judge: 0

## All-green BUY / SELL

- Mode: **weighted_fallback** · SELL **core_weights**
- Pile: **0** liquid all-green names (need ≥ 8) of 2154
- Core fired: join=yes, AB=NO, peer=NO
- pile 0 < 8 — AB, peer did not fire (family all ~0). Fallback weighted walk; SELL stays on core

## Decision lattice — gate → route → rank

The weighted score is now a tie-breaker inside an eligible lane. It cannot average away a market, group, company, or setup veto.

### MARKET: 🟡 YELLOW

- YELLOW: general flat score=+0.00; good=+0.0 vs bad=+0.0; risk=unknown; red pillars=0
- Allowed long lanes: **standard, group_leader, catalyst** · max slots 8 · size ×0.60

Decision domains: **MKT · parent · child · company · setup · flow**. Measured parent/child tape is kept separate from the LLM essay; direct company events must be price-confirmed on a hard-red day.

### Bull decisions (eligible or closest blocked cases)

| # | Ticker | Domains | Lane | Company / group | Decision |
|---:|--------|---------|------|-----------------|----------|
| 1 | **IAG** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Gold +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 2 | **GEVO** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Specialty Chemicals +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 3 | **FRSH** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Software - Application +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 4 | **ECHO** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Telecom Services +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 5 | **POWW** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Aerospace & Defense +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 6 | **ZIP** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Internet Content & Information +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 7 | **CVLT** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Software - Application +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 8 | **CRCL** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Capital Markets +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 9 | **AMBP** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Packaging & Containers +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 10 | **CERT** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Health Information Services +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 11 | **FTAI** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Aerospace & Defense +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 12 | **NVDA** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Semiconductors +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 13 | **NXT** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Solar +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 14 | **LBTYK** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Telecom Services +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 15 | **TTI** | 🟡🟡🟡🟡🟡🟢 | blocked | no direct company event; Oil & Gas Equipment & Services +0.0% d1 / +0.0% 1w / +0.0% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=YELLOW/rel=YELLOW; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |

### Bear decisions

| # | Ticker | Domains | Industry | Decision |
|---:|--------|---------|----------|----------|
| 1 | **LEN** | 🟡🟡🟡🟡🔴🔴 | Residential Construction | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 2 | **LINE** | 🟡🟡🟡🟡🔴🔴 | REIT - Industrial | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 3 | **WHR** | 🟡🟡🟡🟡🔴🔴 | Furnishings, Fixtures & Appliances | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 4 | **OPEN** | 🟡🟡🟡🟡🔴🔴 | Real Estate Services | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 5 | **WOLF** | 🟡🟡🟡🟡🔴🔴 | Semiconductors | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 6 | **SECZ** | 🟡🟡🟡🟡🔴🔴 | Software - Application | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 7 | **HTZ** | 🟡🟡🟡🟡🔴🔴 | Rental & Leasing Services | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 8 | **BBAI** | 🟡🟡🟡🟡🔴🔴 | Information Technology Services | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 9 | **RZLV** | 🟡🟡🟡🟡🔴🔴 | Software - Infrastructure | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 10 | **FLNC** | 🟡🟡🟡🟡🔴🔴 | Electrical Equipment & Parts | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 11 | **PLAY** | 🟡🟡🟡🟡🔴🔴 | Leisure | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 12 | **INDI** | 🟡🟡🟡🟡🔴🔴 | Semiconductors | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 13 | **FCEL** | 🟡🟡🟡🟡🔴🔴 | Electrical Equipment & Parts | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 14 | **ENPH** | 🟡🟡🟡🟡🔴🔴 | Solar | SELL/AVOID — market=YELLOW; red domains=setup,flow |
| 15 | **XPEV** | 🟡🟡🟡🟡🔴🔴 | Auto Manufacturers | SELL/AVOID — market=YELLOW; red domains=setup,flow |

## Finviz outperform board (industry + theme)

This is the live Finviz groups tape — child industry vs parent sector, plus theme joins. Sector LLM essays are a separate (and often disagreeing) layer.

- Heat into the ranker today: **none** (0 captains, 0 industries → s_heat).
- Board file: `01_daily/map_heat/2026-12-25_map_heat.json`

_map_heat.json missing — no industry/theme tape today._

## Inputs this run — every resource

If a row says **missing**, that layer scored 0 today. If it says **found**, it moved the rank.

| Resource | This run | Where it lands in the score |
|----------|----------|-----------------------------|
| Finviz Elite export | **missing / not in ranker** | liquidity + labels + AB proxy + digest |
| Labels / membership | **found** | join + mid_opp + earnings/range |
| Weather (tape + FRED/DXY/VIX) | **found** | join × weather |
| Channel 1 raw | **found** | via weather |
| Join ranked universe | **found** | s_join |
| News parse + actions | **missing / not in ranker** | s_news |
| News judge | **found** | s_news ticker tilts |
| Finviz daily digest | **missing / not in ranker** | s_news company headlines |
| General predict | **missing / not in ranker** | s_general × beta |
| Sector LLM essays | **missing / not in ranker** | s_sector (0 if essays missing) |
| AB checklist + P01–P04 | **missing / not in ranker** | s_ab |
| Peer RS | **missing / not in ranker** | s_peer |
| Ticker checklist (rebound) | **found** | rebound_floor (dated file, else latest — can be stale) |
| Event scanner | **found** | sector tilt + weather |
| Finviz map heat (industry RS / themes) | **missing / not in ranker** | industry residual + theme tape → s_heat when research is gone |
| Map heat captain research | **missing / not in ranker** | Grok captain essays (strict morning_refresh; else Finviz tape) |
| Catalyst overlays | **missing / not in ranker** | not in ranker — separate chart workflow |
| Insider / politician flow | **missing / not in ranker** | no daily file in repo |
| Industry predict | **found** | not scored (ad-hoc only) |
| Learnings / mutable policy | **missing / not in ranker** | next predict prompt, not a ticker score |

### Sector LLM bias (1d) — 0 / empty means that essay was not run today

| Sector | bias |
|--------|------|
| — | none today |

### How much each predictor is trusted (graded hit rate)

| Topic | hit rate | n | weight |
|-------|----------|---|--------|
| general | 55% | 64 | ×0.85 |
| sector:Basic Materials | 41% | 34 | ×0.50 |
| sector:Communication Services | 21% | 33 | ×0.50 |
| sector:Consumer Cyclical | 44% | 34 | ×0.50 |
| sector:Consumer Defensive | 52% | 31 | ×0.85 |
| sector:Energy | 53% | 32 | ×0.85 |
| sector:Financial | 48% | 31 | ×0.85 |
| sector:Healthcare | 46% | 28 | ×0.85 |
| sector:Industrials | 36% | 31 | ×0.50 |
| sector:Real Estate | 52% | 31 | ×0.85 |
| sector:Technology | 36% | 31 | ×0.50 |
| sector:Utilities | 40% | 30 | ×0.50 |

## Horizon weights — book_policy.json v20 · renormalized (absent: sector, general, ab, peer)

| Horizon | join | sector | general | news | AB | peer | + opportunity |
|---------|------|--------|---------|------|----|------|----------------|
| 1d | 0.32 | 0.00 | 0.00 | 0.68 | 0.00 | 0.00 | additive |
| 3d | 0.50 | 0.00 | 0.00 | 0.50 | 0.00 | 0.00 | additive |
| 1w | 0.64 | 0.00 | 0.00 | 0.36 | 0.00 | 0.00 | additive |
| 2w | 0.77 | 0.00 | 0.00 | 0.23 | 0.00 | 0.00 | additive |
| 1m | 1.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | additive |

## 1d BUY — why these names

_no names passed the BUY mask_


## 1d AVOID — bottom of the same rank

- **LEN** (large, Consumer Cyclical, $18.5B) score -0.210. SELL/AVOID — market=YELLOW; red domains=setup,flow
- **LINE** (mid, Real Estate, $7.2B) score -0.120. SELL/AVOID — market=YELLOW; red domains=setup,flow
- **WHR** (small, Consumer Cyclical, $1.5B) score -0.120. SELL/AVOID — market=YELLOW; red domains=setup,flow
- **OPEN** (small, Real Estate, $1.0B) score -0.120. SELL/AVOID — market=YELLOW; red domains=setup,flow
- **WOLF** (small, Technology, $1.0B) score -0.120. SELL/AVOID — market=YELLOW; red domains=setup,flow
- **SECZ** (small, Technology, $984M) score -0.120. SELL/AVOID — market=YELLOW; red domains=setup,flow
- **HTZ** (small, Industrials, $339M) score -0.120. SELL/AVOID — market=YELLOW; red domains=setup,flow
- **BBAI** (small, Technology, $867M) score -0.120. SELL/AVOID — market=YELLOW; red domains=setup,flow

## 3d BUY (compact — same names, different weights)

_no names passed the BUY mask_


## 1w BUY (compact — same names, different weights)

_no names passed the BUY mask_


## 2w BUY (compact — same names, different weights)

_no names passed the BUY mask_


## 1m BUY — why these names

_no names passed the BUY mask_


## 1m AVOID — bottom of the same rank

- **JAN** (large, Real Estate, $11.9B) score -1.079. join=-0.91; 🚨; cond=neutral; lane=blocked; blocked=setup YELLOW; 🚨 alarm; v2 domain alarm
- **BAH** (large, Industrials, $12.7B) score -1.048. join=-0.88; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red
- **TSLA** (mega, Consumer Cyclical, $1428.4B) score -1.040. join=-0.94; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red
- **STRC** (large, Technology, $27.9B) score -1.013. join=-0.96; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red
- **INTC** (mega, Technology, $303.1B) score -0.952. join=-0.89; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red
- **BABA** (mega, Consumer Cyclical, $217.8B) score -0.943. join=-0.88; cond=neutral; lane=blocked; blocked=setup RED; flow RED; legacy region red; v2 domain region red
- **TROW** (large, Financial, $21.9B) score -0.933. join=-0.96; cond=neutral; lane=blocked; blocked=setup YELLOW
- **UNM** (large, Financial, $12.4B) score -0.924. join=-0.95; cond=neutral; lane=blocked; blocked=setup RED
- **SWKS** (large, Technology, $18.4B) score -0.923. join=-0.92; 🔵; cond=neutral; lane=blocked; blocked=setup YELLOW
- **GFL** (large, Industrials, $18.1B) score -0.912. join=-0.91; 🔵; cond=neutral; lane=blocked; blocked=setup YELLOW
- **IRM** (large, Real Estate, $31.6B) score -0.902. join=-0.93; cond=neutral; lane=blocked; blocked=setup RED; flow RED; legacy region red; v2 domain region red
- **PFG** (large, Financial, $22.8B) score -0.899. join=-0.93; cond=neutral; lane=blocked; blocked=setup YELLOW
- **SAP** (mega, Technology, $232.6B) score -0.898. join=-0.76; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red
- **LEN** (large, Consumer Cyclical, $18.5B) score -0.877. join=-0.99; mid_opp=+0.11; cond=neutral; lane=blocked; blocked=setup RED; flow RED; legacy region red; v2 domain region red
- **FISV** (large, Technology, $29.1B) score -0.874. join=-0.95; 🔵; cond=neutral; lane=blocked; blocked=setup YELLOW
- **ANT** (mega, Technology, $1558.1B) score -0.869. join=-0.65; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red
- **BSBR** (large, Financial, $18.0B) score -0.867. join=-0.98; mid_opp=+0.11; cond=neutral; lane=blocked; blocked=setup RED
- **ASTS** (large, Technology, $10.7B) score -0.867. join=-0.98; mid_opp=+0.11; cond=neutral; lane=blocked; blocked=setup RED; flow RED; legacy region red; v2 domain region red
- **NTSK** (large, Technology, $14.4B) score -0.867. join=-0.70; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red
- **SNOW** (large, Technology, $101.6B) score -0.866. join=-0.82; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red
- **APO** (large, Financial, $69.6B) score -0.865. join=-0.93; mid_opp=+0.07; cond=neutral; lane=blocked; blocked=setup YELLOW
- **EQH** (large, Financial, $14.0B) score -0.855. join=-0.69; cond=neutral; lane=blocked; blocked=setup YELLOW
- **SPCX** (mega, Industrials, $1771.1B) score -0.853. join=-0.79; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red
- **UMC** (large, Technology, $33.7B) score -0.853. join=-0.92; mid_opp=+0.07; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red
- **NKE** (large, Consumer Cyclical, $50.9B) score -0.849. join=-0.96; mid_opp=+0.11; cond=neutral; lane=blocked; blocked=setup YELLOW; flow RED; legacy region red

## Files for this run

- This rationale: `01_daily/2026-12-25_stock_book.md`
- Machine table: `data/stock_book/2026-12-25_stock_book.csv`
- Machine book: `data/stock_book/2026-12-25_stock_book.json`
- Join rank: `data/join/2026-12-25_ranked.csv`
- Weather: `01_daily/weather/2026-12-25_weather.md`
- AB enrich: `data/ab_checklist/2026-12-25_ab_checklist_enriched.md`
- Peer RS: `01_daily/2026-12-25_peer_rs.md`
- Finviz map heat: `01_daily/map_heat/2026-12-25_map_heat.md`
