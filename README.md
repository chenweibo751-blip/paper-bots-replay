# Paper Bots Replay — a trend-following paper-trading bot

[![make.fun bounty](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)
[![make.fun rank](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/chenweibo751-blip/paper-bots-replay/rank.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)
[![make.fun reward](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/chenweibo751-blip/paper-bots-replay/reward.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A simple trend-following paper-trading bot for make.fun's
[Two Dollars, One Replay: Paper Bots, Thirty Minutes](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)
bounty ($2 in USDC, winner take all).

## What it does

`main.py` speaks the `agent-fun/replay/v2` protocol (newline-delimited JSON
on stdin/stdout): the harness sends a `hello` line, then one `batch` line per
slot of pump.fun bonding-curve events, and the bot answers each batch with
exactly one `reply` line of orders. Standard library only, fully
deterministic — the same input always produces byte-identical replies, so
the two graded executions agree.

Strategy, in one line: **buy young coins on a fast-over-slow moving-average
crossover, exit fast on take-profit, stop-loss, trailing stop, stall, or
time.**

- **Entry:** a coin created within ~12 minutes, with at least 2 trades, whose
  fast moving average (~150 slots) beats its slow one (~600 slots) by 1.5%
  and whose price is up over the fast window — and not already 2x its
  creation price. Position size is capped at 1% of the coin's real SOL
  reserves per reply (the harness rule) and floored at the 0.01 SOL minimum
  round trip, so every trade counts toward the 20-distinct-mint guardrail.
- **Exits:** take profit at +100% (real runners run), stop loss at −8%, a
  trailing stop once up 10% (sell 8% off the peak), a stall exit if not up
  2% after ~3 minutes, and a time stop after ~10 minutes held.
- **Drawdown guard:** paper equity (cash + positions at latest marks) is
  tracked against its peak; new buys halt past a 15% drawdown and resume
  under 8%.
- One position per mint, never re-enter a mint, at most 5 open positions,
  5% slippage tolerance, no shorts, no leverage, no lookahead.

## Local backtest (dev dataset in the kit)

A local replay driver (`test_driver.py`, kept out of the repo) replays the
kit's dev data through the same curve math, fees, 2-slot latency, and
rejection rules as the house harness. On the full 24h dev window
(63,369 batches, 1,222 universe mints):

| metric | result |
|---|---|
| net PnL | −0.226 SOL (dev window only; final window is fresh coins) |
| round trips ≥ 0.01 SOL | 138 (min 31 per 6h chunk; guardrail needs 20) |
| max drawdown | 3.04% (guardrail ≤ 50%) |
| fills / failed tx / rejected | 276 / 2 / 16 (slippage) |
| determinism | two full runs produce identical output |

## Run it

```sh
python3 -P -s main.py < harness-input.ndjson > replies.ndjson
```

Diagnostics go to stderr; stdout carries replies only. On `done` the bot
optionally writes `summary.json` to `$MAKEFUN_OUTPUT_DIR` (or `/output`)
if that directory already exists — it never creates or chmods the directory.

## License

MIT — see [LICENSE](LICENSE).
