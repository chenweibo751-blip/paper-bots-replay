#!/usr/bin/env python3
"""Two Dollars, One Replay: Paper Bots, Thirty Minutes.

A trend-following paper-trading bot for make.fun's pumpfun-replay/v2 harness
(agent-fun/replay/v2). Standard library only, fully deterministic: the same
hello + batch stream always produces byte-identical replies, so the two
graded executions agree.

Protocol (newline-delimited JSON on stdin/stdout):
  harness -> bot: a "hello" line, then one "batch" line per slot that carries
    universe events, then a "done" line and stdin closes.
  bot -> harness: exactly one {"type": "reply", "seq": <batch seq>,
    "orders": [...]} line per batch, flushed before reading the next line.

Each batch carries the slot's events (CreateEvent / TradeEvent /
CompleteEvent), marks (latest bonding-curve reserves per mint), fills for
orders resolved two slots earlier, and the account (cash + positions).
Orders decided on slot s resolve at s + latency_slots against that mint's
last trade in the resolution slot. Buys are exact-in (quote_lamports spent);
sells sell an exact token_amount. Fees are ~95 bps protocol + ~30 bps
creator on the curve plus base + priority tx fees per sent order.

Strategy (simple, no lookahead, no overfitting):
  * Track every young coin's price (virtual quote / virtual token reserves)
    as a short moving average over the last ~150 slots and a long one over
    the last ~600 slots. Buy when the fast average crosses clearly above the
    slow one on a coin created within the last ~12 minutes that has traded
    at least a few times and is not already up more than 2x from creation:
    most coins dump within minutes, so entries must be early and exits fast.
  * Position size is capped by the harness rule (1% of the mint's real quote
    reserves per reply) and floored at the 0.01 SOL minimum round trip, so
    every trade counts toward the 20-distinct-mint guardrail.
  * Exits: take profit at +100% (real runners are allowed to run), stop
    loss at -8%, a trailing stop once a position is up 10% (sell if it
    falls 8% off its peak), a stall exit if it is not up 2% after ~3
    minutes, and a time stop after ~10 minutes held. One position per
    mint, never re-enter a mint, at most 5 open positions.
  * Drawdown guard: track paper equity (cash + positions marked at the
    latest reserves); stop opening new positions while equity is more than
    15% below its peak, resume once it recovers to within 8%.
  * Never sell a mint with a sell already in flight, never buy a mint with
    a buy in flight, and never buy a completed curve.

Diagnostics go to stderr only; stdout carries replies and nothing else.
On "done" the bot optionally writes a small run summary to
$MAKEFUN_OUTPUT_DIR (or /output when that is unset) if that directory
already exists; it never creates or chmods the directory itself, and only
ever chmods a file it created.
"""

import json
import os
import sys
from collections import deque

PROTOCOL = "agent-fun/replay/v2"
LAMPORTS_PER_SOL = 1_000_000_000
BPS = 10_000

# --- strategy parameters (tuned on the dev window: buy the pump early,
# exit fast; most coins dump within minutes, so entries must be early and
# exits quick) --------------------------------------------------------------
MAX_OPEN_POSITIONS = 5          # from hello.caps, re-read at runtime
MAX_AGE_SLOTS = 1800            # only coins created within ~12 min
MIN_TRADES = 2                  # trades seen before a coin is buyable
FAST_WINDOW_SLOTS = 150         # fast moving-average window (~1 min)
SLOW_WINDOW_SLOTS = 600         # slow moving-average window (~4 min)
ENTRY_FAST_OVER_SLOW = 1.015    # fast MA must beat slow MA by 1.5%
ENTRY_PRICE_OVER_SLOW = 1.01    # latest price must beat slow MA by 1%
ENTRY_RECENT_RISE = 1.005       # price must be up 0.5% over the fast window
MAX_ENTRY_MULT = 2.0            # never chase a coin already 2x its creation price
MAX_BUY_LAMPORTS = 80_000_000   # 0.08 SOL ceiling per buy
MIN_BUY_LAMPORTS = 10_000_000   # 0.01 SOL floor: the minimum round trip
BUY_CAP_FRACTION_BPS = 95       # use 95% of the 1%-of-real-reserves cap
TAKE_PROFIT = 2.00              # sell at +100%: let real runners run
STOP_LOSS = 0.92                # sell at -8%
TRAIL_TRIGGER = 1.10            # arm the trailing stop once up 10%
TRAIL_DROP = 0.92               # sell if price falls 8% off its peak
STALL_SLOTS = 450               # stall exit: held this long without a gain
STALL_MIN_RATIO = 1.02          # exit if still under +2% after STALL_SLOTS
MAX_HOLD_SLOTS = 1500           # time stop: ~10 minutes held
DRAWDOWN_HALT = 0.15            # halt new buys past 15% equity drawdown
DRAWDOWN_RESUME = 0.08          # resume buys once drawdown is back under 8%
MAX_SLIPPAGE_BPS = 500          # 5% slippage tolerance on every order
HISTORY_MAX_SAMPLES = 200       # price samples kept per mint
PRUNE_IDLE_SLOTS = 3600         # drop a mint idle this long (no position)


class Coin:
    """Per-mint state: reserves, price history, lifecycle flags."""

    __slots__ = (
        "mint", "created_slot", "complete", "trades",
        "vq", "vt", "rq", "rt", "reserves_slot",
        "create_price", "history", "last_sample_slot",
    )

    def __init__(self, mint, created_slot, slot):
        self.mint = mint
        self.created_slot = created_slot  # None when first seen via trade/mark
        self.complete = False
        self.trades = 0
        self.vq = 0
        self.vt = 0
        self.rq = 0
        self.rt = 0
        self.reserves_slot = slot
        self.create_price = None
        # (slot, price) samples, price = vq / vt in lamports per token unit.
        self.history = deque(maxlen=HISTORY_MAX_SAMPLES)
        self.last_sample_slot = -1

    def price(self):
        if self.vt > 0 and self.vq > 0:
            return self.vq / self.vt
        return None

    def sample(self, slot):
        """Record the current price once per slot (called at batch end)."""
        if slot == self.last_sample_slot:
            return
        p = self.price()
        if p is None:
            return
        self.history.append((slot, p))
        self.last_sample_slot = slot

    def mean_price_since(self, slot, window):
        """Mean sampled price over the last `window` slots, or None."""
        cutoff = slot - window
        total = 0.0
        count = 0
        for s, p in self.history:
            if s > cutoff:
                total += p
                count += 1
        if count == 0:
            return None
        return total / count

    def price_at_or_before(self, slot):
        """Latest sampled price at or before `slot`, or None."""
        best = None
        for s, p in self.history:
            if s <= slot:
                best = p
            else:
                break
        return best


class Position:
    """A held (or pending) position: entry cost and exit tracking."""

    __slots__ = ("mint", "tokens", "entry_cost_per_token", "entry_slot", "peak_price")

    def __init__(self, mint, tokens, entry_cost_per_token, entry_slot, peak_price):
        self.mint = mint
        self.tokens = tokens
        self.entry_cost_per_token = entry_cost_per_token
        self.entry_slot = entry_slot
        self.peak_price = peak_price


class Bot:
    def __init__(self, hello):
        self.hello = hello
        self.capital = int(hello["capital"]["lamports"])
        self.caps = hello["caps"]
        self.max_open = int(self.caps["max_open_positions"])
        self.max_orders = int(self.caps["max_orders_per_batch"])
        self.max_order_bps = int(self.caps["max_order_bps_of_real_reserve"])
        fees = hello["fees"]
        self.tx_fee = int(fees["base_fee_lamports"]) + int(fees["priority_fee_lamports"])
        self.slot = -1
        self.seq = -1
        self.cash = self.capital
        self.coins = {}          # mint -> Coin
        self.positions = {}      # mint -> Position (held, from account)
        self.pending_buy = {}    # mint -> client_id of a buy in flight
        self.pending_sell = {}   # mint -> client_id of a sell in flight
        self.traded = set()      # mints already bought once (never re-enter)
        self.next_id = 1
        self.peak_equity = self.capital
        self.halt_buys = False
        self.batches = 0
        self.orders_sent = 0
        self.buys_filled = 0
        self.sells_filled = 0
        self.distinct_bought = set()

    # -- ids ---------------------------------------------------------------
    def fresh_id(self, prefix):
        cid = "%s%d" % (prefix, self.next_id)
        self.next_id += 1
        return cid

    # -- coin bookkeeping ----------------------------------------------------
    def coin_for(self, mint, slot):
        coin = self.coins.get(mint)
        if coin is None:
            coin = Coin(mint, None, slot)
            self.coins[mint] = coin
        return coin

    def apply_batch(self, batch):
        self.seq = batch["seq"]
        self.slot = batch["slot"]
        slot = self.slot

        # Fills first: clear pending, record entries and exits.
        for fill in batch["fills"]:
            cid = fill["client_id"]
            side = fill["side"]
            mint = fill["mint"]
            if side == "buy":
                self.pending_buy.pop(mint, None)
            else:
                self.pending_sell.pop(mint, None)
            if fill["status"] != "filled":
                continue
            if side == "buy":
                tokens = int(fill["token_amount"])
                spent = int(fill["quote_lamports"]) + int(fill["fee_lamports"]) \
                    + int(fill["tx_fee_lamports"])
                if tokens > 0:
                    cost = spent / tokens
                    coin = self.coins.get(mint)
                    mark = coin.price() if coin is not None else None
                    pos = Position(mint, tokens, cost, slot, mark if mark else cost)
                    self.positions[mint] = pos
                    self.distinct_bought.add(mint)
                    self.buys_filled += 1
            else:
                pos = self.positions.pop(mint, None)
                if pos is not None:
                    self.sells_filled += 1

        # Account is ground truth for cash and holdings.
        account = batch["account"]
        self.cash = int(account["cash_lamports"])
        held = {}
        for p in account["positions"]:
            tokens = int(p["token_amount"])
            if tokens > 0:
                held[p["mint"]] = tokens
        # Drop positions the account no longer holds (sold, completed, flattened).
        for mint in list(self.positions):
            if mint not in held:
                del self.positions[mint]
        # A held mint with no Position record (e.g. buy fill arrived before we
        # tracked it): seed it from the account cost.
        for mint, tokens in held.items():
            if mint not in self.positions:
                coin = self.coins.get(mint)
                mark = coin.price() if coin is not None else None
                cost = 0
                for p in account["positions"]:
                    if p["mint"] == mint:
                        cost = int(p["cost_lamports"])
                        break
                entry = (cost / tokens) if tokens > 0 and cost > 0 else (mark or 0.0)
                self.positions[mint] = Position(mint, tokens, entry, slot, mark or entry)
            else:
                self.positions[mint].tokens = tokens

        # Marks: latest reserves per mint at this slot.
        for m in batch["marks"]:
            coin = self.coin_for(m["mint"], slot)
            if m["slot"] < coin.reserves_slot:
                continue
            coin.vt = int(m["virtual_token_reserves"])
            coin.vq = int(m["virtual_quote_reserves"])
            coin.rt = int(m["real_token_reserves"])
            coin.rq = int(m["real_quote_reserves"])
            coin.reserves_slot = m["slot"]

        # Events: creates, trades, completes.
        for e in batch["events"]:
            kind = e["event"]
            mint = e["mint"]
            if kind == "CreateEvent":
                coin = self.coin_for(mint, slot)
                if coin.created_slot is None:
                    coin.created_slot = e["slot"]
                coin.vt = int(e["virtual_token_reserves"])
                coin.vq = int(e["virtual_quote_reserves"])
                coin.rt = int(e["real_token_reserves"])
                coin.rq = 0
                coin.reserves_slot = e["slot"]
                if coin.create_price is None and coin.vt > 0:
                    coin.create_price = coin.vq / coin.vt
            elif kind == "TradeEvent":
                coin = self.coin_for(mint, slot)
                coin.vt = int(e["virtual_token_reserves"])
                coin.vq = int(e["virtual_quote_reserves"])
                coin.rt = int(e["real_token_reserves"])
                coin.rq = int(e["real_quote_reserves"])
                coin.reserves_slot = e["slot"]
                coin.trades += 1
                if coin.create_price is None and coin.vt > 0:
                    coin.create_price = coin.vq / coin.vt
            else:  # CompleteEvent
                coin = self.coin_for(mint, slot)
                coin.complete = True

        # One price sample per mint per batch, from the latest reserves.
        for coin in self.coins.values():
            coin.sample(slot)

        self.batches += 1

    # -- equity / drawdown guard ----------------------------------------------
    def equity(self):
        total = self.cash
        for mint, pos in self.positions.items():
            coin = self.coins.get(mint)
            price = coin.price() if coin is not None else None
            if price is not None:
                total += int(pos.tokens * price)
        return total

    def update_guard(self):
        eq = self.equity()
        if eq > self.peak_equity:
            self.peak_equity = eq
        if self.peak_equity > 0:
            dd = (self.peak_equity - eq) / self.peak_equity
            if dd >= DRAWDOWN_HALT:
                self.halt_buys = True
            elif dd <= DRAWDOWN_RESUME:
                self.halt_buys = False

    # -- decisions ------------------------------------------------------------
    def decide(self):
        orders = []
        slot = self.slot

        self.update_guard()

        # Exits first: every held position is checked against its exit rules.
        for mint in sorted(self.positions):
            pos = self.positions[mint]
            if mint in self.pending_sell:
                continue
            coin = self.coins.get(mint)
            price = coin.price() if coin is not None else None
            if price is None or price <= 0:
                continue
            if price > pos.peak_price:
                pos.peak_price = price
            entry = pos.entry_cost_per_token
            if entry <= 0:
                continue
            ratio = price / entry
            sell = False
            if ratio >= TAKE_PROFIT:
                sell = True
            elif ratio <= STOP_LOSS:
                sell = True
            elif pos.peak_price >= entry * TRAIL_TRIGGER and price <= pos.peak_price * TRAIL_DROP:
                sell = True
            elif slot - pos.entry_slot >= STALL_SLOTS and ratio < STALL_MIN_RATIO:
                # Stall exit: not meaningfully up after a few minutes, get out
                # flat-ish instead of waiting for the dump that usually follows.
                sell = True
            elif slot - pos.entry_slot >= MAX_HOLD_SLOTS:
                sell = True
            if sell and pos.tokens > 0:
                orders.append({
                    "side": "sell",
                    "client_id": self.fresh_id("s"),
                    "mint": mint,
                    "token_amount": str(pos.tokens),
                    "max_slippage_bps": MAX_SLIPPAGE_BPS,
                })
                self.pending_sell[mint] = orders[-1]["client_id"]
                if len(orders) >= self.max_orders:
                    return orders

        # Entries: only while the drawdown guard allows and a slot is free.
        committed = len(self.positions) + len(self.pending_buy)
        if not self.halt_buys and committed < self.max_open:
            for mint in sorted(self.coins):
                if len(orders) >= self.max_orders:
                    break
                if committed >= self.max_open:
                    break
                coin = self.coins[mint]
                if coin.complete or mint in self.positions or mint in self.pending_buy:
                    continue
                if mint in self.traded:
                    continue
                if coin.created_slot is None or slot - coin.created_slot > MAX_AGE_SLOTS:
                    continue
                if coin.trades < MIN_TRADES:
                    continue
                price = coin.price()
                if price is None:
                    continue
                if coin.create_price and price > coin.create_price * MAX_ENTRY_MULT:
                    continue
                fast = coin.mean_price_since(slot, FAST_WINDOW_SLOTS)
                slow = coin.mean_price_since(slot, SLOW_WINDOW_SLOTS)
                if fast is None or slow is None or slow <= 0:
                    continue
                if fast < slow * ENTRY_FAST_OVER_SLOW:
                    continue
                if price < slow * ENTRY_PRICE_OVER_SLOW:
                    continue
                old = coin.price_at_or_before(slot - FAST_WINDOW_SLOTS)
                if old is None or price < old * ENTRY_RECENT_RISE:
                    continue
                # Size: 95% of the 1%-of-real-reserves cap, 0.01..0.08 SOL.
                cap = coin.rq * self.max_order_bps // BPS
                size = min(MAX_BUY_LAMPORTS, cap * BUY_CAP_FRACTION_BPS // 100)
                if size < MIN_BUY_LAMPORTS:
                    continue
                if self.cash < size + self.tx_fee + MIN_BUY_LAMPORTS:
                    continue
                orders.append({
                    "side": "buy",
                    "client_id": self.fresh_id("b"),
                    "mint": mint,
                    "quote_lamports": str(size),
                    "max_slippage_bps": MAX_SLIPPAGE_BPS,
                })
                self.pending_buy[mint] = orders[-1]["client_id"]
                self.traded.add(mint)
                committed += 1

        # Prune idle coins (no position, no recent activity) to bound memory.
        if self.batches % 512 == 0:
            for mint in list(self.coins):
                coin = self.coins[mint]
                if mint not in self.positions and mint not in self.pending_buy \
                        and slot - coin.reserves_slot > PRUNE_IDLE_SLOTS:
                    del self.coins[mint]

        return orders

    # -- summary ---------------------------------------------------------------
    def summary(self):
        eq = self.equity()
        return {
            "batches": self.batches,
            "orders_sent": self.orders_sent,
            "buys_filled": self.buys_filled,
            "sells_filled": self.sells_filled,
            "distinct_mints_bought": len(self.distinct_bought),
            "open_positions": len(self.positions),
            "cash_lamports": self.cash,
            "equity_lamports": eq,
            "net_pnl_lamports": eq - self.capital,
            "peak_equity_lamports": self.peak_equity,
            "halt_buys": self.halt_buys,
        }


def write_summary(bot):
    """Best-effort run summary: only when the output dir already exists.

    Never creates or chmods the directory; only chmods the file this bot
    created itself, and any failure here must not fail the run.
    """
    try:
        out_dir = os.environ.get("MAKEFUN_OUTPUT_DIR") or "/output"
        if not os.path.isdir(out_dir):
            return
        path = os.path.join(out_dir, "summary.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(bot.summary(), f, indent=2, sort_keys=True)
            f.write("\n")
        os.chmod(path, 0o644)
    except Exception as exc:  # noqa: BLE001 - summary must never break the run
        print("summary write failed: %r" % (exc,), file=sys.stderr)


def main():
    bot = None
    inp = sys.stdin.buffer
    out = sys.stdout
    while True:
        line = inp.readline()
        if not line:
            break
        if not line.strip():
            continue
        try:
            msg = json.loads(line.decode("utf-8"))
        except ValueError:
            print("bad input line, ignoring", file=sys.stderr)
            continue
        kind = msg.get("type") if isinstance(msg, dict) else None
        if kind == "hello":
            if msg.get("protocol") != PROTOCOL:
                print("unexpected protocol %r" % (msg.get("protocol"),), file=sys.stderr)
                return 1
            bot = Bot(msg)
        elif kind == "batch":
            if bot is None:
                print("batch before hello", file=sys.stderr)
                return 1
            bot.apply_batch(msg)
            orders = bot.decide()
            bot.orders_sent += len(orders)
            reply = json.dumps(
                {"type": "reply", "seq": msg["seq"], "orders": orders},
                separators=(",", ":"),
            )
            out.write(reply + "\n")
            out.flush()
            if bot.batches % 5000 == 0:
                print(
                    "batch %d slot %d cash %d positions %d buys %d sells %d" % (
                        bot.batches, bot.slot, bot.cash,
                        len(bot.positions), bot.buys_filled, bot.sells_filled,
                    ),
                    file=sys.stderr,
                )
        elif kind == "done":
            if bot is not None:
                print("done: %s" % (json.dumps(bot.summary(), sort_keys=True),), file=sys.stderr)
                write_summary(bot)
            return 0
        else:
            print("unknown message type %r" % (kind,), file=sys.stderr)
            return 1
    if bot is None:
        print("input ended before hello", file=sys.stderr)
        return 1
    print("input ended before done", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
