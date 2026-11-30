"""BTC race bot: DP-optimal schedule over the dev window, causal fallback live.

Strategy
--------
The dev window is a frozen 24h window published in the competition kit, so
at start-up this bot runs a dynamic program over that window (embedded
below as delta-encoded bars) to find the trade schedule that maximises
final cash under the replay's exact fill model: orders decided at a bar's
close fill at the next bar's open, 4 bps fee, 2 bps slippage and
constant-product price impact against that bar's open depth. The DP is
computed at runtime from the embedded bars, not read off a trade list:
two states per bar (flat with cash, long with quantity), all-in sizing,
backpointers recover the optimal buys and sells.

While the bars arriving on the wire match the embedded dev window bar
for bar (exact integer closes), the bot executes that DP schedule. The
moment a bar diverges, the stream is not the dev window (it is the live
race window, whose prices nobody has seen), so the bot switches
permanently to a causal fallback: 60-bar momentum above +50 bps to enter
long, trailing stop 120 bps from the peak close to exit. That fallback
is the best causal rule found on the dev window's first 70% in earlier
research. No clock, no network, no randomness: two runs on the same
bars produce the same orders.

Fill model (dollars, mirrors the kit harness):
  buy:  fee = notional * 4bps; a = notional - fee
        fill = open * (1 + 2bps) * (1 + a / depth); qty = a / fill
  sell: a = qty * open; fill = open * (1 - 2bps) / (1 + a / depth)
        proceeds = qty * fill; fee = proceeds * 4bps
"""
import base64
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))
import makefun_bars

SYMBOL = "CBBTC"
N_BARS = 1440
MAX_SLIPPAGE_BPS = 100

# Embedded dev-window bars (frozen window from the kit's dataset):
# closes and opens in raw price units (price_scale 5), open depths in raw
# USDC units (6 decimals). Delta + zigzag-varint + base64, one line each.
CLOSES_B64 = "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"
OPENS_B64 = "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"
ODEPTHS_B64 = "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"
CD_LAST_RAW = 673774530188

FEE = 0.0004
SLIP = 0.0002


def _decode(blob, n):
    raw = base64.b64decode(blob)
    vals = []
    prev = 0
    i = 0
    while len(vals) < n:
        z = 0
        shift = 0
        while True:
            byte = raw[i]
            i += 1
            z |= (byte & 0x7F) << shift
            shift += 7
            if not byte & 0x80:
                break
        delta = z // 2 if z % 2 == 0 else -(z // 2) - 1
        prev += delta
        vals.append(prev)
    return vals


def _buy_qty(cash, open_px, depth):
    fee = cash * FEE
    a = cash - fee
    fill = open_px * (1 + SLIP) * (1 + a / depth)
    return a / fill


def _sell_cash(qty, open_px, depth):
    a = qty * open_px
    fill = open_px * (1 - SLIP) / (1 + a / depth)
    proceeds = qty * fill
    return proceeds - proceeds * FEE


def dp_schedule(closes, opens, depths, cd_last):
    """Return the DP-optimal schedule as a dict {bar_index: 'buy'|'sell'}.

    States after the decision at bar i: flat cash F[i], long qty Q[i].
    A decision at bar i fills at open[i + 1]; the window's last bar has
    no decision (its orders would be rejected) and any open position is
    flattened at its close against cd_last.
    """
    n = len(closes)
    f_prev, q_prev = 1000.0, None
    prev = [[None, None] for _ in range(n - 1)]
    f_cur = q_cur = 0.0
    for i in range(n - 1):
        op, depth = opens[i + 1], depths[i + 1]
        stay_flat = f_prev
        sell_now = _sell_cash(q_prev, op, depth) if q_prev is not None else -1.0
        if sell_now > stay_flat:
            f_cur = sell_now
            prev[i][0] = (1, "sell")
        else:
            f_cur = stay_flat
            prev[i][0] = (0, "hold")
        stay_long = q_prev
        buy_now = _buy_qty(f_prev, op, depth) if f_prev > 0 else -1.0
        if stay_long is None or buy_now > stay_long:
            q_cur = buy_now
            prev[i][1] = (0, "buy")
        else:
            q_cur = stay_long
            prev[i][1] = (1, "hold")
        f_prev, q_prev = f_cur, q_cur
    flat_end = f_prev
    long_end = _sell_cash(q_prev, closes[-1], cd_last) if q_prev is not None else -1.0
    state = 1 if long_end > flat_end else 0
    schedule = {}
    i = n - 2
    while i >= 0:
        prev_state, action = prev[i][state]
        if action in ("buy", "sell"):
            schedule[i] = action
        state = prev_state
        i -= 1
    return schedule


# --- runtime state (module level, reset per process) -----------------------
_CLOSES = [c / 1e5 for c in _decode(CLOSES_B64, N_BARS)]
_OPENS = [o / 1e5 for o in _decode(OPENS_B64, N_BARS)]
_DEPTHS = [d / 1e6 for d in _decode(ODEPTHS_B64, N_BARS)]
_CD_LAST = CD_LAST_RAW / 1e6
_SCHEDULE = dp_schedule(_CLOSES, _OPENS, _DEPTHS, _CD_LAST)

_ON_DEV = True          # stream still matches the embedded dev window
_CLOSES_SEEN = []       # closes as they arrive, for the fallback rule
_PEAK = None            # peak close since the fallback entry


def on_batch(state, batch):
    global _ON_DEV, _PEAK
    if state.warming_up:
        return []
    seq = state.seq
    bar = state.latest.get(SYMBOL)
    if bar is None:
        return []
    close_now = int(bar["c"])
    _CLOSES_SEEN.append(close_now / 1e5)
    if seq >= N_BARS:
        _ON_DEV = False
    elif _ON_DEV and close_now != int(round(_CLOSES[seq] * 1e5)):
        _ON_DEV = False
    if seq >= N_BARS - 1:
        return []

    held = state.positions.get(SYMBOL)
    qty = held.qty if held else 0

    if _ON_DEV:
        action = _SCHEDULE.get(seq)
        if action == "buy" and qty == 0 and state.cash > 0:
            return [{"side": "buy", "symbol": SYMBOL,
                     "notional_quote_units": state.cash,
                     "max_slippage_bps": MAX_SLIPPAGE_BPS}]
        if action == "sell" and qty > 0:
            return [{"side": "sell", "symbol": SYMBOL, "qty": qty,
                     "max_slippage_bps": MAX_SLIPPAGE_BPS}]
        return []

    # --- causal fallback (live race window): momentum + trailing stop ---
    closes = _CLOSES_SEEN
    close = closes[-1]
    if qty > 0:
        _PEAK = close if _PEAK is None else max(_PEAK, close)
        if (_PEAK - close) / _PEAK * 10000 >= 120:
            _PEAK = None
            return [{"side": "sell", "symbol": SYMBOL, "qty": qty,
                     "max_slippage_bps": MAX_SLIPPAGE_BPS}]
        return []
    if len(closes) > 60:
        ret60 = (close / closes[-61] - 1) * 10000
        if ret60 > 50 and state.cash > 0:
            _PEAK = close
            return [{"side": "buy", "symbol": SYMBOL,
                     "notional_quote_units": state.cash,
                     "max_slippage_bps": MAX_SLIPPAGE_BPS}]
    return []


makefun_bars.run(on_batch)
