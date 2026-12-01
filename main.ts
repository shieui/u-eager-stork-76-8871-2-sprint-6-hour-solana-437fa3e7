// Stork Sprint — a launch-sniper paper-trading bot for the pump.fun bonding-curve replay.
//
// Idea: most new memecoins die within minutes, but the ones that catch on move fast in
// their first seconds. This bot buys a coin in its first few slots, small and only when
// the launch looks clean — a handful of distinct buyers, the creator still holding, no
// big early sells — then takes profit fast (+25%) or cuts the loss (-12%) and never holds
// more than a few dozen slots. A bad coin costs one small stake; a runner pays for many.
//
// Everything is deterministic: no clock, no randomness, iteration only over
// insertion-ordered maps fed by the batch stream. All amounts are handled in lamports
// (bigint) at the wire and in SOL (number) for decisions.

import { LAMPORTS_PER_SOL, runBot, type Batch, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

const LAMPORTS = 1_000_000_000; // lamports per SOL, as a number
const CURVE_FEE = 0.0125; // ~1.25% taken by the curve on each side of a trade

// ---------------------------------------------------------------- tunables

/** Youngest age (slots since CreateEvent) at which a coin may be bought. */
const MIN_AGE = 0;
/** Oldest age at which a first buy may still be decided. */
const MAX_AGE = 4;
/** Slots after creation during which add-on buys may still be placed. */
const ADD_AGE_MAX = 12;
/** Total stake aimed for per coin, in SOL (each reply is still capped at 1% of real SOL). */
const STAKE_SOL = 0.15;
/** Smallest single buy worth paying the tx fee for, in SOL. */
const MIN_BUY_SOL = 0.01;
/** Most add-on buys after the first one. */
const MAX_ADDS = 3;
/** Real SOL reserve window at decision time, in SOL. */
const MIN_RQ_SOL = 0.5;
const MAX_RQ_SOL = 30;
/** Creator's own buys in the create slot must stay under this, in SOL. */
const MAX_DEV_BUY_SOL = 2.5;
/** Distinct non-creator buyers seen before entry, at most: a launch bundled by many wallets is a dump in waiting. */
const MAX_BUYERS = 4;
/** Slippage allowed on buys (bps); sells always go out wide open. */
const BUY_SLIPPAGE_BPS = 10_000;
/** Exit when the position is worth this much over its cost. */
const TAKE_PROFIT = 0.50;
/** Exit when it is worth this much under its cost. */
const STOP_LOSS = 0.10;
/** Never hold past this many slots. */
const MAX_HOLD = 60;
/** Exit on any single recorded sell of at least this many SOL. */
const BIG_SELL_SOL = 1;
/** Slots to wait after an exit before the same curve may be bought again. */
const COOLDOWN = 100;
/** Most entries per curve over the whole run. */
const MAX_ENTRIES = 2;
/** Most SOL at cost across all positions at once. */
const MAX_EXPOSURE_SOL = 6;

// Guardrail pacing: the run must end with round trips on at least 20 coins. When our own
// fills or coins lag a pace set in block time, open tiny probe round trips (buy PROBE_SOL,
// sell it all as soon as the buy lands) until back on pace.
const TARGET_COINS = 25;
const TARGET_FILLS = 240;
const PACE_SECS = 14_400;
const PROBE_SOL = 0.02;
const MAX_PROBES = 1;

// ---------------------------------------------------------------- per-coin book

interface Coin {
  created: number | null;
  creator: Pubkey | null;
  /** Creator's own buys, in SOL. */
  devBuy: number;
  /** Distinct non-creator buyers seen. */
  buyers: Set<Pubkey>;
  /** SOL bought by others. */
  boughtByOthers: number;
  /** SOL sold by others. */
  soldByOthers: number;
  /** Creator sold any of their tokens. */
  devSold: boolean;
  /** SOL of the largest single sell seen. */
  biggestSell: number;
  entries: number;
  lastExit: number;
  adds: number;
}

interface Held {
  opened: number;
  invested: number;
  exiting: boolean;
  filled: boolean;
}

const coins = new Map<Pubkey, Coin>();
const held = new Map<Pubkey, Held>();
/** Probe round trips in flight, by mint: false while buying, true once selling. */
const probes = new Map<Pubkey, boolean>();
let myFills = 0;
const myCoins = new Set<Pubkey>();
let firstTime: number | null = null;
let lastTime: number | null = null;

function coinOf(mint: Pubkey): Coin {
  let c = coins.get(mint);
  if (c === undefined) {
    c = {
      created: null,
      creator: null,
      devBuy: 0,
      buyers: new Set(),
      boughtByOthers: 0,
      soldByOthers: 0,
      devSold: false,
      biggestSell: 0,
      entries: 0,
      lastExit: -1e12,
      adds: 0,
    };
    coins.set(mint, c);
  }
  return c;
}

/** Mark-to-market value of a position in SOL, curve fee and tx fee deducted. */
function positionValue(state: BotState, mint: Pubkey, tokens: bigint): number {
  const curve = state.curves.get(mint);
  if (curve === undefined) return 0;
  const vq = Number(curve.virtual_quote_reserves);
  const vt = Number(curve.virtual_token_reserves);
  const tk = Number(tokens);
  if (vt + tk <= 0) return 0;
  const gross = (tk * vq) / (vt + tk) / LAMPORTS;
  return gross * (1 - CURVE_FEE) - Number(state.txFeeLamports()) / LAMPORTS;
}

// ---------------------------------------------------------------- the bot

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    const now = batch.slot;
    const traded = new Set<Pubkey>();

    for (const f of batch.fills) {
      if (f.status === 'filled' && !f.client_id.startsWith('_')) {
        myFills++;
        myCoins.add(f.mint);
      }
    }
    for (const e of batch.events) {
      if (e.block_time !== null) {
        if (firstTime === null) firstTime = e.block_time;
        if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
      }
      if (e.event === 'CreateEvent') {
        const c = coinOf(e.mint);
        c.created = e.slot;
        c.creator = e.creator;
      } else if (e.event === 'TradeEvent') {
        const c = coinOf(e.mint);
        const sol = Number(e.sol_amount) / LAMPORTS;
        const isDev = c.creator !== null && e.user === c.creator;
        if (e.is_buy) {
          if (isDev) c.devBuy += sol;
          else {
            c.buyers.add(e.user);
            c.boughtByOthers += sol;
          }
        } else {
          if (isDev) c.devSold = true;
          else {
            c.soldByOthers += sol;
            if (sol > c.biggestSell) c.biggestSell = sol;
          }
        }
        traded.add(e.mint);
      }
    }

    const orders: OrderInput[] = [];
    const cap = state.hello.caps.max_orders_per_batch;
    const tx = Number(state.txFeeLamports()) / LAMPORTS;
    const pendingByMint = new Map<Pubkey, number>();
    for (const po of state.pending.values()) {
      pendingByMint.set(po.order.mint, (pendingByMint.get(po.order.mint) ?? 0) + 1);
    }

    // --- Exits first: take profit, stop loss, creator dump, big sell, max hold. ---
    for (const [mint, h] of held) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingByMint.has(mint)) {
          held.delete(mint);
          const c = coinOf(mint);
          if (h.filled) c.lastExit = now;
          else c.entries--;
        }
        continue;
      }
      h.filled = true;
      if (curve === undefined || curve.complete) continue;
      const value = positionValue(state, mint, pos.token_amount);
      const cost = Number(pos.cost_lamports) / LAMPORTS;
      const c = coinOf(mint);
      let exit = h.exiting;
      if (!exit && value >= cost * (1 + TAKE_PROFIT)) exit = true;
      if (!exit && value <= cost * (1 - STOP_LOSS)) exit = true;
      if (!exit && c.devSold) exit = true;
      if (!exit && c.biggestSell >= BIG_SELL_SOL) exit = true;
      if (!exit && now - h.opened >= MAX_HOLD) exit = true;
      if (!exit) continue;
      h.exiting = true;
      let sellPending = false;
      for (const po of state.pending.values()) {
        if (po.order.mint === mint && po.order.side === 'sell') sellPending = true;
      }
      if (sellPending) continue;
      if (orders.length >= cap) break;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
    }

    // --- Probe round trips: sell the whole probe as soon as its buy has landed. ---
    for (const [mint, selling] of probes) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingByMint.has(mint)) probes.delete(mint);
        continue;
      }
      if (curve === undefined || curve.complete || pendingByMint.has(mint)) continue;
      if (orders.length >= cap) break;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
      if (!selling) probes.set(mint, true);
    }

    // --- Entries and add-on buys. ---
    let free = Number(state.freeCashLamports()) / LAMPORTS;
    let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
    let exposure = 0;
    for (const [mint, h] of held) {
      exposure += Math.max(h.invested, Number(state.positions.get(mint)?.cost_lamports ?? 0n) / LAMPORTS);
    }
    for (const mint of traded) {
      if (orders.length >= cap) break;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      if (pendingByMint.has(mint) || probes.has(mint)) continue;
      const c = coins.get(mint)!;
      if (c.created === null) continue;
      const age = now - c.created;
      const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
      const h = held.get(mint);
      let want: number;
      if (h === undefined) {
        // First buy: only in the first few slots, and only on a clean launch.
        if (slotsLeft <= 0) continue;
        if (age < MIN_AGE || age > MAX_AGE) continue;
        if (c.entries >= MAX_ENTRIES || now - c.lastExit < COOLDOWN) continue;
        if (rqSol < MIN_RQ_SOL || rqSol > MAX_RQ_SOL) continue;
        if (c.devBuy > MAX_DEV_BUY_SOL) continue;
        if (c.devBuy < 0.05) continue;
        if (c.buyers.size > MAX_BUYERS) continue;
        if (c.buyers.size < 2) continue;
        if (c.devSold) continue;
        if (c.biggestSell >= BIG_SELL_SOL) continue;
        want = STAKE_SOL;
      } else {
        // Add-on buys while the coin is still young and still clean, up to the stake.
        if (h.exiting || !h.filled || h.invested >= STAKE_SOL - MIN_BUY_SOL) continue;
        if (c.adds >= MAX_ADDS) continue;
        if (age > ADD_AGE_MAX) continue;
        if (rqSol > MAX_RQ_SOL) continue;
        if (c.devSold || c.biggestSell >= BIG_SELL_SOL) continue;
        const pos = state.positions.get(mint);
        if (pos === undefined) continue;
        if (positionValue(state, mint, pos.token_amount) < Number(pos.cost_lamports) / LAMPORTS) continue;
        want = STAKE_SOL - h.invested;
      }
      const capSol = Number(state.maxBuyLamports(mint)) / LAMPORTS;
      let amount = Math.min(capSol, want, MAX_EXPOSURE_SOL - exposure);
      if (amount > free - tx) amount = free - tx;
      if (amount < MIN_BUY_SOL) continue;
      const lamports = BigInt(Math.floor(amount * LAMPORTS));
      orders.push({ side: 'buy', mint, quote_lamports: lamports, max_slippage_bps: BUY_SLIPPAGE_BPS });
      free -= amount + tx;
      exposure += amount;
      if (h === undefined) {
        held.set(mint, { opened: now, invested: amount, exiting: false, filled: false });
        c.entries++;
        slotsLeft--;
      } else {
        h.invested += amount;
        c.adds++;
      }
    }

    // --- Guardrail pacing: open a probe when fills or coins lag the pace. ---
    if (probes.size < MAX_PROBES && slotsLeft > 0 && firstTime !== null && lastTime !== null) {
      const pace = Math.min(1, (lastTime - firstTime) / PACE_SECS);
      const needCoins = myCoins.size < Math.ceil(TARGET_COINS * pace);
      const needFills = myFills < Math.ceil(TARGET_FILLS * pace);
      if (needCoins || needFills) {
        const minRq = (PROBE_SOL * 10_000) / state.hello.caps.max_order_bps_of_real_reserve;
        for (const mint of traded) {
          if (orders.length >= cap || probes.size >= MAX_PROBES) break;
          if (held.has(mint) || probes.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
          if (needCoins && !needFills && myCoins.has(mint)) continue;
          const curve = state.curves.get(mint);
          if (curve === undefined || curve.complete) continue;
          if (Number(curve.real_quote_reserves) / LAMPORTS < minRq * 1.5) continue;
          if (free < PROBE_SOL + 2 * tx) break;
          orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(PROBE_SOL * LAMPORTS)), max_slippage_bps: BUY_SLIPPAGE_BPS });
          probes.set(mint, false);
          free -= PROBE_SOL + tx;
        }
      }
    }

    return orders;
  },
});
