// Paper-trading bot for the make.fun pump.fun replay (protocol agent-fun/replay/v2).
//
// Wire: the harness sends one JSON line per message on stdin (hello, then one batch per slot that
// carries events, then done) and this bot answers every batch with one reply line holding its orders.
//
// Two parts:
//   1. Probes. The competition only ranks bots that close a round trip of at least 0.01 SOL on 20
//      coins, so the bot buys a hair over 0.01 SOL of a quiet coin and sells it as soon as it lands.
//      A quiet curve does not move in the few slots in between, so a probe costs about its fees.
//   2. A small "crowd" sleeve. Study of the dev window showed no signal that beats the 2.5% round
//      trip fee on average; the least bad region was coins that a very broad set of wallets keeps
//      buying. The sleeve buys those in a few tranches, cuts losers fast, takes profit early and
//      stops opening positions once it has lost its budget.
//
// Deterministic: no clock, no randomness, only insertion-ordered maps fed by the batch stream.

import { createInterface } from 'node:readline';

const SOL = 1e9;
const CURVE_FEE = 0.0125;
const TX_FEE_SOL = 0.000105;

// ---- probes
const PROBE_TARGET = 23;
const PROBE_LAMPORTS = 10_600_000;
const PROBE_MIN_RQ = 1.3;
const PROBE_QUIET_SLOTS = 40;
const PROBE_MIN_AGE = 200;
const PROBE_MAX_ACTIVE = 2;
const PROBE_MAX_ATTEMPTS = 3;
const PROBE_RELAX_AFTER = 20_000;
const ROUND_TRIP_MIN = 10_000_000;

// ---- crowd sleeve
const WINDOW = 50;
const MIN_AGE = 150;
const MAX_AGE = 3000;
const MIN_RQ = 20;
const MAX_RQ = 70;
const MIN_BUYERS = 250;
const MIN_WINDOW_BUYERS = 20;
const MIN_WINDOW_NET = 1.0;
const NEAR_HIGH = 0.85;
const STAKE_SOL = 0.2;
const MIN_STAKE_SOL = 0.02;
const MAX_TRANCHES = 2;
const CAP_SHARE = 0.0099;
const BUY_SLIP_BPS = 500;
const STOP = 0.08;
const TAKE_PROFIT = 0.3;
const MAX_HOLD = 3000;
const MAIN_MAX_ACTIVE = 3;
// The sleeve stops opening positions once its realized result falls to -LOSS_BUDGET_SOL, or, after
// it has banked more than LOCK_ABOVE_SOL, once it has given back the share above LOCK_SHARE of its
// best realized result. On rebuilt copies of the dev window the sleeve lost its whole budget, so the
// budget is kept small: it is a bounded bet, not a proven edge.
const LOSS_BUDGET_SOL = 0.08;
const LOCK_ABOVE_SOL = 0.05;
const LOCK_SHARE = 0.5;

interface Tape {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
}

interface Coin {
  mint: string;
  created: number;
  vq: number;
  vt: number;
  rq: number;
  lastSlot: number;
  complete: boolean;
  buyers: Set<string>;
  tape: Tape[];
  peak: number;
  role: 'none' | 'probe' | 'main';
  probeDone: boolean;
  probeAttempts: number;
  mainDone: boolean;
  exiting: boolean;
  tranches: number;
  lastBuySlot: number;
  entrySlot: number;
  boughtOpen: number;
  flowOpen: number;
  pendingBuy: number;
  pendingSell: boolean;
  markVq: number;
  markVt: number;
}

interface Sent {
  mint: string;
  kind: 'buy' | 'sell';
}

const coins = new Map<string, Coin>();
const active = new Map<string, Coin>();
const sent = new Map<string, Sent>();
const counted = new Set<string>();
let orderSeq = 0;
let startSlot = -1;
let maxOpen = 5;
let maxOrders = 16;
let mainRealized = 0;
let mainPeak = 0;

function newCoin(mint: string, slot: number, vq: number, vt: number): Coin {
  return {
    mint,
    created: slot,
    vq,
    vt,
    rq: 0,
    lastSlot: slot,
    complete: false,
    buyers: new Set<string>(),
    tape: [],
    peak: vq / vt,
    role: 'none',
    probeDone: false,
    probeAttempts: 0,
    mainDone: false,
    exiting: false,
    tranches: 0,
    lastBuySlot: -1,
    entrySlot: -1,
    boughtOpen: 0,
    flowOpen: 0,
    pendingBuy: 0,
    pendingSell: false,
    markVq: 0,
    markVt: 0,
  };
}

function applyEvents(events: any[]): Coin[] {
  const touched: Coin[] = [];
  for (const e of events) {
    if (e.event === 'CreateEvent') {
      if (!coins.has(e.mint)) {
        coins.set(e.mint, newCoin(e.mint, e.slot, Number(e.virtual_quote_reserves) / SOL, Number(e.virtual_token_reserves) / 1e6));
      }
    } else if (e.event === 'TradeEvent') {
      const c = coins.get(e.mint);
      if (c === undefined) continue;
      c.vq = Number(e.virtual_quote_reserves) / SOL;
      c.vt = Number(e.virtual_token_reserves) / 1e6;
      c.rq = Number(e.real_quote_reserves) / SOL;
      c.lastSlot = e.slot;
      const price = c.vq / c.vt;
      if (price > c.peak) c.peak = price;
      if (e.is_buy) c.buyers.add(e.user);
      c.tape.push({ slot: e.slot, buy: e.is_buy === true, sol: Number(e.quote_amount) / SOL, user: e.user });
      if (touched.length === 0 || touched[touched.length - 1] !== c) {
        if (!touched.includes(c)) touched.push(c);
      }
    } else if (e.event === 'CompleteEvent') {
      const c = coins.get(e.mint);
      if (c !== undefined) c.complete = true;
    }
  }
  return touched;
}

function trimTape(c: Coin, slot: number): void {
  let drop = 0;
  while (drop < c.tape.length && c.tape[drop].slot <= slot - WINDOW) drop++;
  if (drop > 0) c.tape.splice(0, drop);
}

function applyFills(fills: any[]): void {
  for (const f of fills) {
    const c = coins.get(f.mint);
    const mine = sent.get(f.client_id);
    if (mine !== undefined) sent.delete(f.client_id);
    if (c === undefined) continue;
    const quote = Number(f.quote_lamports);
    const tx = Number(f.tx_fee_lamports);
    if (f.side === 'buy') {
      if (mine !== undefined) c.pendingBuy = Math.max(0, c.pendingBuy - 1);
      if (f.status === 'filled') {
        c.boughtOpen += quote;
        c.flowOpen -= quote + tx;
      } else {
        if (f.status === 'failed') c.flowOpen -= tx;
        if (c.role === 'main') c.tranches = Math.max(0, c.tranches - 1);
      }
    } else {
      if (mine !== undefined) c.pendingSell = false;
      if (f.status === 'filled') c.flowOpen += quote - tx;
      else if (f.status === 'failed') c.flowOpen -= tx;
    }
  }
}

function settle(held: Map<string, any>): void {
  for (const c of [...active.values()]) {
    if (held.has(c.mint) || c.pendingBuy > 0 || c.pendingSell) continue;
    if (c.boughtOpen >= ROUND_TRIP_MIN) counted.add(c.mint);
    if (c.role === 'main') {
      if (c.boughtOpen > 0) {
        c.mainDone = true;
        mainRealized += c.flowOpen / SOL;
      }
    } else if (c.boughtOpen > 0) {
      c.probeDone = true;
    } else {
      c.probeAttempts += 1;
      if (c.probeAttempts >= PROBE_MAX_ATTEMPTS) c.probeDone = true;
    }
    c.role = 'none';
    c.exiting = false;
    c.tranches = 0;
    c.boughtOpen = 0;
    c.flowOpen = 0;
    active.delete(c.mint);
  }
}

function liquidationValue(c: Coin, tokens: number): number {
  const vq = c.markVq > 0 ? c.markVq : c.vq;
  const vt = c.markVt > 0 ? c.markVt : c.vt;
  return ((tokens * vq) / (vt + tokens)) * (1 - CURVE_FEE) - TX_FEE_SOL;
}

function nextId(prefix: string): string {
  orderSeq += 1;
  return prefix + orderSeq;
}

function wantsEntry(c: Coin, slot: number): boolean {
  const age = slot - c.created;
  if (age < MIN_AGE || age > MAX_AGE) return false;
  if (c.rq < MIN_RQ || c.rq > MAX_RQ) return false;
  if (c.buyers.size < MIN_BUYERS) return false;
  if (c.vq / c.vt < c.peak * NEAR_HIGH) return false;
  let net = 0;
  const recent = new Set<string>();
  for (const t of c.tape) {
    net += t.buy ? t.sol : -t.sol;
    if (t.buy) recent.add(t.user);
  }
  return net >= MIN_WINDOW_NET && recent.size >= MIN_WINDOW_BUYERS;
}

function onBatch(batch: any): any[] {
  const slot: number = batch.slot;
  if (startSlot < 0) startSlot = slot;
  const orders: any[] = [];

  applyFills(batch.fills);
  const held = new Map<string, any>();
  for (const p of batch.account.positions) {
    if (p.token_amount !== '0') held.set(p.mint, p);
  }
  for (const m of batch.marks) {
    const c = coins.get(m.mint);
    if (c === undefined) continue;
    c.markVq = Number(m.virtual_quote_reserves) / SOL;
    c.markVt = Number(m.virtual_token_reserves) / 1e6;
  }
  const touched = applyEvents(batch.events);
  for (const c of touched) trimTape(c, slot);
  settle(held);

  let cash = Number(batch.account.cash_lamports) / SOL;

  // exits first: probes leave at once, sleeve positions on stop, take profit or age
  for (const [mint, p] of held) {
    const c = coins.get(mint);
    if (c === undefined || c.pendingSell || c.complete) continue;
    if (orders.length >= maxOrders) break;
    let leave = c.role !== 'main' || c.exiting;
    if (!leave) {
      const tokens = Number(p.token_amount) / 1e6;
      const cost = Number(p.cost_lamports) / SOL;
      const value = liquidationValue(c, tokens);
      if (value < cost * (1 - STOP) || value > cost * (1 + TAKE_PROFIT) || slot - c.entrySlot > MAX_HOLD) leave = true;
    }
    if (!leave) continue;
    if (c.role === 'main') c.exiting = true;
    if (c.role === 'none') {
      c.role = 'probe';
      active.set(mint, c);
    }
    const id = nextId('s');
    orders.push({ side: 'sell', client_id: id, mint, token_amount: p.token_amount, max_slippage_bps: 10000 });
    sent.set(id, { mint, kind: 'sell' });
    c.pendingSell = true;
  }

  // sleeve entries and adds, only on coins that traded in this batch
  let mainActive = 0;
  let probeActive = 0;
  for (const c of active.values()) {
    if (c.role === 'main') mainActive++;
    else probeActive++;
  }
  if (mainRealized > mainPeak) mainPeak = mainRealized;
  const floor = mainPeak > LOCK_ABOVE_SOL ? mainPeak * LOCK_SHARE : -LOSS_BUDGET_SOL;
  const budgetLeft = mainRealized > floor;
  for (const c of touched) {
    if (orders.length >= maxOrders) break;
    if (c.complete || c.mainDone || c.exiting || c.role === 'probe') continue;
    if (c.tranches >= MAX_TRANCHES || slot <= c.lastBuySlot) continue;
    const isNew = c.role === 'none';
    if (isNew && (!budgetLeft || mainActive >= MAIN_MAX_ACTIVE || active.size >= maxOpen)) continue;
    if (!wantsEntry(c, slot)) continue;
    const stake = Math.min(STAKE_SOL, c.rq * CAP_SHARE);
    if (stake < MIN_STAKE_SOL || cash < stake + 0.05) continue;
    const id = nextId('m');
    orders.push({ side: 'buy', client_id: id, mint: c.mint, quote_lamports: String(Math.floor(stake * SOL)), max_slippage_bps: BUY_SLIP_BPS });
    sent.set(id, { mint: c.mint, kind: 'buy' });
    cash -= stake + TX_FEE_SOL;
    c.pendingBuy += 1;
    c.tranches += 1;
    c.lastBuySlot = slot;
    if (isNew) {
      c.role = 'main';
      c.entrySlot = slot;
      active.set(c.mint, c);
      mainActive++;
    }
  }

  // one new probe per batch while the round-trip count is short
  if (counted.size + probeActive < PROBE_TARGET && probeActive < PROBE_MAX_ACTIVE && active.size < maxOpen && orders.length < maxOrders && cash > 0.1) {
    const relaxed = slot - startSlot > PROBE_RELAX_AFTER;
    for (const c of coins.values()) {
      if (c.complete || c.probeDone || c.role !== 'none' || counted.has(c.mint)) continue;
      if (c.rq < PROBE_MIN_RQ) continue;
      if (!relaxed && (slot - c.lastSlot < PROBE_QUIET_SLOTS || slot - c.created < PROBE_MIN_AGE)) continue;
      const id = nextId('p');
      orders.push({ side: 'buy', client_id: id, mint: c.mint, quote_lamports: String(PROBE_LAMPORTS), max_slippage_bps: 10000 });
      sent.set(id, { mint: c.mint, kind: 'buy' });
      c.pendingBuy += 1;
      c.role = 'probe';
      active.set(c.mint, c);
      break;
    }
  }
  return orders;
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
for await (const line of rl) {
  if (line.trim() === '') continue;
  const msg = JSON.parse(line);
  if (msg.type === 'hello') {
    maxOpen = msg.caps.max_open_positions;
    maxOrders = msg.caps.max_orders_per_batch;
  } else if (msg.type === 'batch') {
    const orders = onBatch(msg);
    process.stdout.write(JSON.stringify({ type: 'reply', seq: msg.seq, orders }) + '\n');
  } else if (msg.type === 'done') {
    break;
  }
}
rl.close();
