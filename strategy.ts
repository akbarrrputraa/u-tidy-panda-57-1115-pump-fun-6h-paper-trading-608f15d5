// Flow-following strategy for the pump.fun bonding-curve replay (agent-fun/replay/v2).
//
// Idea: on pump.fun most coins die within minutes, so the only repeatable edge available to a
// 2-slot-latency paper trader is short-horizon continuation of *broad* buy flow: many distinct
// wallets pushing net SOL in, price near its recent high, and the creator not dumping. Main
// entries take that filter on young curves whose opening tape is broad and rising, with a
// creator who bought a sane amount at launch and has not sold any of it. Positions are sized
// once, at entry: pyramiding into strength and chasing older curves both bled money on the dev
// window, so neither is done. Exits are mechanical: a stop against cost, a trailing stop
// from the best close value once armed, a partial take-profit, a flow-fade exit, a creator-dump
// exit, and a maximum holding time. Tiny probe round trips on liquid curves keep the distinct-
// mints guardrail (a >=0.01 SOL round trip on >=20 coins) safely met without touching the main
// book's risk budget.
//
// Deterministic: no clock, no randomness, no I/O; iteration only over insertion-ordered maps fed
// by the batch stream, and elapsed time is measured in slots from the first batch.

import type { Batch, Bot, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

export interface Params {
  // launch entry
  launchMinAge: number; // slots since create
  launchMaxAge: number;
  launchMinRq: number; // real SOL reserve window
  launchMaxRq: number;
  launchMinTrades: number;
  launchMinBuyers: number; // distinct non-creator buyers so far
  launchWindow: number; // flow window, slots
  launchMinNet: number; // net SOL in over the window
  launchMinUp: number; // price over create price, minus 1
  launchMaxUp: number;
  launchNearHigh: number; // price at least this share of the window high
  launchMaxSellRatio: number; // sell SOL / buy SOL over the window
  // sizing
  initialSol: number; // first buy of a main position
  addSol: number; // each pyramid add
  maxStakeSol: number; // per position, at cost
  addStepUp: number; // price must be this far above the last buy's decision price to add
  maxMain: number; // main positions open at once
  maxExposureSol: number; // total at cost across main positions
  buySlipBps: number;
  // exits
  stopLoss: number; // close value <= cost * (1 - stopLoss)
  trailArm: number; // trailing stop arms once value reached cost * (1 + trailArm)
  trail: number; // exit when value falls this share below its peak
  tpAt: number; // partial take-profit once value >= cost * (1 + tpAt)
  tpPart: number; // share of tokens sold at the partial take-profit
  fadeWindow: number; // slots
  fadeNet: number; // exit when net flow over fadeWindow < -fadeNet and position is not up much
  devDumpSol: number; // creator sell of at least this (SOL) while holding: exit
  maxHoldLaunch: number; // slots
  cooldown: number; // slots after an exit before the same mint may be re-entered
  maxEntriesPerMint: number;
  // guardrail probes
  probeSol: number;
  probeTargetCoins: number; // distinct round-tripped coins to reach
  probePaceSlots: number; // reach the target by this many slots after the first batch
  probeMinRq: number;
  probeHoldSlots: number; // sell a probe this many slots after its buy was decided
  probeTp: number; // sell a probe early once value >= cost * (1 + probeTp)
  probeStop: number; // sell a probe early once value <= cost * (1 - probeStop)
  // session risk / timing (the final window is 6h ~ 54000 slots)
  sessionSlots: number;
  noNewMainAfter: number; // share of the session
  equityStopSol: number; // stop opening main positions below this equity (of 10 SOL start)
}

export const DEFAULT_PARAMS: Params = {
  launchMinAge: 6,
  launchMaxAge: 900,
  launchMinRq: 2,
  launchMaxRq: 25,
  launchMinTrades: 6,
  launchMinBuyers: 7,
  launchWindow: 40,
  launchMinNet: 1.8,
  launchMinUp: 0.1,
  launchMaxUp: 1.5,
  launchNearHigh: 0.92,
  launchMaxSellRatio: 0.35,
  initialSol: 0.3,
  addSol: 0.2,
  maxStakeSol: 0.3,
  addStepUp: 0.12,
  maxMain: 4,
  maxExposureSol: 3.0,
  buySlipBps: 1000,
  stopLoss: 0.15,
  trailArm: 0.25,
  trail: 0.3,
  tpAt: 0.2,
  tpPart: 0.7,
  fadeWindow: 25,
  fadeNet: 1.2,
  devDumpSol: 0.5,
  maxHoldLaunch: 350,
  cooldown: 300,
  maxEntriesPerMint: 1,
  probeSol: 0.05,
  probeTargetCoins: 24,
  probePaceSlots: 36000,
  probeMinRq: 20,
  probeHoldSlots: 8,
  probeTp: 0.35,
  probeStop: 0.18,
  sessionSlots: 54000,
  noNewMainAfter: 0.9,
  equityStopSol: 8.8,
};

const LAMPORTS = 1e9;
const CURVE_FEE = 0.0125; // protocol + creator, approx; used only for value estimates

interface TapeTrade {
  slot: number;
  buy: boolean;
  sol: number;
  user: Pubkey;
  price: number; // virtual quote / virtual token, SOL per token unit
}

interface MintInfo {
  createdSlot: number | null;
  creator: Pubkey | null;
  createPrice: number;
  tape: TapeTrade[];
  buyers: Set<Pubkey>;
  devSoldSol: number;
  devBuySol: number; // creator buys in the first slots after create
  entries: number;
  cooldownUntil: number;
  roundTripped: boolean; // a >=0.01 SOL buy that has been sold (guardrail coin)
  probeUsed: boolean;
}

interface PositionInfo {
  kind: 'launch' | 'probe';
  openedSlot: number; // decision slot of the first buy
  lastBuySlot: number;
  lastBuyPrice: number;
  peakValue: number; // best close value seen (SOL)
  tpDone: boolean;
  sellPending: boolean;
  buyPending: boolean;
  spentSol: number; // decided buys, SOL (approx cost before fills report)
}

export function createStrategy(params: Params): Bot {
  const p = params;
  const mints = new Map<Pubkey, MintInfo>();
  const positions = new Map<Pubkey, PositionInfo>();
  let firstSlot = -1;
  let lastProbeSlot = -1e9;

  const info = (mint: Pubkey): MintInfo => {
    let m = mints.get(mint);
    if (m === undefined) {
      m = {
        createdSlot: null, creator: null, createPrice: 0, tape: [], buyers: new Set(),
        devSoldSol: 0, devBuySol: 0, entries: 0, cooldownUntil: 0, roundTripped: false, probeUsed: false,
      };
      mints.set(mint, m);
    }
    return m;
  };

  const priceOf = (state: BotState, mint: Pubkey): number => {
    const c = state.curves.get(mint);
    if (c === undefined || c.virtual_token_reserves === 0n) return 0;
    return Number(c.virtual_quote_reserves) / Number(c.virtual_token_reserves);
  };

  const rqSol = (state: BotState, mint: Pubkey): number => {
    const c = state.curves.get(mint);
    return c === undefined ? 0 : Number(c.real_quote_reserves) / LAMPORTS;
  };

  // What selling the whole holding would roughly return, after curve fees (tx fee excluded).
  const closeValueSol = (state: BotState, mint: Pubkey): number => {
    const pos = state.positions.get(mint);
    const c = state.curves.get(mint);
    if (pos === undefined || c === undefined) return 0;
    const tokens = Number(pos.token_amount);
    const vt = Number(c.virtual_token_reserves);
    const vq = Number(c.virtual_quote_reserves) / LAMPORTS;
    if (tokens <= 0 || vt <= 0) return 0;
    return ((tokens * vq) / (vt + tokens)) * (1 - CURVE_FEE);
  };

  interface Flow { net: number; buys: number; sells: number; buyers: number; high: number; startPrice: number; trades: number }
  const flow = (m: MintInfo, now: number, window: number): Flow => {
    let net = 0, buys = 0, sells = 0, high = 0, startPrice = 0, trades = 0;
    const buyers = new Set<Pubkey>();
    for (const t of m.tape) {
      if (t.slot < now - window) continue;
      trades++;
      if (startPrice === 0) startPrice = t.price;
      if (t.price > high) high = t.price;
      if (t.buy) { net += t.sol; buys += t.sol; if (t.user !== m.creator) buyers.add(t.user); }
      else { net -= t.sol; sells += t.sol; }
    }
    return { net, buys, sells, buyers: buyers.size, high, startPrice, trades };
  };

  const equitySol = (state: BotState): number => {
    let e = Number(state.cash) / LAMPORTS;
    for (const mint of state.positions.keys()) e += closeValueSol(state, mint);
    return e;
  };

  const mainOpen = (): number => {
    let n = 0;
    for (const pos of positions.values()) if (pos.kind !== 'probe') n++;
    return n;
  };

  const exposureSol = (state: BotState): number => {
    let x = 0;
    for (const [mint, pos] of positions) {
      if (pos.kind === 'probe') continue;
      const held = state.positions.get(mint);
      x += held === undefined ? pos.spentSol : Number(held.cost_lamports) / LAMPORTS;
    }
    return x;
  };

  const roundTrippedCoins = (): number => {
    let n = 0;
    for (const m of mints.values()) if (m.roundTripped) n++;
    return n;
  };

  function onBatch(state: BotState, batch: Batch): OrderInput[] {
    const now = batch.slot;
    if (firstSlot < 0) firstSlot = now;
    const elapsed = now - firstSlot;
    const orders: OrderInput[] = [];
    const devDumpNow = new Map<Pubkey, number>();

    // Fold this batch's events into the tapes.
    for (const e of batch.events) {
      const m = info(e.mint);
      if (e.event === 'CreateEvent') {
        m.createdSlot = e.slot;
        m.creator = e.creator;
        const vt = Number(e.virtual_token_reserves);
        // price units: lamports of quote per token unit, matching priceOf's raw ratio
        m.createPrice = vt > 0 ? Number(e.virtual_quote_reserves) / vt : 0;
      } else if (e.event === 'TradeEvent') {
        const vt = Number(e.virtual_token_reserves);
        const price = vt > 0 ? Number(e.virtual_quote_reserves) / vt : 0;
        const sol = Number(e.quote_amount) / LAMPORTS;
        m.tape.push({ slot: e.slot, buy: e.is_buy, sol, user: e.user, price });
        if (m.tape.length > 400) m.tape.splice(0, m.tape.length - 400);
        if (e.is_buy && e.user !== m.creator) m.buyers.add(e.user);
        if (e.is_buy && m.creator !== null && e.user === m.creator && m.createdSlot !== null && e.slot <= m.createdSlot + 3) m.devBuySol += sol;
        if (!e.is_buy && m.creator !== null && e.user === m.creator) {
          m.devSoldSol += sol;
          devDumpNow.set(e.mint, (devDumpNow.get(e.mint) ?? 0) + sol);
        }
      }
    }

    // Fills: clear pending flags; a filled sell of a >=0.01 SOL position marks the guardrail coin.
    for (const f of batch.fills) {
      const pos = positions.get(f.mint);
      if (pos !== undefined) {
        if (f.side === 'buy') pos.buyPending = false;
        if (f.side === 'sell') pos.sellPending = false;
      }
      if (f.side === 'sell' && f.status === 'filled') {
        const m = info(f.mint);
        if (pos !== undefined && pos.spentSol >= 0.01) m.roundTripped = true;
        if (pos !== undefined && !state.positions.has(f.mint)) {
          positions.delete(f.mint);
          m.cooldownUntil = now + p.cooldown;
        }
      }
      if (f.side === 'buy' && f.status !== 'filled' && pos !== undefined && !state.positions.has(f.mint)) {
        positions.delete(f.mint); // entry never landed; free the slot
      }
    }
    // Positions the harness closed (completion / flatten) disappear from the account.
    for (const mint of [...positions.keys()]) {
      const pos = positions.get(mint)!;
      if (!state.positions.has(mint) && !pos.buyPending && !pos.sellPending && now > pos.openedSlot + 4) {
        if (pos.spentSol >= 0.01) info(mint).roundTripped = true;
        positions.delete(mint);
        info(mint).cooldownUntil = now + p.cooldown;
      }
    }

    const sellAll = (mint: Pubkey, pos: PositionInfo): void => {
      const held = state.positions.get(mint);
      if (held === undefined || pos.sellPending || orders.length >= 16) return;
      orders.push({ side: 'sell', mint, token_amount: held.token_amount, max_slippage_bps: 10000 });
      pos.sellPending = true;
    };

    // ---- exits and pyramids on open positions ----
    for (const [mint, pos] of positions) {
      const held = state.positions.get(mint);
      if (held === undefined) continue;
      const cost = Number(held.cost_lamports) / LAMPORTS;
      const value = closeValueSol(state, mint);
      if (value > pos.peakValue) pos.peakValue = value;
      const heldSlots = now - pos.openedSlot;

      if (pos.kind === 'probe') {
        if (
          heldSlots >= p.probeHoldSlots ||
          (cost > 0 && value >= cost * (1 + p.probeTp)) ||
          (cost > 0 && value <= cost * (1 - p.probeStop))
        ) sellAll(mint, pos);
        continue;
      }

      const devDump = devDumpNow.get(mint) ?? 0;
      const fade = flow(info(mint), now, p.fadeWindow);
      const maxHold = p.maxHoldLaunch;
      let exit =
        (cost > 0 && value <= cost * (1 - p.stopLoss)) ||
        (pos.peakValue >= cost * (1 + p.trailArm) && value <= pos.peakValue * (1 - p.trail)) ||
        devDump >= p.devDumpSol ||
        (fade.net < -p.fadeNet && value < cost * 1.15) ||
        heldSlots >= maxHold;
      if (exit) { sellAll(mint, pos); continue; }

      // Partial take-profit, once.
      if (!pos.tpDone && cost > 0 && value >= cost * (1 + p.tpAt) && !pos.sellPending && orders.length < 16) {
        const part = (held.token_amount * BigInt(Math.round(p.tpPart * 10000))) / 10000n;
        if (part > 0n && part < held.token_amount) {
          orders.push({ side: 'sell', mint, token_amount: part, max_slippage_bps: 10000 });
          pos.sellPending = true;
          pos.tpDone = true;
          continue;
        }
      }

      // Pyramid into strength only.
      const price = priceOf(state, mint);
      if (
        !pos.buyPending && !pos.sellPending && orders.length < 16 &&
        pos.spentSol + p.addSol <= p.maxStakeSol + 1e-9 &&
        price >= pos.lastBuyPrice * (1 + p.addStepUp) &&
        fade.net > 0 &&
        exposureSol(state) + p.addSol <= p.maxExposureSol &&
        elapsed < p.sessionSlots * p.noNewMainAfter
      ) {
        const cap = Number(state.maxBuyLamports(mint)) / LAMPORTS;
        const size = Math.min(p.addSol, cap * 0.97);
        if (size >= 0.02 && Number(state.freeCashLamports()) / LAMPORTS > size + 0.01) {
          orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(size * LAMPORTS)), max_slippage_bps: p.buySlipBps });
          pos.buyPending = true;
          pos.lastBuySlot = now;
          pos.lastBuyPrice = price;
          pos.spentSol += size;
        }
      }
    }

    // ---- new main entries ----
    const canOpenMain =
      mainOpen() < p.maxMain &&
      state.committedPositionCount() < state.hello.caps.max_open_positions &&
      elapsed < p.sessionSlots * p.noNewMainAfter &&
      equitySol(state) >= p.equityStopSol &&
      exposureSol(state) + p.initialSol <= p.maxExposureSol;

    if (canOpenMain) {
      // Candidates from this batch's traded mints only: a signal needs fresh tape.
      const seen = new Set<Pubkey>();
      interface Cand { mint: Pubkey; score: number }
      const cands: Cand[] = [];
      for (const e of batch.events) {
        if (e.event !== 'TradeEvent' || seen.has(e.mint)) continue;
        seen.add(e.mint);
        const mint = e.mint;
        if (positions.has(mint)) continue;
        const m = info(mint);
        if (m.entries >= p.maxEntriesPerMint || now < m.cooldownUntil) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete || m.createdSlot === null) continue;
        const age = now - m.createdSlot;
        const rq = rqSol(state, mint);
        const price = priceOf(state, mint);
        if (price <= 0) continue;

        if (age >= p.launchMinAge && age <= p.launchMaxAge && rq >= p.launchMinRq && rq <= p.launchMaxRq) {
          const f = flow(m, now, p.launchWindow);
          const up = m.createPrice > 0 ? price / m.createPrice - 1 : 0;
          if (
            f.trades >= p.launchMinTrades && m.buyers.size >= p.launchMinBuyers &&
            f.net >= p.launchMinNet && up >= p.launchMinUp && up <= p.launchMaxUp &&
            f.high > 0 && price >= f.high * p.launchNearHigh &&
            (f.buys <= 0 || f.sells / f.buys <= p.launchMaxSellRatio) &&
            m.devSoldSol === 0 && m.devBuySol >= 0.2 && m.devBuySol <= 4
          ) {
            cands.push({ mint, score: f.net * Math.min(2, 0.5 + up) });
            continue;
          }
        }
      }
      cands.sort((a, b) => b.score - a.score);
      for (const cand of cands) {
        if (orders.length >= 16 || mainOpen() >= p.maxMain) break;
        if (state.committedPositionCount() + orders.filter((o) => o.side === 'buy').length >= state.hello.caps.max_open_positions) break;
        const cap = Number(state.maxBuyLamports(cand.mint)) / LAMPORTS;
        const size = Math.min(p.initialSol, cap * 0.97);
        if (size < 0.02) continue;
        if (Number(state.freeCashLamports()) / LAMPORTS <= size + 0.01) break;
        orders.push({ side: 'buy', mint: cand.mint, quote_lamports: BigInt(Math.floor(size * LAMPORTS)), max_slippage_bps: p.buySlipBps });
        const m = info(cand.mint);
        m.entries++;
        positions.set(cand.mint, {
          kind: 'launch', openedSlot: now, lastBuySlot: now, lastBuyPrice: priceOf(state, cand.mint),
          peakValue: 0, tpDone: false, sellPending: false, buyPending: true, spentSol: size,
        });
      }
    }

    // ---- guardrail probes ----
    const coins = roundTrippedCoins();
    const paceTarget = Math.min(p.probeTargetCoins, Math.ceil((p.probeTargetCoins * Math.max(elapsed, 1)) / p.probePaceSlots) + 2);
    const probesOpen = [...positions.values()].filter((pos) => pos.kind === 'probe').length;
    if (
      coins < paceTarget && probesOpen < 2 && now - lastProbeSlot >= 30 &&
      state.committedPositionCount() + orders.filter((o) => o.side === 'buy').length < state.hello.caps.max_open_positions &&
      orders.length < 16 && elapsed < p.sessionSlots * 0.96
    ) {
      // Prefer a liquid, still-trading curve we have not round-tripped, newest flow first.
      let best: Pubkey | null = null;
      let bestScore = -1;
      const seen = new Set<Pubkey>();
      for (const e of batch.events) {
        if (e.event !== 'TradeEvent' || seen.has(e.mint)) continue;
        seen.add(e.mint);
        const m = info(e.mint);
        if (m.roundTripped || m.probeUsed || positions.has(e.mint)) continue;
        const curve = state.curves.get(e.mint);
        if (curve === undefined || curve.complete) continue;
        const rq = rqSol(state, e.mint);
        // Late in the session, accept thinner curves rather than miss the guardrail.
        const minRq = elapsed > p.sessionSlots * 0.6 ? 2 : elapsed > p.sessionSlots * 0.35 ? 8 : p.probeMinRq;
        if (rq < minRq) continue;
        const f = flow(m, now, 40);
        const score = f.net + Math.min(rq, 20) * 0.01;
        if (score > bestScore) { bestScore = score; best = e.mint; }
      }
      if (best !== null) {
        const cap = Number(state.maxBuyLamports(best)) / LAMPORTS;
        const size = Math.min(p.probeSol, cap * 0.97);
        if (size >= 0.011 && Number(state.freeCashLamports()) / LAMPORTS > size + 0.01) {
          orders.push({ side: 'buy', mint: best, quote_lamports: BigInt(Math.floor(size * LAMPORTS)), max_slippage_bps: 3000 });
          info(best).probeUsed = true;
          lastProbeSlot = now;
          positions.set(best, {
            kind: 'probe', openedSlot: now, lastBuySlot: now, lastBuyPrice: priceOf(state, best),
            peakValue: 0, tpDone: true, sellPending: false, buyPending: true, spentSol: size,
          });
        }
      }
    }

    return orders;
  }

  return { onBatch };
}
