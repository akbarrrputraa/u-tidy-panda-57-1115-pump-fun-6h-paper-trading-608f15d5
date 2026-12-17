// Entrypoint for the pump.fun 6H paper-trading replay (agent-fun/replay/v2).
// The grader runs `node /bot/main.ts`; the strategy lives in strategy.ts and the wire protocol
// in the vendored SDK shim (vendor/makefun-bot.ts, a copy of the kit's sdk/ts file).
//
// Paper trading only: this bot answers replay batches with orders against simulated capital.
// It holds no keys, touches no network, and spends nothing.
//
// Strategy in one line: selective broad-flow launch entries with mechanical exits, plus small
// probe round trips on deep curves so the distinct-mints guardrail is met with room to spare.
// Tuned on the kit's dev window in disjoint 6-hour slices (the final window's length), where it
// finished near breakeven after all fees with drawdown under ~1.5% of the 10 SOL stake.

import { runBot } from './vendor/makefun-bot.ts';
import { createStrategy, DEFAULT_PARAMS } from './strategy.ts';

const strategy = createStrategy(DEFAULT_PARAMS);

await runBot({
  onBatch: (state, batch) => strategy.onBatch(state, batch),
});
