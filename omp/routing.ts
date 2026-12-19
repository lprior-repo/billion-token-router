import { readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import type { AssistantMessageEvent } from '@oh-my-pi/pi-ai';

import { initSync, Assignment as Worker, Router, configuration, failure, Failure, reply_budget } from './generated/policy.js';

initSync({module:readFileSync(new URL('./generated/policy_bg.wasm', import.meta.url))});
const router = Router.create();
export type Target = { provider: string; id: string; effort: 'high' | 'max' | 'default'; url: string; key?: string };
export type Pin = { id: string; seller: string; since: number };
export type Sale = Target & Pin & { issued: number; price: number; floor?: number };
const config: {
  local:Target[]; contextWindow:number; replyLimit:number;
  sources:{provider:string;key:string}[]; martMaxPrice:{prompt:number;completion:number};
} = JSON.parse(configuration());
for (const {provider,key} of config.sources) {
  router.access(provider, !!process.env[key], process.env.AI_DEALS_PUBLIC === '1');
}
const {local} = config;
export const {contextWindow,replyLimit} = config;
const file = join(process.env.XDG_STATE_HOME || join(homedir(), '.local/state'), 'ai-deals', 'heartbeat.json');
const empty = Buffer.alloc(0);
let last: Buffer | undefined;

function refresh(path: string) {
  let data: Buffer;
  try { data = readFileSync(path); }
  catch { data = empty; }
  if (last?.equals(data)) return;
  router.refresh(data);
  last = data;
}

export function pinnedPayload(body: object, sale: Sale) {
  if (!('model' in body) || body.model !== sale.id) throw new Error('Unexpected worker model');
  switch (sale.provider) {
    case 'deals-mart':
      return {...body, reasoning_effort:sale.effort, provider:{sort:'price', max_price:config.martMaxPrice}};
    case 'openrouter':
      return {...body, reasoning:{effort:sale.effort}, provider:{max_price:{prompt:0,completion:0},allow_fallbacks:false}};
    case 'deals-nim': return body;
    case 'deals-hub': return {...body, reasoning_effort:sale.effort};
    case 'surplus':
      return {...body, reasoning_effort:sale.effort, provider:sale.seller, si_route:{objective:'price'}};
    default: throw new Error('Unexpected worker provider');
  }
}

export function lease(path = file, now = Date.now()): Sale | undefined {
  refresh(path);
  const worker = router.spawn('auto', now);
  try {
    const json = router.current(worker,now);
    return json ? JSON.parse(json) : undefined;
  } finally { worker.free(); }
}

// OMP owns session persistence. Rust owns all lease and rejection transitions.
export class Assignment {
  private readonly worker: Worker;
  private persisted: string | undefined;

  constructor(readonly selector: string, initial: unknown, private readonly save: (pin: Pin | null) => void,
    restored = false) {
    this.worker = Worker.restore(selector,JSON.stringify(initial) ?? 'null');
    this.persisted = this.worker.saved();
    if (!restored) save(JSON.parse(this.persisted ?? 'null'));
  }

  // Rust may re-pin the worker when its lease ends; persist whatever pin it now holds.
  private sync() {
    const pin = this.worker.saved();
    if (pin === this.persisted) return;
    this.persisted = pin;
    this.save(JSON.parse(pin ?? 'null'));
  }

  current(path = file, now = Date.now()): Sale | undefined {
    refresh(path);
    const json = router.current(this.worker,now);
    this.sync();
    return json ? JSON.parse(json) : undefined;
  }

  reject(sale: Sale) {
    router.reject(this.worker,sale.issued);
    this.sync();
  }
}

export function replyBudget(used: number, window: number, requested = replyLimit) {
  const budget = reply_budget(used,window,requested);
  if (!budget) throw new Error('Context too large for a safe handoff; compact the worker context before retrying');
  return budget;
}

// Never replay a stream after exposing a text, thinking, image or tool event.
export async function route(
  sale: Sale | undefined,
  attempt: (target: Target) => Promise<AsyncIterable<AssistantMessageEvent>>,
  push: (event: AssistantMessageEvent) => void,
  rejected: (sale: Sale) => void,
  signal?: AbortSignal,
) {
  const targets = sale ? [sale, ...local] : local;
  attempts: for (const target of targets) {
    signal?.throwIfAborted();
    const last = target === targets.at(-1);
    let started: AssistantMessageEvent | undefined;
    let committed = false;
    try {
      const stream = await attempt(target);
      for await (const event of stream) {
        if (!committed && event.type === 'start') { started = event; continue; }
        if (event.type === 'error') {
          const action = failure(event.reason === 'aborted' || !!signal?.aborted,committed,last);
          if (action !== Failure.Abort && target === sale) rejected(sale);
          if (action === Failure.Retry) continue attempts;
        }
        committed = true;
        if (started) { push(started); started = undefined; }
        push(event);
        if (event.type === 'done' || event.type === 'error') return;
      }
      throw new Error(`${target.provider} ended without a final response`);
    } catch (error) {
      const aborted = !!signal?.aborted || (error instanceof Error && error.name === 'AbortError');
      const action = failure(aborted,committed,last);
      if (action === Failure.Abort) throw error;
      if (target === sale) rejected(sale);
      if (action === Failure.Stop) throw error;
    }
  }
}
