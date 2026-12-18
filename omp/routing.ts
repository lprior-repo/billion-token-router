import { readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import type { AssistantMessageEvent } from '@oh-my-pi/pi-ai';

const october = 'deepseek-v4.1-flash-1017';
const luna = 'gpt-6-luna';
const providers: Record<string, string> = {
  [october]: 'surplus',
  [luna]: 'surplus-cheap',
  'deepseek-v4.1-flash-1214': 'surplus', 'glm-5.4': 'surplus',
  'gpt-6.2-sol': 'surplus-cheap', 'gpt-6.1-sol': 'surplus-cheap', 'gpt-6-sol': 'surplus-cheap',
};
export type Target = { provider: string; id: string; effort: 'high' | 'max'; url: string };
export type Pin = { id: string; seller: string; since: number };
export type Sale = Target & Pin & { issued: number; price: number };
const local: Target[] = [
  {provider:'basalt', id:'qwen4-35b-a3b', effort:'max', url:'http://127.0.0.1:11000/v1'},
  {provider:'local-3090-llama', id:'qwen4-35b-a3b', effort:'high', url:'http://127.0.0.1:11001/v1'},
];
const file = join(process.env.XDG_STATE_HOME || join(homedir(), '.local/state'), 'ai-deals', 'heartbeat.json');

// OMP may register an entire batch before its first spawn, or launch items as they stream.
export function isBulk(itemIndex: number | undefined, spawnKey: string | undefined,
  jobs: readonly {type: string; id: string; agentId?: string}[]): boolean {
  if (itemIndex !== undefined && itemIndex >= 3) return true;
  let earlier = 0;
  for (const job of jobs) {
    if (job.type !== 'task') continue;
    if (spawnKey && (job.agentId === spawnKey || job.id === spawnKey)) break;
    if (++earlier >= 3) return true;
  }
  return false;
}

export function lease(path = file, now = Date.now(), bulk = false, pin?: Pin): Sale | undefined {
  let beat;
  try { beat = JSON.parse(readFileSync(path, 'utf8')); }
  catch { return; } // Missing or unreadable state can never authorize cloud traffic.
  if (!Number.isSafeInteger(beat?.at_ms) || beat.at_ms > now) return;
  const override = bulk && beat.bulk && now - beat.bulk.book_ms < 90_000;
  let s = override ? beat.bulk : beat.sale;
  if (pin) {
    const matches = (row: unknown) => row !== null && typeof row === 'object' &&
      'model' in row && row.model === pin.id && 'provider_id' in row && row.provider_id === pin.seller &&
      'since_ms' in row && row.since_ms === pin.since;
    s = matches(beat.sale) ? beat.sale : matches(beat.bulk) ? beat.bulk :
      Array.isArray(beat.retained) ? beat.retained.find(matches) : undefined;
  }
  if (typeof s?.model !== 'string' || !Object.hasOwn(providers, s.model)) return;
  const provider = providers[s.model];
  if (!provider || !Number.isSafeInteger(s.since_ms) || s.since_ms <= 0 || s.since_ms > beat.at_ms
    || !Number.isSafeInteger(s.book_ms) || s.book_ms > beat.at_ms || now - s.book_ms >= 90_000
    || !Number.isSafeInteger(s.output_micro) || s.output_micro < 0 || s.output_micro > 50_000
    || !Number.isFinite(s.score) || s.score < 0 || s.score > 100
    || (s.model === october || s.model === luna ? !bulk || (!pin && !override) : s.score < 35)
    || typeof s.provider_id !== 'string' || !/^[a-zA-Z0-9._-]{1,160}$/.test(s.provider_id)) return;
  const floor = provider === 'surplus' ? 90 : 99;
  return {provider, id:s.model, effort:'max', seller:s.provider_id, issued:beat.at_ms,
    since:s.since_ms, price:s.output_micro, url:`https://api.surplusintelligence.ai/min${floor}/v1`};
}

// Only the identity is persisted. Prices, endpoints and permission to send always come from a fresh book.
export class Assignment {
  private pin: Pin | null;

  constructor(readonly selector: string, initial: Pin | null, private readonly save: (pin: Pin | null) => void,
    restored = false) {
    this.pin = initial && {id:initial.id, seller:initial.seller, since:initial.since};
    if (!restored) save(this.pin);
  }

  current(path = file, now = Date.now()) {
    if (!this.pin) return;
    const sale = lease(path, now, this.selector === 'bulk', this.pin);
    if (!sale) this.retire();
    return sale;
  }

  retire() {
    if (!this.pin) return;
    this.pin = null;
    this.save(null);
  }
}

export const contextWindow = 131072;
export const replyLimit = 16384;

export function replyBudget(used: number, window: number, requested = replyLimit) {
  // Leave room for differences in chat templates and tokenizers at handoff.
  const remaining = Math.min(window, contextWindow) - used - 4096;
  if (!Number.isFinite(remaining) || remaining < 1024) {
    throw new Error('Context too large for a safe handoff; compact the worker context before retrying');
  }
  return Math.min(remaining, requested, replyLimit);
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
  for (const target of targets) {
    signal?.throwIfAborted();
    const last = target === targets.at(-1);
    let started: AssistantMessageEvent | undefined;
    let committed = false;
    try {
      const stream = await attempt(target);
      for await (const event of stream) {
        if (!committed && event.type === 'start') { started = event; continue; }
        if (event.type === 'error' && event.reason !== 'aborted' && !signal?.aborted) {
          if (!committed && !last) break;
          if (target === sale) rejected(sale);
        }
        committed = true;
        if (started) { push(started); started = undefined; }
        push(event);
        if (event.type === 'done' || event.type === 'error') return;
      }
      if (last || committed) throw new Error(`${target.provider} ended without a final response`);
    } catch (error) {
      if (signal?.aborted || (error instanceof Error && error.name === 'AbortError')) throw error;
      if (committed || last) {
        if (target === sale) rejected(sale);
        throw error;
      }
    }
    if (sale && target === sale) rejected(sale);
  }
}
