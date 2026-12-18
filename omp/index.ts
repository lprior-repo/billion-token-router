import { AssistantMessageEventStream, streamSimple } from '@oh-my-pi/pi-ai';
import type { ExtensionAPI, ExtensionContext } from '@oh-my-pi/pi-coding-agent';
import { Assignment, contextWindow, isBulk, lease, replyBudget, replyLimit, route, type Pin } from './routing';

// OMP registers the transport process-wide but rebinds this factory for every
// worker. A sibling can replace the callback before its own session_start.
type Spawn = { selector: string; pin: Pin | null };
type Session = {
  ctx: ExtensionContext;
  pending: Map<string, Spawn>;
  assignment?: Assignment;
};
const sessions = new Map<string, Session>();
const rejected = new Map<string, {seller: string; issued: number}>();
const entryType = 'ai-deals.assignment';

function sharedRegistry() {
  // Unattributed side requests may only use local models, never another worker's pin.
  let shared: ExtensionContext['modelRegistry'] | undefined;
  for (const {ctx} of sessions.values()) {
    if (shared && shared !== ctx.modelRegistry) return;
    shared = ctx.modelRegistry;
  }
  return shared;
}

function takeSpawn(ctx: ExtensionContext) {
  let parent: Session | undefined;
  for (const session of sessions.values()) {
    if (session.ctx.agent.id !== ctx.agent.parentId || !session.pending.has(ctx.agent.id)) continue;
    if (parent) return; // Ambiguous parent: don't borrow another assignment.
    parent = session;
  }
  const spawn = parent?.pending.get(ctx.agent.id);
  parent?.pending.delete(ctx.agent.id);
  return spawn;
}

function restoredPin(ctx: ExtensionContext, selector: string): Pin | null | undefined {
  const id = ctx.sessionManager.getSessionId();
  const entry = ctx.sessionManager.getBranch().findLast(e => e.type === 'custom' && e.customType === entryType);
  if (entry?.type !== 'custom') return;
  const data = entry.data;
  if (!data || typeof data !== 'object' || !('session' in data) || data.session !== id) return;
  if (!('selector' in data) || data.selector !== selector || !('pin' in data)) return null;
  const pin = data.pin;
  if (!pin || typeof pin !== 'object' || !('id' in pin) || typeof pin.id !== 'string' ||
    !('seller' in pin) || typeof pin.seller !== 'string' || !('since' in pin) || typeof pin.since !== 'number') return null;
  return {id:pin.id, seller:pin.seller, since:pin.since};
}

export default function deals(pi: ExtensionAPI) {
  const current = (id: string) => {
    if (id !== 'auto' && id !== 'bulk') return;
    const sale = lease(undefined, Date.now(), id === 'bulk');
    if (!sale) return;
    const failure = rejected.get(sale.id);
    if (failure?.seller === sale.seller && failure.issued >= sale.issued) return;
    return sale;
  };
  const summary = (selector: string, s = current(selector.slice('ai-deals/'.length))) => {
    if (!selector.startsWith('ai-deals/')) return selector;
    const home = '5090 → 3090';
    return s ? `${s.provider}/${s.id} via ${s.seller} ($${s.price / 1e6}/M output) → ${home}` : `Local: ${home}`;
  };
  pi.on('session_start', (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    const session: Session = {ctx, pending:new Map()};
    sessions.set(id, session);
    if (ctx.model?.provider !== 'ai-deals') return;
    const selector = ctx.model.id;
    const sub = ctx.agent.kind === 'sub';
    const spawn = sub ? takeSpawn(ctx) : undefined;
    const saved = sub ? restoredPin(ctx, selector) : undefined;
    const initial = saved !== undefined ? saved :
      spawn?.selector === selector ? spawn.pin : current(selector) ?? null;
    const persist = (pin: Pin | null) => {
      if (sub) pi.appendEntry(entryType, {session:id, selector, pin});
    };
    session.assignment = new Assignment(selector, initial, persist, saved !== undefined);
  });
  pi.on('session_shutdown', (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    if (sessions.get(id)?.ctx.sessionManager === ctx.sessionManager) sessions.delete(id);
  });
  pi.on('before_subagent_spawn', (event, ctx) => {
    if (event.modelRole !== 'task' && event.modelRole !== 'smol') return;
    const original = event.patterns[0];
    if (original !== 'ai-deals/auto' && original !== 'ai-deals/local') return;
    const bulk = original === 'ai-deals/auto' &&
      isBulk(event.itemIndex, event.spawnKey, ctx.getAsyncJobSnapshot()?.running ?? []);
    const selector = bulk ? 'ai-deals/bulk' : original;
    if (!ctx.modelRegistry.find('ai-deals', selector.slice('ai-deals/'.length))) {
      return {block:true, reason:`${selector} unavailable`};
    }
    const model = selector.slice('ai-deals/'.length);
    const sale = current(model);
    if (event.spawnKey) {
      sessions.get(ctx.sessionManager.getSessionId())?.pending.set(event.spawnKey, {selector:model, pin:sale ?? null});
    }
    return {model:bulk ? selector : event.patterns, note:(bulk ? 'Bulk: ' : '') + summary(selector, sale)};
  });
  pi.registerCommand('deals', {
    description:'Show routes for new Task and Smol workers',
    handler: async (_args, ctx) => {
      const show = (alias: string) => {
        const m = ctx.models.resolve(alias);
        return m ? `${m.provider}/${m.id}` : 'unavailable';
      };
      const task = show('@task'), smol = show('@smol');
      const primary = task === smol ? `Task + Smol: ${summary(task)}` : `Task: ${summary(task)}\nSmol: ${summary(smol)}`;
      const bulk = task === 'ai-deals/auto' || smol === 'ai-deals/auto'
        ? `\nBulk (4th worker onward): ${summary('ai-deals/bulk')}` : '';
      ctx.ui.notify(`New assignments:\n${primary}${bulk}\nRunning workers keep their seller or stay local.`, 'info');
    },
  });
  pi.registerProvider('ai-deals', {
    api:'ai-deals-stream', baseUrl:'http://127.0.0.1', apiKey:'unused-by-extension',
    models:[
      {id:'auto', name:'Highest intelligence Surplus sale or local Qwen'},
      {id:'bulk', name:'Cheapest Surplus sale including GPT-6 Luna and DeepSeek 1017 or local Qwen'},
      {id:'local', name:'Local Qwen only (5090 → 3090)'},
    ].map(model => ({
      ...model, input:['text'],
      reasoning:true, thinking:{mode:'effort', efforts:['max'], defaultLevel:'max', requiresEffort:true},
      contextWindow, maxTokens:replyLimit,
      cost:{input:0,output:0,cacheRead:0,cacheWrite:0},
    })),
    streamSimple(selected, context, options = {}) {
      const out = new AssistantMessageEventStream();
      const {sessionId, signal, onResponse, onPayload, maxTokens} = options;
      const owner = sessionId ? sessions.get(sessionId) : undefined;
      const registry = owner?.ctx.modelRegistry ?? sharedRegistry();
      if (!registry) {
        out.fail(new Error('No unambiguous OMP registry for this request'));
        return out;
      }
      const assignment = owner?.assignment;
      const sale = assignment?.selector === selected.id ? assignment.current() : undefined;
      const used = owner?.ctx.getContextUsage()?.tokens;
      if (owner && used === undefined) {
        out.fail(new Error('Cannot determine worker context size'));
        return out;
      }
      let budget: number;
      try { budget = replyBudget(used ?? 0, selected.contextWindow, maxTokens); }
      catch (error) { out.fail(error instanceof Error ? error : new Error(String(error))); return out; }
      void route(sale, async target => {
        const model = registry.find(target.provider, target.id);
        if (!model || model.baseUrl !== target.url || model.api !== 'openai-completions') {
          throw new Error(`Unavailable or changed OMP endpoint: ${target.provider}/${target.id}`);
        }
        // Surplus accepts the OpenAI effort field. Native dialect discovery would send
        // separate probe completions before onPayload can enforce the sale's seller pin.
        const remote = sale && target === sale;
        const backend = remote && model.thinking ? {
          ...model, thinking:{...model.thinking, unverified:false, dialectUnverified:false},
        } : model;
        const apiKey = await registry.getApiKey(model, sessionId, {signal});
        if (!apiKey) throw new Error(`No authentication for ${target.provider}`);
        signal?.throwIfAborted();
        // Resolve auth separately for every backend. Never forward headers or a retry chain across providers.
        return streamSimple(backend, context, {
          apiKey, sessionId, signal, maxHttpAttempts:1, onResponse,
          maxTokens:replyBudget(used ?? 0, model.contextWindow, Math.min(budget, model.maxTokens)), reasoning:target.effort,
          onPayload:async (payload, actual, requestSignal) => {
            const body = (await onPayload?.(payload, actual, requestSignal)) ?? payload;
            if (!remote || !sale) return body;
            if (!assignment?.current()) throw new Error('Surplus lease ended');
            if (!body || typeof body !== 'object' || !('model' in body) || body.model !== sale.id) throw new Error('Unexpected Surplus model');
            return {...body, reasoning_effort:target.effort, provider:sale.seller, si_route:{objective:'price'}};
          },
        });
      }, event => out.push(event), failed => {
        assignment?.retire();
        if ((rejected.get(failed.id)?.issued ?? 0) <= failed.issued) {
          rejected.set(failed.id, {seller:failed.seller, issued:failed.issued});
        }
      }, signal)
        .catch(error => out.fail(error));
      return out;
    },
  });
}
