import { createAssistantMessageEventStream, Effort, streamSimple, type Model } from '@oh-my-pi/pi-ai';
import { buildModel } from '@oh-my-pi/pi-catalog/build';
import type { ExtensionAPI, ExtensionContext } from '@oh-my-pi/pi-coding-agent';
import { Assignment, contextWindow, isBulk, lease, pinnedPayload, replyBudget, replyLimit, route, type Pin, type Target } from './routing';

// Supplemental models use only the fixed Rust allowlist. Keep them private to the
// adapter so selecting a raw provider cannot bypass the per-request price guard.
const supplementalModels = new Map<string, Model<'openai-completions'>>();
function supplemental(target: Target) {
  const cached = supplementalModels.get(target.id);
  if (cached) return cached;
  const model = buildModel({
    id:target.id, name:target.id, provider:target.provider,
    baseUrl:target.url, api:'openai-completions', input:['text'], reasoning:false,
    contextWindow, maxTokens:replyLimit, cost:{input:0,output:0,cacheRead:0,cacheWrite:0},
  });
  supplementalModels.set(target.id,model);
  return model;
}

// OMP registers the transport process-wide but rebinds this factory for every
// worker. A sibling can replace the callback before its own session_start.
type Spawn = { selector: string; pin: Pin | null };
type Session = {
  ctx: ExtensionContext;
  pending: Map<string, Spawn>;
  assignment?: Assignment;
  mode: 'auto' | 'quality' | 'bulk';
};
const sessions = new Map<string, Session>();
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

function restoredPin(ctx: ExtensionContext, selector: string): unknown {
  const id = ctx.sessionManager.getSessionId();
  const entry = ctx.sessionManager.getBranch().findLast(e => e.type === 'custom' && e.customType === entryType);
  if (entry?.type !== 'custom') return;
  const data = entry.data;
  if (!data || typeof data !== 'object' || !('session' in data) || data.session !== id) return;
  if (!('selector' in data) || data.selector !== selector || !('pin' in data)) return null;
  return data.pin ?? null;
}

export default function deals(pi: ExtensionAPI) {
  const current = (id: string) => {
    if (id !== 'auto' && id !== 'bulk') return;
    return lease(undefined, Date.now(), id === 'bulk');
  };
  const summary = (selector: string, s = current(selector.slice('ai-deals/'.length))) => {
    if (!selector.startsWith('ai-deals/')) return selector;
    const home = '5090 → 3090';
    return s ? `${s.provider}/${s.id} via ${s.seller} ($${s.price / 1e6}/M output) → ${home}` : `Local: ${home}`;
  };
  pi.on('session_start', (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    const session: Session = {ctx, pending:new Map(), mode:'auto'};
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
    const session = sessions.get(ctx.sessionManager.getSessionId());
    const bulk = original === 'ai-deals/auto' && isBulk(event.agent, session?.mode ?? 'auto');
    const selector = bulk ? 'ai-deals/bulk' : original;
    if (!ctx.modelRegistry.find('ai-deals', selector.slice('ai-deals/'.length))) {
      return {block:true, reason:`${selector} unavailable`};
    }
    const model = selector.slice('ai-deals/'.length);
    const sale = current(model);
    if (event.spawnKey) {
      session?.pending.set(event.spawnKey, {selector:model, pin:sale ?? null});
    }
    return {model:bulk ? selector : event.patterns, note:(bulk ? 'Bulk: ' : '') + summary(selector, sale)};
  });
  pi.registerCommand('deals', {
    description:'Show worker routes or choose auto, quality or bulk for new workers in this session',
    handler: async (args, ctx) => {
      const session = sessions.get(ctx.sessionManager.getSessionId());
      if (!session) return;
      const mode = args.trim();
      if (mode === 'auto' || mode === 'quality' || mode === 'bulk') session.mode = mode;
      else if (mode) return ctx.ui.notify('Use /deals [auto|quality|bulk]', 'warning');
      const show = (alias: string) => {
        const m = ctx.models.resolve(alias);
        return m ? `${m.provider}/${m.id}` : 'unavailable';
      };
      const task = show('@task'), smol = show('@smol');
      const describe = (selector:string, agent:string) =>
        summary(selector === 'ai-deals/auto' && isBulk(agent,session.mode) ? 'ai-deals/bulk' : selector);
      ctx.ui.notify(`New assignments (${session.mode}):\nTask: ${describe(task,'task')}\nScout/Sonic: ${describe(smol,'scout')}\nQuality: ${summary('ai-deals/auto')}\nRunning workers keep their route or stay local.`, 'info');
    },
  });
  pi.registerProvider('ai-deals', {
    api:'ai-deals-stream', baseUrl:'http://127.0.0.1', apiKey:'unused-by-extension',
    models:[
      {id:'auto', name:'Highest qualifying intelligence or local Qwen'},
      {id:'bulk', name:'Cheapest qualifying worker or local Qwen'},
      {id:'local', name:'Local Qwen only (5090 → 3090)'},
    ].map(model => ({
      ...model, input:['text'],
      reasoning:true, thinking:{mode:'effort', efforts:[Effort.Max], defaultLevel:Effort.Max, requiresEffort:true},
      contextWindow, maxTokens:replyLimit,
      cost:{input:0,output:0,cacheRead:0,cacheWrite:0},
    })),
    streamSimple(selected, context, options = {}) {
      const out = createAssistantMessageEventStream();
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
      try { budget = replyBudget(used ?? 0, selected.contextWindow ?? 0, maxTokens); }
      catch (error) { out.fail(error instanceof Error ? error : new Error(String(error))); return out; }
      void route(sale, async target => {
        const model = target.key ? supplemental(target) : registry.find(target.provider, target.id);
        if (!model || model.baseUrl !== target.url || model.api !== 'openai-completions') {
          throw new Error(`Unavailable or changed OMP endpoint: ${target.provider}/${target.id}`);
        }
        // Surplus accepts the OpenAI effort field. Native dialect discovery would send
        // separate probe completions before onPayload can enforce the sale's seller pin.
        const remote = sale && target === sale;
        const backend = remote && model.thinking ? {
          ...model, thinking:{...model.thinking, unverified:false, dialectUnverified:false},
        } : model;
        const apiKey = target.key ? process.env[target.key] : await registry.getApiKey(model, sessionId, {signal});
        if (!apiKey) throw new Error(`No authentication for ${target.provider}`);
        signal?.throwIfAborted();
        // Resolve auth separately for every backend. Never forward headers or a retry chain across providers.
        return streamSimple(backend, context, {
          apiKey, sessionId, signal, maxHttpAttempts:1, onResponse,
          maxTokens:replyBudget(used ?? 0, model.contextWindow ?? 0, Math.min(budget, model.maxTokens ?? budget)),
          reasoning:target.key ? undefined : target.effort === 'high' ? Effort.High : Effort.Max,
          onPayload:async (payload, actual, requestSignal) => {
            const body = (await onPayload?.(payload, actual, requestSignal)) ?? payload;
            if (!remote || !sale) return body;
            if (!assignment?.current()) throw new Error('Worker lease ended');
            if (!body || typeof body !== 'object') throw new Error('Invalid worker request');
            return pinnedPayload(body, sale);
          },
        });
      }, event => out.push(event), failed => {
        assignment?.reject(failed);
      }, signal)
        .catch(error => out.fail(error));
      return out;
    },
  });
}
