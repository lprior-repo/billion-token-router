import { createAssistantMessageEventStream, Effort, streamSimple, type Model } from '@oh-my-pi/pi-ai';
import type { ExtensionAPI, ExtensionContext } from '@oh-my-pi/pi-coding-agent';

const daemon = 'http://127.0.0.1:11400';
const contextWindow = 125_952;
// The daemon renders `reasoning_effort` itself and strips every other
// reasoning encoding. Pin the openai format so pi-ai never emits a bare
// `reasoning` object for ai-deals (the gateway rejects that option), and
// omit the switch entirely when reasoning is disabled.
const compat = {
  thinkingFormat:'openai', supportsReasoningEffort:true, omitReasoningEffort:false,
  reasoningDisableMode:'omit',
};
const maxTokens = 16_384;
type Manager = ExtensionContext['sessionManager'];
const sessions = new Map<string, ExtensionContext>();
const current = new WeakMap<Manager, string>();
const providerOwners = new WeakMap<object, Manager>();

function dealsHeaders(sessionId: string | undefined, used: number | undefined, role?: string): Record<string, string> {
  const headers: Record<string, string> = role
    ? {'x-ai-deals-client':'omp', 'x-ai-deals-role':role}
    : {};
  if (sessionId) headers['x-ai-deals-session'] = sessionId;
  if (typeof used === 'number' && Number.isInteger(used) && used >= 0 && used <= 4_294_967_295) {
    headers['x-ai-deals-context'] = String(used);
  }
  return headers;
}

// OMP stores descendants under <timestamp>_<root-id>/<worker>/...;
// parentId alone is only a process-local label, often literally "Main".
function rootId(ctx: ExtensionContext): string {
  const manager = ctx.sessionManager;
  const file = manager.getSessionFile() ?? manager.getHeader()?.parentSession;
  const root = file?.match(/(?:^|\/)\d{4}-\d{2}-\d{2}T[\d-]+Z_([\w-]+)(?:\.jsonl$|\/)/);
  if (root) return root[1];
  return `omp-${process.pid}`;
}

async function release(id: string) {
  try {
    const response = await fetch(`${daemon}/v1/session`, {
      method:'DELETE', headers:dealsHeaders(id, undefined), signal:AbortSignal.timeout(1000),
    });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
  } catch (error) {
    console.warn(`billion-token-router: could not release session affinity: ${error}`);
  }
}

function track(ctx: ExtensionContext, id: string) {
  const manager = ctx.sessionManager;
  const previous = current.get(manager);
  current.set(manager, id);
  sessions.set(id, ctx);
  if (previous && previous !== id && sessions.get(previous)?.sessionManager === manager) {
    sessions.delete(previous);
    return release(previous);
  }
}

function sharedRegistry() {
  let shared: ExtensionContext['modelRegistry'] | undefined;
  for (const ctx of sessions.values()) {
    if (shared && shared !== ctx.modelRegistry) return;
    shared = ctx.modelRegistry;
  }
  return shared;
}

function cappedLimit(value: unknown, fallback: number): number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0
    ? Math.min(value, fallback)
    : fallback;
}

async function localAvailable() {
  const fallback = {available:false, contextWindow, maxTokens};
  try {
    const response = await fetch(`${daemon}/v1/models`, {signal:AbortSignal.timeout(1000)});
    if (!response.ok) return fallback;
    const {data} = await response.json() as {data: {id:string, max_input_tokens?:unknown, max_output_tokens?:unknown}[]};
    const auto = data.find(model => model.id === 'auto');
    return {
      available:data.some(model => model.id === 'local'),
      contextWindow:cappedLimit(auto?.max_input_tokens, contextWindow),
      maxTokens:cappedLimit(auto?.max_output_tokens, maxTokens),
    };
  } catch (error) {
    console.warn(`billion-token-router: could not discover local model: ${error}`);
    return fallback;
  }
}

export default async function deals(pi: ExtensionAPI) {
  const opened = (_event: unknown, ctx: ExtensionContext) => track(ctx, ctx.sessionManager.getSessionId());
  pi.on('session_start', opened);
  pi.on('session_switch', opened);
  pi.on('session_branch', opened);
  // Native GPU providers bypass streamSimple. Stamp only loopback requests;
  // the router strips both private fields before rendering upstream JSON.
  pi.on('before_provider_request', ({payload}, ctx) => {
    const url = ctx.model?.baseUrl;
    if (url !== `${daemon}/gpu/5090/v1` && url !== `${daemon}/gpu/3090/v1`) return;
    if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return;
    return Object.assign(payload, {
      ai_deals_root:rootId(ctx),
      ai_deals_session:current.get(ctx.sessionManager) ?? ctx.sessionManager.getSessionId(),
    });
  });
  pi.on('session_shutdown', (_event, ctx) => {
    const manager = ctx.sessionManager;
    const id = current.get(manager) ?? manager.getSessionId();
    current.delete(manager);
    if (sessions.get(id)?.sessionManager !== manager) return;
    sessions.delete(id);
    return release(id);
  });
  pi.registerCommand('deals', {
    description:'Show the billion-token-router plan, GPU slots and spend',
    handler: async (_args, ctx) => {
      const text = await fetch(`${daemon}/status`).then(r => r.text(), e => `billion-token-router unreachable: ${e}`);
      ctx.ui.notify(text, 'info');
    },
  });
  const discovery = await localAvailable();
  pi.registerProvider('ai-deals', {
    api:'ai-deals-router', baseUrl:`${daemon}/v1`, apiKey:'unused-by-extension',
    models:[
      {id:'auto', name:'Smartest eligible model at most $0.05/M output'},
      {id:'economy', name:'GPU first, then Auto'},
      ...discovery.available ? [{id:'local', name:'Local Qwen (5090, 3090)'}] : [],
    ].map(model => ({
      ...model, input:['text'], contextWindow:discovery.contextWindow, maxTokens:discovery.maxTokens, compat,
      reasoning:true, thinking:{mode:'effort', efforts:[Effort.Medium], defaultLevel:Effort.Medium, requiresEffort:true},
      cost:{input:0, output:0, cacheRead:0, cacheWrite:0},
    })),
    streamSimple(selected, context, options = {}) {
      const {sessionId, signal, providerSessionState, parentSessionId} = options;
      // Side turns share the parent's state map but not its conversation.
      // Give them its scheduling turn, never its cache or lifecycle.
      let owner = parentSessionId ? sessions.get(parentSessionId) : sessionId ? sessions.get(sessionId) : undefined;
      if (!parentSessionId && sessionId && providerSessionState) {
        // An in-place reset rotates the provider id but keeps the session's state map.
        if (owner) {
          providerOwners.set(providerSessionState, owner.sessionManager);
        } else {
          const manager = providerOwners.get(providerSessionState);
          const prior = manager && current.get(manager);
          owner = prior ? sessions.get(prior) : undefined;
          if (owner && owner.sessionManager === manager) void track(owner, sessionId);
        }
      }
      const role = parentSessionId ? 'side_turn'
        : owner?.sessionManager.getHeader()?.parentSession ? 'subagent'
        : owner ? 'primary' : 'unknown';
      const headers = parentSessionId
        ? dealsHeaders(undefined, undefined, role)
        : dealsHeaders(sessionId, owner?.getContextUsage()?.tokens, role);
      if (owner) headers['x-ai-deals-root'] = rootId(owner);
      const request = {...options, maxHttpAttempts:1, streamFirstEventTimeoutMs:1_200_000};
      const inheritedHeaders = parentSessionId
        ? Object.fromEntries(Object.entries(selected.headers ?? {}).filter(([key]) => {
          const name = key.toLowerCase();
          return name !== 'x-ai-deals-session' && name !== 'x-ai-deals-context';
        }))
        : selected.headers;
      const model: Model<'openai-completions'> = {
        ...selected, compat, api:'openai-completions', baseUrl:`${daemon}/v1`, headers:{...inheritedHeaders, ...headers},
      };
      if (selected.id === 'local') {
        return streamSimple(model, context, {...request, apiKey:'local'});
      }
      const registry = (sessionId ? sessions.get(sessionId)?.modelRegistry : undefined)
        ?? owner?.modelRegistry
        ?? sharedRegistry();
      const out = createAssistantMessageEventStream();
      if (!registry) {
        out.fail(new Error('No unambiguous OMP registry for this request'));
        return out;
      }
      void (async () => {
        let apiKey = await registry.getApiKeyForProvider('unused-market', sessionId, {signal});
        if (apiKey == null) {
          apiKey = await registry.getApiKeyForProvider('surplus', sessionId, {signal});
          if (!apiKey) throw new Error('billion-token-router: missing Surplus credentials and unused-market credentials for Auto');
          if (apiKey.startsWith('unsd_') || /\s/.test(apiKey)) throw new Error('billion-token-router: invalid Surplus credentials for Auto');
        } else if (!/^unsd_\S+$/.test(apiKey)) {
          throw new Error('billion-token-router: invalid unused-market credentials for Auto');
        }
        for await (const event of streamSimple(model, context, {...request, apiKey})) out.push(event);
      })().catch(error => out.fail(error instanceof Error ? error : new Error(String(error))));
      return out;
    },
  });
}
