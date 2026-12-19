import { createAssistantMessageEventStream, Effort, streamSimple, type Model } from '@oh-my-pi/pi-ai';
import type { ExtensionAPI, ExtensionContext } from '@oh-my-pi/pi-coding-agent';

const daemon = 'http://127.0.0.1:11400';
const contextWindow = 131_072;
const maxTokens = 16_384;
const sessions = new Map<string, ExtensionContext>();

function dealsHeaders(sessionId: string | undefined, used: number | undefined): Record<string, string> {
  const headers: Record<string, string> = {};
  if (sessionId) headers['x-ai-deals-session'] = sessionId;
  if (used !== undefined) headers['x-ai-deals-context'] = String(used);
  return headers;
}

function routeLocally(selected: {id: string}): boolean {
  return selected.id === 'local';
}

export default function deals(pi: ExtensionAPI) {
  pi.on('session_start', (_event, ctx) => { sessions.set(ctx.sessionManager.getSessionId(), ctx); });
  pi.on('session_shutdown', async (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    if (!sessions.delete(id)) return;
    try {
      await fetch(`${daemon}/v1/session`, {
        method:'DELETE', headers:dealsHeaders(id, undefined), signal:AbortSignal.timeout(1000),
      });
    } catch (error) {
      console.warn(`ai-deals: could not release session affinity: ${error}`);
    }
  });
  pi.registerCommand('deals', {
    description:'Show the ai-deals router plan, GPU slots and spend',
    handler: async (_args, ctx) => {
      const text = await fetch(`${daemon}/status`).then(r => r.text(), e => `ai-deals router unreachable: ${e}`);
      ctx.ui.notify(text, 'info');
    },
  });
  pi.registerProvider('ai-deals', {
    api:'ai-deals-router', baseUrl:`${daemon}/v1`, apiKey:'unused-by-extension',
    models:[
      {id:'auto', name:'Smartest model at most $0.05/M output, else local Qwen'},
      {id:'local', name:'Local Qwen (5090 max, 3090 high)'},
    ].map(model => ({
      ...model, input:['text'], contextWindow, maxTokens,
      reasoning:true, thinking:{mode:'effort', efforts:[Effort.Max], defaultLevel:Effort.Max, requiresEffort:true},
      cost:{input:0, output:0, cacheRead:0, cacheWrite:0},
    })),
    streamSimple(selected, context, options = {}) {
      const {sessionId, signal} = options;
      const owner = sessionId ? sessions.get(sessionId) : undefined;
      const used = owner?.getContextUsage()?.tokens;
      const headers = dealsHeaders(sessionId, used);
      const model: Model<'openai-completions'> = {
        ...selected, api:'openai-completions', baseUrl:`${daemon}/v1`, headers:{...selected.headers, ...headers},
      };
      const registry = owner?.modelRegistry;
      if (!registry || routeLocally(selected)) {
        return streamSimple(model, context, {...options, apiKey:'local', maxHttpAttempts:1});
      }
      const out = createAssistantMessageEventStream();
      void registry.getApiKeyForProvider('surplus', sessionId, {signal})
        .then(async apiKey => {
          for await (const event of streamSimple(model, context, {...options, apiKey:apiKey ?? 'local', maxHttpAttempts:1})) out.push(event);
        })
        .catch(error => out.fail(error instanceof Error ? error : new Error(String(error))));
      return out;
    },
  });
}
