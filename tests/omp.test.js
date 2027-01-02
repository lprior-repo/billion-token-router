import {afterEach, expect, mock, spyOn, test} from 'bun:test';

// Capture the transport boundary without loading a user's OMP profile or keys.
mock.module('@oh-my-pi/pi-ai', () => ({
  Effort: {Medium:'medium'},
  createAssistantMessageEventStream() {
    const {promise, resolve, reject} = Promise.withResolvers();
    return {result:promise, push:resolve, fail:reject};
  },
  streamSimple(model, _context, options) {
    const request = {headers:model.headers, key:options.apiKey};
    return {result:Promise.resolve(request), async *[Symbol.asyncIterator]() { yield request; }};
  },
}));
const {default:deals} = await import('../omp/index.ts');
afterEach(() => mock.restore());

async function host(ids = ['auto', 'economy', 'local'], auto = {}) {
  const hooks = new Map();
  const released = [];
  spyOn(globalThis, 'fetch').mockImplementation(async (url, opts) => {
    if (url.endsWith('/v1/models')) return Response.json({data:ids.map(id => ({id, ...(id === 'auto' ? auto : {})}))});
    if (opts.method === 'DELETE') released.push(opts.headers['x-ai-deals-session']);
    return new Response(null, {status:204});
  });
  let provider;
  await deals({
    on: (name, handler) => hooks.set(name, handler),
    registerCommand() {},
    registerProvider(_name, config) { provider = config; },
  });
  return {released, models:provider.models, emit: (event, ctx, payload) => hooks.get(event)({payload}, ctx),
    request: (sessionId, providerSessionState, id='auto', parentSessionId, selected={}) =>
      provider.streamSimple({id, ...selected}, {}, {sessionId, providerSessionState, parentSessionId}).result};
}

test.each([['auto', 'economy'], ['auto', 'economy', 'local']])('picker follows router availability: %s', async (...ids) => {
  const {models} = await host(ids);
  expect(models.map(model => model.id)).toEqual(ids);
  for (const model of models) {
    expect(model.contextWindow).toBe(125_952);
    expect(model.maxTokens).toBe(16_384);
    expect(model.thinking.efforts).toEqual(['medium']);
    expect(model.thinking.defaultLevel).toBe('medium');
  }
});

test.each([
  [{max_input_tokens:100_000, max_output_tokens:8_000}, 100_000, 8_000],
  [{max_input_tokens:200_000, max_output_tokens:20_000}, 125_952, 16_384],
  [{}, 125_952, 16_384],
  [{max_input_tokens:0, max_output_tokens:-1}, 125_952, 16_384],
  [{max_input_tokens:1.5, max_output_tokens:'8000'}, 125_952, 16_384],
  [{max_input_tokens:Number.MAX_SAFE_INTEGER + 1, max_output_tokens:Number.POSITIVE_INFINITY}, 125_952, 16_384],
])('discovery applies valid capped auto limits and falls back per field: %s', async (auto, window, tokens) => {
  const {models} = await host(['auto'], auto);
  expect(models[0].contextWindow).toBe(window);
  expect(models[0].maxTokens).toBe(tokens);
});

function worker(root, id, parentSession) {
  return {
    sessionManager: {id, getSessionId() { return this.id; },
      getSessionFile: () => `/sessions/2026-12-19T01-02-03-004Z_${root}/lead/${id}.jsonl`,
      getHeader: () => parentSession ? {parentSession} : undefined},
    getContextUsage: () => ({tokens:123}),
    modelRegistry: {getApiKeyForProvider: async provider => provider === 'surplus' ? 'test-cloud' : undefined},
  };
}

function requestHeaders(role, extra = {}) {
  return {'x-ai-deals-client':'omp', 'x-ai-deals-role':role, ...extra};
}

test('a switched, forked or reset worker remains eligible for cloud and releases only its own affinity', async () => {
  const {emit, request, released} = await host();
  const ctx = worker('root-1', 'original');
  const state = new Map();
  for (const [event, id] of [['session_start','original'], ['session_switch','new'], ['session_branch','fork']]) {
    ctx.sessionManager.id = id;
    await emit(event, ctx);
    const result = await request(id, state);
    expect(result.key).toBe('test-cloud');
    expect(result.headers).toEqual(requestHeaders('primary', {
      'x-ai-deals-session':id, 'x-ai-deals-context':'123', 'x-ai-deals-root':'root-1',
    }));
  }
  expect((await request('reset', state)).key).toBe('test-cloud');
  expect((await request('reset', state, 'local')).key).toBe('local');
  expect(await request('unknown', new Map())).toEqual({
    key:'test-cloud', headers:requestHeaders('unknown', {'x-ai-deals-session':'unknown'}),
  });
  await emit('session_shutdown', ctx);
  expect(released).toEqual(['original','new','fork','reset']);
});

test('thread workers use their own auth identity without inheriting host context or cache', async () => {
  const {emit, request, released} = await host();
  const ctx = worker('host-root', 'host');
  ctx.getContextUsage = () => ({tokens:200000});
  ctx.modelRegistry.getApiKeyForProvider = async (provider, id) => provider === 'surplus' ? `${provider}:${id}` : undefined;
  await emit('session_start', ctx);
  const jobs = Array.from({length:20}, (_, i) => `thread-${i}`);
  const results = await Promise.all(jobs.map(id => request(id, undefined)));
  for (const [i, result] of results.entries()) {
    expect(result).toEqual({
      key:`surplus:${jobs[i]}`, headers:requestHeaders('unknown', {'x-ai-deals-session':jobs[i]}),
    });
  }
  expect(await request('side', undefined, 'auto', 'untracked')).toEqual({
    key:'surplus:side', headers:requestHeaders('side_turn'),
  });
  expect(released).toEqual([]);
  await emit('session_shutdown', ctx);
  expect(released).toEqual(['host']);
  await expect(request('late')).rejects.toThrow('No unambiguous OMP registry');
});

test('an untracked parent does not hide the worker registry or borrow another login', async () => {
  const {emit, request} = await host();
  const main = worker('main-root', 'main');
  const child = worker('worker-root', 'child');
  child.modelRegistry.getApiKeyForProvider = async provider => provider === 'surplus' ? 'child-cloud' : undefined;
  await emit('session_start', main);
  await emit('session_start', child);
  expect(await request('child', new Map(), 'auto', 'untracked')).toEqual({
    key:'child-cloud', headers:requestHeaders('side_turn'),
  });
  expect(await request('child', new Map(), 'auto', 'main')).toEqual({
    key:'child-cloud', headers:requestHeaders('side_turn', {'x-ai-deals-root':'main-root'}),
  });
  child.modelRegistry.getApiKeyForProvider = async () => undefined;
  await expect(request('child', new Map())).rejects.toThrow('missing Surplus credentials');
  expect((await request('child', new Map(), 'local')).key).toBe('local');
  await emit('session_shutdown', child);
  await emit('session_shutdown', main);
});

test('only an unambiguous shared registry can serve an untracked worker', async () => {
  const {emit, request} = await host();
  const first = worker('one', 'first');
  const second = worker('two', 'second');
  await emit('session_start', first);
  await emit('session_start', second);
  await expect(request('untracked')).rejects.toThrow('No unambiguous OMP registry');
  second.modelRegistry = first.modelRegistry;
  expect(await request('untracked')).toEqual({
    key:'test-cloud', headers:requestHeaders('unknown', {'x-ai-deals-session':'untracked'}),
  });
  await emit('session_shutdown', first);
  await emit('session_shutdown', second);
});

test('a completion probe sharing provider state cannot reset the parent cache', async () => {
  const {emit, request, released} = await host();
  const ctx = worker('root-3', 'parent');
  const state = new Map();
  await emit('session_start', ctx);
  await request('parent', state);
  const probe = await request('parent:side:42', state, 'auto', 'parent');
  expect(probe.headers).toEqual(requestHeaders('side_turn', {'x-ai-deals-root':'root-3'}));
  ctx.model = {baseUrl:'http://127.0.0.1:11400/gpu/3090/v1'};
  expect((await emit('before_provider_request', ctx, {})).ai_deals_session).toBe('parent');
  expect((await request('parent', state)).key).toBe('test-cloud');
  expect(released).toEqual([]);
  await emit('session_shutdown', ctx);
  expect(released).toEqual(['parent']);
});

test('side turns strip inherited session and context headers case-insensitively', async () => {
  const {emit, request} = await host();
  const ctx = worker('root-4', 'parent');
  await emit('session_start', ctx);
  const result = await request('child', new Map(), 'auto', 'parent', {
    headers:{
      'X-AI-Deals-Session':'stale',
      'x-AI-dEAls-CoNtExT':'123',
      'X-Custom':'kept',
    },
  });
  expect(result.headers).toEqual(requestHeaders('side_turn', {
    'X-Custom':'kept', 'x-ai-deals-root':'root-4',
  }));
  await emit('session_shutdown', ctx);
});

test('subagents are labeled and context usage is validated as a u32', async () => {
  const {emit, request} = await host();
  const ctx = worker('child-root', 'child', 'parent');
  await emit('session_start', ctx);
  for (const tokens of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, undefined, 4_294_967_296]) {
    ctx.getContextUsage = () => ({tokens});
    expect(await request('child', new Map())).toEqual({
      key:'test-cloud', headers:requestHeaders('subagent', {
        'x-ai-deals-session':'child', 'x-ai-deals-root':'child-root',
      }),
    });
  }
  for (const tokens of [0, 4_294_967_295]) {
    ctx.getContextUsage = () => ({tokens});
    expect((await request('child', new Map())).headers['x-ai-deals-context']).toBe(String(tokens));
  }
  await emit('session_shutdown', ctx);
});

test('GPU pins and Auto share a root across descendants but never leak IDs to another endpoint', async () => {
  const {emit, request} = await host();
  for (const [root, id] of [['first','worker-a'], ['first','worker-b'], ['second','worker-c']]) {
    const ctx = worker(root, id);
    await emit('session_start', ctx);
    expect((await request(id, new Map())).headers['x-ai-deals-root']).toBe(root);
    for (const card of ['5090', '3090']) {
      ctx.model = {baseUrl:`http://127.0.0.1:11400/gpu/${card}/v1`};
      const payload = await emit('before_provider_request', ctx, {messages:[]});
      expect(payload.ai_deals_root).toBe(root);
      expect(payload.ai_deals_session).toBe(id);
    }
    ctx.model = {baseUrl:'https://example.org/gpu/3090/v1'};
    const body = {messages:[]};
    await emit('before_provider_request', ctx, body);
    expect(body).toEqual({messages:[]});
    await emit('session_shutdown', ctx);
  }
});

test.each(['auto', 'economy'])('%s prefers unused-market and checks surplus only when unused-market is absent', async id => {
  const {emit, request} = await host();
  const ctx = worker('fallback-root', 'worker');
  const seen = [];
  const complete = () => request('worker', new Map(), id);
  let unused = 'unsd_synthetic';
  ctx.modelRegistry.getApiKeyForProvider = async (provider, sessionId) => {
    seen.push([provider, sessionId]);
    return provider === 'unused-market' ? unused : 'test-cloud';
  };
  await emit('session_start', ctx);
  expect(await complete()).toEqual({
    key:'unsd_synthetic',
    headers:requestHeaders('primary', {
      'x-ai-deals-session':'worker', 'x-ai-deals-context':'123', 'x-ai-deals-root':'fallback-root',
    }),
  });
  expect(seen.splice(0)).toEqual([['unused-market', 'worker']]);
  unused = undefined;
  expect((await complete()).key).toBe('test-cloud');
  expect(seen.splice(0)).toEqual([['unused-market', 'worker'], ['surplus', 'worker']]);
  for (unused of ['', 'wrong-prefix', 'unsd_', 'unsd_ ']) {
    await expect(complete()).rejects.toThrow('invalid unused-market credentials');
    expect(seen.splice(0)).toEqual([['unused-market', 'worker']]);
  }
  ctx.modelRegistry.getApiKeyForProvider = async provider => provider === 'surplus' ? 'unsd_misplaced' : undefined;
  await expect(complete()).rejects.toThrow('invalid Surplus credentials');
  ctx.modelRegistry.getApiKeyForProvider = async () => undefined;
  await expect(complete()).rejects.toThrow('missing Surplus credentials');
  await emit('session_shutdown', ctx);
});
