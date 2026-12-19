import {afterEach, expect, mock, spyOn, test} from 'bun:test';

// Capture the transport boundary without loading a user's OMP profile or keys.
mock.module('@oh-my-pi/pi-ai', () => ({
  Effort: {Max:'max'},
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

function host() {
  const hooks = new Map();
  let provider;
  deals({
    on: (name, handler) => hooks.set(name, handler),
    registerCommand() {},
    registerProvider(_name, config) { provider = config; },
  });
  const released = [];
  spyOn(globalThis, 'fetch').mockImplementation(async (_url, opts) => {
    if (opts.method === 'DELETE') released.push(opts.headers['x-ai-deals-session']);
    return new Response(null, {status:204});
  });
  return {released, emit: (event, ctx, payload) => hooks.get(event)({payload}, ctx),
    request: (sessionId, providerSessionState, id='auto', parentSessionId) =>
      provider.streamSimple({id}, {}, {sessionId, providerSessionState, parentSessionId}).result};
}

function worker(root, id) {
  return {
    sessionManager: {id, getSessionId() { return this.id; },
      getSessionFile: () => `/sessions/2026-12-19T01-02-03-004Z_${root}/lead/${id}.jsonl`},
    getContextUsage: () => ({tokens:123}),
    modelRegistry: {getApiKeyForProvider: async () => 'test-cloud'},
  };
}

test('a switched, forked or reset worker remains eligible for cloud and releases only its own affinity', async () => {
  const {emit, request, released} = host();
  const ctx = worker('root-1', 'original');
  const state = new Map();
  for (const [event, id] of [['session_start','original'], ['session_switch','new'], ['session_branch','fork']]) {
    ctx.sessionManager.id = id;
    await emit(event, ctx);
    const result = await request(id, state);
    expect(result.key).toBe('test-cloud');
    expect(result.headers['x-ai-deals-session']).toBe(id);
    expect(result.headers['x-ai-deals-root']).toBe('root-1');
  }
  expect((await request('reset', state)).key).toBe('test-cloud');
  expect((await request('reset', state, 'local')).key).toBe('local');
  expect((await request('unknown', new Map())).key).toBe('local');
  await emit('session_shutdown', ctx);
  expect(released).toEqual(['original','new','fork','reset']);
});

test('a completion probe sharing provider state cannot reset the parent cache', async () => {
  const {emit, request, released} = host();
  const ctx = worker('root-3', 'parent');
  const state = new Map();
  await emit('session_start', ctx);
  await request('parent', state);
  const probe = await request('parent:side:42', state, 'auto', 'parent');
  expect(probe.headers).toEqual({'x-ai-deals-root':'root-3'});
  ctx.model = {baseUrl:'http://127.0.0.1:11400/gpu/3090/v1'};
  expect((await emit('before_provider_request', ctx, {})).ai_deals_session).toBe('parent');
  expect((await request('parent', state)).key).toBe('test-cloud');
  expect(released).toEqual([]);
  await emit('session_shutdown', ctx);
  expect(released).toEqual(['parent']);
});

test('GPU pins and Auto share a root across descendants but never leak IDs to another endpoint', async () => {
  const {emit, request} = host();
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
