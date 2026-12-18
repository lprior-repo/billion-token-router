import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Assignment, isBulk, lease, pinnedPayload, replyBudget, route, type Pin } from './omp/routing';
import type { AssistantMessage, AssistantMessageEvent } from '@oh-my-pi/pi-ai';

function message(model: string): AssistantMessage {
  return {
    role:'assistant', model, provider:'test', api:'openai-completions', content:[],
    stopReason:'stop', timestamp:now, usage:{input:0,output:0,cacheRead:0,cacheWrite:0,totalTokens:0,
      cost:{input:0,output:0,cacheRead:0,cacheWrite:0,total:0}},
  };
}

const now = 2_000_000;
const sale = {model:'deepseek-v4.1-flash-1214',provider_id:'vendor',score:40.64,output_micro:50000,book_ms:now,since_ms:now};
const fixture = {local_score:24.71,at_ms:now,sale};
function withState(run: (file: string) => Promise<void>) {
  const dir = mkdtempSync(join(tmpdir(),'ai-deals-'));
  return run(join(dir,'heartbeat.json')).finally(() => rmSync(dir,{recursive:true}));
}

test('new assignments track sale, expiry, outage, off-sale and renewal without restarting', () => withState(async file => {
  const next = async (time = now) => {
    const result: string[] = [];
    await route(lease(file,time), async target => (async function* () {
      yield {type:'done',reason:'stop',message:message(target.provider)} as const;
    })(), event => { if (event.type === 'done') result.push(event.message.model); }, () => {});
    return result;
  };
  expect(await next()).toEqual(['basalt']);
  writeFileSync(file,JSON.stringify(fixture));
  expect(await next()).toEqual(['surplus']);
  expect(await next(now+90000)).toEqual(['basalt']);
  for (const bad of [{output_micro:50001},{score:34.999},{book_ms:now+1},{model:'not-approved'},
    {since_ms:undefined},{since_ms:0},{since_ms:now+1}]) {
    writeFileSync(file,JSON.stringify({...fixture,sale:{...sale,...bad}}));
    expect(await next()).toEqual(['basalt']);
  }
  for (const state of ['{',JSON.stringify({at_ms:now,sale:null})]) {
    writeFileSync(file,state);
    expect(await next()).toEqual(['basalt']);
  }
  for (const model of ['gpt-6-sol','gpt-6.1-sol','gpt-6.2-sol']) {
    for (const output_micro of [0, 1, 99, 100, 9_999, 10_000, 50_000]) {
      writeFileSync(file,JSON.stringify({...fixture,sale:{...sale,model,output_micro}}));
      expect(await next()).toEqual(['surplus-cheap']);
      expect(lease(file,now)).toMatchObject({id:model,price:output_micro,url:'https://api.surplusintelligence.ai/min99/v1'});
    }
  }
}));

test('new winners do not move active quality, bulk or local assignments', () => withState(async file => {
  const history: (Pin | null)[] = [];
  const start = (time: number, bulk = false) => new Assignment(bulk ? 'bulk' : 'auto',
    lease(file,time,bulk) ?? null, pin => history.push(pin));
  const offline = start(now);
  const october = {...sale,model:'deepseek-v4.1-flash-1017',score:32.4,output_micro:10000};
  writeFileSync(file,JSON.stringify({...fixture,bulk:october}));
  const quality = start(now), bulk = start(now,true);
  const time = now + 60_000;
  const retained = [sale,october].map(s => ({...s,book_ms:time}));
  const winner = {...sale,model:'gpt-6.2-sol',provider_id:'new',score:48,book_ms:time,since_ms:time,output_micro:1000};
  writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:winner,retained}));
  expect(offline.current(file,time)).toBeUndefined();
  expect(quality.current(file,time+40_000)).toMatchObject({id:sale.model,seller:'vendor',issued:time});
  expect(bulk.current(file,time+40_000)?.id).toBe(october.model);
  expect(start(time).current(file,time)?.id).toBe(winner.model);
  expect(start(time,true).current(file,time)?.seller).toBe('new');
  const cheaper = {...retained[0],provider_id:'cheaper',output_micro:2000};
  writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:cheaper,retained}));
  expect(quality.current(file,time)?.seller).toBe('vendor');
  expect(start(time).current(file,time)?.seller).toBe('cheaper');
  writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:cheaper}));
  expect(quality.current(file,time)).toBeUndefined();
  expect(history.at(-1)).toBeNull();
  writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:retained[0]}));
  expect(quality.current(file,time)).toBeUndefined();
  expect(start(time).current(file,time)?.seller).toBe('vendor');
}));

test('expired, interrupted and over-budget renewals permanently retire the assignment', () => withState(async file => {
  for (const update of [{book_ms:now},{since_ms:now+100_000},{output_micro:50001},{score:34}]) {
    writeFileSync(file,JSON.stringify(fixture));
    const history: (Pin | null)[] = [];
    const worker = new Assignment('auto',lease(file,now)!, pin => history.push(pin));
    const time = now+100_000;
    const next = {...sale,book_ms:time};
    writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:{...next,...update}}));
    expect(worker.current(file,time)).toBeUndefined();
    writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:next}));
    expect(worker.current(file,time)).toBeUndefined();
    expect(history).toEqual([{id:sale.model,seller:'vendor',since:now},null]);
  }
}));

test('a rejection retires only its own assignment; no midstream replay or retirement on abort', () => withState(async file => {
  for (const [index,mode] of ['early','partial','abort'].entries()) {
    const attempts: string[] = [];
    const history: (Pin | null)[] = [];
    const time = now + 10_000 + index;
    writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:{...sale,provider_id:'rejection'}}));
    const worker = new Assignment('auto',lease(file,time)!, pin => history.push(pin));
    const sibling = new Assignment('auto',lease(file,time)!, pin => history.push(pin));
    const seen: string[] = [];
    await route(worker.current(file,time), async target => (async function* (): AsyncGenerator<AssistantMessageEvent> {
      attempts.push(target.provider);
      if (target.provider === 'basalt') {
        yield {type:'done',reason:'stop',message:message('local')};
        return;
      }
      if (mode === 'partial') yield {type:'toolcall_start',partial:message('cloud'),contentIndex:0};
      yield {type:'error',reason:mode === 'abort' ? 'aborted' : 'error',error:message('cloud')};
    })(), event => seen.push(event.type), failed => worker.reject(failed));
    expect(attempts).toEqual(mode === 'early' ? ['surplus','basalt'] : ['surplus']);
    expect(seen).toEqual(mode === 'early' ? ['done'] : mode === 'partial' ? ['toolcall_start','error'] : ['error']);
    expect(worker.current(file,time)?.seller).toBe(mode === 'abort' ? 'rejection' : undefined);
    expect(sibling.current(file,time)?.seller).toBe('rejection');
    expect(lease(file,time)?.seller).toBe(mode === 'abort' ? 'rejection' : undefined);
    const resumed = new Assignment('auto',history.at(-1)!, pin => history.push(pin),true);
    expect(resumed.current(file,time)?.seller).toBe(mode === 'abort' ? 'rejection' : undefined);
  }
}));

test('100K context fits local; long prompts reserve template space and never silently truncate', () => {
  expect(replyBudget(100_000,131072)).toBe(16384);
  expect(replyBudget(100_000,131072,2048)).toBe(2048);
  expect(replyBudget(120_000,131072)).toBe(6976);
  expect(replyBudget(120_000,1_000_000)).toBe(6976);
  expect(replyBudget(100_000,110_000)).toBe(5904);
  expect(replyBudget(125_952,131072)).toBe(1024);
  expect(() => replyBudget(125_953,131072)).toThrow('compact');
  expect(() => replyBudget(100_000,98_304)).toThrow('compact');
  for (const used of [NaN,Infinity,-1,2**32,100.5]) {
    expect(() => replyBudget(used,131072)).toThrow('compact');
  }
});

test('bulk starts with the first task; complex and explicitly pinned quality work stay strong', () => {
  for (const agent of ['task','scout','sonic']) {
    expect(isBulk(agent,'auto')).toBe(true);
    expect(isBulk(agent,'quality')).toBe(false);
  }
  expect(isBulk('reviewer','auto')).toBe(false);
});

test('optional routes never send Surplus controls and cannot exceed price limits', () => {
  const pin = {id:'openai/gpt-6-luna',seller:'deals-mart',provider:'deals-mart',url:'https://api.martllm.com/v1',
    effort:'max' as const,issued:now,since:now,price:688};
  expect(pinnedPayload({model:pin.id,provider:{sort:'latency'}},pin)).toEqual({
    model:pin.id,reasoning_effort:'max',provider:{sort:'price',max_price:{prompt:0.0002,completion:0.001}},
  });
  expect(() => pinnedPayload({model:'other'},pin)).toThrow('Unexpected worker model');
  const free = {...pin,id:'z-ai/glm-5.3:free',provider:'openrouter',price:0};
  expect(pinnedPayload({model:free.id},free)).toEqual({model:free.id,reasoning:{effort:'max'},
    provider:{max_price:{prompt:0,completion:0},allow_fallbacks:false}});
});

test('quality floor is 35; October and Luna are bulk-only', () => withState(async file => {
  const quality = {...sale,score:35};
  const bulk = {...sale,model:'deepseek-v4.1-flash-1017',score:32.4,output_micro:12000};
  const store = (primary: typeof sale | null, override: typeof sale | null) =>
    writeFileSync(file,JSON.stringify({...fixture,sale:primary,bulk:override}));
  store(quality,bulk);
  expect(lease(file,now)?.id).toBe(quality.model);
  expect(lease(file,now,true)?.id).toBe(bulk.model);
  expect(lease(file,now+90_000,true)).toBeUndefined();
  store(null,bulk);
  expect(lease(file,now)).toBeUndefined();
  expect(lease(file,now,true)?.price).toBe(12000);
  store(bulk,null);
  expect(lease(file,now)).toBeUndefined();
  expect(lease(file,now,true)).toBeUndefined();
  store(quality,null);
  expect(lease(file,now,true)?.id).toBe(quality.model);
  store(null,{...bulk,model:'glm-5.4'});
  expect(lease(file,now,true)).toBeUndefined();
  const luna = {...sale,model:'gpt-6-luna',score:27.86,output_micro:545};
  store(quality,luna);
  expect(lease(file,now)?.id).toBe(quality.model);
  const deal = lease(file,now,true);
  expect(deal).toMatchObject({id:luna.model,provider:'surplus-cheap',price:545,
    url:'https://api.surplusintelligence.ai/min99/v1',effort:'max'});
  writeFileSync(file,JSON.stringify({...fixture,sale:quality,bulk:{...bulk,output_micro:100},retained:[luna]}));
  expect(lease(file,now,true)?.id).toBe(bulk.model);
  const pins: (Pin|null)[] = [];
  const bulkWorker = new Assignment('bulk',deal,pin => pins.push(pin));
  const qualityWorker = new Assignment('auto',deal,pin => pins.push(pin));
  expect(bulkWorker.current(file,now)?.id).toBe(luna.model);
  expect(qualityWorker.current(file,now)).toBeUndefined();
  store({...luna,score:40},null);
  expect(lease(file,now)).toBeUndefined();
  expect(lease(file,now,true)).toBeUndefined();
  store(null,{...luna,output_micro:50001});
  expect(lease(file,now,true)).toBeUndefined();
}));

test('rejected sale and failed first GPU produce one clean second-GPU response', () => withState(async file => {
  writeFileSync(file,JSON.stringify(fixture));
  const events: string[] = [], failures: number[] = [];
  await route(lease(file,now), async target => (async function* (): AsyncGenerator<AssistantMessageEvent> {
    yield {type:'start',partial:message(target.provider)};
    if (target.provider === 'surplus') yield {type:'error',reason:'error',error:message(target.provider)};
    else if (target.provider === 'basalt') throw new Error('offline');
    else yield {type:'done',reason:'stop',message:message(target.effort)};
  })(), event => events.push(event.type === 'done' ? event.message.model : event.type === 'start' ? event.partial.model : event.type), s => failures.push(s.issued));
  expect(events).toEqual(['local-3090-llama','high']);
  expect(failures).toEqual([now]);
}));

test('no replay after tool output or cancellation', async () => {
  for (const abort of [false,true]) {
    const events: string[] = [];
    await route(undefined, async target => (async function* (): AsyncGenerator<AssistantMessageEvent> {
      if (target.provider !== 'basalt') throw new Error('unexpected replay');
      if (!abort) yield {type:'toolcall_start',partial:message('basalt'),contentIndex:0};
      yield {type:'error',reason:abort?'aborted':'error',error:message('basalt')};
    })(), event => events.push(event.type), () => {});
    expect(events).toEqual(abort?['error']:['toolcall_start','error']);
  }
});
