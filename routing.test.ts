import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Assignment, lease, pinnedPayload, replyBudget, route, type Pin } from './omp/routing';
import type { AssistantMessage, AssistantMessageEvent } from '@oh-my-pi/pi-ai';

function message(model: string): AssistantMessage {
  return {
    role:'assistant', model, provider:'test', api:'openai-completions', content:[],
    stopReason:'stop', timestamp:now, usage:{input:0,output:0,cacheRead:0,cacheWrite:0,totalTokens:0,
      cost:{input:0,output:0,cacheRead:0,cacheWrite:0,total:0}},
  };
}

const now = 2_000_000;
const sale = {model:'deepseek-v4.1-flash-1214',provider_id:'vendor',score:40.64,output_micro:5000,
  book_ms:now,since_ms:now,floor:99};
const fixture = {local_score:24.71,at_ms:now,sale};
function withState(run: (file: string) => Promise<void>) {
  const dir = mkdtempSync(join(tmpdir(),'ai-deals-'));
  return run(join(dir,'heartbeat.json')).finally(() => rmSync(dir,{recursive:true}));
}

test('new assignments track sale, expiry, outage and every bad state without restarting', () => withState(async file => {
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
  for (const bad of [{output_micro:10001},{score:24.71},{book_ms:now+1},{model:'not-approved'},
    {since_ms:undefined},{since_ms:0},{since_ms:now+1},{floor:89},{floor:100},{floor:undefined}]) {
    writeFileSync(file,JSON.stringify({...fixture,sale:{...sale,...bad}}));
    expect(await next()).toEqual(['basalt']);
  }
  for (const state of ['{',JSON.stringify({at_ms:now,sale:null})]) {
    writeFileSync(file,state);
    expect(await next()).toEqual(['basalt']);
  }
}));

test('each offer is routed through its own floor up to and including the one-cent cap', () => withState(async file => {
  for (const model of ['gpt-6-sol','gpt-6.1-sol','gpt-6.2-sol','glm-5.4']) {
    for (const floor of [90,95,98,99]) {
      for (const output_micro of [0, 1, 99, 9_999, 10_000]) {
        writeFileSync(file,JSON.stringify({...fixture,sale:{...sale,model,output_micro,floor}}));
        expect(lease(file,now)).toMatchObject({provider:'surplus',id:model,price:output_micro,floor,
          url:`https://api.surplusintelligence.ai/min${floor}/v1`});
      }
    }
  }
}));

test('a pin survives a floor slip; a lost lease re-pins to the next-smartest offer and persists it', () => withState(async file => {
  const history: (Pin | null)[] = [];
  const top = {...sale,model:'gpt-6.2-sol',provider_id:'top',score:57.26,output_micro:9000};
  const next = {...sale,provider_id:'next',score:41.68,output_micro:2000};
  writeFileSync(file,JSON.stringify({...fixture,sale:top,retained:[next]}));
  const worker = new Assignment('auto',lease(file,now)!, pin => history.push(pin));
  expect(worker.current(file,now)).toMatchObject({id:'gpt-6.2-sol',seller:'top',floor:99});

  const time = now + 30_000;
  const slipped = {...top,book_ms:time,floor:98};
  writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:slipped,retained:[{...next,book_ms:time}]}));
  expect(worker.current(file,time)).toMatchObject({seller:'top',floor:98,url:'https://api.surplusintelligence.ai/min98/v1'});
  expect(history).toEqual([{id:'gpt-6.2-sol',seller:'top',since:now}]);

  const over = {...slipped,output_micro:10_001};
  writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:over,retained:[{...next,book_ms:time}]}));
  expect(worker.current(file,time)).toMatchObject({id:next.model,seller:'next',price:2000});
  expect(history.at(-1)).toEqual({id:next.model,seller:'next',since:now});

  writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:over}));
  expect(worker.current(file,time)).toBeUndefined();
  expect(history.at(-1)).toBeNull();
  writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:{...next,book_ms:time}}));
  expect(worker.current(file,time)).toMatchObject({seller:'next'});
  expect(history.at(-1)).toMatchObject({seller:'next',since:now});
}));

test('an assignment created while offline picks up a cloud route once one qualifies', () => withState(async file => {
  const offline = new Assignment('auto',lease(file,now) ?? null, () => {});
  expect(offline.current(file,now)).toBeUndefined();
  writeFileSync(file,JSON.stringify(fixture));
  expect(offline.current(file,now)).toMatchObject({seller:'vendor'});
  const local = new Assignment('local',null, () => {});
  expect(local.current(file,now)).toBeUndefined();
}));

test('a rejection retires only its own seller pin; no midstream replay or retirement on abort', () => withState(async file => {
  for (const [index,mode] of ['early','partial','abort'].entries()) {
    const attempts: string[] = [];
    const history: (Pin | null)[] = [];
    const time = now + 10_000 + index;
    writeFileSync(file,JSON.stringify({...fixture,at_ms:time,sale:{...sale,provider_id:'rejection',book_ms:time,since_ms:time}}));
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

test('requests pin the Surplus seller and never carry other price controls', () => {
  const surplus = {id:'glm-5.4',seller:'vendor',provider:'surplus',url:'https://api.surplusintelligence.ai/min98/v1',
    effort:'max' as const,issued:now,since:now,price:5000};
  expect(pinnedPayload({model:surplus.id,provider:'other'},surplus)).toEqual({
    model:surplus.id,reasoning_effort:'max',provider:'vendor',si_route:{objective:'price'},
  });
  expect(() => pinnedPayload({model:'other'},surplus)).toThrow('Unexpected worker model');
  expect(() => pinnedPayload({model:surplus.id},{...surplus,provider:'surplus-cheap'})).toThrow('Unexpected worker provider');
});

test('optional routes never send Surplus controls and cannot exceed price limits', () => {
  const pin = {id:'openai/gpt-6-luna',seller:'deals-mart',provider:'deals-mart',url:'https://api.martllm.com/v1',
    effort:'max' as const,issued:now,since:now,price:688};
  expect(pinnedPayload({model:pin.id,provider:{sort:'latency'}},pin)).toEqual({
    model:pin.id,reasoning_effort:'max',provider:{sort:'price',max_price:{prompt:0.0002,completion:0.001}},
  });
  const free = {...pin,id:'z-ai/glm-5.3:free',provider:'openrouter',price:0};
  expect(pinnedPayload({model:free.id},free)).toEqual({model:free.id,reasoning:{effort:'max'},
    provider:{max_price:{prompt:0,completion:0},allow_fallbacks:false}});
});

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
