/**
 * A run parked on a suspending tool in process A is answered with `sendStreamResume()`. The resumed segment calls the
 * suspending tool again, so the run parks a second time. Both processes have a `subscribeToThread()` open on the
 * thread (replicas behind a load balancer, clients on either). Then the run is aborted through process A with the
 * run abort route handler (`POST /agents/:agentId/runs/:runId/abort`), and process B sends the next message.
 *
 *   Case A (bug):     B answers, so the second segment runs and parks in B.
 *                     (1) A's open subscription never gets the second `tool-call-suspended`.
 *                     (2) After the abort through A, B's `sendMessage()` returns `deliver` into the aborted run and
 *                         the message is not answered.
 *   Case B (control): A answers. A's subscription gets the second suspension, and B's next message wakes a new run.
 *
 * Process A is this process; process B is a child process. Both share a libsql file and a RedisStreamsPubSub. The
 * model is a MockLanguageModelV2.
 *
 * Env: REDIS_URL (default redis://127.0.0.1:6379); SETTLE_MS = how long to wait for the next message's answer
 * (default 20000); ABORT_IN = the process the abort goes through (default A); ONLY_CASE_A=1 skips the control.
 *
 * Run: npm run repro:cross-process-resume-suspends-again
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { Mastra } from '@mastra/core/mastra';
import { RequestContext } from '@mastra/core/request-context';
import { LibSQLStore } from '@mastra/libsql';
import { Memory } from '@mastra/memory';
import { RedisStreamsPubSub } from '@mastra/redis-streams';
import { ABORT_AGENT_RUN_ROUTE } from '@mastra/server/handlers/agents';
import corePkg from '@mastra/core/package.json' with { type: 'json' };
import { durableAgent, lastUserText, mockModel, observeThread, sleep, storedMessages } from './shared.ts';

const [role = 'A', baseThread = `thread-${Date.now()}`] = process.argv.slice(2);
const REDIS_URL = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379';
const SETTLE_MS = Number(process.env.SETTLE_MS ?? 20_000);
const ABORT_IN = (process.env.ABORT_IN ?? 'A') as 'A' | 'B';
const TMP = join(import.meta.dirname, '.tmp', 'cross-process-suspends-again');
const resourceId = 'user-1';

// 'chain ...' -> ask_user (call-ask-1); after its answer -> ask_user again (call-ask-2); after that -> 'Done.'.
// Any other message -> 'Reply to: <text>'.
const model = mockModel(prompt => {
  const text = lastUserText(prompt);
  const last = prompt[prompt.length - 1];
  const answers = prompt.filter(m => m.role === 'tool').length;
  if (last?.role === 'tool' || text.startsWith('chain')) {
    if (answers < 2) return { toolCall: { id: `call-ask-${answers + 1}`, name: 'ask_user', args: { question: `Question ${answers + 1}?` } } };
    return { text: 'Done.' };
  }
  return { text: `Reply to: ${text}` };
});

if (role === 'A') {
  rmSync(TMP, { recursive: true, force: true });
  mkdirSync(TMP, { recursive: true });
}
const storage = new LibSQLStore({ id: 'store', url: `file:${join(TMP, 'repro.db')}` });
const memory = new Memory({ storage });
const mastra = new Mastra({
  agents: { agent: durableAgent({ model, memory }) as any },
  storage,
  pubsub: new RedisStreamsPubSub({ url: REDIS_URL, keyPrefix: `repro-again-${baseThread}` }),
  logger: false,
});
const agent: any = mastra.getAgent('agent');

const observers = new Map<string, Awaited<ReturnType<typeof observeThread>>>();

/** Commands either process runs. */
async function handle(cmd: any) {
  const { threadId } = cmd;
  if (cmd.kind === 'observe') {
    observers.set(threadId, await observeThread(agent, resourceId, threadId));
    return true;
  }
  if (cmd.kind === 'log') return observers.get(threadId)?.log ?? [];
  if (cmd.kind === 'send') {
    const accepted: any = await agent.sendMessage(cmd.text, { resourceId, threadId }).accepted;
    return { action: accepted.action, runId: accepted.runId };
  }
  if (cmd.kind === 'suspended') {
    const { runs } = await agent.listSuspendedRuns({ threadId, resourceId });
    return runs.map((r: any) => ({ runId: r.runId, toolCallId: r.toolCalls?.[0]?.toolCallId }));
  }
  if (cmd.kind === 'abort') {
    return ABORT_AGENT_RUN_ROUTE.handler({
      mastra,
      agentId: 'agent',
      runId: cmd.runId,
      requestContext: new RequestContext(),
    } as any);
  }
  if (cmd.kind === 'resume') {
    const res = await agent.sendStreamResume({
      resourceId,
      threadId,
      runId: cmd.runId,
      toolCallId: cmd.toolCallId,
      resumeData: { answer: 'yes' },
    });
    return { accepted: res.accepted };
  }
  throw new Error(`unknown command ${cmd.kind}`);
}

if (role === 'B') {
  process.on('message', async (raw: any) => {
    const cmd = JSON.parse(raw);
    if (cmd.kind === 'exit') {
      await mastra.shutdown();
      process.exit(0);
    }
    try {
      process.send!(JSON.stringify({ id: cmd.id, ok: await handle(cmd) }));
    } catch (e) {
      process.send!(JSON.stringify({ id: cmd.id, error: String(e) }));
    }
  });
  process.send!(JSON.stringify({ id: 'ready' }));
} else {
  const b: ChildProcess = spawn(process.execPath, ['--import', 'tsx', import.meta.filename, 'B', baseThread], {
    stdio: ['inherit', 'inherit', 'inherit', 'ipc'],
  });
  const replies = new Map<string, (msg: any) => void>();
  b.on('message', raw => {
    const msg = JSON.parse(String(raw));
    replies.get(msg.id)?.(msg);
  });
  let seq = 0;
  const inB = (cmd: object): Promise<any> =>
    new Promise((resolve, reject) => {
      const id = String(++seq);
      replies.set(id, msg => (msg.error ? reject(new Error(msg.error)) : resolve(msg.ok)));
      b.send(JSON.stringify({ ...cmd, id }));
    });
  await new Promise(r => replies.set('ready', r));
  const inProcess = (p: 'A' | 'B', cmd: object) => (p === 'B' ? inB(cmd) : handle(cmd));

  async function waitFor<T>(read: () => Promise<T>, ok: (v: T) => boolean, ms: number) {
    const deadline = Date.now() + ms;
    let v = await read();
    while (!ok(v) && Date.now() < deadline) {
      await sleep(100);
      v = await read();
    }
    return v;
  }

  async function scenario(tag: 'case-A' | 'case-B', resumer: 'A' | 'B') {
    const threadId = `${baseThread}-${tag}`;
    await handle({ kind: 'observe', threadId });
    await inB({ kind: 'observe', threadId });

    const started: any = await agent.sendMessage('chain', { resourceId, threadId }).accepted;
    console.log(`  [A] sendMessage('chain') -> ${started.action}`);
    const runId = started.runId;
    const parked1 = await waitFor(() => handle({ kind: 'suspended', threadId }), r => r.length > 0, 10_000);
    console.log(`  parked in A on: ${parked1[0]?.toolCallId}`);
    await sleep(1_000);

    const res = await inProcess(resumer, { kind: 'resume', threadId, runId, toolCallId: 'call-ask-1' });
    console.log(`  [${resumer}] sendStreamResume(call-ask-1) -> ${JSON.stringify(res)}`);
    const parked2 = await waitFor(
      () => handle({ kind: 'suspended', threadId }),
      r => r.some((x: any) => x.toolCallId === 'call-ask-2'),
      10_000,
    );
    console.log(`  parked again on: ${parked2.map((r: any) => r.toolCallId).join(', ') || 'none'}`);
    await sleep(3_000);

    const suspendedIn = (log: string[]) => log.filter(l => l.startsWith('tool-call-suspended'));
    const logA: string[] = await handle({ kind: 'log', threadId });
    const logB: string[] = await inB({ kind: 'log', threadId });
    console.log(`  (1) suspensions seen by A's subscription: ${JSON.stringify(suspendedIn(logA))}`);
    console.log(`      suspensions seen by B's subscription: ${JSON.stringify(suspendedIn(logB))}`);
    const fresh = await observeThread(agent, resourceId, threadId);
    await sleep(1_000);
    console.log(`      a new subscribeToThread() on A replays call-ask-2: ${fresh.log.includes('tool-call-suspended(call-ask-2)') ? 'yes' : 'no'}`);
    fresh.close();

    const aborted = await inProcess(ABORT_IN, { kind: 'abort', runId });
    console.log(`  [${ABORT_IN}] POST /agents/agent/runs/:runId/abort -> ${JSON.stringify(aborted)}`);
    await sleep(1_000);
    const statuses = (log: string[]) => log.filter(l => l.startsWith('thread-run-status'));
    console.log(`      run statuses seen by A: ${JSON.stringify(statuses(await handle({ kind: 'log', threadId })))}`);
    console.log(`      run statuses seen by B: ${JSON.stringify(statuses(await inB({ kind: 'log', threadId })))}`);
    const parkedAfter = async (p: 'A' | 'B') => JSON.stringify((await inProcess(p, { kind: 'suspended', threadId })).map((r: any) => r.toolCallId));
    console.log(`      listSuspendedRuns() in A: ${await parkedAfter('A')}, in B: ${await parkedAfter('B')}`);

    const next = await inB({ kind: 'send', threadId, text: 'next message' });
    const into = next.runId === runId ? ' (the aborted run)' : ' (a new run)';
    console.log(`  (2) [B] sendMessage('next message') -> ${next.action}${into}`);
    const t0 = Date.now();
    const answered = await waitFor(
      () => storedMessages(memory, resourceId, threadId),
      m => m.some((s: string) => s.includes('Reply to: next message')),
      SETTLE_MS,
    );
    const ok = answered.some((s: string) => s.includes('Reply to: next message'));
    console.log(`      answered: ${ok ? `yes, after ${((Date.now() - t0) / 1000).toFixed(1)} s` : `no, not within ${SETTLE_MS / 1000} s`}`);
    console.log(`      stored messages: ${JSON.stringify(answered)}`);
  }

  console.log(`@mastra/core ${corePkg.version}, RedisStreamsPubSub, libsql file; processes A (this) and B (child)`);
  console.log(`\nCase A: the run parks in A, B answers, the resumed segment parks again in B`);
  await scenario('case-A', 'B');
  if (!process.env.ONLY_CASE_A) {
    console.log(`\nCase B (control): the run parks in A, A answers, the resumed segment parks again in A`);
    await scenario('case-B', 'A');
  }

  b.send(JSON.stringify({ kind: 'exit' }));
  await new Promise(r => b.on('exit', r));
  await mastra.shutdown();
  process.exit(0);
}
