/**
 * A live `subscribeToThread({ withRunStatus: true })` loses the final status of a run that is aborted
 * while parked on a suspended tool, when the subscriber reads the run's stored status (on `run-suspended`)
 * after the abort has already marked it `canceled`.
 *
 * The subscriber's read is made slow with a wrapper around `loadWorkflowRunStatus` for the
 * `agentic-loop` workflow name (that is the read `subscribeToThread` does on `run-suspended`). In a
 * multi-instance deployment the same happens when the subscribing instance is busy.
 *
 *   DELAY_MS=0    (control): live subscriber gets ... tool-call-suspended, thread-run-status:suspended, abort / aborted
 *   DELAY_MS=1500 (default): live subscriber gets ... tool-call-suspended, abort ... and no thread-run-status at all
 *
 * Run: npx tsx online-suspend-abort.ts   (no Redis, no keys)
 */
import { Mastra } from '@mastra/core/mastra';
import { RequestContext } from '@mastra/core/request-context';
import { LibSQLStore } from '@mastra/libsql';
import { Memory } from '@mastra/memory';
import { ABORT_AGENT_RUN_ROUTE } from '@mastra/server/handlers/agents';
import { mkdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import corePkg from '@mastra/core/package.json' with { type: 'json' };
import { durableAgent, mockModel, observeThread, sleep } from './shared.ts';

const DELAY_MS = Number(process.env.DELAY_MS ?? 1_500);
const TMP = join(import.meta.dirname, '.tmp', 'online-suspend-abort');
rmSync(TMP, { recursive: true, force: true });
mkdirSync(TMP, { recursive: true });
const resourceId = 'user-1';
const threadId = `thread-${Date.now()}`;

const model = mockModel(prompt =>
  prompt.some(m => m.role === 'tool')
    ? { text: 'Done.' }
    : { toolCall: { id: 'call-ask-1', name: 'ask_user', args: { question: 'Question?' } } },
);
const storage = new LibSQLStore({ id: 'store', url: `file:${join(TMP, 'repro.db')}` });
const memory = new Memory({ storage });
const mastra = new Mastra({ agents: { agent: durableAgent({ model, memory }) as any }, storage, logger: false });
const agent: any = mastra.getAgent('agent');

const workflows: any = await storage.getStore('workflows');
const read = workflows.loadWorkflowRunStatus.bind(workflows);
let slowReads = 0;
workflows.loadWorkflowRunStatus = async (args: { workflowName: string; runId: string }) => {
  if (DELAY_MS > 0 && args.workflowName === 'agentic-loop') {
    slowReads++;
    await sleep(DELAY_MS);
  }
  return read(args);
};

console.log(`@mastra/core ${corePkg.version}, subscriber status read delayed by ${DELAY_MS} ms`);
const live = await observeThread(agent, resourceId, threadId);
const { runId } = await agent.sendMessage('hello', { resourceId, threadId }).accepted;
await live.until(['tool-call-suspended(call-ask-1)']);
for (let i = 0; i < 100; i++) {
  if ((await agent.listSuspendedRuns({ resourceId, threadId })).runs.length > 0) break;
  await sleep(20);
}
const res = await ABORT_AGENT_RUN_ROUTE.handler({
  mastra,
  agentId: 'agent',
  runId,
  requestContext: new RequestContext(),
} as any);
console.log(`POST /agents/agent/runs/:runId/abort -> ${JSON.stringify(res)}`);
await sleep(DELAY_MS + 3_000);
const stored = (await read({ workflowName: 'agentic-loop', runId })) ?? (await read({ workflowName: 'durable-agentic-loop', runId }));
console.log(`  stored status: ${stored}, slow reads: ${slowReads}`);
console.log(`  live subscriber: ${JSON.stringify(live.log)}`);
live.close();
await mastra.shutdown();
process.exit(0);
