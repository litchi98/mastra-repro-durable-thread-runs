import { Agent } from '@mastra/core/agent'
import { createDurableAgent } from '@mastra/core/agent/durable'
import { Mastra } from '@mastra/core/mastra'
import { InMemoryStore } from '@mastra/core/storage'
import { createTool } from '@mastra/core/tools'
import { z } from 'zod'

const usage = {
  inputTokens: { total: 1, noCache: 1, cacheRead: 0, cacheWrite: 0 },
  outputTokens: { total: 1, text: 1, reasoning: 0 },
}

// Step 1: a client tool call reported with finishReason 'stop'. Step 2: a text answer.
function stubModel() {
  let calls = 0
  const steps = [
    [
      { type: 'tool-call', toolCallId: 'call_1', toolName: 'get_time', input: '{"city":"Paris"}' },
      { type: 'finish', finishReason: { unified: 'stop', raw: 'completed' }, usage },
    ],
    [
      { type: 'text-start', id: 't1' },
      { type: 'text-delta', id: 't1', delta: 'It is 10:42 in Paris.' },
      { type: 'text-end', id: 't1' },
      { type: 'finish', finishReason: { unified: 'stop', raw: 'completed' }, usage },
    ],
  ]
  const model = {
    specificationVersion: 'v4',
    provider: 'stub',
    modelId: 'stub',
    supportedUrls: {},
    doGenerate: async () => {
      throw new Error('not used')
    },
    doStream: async () => {
      const parts = steps[calls++] ?? steps[1]
      return {
        stream: new ReadableStream({
          start(c) {
            c.enqueue({ type: 'stream-start', warnings: [] })
            for (const p of parts) c.enqueue(p)
            c.close()
          },
        }),
      }
    },
  }
  return { model, calls: () => calls }
}

const getTime = createTool({
  id: 'get_time',
  description: 'Get the local time for a city.',
  inputSchema: z.object({ city: z.string() }),
  execute: async ({ city }) => ({ city, time: '10:42' }),
})

for (const durable of [false, true]) {
  const { model, calls } = stubModel()
  const base = new Agent({ id: 'a', name: 'a', instructions: 'Answer briefly.', model, tools: { get_time: getTime } })
  const agent = durable ? createDurableAgent({ agent: base }) : base
  new Mastra({ agents: { a: agent }, storage: new InMemoryStore(), logger: false })
  const out = await agent.stream('What time is it in Paris?', { maxSteps: 5 })
  let text = ''
  const reader = out.fullStream.getReader()
  for (;;) {
    const { value, done } = await reader.read()
    if (done) break
    if (value.type === 'text-delta') text += value.payload.text
    if (value.type === 'finish' || value.type === 'error') break
  }
  out.cleanup?.()
  console.log(`${durable ? 'DurableAgent' : 'Agent       '}: model calls=${calls()}, text=${JSON.stringify(text)}`)
}
process.exit(0)
