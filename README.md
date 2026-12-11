# Repro: DurableAgent thread runs (total timeout, recovery suspension, aborted-run replay, wake crash window, pending-message replay, cross-process resume, cross-process resume that parks again) and redis-streams unsubscribe

Minimal reproductions for Mastra bug reports about `DurableAgent` runs started through the thread API (`sendMessage` / `queueMessage` / `sendStreamResume` / `subscribeToThread`), and one about `@mastra/redis-streams`. Each report has its own script.

- No API keys, no network: the model is a `MockLanguageModelV2` from `ai/test`.
- Storage: libsql (in-memory, or a file under `.tmp/`).
- PubSub: the in-process default for `total-timeout.ts`, `recovery-suspend.ts` and `wake-crash-window.ts`. `aborted-parked-replay.ts`, `redis-unsubscribe.ts`, `pending-presentation-replay.ts`, `cross-process-resume-delivered.ts` and `cross-process-resume-suspends-again.ts` need a local Redis (`REDIS_URL`, default `redis://127.0.0.1:6379`):

  ```bash
  docker run --rm -p 6379:6379 redis:7-alpine
  ```

- Versions: `@mastra/core@1.83.0`, `@mastra/server@1.83.0`, `@mastra/memory@1.41.1`, `@mastra/libsql@1.30.0`, `@mastra/redis-streams@0.8.1`. Scripts 1–4: same results with `@mastra/core@1.84.0-alpha.4` / `@mastra/redis-streams@0.9.0-alpha.2` (`npm run use:alpha`). Scripts 5–6: same results with `@mastra/core@1.85.0-alpha.2`, `@mastra/server@1.85.0-alpha.2`, `@mastra/libsql@1.31.0`, `@mastra/memory@1.41.2`, `@mastra/redis-streams@0.9.0` (`npm run use:next`). Script 7 was run on 1.84.0 (`npm run use:1.84`), 1.85.0-alpha.2 (`npm run use:next`) and 1.83.0; see its section. Script 9 needs `npm run use:1.89` first.

Environment: Node 26.13.0, npm 11.20.0, macOS 27 (arm64), Redis 7.4. Runtime only: no `mastra build` / `mastra dev` involved.

```bash
npm install
npm run repro:total-timeout          # 1
npm run repro:recovery-suspend       # 2
npm run repro:aborted-parked-replay  # 3 (Redis)
npm run repro:redis-unsubscribe      # 4 (Redis)
npm run repro:wake-crash-window      # 5
npm run repro:pending-presentation-replay  # 6 (Redis)
npm run repro:cross-process-resume-delivered  # 7 (Redis)
npm run use:1.89 && npm run repro:cross-process-resume-suspends-again  # 9 (Redis)
```

`shared.ts` holds the mock model, the tools (`ask_user` suspends until it gets resume data, `lookup` returns right away), the agent factory and a `subscribeToThread({ withRunStatus: true })` logger.

---

## 1. `total-timeout.ts`: a thread run that hits `modelSettings.timeout.totalMs` never settles on the thread

`sendMessage(..., { ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake', streamOptions: { modelSettings: { timeout: { totalMs: 2000 } } } } })`. The model call for `hang` only ends when its abort signal fires.

### Actual output (1.83.0)

```
Control: model call throws (400). sendMessage -> wake <runId>
  subscriber saw: ["start","step-start","error(Error)","thread-run-status:failed"]

[0.6s] A. sendMessage('hang') -> wake <runId>; model call hangs
[2.6s] subscriber got: error(MastraTimeoutError)
[12.7s] (1) final thread-run-status within 10 s after the error: none
    subscriber saw: ["start","error(MastraTimeoutError)"]
[12.7s] (2) getThreadLeaseOwnerRunId() -> the timed-out run; listActiveRuns() -> []
[12.7s] B. sendMessage('second message') -> deliver into the timed-out run
[22.7s]    answered within 10 s: no
[22.7s] thread lease of the timed-out run gone
[24.7s] stored messages: ["signal: hang"]
[24.7s] C. sendMessage('third message') -> wake (new run); answered: yes
```

- (1) The subscriber gets `error` but never a final `thread-run-status`. When the model call fails instead, `error` is followed by `failed`.
- (2) The timed-out run keeps the thread lease. `listActiveRuns()` is already empty. The next `sendMessage` is routed `deliver` into the dead run. Its message is never answered or stored. Only after the lease lapses does a new message wake a new run.

### Expected

A total timeout ends the run on the thread like any other failure: the run gets a final `thread-run-status` (`failed`, or `aborted`), and its thread lease is released, so the next message wakes a new run.

---

## 2. `recovery-suspend.ts`: a run that suspends during crash recovery publishes `tool-call-suspended` before its snapshot is saved

- **worker** (child process): `sendMessage`. Step 1 calls `lookup`. The step-2 model call hangs, and the worker is SIGKILLed.
- **this process**: `recoverAllDurableAgents()` (retried until the dead worker's lease lapses). The step-2 model call now calls `ask_user`, which suspends.

A `PubSub.publish` hook checks `listSuspendedRuns()` at the moment the suspension chunk is published, then polls until the run is listed. Control: a fresh run that suspends through `start()`. `SLOW_SNAPSHOT_MS` (default 200) adds the same latency to every workflow-snapshot write in both cases, like a remote database. With `SLOW_SNAPSHOT_MS=0` the result is the same, with a window of about 10 ms.

### Actual output (1.83.0)

```
Control: fresh run <runId> suspends via start()
  run in listSuspendedRuns() when the suspension chunk was published: yes; listed after 2 ms

Recovery: a run that suspends while being recovered
  [worker] step-2 model call is hanging; waiting to be killed
  [worker] SIGKILLed during step 2
  recoverAllDurableAgents() -> {"agents":1,"recovered":1,"succeeded":1,"failed":0,"skipped":0} after 17.1 s
  run in listSuspendedRuns() when the suspension chunk was published: NO; listed after 810 ms
```

### Expected

As with `start()` / `resume()`: the suspension is announced only after the suspended snapshot is saved, so a client that answers right away can resume the run.

---

## 3. `aborted-parked-replay.ts`: replay of a run aborted while parked has no final outcome, and can re-send an answered question

`RedisStreamsPubSub`. `sendMessage` → `ask_user` suspends (`call-ask-1`) → `sendStreamResume` → `ask_user` suspends again (`call-ask-2`) → `POST /agents/:agentId/runs/:runId/abort` (the `ABORT_AGENT_RUN_ROUTE` handler from `@mastra/server`). Then `subscribeToThread` again, in the same process and in a new process. Control: a run that completed on another thread.

### Actual output (1.83.0)

```
Control: completed run; a new subscribeToThread replays: ["thread-run-status:success"]

  live subscriber so far: ["start","step-start","tool-call-suspended(call-ask-1)","tool-call-resumed","step-start","tool-call-suspended(call-ask-2)"]

POST /agents/agent/runs/:runId/abort -> {"aborted":true}
  live subscriber after the abort: [...,"tool-call-suspended(call-ask-2)","abort","thread-run-status:suspended","thread-run-status:aborted"]
  listSuspendedRuns: 0

  [same process] aborted thread replay:  ["start","tool-call-suspended(call-ask-1)","abort"]
  [new process] control thread replay:  ["thread-run-status:success"]
  [new process] aborted thread replay:  ["start","abort"]
```

- The live subscriber gets `thread-run-status: aborted`. A late subscriber gets the run's `start` (the first segment's) and an `abort` chunk, but no final `thread-run-status`. A completed run replays as its final status.
- In the same process, the replay also contains the first segment's `tool-call-suspended(call-ask-1)`, a question that was already answered.

### Expected

A late subscriber gets the aborted run's final outcome, as the ChunkType reference says for opted-in late subscribers ("one outcome per still-retained finished run"), and no suspension of a segment that has already been resumed.

---

## 4. `redis-unsubscribe.ts`: unsubscribing an idle consumer-group subscription waits for the blocking read

- **A.** Five `subscribe(topic, cb, { group: 'workers' })` on one `RedisStreamsPubSub`, 1.5 s idle, then `unsubscribe()` one by one.
- **B.** `new Mastra({ pubsub: new RedisStreamsPubSub(...) })` with one durable agent, `startWorkers()`, 1.5 s idle, then `stopWorkers()`.

### Actual output (1.83.0)

```
A. blockMs = default: unsubscribe() x5 -> 532ms / 0ms / 1011ms / 0ms / 1011ms (total 2555ms)
A. blockMs = 100: unsubscribe() x5 -> 114ms / 0ms / 101ms / 0ms / 101ms (total 316ms)
B. blockMs = default: mastra.stopWorkers() on an idle instance -> 1616ms
B. blockMs = 100: mastra.stopWorkers() on an idle instance -> 205ms
```

Each `unsubscribe()` waits up to `blockMs` for the reader's in-flight `XREADGROUP ... BLOCK`, because the reader is closed with `QUIT`, which Redis answers only after the blocking read returns. `stopWorkers()` and `PullTransport.stop()` unsubscribe one after another, so the waits add up.

### Expected

Unsubscribing an idle subscription doesn't wait for the blocking read, so `stopWorkers()` / `shutdown()` don't spend their drain budget on idle readers.

---

## 5. `wake-crash-window.ts`: a crash between the wake run's input save and its first running checkpoint leaves a stored user message that nothing answers

`recovery: { durableAgents: 'auto' }`, libsql file storage, in-process PubSub.

- **worker** (child process): `sendMessage('hello', { resourceId, threadId })` (wake). A wrapper on `memory.saveMessages()` SIGKILLs the worker as soon as the call that stored `hello` returns. That is the save in `DurableAgent.persistInitialInput()`, which runs before `executeWorkflow()` creates the run and before the first step writes the `running` checkpoint.
- **this process**: reads storage, then calls `recoverAllDurableAgents()` every second for 40 s.

Control (case B): the same crash later, while the step-1 model call hangs (after the first running checkpoint).

### Actual output (1.83.0)

```
Case A: SIGKILL right after the wake run saved the user message (before any running checkpoint)
  [worker] SIGKILLed
  stored messages:        ["signal: hello"]
  workflow snapshots:     []
  run owner rows (db):    1
  listActiveRuns():       []
  recoverAllDurableAgents() every 1 s for 40.1 s -> recovered 0, skipped 0; last {"agents":1,"recovered":0,"succeeded":0,"failed":0,"skipped":0}
  stored messages now:    ["signal: hello"]
  sendMessage('next message') -> wake
  user messages in the new run's model prompt: ["hello","next message"]
  stored messages:        ["signal: hello","signal: next message","assistant: Reply to: next message"]

Case B: control: SIGKILL while the step-1 model call hangs (after the first running checkpoint)
  [worker] SIGKILLed
  stored messages:        ["signal: hello"]
  workflow snapshots:     [{"workflow_name":"durable-agentic-loop",...,"status":"running"},{"workflow_name":"durable-agentic-execution",...,"status":"running"}]
  listActiveRuns():       ["<runId>"]
  recoverAllDurableAgents() every 1 s for 15.1 s -> recovered 1, skipped 15; last {"agents":1,"recovered":1,"succeeded":1,"failed":0,"skipped":0}
  stored messages now:    ["signal: hello","assistant: Reply to: hello"]
```

- The accepted user message is in memory, but the run has no snapshot at all, so `listActiveRuns()` / `recoverAllDurableAgents()` never see it. Its run-owner row is left behind.
- Nothing answers `hello`. The next message wakes a new run that sees `hello` only as history and answers `next message`.
- The docs say recovery is unavailable before the first running checkpoint. The problem is that the input is already saved at that point, so the crash leaves a stored, accepted message, and there is no public API to start a turn for it.

### Expected

Saving the accepted input and making the run recoverable happen together: e.g. write the restartable `pending` snapshot before the input save, or let recovery pick up a run-owner row whose run has no snapshot (or the thread's unanswered trailing user message). Otherwise, a public way to start a turn for a message that is already stored.

---

## 6. `pending-presentation-replay.ts`: `data-user-message-pending` stays in the thread stream and is replayed to every new subscriber

`RedisStreamsPubSub`, libsql file storage.

- **Control (no crash)**: `sendMessage('hold: first')` wakes a run whose model call waits; `queueMessage('second')` while it runs; then the run is released. Both messages are answered and stored.
- **Crash**: the same in a worker process, which is then SIGKILLed while the first run is in its model call. This process recovers the first run (`recoverAllDurableAgents()`), then sends `third`, which is answered.
- After each, new subscriptions in this process and in a fresh process, with and without `withInitialHistory`.

### Actual output (1.83.0)

```
Control (no crash): sendMessage('hold: first') -> wake; queueMessage('second') while it runs -> deliver
  stored messages: ["signal: hold: first","assistant: Reply to: hold: first","signal: second","assistant: Reply to: second"]
  [same process] subscribeToThread():                             ["data-user-message-pending(<id of second>, queued)","thread-run-status:success","thread-run-status:success"]
  [same process] subscribeToThread({ withInitialHistory: true }): ["thread-history(4 messages)","thread-run-status:success","thread-run-status:success"]
  [new process]  subscribeToThread():                             ["data-user-message-pending(<id of second>, queued)","thread-run-status:success","thread-run-status:success"]
  [new process]  subscribeToThread({ withInitialHistory: true }): ["thread-history(4 messages)","thread-run-status:success","thread-run-status:success"]

Crash: the process holding the queued message is SIGKILLed
  [worker] sendMessage('hold: first') -> wake; model call hangs
  [worker] queueMessage('second') -> deliver
  [worker] SIGKILLed
  subscribeToThread({ withInitialHistory: true }) right after: ["thread-history(1 messages)","data-user-message-pending(<id of second>, queued)"]
  recoverAllDurableAgents() -> {"agents":1,"recovered":1,"succeeded":1,"failed":0,"skipped":0} after 12.1 s
  stored messages: ["signal: hold: first","assistant: Reply to: hold: first"]
  sendMessage('third') -> wake
  stored messages: ["signal: hold: first","assistant: Reply to: hold: first","signal: third","assistant: Reply to: third"]
  Thread is idle; 'second' (lost with the worker) is not in history. New subscriptions:
  [same process] subscribeToThread():                             ["data-user-message-pending(<id of second>, queued)","thread-run-status:success","thread-run-status:success"]
  [same process] subscribeToThread({ withInitialHistory: true }): ["thread-history(4 messages)","data-user-message-pending(<id of second>, queued)","thread-run-status:success","thread-run-status:success"]
  [new process]  subscribeToThread():                             ["data-user-message-pending(<id of second>, queued)","thread-run-status:success","thread-run-status:success"]
  [new process]  subscribeToThread({ withInitialHistory: true }): ["thread-history(4 messages)","thread-run-status:success","thread-run-status:success","data-user-message-pending(<id of second>, queued)"]

Redis agent.thread-stream.user-1%00<thread>-crash (TTL 167 h), 8 entries:
  ["run-registered","user-message-delivered","user-message-presentation","run-registered","run-completed","run-registered","user-message-delivered","run-completed"]
  user-message-presentation: envelope runId = "user-1\u0000<thread>-crash" (thread key), chunk data-user-message-pending(<id of second>, queued), chunk.runId = <runId of the first run>
```

- The `user-message-presentation` event is published with the thread key as its envelope `runId` (`#publishAndWait` uses `key` when the event has no top-level `runId`). `trimTopic({ runId })` matches the envelope `runId`, so the run's trims never remove it. It stays until the stream's idle TTL (7 days, renewed by every publish on the thread).
- Control: after both runs finished and were trimmed, a subscriber without `withInitialHistory` still gets `second` as `queued`. The later `user-message-delivered` for it is in the stream, but the pending chunk is already yielded by then.
- Crash: the queued message is lost with the worker and never reaches history. Every new subscriber, with or without history, gets it as pending, after the recovered run and a later run have finished.

### Expected

A pending/queued presentation does not outlive the message it announces: e.g. publish it with the run's id (or the queued run's id) as the envelope `runId` so the run's trim removes it, have `subscribeToThread()` drop a pending chunk whose `user-message-delivered` comes later in the replay, and retract it (`data-user-message-cancelled`) when the process holding it is gone (its lease expired).

---

## 7. `cross-process-resume-delivered.ts`: a message delivered to a parked run is dropped when another process answers the run

Two processes, A (the script) and B (a child), share a libsql file and a `RedisStreamsPubSub` (the thread lease lives in the PubSub's lease provider, so the in-process PubSub can't show this across processes). Both have `subscribeToThread()` open on the thread, as replicas behind a load balancer would for clients connected to either.

1. A: `sendMessage('ask ...')` wakes a run; the model calls `ask_user`, which suspends. The run is parked in A, and A keeps the thread lease.
2. B: `sendMessage('interjection ...')` returns `{ action: 'deliver', runId: <the parked run> }`.
3. **Case A**: B answers the parked run with `sendStreamResume({ runId, toolCallId, resumeData })`. **Case B (control)**: A answers it.
4. Wait 4 s, then 15 s more, and check the model prompts (each process logs its model calls) and memory.

`SUBSCRIBE` (default `AB`) picks which processes open `subscribeToThread()` before the run starts; `ONLY_CASE_A=1` skips the control for repeated runs.

### Actual output (1.84.0, a run where the message is lost)

```
Case A: B delivers a message to the run parked in A, then B answers the parked run
  [A] sendMessage('ask (case-A)') -> wake
  run parked on ask_user in A: yes
  [B] sendMessage('interjection (case-A)') -> deliver (into the parked run)
  [B] sendStreamResume({ resumeData: { answer: 'skip' } }) -> {"accepted":true}
  model call after the resume [process B]: ["user: ask (case-A)","assistant: tool-call ask_user","tool: tool-result {\"answer\":\"skip\"}"]
  stored messages: ["signal: ask (case-A)","assistant: after tool"]
  19 s after the resume: further model calls: 0
  stored messages: ["signal: ask (case-A)","assistant: after tool"]
  listSuspendedRuns(): []

Case B (control): B delivers a message to the run parked in A, then A answers the parked run
  [A] sendMessage('ask (case-B)') -> wake
  run parked on ask_user in A: yes
  [B] sendMessage('interjection (case-B)') -> deliver (into the parked run)
  [A] sendStreamResume({ resumeData: { answer: 'skip' } }) -> {"accepted":true}
  model call after the resume [process A]: ["user: ask (case-B)","assistant: tool-call ask_user","tool: tool-result {\"answer\":\"skip\"}","user: interjection (case-B)"]
  stored messages: ["signal: ask (case-B)","assistant: ","signal: interjection (case-B)","assistant: Reply to: interjection (case-B)"]
  19 s after the resume: further model calls: 0
  stored messages: ["signal: ask (case-B)","assistant: ","signal: interjection (case-B)","assistant: Reply to: interjection (case-B)"]
  listSuspendedRuns(): []
```

In the other runs of case A, B's resumed segment still lacks the message, and A runs a separate turn for it after B's segment finishes:

```
  model call after the resume [process B]: ["user: ask (case-A)","assistant: tool-call ask_user","tool: tool-result {\"answer\":\"skip\"}"]
  model call after the resume [process A]: ["user: ask (case-A)","assistant: tool-call ask_user","tool: tool-result {\"answer\":\"skip\"}","assistant: after tool","user: interjection (case-A)"]
  stored messages: ["signal: ask (case-A)","assistant: after tool","signal: interjection (case-A)","assistant: Reply to: interjection (case-A)"]
```

### Readings (case A, subscriptions in A and B)

| `@mastra/core` | message lost (no model call, not stored, 19 s) | answered by a separate turn in A | merged into B's resumed segment |
| --- | --- | --- | --- |
| 1.83.0 | 7 / 10 | 3 / 10 | 0 |
| 1.84.0 | 3 / 10 | 7 / 10 | 0 |
| 1.85.0-alpha.2 | 9 / 10 | 1 / 10 | 0 |

Control (A answers): merged into the resumed segment in every run, on all three versions.

Which processes subscribe changes the outcome (1.84.0, one run each):

| `SUBSCRIBE` | case A |
| --- | --- |
| `AB` | see above |
| `B` | not in B's segment; separate turn in A |
| `A` | merged into B's segment |
| none | merged into B's segment; A also makes one more model call with the same history plus B's reply (its output is not stored) |

### Expected

A message acknowledged as `deliver` into a parked run reaches that run's next segment, whichever process answers the run, as it does when the owner answers. At the least it is answered by a later turn, not dropped.

## 8. `online-suspend-abort.ts`: a live subscriber misses the final status of a run aborted while parked, when its status read comes after the abort

Run with `npm run use:1.87` first (`@mastra/core@1.87.0`, `@mastra/server@1.87.0`, `@mastra/memory@1.42.0`, `@mastra/libsql@1.33.0`). In-process default PubSub, no Redis.

`subscribeToThread({ withRunStatus: true })` stays open the whole time. `sendMessage` → `ask_user` suspends (`call-ask-1`) → `POST /agents/:agentId/runs/:runId/abort` (`ABORT_AGENT_RUN_ROUTE`). The script wraps `loadWorkflowRunStatus` for the `agentic-loop` workflow name so the subscriber's read on `run-suspended` happens after the abort has stored `canceled` (`DELAY_MS`, default 1500). With several instances the same happens when the subscribing instance is slower than the one that aborts.

```
$ DELAY_MS=0 npm run repro:online-suspend-abort
  live subscriber: ["start","step-start","tool-call-suspended(call-ask-1)","abort","thread-run-status:suspended","thread-run-status:aborted"]
$ npm run repro:online-suspend-abort
@mastra/core 1.87.0, subscriber status read delayed by 1500 ms
POST /agents/agent/runs/:runId/abort -> {"aborted":true}
  stored status: canceled, slow reads: 1
  live subscriber: ["start","step-start","tool-call-suspended(call-ask-1)","abort"]
```

Same in 3 of 3 runs (Node 24.20.0).

### Expected

The live subscriber gets `thread-run-status: aborted` for that run, whatever it read on `run-suspended`. A stored `canceled` means the run ended, not that its suspension was answered.

---

## 9. `cross-process-resume-suspends-again.ts`: after another process resumes a parked run and the run parks again there, the original process keeps a stale parked record

Run with `npm run use:1.89` first (`@mastra/core@1.89.0`, `@mastra/server@1.89.0`, `@mastra/memory@1.44.0`, `@mastra/libsql@1.34.0`, `@mastra/redis-streams@0.10.0`). Needs Redis.

Two processes, A (the script) and B (a child), share a libsql file and a `RedisStreamsPubSub`. Both have `subscribeToThread({ withRunStatus: true })` open on the thread.

1. A: `sendMessage('chain')` wakes a run. The model calls `ask_user` (`call-ask-1`), which suspends. The run is parked in A.
2. **Case A**: B answers it with `sendStreamResume()`. **Case B (control)**: A answers it.
3. The resumed segment calls `ask_user` again (`call-ask-2`), so the run parks again, in the process that resumed it.
4. Check which suspensions each subscription got.
5. Abort the run through A with the run abort route handler (`POST /agents/:agentId/runs/:runId/abort`), then send the next message from B and wait for its answer (`SETTLE_MS`, default 20 s).

`ABORT_IN=B` sends the abort through B instead; `ONLY_CASE_A=1` skips the control.

### Actual output (1.89.0)

```
Case A: the run parks in A, B answers, the resumed segment parks again in B
  [A] sendMessage('chain') -> wake
  parked in A on: call-ask-1
  [B] sendStreamResume(call-ask-1) -> {"accepted":true}
  parked again on: call-ask-2
  (1) suspensions seen by A's subscription: ["tool-call-suspended(call-ask-1)"]
      suspensions seen by B's subscription: ["tool-call-suspended(call-ask-1)","tool-call-suspended(call-ask-2)"]
      a new subscribeToThread() on A replays call-ask-2: yes
  [A] POST /agents/agent/runs/:runId/abort -> {"aborted":true}
      run statuses seen by A: ["thread-run-status:suspended"]
      run statuses seen by B: ["thread-run-status:suspended","thread-run-status:suspended"]
      listSuspendedRuns() in A: [], in B: []
  (2) [B] sendMessage('next message') -> deliver (the aborted run)
      answered: no, not within 20 s
      stored messages: ["signal: chain","assistant: "]

Case B (control): the run parks in A, A answers, the resumed segment parks again in A
  [A] sendMessage('chain') -> wake
  parked in A on: call-ask-1
  [A] sendStreamResume(call-ask-1) -> {"accepted":true}
  parked again on: call-ask-2
  (1) suspensions seen by A's subscription: ["tool-call-suspended(call-ask-1)","tool-call-suspended(call-ask-2)"]
      suspensions seen by B's subscription: ["tool-call-suspended(call-ask-1)","tool-call-suspended(call-ask-2)"]
      a new subscribeToThread() on A replays call-ask-2: yes
  [A] POST /agents/agent/runs/:runId/abort -> {"aborted":true}
      run statuses seen by A: ["thread-run-status:suspended","thread-run-status:aborted"]
      run statuses seen by B: ["thread-run-status:suspended","thread-run-status:aborted"]
      listSuspendedRuns() in A: [], in B: []
  (2) [B] sendMessage('next message') -> wake (a new run)
      answered: yes, after 0.1 s
      stored messages: ["signal: chain","assistant: ","signal: next message","assistant: Reply to: next message"]
```

Case A: same in 7 of 7 runs; control: same in 5 of 5 (Node 24.20.0, Redis 8.12). With `SETTLE_MS=180000`, case A's next message was still not answered after 180 s. With `ABORT_IN=B` in case A, both subscriptions get `aborted` and B's next message wakes a new run that is answered.

- (1) A's open subscription never gets the second suspension. A new subscription on A does.
- (2) The abort through A returns `{"aborted":true}` and the run is no longer listed as suspended, but neither subscription gets `aborted`, and B keeps routing the thread's input into the aborted run.

### Expected

When the segment another process registered for a run parked here parks again, this process stops treating the run as its own parked run, as it already does when that segment completes or fails. Its open subscriptions show the new suspension, an abort sent through it reaches the process that holds the run, and the next message wakes a new run.

---

## 10. `durable-stop-with-tool-calls.mjs`: `DurableAgent` ends the run when a step reports `finishReason: 'stop'` with tool calls

No Redis, no network. A stub `LanguageModelV4` returns one tool call with `finishReason: 'stop'`, then a text answer. The same agent runs as `Agent` and as `DurableAgent`.

```bash
npm run use:1.89 && npm run repro:durable-stop-with-tool-calls
```

### Actual output (1.89.0)

```
Agent       : model calls=2, text="It is 10:42 in Paris."
DurableAgent: model calls=1, text=""
```

### Expected

Both print `model calls=2` and the answer: `DurableAgent` runs the tool, then calls the model again with the result, as `Agent` does.
