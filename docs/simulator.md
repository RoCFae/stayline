# The simulator

stayline ships with a simulator in the repository (`sim/`, not part of the installed package). It
runs naive code and stayline's policies through the same failure and compares the results.
Everything runs in virtual time, so two minutes of traffic take a second or two.

```sh
uv run python -m sim                   # every scenario
uv run python -m sim S1 S3 --seed 7    # some scenarios, with another seed
uv run python -m sim --list
```

Each scenario prints a table and writes a JSON file to `results/`, with per-second counts.

## How to read the results

- **Every arm gets the same traffic.** An arm is one way of handling the failure. Within a
  scenario all arms see the same request arrivals and the same fault schedule.
- **The same seed gives the same results,** byte for byte. The tables below use seed 1, and a
  test checks them against the simulator.
- **Every caller in S1 to S3 gives up after 5 seconds,** in every arm.
- **Waits include failures.** `p90` and `p99` are how long callers waited for an outcome,
  whether it was a result or an error.
- **Amplification** is vendor calls per request, for requests that arrive during the brownout.
  1 means no retries; 2 means twice the load.
- **These are models, not benchmarks.** The vendor, its latency and its failures are simulated.
  The results show how policies behave under a kind of failure, not what your service will gain.

## S1: a partially degraded vendor

For 60 seconds, half the vendor's calls are 10 times slower, as if one of its two replicas were
slow. The naive code has no timeout of its own. Both stayline arms use a 0.8 s timeout and
retries, and differ only in their [retry budget](retry.md#the-retry-budget).

| Arm | Success rate | p90 | p99 | Amplification |
|---|---|---|---|---|
| before | 88.1% | 5.0 s | 5.0 s | 1.00 |
| after (default budget) | 79.5% | 0.8 s | 2.1 s | 1.15 |
| after (ratio 1.0, tuned for this failure) | 98.0% | 2.1 s | 4.5 s | 1.90 |

- **The default budget lowers the success rate here.** Half the calls time out, so a request
  needs about one retry on average, and the default budget allows retries for only 10% of calls.
  Callers wait less than with the naive code, but fewer of them succeed.
- **The tuned budget is not free.** It allows up to one retry per call, and the vendor receives
  nearly twice the load during the brownout. This vendor has capacity to spare, so the extra load
  does no harm in this scenario. S3 shows a vendor that has none.
- **The p99 gain is small.** The tuned arm improves the success rate and p90. Its unluckiest
  callers still wait almost as long as with the naive code.
- **The failure is partial.** A retry helps because it often lands on the healthy half. If every
  call were 10 times slower, retrying could not help, and only the timeout's benefit would show:
  callers would fail sooner.

[Choosing a ratio](retry.md#choosing-a-ratio) explains how to pick a budget for your own case.

## S2: an outage of the main vendor

The main vendor refuses every call for 60 seconds. The naive code has only that vendor. The
stayline arm has a [fallback chain](fallback.md) to a second vendor, with a
[circuit breaker](breaker.md) on the main one.

| Arm | Success rate | p99 | Refused calls | Failover time |
|---|---|---|---|---|
| before | 50.1% | 0.7 s | 1181 | – |
| after | 100.0% | 1.1 s | 101 | 5.2 s |

- **Failover time is not downtime.** It is the time from the start of the outage until the
  breaker opens. The chain sends each refused call to the second vendor from the first refusal
  on, so callers get answers throughout. What the open breaker stops is the wasted calls to the
  main vendor.
- **The p99 is higher with the chain** because the second vendor is slower than the main one. The
  naive code's refused calls fail at once, which keeps its p99 low.
- **The second vendor stays healthy** for the whole run. A chain cannot help when both fail.

## S3: a retry storm

For 60 seconds every call is 10 times slower, so the vendor can finish only a tenth of its usual
work and turns the rest away. The naive code retries up to 3 times, at once. The stayline arm
also retries up to 3 times, with jittered backoff and the default 10% budget.

| Arm | Amplification | Calls turned away | Success rate |
|---|---|---|---|
| before | 3.10 | 6644 | 64.3% |
| after | 1.13 | 1969 | 64.2% |

- **The naive retries added load and helped no one.** The vendor had no capacity for them, so
  the success rate is the same with and without them.
- **The budget saves load, not requests.** Callers are no better off. The vendor receives about a
  third of the calls it would otherwise get while it is struggling.

Read S1 and S3 together: the same default budget that protects the vendor in S3 costs success
rate in S1. A retry budget is a trade-off to tune to the failure you expect.

## S4: duplicate webhooks

A webhook sender delivers events at least once, and here one event in five arrives twice. The
copy arrives up to 2 seconds after the first delivery, sometimes while that one is still being
handled. The naive code handles every delivery. The stayline arm uses
[`@idempotent`](idempotency.md) with the event's ID as the key, and copies wait for the first
delivery to finish.

| Arm | Events | Copies | Duplicate effects | Missing effects |
|---|---|---|---|---|
| before | 1175 | 225 | 225 | 0 |
| after | 1175 | 225 | 0 | 0 |

- **Without a guard, every copy repeats the side effect,** such as charging a card again.
- **With a key, each event has one effect,** whether the copy arrives during the first delivery
  or after it. A copy gets the stored result.
- **This depends on the sender reusing the event's ID.** Copies with different IDs look like
  different events.
- **No worker fails in this scenario, and the store is always reachable.** S5 shows what a crash
  changes.

## S5: a worker crash in the middle of an operation

One event in twenty loses its first worker: the process dies while handling it. Every arm uses
`@idempotent` in the same way. The first two differ in when the worker dies. The third repeats
the second with a downstream system that enforces the event's ID as its own idempotency key, as a
payment API or a unique constraint in a database would.

Two settings decide the recovery times: `lock_ttl` is **30 s** (the default), and the queue
delivers an unacknowledged event again every **8 s**.

| Arm | Crashes | Duplicate effects | Repeats rejected downstream | Missing effects | Median recovery | Slowest recovery |
|---|---|---|---|---|---|---|
| crash before the effect | 64 | 0 | 0 | 0 | 32.4 s | 33.5 s |
| crash after the effect | 64 | 64 | 0 | 0 | 32.1 s | 32.5 s |
| crash after the effect, downstream enforces the key | 64 | 0 | 64 | 0 | 32.1 s | 32.5 s |

- **A crash after the side effect repeats it, every time.** The worker died before it could store
  the result, so the store cannot know that the effect happened. `@idempotent` narrows the window
  for duplicates to the moment between the effect and the stored result. It cannot close it.
- **Only the downstream system can close that window.** In the third arm stayline still sends
  every repeat, and the downstream system rejects them all. That fix is not stayline's: pass your
  key on to a system that enforces it. See
  [what is guaranteed](idempotency.md#what-is-guaranteed-and-what-is-not).
- **A crash before the side effect is harmless.** A redelivery runs the operation, and the effect
  happens once.
- **The recovery time comes from the two settings above.** It is the time from the crash until
  another worker finishes the event. The dead worker's lock blocks every redelivery until it
  expires after 30 s, and the first redelivery after that comes 32 s after the first delivery.
  Other settings give other times. Without the lock, the first redelivery would have run at once.
  A shorter `lock_ttl` recovers sooner, but tolerates shorter pauses in a live worker before a
  second one can start the same operation.

## S6: a stream that stops without a close frame

One call in five goes silent: its audio stops, but the connection looks open and nothing raises
an error. Both arms end any call after 10 minutes. The stayline arm adds a
[watchdog](supervision.md#the-watchdog) that ends a call after 5 seconds without a frame. Healthy
calls last 1 to 3 minutes.

| Arm | Calls | Silent calls | Median detection | Slowest detection | Healthy calls cut |
|---|---|---|---|---|---|
| before | 93 | 19 | 540.1 s | 581.4 s | 0 |
| after | 93 | 19 | 4.6 s | 4.9 s | 0 |

- **Detection is the time from the stream going silent until the call ends.** Both results come
  from settings: the 10-minute maximum in one arm, the 5-second limit in the other. A shorter
  maximum would detect sooner, but it would also end long healthy calls.
- **No healthy call is cut because the limit fits this network.** Healthy streams here pause for
  up to 4 seconds. A limit below the longest pause of your own streams would end healthy calls.
- **Detection can beat the limit** because the countdown starts at the last frame, which arrived
  shortly before the stream went silent.
- **The watchdog sees only what you beat on.** Here frames stop completely. If keep-alive frames
  continue after the call is over, beating on them hides the problem.

## S7: a half-open connection to the model

A call has two legs: the caller and a speech model. In two calls out of five, the model's
connection goes half-open while the caller is still talking. Both arms use stayline's watchdog
with a 5-second limit. One ends the call. The other
[recovers the leg](supervision.md#recovering-a-leg): it closes the dead connection and opens a new
one with the default [`ReconnectPolicy`](supervision.md#reconnect-policy). The model's endpoint
refuses one connection attempt in three.

| Arm | Calls | Half-open | Recovered | Calls completed | Median silence | Longest silence |
|---|---|---|---|---|---|---|
| watchdog only | 74 | 26 | 0 | 64.9% | – | – |
| watchdog and recovery | 74 | 26 | 24 | 97.3% | 6.0 s | 7.3 s |

- **Recovery is not certain.** Two calls were lost because all three connection attempts failed.
- **The caller still hears silence.** It lasts from the moment the model goes quiet until the new
  connection sends its first frame, in the calls that recovered. Most of it is the watchdog's
  5-second limit, and the rest is reconnecting.
- **Only the connection is recovered.** The new one knows nothing of the conversation so far, and
  the simulator does not model that. Restoring the context is up to your recovery function.
