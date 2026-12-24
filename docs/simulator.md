# The simulator

stayline ships with a simulator in the repository (`sim/`, not part of the installed package). It
runs naive code and stayline's policies through the same failure and compares the results.
Everything runs in virtual time, so minutes of traffic take a second or two.

```sh
uv run python -m sim                   # every scenario
uv run python -m sim S1 S3 --seed 7    # some scenarios, with another seed
uv run python -m sim --list
```

Each scenario prints a table and writes a JSON file to `results/`, with per-second counts.

## How to read the results

- **Every arm gets the same traffic.** An arm is one way of handling the failure. Within a
  scenario all arms see the same request arrivals and the same fault schedule. "Before" is naive
  code and "after" adds stayline. Arms with other names all use stayline and differ in what the
  name says.
- **The same seed gives the same results,** byte for byte. The tables below use seed 1, and a
  test checks them against the simulator. Other seeds give other numbers, but the same pattern.
- **Many numbers follow from the settings.** Where a time comes from a limit or an interval that
  you would choose yourself, the section says so.
- **Every caller in S1 to S3 and S10 gives up after 5 seconds,** in every arm.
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
[circuit breaker](breaker.md) on the main one, with a **10 s** window instead of the default 30 s.

| Arm | Success rate | p99 | Refused calls | Failover time |
|---|---|---|---|---|
| before | 50.1% | 0.7 s | 1181 | – |
| after | 100.0% | 1.1 s | 101 | 5.2 s |

- **Failover time is not downtime.** It is the time from the start of the outage until the
  breaker opens. The chain sends each refused call to the second vendor from the first refusal
  on, so callers get answers throughout. What the open breaker stops is the wasted calls to the
  main vendor.
- **The 5.2 s comes from the breaker's window.** The breaker opens once half the calls in the
  window have failed, which takes about half the window. With the default 30 s window it takes
  15.0 s, and callers are answered just the same (one-off measurement with seed 1, not checked by
  tests).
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

## S8: killed workers

Four workers share 80 call slots and need about 48 of them on average. A killed worker cannot give
its slots back. The stayline arm holds a [lease](supervision.md#leases) per call and runs a
[reaper](supervision.md#dead-workers-and-reapers) that frees the slots of calls whose worker died.

The settings behind the numbers:

- One worker is killed each minute from minute 1 to minute 4, and **the run lasts 6 minutes**.
- `lease_ttl` is **15 s**, and the reaper makes a pass about **5 s** after the previous one ended.
  Both are the defaults.

| Arm | Zombie-seconds in 6 minutes | New calls refused | Killed calls | Slots reclaimed | Median time to free | Slowest |
|---|---|---|---|---|---|---|
| before | 8340 | 21 | 43 | 0 | – | – |
| after | 850 | 0 | 44 | 44 | 17.4 s | 33.4 s |

- **Zombie-seconds** add up, over all calls whose worker died, the time from the death until the
  slot is free. Without a lease nothing ever frees those slots, so the 8340 grows with the length
  of the run. Read it together with the 6 minutes.
- **The refused calls depend on the pool, which was sized to show them.** A first version with half
  the traffic and half the slots refused no calls at all on two of the five seeds tried (1 and 11
  to 14), so both were doubled. A larger pool only delays the refusals for as long as workers keep
  dying.
- **The zombie-seconds barely depend on the pool.** With 60 to 800 slots, the naive arm has 7500 to
  8460 and the stayline arm 850 (one-off measurement with seed 1, not checked by tests).
- **The calls are still lost.** A lease does not save a dead worker's calls. It gets their slots
  back.
- **The median time to free a slot follows from the settings.** It is roughly what is left of the
  lease (10 to 15 seconds, since live workers renew every 5) plus the wait for the next pass (up
  to about 5 seconds). Other settings give other times.
- **The slowest slots belong to callers who were still on the line.** The reaper found 7 calls
  alive at its first check. It extended their leases by 15 seconds instead of freeing their
  slots, and checked again.

The price is steady work for the lease store, whether or not anything ever fails:

| Arm | Lease renewals | Renewals per live call per minute |
|---|---|---|
| after | 2190 | 11.4 |

This scenario assumes that:

- **the provider's answer is correct.** The reaper asks the phone provider whether each call is
  over, and frees the slot only if it is. [S9](#s9-asking-whether-a-call-is-over) shows what
  happens when the answer is wrong or does not come;
- callers whose worker died hang up 2 to 20 seconds later;
- a replacement worker starts at once.

## S9: asking whether a call is over

As in S8, one of four workers is killed each minute, from minute 1 to minute 4. This time about
half the callers stay on the line, for example because the provider moved them to a person. Those
calls go on with nobody supervising them. Every arm runs stayline's reaper with its default
settings, and the arms differ in what the `reconcile` function you give it does.

- **assume dead** never asks. It answers "dead" for every expired lease.
- **ask the provider** asks the phone provider and passes its answer on. The provider is
  unreachable for a minute, starting 5 seconds after the second kill, and its requests hang.
- **ask a provider that is sometimes wrong** is the same, but 5% of the checks on a live call
  wrongly say that it is over. The 5% is an arbitrary parameter, not a measurement of any provider.

| Arm | Live calls ended | Stale slots freed | Median wait | Slowest wait | Killed calls | Alarms |
|---|---|---|---|---|---|---|
| assume dead | 29 | 5 | 5.7 s | 12.2 s | 34 | 0 |
| ask the provider | 0 | 34 | 23.8 s | 63.8 s | 34 | 0 |
| ask a provider that is sometimes wrong | 5 | 29 | 21.8 s | 73.9 s | 34 | 0 |

A "stale" slot belongs to a call that really is over. The wait is the time from the end of the call
until its slot is free. The live calls ended include callers who would have hung up a few seconds
later.

- **An expired lease means that the worker is gone, not that the call is over.** Assuming that it
  is frees slots sooner, and hangs up on callers who are still talking.
- **Asking costs time.** The provider also notices hangups up to 30 seconds late, a value chosen for
  this scenario, and the reaper asks about a live call only about every 20 seconds. Until a call
  ends, it also goes on unsupervised: the reaper reports it through `on_orphaned` and does not
  adopt it.
- **While the provider is down, nothing is cleaned up and nothing is lost.** No answer counts as
  "unknown", and the reaper asks again later.
- **stayline cannot detect a wrong "dead".** The third arm shows only that. The harm follows from
  the error rate and the number of checks: a live call is asked about again and again, so even a
  small rate per check adds up over a long call.

**What this means for your `reconcile`:** return "unknown" unless you are sure, and treat "dead"
as a claim that has to be proven. A call missing from a list, an error or an empty response proves
nothing. Asking twice before you believe "dead" helps only if the wrong answers are independent; a
provider that is wrong the same way every time will confirm its mistake.

**The alarm for an unreachable provider used to come far too late.** This scenario exposed it. The
reaper emits `SessionUnresolved` when it gets no answer about a call, and it used to wait for 5
unanswered checks in a row for that call. A check that hangs takes the full 10-second
`reconcile_timeout`, and the reaper checks one call at a time by default, so with many calls
waiting the 5 checks took minutes to add up. Now the alarm also comes 60 seconds
(`unresolved_after`) after the first unanswered check, whether or not the call has been checked
again.

With 12 expired leases and a provider that stays down, the first alarm comes this long after the
leases expired (one-off measurement, not checked by tests; the only random part is the jitter
between passes, with seed 1):

| Provider | `concurrency` | Before the fix | Now |
|---|---|---|---|
| refuses at once | 1 (default) | 20 s | 20 s |
| hangs | 1 (default) | 510 s | 70 s |
| hangs | 8 | 110 s | 75 s |

The 70 seconds follow from the settings: 10 for the first check to time out, then 60. A provider
that refuses at once still reaches 5 unanswered checks first.

The table of results above shows no alarms because the outage in S9 lasts 60 seconds, about as long
as the threshold. With other seeds one call sometimes crosses it: 0, 1, 1 and 1 alarms with seeds
11 to 14. With an outage of 2 minutes, 5 calls raise the alarm (seed 1). With a provider that
refuses at once, 10 do, and the slowest wait is 64.9 s. These are one-off measurements; the tests
check only that a 2-minute outage raises the alarm.

**The alarm detects an unreachable provider, not a wrong one.** A wrong "dead" is a definite answer,
so it clears the record and raises nothing.

A higher `concurrency` made no real difference to the waits in S9: with 8, the slowest was 71.8 s
instead of 63.8 s, because the queue clears within seconds once the provider answers again (one-off
measurement with seed 1, not checked by tests).

A slow pass does not make two reapers handle the same call. Each lease is claimed just before its
own check, not in a batch at the start of the pass, so no claim expires while its call waits its
turn.

## S10: a vendor that keeps failing and coming back

Four times in a row, the vendor refuses every call for 40 seconds and then works for 20. While it
works, 1% of its calls fail. Both arms protect it with stayline's [circuit breaker](breaker.md) and
its default settings, and differ in what happens when the breaker has been open for 10 seconds.

- **without probing** closes at once, as a breaker with only two states does. Every call goes
  through again, whether or not the vendor is back.
- **with probing** is stayline's normal behavior. The breaker goes half-open, lets 3 trial calls
  through, and closes only if they all succeed.

| Arm | Trips | Closed while down | All state changes | Refused calls | Rejected while up | Success rate |
|---|---|---|---|---|---|---|
| without probing | 12 | 8 | 24 | 1347 | 448 | 37.8% |
| with probing | 4 | 0 | 28 | 1218 | 375 | 38.9% |

A "trip" is a change from closed to open. "Refused calls" reached the vendor while it was down.
"Rejected while up" are calls that the breaker turned away although the vendor was working.

- **With probing, the breaker trips once per outage.** Without it, the breaker closes on a vendor
  that is still down, lets another 20 calls fail (`min_calls`), and trips again. If you alert on
  trips, that is three alerts per outage instead of one.
- **There are more state changes with probing, not fewer.** Every try passes through half-open, and
  a failed one goes back to open. Count or alert on closed → open, not on every
  `BreakerStateChanged` event.
- **Callers barely notice.** The success rate is almost the same. A breaker cannot answer for a
  vendor that is down: for that you need a [fallback](fallback.md), as in S2.
- **Most refused calls come before a trip that both arms need.** The vendor has just been healthy,
  so the window is full of successes, and the breaker first trips 13.7 s into the first outage
  (one-off measurement with seed 1, not checked by tests). A shorter `window` trips sooner.

**Probing has a price when the vendor is rarely well.** The 40 and 20 seconds were chosen so that
the vendor stays up for longer than `open_for`. Two other cases (one-off measurements with seed 1,
not checked by tests):

| Case | Trips, without → with | Success rate, without → with |
|---|---|---|
| down for 25 s, up for 5 s | 18 → 1 | 24.6% → 17.1% |
| as in S10, but 5% of calls fail while it is up | 12 → 4 | 37.1% → 35.5% |

- In the first case the breaker with probing stays open through most of the short healthy spells. It
  misses answers it could have had, and sends the vendor 334 calls it would refuse instead of 885.
- In the second, one failed trial keeps the breaker open for another 10 seconds, and with 5% errors
  about 1 set of 3 trials in 7 has one. This varies by seed: probing had the lower success rate with
  seeds 1, 13 and 14, and the higher one with seeds 11 and 12.

Two settings help, each at a cost (one-off measurements with seed 1, not checked by tests):

- **A lower `open_for` notices a recovery sooner.** With 2 seconds in the first case, the success
  rate with probing rises from 17.1% to 27.9%, and the vendor refuses 848 calls instead of 334.
- **A lower `half_open_max_calls` forgives background errors.** With 1 trial in the second case, it
  rises from 35.5% to 39.1%. The cost: one lucky answer is then enough to close the breaker on a
  vendor that is only partly back.

## What the simulator leaves out

- **Redis.** Every scenario uses the in-memory stores, which are always reachable and answer at
  once. A store that is slow, unreachable or fails over is not simulated.
- **Your process.** Nothing here models a busy event loop or a long pause, which can cost a live
  worker its lock or lease.
- **Most combinations of failures.** Only S9 has two at once: killed workers, and a provider that
  is down.
