![C++20](https://img.shields.io/badge/C%2B%2B-20-00599C)
![Lock-free](https://img.shields.io/badge/lock--free-SPSC%20%7C%20MPMC-brightgreen)
![Language](https://img.shields.io/github/languages/top/sonne120/lockfree-ring-cpp20)
![Stars](https://img.shields.io/github/stars/sonne120/lockfree-ring-cpp20)
![Forks](https://img.shields.io/github/forks/sonne120/lockfree-ring-cpp20)
![Last commit](https://img.shields.io/github/last-commit/sonne120/lockfree-ring-cpp20)

# lockfree-ring-cpp20

Header-only ring buffers in C++20: plain queues and the LMAX Disruptor.

## What's inside

| Type | Header | Use |
|---|---|---|
| `ring::queue::CircularBuffer` | `ring/queue/ring_buffer.hpp` | single thread |
| `ring::queue::SpscQueue` | `ring/queue/spsc_queue.hpp` | 1 producer, 1 consumer |
| `ring::queue::MpmcQueue` | `ring/queue/mpmc_queue.hpp` | many producers, many consumers |
| `ring::disruptor::RingBuffer` | `ring/disruptor/disruptor.hpp` | every consumer sees every event |

In a queue an item is taken by one consumer. In the Disruptor every consumer
sees every event, and consumers can be chained into a graph.

## Usage

```cpp
#include <ring/disruptor/disruptor.hpp>
using namespace ring::disruptor;

RingBuffer<Event> rb(1024);
BatchConsumer consumer(rb, [](Event& e, std::int64_t seq, bool end_of_batch) {});
rb.set_gating_sequences({&consumer.sequence()});
std::thread t([&] { consumer.run(); });

const auto seq = rb.claim();
rb[seq] = Event{};
rb.publish(seq);
```

More in `examples/`.

## Architecture

Two rules hold everywhere in `ring::disruptor`:

* **Slots are built once.** The ring is filled at construction; after that the
  producer only overwrites entries in place.
* **Sequences are the only shared state.** The producer never claims past the
  slowest gating consumer plus `capacity`; a consumer never reads past the
  published cursor.

```
  Producer thread
  ───────────────
  seq = rb.claim()  ──►  rb[seq] = ...  ──►  rb.publish(seq)
        │                                          │
        │ spins while the ring is full             │ cursor_ = seq
        ▼                                          ▼
┌────────────────────────────────────────────────────────────────────┐
│ RingBuffer<E, Claim, Wait>                                         │
│                                                                    │
│  entries_   ┌───┬───┬───┬───┬───┬───┬───┬───┐   slot = seq & mask  │
│             │ E │ E │ E │ E │ E │ E │ E │ E │   capacity = 2^n     │
│             └───┴───┴───┴───┴───┴───┴───┴───┘   built once         │
│                                                                    │
│  cursor_    Sequence      last published seq                       │
│  gating_    Sequence*[]   positions of the last consumers          │
│  claim_     Claim         SingleThreaded | MultiThreaded           │
│  wait_      Wait          BusySpin | Yielding | Blocking           │
└────────────────────────────────────────────────────────────────────┘
        │ wait_for(next)                           ▲
        ▼                                          │ gating_
┌──────────────────────────────────────┐           │ (back-pressure)
│ BatchConsumer  (batch loop)          │           │
│                                      │           │
│  avail = barrier_.wait_for(next)     │           │
│  for s in next..avail:               │           │
│    handler(rb[s], s, s == avail)     │           │
│  sequence_.set_release(avail)  ──────┼───────────┘
│  (one store per batch)               │
└──────────────────────────────────────┘
  Consumer thread
```

Reading the scheme:

* **Top row** is the producer: claim a sequence, fill the slot, publish.
* **The box** is the ring itself: the slots plus four members. `cursor_` and
  `gating_` are the two numbers the threads exchange; `claim_` and `wait_` are
  the two compile-time strategies.
* **Bottom box** is one consumer thread: wait, handle a batch, store its own
  position.
* **Right-hand arrow** is back-pressure: the consumer's position flows back
  into `gating_`, and `claim()` will not go past it.

Strategies are C++20 concepts, not virtual interfaces, so `RingBuffer<E, Claim,
Wait>` is resolved at compile time and the hot path has no indirect calls.
`Sequence` is a cache-line padded `std::atomic<int64_t>`, so producer and
consumer counters never share a line.

## How each step works

The steps follow the snippet in [Usage](#usage).

1. **Buffer allocation** (`RingBuffer<Event> rb(1024)`): builds a fixed-size
   ring of `Event` objects up front (capacity must be a power of two), so the
   hot path never allocates.
2. **Consumer setup** (`BatchConsumer`): wraps a callback taking the event
   (`e`), its sequence number (`seq`) and `end_of_batch`, which is `true` on
   the last event of the current batch — the place to flush or commit.
3. **Back-pressure** (`set_gating_sequences`): the producer tracks
   `consumer.sequence()`. When the ring is full, `rb.claim()` spins instead of
   overwriting slots the consumer has not finished. Without gating sequences
   the producer never waits.
4. **Consumer thread** (`consumer.run()`): waits for the published cursor via
   the wait strategy (default: spin, then yield), handles everything available
   as one batch, then stores its sequence once per batch. Runs until `halt()`.
5. **Claim / publish** (two-step publish):
   * `rb.claim()` reserves the next sequence for the producer — a plain
     increment with one producer, a CAS with `MultiThreadedClaimStrategy`.
   * `rb[seq] = Event{}` writes into the reserved slot in place; consumers
     cannot see it yet.
   * `rb.publish(seq)` advances the cursor and wakes waiting consumers; the
     event is now readable.

## Topologies

```
one_to_one.cpp      P ──► [ ring ] ──► C

one_to_many.cpp                    ┌──► mean_sub
                    P ──► [ ring ] ┼──► range_sub
                                   └──► monitor_sub
                    gating = { mean, range, monitor }

pipeline.cpp                       ┌──► worker 0 ──┐
                    P ──► [ ring ] ┼──► worker 1 ──┼──► aggregator
                                   └──► worker N ──┘
                    aggregator depends_on = { workers }
                    gating = { aggregator }
```

## Strategies

| Claim | When |
|---|---|
| `SingleThreadedClaimStrategy` (default) | one producer: plain integers, no CAS |
| `MultiThreadedClaimStrategy` | several producers: CAS claim, in-order publish |

| Wait | Behaviour |
|---|---|
| `BusySpinWaitStrategy` | spins; lowest latency, burns a core |
| `YieldingWaitStrategy` (default) | 100 spins, then `yield()` |
| `BlockingWaitStrategy` | mutex + condition variable; lowest CPU use |

## Build

```
cd lockfree-ring-cpp20
cmake -S . -B build
cmake --build build
ctest --test-dir build
```

## Benchmark

```
./build/queue_vs_disruptor
```