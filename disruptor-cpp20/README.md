# disruptor-cpp20

Header-only implementation of the LMAX Disruptor pattern in C++20.
Strategies are compile-time policies (concepts), not virtual interfaces.

## Diagram block -> header

| Diagram block | Header | Type |
|---|---|---|
| sequence tracking | `sequence.hpp`, `cache.hpp` | `Sequence`, `min_sequence()` |
| WaitStrategy + BusySpin / Yielding / Blocking | `wait_strategy.hpp` | `WaitStrategy` concept, three strategies |
| ClaimStrategy + SingleThreaded / MultiThreaded | `claim_strategy.hpp` | `ClaimStrategy` concept, two strategies |
| RingBuffer, Entry, EntryFactory, ProducerBarrier | `ring_buffer.hpp` | `RingBuffer<E, Claim, Wait>` |
| ConsumerBarrier | `ring_buffer.hpp` | `ConsumerBarrier` |
| Consumer | `batch_consumer.hpp` | `BatchConsumer` |

`Entry` is the template parameter `E`, `EntryFactory` is the callable passed to the
`RingBuffer` constructor, and `ProducerBarrier` is `claim()` / `publish()`.

## Usage

```cpp
#include <disruptor/disruptor.hpp>
using namespace disruptor;

RingBuffer<Event> ring(1024);
BatchConsumer consumer(ring, [](Event& e, std::int64_t seq, bool end_of_batch) { /* ... */ });
ring.set_gating_sequences({&consumer.sequence()});
std::thread t([&] { consumer.run(); });

const auto seq = ring.claim();   // claim a slot
ring[seq] = Event{};             // fill it in place
ring.publish(seq);               // make it visible
```

## Examples

- `examples/one_to_one.cpp` — one producer, one subscriber
- `examples/one_to_many.cpp` — one producer, three independent subscribers
- `examples/pipeline.cpp` — producer -> striped workers -> aggregator gated on the workers

## Build

```
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
./build/queue_vs_disruptor
```

## Queue or Disruptor

A queue hands each item to exactly one consumer and frees the slot. The Disruptor
keeps the slot: every consumer owns a `Sequence` and reads the whole stream, and the
producer is gated on the slowest one. Use it for multi-stage graphs or several
independent readers of one event stream; for a plain 1 -> 1 hand-off an SPSC queue
is enough.
