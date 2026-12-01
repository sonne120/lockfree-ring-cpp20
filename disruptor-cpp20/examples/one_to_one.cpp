#include <disruptor/disruptor.hpp>

#include <cstdio>
#include <limits>
#include <thread>

using namespace disruptor;

struct PayoffEvent {
    int    path_id = 0;
    double payoff  = 0.0;
};

constexpr int kEvents = 1'000'000;

template <class Ring>
void produce(Ring& ring) {
    for (int i = 0; i < kEvents; ++i) {
        const std::int64_t seq = ring.claim();
        ring[seq].path_id = i;
        ring[seq].payoff  = 100.0 + (i % 7);
        ring.publish(seq);
    }
}
inline void wait_until_seen(const Sequence& s, std::int64_t last) {
    while (s.get_acquire() < last) std::this_thread::yield();
}

void one_to_one() {
    RingBuffer<PayoffEvent> ring(1024);

    double sum = 0.0;
    BatchConsumer subscriber(ring, [&](PayoffEvent& e, std::int64_t, bool) {
        sum += e.payoff;
    });

    ring.set_gating_sequences({&subscriber.sequence()});

    std::thread t([&] { subscriber.run(); });
    produce(ring);
    wait_until_seen(subscriber.sequence(), ring.cursor());
    subscriber.halt();
    t.join();

    std::printf("1 -> 1 : events=%d  mean payoff=%.4f\n", kEvents, sum / kEvents);
}

int main() { one_to_one(); }
