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

void one_to_many() {
    RingBuffer<PayoffEvent> ring(1024);

    double sum = 0.0;
    BatchConsumer mean_sub(ring, [&](PayoffEvent& e, std::int64_t, bool) {
        sum += e.payoff;
    });

    double lo = std::numeric_limits<double>::infinity(), hi = -lo;
    BatchConsumer range_sub(ring, [&](PayoffEvent& e, std::int64_t, bool) {
        if (e.payoff < lo) lo = e.payoff;
        if (e.payoff > hi) hi = e.payoff;
    });

    long long batches = 0, seen = 0;
    BatchConsumer monitor_sub(ring, [&](PayoffEvent&, std::int64_t, bool end_of_batch) {
        ++seen;
        if (end_of_batch) ++batches;
    });

    ring.set_gating_sequences(
        {&mean_sub.sequence(), &range_sub.sequence(), &monitor_sub.sequence()});

    std::thread ta([&] { mean_sub.run(); });
    std::thread tb([&] { range_sub.run(); });
    std::thread tc([&] { monitor_sub.run(); });

    produce(ring);
    const std::int64_t last = ring.cursor();
    wait_until_seen(mean_sub.sequence(), last);
    wait_until_seen(range_sub.sequence(), last);
    wait_until_seen(monitor_sub.sequence(), last);
    mean_sub.halt(); range_sub.halt(); monitor_sub.halt();
    ta.join(); tb.join(); tc.join();

    std::printf("1 -> 3 : mean=%.4f  min=%.1f  max=%.1f  monitor saw %lld events in %lld batches\n",
                sum / kEvents, lo, hi, seen, batches);
}

int main() { one_to_many(); }
