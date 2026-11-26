#include <nexus/detail/chase_lev.hpp>
#include <nexus/detail/global_queue.hpp>
#include <nexus/detail/mpmc_ring.hpp>
#include <nexus/detail/node_cache.hpp>
#include <nexus/detail/sbo_function.hpp>
#include <nexus/detail/spinlock.hpp>
#include <doctest/doctest.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

using namespace huxint::nexus::detail;

// 概念探测: 约束不满足 => 替换失败 => false. 用于容量约束的否定测试
template <typename T, std::size_t C>
concept ring_ok = requires { typename mpmc_ring<T, C>; };
template <typename T, std::size_t C>
concept deque_ok = requires { typename chase_lev_deque<T, C>; };

TEST_SUITE("huxint::nexus.detail") {

    // 环形队列与双端队列的容量须为不小于 2 的 2 的幂
    TEST_CASE("capacity_constraints_reject_zero_and_non_pow2") {
        static_assert(!ring_ok<int*, 0>);
        static_assert(!ring_ok<int*, 1>);
        static_assert(!ring_ok<int*, 3>);
        static_assert(ring_ok<int*, 2>);
        static_assert(ring_ok<int*, 8>);

        static_assert(!deque_ok<int*, 0>);
        static_assert(!deque_ok<int*, 1>);
        static_assert(!deque_ok<int*, 6>);
        static_assert(deque_ok<int*, 2>);
        static_assert(deque_ok<int*, 8>);
    }

    TEST_CASE("spinlock_provides_mutual_exclusion") {
        constexpr int threads = 4;
        constexpr int per_thread = 10000;

        spinlock lock;
        int counter = 0;
        {
            std::vector<std::jthread> workers;
            workers.reserve(threads);
            for (int t = 0; t < threads; ++t) {
                workers.emplace_back([&] {
                    for (int i = 0; i < per_thread; ++i) {
                        std::scoped_lock guard{lock};
                        ++counter;
                    }
                });
            }
        }
        CHECK(counter == threads * per_thread);
    }

    // 校验回收到的指针集合恰好覆盖 storage 的每个元素一次, 且已发布载荷完整可见
    void exactly_once(const std::vector<int*>& got, const std::vector<int>& storage,
                      std::size_t expected_total) {
        CHECK(got.size() == expected_total);
        std::vector<char> seen(storage.size(), 0);
        for (int* p : got) {
            REQUIRE(p != nullptr);
            REQUIRE(p >= storage.data());
            REQUIRE(p < storage.data() + storage.size());
            const auto idx = static_cast<std::size_t>(p - storage.data());
            CHECK(!seen[idx]);
            seen[idx] = 1;
            CHECK(*p == static_cast<int>(idx) + 1);
        }
        for (std::size_t idx = 0; idx < expected_total; ++idx) {
            CHECK(seen[idx] != 0);
        }
    }

    TEST_CASE("chase_lev_owner_lifo_and_empty") {
        chase_lev_deque<int*, 8> dq;
        std::array<int, 3> a{1, 2, 3};

        CHECK(dq.pop() == nullptr);
        CHECK(dq.steal() == nullptr);

        CHECK(dq.push(&a[0]));
        CHECK(dq.push(&a[1]));
        CHECK(dq.push(&a[2]));
        CHECK(dq.size_approx() == std::size_t{3});

        CHECK(dq.pop() == &a[2]); // 所有者端 LIFO
        CHECK(dq.pop() == &a[1]);
        CHECK(dq.pop() == &a[0]);
        CHECK(dq.pop() == nullptr);
    }

    TEST_CASE("chase_lev_stealer_fifo_and_empty") {
        chase_lev_deque<int*, 8> dq;
        std::array<int, 3> a{1, 2, 3};
        CHECK(dq.push(&a[0]));
        CHECK(dq.push(&a[1]));
        CHECK(dq.push(&a[2]));

        CHECK(dq.steal() == &a[0]); // 窃取端 FIFO
        CHECK(dq.steal() == &a[1]);
        CHECK(dq.steal() == &a[2]);
        CHECK(dq.steal() == nullptr);
    }

    TEST_CASE("chase_lev_full_rejects_push") {
        chase_lev_deque<int*, 2> dq;
        std::array<int, 3> a{1, 2, 3};
        CHECK(dq.push(&a[0]));
        CHECK(dq.push(&a[1]));
        CHECK(!dq.push(&a[2])); // 满则拒绝, 不覆盖
    }

    // 小容量高频绕回下, 所有者 push/pop 与多线程 steal 竞争仍保持精确一次交付与数据可见
    TEST_CASE("chase_lev_concurrent_no_loss_no_dup") {
        constexpr std::size_t total = 200000;
        constexpr int stealers = 3;

        chase_lev_deque<int*, 64> dq; // 刻意取小容量, 逼出高频绕回
        std::vector<int> storage(total);
        std::atomic<bool> done{false};
        std::atomic<std::size_t> stale_reads{0};

        std::vector<std::vector<int*>> harvest(stealers + 1);
        std::vector<std::jthread> ts;
        for (int s = 0; s < stealers; ++s) {
            ts.emplace_back([&, s] {
                auto& out = harvest[static_cast<std::size_t>(s) + 1];
                while (true) {
                    if (int* p = dq.steal()) {
                        if (*p <= 0) {
                            stale_reads.fetch_add(1, std::memory_order_relaxed);
                        }
                        out.push_back(p);
                        continue;
                    }
                    if (done.load(std::memory_order_acquire)) {
                        if (int* p = dq.steal()) { // done 之后再补一轮, 避免漏拿
                            if (*p <= 0) {
                                stale_reads.fetch_add(1, std::memory_order_relaxed);
                            }
                            out.push_back(p);
                            continue;
                        }
                        break;
                    }
                }
            });
        }

        auto& mine = harvest[0];
        for (std::size_t pushed = 0; pushed < total; ++pushed) {
            storage[pushed] = static_cast<int>(pushed) + 1;
            while (!dq.push(&storage[pushed])) { // 满则自消化
                if (int* p = dq.pop()) {
                    mine.push_back(p);
                }
            }
            if (((pushed + 1) & 7u) == 0) { // 穿插所有者端 pop, 制造 pop/steal 竞争
                if (int* p = dq.pop()) {
                    mine.push_back(p);
                }
            }
        }
        done.store(true, std::memory_order_release);
        while (int* p = dq.pop()) {
            mine.push_back(p);
        }
        ts.clear(); // join

        CHECK(stale_reads.load(std::memory_order_relaxed) == 0);
        std::vector<int*> all;
        all.reserve(total);
        for (auto& v : harvest) {
            all.insert(all.end(), v.begin(), v.end());
        }
        exactly_once(all, storage, total);
    }

    TEST_CASE("mpmc_ring_fifo_full_and_empty") {
        mpmc_ring<int*, 4> ring;
        std::array<int, 5> a{1, 2, 3, 4, 5};

        CHECK(ring.try_pop() == nullptr);
        for (int i = 0; i < 4; ++i) {
            CHECK(ring.try_push(&a[static_cast<std::size_t>(i)]));
        }
        CHECK(!ring.try_push(&a[4])); // 满

        for (int i = 0; i < 4; ++i) {
            CHECK(ring.try_pop() == &a[static_cast<std::size_t>(i)]); // FIFO
        }
        CHECK(ring.try_pop() == nullptr);
    }

    TEST_CASE("mpmc_ring_concurrent_no_loss_no_dup") {
        constexpr std::size_t per_producer = 40000;
        constexpr int producers = 4;
        constexpr int consumers = 4;
        constexpr std::size_t total = per_producer * producers;

        mpmc_ring<int*, 512> ring;
        std::vector<int> storage(total);
        std::atomic<std::size_t> consumed{0};
        std::atomic<std::size_t> stale_reads{0};

        std::vector<std::vector<int*>> harvest(consumers);
        std::vector<std::jthread> ps;
        for (int t = 0; t < producers; ++t) {
            ps.emplace_back([&, t] {
                const std::size_t base = static_cast<std::size_t>(t) * per_producer;
                for (std::size_t i = 0; i < per_producer; ++i) {
                    const std::size_t idx = base + i;
                    storage[idx] = static_cast<int>(idx) + 1;
                    while (!ring.try_push(&storage[idx])) {
                        std::this_thread::yield();
                    }
                }
            });
        }
        std::vector<std::jthread> cs;
        for (int t = 0; t < consumers; ++t) {
            cs.emplace_back([&, t] {
                auto& out = harvest[static_cast<std::size_t>(t)];
                std::array<int*, 8> batch{};
                while (consumed.load(std::memory_order_acquire) < total) {
                    std::size_t count = 0;
                    if (t % 2 == 0) {
                        count = ring.try_pop_batch(batch);
                    } else if (int* p = ring.try_pop()) {
                        batch[0] = p;
                        count = 1;
                    }
                    if (count == 0) {
                        std::this_thread::yield();
                    } else {
                        for (std::size_t i = 0; i < count; ++i) {
                            if (*batch[i] <= 0) {
                                stale_reads.fetch_add(1, std::memory_order_relaxed);
                            }
                        }
                        out.insert(out.end(), batch.begin(), batch.begin() + count);
                        consumed.fetch_add(count, std::memory_order_release);
                    }
                }
            });
        }
        ps.clear();
        cs.clear();

        CHECK(stale_reads.load(std::memory_order_relaxed) == 0);
        std::vector<int*> all;
        all.reserve(total);
        for (auto& v : harvest) {
            all.insert(all.end(), v.begin(), v.end());
        }
        exactly_once(all, storage, total);
    }

    TEST_CASE("mpmc_ring_batch_preserves_fifo_across_wraparound") {
        mpmc_ring<int*, 4> ring;
        std::array<int, 5> values{1, 2, 3, 4, 5};
        REQUIRE(ring.try_push(&values[0]));
        REQUIRE(ring.try_push(&values[1]));
        REQUIRE(ring.try_push(&values[2]));
        std::array<int*, 2> first{};

        REQUIRE(ring.try_pop_batch(first) == 2);
        CHECK(first == std::array{&values[0], &values[1]});
        REQUIRE(ring.try_push(&values[3]));
        REQUIRE(ring.try_push(&values[4]));
        std::array<int*, 4> rest{};

        REQUIRE(ring.try_pop_batch(rest) == 3);
        CHECK(rest == std::array<int*, 4>{&values[2], &values[3], &values[4], nullptr});
        CHECK(ring.try_pop_batch(rest) == 0);
    }

    TEST_CASE("global_queue_batch_drains_overflow_in_order") {
        struct node {
            node* next = nullptr;
        };
        std::array<node, 8> nodes;
        global_queue<node, 2> queue;
        queue.push(&nodes[0]);
        queue.push(&nodes[1]);
        queue.push(&nodes[2]); // 环满, 链上已有单项提交
        nodes[3].next = &nodes[4];
        queue.push_list(&nodes[3], &nodes[4], 2);
        nodes[5].next = &nodes[6];
        queue.push_list(&nodes[5], &nodes[6], 2);
        queue.push(&nodes[7]);
        CHECK(queue.size_approx() == nodes.size());
        std::array<node*, 4> batch;
        std::vector<node*> received;

        while (const auto count = queue.pop_batch(batch)) {
            received.insert(received.end(), batch.begin(), batch.begin() + count);
        }

        REQUIRE(received.size() == nodes.size());
        for (std::size_t i = 0; i < nodes.size(); ++i) {
            CHECK(received[i] == &nodes[i]);
        }
        CHECK(queue.size_approx() == 0);
    }

    // 多生产者混合 push/push_list 与多消费者混合 pop/pop_batch 并发争用小环与溢出链回填
    TEST_CASE("global_queue_concurrent_mpmc_no_loss_no_dup") {
        struct node {
            node* next = nullptr;
            int payload = 0;
        };

        constexpr std::size_t per_producer = 6400;
        constexpr int producers = 4;
        constexpr int consumers = 4;
        constexpr std::size_t total = per_producer * producers;

        global_queue<node, 8> queue;
        std::vector<node> nodes(total);
        std::atomic<std::size_t> consumed{0};
        std::atomic<std::size_t> stale_reads{0};

        std::vector<std::vector<node*>> harvest(consumers);
        std::vector<std::jthread> ps;
        for (int t = 0; t < producers; ++t) {
            ps.emplace_back([&, t] {
                const std::size_t base = static_cast<std::size_t>(t) * per_producer;
                for (std::size_t i = 0; i < per_producer;) {
                    if (i % 8 < 5) {
                        const std::size_t idx = base + i;
                        nodes[idx].payload = static_cast<int>(idx) + 1;
                        queue.push(&nodes[idx]);
                        ++i;
                    } else {
                        constexpr std::size_t list_len = 3;
                        for (std::size_t k = 0; k < list_len; ++k) {
                            const std::size_t idx = base + i + k;
                            nodes[idx].payload = static_cast<int>(idx) + 1;
                            nodes[idx].next = (k + 1 < list_len) ? &nodes[idx + 1] : nullptr;
                        }
                        queue.push_list(&nodes[base + i], &nodes[base + i + list_len - 1],
                                        list_len);
                        i += list_len;
                    }
                }
            });
        }
        std::vector<std::jthread> cs;
        for (int t = 0; t < consumers; ++t) {
            cs.emplace_back([&, t] {
                auto& out = harvest[static_cast<std::size_t>(t)];
                std::array<node*, 6> batch{};
                while (consumed.load(std::memory_order_acquire) < total) {
                    std::size_t count = 0;
                    if (t % 2 == 0) {
                        count = queue.pop_batch(batch);
                    } else if (node* n = queue.pop()) {
                        batch[0] = n;
                        count = 1;
                    }
                    if (count == 0) {
                        std::this_thread::yield();
                    } else {
                        for (std::size_t i = 0; i < count; ++i) {
                            if (batch[i]->payload <= 0) {
                                stale_reads.fetch_add(1, std::memory_order_relaxed);
                            }
                        }
                        out.insert(out.end(), batch.begin(), batch.begin() + count);
                        consumed.fetch_add(count, std::memory_order_release);
                    }
                }
            });
        }
        ps.clear();
        cs.clear();

        CHECK(stale_reads.load(std::memory_order_relaxed) == 0);
        CHECK(queue.size_approx() == 0);
        std::vector<node*> all;
        all.reserve(total);
        for (auto& v : harvest) {
            all.insert(all.end(), v.begin(), v.end());
        }
        while (node* extra = queue.pop()) {
            all.push_back(extra);
        }

        CHECK(all.size() == total);
        std::vector<char> seen(total, 0);
        for (node* n : all) {
            REQUIRE(n != nullptr);
            REQUIRE(n >= nodes.data());
            REQUIRE(n < nodes.data() + nodes.size());
            const auto idx = static_cast<std::size_t>(n - nodes.data());
            CHECK(!seen[idx]);
            seen[idx] = 1;
            CHECK(n->payload == static_cast<int>(idx) + 1);
        }
        for (std::size_t idx = 0; idx < total; ++idx) {
            CHECK(seen[idx] != 0);
        }
    }

    TEST_CASE("sbo_function_inplace_and_heap") {
        int witness = 0;
        sbo_function<64> small{[&witness] { witness = 1; }}; // 捕获一个引用 => 就地存储
        CHECK(static_cast<bool>(small));
        small();
        CHECK(witness == 1);

        // 超过 SBO 容量 => 走堆分配路径
        std::array<char, 256> bulk{};
        bulk[0] = 7;
        sbo_function<64> big{[&witness, bulk] { witness = bulk[0]; }};
        big();
        CHECK(witness == 7);

        big.reset();
        CHECK(!static_cast<bool>(big));

        sbo_function<64> empty;
        CHECK(!static_cast<bool>(empty));
    }

    // 调用实参原样转交可调用体(任务节点以 bool 区分执行与丢弃)
    TEST_CASE("sbo_function_forwards_call_arguments") {
        int seen = 0;
        sbo_function<64, void(bool)> fn{[&seen](bool run) { seen = run ? 1 : 2; }};
        fn(false);
        CHECK(seen == 2);
        fn(true);
        CHECK(seen == 1);
    }

    // reset 与析构必须销毁可调用体, 否则生命周期计数泄漏
    TEST_CASE("sbo_function_destroys_callable") {
        struct tracker {
            std::atomic<int>* live;
            explicit tracker(std::atomic<int>* c) : live(c) { live->fetch_add(1); }
            tracker(const tracker& o) : live(o.live) { live->fetch_add(1); }
            tracker(tracker&& o) noexcept : live(o.live) { live->fetch_add(1); }
            ~tracker() { live->fetch_sub(1); }
            void operator()() const noexcept {}
        };

        std::atomic<int> live{0};
        {
            sbo_function<64> a{tracker{&live}};
            sbo_function<64> b{tracker{&live}};
            CHECK(live.load() == 2);
            a.reset();
            CHECK(live.load() == 1);
        }
        CHECK(live.load() == 0);
    }

    // consume = 调用 + 析构: 就地与堆存储两种模式都在调用后析构并置空
    TEST_CASE("sbo_function_consume_invokes_then_destroys") {
        struct tracker {
            std::atomic<int>* live;
            int* seen;
            tracker(std::atomic<int>* c, int* s) : live(c), seen(s) { live->fetch_add(1); }
            tracker(const tracker& o) : live(o.live), seen(o.seen) { live->fetch_add(1); }
            ~tracker() { live->fetch_sub(1); }
            void operator()(bool run) const noexcept { *seen = run ? 1 : 2; }
        };
        struct big_tracker : tracker {
            using tracker::tracker;
            std::array<char, 256> bulk{};
        };

        std::atomic<int> live{0};
        int seen = 0;
        sbo_function<64, void(bool)> small{tracker{&live, &seen}};
        sbo_function<64, void(bool)> big{big_tracker{&live, &seen}};
        CHECK(live.load() == 2);

        small.consume(true);
        CHECK(seen == 1);
        CHECK(!small);
        CHECK(live.load() == 1);

        big.consume(false);
        CHECK(seen == 2);
        CHECK(!big);
        CHECK(live.load() == 0);
    }

    TEST_CASE("sbo_function_consume_destroys_callable_on_throw") {
        struct throwing_tracker {
            int* live;
            explicit throwing_tracker(int* c) noexcept : live(c) { ++*live; }
            throwing_tracker(const throwing_tracker& o) noexcept : live(o.live) { ++*live; }
            throwing_tracker(throwing_tracker&& o) noexcept : live(o.live) { ++*live; }
            ~throwing_tracker() { --*live; }
            void operator()() const { throw std::runtime_error("boom"); }
        };
        struct big_throwing_tracker : throwing_tracker {
            using throwing_tracker::throwing_tracker;
            std::array<char, 256> bulk{};
        };

        int live = 0;
        {
            sbo_function<64> small{throwing_tracker{&live}};
            REQUIRE(live == 1);
            CHECK_THROWS_AS(small.consume(), std::runtime_error);
            CHECK(live == 0);
            CHECK(!small);

            sbo_function<64> big{big_throwing_tracker{&live}};
            REQUIRE(live == 1);
            CHECK_THROWS_AS(big.consume(), std::runtime_error);
            CHECK(live == 0);
            CHECK(!big);
        }
        CHECK(live == 0);
    }

    TEST_CASE("sbo_function_emplace_with_throw_leaves_empty_and_reusable") {
        struct small_callable {
            int v;
            int operator()() const noexcept { return v; }
        };
        struct big_callable {
            std::array<char, 256> bulk{};
            int v = 0;
            int operator()() const noexcept { return v; }
        };

        sbo_function<64, int()> fn;
        CHECK_THROWS_AS(
            fn.emplace_with([]() -> small_callable { throw std::runtime_error("inplace"); }),
            std::runtime_error);
        CHECK(!fn);

        CHECK_THROWS_AS(
            fn.emplace_with([]() -> big_callable { throw std::runtime_error("heap"); }),
            std::runtime_error);
        CHECK(!fn);

        fn.emplace_with([] { return small_callable{42}; });
        REQUIRE(static_cast<bool>(fn));
        CHECK(fn() == 42);
    }

    TEST_CASE("sbo_function_supports_invoke_r_member_pointer_and_void_discard") {
        struct target {
            int value = 10;
            int add(int delta) noexcept {
                value += delta;
                return value;
            }
        };

        target obj{10};
        sbo_function<64, int(target&, int)> call_mem_fn{&target::add};
        CHECK(call_mem_fn(obj, 5) == 15);
        CHECK(call_mem_fn.consume(obj, 7) == 22);
        CHECK(!call_mem_fn);

        sbo_function<64, int(const target&)> read_mem_obj{&target::value};
        CHECK(read_mem_obj(obj) == 22);

        int calls = 0;
        sbo_function<64, void()> discard{[&calls]() -> int { return ++calls; }};
        discard();
        CHECK(calls == 1);
        discard.consume();
        CHECK(calls == 2);
        CHECK(!discard);
    }

    // 就地存放的准入看对齐: 缺省只保证指针对齐, 更强对齐的可调用体落堆;
    // 宿主兑现更强对齐(InplaceAlign)时才放宽. 两种存储下对象地址都满足其对齐
    TEST_CASE("sbo_function_respects_callable_alignment") {
        struct alignas(16) wide {
            double v[2]{};
            std::uintptr_t* seen;
            void operator()() const noexcept { *seen = reinterpret_cast<std::uintptr_t>(this); }
        };
        std::uintptr_t addr = 1;

        // 缺省对齐下限(指针): 16 字节对齐的可调用体不得就地存放
        sbo_function<64> heap{wide{{}, &addr}};
        heap();
        CHECK(addr % alignof(wide) == 0);
        auto lo = reinterpret_cast<std::uintptr_t>(&heap);
        CHECK((addr < lo || addr >= lo + sizeof(heap)));

        // 宿主把缓冲摆在 16 字节对齐处(对象起始 = 16n + 8): 就地存放
        struct alignas(16) host {
            void* pad = nullptr;
            sbo_function<64, void(), 16> fn;
        };
        static_assert((offsetof(host, fn) + sbo_function<64, void(), 16>::storage_offset) % 16 ==
                      0);
        host h;
        h.fn.emplace_with([&] { return wide{{}, &addr}; });
        h.fn();
        CHECK(addr % alignof(wide) == 0);
        lo = reinterpret_cast<std::uintptr_t>(&h.fn);
        CHECK((addr >= lo && addr < lo + sizeof(h.fn)));
    }

    struct stub_node {
        stub_node* next = nullptr;
    };

    TEST_CASE("node_cache_caps_retention_and_reports_full") {
        node_cache<stub_node, 4> cache;
        stub_node a, b, c, d, e;

        CHECK(cache.pop() == nullptr); // 空
        CHECK(cache.size() == std::size_t{0});

        CHECK(cache.push(&a));
        CHECK(cache.push(&b));
        CHECK(cache.push(&c));
        CHECK(cache.push(&d));
        CHECK(cache.size() == std::size_t{4});

        CHECK(!cache.push(&e)); // 超限拒绝: 调用方负责销毁
        CHECK(cache.size() == std::size_t{4});
    }

    // 超出容量上限的归还被拒绝, 留存节点按 LIFO 弹出并递减计数, 排空后可再次收容
    TEST_CASE("node_cache_pop_drains_and_accounts_past_capacity") {
        constexpr std::size_t cap = 16;
        node_cache<stub_node, cap> cache;
        std::vector<stub_node> nodes(cap * 4);
        std::size_t rejected = 0;

        for (auto& n : nodes) {
            if (!cache.push(&n)) {
                ++rejected;
            }
        }
        CHECK(cache.size() == cap);
        CHECK(rejected == nodes.size() - cap);

        std::size_t drained = 0;
        while (stub_node* n = cache.pop()) {
            CHECK(n == &nodes[cap - 1 - drained]);
            ++drained;
            CHECK(cache.size() == cap - drained);
        }
        CHECK(cache.pop() == nullptr);
        CHECK(cache.size() == std::size_t{0});
        CHECK(drained + rejected == nodes.size());

        CHECK(cache.push(&nodes[0]));
        CHECK(cache.size() == std::size_t{1});
    }

    TEST_CASE("node_cache_adopt_transfers_linked_list") {
        node_cache<stub_node, 4> cache;
        cache.adopt(nullptr, 0);
        CHECK(cache.size() == std::size_t{0});
        CHECK(cache.pop() == nullptr);

        stub_node a, b, c;
        a.next = &b;
        b.next = &c;
        c.next = nullptr;

        cache.adopt(&a, 3);
        CHECK(cache.size() == std::size_t{3});
        CHECK(cache.pop() == &a);
        CHECK(cache.size() == std::size_t{2});
        CHECK(cache.pop() == &b);
        CHECK(cache.size() == std::size_t{1});
        CHECK(cache.pop() == &c);
        CHECK(cache.size() == std::size_t{0});
        CHECK(cache.pop() == nullptr);
    }
}
