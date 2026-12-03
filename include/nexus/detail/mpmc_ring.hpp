#pragma once
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <span>
#include <type_traits>

namespace huxint::nexus::detail {

    /// Vyukov 有界 MPMC 环形队列. 槽类型为指针
    /// 快路径纯无锁; 满/空语义由调用方处理(try_push 返回 false, try_pop 返回 nullptr)
    ///
    /// 槽位保持紧凑 16B, 并通过缓存行转置索引把连续逻辑槽映射到不同 64B 缓存行,
    /// 在避免相邻生产者/消费者伪共享的同时把环内存占用压缩为按行填充方案的 1/4
    template <typename T, std::size_t Capacity>
        requires(Capacity >= 2 && std::has_single_bit(Capacity) && std::is_pointer_v<T>)
    class mpmc_ring {
        static constexpr std::size_t mask = Capacity - 1;

        struct cell {
            std::atomic<std::size_t> seq;
            T value{};
        };

        static constexpr std::size_t slots_per_line = 64 / sizeof(cell);

        [[nodiscard]]
        static constexpr std::size_t slot_index(std::size_t pos) noexcept {
            const std::size_t masked = pos & mask;
            if constexpr (slots_per_line >= 2 && std::has_single_bit(slots_per_line) &&
                          Capacity >= slots_per_line * 2) {
                constexpr std::size_t num_lines = Capacity / slots_per_line;
                constexpr unsigned line_shift = std::countr_zero(slots_per_line);
                constexpr unsigned line_bits = std::countr_zero(num_lines);
                const std::size_t line = masked & (num_lines - 1);
                const std::size_t off = masked >> line_bits;
                return (line << line_shift) | off;
            } else {
                return masked;
            }
        }

    public:
        mpmc_ring() noexcept {
            for (std::size_t i = 0; i < Capacity; ++i) {
                cells_[slot_index(i)].seq.store(i, std::memory_order_relaxed);
            }
        }

        /// 入队一个元素; 满则返回 false
        bool try_push(T value) noexcept {
            std::size_t pos = tail_.load(std::memory_order_relaxed);
            for (;;) {
                cell& c = cells_[slot_index(pos)];
                const std::size_t seq = c.seq.load(std::memory_order_acquire);
                const auto dif = static_cast<std::ptrdiff_t>(seq - pos);
                if (dif == 0) {
                    if (tail_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed,
                                                    std::memory_order_relaxed)) {
                        // seq == pos 即该槽对本轮位置为空; CAS 成功后本线程独占
                        // 该槽, 直至把 seq 发布为 pos+1
                        c.value = value;
                        c.seq.store(pos + 1, std::memory_order_release);
                        return true;
                    }
                } else if (dif < 0) {
                    return false; // 队列已满
                } else {
                    pos = tail_.load(std::memory_order_relaxed); // tail 落后, 重读
                }
            }
        }

        /// 出队一个元素; 空则返回 nullptr
        [[nodiscard]]
        T try_pop() noexcept {
            std::size_t pos = head_.load(std::memory_order_relaxed);
            for (;;) {
                cell& c = cells_[slot_index(pos)];
                const std::size_t seq = c.seq.load(std::memory_order_acquire);
                const auto dif = static_cast<std::ptrdiff_t>(seq - (pos + 1));
                if (dif == 0) {
                    if (head_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed,
                                                    std::memory_order_relaxed)) {
                        // seq == pos+1 即该槽已写入待弹出; CAS 成功后本线程独占
                        // 该槽, 直至把 seq 发布为 pos+Capacity(下一轮的空)
                        T v = c.value;
                        c.seq.store(pos + Capacity, std::memory_order_release);
                        return v;
                    }
                } else if (dif < 0) {
                    return nullptr; // 队列为空
                } else {
                    pos = head_.load(std::memory_order_relaxed); // head 落后, 重读
                }
            }
        }

        /// 一次 CAS 领取连续已发布的槽; seq 在读取值后才释放, 生产者不会提前复用.
        std::size_t try_pop_batch(std::span<T> out) noexcept {
            const std::size_t limit = out.size() < Capacity ? out.size() : Capacity;
            if (limit == 0) {
                return 0;
            }
            std::size_t pos = head_.load(std::memory_order_relaxed);
            for (;;) {
                std::size_t count = 0;
                std::ptrdiff_t dif = 0;
                for (; count < limit; ++count) {
                    const std::size_t slot = pos + count;
                    const std::size_t seq =
                        cells_[slot_index(slot)].seq.load(std::memory_order_acquire);
                    dif = static_cast<std::ptrdiff_t>(seq - (slot + 1));
                    if (dif != 0) {
                        break;
                    }
                }
                if (count == 0) {
                    if (dif < 0) {
                        return 0;
                    }
                    pos = head_.load(std::memory_order_relaxed);
                    continue;
                }
                if (!head_.compare_exchange_weak(pos, pos + count, std::memory_order_relaxed,
                                                 std::memory_order_relaxed)) {
                    continue;
                }
                for (std::size_t i = 0; i < count; ++i) {
                    cell& c = cells_[slot_index(pos + i)];
                    out[i] = c.value;
                    c.seq.store(pos + i + Capacity, std::memory_order_release);
                }
                return count;
            }
        }

        [[nodiscard]]
        std::size_t size_approx() const noexcept {
            const auto h = head_.load(std::memory_order_relaxed);
            const auto t = tail_.load(std::memory_order_relaxed);
            const auto d = static_cast<std::ptrdiff_t>(t - h);
            return d > 0 ? static_cast<std::size_t>(d) : 0;
        }

    private:
        alignas(64) std::atomic<std::size_t> head_{0};
        alignas(64) std::atomic<std::size_t> tail_{0};
        alignas(64) std::array<cell, Capacity> cells_;
    };

} // namespace huxint::nexus::detail
