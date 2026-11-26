#pragma once
#include "nexus/detail/mpmc_ring.hpp"
#include "nexus/detail/spinlock.hpp"
#include <atomic>
#include <concepts>
#include <cstddef>
#include <mutex>
#include <span>

namespace huxint::nexus::detail {

    /**
     * @brief 可增长的全局任务队列: Vyukov 有界环(快路径)+ 侵入式溢出链(慢路径)
     *
     * **为什么需要"扩容"**
     * 单纯的有界环在满时只有两条出路: 拒绝, 或让生产者阻塞等空槽(背压).
     * 背压会把队列深度直接摊到提交延迟的尾部(P99 爆炸), 并且在 worker 内嵌套
     * 提交时可能自锁 - 所有 worker 都在等空槽, 就没人消费了. 故本队列取
     * **不因容量拒绝, 不等待空槽**: 单项提交在环满时转入溢出链, 已串好的批次直接接链
     *
     * **为什么溢出链不分配内存**
     * 溢出链复用节点自身的 `next` 指针串成侵入式单链表. 提交方在发布时
     * 移交节点所有权, 此后队列可独占链接字段, 直至该节点出队.
     * 因此队列扩容的边际内存开销为零 - 节点本来就存在
     *
     * **保序与所有权**
     * 强保证为**精确一次所有权(不丢, 不重)**, 顺序为最大努力(best-effort FIFO):
     *  - 生产: 观测到溢出链非空时追加到溢出链尾, 避免主动插队回环;
     *  - 消费: 先排空环, 环空才取溢出链头, 并顺带从链头批量回填一批到环,
     *    使后续 pop 重回无锁快路径.
     * 存在两类良性重排窗口: (1) 生产者切换窗口 - 无锁预检读到溢出链为空的瞬间
     * 并发生产者刚建立溢出链, 该元素落入环而排在链头之前; (2) 消费者回填窗口 -
     * `pop_overflow_and_refill` 在返回链头首元素的同时将后续元素推入无锁环, 其他
     * 消费者可先从环中取走回填元素, 或在计数归零后与新入环元素交错. 这与池整体
     * 的 best-effort 调度语义一致(本地 deque 为 LIFO, 多分片与优先级均为近似序)
     *
     * **争用**
     * 链空时单节点的 push/pop 都走无锁环. 整批接链只改首尾指针,
     * 出队时的回填量由 REFILL_BATCH 限长.
     *
     * @tparam Node    任务节点类型, 须提供 `Node* next` 成员
     * @tparam RingCap 环容量(2 的幂)
     */
    template <typename Node, std::size_t RingCap>
        requires requires(Node* n) {
            { n->next } -> std::convertible_to<Node*>;
        }
    class global_queue {
        /// 单次回填上限: 把自旋锁的临界区钉死在常数时间内
        static constexpr std::size_t REFILL_BATCH = 64;

    public:
        /**
         * @brief 入队. 环满时接入溢出链, 不分配内存
         * @param n 非空节点; 其 next 由本队列接管
         */
        void push(Node* n) noexcept {
            // 快路径: 溢出链空且环有空位
            if (overflow_size_.load(std::memory_order_acquire) == 0) [[likely]] {
                if (ring_.try_push(n)) [[likely]] {
                    return;
                }
            }
            n->next = nullptr;
            push_list(n, n, 1);
        }

        /// 将预先串好的非空批次追加到链尾. last->next 须为空.
        void push_list(Node* first, Node* last, std::size_t count) noexcept {
            std::scoped_lock g{lock_};
            if (tail_) {
                tail_->next = first;
            } else {
                head_ = first;
            }
            tail_ = last;
            overflow_size_.store(overflow_size_.load(std::memory_order_relaxed) + count,
                                 std::memory_order_release);
        }

        /// 出队; 空则返回 nullptr
        [[nodiscard]]
        Node* pop() noexcept {
            if (Node* n = ring_.try_pop()) [[likely]] {
                return n;
            }
            // 环空才碰锁: 稳态下这条分支等于"队列真的空了"
            if (overflow_size_.load(std::memory_order_acquire) == 0) [[likely]] {
                return nullptr;
            }
            return pop_overflow_and_refill();
        }

        std::size_t pop_batch(std::span<Node*> out) noexcept {
            if (out.empty()) {
                return 0;
            }
            if (const auto count = ring_.try_pop_batch(out); count != 0) {
                return count;
            }
            if (overflow_size_.load(std::memory_order_acquire) == 0) {
                return 0;
            }
            if (Node* first = pop_overflow_and_refill()) {
                out[0] = first;
                return 1 + ring_.try_pop_batch(out.subspan(1));
            }
            return 0;
        }

        /// 近似深度(调度启发与观测用, 不作同步依据)
        [[nodiscard]]
        std::size_t size_approx() const noexcept {
            return ring_.size_approx() + overflow_size_.load(std::memory_order_relaxed);
        }

    private:
        /// 取走溢出链头, 并顺带把接下来的一批搬回环
        /// @return 最老的那个节点; 若竞争中已被别的消费者取空则 nullptr
        [[nodiscard]]
        Node* pop_overflow_and_refill() noexcept {
            std::scoped_lock g{lock_};
            Node* first = head_;
            if (!first) { // 竞争者先到, 链已空
                return nullptr;
            }

            head_ = first->next;
            first->next = nullptr;
            std::size_t removed = 1;

            // 回填: 让后续 pop 回到无锁环上; 批量上限保证临界区常数时间.
            // 必须先断链再发布: try_push 一旦成功, 节点立即对其他消费者可见,
            // 随时可能被取走执行并回收(缓存满时直接归还分配器), 此后本线程
            // 不得再触碰它; 未发布成功则链指针原样恢复, 链保持完整
            for (std::size_t i = 0; i < REFILL_BATCH && head_; ++i) {
                Node* n = head_;
                Node* next = n->next;
                n->next = nullptr;
                if (!ring_.try_push(n)) { // 环又满了(生产者正猛灌), 留在链上
                    n->next = next;
                    break;
                }
                head_ = next;
                ++removed;
            }
            if (!head_) {
                tail_ = nullptr;
            }

            overflow_size_.store(overflow_size_.load(std::memory_order_relaxed) - removed,
                                 std::memory_order_release);
            return first;
        }

        mpmc_ring<Node*, RingCap> ring_{};

        /// 溢出链的无锁预检计数. 生产者据此保序(非空即绕开环),
        /// 消费者据此避免在稳态下触碰自旋锁
        alignas(64) std::atomic<std::size_t> overflow_size_{0};

        alignas(64) spinlock lock_{};
        Node* head_ = nullptr;
        Node* tail_ = nullptr;
    };

} // namespace huxint::nexus::detail
