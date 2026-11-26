#pragma once
// P2300 (stdexec) 暴露面: 池作为 scheduler. 可选依赖 - 本头不进
// nexus.hpp 的无条件包含链, 核心库保持零依赖 header-only;
// 消费方须自行提供 stdexec (2024.12.08 验证) 并显式包含本头
//
// 与零 throw 组合子(task::map / when_all)的取舍: stdexec 面获得标准
// sender/receiver 算法组合(then / when_all / split / bulk ...), 代价是
// 依赖与 sync_wait 的重抛语义(本库组合子经 expected 报错, 不抛)
#include "nexus/pool.hpp"
#include "nexus/task.hpp"
#include <stdexec/execution.hpp>
#include <concepts>
#include <exception>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace huxint::nexus::ex {

    template <typename Pool>
        requires detail::is_basic_pool_v<Pool>
    class pool_scheduler;

    namespace exd {

        /// connect 产物: start() 把完成工作投递到池. op state 由消费者按
        /// sender/receiver 协议原地持有至完成信号发出, 闭包捕获 this 依赖此约定
        template <typename Pool, typename Receiver>
        class schedule_op {
        public:
            template <typename R>
                requires std::constructible_from<Receiver, R&&>
            schedule_op(Pool* p, R&& rcvr) noexcept(
                std::is_nothrow_constructible_v<Receiver, R&&>)
                : pool_(p), rcvr_(std::forward<R>(rcvr)) {}

            schedule_op(const schedule_op&) = delete;
            schedule_op& operator=(const schedule_op&) = delete;
            schedule_op(schedule_op&&) = delete;
            schedule_op& operator=(schedule_op&&) = delete;

            void start() & noexcept {
                if (stdexec::get_stop_token(stdexec::get_env(rcvr_)).stop_requested()) {
                    stdexec::set_stopped(std::move(rcvr_));
                    return;
                }
                // receiver 的完成操作按 P2300 为 noexcept(stdexec 静态断言之);
                // 经 execute_raw 感知 shutdown(discard) 丢弃, 并在开跑前复查停止请求
                auto ok = detail::pool_access::execute_raw(*pool_, [this](bool run) noexcept {
                    if (!run ||
                        stdexec::get_stop_token(stdexec::get_env(rcvr_)).stop_requested()) {
                        stdexec::set_stopped(std::move(rcvr_));
                    } else {
                        stdexec::set_value(std::move(rcvr_));
                    }
                });
                if (ok) {
                    return;
                }
                // 提交被拒不等于完成: 池已关闭报停止, 分配失败经共享错误指针报告
                if (ok.error() == submit_error::stopped) {
                    stdexec::set_stopped(std::move(rcvr_));
                } else {
                    stdexec::set_error(std::move(rcvr_), detail::shared_error<std::bad_alloc>());
                }
            }

        private:
            Pool* pool_;
            Receiver rcvr_;
        };

        /// schedule 的产物: 完成签名确定的环境确定性 sender
        template <typename Pool>
        class schedule_sender {
        public:
            using sender_concept = stdexec::sender_t;
            using completion_signatures = stdexec::completion_signatures<
                stdexec::set_value_t(),
                stdexec::set_error_t(std::exception_ptr),
                stdexec::set_stopped_t()>;

            explicit schedule_sender(Pool& p) noexcept : pool_(std::addressof(p)) {}

            template <typename Receiver>
                requires std::constructible_from<std::decay_t<Receiver>, Receiver&&>
            friend auto tag_invoke(stdexec::connect_t, const schedule_sender& self,
                                   Receiver&& rcvr) noexcept(
                std::is_nothrow_constructible_v<std::decay_t<Receiver>, Receiver&&>) {
                return schedule_op<Pool, std::decay_t<Receiver>>{self.pool_,
                                                                 std::forward<Receiver>(rcvr)};
            }

            /// 环境暴露完成调度器: when_all / continuation 等算法据此转发
            friend auto tag_invoke(stdexec::get_env_t, const schedule_sender& self) noexcept {
                return stdexec::env{stdexec::prop{
                    stdexec::get_completion_scheduler<stdexec::set_value_t>,
                    pool_scheduler<Pool>{*self.pool_}}};
            }

        private:
            Pool* pool_;
        };

    } // namespace exd

    /**
     * @brief 池的 scheduler 视图: schedule() 在池上投递一个完成信号
     *
     * 轻量值类型(单指针), 拷贝廉价; 相等比较按池身份
     *
     * stdexec 2024.12 的 scheduler / operation_state 为结构化概念,
     * 仅 sender 需要 sender_concept 别名
     */
    template <typename Pool>
        requires detail::is_basic_pool_v<Pool>
    class pool_scheduler {
    public:
        explicit pool_scheduler(Pool& p) noexcept : pool_(std::addressof(p)) {}

        [[nodiscard]]
        exd::schedule_sender<Pool> schedule() const noexcept {
            return exd::schedule_sender<Pool>{*pool_};
        }

        [[nodiscard]]
        friend bool operator==(const pool_scheduler& a, const pool_scheduler& b) noexcept {
            return a.pool_ == b.pool_;
        }

    private:
        Pool* pool_;
    };

    /// 池 -> scheduler 的适配入口(独立自由函数, 避免 pool.hpp 反向依赖)
    template <typename Pool>
        requires detail::is_basic_pool_v<Pool>
    [[nodiscard]]
    pool_scheduler<Pool> as_scheduler(Pool& p) noexcept {
        return pool_scheduler<Pool>{p};
    }

} // namespace huxint::nexus::ex
