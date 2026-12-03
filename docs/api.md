# 接口与任务模型

[项目首页](../README.md) · [配置与运行](build.md)

`submit()` 返回 `task<T>`，`get()` 返回 `std::expected<T, std::exception_ptr>`。
提交失败与任务体异常进入同一个结果通道，成功结果只能领取一次。
完整使用示例见 [src/main.cpp](../src/main.cpp)。

## 提交与并行

| 接口 | 行为 |
| :--- | :--- |
| `submit(f, args...)` | 返回 `task<R>`，通过 `get()` 等待并取值；启用 `priority` 标签时支持 `submit(task_priority, f, args...)` |
| `execute(f, args...)` | 即发即忘，回调须 `noexcept`；普通重载返回 `submit_status`，仅接收 `std::stop_token` 首参的重载返回 `[[nodiscard]] std::expected<std::stop_source, submit_error>`；启用 `priority` 标签时均支持 `task_priority` 首参重载 |
| `submit_each(range, f)` | 批量提交单趟或多趟区间，元素按值拷贝入各闭包，返回 `std::expected<std::vector<task<R>>, submit_error>` |
| `fork_join(f, g)` | 结构化 work-first 分治：`f` 入队、`g` 内联执行，阻塞等待两支均完成后汇合返回 `std::expected<R, std::exception_ptr>`（双非 `void` 返回 `std::pair<R1, R2>`，单非 `void` 返回该值，双 `void` 返回 `void`）；支持捕获栈局部变量与异常透传，在 worker 内嵌套调用自动帮助窃取、不死锁；池已关闭时两支均不执行并返回 `submit_error::stopped` |
| `parallel_map(p, range, f)` | 惰性视图 `parallel_view`，首次迭代或 `run()` 时整批提交，按输入顺序产出 `std::expected<R, std::exception_ptr>` |
| `parallel_for(p, range, f)` | 对每个元素调用返回 `void` 的 `f`，阻塞至完成，返回 `[[nodiscard]] std::expected<void, std::exception_ptr>`（首个提交或回调错误） |
| `parallel_map_chunked(p, range, f, grain = 0)` | 要求 `std::ranges::forward_range`；按 `grain` 分块（`0` 或省略取 `p.thread_count()`），回调接收子区间视图，返回 `parallel_view` |
| `parallel_for_chunked(p, range, f, grain = 0)` | 要求 `std::ranges::forward_range` 且 `f` 返回 `void`；分块规则同上，返回 `[[nodiscard]] std::expected<void, std::exception_ptr>` |

`submit_status` 派生自 `std::expected<void, submit_error>`，去掉了类型级 `[[nodiscard]]`，由 `execute` 返回。

`parallel_map` / `parallel_map_chunked` 返回的 `parallel_view` 为单趟视图，不可拷贝且不可移动：
迭代按原始顺序产出 `std::expected<R, std::exception_ptr>`，`run()` 可在不收集返回值时整批执行并返回首个错误，
`batch_error()` 检查整批提交错误，`~parallel_view()` 阻塞至全部已提交任务完成。

`parallel_for` 自动安排分块调度（栈上侵入式节点零堆分配），单个元素抛出异常后仍会处理其余元素，并保留首个错误。
所有 `sized_range` 且 `random_access_range` 的区间（含连续容器、`std::deque`、`std::views::iota` 及 `reverse` / `stride` / `zip` / `transform` 等视图）均直接按下标并行访问。

区间类别与元素传递：
- `parallel_map_chunked` 与 `parallel_for_chunked` 要求 `std::ranges::forward_range`，回调接收底层区间的子视图。
- `parallel_map` 与 `parallel_for` 接受任意 `std::ranges::input_range`（如 `std::views::istream`）：`forward_range` 的左值元素按引用访问、可原地修改；单趟输入和代理引用在提交线程按值快照（全部快照准备成功后才发布任务），修改快照不会写回输入。`submit_each` 同样接受 `input_range`，元素一律按值拷贝。
- 并行回调需要支持并发调用，底层区间数据须在任务完成（及 `parallel_view` 析构）前保持有效。

## 任务组合

| 接口 | 行为 |
| :--- | :--- |
| `map(f)` | 变换成功值；元组支持展开传参 |
| `and_then(f)` | 接续返回 `task<U>` 的计算 |
| `inspect(f)` | 观察成功值（左值引用），保留原结果 |
| `when_all(tasks...)` | 汇合非 `void` 任务包，返回 `task<std::tuple<Ts...>>` |
| `when_all(std::move(tasks))` | 汇合右值 `std::ranges::sized_range`：值任务返回 `task<std::vector<T>>`，`task<void>` 区间返回 `task<void>` |

```cpp
auto sum = when_all(
    p.submit([] { return 100; }),
    p.submit([] { return 200; })
).map([](int a, int b) { return a + b; });
```

续延内联执行，适合短计算；父任务已完成时直接在调用线程执行，并省去续延节点分配。
重计算可在 `and_then` 中再次 `submit`。

## 等待、状态与取消

- **池等待与状态**：`p.wait()` 阻塞等待全池任务完成；`p.wait_for(d)` / `p.wait_until(tp)` 带超时等待并返回 `bool`；`p.running()` 查询池是否尚未开始关闭；`p.thread_count()` 返回工作线程数。
- **句柄等待与状态**：`task::wait()` 只等待当前任务而不取值；`task::ready()` 非阻塞查询是否已完成；`task::valid()` 检查句柄是否持有任务状态。
- **关闭策略**：`shutdown(shutdown_policy::drain)` 排空退出（析构默认采用此策略）；`shutdown(shutdown_policy::discard)` 尽力丢弃排队任务并以取消语义终结其结果通道，同时等待运行中的任务结束。
- **协作取消**：需要响应运行期取消时，`std::stop_token` 必须作为回调的**首个参数**（`[](std::stop_token st, Args...)`）。任意 `basic_pool` 均原生支持：`submit()` 返回的 `task::request_stop()` 可取消尚未开跑的排队任务或阻止尚未执行的组合子回调（`map` / `and_then` / `inspect`）运行（不沿组合子链向上游传播）；`execute()` 对只接受 `std::stop_token` 首参的 `noexcept` 回调返回 `std::expected<std::stop_source, submit_error>`。
- **优先级重载**：在 `basic_pool<priority>` 下，`submit(task_priority, ...)` 与 `execute(task_priority, ...)` 支持 `task_priority::{high, normal, low}`（见 [线程池配置](build.md#线程池配置)）。
- **错误判别**：错误通道中的 `std::exception_ptr` 可用 `submit_error_of()`（提交期 `stopped` / `out_of_memory`）、`is_cancelled()`（`operation_cancelled`）与 `is_invalid_task()`（默认构造句柄或结果已被重复领取的 `invalid_task`）识别。

重入约束：池级 `wait()` 与 `shutdown()` 不可在本池任务体、`trace` 钩子、内联续延或任务捕获对象的析构函数中调用。
避免所有工作线程同时阻塞等待排队中的子任务，优先用组合子表达依赖；并行接口（`parallel_map` / `parallel_for`）在工作线程内的嵌套等待会自动帮助执行本池任务。

## P2300 (stdexec) 调度器

可选头文件 `#include <nexus/execution.hpp>` 将任意 `basic_pool` 适配为 P2300 `scheduler`（不包含在 `<nexus/nexus.hpp>` 中，核心库保持零依赖，消费方需自行提供 `stdexec`）：

```cpp
#include <nexus/nexus.hpp>
#include <nexus/execution.hpp>

huxint::nexus::pool p;
huxint::nexus::ex::pool_scheduler sched = huxint::nexus::ex::as_scheduler(p);
auto [v] = stdexec::sync_wait(sched.schedule() | stdexec::then([] { return 42; })).value();
```

`as_scheduler(p)` 返回轻量值类型 `pool_scheduler<Pool>`（按池地址比较相等；池已关闭时完成信号走 `set_stopped()`，分配失败走 `set_error`）。
与原生 `task` 组合子相比，接入 `stdexec` 可复用标准 sender/receiver 算法（`then`、`when_all`、`bulk` 等），但引入外部依赖，且 `stdexec::sync_wait` 会重抛异常而非通过 `std::expected` 返回错误。

## 架构

[架构总览](../README.md#架构)
