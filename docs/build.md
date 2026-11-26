# 配置与运行

[项目首页](../README.md) · [接口与任务模型](api.md)

## 构建与接入

需要 **GCC 16.2+、CMake 3.28+、Ninja**。核心库仅含头文件，无第三方运行时依赖。

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/nexus_example
```

接入已有 CMake 项目：

```cmake
add_subdirectory(external/nexus)
target_link_libraries(your_app PRIVATE huxint::nexus)
```

直接使用头文件时，添加 `include/` 并指定 `-std=c++26 -fcontracts -pthread`。
注意：GCC 的 `-fcontracts` 即使在 `-O2` 或下游 `Release` 构建下也默认采用 `enforce` 求值语义（`huxint::nexus` 仅通过 `INTERFACE` 注入 `-fcontracts` 以满足链接要求，不强制覆盖求值语义）；下游 CMake 目标或直接引入头文件的 Release 构建若需消除契约检查开销，应显式添加 `-fcontract-evaluation-semantic=ignore`。

### 可选构建项

将所需选项加在 CMake 配置命令后即可，无需修改核心库。

| 选项 | 用途 |
| :--- | :--- |
| `-DCMAKE_BUILD_TYPE=Debug` | 调试构建，本仓库自有目标启用 `enforce` 契约检查 |
| `-DSANITIZER=address` / `thread` | 启用 ASan 或 TSan，均同时启用 UBSan |
| `-DBUILD_MODULE=ON` | 构建 `huxint.nexus` 模块及冒烟测试（须使用 `-G Ninja`，不支持 `Unix Makefiles`） |
| `-DWITH_STDEXEC=ON -DSTDEXEC_ROOT=<include-root>` | 构建 stdexec 集成测试；路径下须包含 `stdexec/` |

模块模式下 CMake 消费方链接 `huxint::nexus_module`（`nexus_module` 的别名目标），源码中使用 `import huxint.nexus;`，并将使用方所需的标准库头置于 `import` 之前。参见 [模块示例](../module/smoke.cpp)。

## 线程池配置

```cpp
huxint::nexus::basic_pool<huxint::nexus::priority> p({.threads = 4});
```

普通用途使用 `pool` 即可。运行期选项为 `threads`（`0` 表示硬件并发数）、
`spin_budget`（默认 64 µs）和 `hooks`（仅在启用 `trace` 标签时生效）。直接构造可能抛出异常；需要返回值式零抛构造时使用 `pool::try_create()`，返回 `std::expected<std::unique_ptr<pool>, submit_error>`（泛型池同理返回对应 `basic_pool` 的 `unique_ptr`）。

| `basic_pool` 标签 | 能力 |
| :--- | :--- |
| `priority` | high / normal / low 三层优先级，按尽力而为的方式调度 |
| `cancellable` | 接收 `stop_token` 首参的 `execute` 返回 `std::expected<std::stop_source, submit_error>` |
| `trace` | 启用 `hooks` 中的 `on_enqueue` / `on_begin` / `on_end` 钩子 |
| `worker_cap<N>` | 工作线程句柄容器使用静态容量 `N` |
| `queue_cap<G, L>` | 每个优先级层的全局环总容量 `G`（最多均分至 8 个分片，如默认 `65536 = 8 × 8192`）与单线程本地队列容量 `L`（默认 `256`），均须为不小于 2 的 2 的幂 |

## 运行基准

默认构建包含以下程序，运行时避免同时编译或执行其他基准：

| 程序 | 用途 |
| :--- | :--- |
| `./build/nexus_bench` | 与 Taskflow、BS::thread_pool、moodycamel 对比池进行完整对照 |
| `./build/nexus_parallel_bench` | 扫描输入规模、线程数与负载分布，输出 wall/CPU 时间及单独采集的任务数 |
| `./build/nexus_allocation_bench` | 统计普通 `operator new` 的调用次数和累计请求字节数，不是峰值内存 |
| `./build/nexus_core_bench` | 测量建池至首个结果和销毁、整数索引遍历、批量提交与结果汇合的耗时中位数 |

`./build/nexus_bench` 与 `./build/nexus_parallel_bench` 支持 `--quick` 缩短扫描；`./build/nexus_parallel_bench` 还支持 `--tuned`（与 `--quick` 互斥），单独测量显式 `grain=256`。
安装 oneTBB 后，配置阶段会自动将其加入第三方对照。
