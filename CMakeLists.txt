cmake_minimum_required(VERSION 3.28)
project(nexus CXX)

if(PROJECT_IS_TOP_LEVEL)
    set(CMAKE_CXX_STANDARD 26)
    set(CMAKE_CXX_STANDARD_REQUIRED ON)
    set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
    file(CREATE_LINK "${CMAKE_BINARY_DIR}/compile_commands.json"
         "${CMAKE_CURRENT_SOURCE_DIR}/compile_commands.json" SYMBOLIC)

    include(CTest)

    # -DSANITIZER=address|thread, UBSan always layered on top
    set(SANITIZER "" CACHE STRING "sanitizer: address or thread")
    if(SANITIZER)
        add_compile_options(-fsanitize=${SANITIZER},undefined -fno-omit-frame-pointer -g
                            -fno-sanitize-recover=all)
        add_link_options(-fsanitize=${SANITIZER},undefined)
    endif()
endif()

find_package(Threads REQUIRED)

# Header-only library. 公共头含契约语法: 无 -fcontracts 时可编译但链接期缺
# handle_contract_violation, 故经 INTERFACE 注入该 flag(仅 GCC, Clang 无此选项);
# 契约求值语义不下发, 由下游自选
add_library(nexus INTERFACE)
add_library(huxint::nexus ALIAS nexus)
target_include_directories(nexus INTERFACE include)
target_compile_features(nexus INTERFACE cxx_std_26)
target_link_libraries(nexus INTERFACE Threads::Threads)
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    target_compile_options(nexus INTERFACE -fcontracts)
    target_link_options(nexus INTERFACE -fcontracts)
endif()

# 自有目标的编译面: 警告仅 PRIVATE(不波及 taskflow/doctest 等第三方头) +
# 契约求值语义(仅 GCC: Debug 下 enforce, 其余 ignore; 不挂 INTERFACE, 不随之下发)
function(nexus_own_compile_options tgt)
    target_compile_options(${tgt} PRIVATE -Wall -Wextra -Wshadow)
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        target_compile_options(
            ${tgt} PRIVATE
            $<IF:$<CONFIG:Debug>,-fcontract-evaluation-semantic=enforce,-fcontract-evaluation-semantic=ignore>)
    endif()
endfunction()

if(PROJECT_IS_TOP_LEVEL)
    add_executable(nexus_example src/main.cpp)
    target_link_libraries(nexus_example PRIVATE nexus)
    nexus_own_compile_options(nexus_example)

    add_executable(nexus_tests tests/main.cpp tests/pool.cpp tests/task.cpp tests/parallel.cpp
                                    tests/detail.cpp)
    target_link_libraries(nexus_tests PRIVATE nexus)
    target_include_directories(nexus_tests PRIVATE tests)
    target_include_directories(nexus_tests SYSTEM PRIVATE tests/third_party)
    nexus_own_compile_options(nexus_tests)
    add_test(NAME nexus_tests COMMAND nexus_tests)

    add_executable(nexus_bench benchmarks/bench.cpp)
    target_link_libraries(nexus_bench PRIVATE nexus)
    target_include_directories(nexus_bench PRIVATE benchmarks)
    target_include_directories(nexus_bench SYSTEM PRIVATE benchmarks/third_party/taskflow_repo)
    nexus_own_compile_options(nexus_bench)

    # 独立粒度扫描: wall time / CPU time 与单独采集的 trace 任务数.
    add_executable(nexus_parallel_bench benchmarks/parallel_bench.cpp)
    target_link_libraries(nexus_parallel_bench PRIVATE nexus)
    nexus_own_compile_options(nexus_parallel_bench)

    add_executable(nexus_allocation_bench benchmarks/allocation_bench.cpp)
    target_link_libraries(nexus_allocation_bench PRIVATE nexus)
    nexus_own_compile_options(nexus_allocation_bench)

    add_executable(nexus_core_bench benchmarks/core_bench.cpp)
    target_link_libraries(nexus_core_bench PRIVATE nexus)
    nexus_own_compile_options(nexus_core_bench)

    # oneTBB: 系统包引入(未随仓库分发), 未找到时跳过 TBB 对比行
    find_package(TBB CONFIG QUIET)
    if(TBB_FOUND)
        target_link_libraries(nexus_bench PRIVATE TBB::tbb)
        target_compile_definitions(nexus_bench PRIVATE NEXUS_BENCH_TBB=1)
    endif()
endif()

# -DBUILD_MODULE=ON: module wrapper `huxint.nexus` (requires Ninja)
option(BUILD_MODULE "build the huxint.nexus module wrapper" OFF)
if(BUILD_MODULE)
    add_library(nexus_module STATIC)
    add_library(huxint::nexus_module ALIAS nexus_module)
    target_sources(nexus_module PUBLIC FILE_SET CXX_MODULES FILES module/nexus.cppm)
    target_link_libraries(nexus_module PUBLIC nexus)
    set_target_properties(nexus_module PROPERTIES CXX_SCAN_FOR_MODULES ON)
    nexus_own_compile_options(nexus_module)

    if(PROJECT_IS_TOP_LEVEL)
        add_executable(nexus_module_smoke module/smoke.cpp)
        target_link_libraries(nexus_module_smoke PRIVATE nexus_module)
        set_target_properties(nexus_module_smoke PROPERTIES CXX_SCAN_FOR_MODULES ON)
        nexus_own_compile_options(nexus_module_smoke)
        add_test(NAME nexus_module_smoke COMMAND nexus_module_smoke)
    endif()
endif()

if(PROJECT_IS_TOP_LEVEL)
    # -DWITH_STDEXEC=ON -DSTDEXEC_ROOT=<含 stdexec/ 的目录>: P2300 scheduler 集成
    # 可选依赖, 不进核心构建; 核心库保持零依赖 header-only
    option(WITH_STDEXEC "build stdexec (P2300) scheduler integration tests" OFF)
    if(WITH_STDEXEC)
        if(NOT STDEXEC_ROOT)
            message(FATAL_ERROR "WITH_STDEXEC=ON requires -DSTDEXEC_ROOT=<include root containing stdexec/>")
        endif()
        add_executable(nexus_stdexec_tests tests/stdexec.cpp)
        target_link_libraries(nexus_stdexec_tests PRIVATE nexus)
        # SYSTEM: 第三方头告警不属于本库承诺的零警告面
        target_include_directories(nexus_stdexec_tests SYSTEM PRIVATE ${STDEXEC_ROOT} tests/third_party)
        target_include_directories(nexus_stdexec_tests PRIVATE tests)
        nexus_own_compile_options(nexus_stdexec_tests)
        # 关闭模块依赖扫描: 扫描注入的 -fmodules-ts 与 stdexec 头在 GCC 16 上
        # 触发编译器内部错误(本目标无模块单元, 扫描本无必要)
        set_target_properties(nexus_stdexec_tests PROPERTIES CXX_SCAN_FOR_MODULES OFF)
        add_test(NAME nexus_stdexec_tests COMMAND nexus_stdexec_tests)
    endif()

    if(SANITIZER STREQUAL "thread")
        set(nexus_tsan_env "TSAN_OPTIONS=suppressions=${CMAKE_CURRENT_SOURCE_DIR}/tests/tsan.supp")
        set_tests_properties(nexus_tests PROPERTIES ENVIRONMENT "${nexus_tsan_env}")
        if(TARGET nexus_module_smoke)
            set_tests_properties(nexus_module_smoke PROPERTIES ENVIRONMENT "${nexus_tsan_env}")
        endif()
        if(TARGET nexus_stdexec_tests)
            set_tests_properties(nexus_stdexec_tests PROPERTIES ENVIRONMENT "${nexus_tsan_env}")
        endif()
    endif()
endif()
