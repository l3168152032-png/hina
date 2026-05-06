UringLog: 基于 io_uring 的高性能异步日志引擎

项目简介
UringLog 是一个专为 Linux 高并发服务器设计的异步日志库。它通过利用 Linux 5.1+ 内核引入的顶级异步 I/O 特性 io_uring，配合 双缓冲区 (Double Buffering) 架构，彻底解决了传统同步日志库在极端负载下的系统调用开销与 IO 阻塞问题。

核心架构与特性异步非阻塞 I/O：
使用 io_uring 替换传统的 write 系统调用，实现用户态与内核态的零拷贝意图传递，大幅降低上下文切换频率。双缓冲区架构：前端业务线程写入 A 缓冲区，后端 I/O 线程异步刷新 B 缓冲区。通过指针交换实现生产与消费的完全解耦。线程安全设计：针对多线程并发场景优化，采用细粒度锁保护内存拷贝，确保在 10+ 并发线程压力下依然保持稳定吞吐。工程化调优：支持 O_DIRECT 直写模式（可选），绕过 Page Cache 以消除内核刷脏页导致的延迟抖动（Latency Spikes）。

性能表现 (Benchmark)
在 WSL2 (Ubuntu 22.04, Kernel 6.6) 环境下，模拟 10 线程并发写入 572 MB 日志数据的测试结果如下：指标Standard ofstream (MT)UringLog (Ours)提升比例总耗时 (Latency)0.90 s0.43 s+52.0%吞吐量 (Throughput)~635 MB/s~1330 MB/s2.1x结论：在高并发压力测试中，UringLog 相比标准库提升了约 52% 的处理效率，有效压榨了现代 SSD 的物理性能。
快速开始
依赖要求Linux Kernel 5.1+ (推荐 5.10+)
liburing-dev