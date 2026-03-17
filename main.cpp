#include <iostream>
#include <vector>
#include <string>
#include <atomic>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <liburing.h>
#include <fcntl.h>
#include <unistd.h>
#include <cstring>
#include <chrono>
#include <fstream>
#include <iomanip>

class UringLogger {
private:
    static const size_t BUF_SIZE = 16 * 1024 * 1024; // 16MB
    struct io_uring ring;
    int fd;
    char *buffer1, *buffer2;
    char *current_buffer;
    size_t offset{0}; // 多线程下由 mutex 保护，不再需要 atomic
    std::mutex mtx;
    std::atomic<bool> running{true};

    void flush_to_disk(char* buf, size_t size) {
        if (size == 0) return;
        struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);
        io_uring_prep_write(sqe, fd, buf, size, 0); 
        io_uring_submit(&ring);
        
        struct io_uring_cqe *cqe;
        // 等待直到写入完成，确保 buffer 可以安全重用
        io_uring_wait_cqe(&ring, &cqe);
        io_uring_cqe_seen(&ring, cqe);
    }

public:
    UringLogger(const char* log_path) {
        fd = open(log_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) { perror("Open failed"); exit(1); }
        
        io_uring_queue_init(256, &ring, 0);

        // 修复 Warning：检查返回值
        if (posix_memalign((void**)&buffer1, 4096, BUF_SIZE) != 0) throw std::runtime_error("mem1 failed");
        if (posix_memalign((void**)&buffer2, 4096, BUF_SIZE) != 0) throw std::runtime_error("mem2 failed");
        
        current_buffer = buffer1;
    }

    void log(const std::string& msg) {
        size_t len = msg.length();
        std::lock_guard<std::mutex> lock(mtx);

        // 如果缓冲区满了，或者单条日志大得离谱（防御性编程）
        if (offset + len >= BUF_SIZE) {
            flush_to_disk(current_buffer, offset);
            offset = 0;
            current_buffer = (current_buffer == buffer1) ? buffer2 : buffer1;
        }

        // 确保不会溢出
        if (len < BUF_SIZE) {
            std::memcpy(current_buffer + offset, msg.c_str(), len);
            offset += len;
        }
    }

    ~UringLogger() {
        if (offset > 0) flush_to_disk(current_buffer, offset);
        io_uring_queue_exit(&ring);
        free(buffer1); free(buffer2);
        close(fd);
    }
};

void run_multithreaded_benchmark() {
    const int num_threads = 10;
    const int lines_per_thread = 500000; // 稍微减小一点总量，确保快速看到结果
    const std::string log_msg = "2026-03-17 15:30:00 [INFO] Thread concurrency test message.\n";
    const double total_mb = (double)(log_msg.length()) * num_threads * lines_per_thread / (1024.0 * 1024.0);

    std::cout << "\n======================================================" << std::endl;
    std::cout << "    UringLog CONCURRENCY Test (Multi-threaded)" << std::endl;
    std::cout << "======================================================" << std::endl;
    std::cout << "Test Config: " << num_threads << " threads, " << std::fixed << std::setprecision(2) << total_mb << " MB" << std::endl;
    std::cout << "------------------------------------------------------" << std::endl;

    // 1. 测试 Standard ofstream (带锁保护，因为 ofstream 本身并发写会乱序甚至崩溃)
    auto start_std = std::chrono::high_resolution_clock::now();
    {
        std::ofstream ofs("std_mt_log.txt");
        std::mutex ofs_mtx;
        std::vector<std::thread> workers;
        for(int t = 0; t < num_threads; ++t) {
            workers.emplace_back([&ofs, &ofs_mtx, &log_msg, lines_per_thread]() {
                for(int i = 0; i < lines_per_thread; ++i) {
                    std::lock_guard<std::mutex> lk(ofs_mtx);
                    ofs << log_msg;
                }
            });
        }
        for(auto& w : workers) w.join();
    }
    auto end_std = std::chrono::high_resolution_clock::now();
    std::chrono::duration<double> std_diff = end_std - start_std;
    std::cout << "1. Standard ofstream (MT): " << std_diff.count() << " s" << std::endl;

    // 2. 测试 UringLogger
    auto start_uring = std::chrono::high_resolution_clock::now();
    {
        UringLogger logger("uring_mt_log.txt");
        std::vector<std::thread> workers;
        for(int t = 0; t < num_threads; ++t) {
            workers.emplace_back([&logger, &log_msg, lines_per_thread]() {
                for(int i = 0; i < lines_per_thread; ++i) {
                    logger.log(log_msg);
                }
            });
        }
        for(auto& w : workers) w.join();
    }
    auto end_uring = std::chrono::high_resolution_clock::now();
    std::chrono::duration<double> uring_diff = end_uring - start_uring;
    
    std::cout << "2. UringLogger (MT):        " << uring_diff.count() << " s" << std::endl;
    
    double speedup = ((std_diff.count() - uring_diff.count()) / std_diff.count()) * 100.0;
    std::cout << "------------------------------------------------------" << std::endl;
    std::cout << "CONCURRENCY SPEEDUP: " << (speedup > 0 ? "+" : "") << std::fixed << std::setprecision(1) << speedup << std::endl;
    std::cout << "======================================================" << std::endl;
}

int main() {
    try {
        run_multithreaded_benchmark();
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
    }
    return 0;
}