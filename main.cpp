#include <iostream>
#include <vector>
#include <string>
#include <atomic>
#include <mutex>
#include <thread>
#include <liburing.h>
#include <fcntl.h>
#include <unistd.h>
#include <cstring>
#include <chrono>
#include <fstream>
#include <iomanip>

// ============================================================
// UringLogger — 基于 io_uring 的高性能异步日志系统
// 后台 IO 线程 + Double Buffering + 原子交换，生产者不阻塞
// ============================================================
class UringLogger {
private:
    static const size_t BUF_SIZE = 16 * 1024 * 1024; // 16MB
    struct io_uring ring_;
    int fd_;
    char *buf_a_, *buf_b_;
    char *front_;            // 生产者写入
    char *back_;             // IO 线程写出
    size_t front_off_{0};
    size_t back_len_{0};
    std::mutex mtx_;
    std::thread io_thread_;
    std::atomic<bool> running_{true};
    std::atomic<bool> pending_{false};
    std::atomic<bool> io_done_{true};

    void io_worker() {
        while (running_.load(std::memory_order_relaxed) || pending_.load(std::memory_order_relaxed)) {
            if (pending_.load(std::memory_order_acquire) && io_done_.load(std::memory_order_relaxed)) {
                struct io_uring_sqe *sqe = io_uring_get_sqe(&ring_);
                if (!sqe) {
                    std::this_thread::sleep_for(std::chrono::microseconds(50));
                    continue;
                }
                // offset=-1 使用并更新 fd 当前文件偏移量，不再覆盖文件开头
                io_uring_prep_write(sqe, fd_, back_, back_len_, -1);
                int submitted = io_uring_submit(&ring_);
                if (submitted < 0) {
                    std::cerr << "[UringLogger] io_uring_submit failed: " << -submitted << std::endl;
                    continue;
                }

                struct io_uring_cqe *cqe;
                int ret = io_uring_wait_cqe(&ring_, &cqe);
                if (ret == 0) {
                    if (cqe->res < 0) {
                        std::cerr << "[UringLogger] write error: " << -cqe->res << std::endl;
                    }
                } else {
                    std::cerr << "[UringLogger] wait_cqe error: " << -ret << std::endl;
                }
                io_uring_cqe_seen(&ring_, cqe);
                pending_.store(false, std::memory_order_release);
            } else {
                std::this_thread::sleep_for(std::chrono::microseconds(100));
            }
        }
    }

public:
    explicit UringLogger(const char* log_path) {
        fd_ = open(log_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd_ < 0) { perror("open failed"); exit(1); }

        struct io_uring_params params = {};
        if (io_uring_queue_init_params(256, &ring_, &params) != 0) {
            throw std::runtime_error("io_uring_queue_init failed");
        }

        if (posix_memalign((void**)&buf_a_, 4096, BUF_SIZE) != 0)
            throw std::runtime_error("posix_memalign buf_a failed");
        if (posix_memalign((void**)&buf_b_, 4096, BUF_SIZE) != 0)
            throw std::runtime_error("posix_memalign buf_b failed");

        front_ = buf_a_;
        back_  = buf_b_;

        io_thread_ = std::thread(&UringLogger::io_worker, this);
    }

    void log(const std::string& msg) {
        size_t len = msg.length();
        if (len >= BUF_SIZE) return;  // 单条过大，丢弃

        std::lock_guard<std::mutex> lock(mtx_);

        if (front_off_ + len >= BUF_SIZE) {
            // 等待上一轮 IO 完成
            while (!io_done_.load(std::memory_order_relaxed)) {
                std::this_thread::yield();
            }
            // 原子交换前后台 buffer，生产者立即继续
            back_len_ = front_off_;
            std::swap(front_, back_);
            front_off_ = 0;
            io_done_.store(false, std::memory_order_relaxed);
            pending_.store(true, std::memory_order_release);
        }

        std::memcpy(front_ + front_off_, msg.data(), len);
        front_off_ += len;
    }

    ~UringLogger() {
        // 刷出 front_ 中剩余数据
        if (front_off_ > 0) {
            while (!io_done_.load(std::memory_order_relaxed)) {
                std::this_thread::yield();
            }
            back_len_ = front_off_;
            std::swap(front_, back_);
            front_off_ = 0;
            io_done_.store(false, std::memory_order_relaxed);
            pending_.store(true, std::memory_order_release);
        }
        running_.store(false, std::memory_order_relaxed);
        if (io_thread_.joinable()) io_thread_.join();
        io_uring_queue_exit(&ring_);
        free(buf_a_); free(buf_b_);
        close(fd_);
    }

    UringLogger(const UringLogger&) = delete;
    UringLogger& operator=(const UringLogger&) = delete;
};

// ============================================================
// BufferedOfstream — 公平对比：与 UringLogger 同等 16MB 用户态缓冲
// ============================================================
class BufferedOfstream {
    static const size_t BUF_SIZE = 16 * 1024 * 1024;
    std::ofstream ofs_;
    char* buf_;
    size_t off_{0};
    std::mutex mtx_;
public:
    explicit BufferedOfstream(const char* path) {
        buf_ = (char*)malloc(BUF_SIZE);
        if (!buf_) throw std::runtime_error("malloc failed");
        ofs_.rdbuf()->pubsetbuf(nullptr, 0);
        ofs_.open(path);
    }
    void write(const std::string& msg) {
        size_t len = msg.length();
        if (len >= BUF_SIZE) return;
        std::lock_guard<std::mutex> lk(mtx_);
        if (off_ + len >= BUF_SIZE) {
            ofs_.write(buf_, off_);
            off_ = 0;
        }
        std::memcpy(buf_ + off_, msg.data(), len);
        off_ += len;
    }
    ~BufferedOfstream() {
        if (off_ > 0) ofs_.write(buf_, off_);
        ofs_.close();
        free(buf_);
    }
};

// ============================================================
// Benchmark
// ============================================================
void run_multithreaded_benchmark() {
    const int num_threads = 10;
    const int lines_per_thread = 500000;
    const std::string log_msg = "2026-03-17 15:30:00 [INFO] Thread concurrency test message.\n";
    const double total_mb = (double)(log_msg.length()) * num_threads * lines_per_thread / (1024.0 * 1024.0);

    std::cout << "\n======================================================" << std::endl;
    std::cout << "    UringLog CONCURRENCY Test (Multi-threaded)" << std::endl;
    std::cout << "======================================================" << std::endl;
    std::cout << "Test Config: " << num_threads << " threads, " << std::fixed << std::setprecision(2) << total_mb << " MB" << std::endl;
    std::cout << "Both backends use 16MB user-space buffer for fair comparison." << std::endl;
    std::cout << "------------------------------------------------------" << std::endl;

    // 1. BufferedOfstream — 同等 16MB 用户态缓冲
    auto start_std = std::chrono::high_resolution_clock::now();
    {
        BufferedOfstream bos("std_mt_log.txt");
        std::vector<std::thread> workers;
        for (int t = 0; t < num_threads; ++t) {
            workers.emplace_back([&bos, &log_msg, lines_per_thread]() {
                for (int i = 0; i < lines_per_thread; ++i) {
                    bos.write(log_msg);
                }
            });
        }
        for (auto& w : workers) w.join();
    }
    auto end_std = std::chrono::high_resolution_clock::now();
    std::chrono::duration<double> std_diff = end_std - start_std;
    std::cout << "1. BufferedOfstream (MT, 16MB buf): " << std_diff.count() << " s" << std::endl;

    // 2. UringLogger — io_uring 异步日志
    auto start_uring = std::chrono::high_resolution_clock::now();
    {
        UringLogger logger("uring_mt_log.txt");
        std::vector<std::thread> workers;
        for (int t = 0; t < num_threads; ++t) {
            workers.emplace_back([&logger, &log_msg, lines_per_thread]() {
                for (int i = 0; i < lines_per_thread; ++i) {
                    logger.log(log_msg);
                }
            });
        }
        for (auto& w : workers) w.join();
    }
    auto end_uring = std::chrono::high_resolution_clock::now();
    std::chrono::duration<double> uring_diff = end_uring - start_uring;

    std::cout << "2. UringLogger (MT, io_uring async): " << uring_diff.count() << " s" << std::endl;

    double speedup = ((std_diff.count() - uring_diff.count()) / std_diff.count()) * 100.0;
    std::cout << "------------------------------------------------------" << std::endl;
    std::cout << "CONCURRENCY SPEEDUP: " << (speedup > 0 ? "+" : "") << std::fixed << std::setprecision(1) << speedup << "%" << std::endl;
    std::cout << "======================================================" << std::endl;
}

int main() {
    try {
        run_multithreaded_benchmark();
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
    return 0;
}
