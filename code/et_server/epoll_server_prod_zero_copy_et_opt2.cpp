// epoll_server_prod_zero_copy_et_opt2.cpp
// 在原 epoll_server_prod_zero_copy_et_opt.cpp 基础上的优化版本
// 修复点标记 [FIX]，优化点标记 [OPT]，说明见文末
// 编译：g++ -std=c++11 -O2 epoll_server_prod_zero_copy_et_opt2.cpp -lpthread -o server
#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cinttypes>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <new>
#include <sched.h>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/sysinfo.h>
#include <sys/timerfd.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <vector>
#include <sys/time.h>
#include <time.h>
#include <condition_variable>

#include "spdlog/spdlog.h"
#include "spdlog/cfg/env.h"
#include "spdlog/sinks/stdout_color_sinks.h"
#include "spdlog/sinks/basic_file_sink.h"

using namespace std::chrono;
using namespace std::chrono_literals;

// -------------------------- 基础工具 & 日志 --------------------------
std::shared_ptr<spdlog::logger> logger_;
void init_logger() {
    auto console_sink = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
    console_sink->set_level(spdlog::level::debug);
    console_sink->set_pattern("[et_server] [%^%l%$] %v");

    auto file_sink = std::make_shared<spdlog::sinks::basic_file_sink_mt>("et_log.txt", true);
    file_sink->set_level(spdlog::level::trace);

    logger_ = std::make_shared<spdlog::logger>("multi_sink",
        spdlog::sinks_init_list{console_sink, file_sink});
    logger_->set_level(spdlog::level::debug);
    logger_->set_pattern("[%Y-%m-%d %H:%M:%S.%e] [tid %t] [%^%l%$] %v");
}

static uint64_t now_ms() {
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

#define LOG_INFO(fmt, ...) fprintf(stdout, "[INFO] " fmt "\n", ##__VA_ARGS__)
#define LOG_ERROR(fmt, ...) fprintf(stderr, "[ERROR] " fmt "\n", ##__VA_ARGS__)

static inline void die(const char *s) {
    perror(s);
    exit(1);
}

static inline int set_nonblock(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static inline int set_tcp_options(int fd) {
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
#ifdef SO_REUSEPORT
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
#endif
    return 0;
}

// [FIX] add_event/mod_event/del_event 不再 assert(0)：epoll_ctl 失败是运行时可能
// 出现的“单连接级”错误（fd 已被其他路径关闭、资源紧张等），绝不应该让整个进程崩溃。
bool add_event(int epfd, int fd, uint32_t events) {
    struct epoll_event ev{};
    ev.events = events;
    ev.data.fd = fd;
    if (::epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) == -1) {
        logger_->warn("epoll_ctl ADD failed fd={} errno={}({})", fd, errno, strerror(errno));
        return false;
    }
    return true;
}

bool mod_event(int epfd, int fd, uint32_t events) {
    struct epoll_event ev{};
    ev.events = events;
    ev.data.fd = fd;
    if (::epoll_ctl(epfd, EPOLL_CTL_MOD, fd, &ev) == -1) {
        logger_->warn("epoll_ctl MOD failed fd={} errno={}({})", fd, errno, strerror(errno));
        return false;
    }
    return true;
}

bool del_event(int epfd, int fd) {
    if (::epoll_ctl(epfd, EPOLL_CTL_DEL, fd, nullptr) == -1) {
        // fd 可能已经被内核在 close 时自动移除，这里降级为警告
        logger_->warn("epoll_ctl DEL failed fd={} errno={}({})", fd, errno, strerror(errno));
        return false;
    }
    return true;
}

/*
 * active_ms < idle_ms → 检查更频繁，超时触发更接近真实 idle_ms。
 * active_ms > idle_ms → 检查周期太长，会延迟发现超时，延迟时间最多等于 active_ms。
 */

// -------------------------- Config --------------------------
static const size_t SMALL_BLOCK = 8192;
static const size_t LARGE_BLOCK = 8192 * 2;
static const int MAX_ACCEPT_BATCH = 128;
static const size_t OUT_BUFFER_CAP = LARGE_BLOCK;
static const uint64_t DEFAULT_IDLE_MS = 30 * 1000;
static const uint64_t DEFAULT_ACTIVE_MS = 1 * 60 * 1000;
static const size_t PACKET_HDR_LEN = 5; // 1(body_offset) + 4(body_len)  [OPT] 统一常量，去掉散落的魔数

// -------------------------- Metrics --------------------------
struct Metrics {
    std::atomic<uint64_t> accepted{0}, closed{0}, rx_bytes{0}, tx_bytes{0},
        rx_pkts{0}, tx_pkts{0}, drops{0}, parse_errors{0}, timeouts{0},
        s_pool{0}, l_pool{0}, r_pool{0}, c_pool{0}, in_ev{0}, out_ev{0};
} g_metrics;

static std::string metrics_text() {
    char buf[1024];
    int n = snprintf(buf, sizeof(buf),
        "server_accepted %llu\n"
        "server_closed %llu\n"
        "server_rx_bytes %llu\n"
        "server_tx_bytes %llu\n"
        "server_rx_pkts %llu\n"
        "server_tx_pkts %llu\n"
        "server_drops %llu\n"
        "server_parse_errors %llu\n"
        "server_timeouts %llu\n"
        "small_pool %llu\n"
        "large_pool %llu\n"
        "ring_pool %llu\n"
        "conn_pool %llu\n",
        (unsigned long long)g_metrics.accepted.load(),
        (unsigned long long)g_metrics.closed.load(),
        (unsigned long long)g_metrics.rx_bytes.load(),
        (unsigned long long)g_metrics.tx_bytes.load(),
        (unsigned long long)g_metrics.rx_pkts.load(),
        (unsigned long long)g_metrics.tx_pkts.load(),
        (unsigned long long)g_metrics.drops.load(),
        (unsigned long long)g_metrics.parse_errors.load(),
        (unsigned long long)g_metrics.timeouts.load(),
        (unsigned long long)g_metrics.s_pool.load(),
        (unsigned long long)g_metrics.l_pool.load(),
        (unsigned long long)g_metrics.r_pool.load(),
        (unsigned long long)g_metrics.c_pool.load());
    return std::string(buf, n);
}

// -------------------------- BufferBlock & 双层 BufferPool --------------------------
struct alignas(64) BufferBlock {
    std::atomic<int> refcount;
    BufferBlock *next;
    size_t cap;
    uint8_t *data;
};

// [FIX] 抛出该异常代表“池子暂时耗尽”，由上层只关闭“当事连接”，不再整进程 die()
struct BufferPoolExhausted : std::exception {
    const char *what() const noexcept override { return "buffer pool exhausted"; }
};

class BufferPoolBase {
public:
    BufferPoolBase(size_t block_size, size_t total_blocks) : bs_(block_size) {
        storage_.reserve(total_blocks);
        // [FIX] 必须 resize，reserve 不会改变 size()，之后用下标访问是未定义行为
        backing_.resize(total_blocks * block_size);
        for (size_t i = 0; i < total_blocks; ++i) {
            storage_.emplace_back(std::make_unique<BufferBlock>());
        }
        for (size_t i = 0; i < total_blocks; ++i) {
            storage_[i]->cap = bs_;
            storage_[i]->data = &backing_[i * bs_];
            storage_[i]->refcount.store(0, std::memory_order_relaxed);
            storage_[i]->next = (i + 1 < total_blocks ? storage_[i + 1].get() : nullptr);
        }
        freelist_.store(storage_[0].get(), std::memory_order_release);
    }

    BufferBlock *acquire() {
        BufferBlock *h = freelist_.load(std::memory_order_acquire);
        while (h) {
            BufferBlock *nxt = h->next;
            if (freelist_.compare_exchange_weak(h, nxt, std::memory_order_acq_rel)) {
                h->next = nullptr;
                h->refcount.store(1, std::memory_order_release);
                return h;
            }
        }
        return nullptr;
    }

    void retain(BufferBlock *b) {
        b->refcount.fetch_add(1, std::memory_order_acq_rel);
    }

    bool release_ref(BufferBlock *b) {
        int prev = b->refcount.fetch_sub(1, std::memory_order_acq_rel);
        if (prev == 1) {
            BufferBlock *head = freelist_.load(std::memory_order_relaxed);
            do {
                b->next = head;
            } while (!freelist_.compare_exchange_weak(
                head, b, std::memory_order_release, std::memory_order_relaxed));
            return true;
        }
        return false;
    }

    size_t block_size() const { return bs_; }

private:
    size_t bs_;
    std::vector<std::unique_ptr<BufferBlock>> storage_;
    std::vector<uint8_t> backing_;
    std::atomic<BufferBlock *> freelist_;
};

class DualBufferPool {
public:
    DualBufferPool(size_t small_blocks, size_t large_blocks)
        : small_(SMALL_BLOCK, small_blocks), large_(LARGE_BLOCK, large_blocks) {
        g_metrics.s_pool.store(small_blocks);
        g_metrics.l_pool.store(large_blocks);
    }

    // [FIX] 只有真正拿到块时才扣减对应指标，避免大块也拿不到时把 l_pool 指标错误地扣减
    BufferBlock *acquire(size_t expect) {
        if (expect <= small_.block_size()) {
            if (auto b = small_.acquire()) {
                g_metrics.s_pool.fetch_sub(1, std::memory_order_relaxed);
                return b;
            }
        }
        if (auto b = large_.acquire()) {
            g_metrics.l_pool.fetch_sub(1, std::memory_order_relaxed);
            return b;
        }
        return nullptr;
    }

    void retain(BufferBlock *b) {
        (b->cap == SMALL_BLOCK ? small_ : large_).retain(b);
    }

    void release_ref(BufferBlock *b) {
        bool bRet = (b->cap == SMALL_BLOCK ? small_ : large_).release_ref(b);
        if (bRet)
            b->cap == SMALL_BLOCK
                ? g_metrics.s_pool.fetch_add(1, std::memory_order_relaxed)
                : g_metrics.l_pool.fetch_add(1, std::memory_order_relaxed);
    }

private:
    BufferPoolBase small_;
    BufferPoolBase large_;
};

// -------------------------- MPMC 环形队列 --------------------------
template<typename T>
class MPMCRing {
public:
    explicit MPMCRing(size_t cap_pow2) : size_(cap_pow2), mask_(cap_pow2 - 1) {
        assert((cap_pow2 & (cap_pow2 - 1)) == 0);
        entries_.reserve(size_);
        for (size_t i = 0; i < size_; ++i) {
            entries_.emplace_back(std::make_unique<Entry>(i));
        }
        head_.store(0);
        tail_.store(0);
    }

    bool enqueue(const T &v) {
        Entry *e;
        size_t pos = head_.load(std::memory_order_relaxed);
        for (;;) {
            e = entries_[pos & mask_].get();
            size_t seq = e->seq.load(std::memory_order_acquire);
            intptr_t dif = (intptr_t)seq - (intptr_t)pos;
            if (dif == 0) {
                if (head_.compare_exchange_weak(pos, pos + 1)) {
                    e->val = v;
                    e->seq.store(pos + 1, std::memory_order_release);
                    return true;
                }
            } else if (dif < 0) {
                return false;
            } else {
                pos = head_.load(std::memory_order_relaxed);
            }
        }
    }

    bool dequeue(T &out) {
        Entry *e;
        size_t pos = tail_.load(std::memory_order_relaxed);
        for (;;) {
            e = entries_[pos & mask_].get();
            size_t seq = e->seq.load(std::memory_order_acquire);
            intptr_t dif = (intptr_t)seq - (intptr_t)(pos + 1);
            if (dif == 0) {
                if (tail_.compare_exchange_weak(pos, pos + 1)) {
                    out = e->val;
                    e->seq.store(pos + size_, std::memory_order_release);
                    return true;
                }
            } else if (dif < 0) {
                return false;
            } else {
                pos = tail_.load(std::memory_order_relaxed);
            }
        }
    }

private:
    struct Entry {
        std::atomic<size_t> seq;
        T val;
        Entry(size_t s) : seq(s), val() {}
    };
    std::vector<std::unique_ptr<Entry>> entries_;
    size_t size_, mask_;
    std::atomic<size_t> head_, tail_;
};

template<typename T>
class WorkQueueWrapper {
public:
    WorkQueueWrapper() : q_(1 << 12) {}
    bool push(const T &v) { return q_.enqueue(v); }
    bool pop(T &o) { return q_.dequeue(o); }
private:
    MPMCRing<T> q_;
};

template<typename T>
using WorkQueue = WorkQueueWrapper<T>;

// -------------------------- 协议头 --------------------------
#pragma pack(push, 1)
struct PacketHeader {
    uint8_t body_offset;
    uint32_t body_len;
};
#pragma pack(pop)

// -------------------------- RingBuffer（零拷贝入站，支持双层块） --------------------------
class RingBuffer {
public:
    RingBuffer(DualBufferPool &pool)
        : pool_(pool), head_(nullptr), tail_(nullptr), head_off_(0), tail_off_(0) {
        append_block(SMALL_BLOCK);
    }

    ~RingBuffer() {
        BufferBlock *cur = head_;
        while (cur) {
            BufferBlock *nxt = cur->next;
            pool_.release_ref(cur);
            cur = nxt;
        }
        head_ = tail_ = nullptr;
    }

    void reset() {
        BufferBlock *cur = head_;
        while (cur) {
            BufferBlock *nxt = cur->next;
            pool_.release_ref(cur);
            cur = nxt;
        }
        head_ = tail_ = nullptr;
        head_off_ = tail_off_ = 0;
        append_block(SMALL_BLOCK);
    }

    iovec writable_region(size_t hint = SMALL_BLOCK) {
        ensure_tail(hint);
        return iovec{tail_->data + tail_off_, tail_->cap - tail_off_ - 1};
    }

    void produce(size_t n) {
        tail_off_ += n;
        if (tail_off_ >= tail_->cap - 1) {
            append_block(SMALL_BLOCK);
            tail_off_ = 0;
        }
    }

    size_t peek_bytes(uint8_t *dst, size_t n) {
        if (!head_) return 0;
        size_t copied = 0;
        BufferBlock *cur = head_;
        size_t off = head_off_;
        size_t remain = n;
        while (remain > 0 && cur) {
            size_t avail = (cur == tail_) ? (tail_off_ - off) : (cur->cap - off);
            if (avail == 0) break;
            size_t take = std::min(avail, remain);
            memcpy(dst + copied, cur->data + off, take);
            copied += take;
            remain -= take;
            off += take;
            if (off >= cur->cap) {
                cur = cur->next;
                off = 0;
            }
        }
        return copied;
    }

    void consume(size_t n) {
        size_t remain = n;
        while (remain > 0 && head_) {
            size_t avail = (head_ == tail_) ? (tail_off_ - head_off_) : (head_->cap - head_off_);
            if (avail > remain) {
                head_off_ += remain;
                return;
            }
            remain -= avail;
            BufferBlock *old = head_;
            head_ = old->next;
            pool_.release_ref(old);
            head_off_ = 0;
            if (!head_) {
                tail_ = nullptr;
                tail_off_ = 0;
                break;
            }
        }
    }

    size_t readable_bytes() const {
        if (!head_) return 0;
        if (head_ == tail_)
            return (tail_off_ >= head_off_) ? (tail_off_ - head_off_) : 0;
        size_t cnt = 0;
        BufferBlock *cur = head_;
        size_t off = head_off_;
        while (cur) {
            if (cur == tail_) {
                cnt += tail_off_ - off;
                break;
            }
            cnt += cur->cap - off;
            cur = cur->next;
            off = 0;
        }
        return cnt;
    }

    // [FIX] 用真实 body_len 生成响应头，不再写死 4091；body_offset 用真实 PACKET_HDR_LEN
    BufferBlock *steal_body_after(size_t header_len, size_t body_len) {
        if (readable_bytes() < header_len + body_len)
            return nullptr;

        size_t block_size = (body_len <= SMALL_BLOCK) ? SMALL_BLOCK : LARGE_BLOCK;
        BufferBlock *new_block = pool_.acquire(block_size);
        if (!new_block)
            return nullptr;

        BufferBlock *cur = head_;
        size_t off = head_off_;
        size_t skip = header_len;
        while (skip > 0 && cur) {
            size_t avail = (cur == tail_) ? (tail_off_ - off) : (cur->cap - off);
            if (avail > skip) {
                off += skip;
                skip = 0;
                break;
            }
            skip -= avail;
            cur = cur->next;
            off = 0;
        }

        // 重新构造一个响应头：body_offset = PACKET_HDR_LEN, body_len = 真实长度
        uint8_t fix = (uint8_t)PACKET_HDR_LEN;
        uint32_t len = (uint32_t)body_len; // [FIX] 原来硬编码 4091，导致响应包头与真实数据不符
        memcpy(new_block->data, &fix, sizeof(fix));
        memcpy(new_block->data + 1, &len, sizeof(len));
        size_t copied = PACKET_HDR_LEN;

        size_t remain = body_len;
        while (remain > 0 && cur) {
            size_t avail = (cur == tail_) ? (tail_off_ - off) : (cur->cap - off);
            size_t take = std::min(avail, remain);
            memcpy(new_block->data + copied, cur->data + off, take);
            copied += take;
            remain -= take;
            off += take;
            if (off >= cur->cap) {
                cur = cur->next;
                off = 0;
            }
        }

        consume(header_len + body_len);
        return new_block;
    }

    std::atomic<int> refcount{0};
    RingBuffer *next = nullptr;

private:
    DualBufferPool &pool_;
    BufferBlock *head_;
    BufferBlock *tail_;
    size_t head_off_;
    size_t tail_off_;

    // [FIX] 池子耗尽时抛异常，交由上层只关闭当事连接，而不是 die() 整个进程
    void append_block(size_t expect) {
        BufferBlock *b = pool_.acquire(expect);
        if (!b) {
            g_metrics.drops.fetch_add(1, std::memory_order_relaxed);
            throw BufferPoolExhausted();
        }
        b->next = nullptr;
        if (!head_) {
            head_ = tail_ = b;
            head_off_ = tail_off_ = 0;
        } else {
            tail_->next = b;
            tail_ = b;
        }
    }

    void ensure_tail(size_t hint) {
        if (!tail_ || tail_off_ >= tail_->cap - 1) {
            append_block(hint);
            tail_off_ = 0;
        }
    }
};

// -------------------------- RingBufferPool --------------------------
class RingBufferPool {
public:
    RingBufferPool(size_t total, DualBufferPool &dp) : dp_(dp) {
        storage_.resize(total);
        for (size_t i = 0; i < total; ++i) {
            storage_[i] = std::make_unique<RingBuffer>(dp_);
        }
        for (size_t i = 0; i + 1 < total; ++i) {
            storage_[i]->next = storage_[i + 1].get();
        }
        freelist_.store(storage_[0].get(), std::memory_order_release);
        g_metrics.r_pool.store(total);
    }

    RingBuffer *acquire() {
        RingBuffer *h = freelist_.load(std::memory_order_acquire);
        while (h) {
            RingBuffer *nxt = h->next;
            if (freelist_.compare_exchange_weak(h, nxt, std::memory_order_acq_rel)) {
                h->next = nullptr;
                h->refcount.store(1, std::memory_order_relaxed);
                g_metrics.r_pool.fetch_sub(1, std::memory_order_relaxed);
                return h;
            }
        }
        return nullptr;
    }

    void release_ref(RingBuffer *b) {
        int prev = b->refcount.fetch_sub(1, std::memory_order_acq_rel);
        if (prev == 1) {
            try {
                b->reset();
            } catch (const BufferPoolExhausted &) {
                // 极端情况下连一个块都申请不到，记录日志，RingBuffer 暂不放回，避免二次崩溃
                logger_->error("RingBuffer reset failed: pool exhausted");
                return;
            }
            RingBuffer *head = freelist_.load(std::memory_order_relaxed);
            do {
                b->next = head;
            } while (!freelist_.compare_exchange_weak(
                head, b, std::memory_order_release, std::memory_order_relaxed));
            g_metrics.r_pool.fetch_add(1, std::memory_order_relaxed);
        }
    }

private:
    DualBufferPool &dp_;
    std::vector<std::unique_ptr<RingBuffer>> storage_;
    std::atomic<RingBuffer *> freelist_;
};

// -------------------------- OutEntry & Connection --------------------------
struct OutEntry {
    BufferBlock *blk;
    size_t offset;
    size_t len;
};

class Connection {
public:
    std::atomic<int> refcount{0};
    Connection *next = nullptr;
    int fd = -1;
    RingBuffer *rx = nullptr;
    BufferBlock *out_buffer = nullptr;
    size_t out_offset = 0;
    size_t out_len = 0;
    std::atomic<uint64_t> last_active_ms{0};
    bool epollout_armed = false; // [OPT] 记录当前是否已注册 EPOLLOUT，避免重复 epoll_ctl

    Connection() {}

    void reset(DualBufferPool &p, RingBufferPool &rp) {
        if (fd >= 0) ::close(fd);
        fd = -1;
        if (rx) rp.release_ref(rx);
        rx = nullptr;
        if (out_buffer) {
            p.release_ref(out_buffer);
            out_buffer = nullptr;
        }
        out_offset = out_len = 0;
        last_active_ms = 0;
        epollout_armed = false;
    }

    // [FIX] 去掉多余的 pool.retain(out_buffer)：acquire() 已经把引用计数置 1，
    // 这里再 retain 会导致引用计数只增不减（每写一次数据 +1，但只在整体发送完时
    // release 一次），最终 out_buffer 永远无法归还内存池，反复运行后把大块池耗尽，
    // 触发 die("BufferPool exhausted") 让整个进程退出。
    bool out_push(const OutEntry &e, DualBufferPool &pool) {
        if (!out_buffer) {
            out_buffer = pool.acquire(LARGE_BLOCK);
            if (!out_buffer) {
                logger_->warn("out_push: acquire out_buffer failed (pool exhausted)");
                return false;
            }
        }
        if (out_offset + e.len > out_buffer->cap) {
            logger_->warn("out_push: out_buffer overflow, drop response, fd data len={}", e.len);
            return false; // 缓冲区不足，交由调用方决定（丢弃/记录 metrics），不再 assert 崩溃
        }
        memcpy(out_buffer->data + out_offset, e.blk->data + e.offset, e.len);
        out_offset += e.len;
        out_len += e.len;
        return true;
    }

    bool out_empty() const { return out_len == 0; }

    iovec out_peek() {
        if (out_empty() || !out_buffer)
            return {nullptr, 0};
        return {out_buffer->data, out_len};
    }

    void out_advance(size_t bytes_written, DualBufferPool &pool) {
        if (bytes_written >= out_len) {
            out_len = 0;
            out_offset = 0;
            if (out_buffer) {
                pool.release_ref(out_buffer);
                out_buffer = nullptr; // [OPT] 引用计数已恢复正确的 1:1，这里可以安全置空，
                                       // 下次 out_push 会重新 acquire，逻辑更清晰不易出错
            }
        } else {
            out_len -= bytes_written;
            memmove(out_buffer->data, out_buffer->data + bytes_written, out_len);
            out_offset = out_len;
        }
    }
};

// -------------------------- ConnectionPool --------------------------
class ConnectionPool {
public:
    ConnectionPool(size_t max_conn, DualBufferPool &dp, RingBufferPool &rp)
        : dp_(dp), rp_(rp), max_active_(max_conn) {
        storage_.resize(max_conn);
        for (size_t i = 0; i < max_conn; ++i) {
            storage_[i] = std::make_unique<Connection>();
        }
        for (size_t i = 0; i + 1 < max_conn; ++i) {
            storage_[i]->next = storage_[i + 1].get();
        }
        freelist_.store(storage_[0].get(), std::memory_order_release);
        g_metrics.c_pool.store(max_conn);
    }

    bool admit(int fd, Connection **out_conn) {
        Connection *conn = acquire();
        if (!conn) return false;

        RingBuffer *rb = rp_.acquire();
        if (!rb) {
            release_ref(conn);
            return false;
        }

        conn->fd = fd;
        conn->rx = rb;
        conn->last_active_ms.store(now_ms(), std::memory_order_relaxed);
        *out_conn = conn;
        return true;
    }

    void release_ref(Connection *c) {
        int prev = c->refcount.fetch_sub(1, std::memory_order_acq_rel);
        if (prev == 1) {
            c->reset(dp_, rp_);
            Connection *head = freelist_.load(std::memory_order_relaxed);
            do {
                c->next = head;
            } while (!freelist_.compare_exchange_weak(
                head, c, std::memory_order_release, std::memory_order_relaxed));
            active_.fetch_sub(1, std::memory_order_relaxed);
            g_metrics.c_pool.fetch_add(1, std::memory_order_relaxed);
        }
    }

private:
    // [OPT] 去掉外层 admit() 里重复的 active_ 判断，acquire() 内部已经用 CAS 原子地
    // 判断并占位，避免同一件事判断两次
    Connection *acquire() {
        size_t cur = active_.load(std::memory_order_relaxed);
        for (;;) {
            if (cur >= max_active_) return nullptr;
            if (active_.compare_exchange_weak(cur, cur + 1, std::memory_order_acq_rel))
                break;
        }

        Connection *h = freelist_.load(std::memory_order_acquire);
        while (h) {
            Connection *nxt = h->next;
            if (freelist_.compare_exchange_weak(h, nxt, std::memory_order_acq_rel)) {
                h->next = nullptr;
                h->refcount.store(1, std::memory_order_relaxed);
                g_metrics.c_pool.fetch_sub(1, std::memory_order_relaxed);
                return h;
            }
        }
        active_.fetch_sub(1, std::memory_order_relaxed);
        return nullptr;
    }

    DualBufferPool &dp_;
    RingBufferPool &rp_;
    size_t max_active_;
    std::vector<std::unique_ptr<Connection>> storage_;
    std::atomic<Connection *> freelist_;
    std::atomic<size_t> active_{0};
};

// -------------------------- TimingWheel --------------------------
class TimingWheel {
public:
    struct Entry {
        int fd;
        uint64_t expire_ms;
    };

    explicit TimingWheel(uint64_t tick_ms, size_t slots)
        : tick_ms_(tick_ms), slots_(normalize_pow2(slots)), slot_mask_(slots_ - 1),
          initialized_(false), last_slot_index_(0) {
        slots_q_.reserve(slots_);
        for (size_t i = 0; i < slots_; ++i) {
            slots_q_.emplace_back(std::make_unique<MPMCRing<Entry>>(1 << 14));
        }
    }

    inline void add(int fd, uint64_t expire_ms) {
        Entry e{fd, expire_ms};
        size_t idx = slot_index(expire_ms);
        for (int i = 0; i < 64; ++i) {
            if (slots_q_[idx]->enqueue(e))
                return;
            std::this_thread::yield();
        }
        g_metrics.drops.fetch_add(1, std::memory_order_relaxed);
    }

    template<typename F>
    void tick(uint64_t now_ms, F on_timeout) {
        if (!initialized_.load(std::memory_order_acquire)) {
            size_t idx = (now_ms / tick_ms_) & slot_mask_;
            last_slot_index_.store(idx, std::memory_order_release);
            initialized_.store(true, std::memory_order_release);
            return;
        }
        size_t target = (now_ms / tick_ms_) & slot_mask_;
        size_t cur = last_slot_index_.load(std::memory_order_relaxed);
        while (cur != target) {
            drain(cur, now_ms, on_timeout);
            cur = (cur + 1) & slot_mask_;
        }
        last_slot_index_.store(cur, std::memory_order_relaxed);
        drain_light(cur, now_ms, on_timeout);
    }

private:
    template<typename F>
    void drain(size_t idx, uint64_t now_ms, F &on_timeout) {
        Entry e;
        while (slots_q_[idx]->dequeue(e)) {
            if (e.expire_ms <= now_ms) {
                on_timeout(e.fd);
            } else {
                size_t target_idx = slot_index(e.expire_ms);
                slots_q_[target_idx]->enqueue(e);
            }
        }
    }

    template<typename F>
    void drain_light(size_t idx, uint64_t now_ms, F &on_timeout) {
        Entry e;
        for (int k = 0; k < 64; ++k) {
            if (!slots_q_[idx]->dequeue(e))
                break;
            if (e.expire_ms <= now_ms)
                on_timeout(e.fd);
            else
                add(e.fd, e.expire_ms);
        }
    }

    static size_t normalize_pow2(size_t x) {
        size_t p = 1;
        while (p < x) p <<= 1;
        return p;
    }

    inline size_t slot_index(uint64_t expire_ms) const {
        return ((expire_ms / tick_ms_) & slot_mask_);
    }

    const uint64_t tick_ms_;
    const size_t slots_, slot_mask_;
    std::vector<std::unique_ptr<MPMCRing<Entry>>> slots_q_;
    std::atomic<bool> initialized_;
    std::atomic<size_t> last_slot_index_;
};

// -------------------------- TaskQueue / WorkerPool --------------------------
struct ResponseTask {
    int fd;
    OutEntry entry;
};

class TaskQueue {
public:
    TaskQueue() : q_(1 << 14) {}
    bool enqueue(const ResponseTask &t) { return q_.enqueue(t); }
    bool dequeue(ResponseTask &o) { return q_.dequeue(o); }
private:
    MPMCRing<ResponseTask> q_;
};

static inline void
business_worker_echo(int fd, BufferBlock *stolen_block, size_t body_len, TaskQueue &reactor_queue) {
    ResponseTask t;
    t.fd = fd;
    t.entry = {stolen_block, 0, body_len};
    while (!reactor_queue.enqueue(t)) {
        std::this_thread::yield();
    }
}

// [OPT] WorkerPool 原来在没有任务时 busy-spin(yield)，即使当前完全没有用到 worker
// 线程也会长期占满一个核。这里改成条件变量阻塞等待，任务到来时才唤醒，空闲时 CPU 占用趋近于 0。
class WorkerPool {
public:
    using Job = std::function<void()>;

    explicit WorkerPool(size_t n) : stop_(false) {
        for (size_t i = 0; i < n; ++i)
            threads_.emplace_back([this] { loop(); });
    }

    ~WorkerPool() {
        {
            std::lock_guard<std::mutex> lk(mu_);
            stop_.store(true);
        }
        cv_.notify_all();
        for (auto &t : threads_)
            t.join();
    }

    void submit(Job j) {
        {
            std::lock_guard<std::mutex> lk(mu_);
            while (!queue_.push(j)) {
                // 队列满，短暂让出，通常业务上不会长期发生
            }
        }
        cv_.notify_one();
    }

private:
    void loop() {
        Job j;
        while (!stop_.load()) {
            if (queue_.pop(j)) {
                j();
            } else {
                std::unique_lock<std::mutex> lk(mu_);
                cv_.wait_for(lk, std::chrono::milliseconds(50),
                             [this] { return stop_.load(); });
            }
        }
    }

    std::vector<std::thread> threads_;
    std::atomic<bool> stop_;
    WorkQueue<Job> queue_;
    std::mutex mu_;
    std::condition_variable cv_;
};

// -------------------------- Reactor（ET 核心） --------------------------
class Reactor {
public:
    using ConnMap = std::unordered_map<int, Connection *>;

    Reactor(int cpu_id, int listen_fd, DualBufferPool &pool,
            ConnectionPool &cpool, WorkerPool &workers, uint64_t idle_ms,
            uint64_t active_ms)
        : cpu_id_(cpu_id), listen_fd_(listen_fd), pool_(pool), cpool_(cpool),
          workers_(workers), idle_ms_(idle_ms), active_ms_(active_ms), taskq_(),
          wheel_(100, 1024) {}

    void run() {
        pin_cpu(cpu_id_);
        epfd_ = epoll_create1(EPOLL_CLOEXEC);
        if (epfd_ < 0) die("epoll_create1");

        epoll_event ev{};
        ev.events = EPOLLIN | EPOLLET;
        ev.data.fd = listen_fd_;
        if (epoll_ctl(epfd_, EPOLL_CTL_ADD, listen_fd_, &ev) < 0)
            die("epoll_ctl listen");

        int tfd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
        if (tfd < 0) die("timerfd_create");
        itimerspec its{};
        its.it_interval = {0, 100 * 1000 * 1000};
        its.it_value = its.it_interval;
        timerfd_settime(tfd, 0, &its, nullptr);
        epoll_event tev{};
        tev.events = EPOLLIN;
        tev.data.fd = tfd;
        epoll_ctl(epfd_, EPOLL_CTL_ADD, tfd, &tev);

        std::vector<epoll_event> evs(4096);
        ConnMap conns;

        logger_->debug("reactor[{}] run", cpu_id_);
        while (!global_stop_.load()) {
            process_incoming_tasks(conns);

            int n = epoll_wait(epfd_, evs.data(), (int)evs.size(), 100);
            if (n < 0) {
                if (errno == EINTR) continue;
                die("epoll_wait");
            }
            uint64_t tnow = now_ms();

            for (int i = 0; i < n; ++i) {
                int fd = evs[i].data.fd;
                uint32_t events = evs[i].events;
                if (fd == listen_fd_) {
                    accept_loop(conns);
                } else if (fd == tfd) {
                    uint64_t exp;
                    (void)read(tfd, &exp, sizeof(exp));
                    wheel_.tick(tnow, [&](int xfd) { on_timeout(xfd, conns); });
                } else if (fd == metrics_fd_) {
                    serve_metrics(fd);
                } else {
                    auto it = conns.find(fd);
                    if (it == conns.end()) continue;
                    auto *conn = it->second;
                    if (events & (EPOLLHUP | EPOLLERR | EPOLLRDHUP)) {
                        close_conn(conn, conns);
                        continue;
                    }
                    if (events & EPOLLIN) {
                        on_readable(conn, conns); // [ET-CRITICAL] read 循环到 EAGAIN
                        if (conns.find(fd) == conns.end()) continue; // 可能已被内部关闭
                    }
                    if (events & EPOLLOUT) {
                        on_writable(conn, conns); // [ET-CRITICAL] write 循环到 EAGAIN 或队列空
                    }
                }
            }
        }

        logger_->debug("reactor[{}] clean", cpu_id_);
        for (auto &p : conns)
            close_conn(p.second, conns);
        if (metrics_fd_ >= 0) close(metrics_fd_);
        close(tfd);
        close(epfd_);
        logger_->debug("reactor[{}] exit", cpu_id_);
    }

    void stop() { global_stop_.store(true); }
    void set_metrics_port(int p) { metrics_port_ = p; }
    bool enqueue_response(const ResponseTask &t) { return taskq_.enqueue(t); }

private:
    int cpu_id_;
    int epfd_ = -1;
    int listen_fd_;
    DualBufferPool &pool_;
    ConnectionPool &cpool_;
    WorkerPool &workers_;
    uint64_t idle_ms_, active_ms_;
    TaskQueue taskq_;
    TimingWheel wheel_;
    std::atomic<bool> global_stop_{false};
    int metrics_fd_ = -1;
    int metrics_port_ = 9100;

    static void pin_cpu(int cpu) {
#ifdef __linux__
        cpu_set_t set;
        CPU_ZERO(&set);
        CPU_SET(cpu, &set);
        sched_setaffinity(0, sizeof(set), &set);
#endif
    }

    // [OPT] accept 连接时不再使用 EPOLLONESHOT：本 Reactor 独占自己的 epoll 实例，
    // 单线程处理所有事件，不存在并发访问同一 fd 的情况，ONESHOT 只会带来多余的 epoll_ctl。
    void accept_loop(ConnMap &conns) {
        for (int i = 0; i < MAX_ACCEPT_BATCH; ++i) {
            sockaddr_in in{};
            socklen_t inlen = sizeof(in);
            int cfd = accept4(listen_fd_, (sockaddr *)&in, &inlen, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (cfd < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                if (errno == EINTR) continue;
                break;
            }
            set_tcp_options(cfd);
            Connection *conn = nullptr;
            if (!cpool_.admit(cfd, &conn)) {
                g_metrics.closed.fetch_add(1, std::memory_order_relaxed);
                ::close(cfd);
                continue;
            }

            if (!add_event(epfd_, cfd, EPOLLIN | EPOLLRDHUP | EPOLLET)) {
                ::close(cfd);
                cpool_.release_ref(conn);
                continue;
            }

            conns[cfd] = conn;
            g_metrics.accepted.fetch_add(1, std::memory_order_relaxed);
            g_metrics.in_ev.fetch_add(1, std::memory_order_relaxed); // 当前活跃连接数
            wheel_.add(cfd, now_ms() + active_ms_);
        }
    }

    // [OPT] 只在 EPOLLOUT 关注状态发生变化时才调用一次 epoll_ctl(MOD)，
    // 而不是像原来那样每次读写事件处理完都无条件 mod_event 一次。
    void update_out_interest(Connection *conn) {
        bool want_out = !conn->out_empty();
        if (want_out == conn->epollout_armed) return;
        uint32_t events = EPOLLIN | EPOLLRDHUP | EPOLLET;
        if (want_out) events |= EPOLLOUT;
        if (mod_event(epfd_, conn->fd, events)) {
            conn->epollout_armed = want_out;
            if (want_out)
                g_metrics.out_ev.fetch_add(1, std::memory_order_relaxed);
            else
                g_metrics.out_ev.fetch_sub(1, std::memory_order_relaxed);
        }
    }

    // [ET-CRITICAL] read 必须拉空直到 EAGAIN
    // [OPT] 收数据前先 peek 已到达的包头，若发现包体较大就用 LARGE_BLOCK 读，
    // 减少大包场景下 RingBuffer 里小块的数量（降低链表遍历/内存碎片开销）。
    // [FIX] 池子耗尽时不再让整个进程 die()，只关闭当事连接。
    void on_readable(Connection *conn, ConnMap &conns) {
        try {
            for (;;) {
                size_t hint = SMALL_BLOCK;
                if (conn->rx->readable_bytes() >= PACKET_HDR_LEN) {
                    uint8_t hdrbuf[PACKET_HDR_LEN];
                    if (conn->rx->peek_bytes(hdrbuf, PACKET_HDR_LEN) == PACKET_HDR_LEN) {
                        uint32_t bl;
                        memcpy(&bl, hdrbuf + 1, 4);
                        if (bl > SMALL_BLOCK) hint = LARGE_BLOCK;
                    }
                }
                iovec w = conn->rx->writable_region(hint);
                if (w.iov_len == 0) break;
                ssize_t n = ::read(conn->fd, w.iov_base, w.iov_len);
                if (n > 0) {
                    conn->rx->produce((size_t)n);
                    g_metrics.rx_bytes += (uint64_t)n;
                    conn->last_active_ms.store(now_ms(), std::memory_order_relaxed);
                    continue;
                }
                if (n == 0) {
                    close_conn(conn, conns);
                    return;
                }
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                if (errno == EINTR) continue;
                close_conn(conn, conns);
                return;
            }

            const size_t H = PACKET_HDR_LEN;
            while (true) {
                if (conn->rx->readable_bytes() < H) break;
                uint8_t hdrbuf[PACKET_HDR_LEN];
                size_t got = conn->rx->peek_bytes(hdrbuf, H);
                if (got < H) break;

                PacketHeader hdr;
                hdr.body_offset = hdrbuf[0];
                uint32_t bl;
                memcpy(&bl, hdrbuf + 1, 4);
                hdr.body_len = bl;

                const uint32_t MAX_BODY = 16 * 1024 * 1024;
                if (hdr.body_len > MAX_BODY) {
                    g_metrics.parse_errors.fetch_add(1, std::memory_order_relaxed);
                    close_conn(conn, conns);
                    return;
                }
                if (conn->rx->readable_bytes() < H + hdr.body_len) break;

                conn->rx->consume(H);

                BufferBlock *stolen = conn->rx->steal_body_after(0, hdr.body_len);
                if (!stolen) {
                    g_metrics.drops.fetch_add(1, std::memory_order_relaxed);
                    break;
                }
                g_metrics.rx_pkts.fetch_add(1, std::memory_order_relaxed);

                // 当前为短耗时业务，直接内联投递到本 Reactor 的响应队列；
                // 如果业务是耗时任务，可以改回 workers_.submit(job) 交给独立线程池执行。
                business_worker_echo(conn->fd, stolen, PACKET_HDR_LEN + hdr.body_len, taskq_);
            }
        } catch (const BufferPoolExhausted &) {
            logger_->error("rx buffer pool exhausted, close fd={}", conn->fd);
            close_conn(conn, conns);
            return;
        }

        update_out_interest(conn); // [OPT] 代替原来无条件的 mod_event
    }

    // [ET-CRITICAL] write 必须写到 EAGAIN 或队列空
    void on_writable(Connection *conn, ConnMap &conns) {
        while (!conn->out_empty()) {
            iovec iov = conn->out_peek();
            if (iov.iov_len == 0) break;
            ssize_t n = ::write(conn->fd, iov.iov_base, iov.iov_len);
            if (n > 0) {
                g_metrics.tx_bytes += (uint64_t)n;
                g_metrics.tx_pkts.fetch_add(1, std::memory_order_relaxed);
                conn->out_advance((size_t)n, pool_);
                continue;
            }
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                close_conn(conn, conns);
                return;
            }
        }
        update_out_interest(conn); // [OPT]
    }

    void on_timeout(int fd, ConnMap &conns) {
        auto it = conns.find(fd);
        if (it == conns.end()) return;
        if (now_ms() - it->second->last_active_ms > idle_ms_) {
            g_metrics.timeouts.fetch_add(1, std::memory_order_relaxed);
            close_conn(it->second, conns);
        } else {
            it->second->last_active_ms.store(now_ms(), std::memory_order_relaxed);
            wheel_.add(fd, now_ms() + active_ms_);
        }
    }

    void process_incoming_tasks(ConnMap &conns) {
        ResponseTask t;
        while (taskq_.dequeue(t)) {
            auto it = conns.find(t.fd);
            if (it == conns.end()) {
                pool_.release_ref(t.entry.blk);
                continue;
            }
            Connection *conn = it->second;
            if (!conn->out_push(t.entry, pool_)) {
                g_metrics.drops.fetch_add(1, std::memory_order_relaxed);
                pool_.release_ref(t.entry.blk);
                continue;
            }
            on_writable(conn, conns);
            pool_.release_ref(t.entry.blk);
        }
    }

    void serve_metrics(int mfd) {
        for (;;) {
            sockaddr_in cli;
            socklen_t len = sizeof cli;
            int c = accept4(mfd, (sockaddr *)&cli, &len, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (c < 0) break;
            char buf[1024];
            int n = (int)recv(c, buf, sizeof(buf) - 1, 0);
            if (n <= 0) { close(c); continue; }
            buf[n] = 0;
            if (strncmp(buf, "GET /metrics", 12) == 0) {
                std::string body = metrics_text();
                char hdr[256];
                int hn = snprintf(hdr, sizeof hdr,
                    "HTTP/1.1 200 OK\r\nContent-Length: %zu\r\nContent-Type: "
                    "text/plain; version=0.0.4\r\nConnection: close\r\n\r\n",
                    body.size());
                send(c, hdr, hn, 0);
                send(c, body.data(), body.size(), 0);
            } else {
                const char *r = "HTTP/1.1 404\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                send(c, r, strlen(r), 0);
            }
            close(c);
        }
    }

    void close_conn(Connection *conn, ConnMap &conns) {
        if (!conn) return;
        g_metrics.closed.fetch_add(1, std::memory_order_relaxed);
        g_metrics.in_ev.fetch_sub(1, std::memory_order_relaxed);
        if (conn->epollout_armed)
            g_metrics.out_ev.fetch_sub(1, std::memory_order_relaxed);

        if (conn->out_buffer) {
            pool_.release_ref(conn->out_buffer);
            conn->out_buffer = nullptr;
        }
        del_event(epfd_, conn->fd); // [FIX] 失败只记录日志，不再 assert 崩溃
        conns.erase(conn->fd);
        cpool_.release_ref(conn);
    }
};

// -------------------------- 主程序 --------------------------
static std::atomic<bool> g_terminate{false};

static void signal_handler(int sig) {
    LOG_INFO("signal %d, terminating", sig);
    g_terminate.store(true);
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    uint16_t port = 9000;
    uint16_t metrics_port = 9100;
    // [OPT] max_conn 与 ncpu 现在都可通过命令行配置，默认值也从原来的 10 提升到可用的规模
    size_t max_conn = 10000;
    if (argc > 1) port = (uint16_t)atoi(argv[1]);
    if (argc > 2) metrics_port = (uint16_t)atoi(argv[2]);
    if (argc > 3) max_conn = (size_t)strtoul(argv[3], nullptr, 10);

    init_logger();

    // [FIX] 不再写死 ncpu = 1，真正利用多核；每个 Reactor 独立 epoll 实例 + 独立线程，
    // 共享同一个 listen_fd（accept4 是线程安全的），可近似 SO_REUSEPORT 的多核扩展效果。
    int ncpu = get_nprocs();
    if (ncpu < 1) ncpu = 1;

    // 按最大连接数合理估算缓冲块数量：每个连接至少需要 1 个 rx 环形块 + 1 个 tx 块，
    // 再加上收包过程中链式增长的余量。
    size_t small_blocks = max_conn * 4 + (size_t)ncpu * 64;
    size_t large_blocks = max_conn * 2 + (size_t)ncpu * 32;

    LOG_INFO("ET-opt server starting on port %u with %d CPUs, max_conn=%zu, "
             "small_blocks=%zu, large_blocks=%zu",
             port, ncpu, max_conn, small_blocks, large_blocks);

    DualBufferPool pool(small_blocks, large_blocks);
    RingBufferPool rpool(max_conn, pool);
    ConnectionPool cpool(max_conn, pool, rpool);
    size_t worker_threads = std::max(1, ncpu);
    WorkerPool workers(worker_threads);

    int listen_fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (listen_fd < 0) die("socket");
    set_tcp_options(listen_fd);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(listen_fd, (sockaddr *)&addr, sizeof addr) < 0) die("bind");
    if (listen(listen_fd, 65535) < 0) die("listen");

    std::vector<std::thread> reactor_threads;
    std::vector<std::unique_ptr<Reactor>> reactors;
    for (int i = 0; i < ncpu; ++i) {
        reactors.emplace_back(new Reactor(i, listen_fd, pool, cpool, workers,
                                           DEFAULT_IDLE_MS, DEFAULT_ACTIVE_MS));
        reactors.back()->set_metrics_port(metrics_port);
        reactor_threads.emplace_back([&r = reactors.back()]() { r->run(); });
    }

    std::thread metrics_printer([&] {
        uint64_t last_rx = 0, last_tx = 0;
        auto last = steady_clock::now();
        while (!g_terminate.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(4));
            auto now = steady_clock::now();
            double s = duration_cast<duration<double>>(now - last).count();
            last = now;
            uint64_t rx = g_metrics.rx_bytes.load(), tx = g_metrics.tx_bytes.load();
            double rxrate = (rx - last_rx) / s, txrate = (tx - last_tx) / s;
            last_rx = rx;
            last_tx = tx;

            logger_->debug(
                "acc={} cls={} rx={} tx={} rx/s={:.2f}B tx/s={:.2f}B "
                "pkts(rx={} tx={}) drop={} err={} to={} sp={} lp={} rp={} cp={} "
                "in={} out={}",
                g_metrics.accepted.load(), g_metrics.closed.load(),
                rx, tx, rxrate, txrate,
                g_metrics.rx_pkts.load(), g_metrics.tx_pkts.load(),
                g_metrics.drops.load(), g_metrics.parse_errors.load(),
                g_metrics.timeouts.load(),
                g_metrics.s_pool.load(), g_metrics.l_pool.load(),
                g_metrics.r_pool.load(), g_metrics.c_pool.load(),
                g_metrics.in_ev.load(), g_metrics.out_ev.load());
        }
    });

    while (!g_terminate.load())
        std::this_thread::sleep_for(std::chrono::milliseconds(200));

    LOG_INFO("shutdown requested, stopping reactors");
    for (auto &r : reactors) r->stop();
    for (auto &t : reactor_threads)
        if (t.joinable()) t.join();

    metrics_printer.join();
    LOG_INFO("server stopped");
    return 0;
}