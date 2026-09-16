// epoll_server_prod_zero_copy_et_opt4.cpp
// 在 opt3 基础上的进一步优化：
//  [OPT-4-1] 发送路径改为 writev 多分片零拷贝：Connection 用固定容量的 OutEntry
//            环形数组代替单一 out_buffer，省掉一次 memcpy
//  [OPT-4-2] DualBufferPool 增加 thread_local 缓存，减少多核下全局无锁链表的 CAS 争用
// 其余沿用 opt3 的伪共享消除 / O(1) readable_bytes / 批量 flush / fd 数组查找 /
// SO_REUSEPORT 独立监听 / 本地指标定时汇总等优化
// 暂不引入 io_uring
// 编译：g++ -std=c++11 -O2 epoll_server_prod_zero_copy_et_opt4.cpp -lpthread -o server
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
#include <exception>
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
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/sysinfo.h>
#include <sys/timerfd.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <thread>
#include <unistd.h>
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
    int bufsize = 256 * 1024;
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufsize, sizeof(bufsize));
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bufsize, sizeof(bufsize));
    return 0;
}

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
        logger_->warn("epoll_ctl DEL failed fd={} errno={}({})", fd, errno, strerror(errno));
        return false;
    }
    return true;
}

// -------------------------- Config --------------------------
static const size_t SMALL_BLOCK = 8192;
static const size_t LARGE_BLOCK = 8192 * 2;
static const int MAX_ACCEPT_BATCH = 128;
static const uint64_t DEFAULT_IDLE_MS = 30 * 1000;
static const uint64_t DEFAULT_ACTIVE_MS = 1 * 60 * 1000;
static const size_t PACKET_HDR_LEN = 5; // 1(body_offset) + 4(body_len)

// [OPT-4-1] 发送链最大挂起分片数（必须是 2 的幂，用于位运算取模）；
// 一次 writev 最多提交的 iovec 数量
static const size_t OUT_CHAIN_CAP = 64;
static const size_t MAX_IOV_BATCH = 32;

// -------------------------- Metrics（消除伪共享） --------------------------
struct alignas(64) PaddedCounter {
    std::atomic<uint64_t> v{0};
    char pad[64 - sizeof(std::atomic<uint64_t>)];
    inline void add(uint64_t n) { v.fetch_add(n, std::memory_order_relaxed); }
    inline void sub(uint64_t n) { v.fetch_sub(n, std::memory_order_relaxed); }
    inline void store(uint64_t n) { v.store(n, std::memory_order_relaxed); }
    inline uint64_t load() const { return v.load(std::memory_order_relaxed); }
};

// [OPT-4-2] 说明：s_pool / l_pool 现在只反映“全局链表里真正空闲的块数”，
// 不包含各 Reactor 线程本地缓存里持有的块（等价于 tcmalloc/jemalloc 的线程缓存，
// 是预期行为而非 bug）。优雅关闭时会调用 drain_current_thread_cache() 归还。
struct Metrics {
    PaddedCounter accepted, closed, rx_bytes, tx_bytes, rx_pkts, tx_pkts,
                  drops, parse_errors, timeouts, s_pool, l_pool, r_pool,
                  c_pool, in_ev, out_ev;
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

struct BufferPoolExhausted : std::exception {
    const char *what() const noexcept override { return "buffer pool exhausted"; }
};

class BufferPoolBase {
public:
    BufferPoolBase(size_t block_size, size_t total_blocks) : bs_(block_size), n_(total_blocks) {
        backing_.resize(total_blocks * block_size);

        void *raw = nullptr;
        if (posix_memalign(&raw, 64, sizeof(BufferBlock) * total_blocks) != 0)
            die("posix_memalign(BufferBlock)");
        blocks_ = static_cast<BufferBlock *>(raw);

        for (size_t i = 0; i < total_blocks; ++i) {
            new (&blocks_[i]) BufferBlock();
            blocks_[i].cap = bs_;
            blocks_[i].data = &backing_[i * bs_];
            blocks_[i].refcount.store(0, std::memory_order_relaxed);
            blocks_[i].next = (i + 1 < total_blocks) ? &blocks_[i + 1] : nullptr;
        }
        freelist_.store(&blocks_[0], std::memory_order_release);
    }

    ~BufferPoolBase() {
        for (size_t i = 0; i < n_; ++i) blocks_[i].~BufferBlock();
        free(blocks_);
    }

    BufferPoolBase(const BufferPoolBase &) = delete;
    BufferPoolBase &operator=(const BufferPoolBase &) = delete;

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

    void retain(BufferBlock *b) { b->refcount.fetch_add(1, std::memory_order_acq_rel); }

    // [OPT-4-2] 由调用方（DualBufferPool）保证 refcount 已经降到 0，
    // 这里只做“物理归还”到全局链表，不再重复处理引用计数；
    // 用于线程本地缓存溢出时把多余的块交还全局池
    void release_raw(BufferBlock *b) {
        BufferBlock *head = freelist_.load(std::memory_order_relaxed);
        do {
            b->next = head;
        } while (!freelist_.compare_exchange_weak(head, b, std::memory_order_release,
                                                    std::memory_order_relaxed));
    }

    size_t block_size() const { return bs_; }

private:
    size_t bs_, n_;
    BufferBlock *blocks_ = nullptr;
    std::vector<uint8_t> backing_;

    alignas(64) std::atomic<BufferBlock *> freelist_;
    char pad_freelist_[64 - sizeof(std::atomic<BufferBlock *>)];
};

// [OPT-4-2] 增加 thread_local 两级缓存：命中时完全不触碰全局无锁链表，
// 大幅降低多核下 acquire/release 的 CAS 争用。
class DualBufferPool {
public:
    DualBufferPool(size_t small_blocks, size_t large_blocks)
        : small_(new BufferPoolBase(SMALL_BLOCK, small_blocks)),
          large_(new BufferPoolBase(LARGE_BLOCK, large_blocks)) {
        g_metrics.s_pool.store(small_blocks);
        g_metrics.l_pool.store(large_blocks);
    }

    // 注意：本进程只创建一个 DualBufferPool 全局实例，因此这里用 thread_local
    // 局部静态变量等价于“每个访问线程私有”。若未来需要支持多个 DualBufferPool
    // 实例，需要改成以 this 指针为 key 的映射。
    BufferBlock *acquire(size_t expect) {
        ThreadCache &tc = thread_cache();
        if (expect <= SMALL_BLOCK) {
            if (!tc.small.empty()) return pop_cached(tc.small);
            if (auto b = small_->acquire()) { g_metrics.s_pool.sub(1); return b; }
            // 小块本地缓存和全局小块池都不足时，退化尝试大块（与原实现兜底策略一致）
        }
        if (!tc.large.empty()) return pop_cached(tc.large);
        if (auto b = large_->acquire()) { g_metrics.l_pool.sub(1); return b; }
        return nullptr;
    }

    void retain(BufferBlock *b) { (b->cap == SMALL_BLOCK ? *small_ : *large_).retain(b); }

    void release_ref(BufferBlock *b) {
        int prev = b->refcount.fetch_sub(1, std::memory_order_acq_rel);
        if (prev != 1) return; // 仍被其它地方引用

        ThreadCache &tc = thread_cache();
        bool is_small = (b->cap == SMALL_BLOCK);
        auto &cache = is_small ? tc.small : tc.large;
        size_t cap = is_small ? kSmallCacheCap : kLargeCacheCap;
        if (cache.size() < cap) {
            cache.push_back(b);
            return;
        }
        // 本地缓存已满，真正归还给全局池
        (is_small ? *small_ : *large_).release_raw(b);
        is_small ? g_metrics.s_pool.add(1) : g_metrics.l_pool.add(1);
    }

    // [OPT-4-2] Reactor 线程退出前调用，把本线程缓存里剩余的块归还全局池，
    // 避免停留在即将销毁的线程的 thread_local 存储里，影响关闭后的指标准确性
    void drain_current_thread_cache() {
        ThreadCache &tc = thread_cache();
        for (auto *b : tc.small) { small_->release_raw(b); g_metrics.s_pool.add(1); }
        for (auto *b : tc.large) { large_->release_raw(b); g_metrics.l_pool.add(1); }
        tc.small.clear();
        tc.large.clear();
    }

private:
    static const size_t kSmallCacheCap = 256;
    static const size_t kLargeCacheCap = 128;

    struct ThreadCache {
        std::vector<BufferBlock *> small, large;
    };

    static ThreadCache &thread_cache() {
        thread_local ThreadCache tc;
        return tc;
    }

    static BufferBlock *pop_cached(std::vector<BufferBlock *> &cache) {
        BufferBlock *b = cache.back();
        cache.pop_back();
        b->refcount.store(1, std::memory_order_relaxed); // 模拟“新申请”的初始引用计数
        return b;
    }

    std::unique_ptr<BufferPoolBase> small_;
    std::unique_ptr<BufferPoolBase> large_;
};

// -------------------------- MPMC 环形队列 --------------------------
template<typename T>
class MPMCRing {
public:
    explicit MPMCRing(size_t cap_pow2) : size_(cap_pow2), mask_(cap_pow2 - 1) {
        assert((cap_pow2 & (cap_pow2 - 1)) == 0);
        void *raw = nullptr;
        if (posix_memalign(&raw, 64, sizeof(Slot) * size_) != 0)
            die("posix_memalign(MPMCRing::Slot)");
        entries_ = static_cast<Slot *>(raw);
        for (size_t i = 0; i < size_; ++i) {
            new (&entries_[i]) Slot();
            entries_[i].seq.store(i, std::memory_order_relaxed);
        }
        head_.store(0, std::memory_order_relaxed);
        tail_.store(0, std::memory_order_relaxed);
    }

    ~MPMCRing() {
        for (size_t i = 0; i < size_; ++i) entries_[i].~Slot();
        free(entries_);
    }

    MPMCRing(const MPMCRing &) = delete;
    MPMCRing &operator=(const MPMCRing &) = delete;

    bool enqueue(const T &v) {
        size_t pos = head_.load(std::memory_order_relaxed);
        for (;;) {
            Slot *e = &entries_[pos & mask_];
            size_t seq = e->seq.load(std::memory_order_acquire);
            intptr_t dif = (intptr_t)seq - (intptr_t)pos;
            if (dif == 0) {
                if (head_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed,
                                                  std::memory_order_relaxed)) {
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
        size_t pos = tail_.load(std::memory_order_relaxed);
        for (;;) {
            Slot *e = &entries_[pos & mask_];
            size_t seq = e->seq.load(std::memory_order_acquire);
            intptr_t dif = (intptr_t)seq - (intptr_t)(pos + 1);
            if (dif == 0) {
                if (tail_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed,
                                                  std::memory_order_relaxed)) {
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
    struct alignas(64) Slot {
        std::atomic<size_t> seq;
        T val;
        Slot() : seq(0), val() {}
    };

    Slot *entries_;
    size_t size_, mask_;

    alignas(64) std::atomic<size_t> head_;
    char pad_head_[64 - sizeof(std::atomic<size_t>)];
    alignas(64) std::atomic<size_t> tail_;
    char pad_tail_[64 - sizeof(std::atomic<size_t>)];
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
        : pool_(pool), head_(nullptr), tail_(nullptr), head_off_(0), tail_off_(0),
          readable_(0) {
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
        readable_ = 0;
        append_block(SMALL_BLOCK);
    }

    iovec writable_region(size_t hint = SMALL_BLOCK) {
        ensure_tail(hint);
        return iovec{tail_->data + tail_off_, tail_->cap - tail_off_ - 1};
    }

    void produce(size_t n) {
        tail_off_ += n;
        readable_ += n;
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
        readable_ -= n;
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

    size_t readable_bytes() const { return readable_; }

    BufferBlock *steal_body_after(size_t header_len, size_t body_len) {
        if (readable_bytes() < header_len + body_len)
            return nullptr;

        size_t block_size = (body_len <= SMALL_BLOCK) ? SMALL_BLOCK : LARGE_BLOCK;
        BufferBlock *new_block = pool_.acquire(block_size);
        if (!new_block) return nullptr;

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

        uint8_t fix = (uint8_t)PACKET_HDR_LEN;
        uint32_t len = (uint32_t)body_len;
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
    size_t readable_;

    void append_block(size_t expect) {
        BufferBlock *b = pool_.acquire(expect);
        if (!b) {
            g_metrics.drops.add(1);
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
                g_metrics.r_pool.sub(1);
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
                logger_->error("RingBuffer reset failed: pool exhausted");
                return;
            }
            RingBuffer *head = freelist_.load(std::memory_order_relaxed);
            do {
                b->next = head;
            } while (!freelist_.compare_exchange_weak(head, b, std::memory_order_release,
                                                        std::memory_order_relaxed));
            g_metrics.r_pool.add(1);
        }
    }

private:
    DualBufferPool &dp_;
    std::vector<std::unique_ptr<RingBuffer>> storage_;

    alignas(64) std::atomic<RingBuffer *> freelist_;
    char pad_freelist_[64 - sizeof(std::atomic<RingBuffer *>)];
};

// -------------------------- OutEntry & Connection --------------------------
struct OutEntry {
    BufferBlock *blk;
    size_t offset;
    size_t len;
};

// [OPT-4-1] out_buffer 单一大块 + memcpy 的方式改为固定容量的 OutEntry 环形数组
// （无堆分配），out_push 只 retain 引用计数，不拷贝数据；发送时用 writev 一次提交
// 多个分片，省掉原来"独立块 -> out_buffer"这一次内存拷贝。
class alignas(64) Connection {
public:
    std::atomic<int> refcount{0};
    Connection *next = nullptr;
    int fd = -1;
    RingBuffer *rx = nullptr;
    std::atomic<uint64_t> last_active_ms{0};
    bool epollout_armed = false;
    bool pending_flush = false;

    OutEntry out_chain[OUT_CHAIN_CAP];
    size_t out_head = 0, out_tail = 0, out_count = 0;

    Connection() {}

    void reset(DualBufferPool &p, RingBufferPool &rp) {
        if (fd >= 0) ::close(fd);
        fd = -1;
        if (rx) rp.release_ref(rx);
        rx = nullptr;
        while (out_count > 0) {
            p.release_ref(out_chain[out_head].blk);
            out_head = (out_head + 1) & (OUT_CHAIN_CAP - 1);
            out_count--;
        }
        out_head = out_tail = 0;
        last_active_ms = 0;
        epollout_armed = false;
        pending_flush = false;
    }

    bool out_push(const OutEntry &e, DualBufferPool &pool) {
        if (out_count >= OUT_CHAIN_CAP) {
            return false; // 背压：客户端消费太慢或队列积压过多，交由调用方按丢弃处理
        }
        pool.retain(e.blk); // 只加引用计数，不拷贝数据
        out_chain[out_tail] = e;
        out_tail = (out_tail + 1) & (OUT_CHAIN_CAP - 1);
        out_count++;
        return true;
    }

    bool out_empty() const { return out_count == 0; }

    // 把当前待发送链填充进 iovec 数组，最多填 max_n 个，返回实际填充数量
    size_t out_fill_iov(iovec *iov, size_t max_n) const {
        size_t n = 0;
        size_t idx = out_head;
        for (size_t i = 0; i < out_count && n < max_n; ++i) {
            const OutEntry &e = out_chain[idx];
            iov[n].iov_base = e.blk->data + e.offset;
            iov[n].iov_len = e.len;
            ++n;
            idx = (idx + 1) & (OUT_CHAIN_CAP - 1);
        }
        return n;
    }

    void out_advance(size_t bytes_written, DualBufferPool &pool) {
        while (bytes_written > 0 && out_count > 0) {
            OutEntry &e = out_chain[out_head];
            if (bytes_written >= e.len) {
                bytes_written -= e.len;
                pool.release_ref(e.blk);
                out_head = (out_head + 1) & (OUT_CHAIN_CAP - 1);
                out_count--;
            } else {
                e.offset += bytes_written;
                e.len -= bytes_written;
                bytes_written = 0;
            }
        }
    }
};

// -------------------------- ConnectionPool --------------------------
class ConnectionPool {
public:
    ConnectionPool(size_t max_conn, DualBufferPool &dp, RingBufferPool &rp)
        : dp_(dp), rp_(rp), max_active_(max_conn), n_(max_conn) {
        void *raw = nullptr;
        if (posix_memalign(&raw, 64, sizeof(Connection) * max_conn) != 0)
            die("posix_memalign(Connection)");
        conns_ = static_cast<Connection *>(raw);
        for (size_t i = 0; i < max_conn; ++i) {
            new (&conns_[i]) Connection();
            conns_[i].next = (i + 1 < max_conn) ? &conns_[i + 1] : nullptr;
        }
        freelist_.store(&conns_[0], std::memory_order_release);
        g_metrics.c_pool.store(max_conn);
    }

    ~ConnectionPool() {
        for (size_t i = 0; i < n_; ++i) conns_[i].~Connection();
        free(conns_);
    }

    ConnectionPool(const ConnectionPool &) = delete;
    ConnectionPool &operator=(const ConnectionPool &) = delete;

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
            } while (!freelist_.compare_exchange_weak(head, c, std::memory_order_release,
                                                        std::memory_order_relaxed));
            active_.fetch_sub(1, std::memory_order_relaxed);
            g_metrics.c_pool.add(1);
        }
    }

private:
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
                g_metrics.c_pool.sub(1);
                return h;
            }
        }
        active_.fetch_sub(1, std::memory_order_relaxed);
        return nullptr;
    }

    DualBufferPool &dp_;
    RingBufferPool &rp_;
    size_t max_active_, n_;
    Connection *conns_ = nullptr;

    alignas(64) std::atomic<Connection *> freelist_;
    char pad_freelist_[64 - sizeof(std::atomic<Connection *>)];
    alignas(64) std::atomic<size_t> active_{0};
    char pad_active_[64 - sizeof(std::atomic<size_t>)];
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
            if (slots_q_[idx]->enqueue(e)) return;
            std::this_thread::yield();
        }
        g_metrics.drops.add(1);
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
            if (!slots_q_[idx]->dequeue(e)) break;
            if (e.expire_ms <= now_ms) on_timeout(e.fd);
            else add(e.fd, e.expire_ms);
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
        for (auto &t : threads_) t.join();
    }

    void submit(Job j) {
        {
            std::lock_guard<std::mutex> lk(mu_);
            while (!queue_.push(j)) { /* 队列满，正常业务下极少发生 */ }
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
                cv_.wait_for(lk, std::chrono::milliseconds(50), [this] { return stop_.load(); });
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
    Reactor(int cpu_id, int listen_fd, DualBufferPool &pool, ConnectionPool &cpool,
            WorkerPool &workers, uint64_t idle_ms, uint64_t active_ms)
        : cpu_id_(cpu_id), listen_fd_(listen_fd), pool_(pool), cpool_(cpool),
          workers_(workers), idle_ms_(idle_ms), active_ms_(active_ms), taskq_(),
          wheel_(100, 1024) {
        struct rlimit rl;
        size_t table_size = 65536;
        if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur > 0)
            table_size = (size_t)rl.rlim_cur;
        conn_table_.assign(table_size, nullptr);
    }

    void run() {
        pin_cpu(cpu_id_);
        epfd_ = epoll_create1(EPOLL_CLOEXEC);
        if (epfd_ < 0) die("epoll_create1");

        epoll_event ev{};
        ev.events = EPOLLIN | EPOLLET;
        ev.data.fd = listen_fd_;
        if (epoll_ctl(epfd_, EPOLL_CTL_ADD, listen_fd_, &ev) < 0) die("epoll_ctl listen");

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

        logger_->debug("reactor[{}] run", cpu_id_);
        while (!global_stop_.load()) {
            process_incoming_tasks();

            int n = epoll_wait(epfd_, evs.data(), (int)evs.size(), -1);
            if (n < 0) {
                if (errno == EINTR) continue;
                die("epoll_wait");
            }
            uint64_t tnow = now_ms();

            for (int i = 0; i < n; ++i) {
                int fd = evs[i].data.fd;
                uint32_t events = evs[i].events;
                if (fd == listen_fd_) {
                    accept_loop();
                } else if (fd == tfd) {
                    uint64_t exp;
                    (void)read(tfd, &exp, sizeof(exp));
                    wheel_.tick(tnow, [&](int xfd) { on_timeout(xfd); });
                    flush_local_metrics();
                } else if (fd == metrics_fd_) {
                    serve_metrics(fd);
                } else {
                    Connection *conn = find_conn(fd);
                    if (!conn) continue;
                    if (events & (EPOLLHUP | EPOLLERR | EPOLLRDHUP)) {
                        close_conn(conn);
                        continue;
                    }
                    if (events & EPOLLIN) {
                        on_readable(conn);
                        if (!find_conn(fd)) continue;
                    }
                    if (events & EPOLLOUT) {
                        on_writable(conn);
                    }
                }
            }
        }

        logger_->debug("reactor[{}] clean", cpu_id_);
        for (auto *c : conn_table_)
            if (c) close_conn(c);
        pool_.drain_current_thread_cache(); // [OPT-4-2] 归还本线程私有缓存
        if (metrics_fd_ >= 0) close(metrics_fd_);
        close(tfd);
        close(epfd_);
        logger_->debug("reactor[{}] exit", cpu_id_);
    }

    void stop() { global_stop_.store(true); }
    void set_metrics_port(int p) { metrics_port_ = p; }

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

    std::vector<Connection *> conn_table_;
    std::vector<Connection *> flush_batch_;

    struct LocalMetrics {
        uint64_t rx_bytes = 0, tx_bytes = 0, rx_pkts = 0, tx_pkts = 0;
    } lm_;

    void flush_local_metrics() {
        if (lm_.rx_bytes) { g_metrics.rx_bytes.add(lm_.rx_bytes); lm_.rx_bytes = 0; }
        if (lm_.tx_bytes) { g_metrics.tx_bytes.add(lm_.tx_bytes); lm_.tx_bytes = 0; }
        if (lm_.rx_pkts)  { g_metrics.rx_pkts.add(lm_.rx_pkts);   lm_.rx_pkts = 0; }
        if (lm_.tx_pkts)  { g_metrics.tx_pkts.add(lm_.tx_pkts);   lm_.tx_pkts = 0; }
    }

    inline Connection *find_conn(int fd) {
        if (fd < 0 || (size_t)fd >= conn_table_.size()) return nullptr;
        return conn_table_[fd];
    }
    inline void set_conn(int fd, Connection *c) {
        if (fd >= 0 && (size_t)fd < conn_table_.size()) conn_table_[fd] = c;
    }

    static void pin_cpu(int cpu) {
#ifdef __linux__
        cpu_set_t set;
        CPU_ZERO(&set);
        CPU_SET(cpu, &set);
        sched_setaffinity(0, sizeof(set), &set);
#endif
    }

    void accept_loop() {
        for (int i = 0; i < MAX_ACCEPT_BATCH; ++i) {
            sockaddr_in in{};
            socklen_t inlen = sizeof(in);
            int cfd = accept4(listen_fd_, (sockaddr *)&in, &inlen, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (cfd < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                if (errno == EINTR) continue;
                break;
            }
            if ((size_t)cfd >= conn_table_.size()) {
                ::close(cfd);
                continue;
            }
            set_tcp_options(cfd);
            Connection *conn = nullptr;
            if (!cpool_.admit(cfd, &conn)) {
                g_metrics.closed.add(1);
                ::close(cfd);
                continue;
            }
            if (!add_event(epfd_, cfd, EPOLLIN | EPOLLRDHUP | EPOLLET)) {
                ::close(cfd);
                cpool_.release_ref(conn);
                continue;
            }
            set_conn(cfd, conn);
            g_metrics.accepted.add(1);
            g_metrics.in_ev.add(1);
            wheel_.add(cfd, now_ms() + active_ms_);
        }
    }

    void update_out_interest(Connection *conn) {
        bool want_out = !conn->out_empty();
        if (want_out == conn->epollout_armed) return;
        uint32_t events = EPOLLIN | EPOLLRDHUP | EPOLLET;
        if (want_out) events |= EPOLLOUT;
        if (mod_event(epfd_, conn->fd, events)) {
            conn->epollout_armed = want_out;
            if (want_out) g_metrics.out_ev.add(1);
            else g_metrics.out_ev.sub(1);
        }
    }

    void on_readable(Connection *conn) {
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
                    lm_.rx_bytes += (uint64_t)n;
                    conn->last_active_ms.store(now_ms(), std::memory_order_relaxed);
                    continue;
                }
                if (n == 0) {
                    close_conn(conn);
                    return;
                }
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                if (errno == EINTR) continue;
                close_conn(conn);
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
                    g_metrics.parse_errors.add(1);
                    close_conn(conn);
                    return;
                }
                if (conn->rx->readable_bytes() < H + hdr.body_len) break;

                conn->rx->consume(H);

                BufferBlock *stolen = conn->rx->steal_body_after(0, hdr.body_len);
                if (!stolen) {
                    g_metrics.drops.add(1);
                    break;
                }
                lm_.rx_pkts += 1;

                business_worker_echo(conn->fd, stolen, PACKET_HDR_LEN + hdr.body_len, taskq_);
            }
        } catch (const BufferPoolExhausted &) {
            logger_->error("rx buffer pool exhausted, close fd={}", conn->fd);
            close_conn(conn);
            return;
        }

        update_out_interest(conn);
    }

    // [OPT-4-1] 用 writev 一次提交多个分片，避免逐条 write 及此前的额外 memcpy
    void on_writable(Connection *conn) {
        while (!conn->out_empty()) {
            iovec iov[MAX_IOV_BATCH];
            size_t cnt = conn->out_fill_iov(iov, MAX_IOV_BATCH);
            if (cnt == 0) break;
            ssize_t n = ::writev(conn->fd, iov, (int)cnt);
            if (n > 0) {
                lm_.tx_bytes += (uint64_t)n;
                lm_.tx_pkts += 1;
                conn->out_advance((size_t)n, pool_);
                continue;
            }
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                close_conn(conn);
                return;
            }
        }
        update_out_interest(conn);
    }

    void on_timeout(int fd) {
        Connection *conn = find_conn(fd);
        if (!conn) return;
        if (now_ms() - conn->last_active_ms > idle_ms_) {
            g_metrics.timeouts.add(1);
            close_conn(conn);
        } else {
            conn->last_active_ms.store(now_ms(), std::memory_order_relaxed);
            wheel_.add(fd, now_ms() + active_ms_);
        }
    }

    void process_incoming_tasks() {
        ResponseTask t;
        flush_batch_.clear();
        while (taskq_.dequeue(t)) {
            Connection *conn = find_conn(t.fd);
            if (!conn) {
                pool_.release_ref(t.entry.blk);
                continue;
            }
            bool ok = conn->out_push(t.entry, pool_);
            pool_.release_ref(t.entry.blk);
            if (!ok) {
                g_metrics.drops.add(1);
                continue;
            }
            if (!conn->pending_flush) {
                conn->pending_flush = true;
                flush_batch_.push_back(conn);
            }
        }
        for (auto *conn : flush_batch_) {
            conn->pending_flush = false;
            on_writable(conn);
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

    void close_conn(Connection *conn) {
        if (!conn) return;
        g_metrics.closed.add(1);
        g_metrics.in_ev.sub(1);
        if (conn->epollout_armed) g_metrics.out_ev.sub(1);

        del_event(epfd_, conn->fd);
        set_conn(conn->fd, nullptr);
        cpool_.release_ref(conn); // 内部 reset() 会清空 out_chain / rx，释放所有引用
    }
};

// -------------------------- 主程序 --------------------------
static std::atomic<bool> g_terminate{false};

static void signal_handler(int sig) {
    LOG_INFO("signal %d, terminating", sig);
    g_terminate.store(true);
}

static int create_listener(uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) die("socket");
    set_tcp_options(fd);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(fd, (sockaddr *)&addr, sizeof addr) < 0) die("bind");
    if (listen(fd, 65535) < 0) die("listen");
    return fd;
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    uint16_t port = 9000;
    uint16_t metrics_port = 9100;
    size_t max_conn = 10000;
    if (argc > 1) port = (uint16_t)atoi(argv[1]);
    if (argc > 2) metrics_port = (uint16_t)atoi(argv[2]);
    if (argc > 3) max_conn = (size_t)strtoul(argv[3], nullptr, 10);

    init_logger();

    int ncpu = get_nprocs();
    if (ncpu < 1) ncpu = 1;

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

    std::vector<int> listen_fds;
    for (int i = 0; i < ncpu; ++i)
        listen_fds.push_back(create_listener(port));

    std::vector<std::thread> reactor_threads;
    std::vector<std::unique_ptr<Reactor>> reactors;
    for (int i = 0; i < ncpu; ++i) {
        reactors.emplace_back(new Reactor(i, listen_fds[i], pool, cpool, workers,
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