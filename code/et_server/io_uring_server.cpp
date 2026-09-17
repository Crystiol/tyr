/*
# 需要 liburing >= 2.3，内核 >= 5.19（multishot recv/accept）
sudo apt install liburing-dev   # 或从源码编译 liburing

# 编译
g++ -std=c++17 -O2 io_uring_server.cpp -luring -lpthread -o server
*/

// io_uring_server.cpp
// 基于 io_uring 的高性能单文件 echo 服务器
// 架构：thread-per-core，每个线程独占：io_uring 实例 / SO_REUSEPORT 监听 socket /
//       Provided Buffer Ring / 连接池 / 时间轮 —— 全程无跨线程共享，
//       因此连接/缓冲区管理完全不需要原子操作或无锁队列。
// 要求：Linux kernel >= 5.19，liburing >= 2.3（multishot accept/recv, buf_ring API）
// 编译：g++ -std=c++17 -O2 io_uring_server.cpp -luring -lpthread -o server
#include <liburing.h>
#include <arpa/inet.h>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <memory>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sched.h>
#include <signal.h>
#include <string>
#include <sys/socket.h>
#include <sys/sysinfo.h>
#include <sys/uio.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace std::chrono;

// -------------------------- 基础工具 --------------------------
static inline void die(const char *s) { perror(s); exit(1); }

static uint64_t now_ms() {
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

static inline int set_tcp_options(int fd) {
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
    int bufsize = 256 * 1024;
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufsize, sizeof(bufsize));
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bufsize, sizeof(bufsize));
    return 0;
}

static int create_reuseport_listener(uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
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

// -------------------------- Config --------------------------
static const size_t BUF_SIZE = 16 * 1024;          // 每个 provided buffer 大小
static const unsigned BUF_RING_ENTRIES = 4096;      // 每线程 buffer ring 容量（须为 2 的幂）
static const unsigned QUEUE_DEPTH = 4096;           // io_uring SQ/CQ 深度
static const int MAX_CONN_PER_THREAD = 8192;
static const size_t PACKET_HDR_LEN = 5;             // 1(body_offset) + 4(body_len)
static const uint32_t MAX_BODY = 16 * 1024 * 1024;
static const size_t OUT_CHAIN_CAP = 128;            // 单连接最多挂起的待发送分片数（背压保护）
static const size_t MAX_IOV_BATCH = 32;             // 单次 writev 最多提交的分片数
static const size_t HEADER_SLOTS = 64;              // 每连接的响应头 scratch 槽位数（滚动复用）
static const uint64_t DEFAULT_IDLE_MS = 30 * 1000;
static const uint64_t TICK_MS = 100;

// -------------------------- Metrics（全局共享，唯一需要消除伪共享的地方） --------------------------
// 说明：这是本架构里"唯一"多线程共享的数据，其余一切都被分区到各线程独占，
// 所以只有这里还需要 alignas(64) + padding 防止不同线程更新不同字段时互相打脏缓存行。
struct alignas(64) PaddedCounter {
    std::atomic<uint64_t> v{0};
    char pad[64 - sizeof(std::atomic<uint64_t>)];
    inline void add(uint64_t n) { v.fetch_add(n, std::memory_order_relaxed); }
    inline void sub(uint64_t n) { v.fetch_sub(n, std::memory_order_relaxed); }
    inline uint64_t load() const { return v.load(std::memory_order_relaxed); }
};

struct Metrics {
    PaddedCounter accepted, closed, rx_bytes, tx_bytes, rx_pkts, tx_pkts,
                  drops, parse_errors, timeouts, active_conns;
} g_metrics;

static std::atomic<bool> g_terminate{false};
static void signal_handler(int) { g_terminate.store(true); }

// -------------------------- Provided Buffer Ring（替代之前的 BufferPool） --------------------------
// 每个线程独占一份：内存本身是普通堆内存，但"谁在用哪块""引用计数"完全不需要原子操作，
// 因为只有这个线程会碰它。这比之前 epoll 版本的无锁链表 BufferPool 更简单、更快。
class BufRing {
public:
    void init(struct io_uring *ring, int bgid) {
        ring_ = ring;
        bgid_ = bgid;
        size_t total = (size_t)BUF_RING_ENTRIES * BUF_SIZE;
        if (posix_memalign((void **)&base_, 4096, total) != 0) die("posix_memalign(bufring)");

        int ret = 0;
        br_ = io_uring_setup_buf_ring(ring_, BUF_RING_ENTRIES, bgid_, 0, &ret);
        if (!br_) die("io_uring_setup_buf_ring");
        mask_ = io_uring_buf_ring_mask(BUF_RING_ENTRIES);

        meta_.assign(BUF_RING_ENTRIES, Meta{0, 0, 0});
        for (unsigned i = 0; i < BUF_RING_ENTRIES; ++i)
            io_uring_buf_ring_add(br_, base_ + (size_t)i * BUF_SIZE, BUF_SIZE, i, mask_, i);
        io_uring_buf_ring_advance(br_, BUF_RING_ENTRIES);
    }

    uint8_t *data(uint16_t buf_id) const { return base_ + (size_t)buf_id * BUF_SIZE; }

    // recv 完成时调用：登记这块 buffer 当前的有效长度，初始引用计数 1（代表"被接收链持有"）
    void checkout(uint16_t buf_id, uint32_t len) {
        meta_[buf_id] = Meta{len, 0, 1};
    }

    uint32_t len(uint16_t buf_id) const { return meta_[buf_id].len; }
    uint32_t offset(uint16_t buf_id) const { return meta_[buf_id].offset; }
    void set_offset(uint16_t buf_id, uint32_t off) { meta_[buf_id].offset = off; }

    // 响应体引用这块 buffer 时调用（零拷贝的关键：只加引用计数，不拷贝数据）
    void add_ref(uint16_t buf_id) { meta_[buf_id].refs++; }

    // 接收链或写完成都会调用一次release；归零时才真正还给内核复用
    void release(uint16_t buf_id) {
        if (--meta_[buf_id].refs == 0) {
            io_uring_buf_ring_add(br_, base_ + (size_t)buf_id * BUF_SIZE, BUF_SIZE, buf_id, mask_, 0);
            io_uring_buf_ring_advance(br_, 1);
        }
    }

private:
    struct Meta { uint32_t len; uint32_t offset; int refs; };
    struct io_uring *ring_ = nullptr;
    int bgid_ = 0;
    uint8_t *base_ = nullptr;
    struct io_uring_buf_ring *br_ = nullptr;
    int mask_ = 0;
    std::vector<Meta> meta_;
};

// -------------------------- 简化版时间轮（单线程独占，无需原子操作） --------------------------
// 与之前 epoll 版本的功能等价，但因为只有本线程访问，不再需要 MPMCRing/CAS，
// 用普通 vector 即可，逻辑更直接。
class TimingWheel {
public:
    TimingWheel(uint64_t tick_ms, size_t slots) : tick_ms_(tick_ms), slots_(slots) {
        buckets_.resize(slots_);
    }

    void add(int slot, uint64_t expire_ms) {
        buckets_[idx(expire_ms)].push_back({slot, expire_ms});
    }

    template <typename F>
    void tick(uint64_t now, F on_timeout) {
        if (!inited_) { last_idx_ = idx(now); inited_ = true; return; }
        size_t target = idx(now);
        while (last_idx_ != target) {
            drain(last_idx_, now, on_timeout);
            last_idx_ = (last_idx_ + 1) % slots_;
        }
        drain(last_idx_, now, on_timeout);
    }

private:
    struct Entry { int slot; uint64_t expire_ms; };

    void drain(size_t i, uint64_t now, auto &on_timeout) {
        auto &bucket = buckets_[i];
        std::vector<Entry> keep;
        keep.reserve(bucket.size());
        for (auto &e : bucket) {
            if (e.expire_ms <= now) on_timeout(e.slot);
            else keep.push_back(e);
        }
        bucket.swap(keep);
        // 未到期的重新按新槽位分布（等价于原来 drain() 的 re-add 逻辑）
        for (auto &e : bucket) buckets_[idx(e.expire_ms)].push_back(e);
        if (&bucket != &buckets_[idx(now)]) bucket.clear();
    }

    size_t idx(uint64_t ms) const { return (ms / tick_ms_) % slots_; }

    uint64_t tick_ms_;
    size_t slots_;
    std::vector<std::vector<Entry>> buckets_;
    bool inited_ = false;
    size_t last_idx_ = 0;
};

// -------------------------- 协议头 --------------------------
#pragma pack(push, 1)
struct PacketHeader { uint8_t body_offset; uint32_t body_len; };
#pragma pack(pop)

// -------------------------- OutChunk：发送链中的一个分片 --------------------------
// buf_id >= 0 : 引用某个 provided buffer 的一段（body，零拷贝），发送完成后需要 release
// buf_id == -1: 引用本连接的 header scratch 槽（发送完成后无需释放，内存归连接所有）
struct OutChunk {
    const uint8_t *ptr;
    uint32_t len;
    int32_t buf_id;
};

// -------------------------- Connection --------------------------
// 每个 Connection 只被它所属的那一个 Reactor 线程访问，因此内部字段全部是普通类型，
// 不需要 atomic / 不需要 CAS。alignas(64) 主要是为了单线程访问时的 cache line 局部性，
// 而不是像之前 epoll 版本那样为了防止"跨线程"伪共享（这里天然不存在跨线程访问）。
struct alignas(64) Connection {
    int fd = -1;
    int slot = -1;
    bool closing = false;
    int pending_ops = 0;     // 未完成的 io_uring 操作数（recv/write/close），归零才能回收槽位
    bool write_inflight = false;
    uint64_t last_active_ms = 0;

    std::deque<uint16_t> chain;      // 已收到、尚未完全解析完的 provided buffer id 序列
    size_t readable = 0;             // O(1) 维护的“链中总可读字节数”

    std::deque<OutChunk> out_chain;  // 待发送分片队列
    uint8_t hdr_slots[HEADER_SLOTS][PACKET_HDR_LEN];
    size_t hdr_slot_idx = 0;

    void reset() {
        fd = -1; slot = -1; closing = false; pending_ops = 0; write_inflight = false;
        last_active_ms = 0; chain.clear(); readable = 0; out_chain.clear(); hdr_slot_idx = 0;
    }
};

// -------------------------- user_data 编码：操作类型 + 连接槽位 --------------------------
enum OpType : uint8_t { OP_ACCEPT = 1, OP_RECV, OP_WRITE, OP_TIMEOUT, OP_CANCEL, OP_CLOSE };
static inline uint64_t make_ud(OpType op, uint32_t slot) { return ((uint64_t)op << 32) | slot; }
static inline OpType ud_op(uint64_t ud) { return (OpType)(ud >> 32); }
static inline uint32_t ud_slot(uint64_t ud) { return (uint32_t)(ud & 0xFFFFFFFFu); }

// -------------------------- ReactorThread --------------------------
class ReactorThread {
public:
    ReactorThread(int cpu_id, uint16_t port) : cpu_id_(cpu_id), port_(port), wheel_(TICK_MS, 1024) {}

    void run() {
        pin_cpu(cpu_id_);

        // 尝试启用更激进的单发布者优化标志（内核版本较新时生效，失败则退化为普通模式）
        struct io_uring_params params{};
        params.flags = IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN;
        if (io_uring_queue_init_params(QUEUE_DEPTH, &ring_, &params) < 0) {
            memset(&params, 0, sizeof(params));
            if (io_uring_queue_init(QUEUE_DEPTH, &ring_, 0) < 0) die("io_uring_queue_init");
        }

        bufring_.init(&ring_, /*bgid=*/1);

        listen_fd_ = create_reuseport_listener(port_);

        conns_.resize(MAX_CONN_PER_THREAD);
        for (int i = MAX_CONN_PER_THREAD - 1; i >= 0; --i) free_slots_.push_back(i);

        arm_accept();
        arm_timer();

        while (!local_stop_) {
            io_uring_submit_and_wait(&ring_, 1);
            unsigned head, count = 0;
            struct io_uring_cqe *cqe;
            io_uring_for_each_cqe(&ring_, head, cqe) {
                handle_cqe(cqe);
                ++count;
            }
            io_uring_cq_advance(&ring_, count);
        }

        // 优雅关闭：断开所有连接，跑几轮循环把剩余完成事件排干
        for (auto &c : conns_) if (c.fd >= 0) close_conn(c);
        for (int i = 0; i < 50; ++i) {
            io_uring_submit(&ring_);
            struct io_uring_cqe *cqe;
            while (io_uring_peek_cqe(&ring_, &cqe) == 0) {
                handle_cqe(cqe);
                io_uring_cqe_seen(&ring_, cqe);
            }
        }
        close(listen_fd_);
        io_uring_queue_exit(&ring_);
    }

    void stop() { local_stop_ = true; } // 由 tick 回调里检查全局标志后设置

private:
    int cpu_id_;
    uint16_t port_;
    int listen_fd_ = -1;
    struct io_uring ring_{};
    BufRing bufring_;
    TimingWheel wheel_;
    bool local_stop_ = false;

    std::vector<Connection> conns_;
    std::vector<int> free_slots_;   // 普通栈，非原子——单线程独占

    uint64_t cached_now_ = 0;       // 每个 tick（100ms）更新一次，减少高频 now_ms() 调用
    struct { uint64_t rx_bytes=0, tx_bytes=0, rx_pkts=0, tx_pkts=0; } lm_;

    static void pin_cpu(int cpu) {
        cpu_set_t set;
        CPU_ZERO(&set);
        CPU_SET(cpu, &set);
        sched_setaffinity(0, sizeof(set), &set);
    }

    struct io_uring_sqe *get_sqe() {
        struct io_uring_sqe *sqe = io_uring_get_sqe(&ring_);
        if (!sqe) { io_uring_submit(&ring_); sqe = io_uring_get_sqe(&ring_); }
        return sqe;
    }

    // ---------------- accept ----------------
    void arm_accept() {
        struct io_uring_sqe *sqe = get_sqe();
        io_uring_prep_multishot_accept(sqe, listen_fd_, nullptr, nullptr, 0);
        io_uring_sqe_set_data64(sqe, make_ud(OP_ACCEPT, 0));
    }

    // ---------------- 周期定时器：一个 SQE 反复触发，驱动时间轮与指标 flush ----------------
    void arm_timer() {
        static thread_local struct __kernel_timespec ts;
        ts.tv_sec = 0;
        ts.tv_nsec = TICK_MS * 1000000L;
        struct io_uring_sqe *sqe = get_sqe();
        io_uring_prep_timeout(sqe, &ts, 0, IORING_TIMEOUT_MULTISHOT);
        io_uring_sqe_set_data64(sqe, make_ud(OP_TIMEOUT, 0));
    }

    // ---------------- 为一个新连接注册多发 recv ----------------
    void arm_recv(Connection &c) {
        struct io_uring_sqe *sqe = get_sqe();
        io_uring_prep_recv(sqe, c.fd, nullptr, 0, 0);
        sqe->flags |= IOSQE_BUFFER_SELECT;
        sqe->buf_group = 1;
        sqe->ioprio |= IORING_RECV_MULTISHOT;
        io_uring_sqe_set_data64(sqe, make_ud(OP_RECV, c.slot));
        c.pending_ops++;
    }

    // ---------------- CQE 分发 ----------------
    void handle_cqe(struct io_uring_cqe *cqe) {
        uint64_t ud = cqe->user_data;
        OpType op = ud_op(ud);
        switch (op) {
            case OP_ACCEPT: on_accept_cqe(cqe); break;
            case OP_RECV:   on_recv_cqe(conns_[ud_slot(ud)], cqe); break;
            case OP_WRITE:  on_write_cqe(conns_[ud_slot(ud)], cqe); break;
            case OP_TIMEOUT: on_timeout_cqe(cqe); break;
            case OP_CLOSE:  on_close_cqe(conns_[ud_slot(ud)]); break;
            case OP_CANCEL: /* fire-and-forget，无需处理 */ break;
        }
    }

    void on_accept_cqe(struct io_uring_cqe *cqe) {
        bool more = (cqe->flags & IORING_CQE_F_MORE) != 0;
        int fd = cqe->res;
        if (fd >= 0) {
            if (!free_slots_.empty()) {
                int slot = free_slots_.back(); free_slots_.pop_back();
                Connection &c = conns_[slot];
                c.reset();
                c.fd = fd; c.slot = slot; c.last_active_ms = cached_now_;
                set_tcp_options(fd);
                arm_recv(c);
                wheel_.add(slot, cached_now_ + DEFAULT_IDLE_MS);
                g_metrics.accepted.add(1);
                g_metrics.active_conns.add(1);
            } else {
                close(fd); // 连接数已满，直接拒绝
                g_metrics.drops.add(1);
            }
        }
        if (!more) arm_accept(); // 多发 accept 意外终止（罕见），重新挂起
    }

    // ---------------- recv 完成：数据已经由内核直接写入 provided buffer ----------------
    void on_recv_cqe(Connection &c, struct io_uring_cqe *cqe) {
        int res = cqe->res;
        bool more = (cqe->flags & IORING_CQE_F_MORE) != 0;

        if (__builtin_expect(res > 0, 1)) {
            uint16_t buf_id = cqe->flags >> IORING_CQE_BUFFER_SHIFT;
            bufring_.checkout(buf_id, (uint32_t)res);
            c.chain.push_back(buf_id);
            c.readable += res;
            lm_.rx_bytes += res;
            c.last_active_ms = cached_now_;
            parse_and_respond(c);
        } else if (res == 0 || res == -ECONNRESET) {
            request_close(c);
        } else if (res == -ENOBUFS) {
            g_metrics.drops.add(1); // provided buffer 暂时耗尽，多发操作会自行结束，稍后 rearm
        } else {
            request_close(c);
        }

        if (!more) {
            c.pending_ops--;
            if (c.closing) { if (c.pending_ops == 0) recycle(c); }
            else arm_recv(c); // 多发 recv 结束（如 ENOBUFS），重新挂起继续接收
        }
    }

    // ---------------- 协议解析：peek 5 字节头，body 部分零拷贝引用 provided buffer ----------------
    void parse_and_respond(Connection &c) {
        while (true) {
            if (c.readable < PACKET_HDR_LEN) break;
            uint8_t hdrbuf[PACKET_HDR_LEN];
            peek_bytes(c, hdrbuf, PACKET_HDR_LEN); // 只拷贝 5 字节协议头，代价可忽略

            uint32_t body_len;
            memcpy(&body_len, hdrbuf + 1, 4);
            if (body_len > MAX_BODY) {
                g_metrics.parse_errors.add(1);
                request_close(c);
                return;
            }
            if (c.readable < PACKET_HDR_LEN + body_len) break; // 数据不完整，等待下一次 recv

            if (c.out_chain.size() + 2 > OUT_CHAIN_CAP) { // 背压：发送队列积压过多
                g_metrics.drops.add(1);
                break;
            }

            consume(c, PACKET_HDR_LEN); // 跳过头部
            push_response_header(c, body_len);
            extract_body_zero_copy(c, body_len); // 关键：不拷贝，只引用 + 加引用计数

            g_metrics.rx_pkts.add(1);
        }
        submit_write_if_needed(c);
    }

    // 拷贝 n 字节到 dst（不改变解析游标），仅用于 5 字节协议头
    void peek_bytes(Connection &c, uint8_t *dst, size_t n) {
        size_t copied = 0;
        for (uint16_t buf_id : c.chain) {
            uint32_t off = bufring_.offset(buf_id);
            uint32_t len = bufring_.len(buf_id);
            uint32_t avail = len - off;
            uint32_t take = std::min((uint32_t)(n - copied), avail);
            memcpy(dst + copied, bufring_.data(buf_id) + off, take);
            copied += take;
            if (copied >= n) break;
        }
    }

    // 推进解析游标 n 字节；一个 provided buffer 被完全跳过后释放"接收链"持有的引用
    void consume(Connection &c, size_t n) {
        c.readable -= n;
        size_t remain = n;
        while (remain > 0 && !c.chain.empty()) {
            uint16_t buf_id = c.chain.front();
            uint32_t off = bufring_.offset(buf_id);
            uint32_t len = bufring_.len(buf_id);
            uint32_t avail = len - off;
            uint32_t take = std::min((uint32_t)remain, avail);
            bufring_.set_offset(buf_id, off + take);
            remain -= take;
            if (off + take >= len) {
                c.chain.pop_front();
                bufring_.release(buf_id); // 接收链不再需要它了（若还被响应引用，refs 不会归零）
            }
        }
    }

    void push_response_header(Connection &c, uint32_t body_len) {
        uint8_t *slot = c.hdr_slots[c.hdr_slot_idx];
        c.hdr_slot_idx = (c.hdr_slot_idx + 1) % HEADER_SLOTS;
        uint8_t fix = (uint8_t)PACKET_HDR_LEN;
        memcpy(slot, &fix, 1);
        memcpy(slot + 1, &body_len, 4);
        c.out_chain.push_back(OutChunk{slot, (uint32_t)PACKET_HDR_LEN, -1});
    }

    // 零拷贝的核心：直接引用 provided buffer 的数据区间，不做 memcpy，
    // 只是把该 buffer 的引用计数 +1（因为响应发送完成前不能让内核复用它）
    void extract_body_zero_copy(Connection &c, uint32_t body_len) {
        size_t remain = body_len;
        c.readable -= body_len;
        while (remain > 0 && !c.chain.empty()) {
            uint16_t buf_id = c.chain.front();
            uint32_t off = bufring_.offset(buf_id);
            uint32_t len = bufring_.len(buf_id);
            uint32_t avail = len - off;
            uint32_t take = (uint32_t)std::min((size_t)avail, remain);

            bufring_.add_ref(buf_id); // 响应也持有一份引用
            c.out_chain.push_back(OutChunk{bufring_.data(buf_id) + off, take, (int32_t)buf_id});

            bufring_.set_offset(buf_id, off + take);
            remain -= take;
            if (off + take >= len) {
                c.chain.pop_front();
                bufring_.release(buf_id); // 释放接收链的持有；响应那份引用仍然存在
            }
        }
    }

    // ---------------- 发送：writev 一次提交多个零拷贝分片 ----------------
    void submit_write_if_needed(Connection &c) {
        if (c.write_inflight || c.out_chain.empty() || c.closing) return;

        struct iovec iov[MAX_IOV_BATCH];
        size_t n = 0;
        for (auto &oc : c.out_chain) {
            if (n >= MAX_IOV_BATCH) break;
            iov[n].iov_base = (void *)oc.ptr;
            iov[n].iov_len = oc.len;
            ++n;
        }

        struct io_uring_sqe *sqe = get_sqe();
        io_uring_prep_writev(sqe, c.fd, iov, (unsigned)n, 0);
        io_uring_sqe_set_data64(sqe, make_ud(OP_WRITE, c.slot));
        c.write_inflight = true;
        c.pending_ops++;
    }

    void on_write_cqe(Connection &c, struct io_uring_cqe *cqe) {
        c.write_inflight = false;
        c.pending_ops--;
        int res = cqe->res;

        if (res > 0) {
            lm_.tx_bytes += res;
            lm_.tx_pkts += 1;
            advance_out_chain(c, (size_t)res);
            submit_write_if_needed(c); // 还有剩余分片则继续发送
        } else if (res < 0 && res != -EAGAIN) {
            request_close(c);
        }

        if (c.closing && c.pending_ops == 0) recycle(c);
    }

    void advance_out_chain(Connection &c, size_t written) {
        while (written > 0 && !c.out_chain.empty()) {
            OutChunk &oc = c.out_chain.front();
            if (written >= oc.len) {
                written -= oc.len;
                if (oc.buf_id >= 0) bufring_.release((uint16_t)oc.buf_id); // 归还 provided buffer
                c.out_chain.pop_front();
            } else {
                oc.ptr += written;
                oc.len -= (uint32_t)written;
                written = 0;
            }
        }
    }

    // ---------------- 定时器：驱动时间轮 + 指标 flush + 全局停止检查 ----------------
    void on_timeout_cqe(struct io_uring_cqe *) {
        cached_now_ = now_ms();
        wheel_.tick(cached_now_, [&](int slot) { on_idle_timeout(slot); });
        flush_local_metrics();
        if (g_terminate.load(std::memory_order_relaxed)) local_stop_ = true;
    }

    void flush_local_metrics() {
        if (lm_.rx_bytes) { g_metrics.rx_bytes.add(lm_.rx_bytes); lm_.rx_bytes = 0; }
        if (lm_.tx_bytes) { g_metrics.tx_bytes.add(lm_.tx_bytes); lm_.tx_bytes = 0; }
        if (lm_.rx_pkts)  { g_metrics.rx_pkts.add(lm_.rx_pkts);   lm_.rx_pkts = 0; }
        if (lm_.tx_pkts)  { g_metrics.tx_pkts.add(lm_.tx_pkts);   lm_.tx_pkts = 0; }
    }

    void on_idle_timeout(int slot) {
        Connection &c = conns_[slot];
        if (c.fd < 0 || c.closing) return;
        if (cached_now_ - c.last_active_ms > DEFAULT_IDLE_MS) {
            g_metrics.timeouts.add(1);
            request_close(c);
        } else {
            wheel_.add(slot, cached_now_ + DEFAULT_IDLE_MS);
        }
    }

    // ---------------- 关闭连接 ----------------
    void request_close(Connection &c) {
        if (c.closing) return;
        c.closing = true;
        g_metrics.closed.add(1);
        g_metrics.active_conns.sub(1);

        // 取消未完成的多发 recv
        struct io_uring_sqe *sqe = get_sqe();
        io_uring_prep_cancel64(sqe, make_ud(OP_RECV, c.slot), 0);
        io_uring_sqe_set_data64(sqe, make_ud(OP_CANCEL, c.slot));

        // 异步关闭 fd
        sqe = get_sqe();
        io_uring_prep_close(sqe, c.fd);
        io_uring_sqe_set_data64(sqe, make_ud(OP_CLOSE, c.slot));
        c.pending_ops++;

        // 接收链里尚未解析完的 buffer 直接释放（不再需要）
        while (!c.chain.empty()) {
            uint16_t buf_id = c.chain.front();
            c.chain.pop_front();
            bufring_.release(buf_id);
        }
        c.readable = 0;

        if (c.pending_ops == 0) recycle(c);
    }

    void on_close_cqe(Connection &c) {
        c.pending_ops--;
        c.fd = -1;
        if (c.pending_ops == 0) recycle(c);
    }

    void recycle(Connection &c) {
        // 若还有未发送完的响应分片（异常关闭场景），释放其引用的 buffer
        while (!c.out_chain.empty()) {
            OutChunk &oc = c.out_chain.front();
            if (oc.buf_id >= 0) bufring_.release((uint16_t)oc.buf_id);
            c.out_chain.pop_front();
        }
        int slot = c.slot;
        c.reset();
        free_slots_.push_back(slot);
    }
};

// -------------------------- 主程序 --------------------------
int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    uint16_t port = argc > 1 ? (uint16_t)atoi(argv[1]) : 9000;
    int ncpu = get_nprocs();
    if (ncpu < 1) ncpu = 1;

    printf("io_uring server starting on port %u with %d threads\n", port, ncpu);

    std::vector<std::unique_ptr<ReactorThread>> reactors;
    std::vector<std::thread> threads;
    for (int i = 0; i < ncpu; ++i) {
        reactors.emplace_back(new ReactorThread(i, port));
        threads.emplace_back([&r = reactors.back()] { r->run(); });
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
            last_rx = rx; last_tx = tx;
            printf("acc=%lu cls=%lu active=%lu rx=%lu tx=%lu rx/s=%.0fB tx/s=%.0fB "
                   "pkts(rx=%lu tx=%lu) drop=%lu err=%lu to=%lu\n",
                   (unsigned long)g_metrics.accepted.load(), (unsigned long)g_metrics.closed.load(),
                   (unsigned long)g_metrics.active_conns.load(),
                   (unsigned long)rx, (unsigned long)tx, rxrate, txrate,
                   (unsigned long)g_metrics.rx_pkts.load(), (unsigned long)g_metrics.tx_pkts.load(),
                   (unsigned long)g_metrics.drops.load(), (unsigned long)g_metrics.parse_errors.load(),
                   (unsigned long)g_metrics.timeouts.load());
        }
    });

    for (auto &t : threads) t.join();
    metrics_printer.join();
    printf("server stopped\n");
    return 0;
}