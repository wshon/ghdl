// ghdl.zig — 通用多镜像并行分片下载器 (Zig 0.17, std.Io.Group 并发)
// 构建: zig build-exe ghdl.zig -O ReleaseSafe -femit-bin=ghdl
// 用法: ./ghdl <URL> [-o 输出] [--sha256 哈希] [-k 分片MB] [-j 并发]
//
// 设计要点：
//  - 共享一个 std.http.Client（0.17 的 Client.request 是 threadsafe 的，内部有锁）
//  - 每个并发任务不创建/销毁 Client；请求用 req.deinit 释放，但**绝不**调 client.deinit
//    （否则 connection_pool 仍有活动连接时会断言 panic，导致进程 Abort / 主线程卡死）
//  - 分片严格校验：必须 HTTP 206 且字节数与请求区间精确匹配，否则丢弃
const std = @import("std");
const http = std.http;
const mem = std.mem;
const process = std.process;
const Io = std.Io;
const Dir = Io.Dir;

const MAX_MIRRORS = 8;

const FetchError = error{
    BadUrl,
    UnexpectedStatus,
    NoSize,
    Transport,
    OutOfMemory,
    Cancelled,
    Timeout,
};

const ChunkTask = struct {
    idx: usize,
    start: usize,
    end: usize,
    mirror_i: usize,
    attempts: usize = 0, // 已尝试的镜像数
    parent_idx: ?usize = null, // 弱网模式：从哪个大分片拆分而来
    sub: ?[2]usize = null, // 弱网模式：拆分后的子区间在父分片内的位置
    cancel: *const std.atomic.Value(bool) = undefined,
    cancel_pos: usize = std.math.maxInt(usize), // 在 cancel 池中的位置
};

// 镜像健康状态：每个镜像累计 (错误数, 成功数)，用于动态调优
// 失败多的镜像排到队列尾部（下次少用），成功多的排前面
const MirrorStats = struct {
    errors: [MAX_MIRRORS]std.atomic.Value(u32) = undefined,
    oks: [MAX_MIRRORS]std.atomic.Value(u32) = undefined,
    fn init(self: *MirrorStats) void {
        for (&self.errors) |*e| e.* = std.atomic.Value(u32).init(0);
        for (&self.oks) |*o| o.* = std.atomic.Value(u32).init(0);
    }
    fn err(self: *const MirrorStats, i: usize) u32 {
        return self.errors[i].load(.monotonic);
    }
    fn ok(self: *const MirrorStats, i: usize) u32 {
        return self.oks[i].load(.monotonic);
    }
    fn addErr(self: *MirrorStats, i: usize) void {
        _ = self.errors[i].fetchAdd(1, .monotonic);
    }
    fn addOk(self: *MirrorStats, i: usize) void {
        _ = self.oks[i].fetchAdd(1, .monotonic);
    }
    /// 健康分 = 成功数 - 错误数*3；返回最优镜像索引（无数据时返回 from）
    fn best(self: *const MirrorStats, from: usize) usize {
        var best_i = from;
        var best_score: i64 = self.ok(from) - @as(i64, self.err(from)) * 3;
        for (1..g_shared.cfg.n_mirrors) |s| {
            const i = (from + s) % g_shared.cfg.n_mirrors;
            const score = @as(i64, self.ok(i)) - @as(i64, self.err(i)) * 3;
            if (score > best_score) {
                best_score = score;
                best_i = i;
            }
        }
        return best_i;
    }
};
var g_mstats: MirrorStats = .{};

// 取消池：所有活跃任务的 cancel 标志放在一个数组里，用信号量保护索引分配
var g_cancel_pool: [256]std.atomic.Value(bool) = undefined;
// 用 std.atomic 手动实现简单互斥（低竞争场景足够）
const SimpleMutex = struct {
    flag: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    fn lock(m: *SimpleMutex) void {
        while (m.flag.swap(true, .acquire)) {}
    }
    fn unlock(m: *SimpleMutex) void {
        m.flag.store(false, .release);
    }
};
var g_pool_mtx: SimpleMutex = .{};
var g_mirror_load: ?*[MAX_MIRRORS]std.atomic.Value(u32) = null;
var g_running: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
var g_mirror_rr: std.atomic.Value(usize) = std.atomic.Value(usize).init(0); // 镜像轮转指针
var g_total_chunks: std.atomic.Value(usize) = std.atomic.Value(usize).init(0); // 总任务数（进度日志显示 已完成/总数）
var g_done_chunks: std.atomic.Value(usize) = std.atomic.Value(usize).init(0); // 已完成任务计数

// ---------- 进度显示 ----------
fn printUsage() void {
    std.debug.print(
        \\用法: ghdl <URL> [选项]
        \\
        \\curl 兼容参数:
        \\  -o, --output <文件>        输出路径（默认 /var/minis/attachments/<文件名>）
        \\  -O, --remote-name          使用 URL 中的文件名（与 -o 二选一）
        \\  -J, --remote-header-name   使用 Content-Disposition 文件名
        \\  -L, --location             跟随重定向（默认开启）
        \\  -s, --silent               静默，不显示进度条
        \\  -#, --progress-bar         显示进度条（默认开启）
        \\  -H, --header <行>          添加 HTTP 头（可重复）
        \\  -k, --insecure             不校验证书（ghdl 默认不校验，兼容保留）
        \\  -v, --verbose              详细输出
        \\  -h, --help                 显示帮助
        \\  -V, --version              显示版本
        \\
        \\ghdl 扩展参数:
        \\  --sha256 <哈希>            下载后校验 SHA256
        \\  --chunk <MB>               分片大小（默认 1 MB）
        \\  -j, --parallel <N>         并发分片数（默认 8）
        \\  --connect-timeout <秒>     连接超时（默认 15）
        \\  --idle-timeout <秒>        无数据超时，触发换镜像（默认 15）
        \\  --retries <N>              每个分片最多换镜像重试轮数（默认 3）
        \\  --weak-net                 弱网模式：重试耗尽后拆分分片派给不同镜像（可递归）
        \\  --mirror <URL>             手动添加镜像（可重复；GitHub release 自动加 4 个）
        \\
    , .{});
}

fn isatty(fd: u32) bool {
    // 简单检测：非交互环境下 stdout 是管道/文件
    // Zig 0.17 posix 层没有直接 fstat，用 Io.Dir 的 fd 或干脆默认 false（非 tty）
    // 这里简化：只当 stdout 是终端时才用 \r 单行刷新，否则用 \n 换行
    // 由于 sandbox 环境通常不是 tty，默认用换行模式
    _ = fd;
    return false;
}

var g_total: u64 = 0;
var g_done: std.atomic.Value(bool) = std.atomic.Value(bool).init(false);
var g_chunk_fail: std.atomic.Value(u8) = std.atomic.Value(u8).init(0); // 分片重试耗尽置 1
var g_prog_fut: ?Io.Future(void) = null;
const GIB: f64 = 1073.741824; // 1 GiB in MiB

fn fmtBytes(x: f64, buf: []u8) []const u8 {
    return if (x >= 1024)
        std.fmt.bufPrint(buf, "{d:.1}MiB", .{x / 1024}) catch "?"
    else
        std.fmt.bufPrint(buf, "{d:.0}KiB", .{x}) catch "?";
}

fn progressThread(io: Io) void {
    const a = g_shared.a;
    const parts_dir = g_shared.parts_dir;
    const total = g_total;
    const tty = isatty(1);
    const start = Io.Timestamp.now(io, .real);
    var last_bytes: u64 = 0;
    while (!g_done.load(.monotonic)) {
        io.sleep(.fromNanoseconds(300 * std.time.ns_per_ms), .real) catch return;
        var got: u64 = 0;
        for (0..1024) |idx| {
            const p = std.fmt.allocPrint(a, "{s}/part_{d}", .{ parts_dir, idx }) catch break;
            defer a.free(p);
            const f = Dir.openFileAbsolute(io, p, .{ .path_only = true }) catch continue;
            defer f.close(io);
            const st = f.stat(io) catch continue;
            got += st.size;
        }
        if (got >= total) break;
        const now = Io.Timestamp.now(io, .real);
        const diff_ns = now.toNanoseconds() - start.toNanoseconds();
        const elapsed_s = @as(f64, @floatFromInt(diff_ns)) / std.time.ns_per_s;
        const rate = if (elapsed_s > 0) @as(f64, @floatFromInt(got - last_bytes)) / elapsed_s / 1e6 else 0;
        last_bytes = got;
        const pct: f64 = @as(f64, @floatFromInt(got)) * 100.0 / @as(f64, @floatFromInt(total));
        const filled: usize = @intFromFloat(pct / 4);
        var bar: [26]u8 = undefined;
        for (&bar, 0..) |*b, i| b.* = if (i < filled) '#' else '-';
        var b1: [16]u8 = undefined;
        var b2: [16]u8 = undefined;
        const s1 = fmtBytes(@as(f64, @floatFromInt(got)) / 1e6, &b1);
        const s2 = fmtBytes(rate, &b2);
        const remain_s = if (rate > 0) (@as(f64, @floatFromInt(total - got)) / (rate * 1e6)) else 0;
        if (tty) {
            std.debug.print("\r{d:5.1}% [{s}] {s} @ {s}/s  剩 {d:.0}s   ", .{ pct, bar[0..25], s1, s2, remain_s });
        } else {
            std.debug.print("\r{d:5.1}% [{s}] {s} @ {s}/s  剩 {d:.0}s\n", .{ pct, bar[0..25], s1, s2, remain_s });
        }
    }
    std.debug.print("\n", .{});
}

const Config = struct {
    url: []const u8,
    out: []const u8,
    sha256_hex: ?[]const u8 = null,
    chunk_size: usize = 1 << 20,
    jobs: usize = 8,
    connect_timeout: u32 = 15, // 秒
    idle_timeout: u32 = 15, // 秒，无数据即换镜像
    retries: usize = 3, // 每个分片换镜像重试轮数
    header_lines: [8][]const u8 = .{ "", "", "", "", "", "", "", "" },
    n_headers: usize = 0,
    show_progress: bool = true,
    remote_name: bool = false,
    weak_net: bool = false, // 弱网模式：重试耗尽后把分片拆两半派给不同镜像
    mirrors: [MAX_MIRRORS][]const u8 = .{ "", "", "", "", "", "", "", "" },
    n_mirrors: usize = 0,
};

// 全局共享状态（Group 任务通过它访问，避免每任务建 Client）
const Shared = struct {
    io: Io,
    client: *http.Client,
    a: mem.Allocator,
    cfg: Config,
    parts_dir: []const u8,
    log: *Log, // 带时间戳的串行日志
    queue: *TaskQueue, // 弱网模式拆分的子任务入队处
};
var g_shared: Shared = undefined;
var g_log: Log = .{}; // 全局日志（begin 时记录 t0）
var g_queue: TaskQueue = .{}; // 全局动态任务队列

// ---------- 日志 ----------
const Log = struct {
    t0: Io.Timestamp = undefined, // 下载开始时间（main 里 begin 设置）
    mtx: Io.Mutex = Io.Mutex.init,
    fn begin(self: *Log, io: Io) void {
        self.t0 = Io.Timestamp.now(io, .real);
    }
    // 打印 "[  12.3s] msg"，锁保证多线程串行
    fn printf(self: *Log, io: Io, comptime fmt: []const u8, args: anytype) void {
        self.mtx.lock(io) catch return;
        defer self.mtx.unlock(io);
        const ns = self.t0.untilNow(io, .real).nanoseconds;
        const elapsed_s = @as(f64, @floatFromInt(ns)) / @as(f64, @floatFromInt(std.time.ns_per_s));
        std.debug.print("[{d:6.1}s] " ++ fmt, .{elapsed_s} ++ args);
    }
};

// ---------- 动态任务队列（弱网模式运行中追加子分片） ----------
const TaskQueue = struct {
    mtx: Io.Mutex = Io.Mutex.init,
    items: std.ArrayList(ChunkTask) = .empty,
    a: mem.Allocator = undefined,
    fn push(self: *TaskQueue, io: Io, t: ChunkTask) !void {
        try self.mtx.lock(io);
        defer self.mtx.unlock(io);
        try self.items.append(self.a, t);
    }
    fn pop(self: *TaskQueue, io: Io) ?ChunkTask {
        self.mtx.lock(io) catch return null;
        defer self.mtx.unlock(io);
        if (self.items.items.len == 0) return null;
        return self.items.orderedRemove(0);
    }
    fn len(self: *TaskQueue, io: Io) usize {
        self.mtx.lock(io) catch return 0;
        defer self.mtx.unlock(io);
        return self.items.items.len;
    }
    fn drainAll(self: *TaskQueue, io: Io, out: *std.ArrayList(ChunkTask)) !void {
        try self.mtx.lock(io);
        defer self.mtx.unlock(io);
        for (self.items.items) |t| try out.append(self.a, t);
        self.items.clearRetainingCapacity();
    }
};

// ---------- HTTP ----------
/// 底层 GET Range: 返回状态码 + body。共享 client，不 deinit client。
/// 15s 无数据则 abort（取消池标志或慢镜像卡死时快速失败换镜像）。
fn fetchRange(io: Io, url: []const u8, start: usize, end: usize, cancel: ?*const std.atomic.Value(bool)) FetchError!struct { code: u16, body: []u8 } {
    const a = g_shared.a;
    const uri = std.Uri.parse(url) catch return error.BadUrl;

    var range_buf: [64]u8 = undefined;
    const range_hdr = std.fmt.bufPrint(&range_buf, "bytes={d}-{d}", .{ start, end }) catch return error.BadUrl;

    // 自定义头 + Range 头合并
    var hdr_buf = std.ArrayList(http.Header).empty;
    defer hdr_buf.deinit(a);
    for (g_shared.cfg.header_lines[0..g_shared.cfg.n_headers]) |hline| {
        if (mem.indexOfScalar(u8, hline, ':')) |colon| {
            const name = mem.trim(u8, hline[0..colon], " \t");
            const value = mem.trim(u8, hline[colon + 1 ..], " \t");
            hdr_buf.append(a, .{ .name = name, .value = value }) catch return error.OutOfMemory;
        }
    }
    hdr_buf.append(a, .{ .name = "range", .value = range_hdr }) catch return error.OutOfMemory;

    var req = g_shared.client.request(.GET, uri, .{
        .extra_headers = hdr_buf.items,
        .headers = .{ .user_agent = .{ .override = "ghdl-zig/1.2" } },
    }) catch return error.Transport;
    defer req.deinit();
    req.sendBodiless() catch return error.Transport;

    var redirect_buf: [8 * 1024]u8 = undefined;
    var resp = req.receiveHead(&redirect_buf) catch return error.Transport;
    if (resp.head.status != .partial_content) return error.UnexpectedStatus;

    var body = std.ArrayList(u8).empty;
    errdefer body.deinit(a);
    var last_data = Io.Timestamp.now(io, .real);
    var xfer_buf: [64 * 1024]u8 = undefined;
    const reader = resp.reader(&xfer_buf);
    while (true) {
        // 取消检查：全局取消位或本任务被取消（慢镜像时别的分片可切快镜像）
        if (cancel) |c| {
            if (c.load(.monotonic)) return error.Cancelled;
        }
        if (last_data.untilNow(io, .real).nanoseconds > @as(i96, g_shared.cfg.idle_timeout) * std.time.ns_per_s) return error.Timeout;
        var chunk_buf: [64 * 1024]u8 = undefined;
        const n = reader.readSliceShort(&chunk_buf) catch return error.Transport;
        if (n == 0) break;
        last_data = Io.Timestamp.now(io, .real);
        body.appendSlice(a, chunk_buf[0..n]) catch return error.OutOfMemory;
    }
    return .{ .code = @intFromEnum(resp.head.status), .body = body.toOwnedSlice(a) catch return error.OutOfMemory };
}

// 探测文件总大小: Range 0-0 后解析 Content-Range: bytes 0-0/<size>
// 复用共享 client，避免本地 client 的 CA bundle / 连接池泄漏
fn probeSize(url: []const u8) !usize {
    const uri = try std.Uri.parse(url);

    var req = try g_shared.client.request(.GET, uri, .{
        .extra_headers = &[_]http.Header{
            .{ .name = "range", .value = "bytes=0-0" },
            .{ .name = "user-agent", .value = "ghdl-zig/1.1" },
        },
    });
    defer req.deinit();
    try req.sendBodiless();

    var redirect_buf: [8 * 1024]u8 = undefined;
    const resp = try req.receiveHead(&redirect_buf);
    if (resp.head.status != .partial_content) return error.UnexpectedStatus;

    var it = mem.splitScalar(u8, resp.head.bytes, '\n');
    while (it.next()) |line| {
        const l = mem.trim(u8, line, " \r");
        if (l.len >= 14 and std.ascii.eqlIgnoreCase(l[0..14], "content-range:")) {
            const v = mem.trim(u8, l[14..], " ");
            const slash = mem.indexOfScalar(u8, v, '/') orelse return error.NoSize;
            return std.fmt.parseInt(usize, v[slash + 1 ..], 10) catch return error.NoSize;
        }
    }
    return error.NoSize;
}

// ---------- 下载任务 ----------
/// 单个分片：在工作线程内循环重试，每次失败立刻轮换到健康分最高的镜像。
/// 严格校验 206 + 字节数精确匹配；成功或所有镜像用尽后 return。
fn downloadChunk(io: Io, task_in: ChunkTask) void {
    const a = g_shared.a;
    const cfg = g_shared.cfg;
    const parts_dir = g_shared.parts_dir;
    var task = task_in;
    // 任务结束时减镜像负载计数和 running
    defer {
        if (g_mirror_load) |ml| {
            _ = ml[task.mirror_i].fetchSub(1, .monotonic);
        }
        _ = g_running.fetchSub(1, .monotonic);
    }

    // 从取消池取一个槽位（SimpleMutex 低竞争即可）
    g_pool_mtx.lock();
    var slot: ?usize = null;
    for (0..g_cancel_pool.len) |p| {
        if (!g_cancel_pool[p].load(.monotonic)) {
            g_cancel_pool[p].store(true, .monotonic);
            slot = p;
            break;
        }
    }
    g_pool_mtx.unlock();
    if (slot) |p| {
        task.cancel_pos = p;
        task.cancel = &g_cancel_pool[p];
        g_cancel_pool[p].store(false, .monotonic);
    }
    defer if (task.cancel_pos != std.math.maxInt(usize)) {
        g_cancel_pool[task.cancel_pos].store(false, .monotonic);
    };

    const part_path = if (task.parent_idx != null)
        std.fmt.allocPrint(a, "{s}/part_{d}_{d}", .{ parts_dir, task.parent_idx.?, if (task.sub) |s| s[0] else 0 }) catch return
    else
        std.fmt.allocPrint(a, "{s}/part_{d}", .{ parts_dir, task.idx }) catch return;
    defer a.free(part_path);

    // 断点续传：已有字节数
    var got: usize = 0;
    if (Dir.openFileAbsolute(io, part_path, .{ .path_only = true })) |f| {
        defer f.close(io);
        if (f.stat(io)) |st| {
            got = @intCast(st.size);
        } else |_| {}
    } else |_| {}
    const want = task.end - task.start + 1;
    if (got >= want) return; // 已完成

    var log_buf: [128]u8 = undefined;
    const label = if (task.parent_idx) |pi|
        std.fmt.bufPrint(&log_buf, "{d}.{d}", .{ pi, if (task.sub) |s| s[0] else 0 }) catch "sub"
    else
        std.fmt.bufPrint(&log_buf, "{d}", .{task.idx}) catch "?";

    g_log.printf(io, "开始 chunk{s} [{d}..{d}] 首选 m{d} ({d}B)\n", .{ label, task.start, task.end, task.mirror_i, want - got });

    var tried_bitmap: u32 = 0; // bit i = 1 表示镜像 i 已试过（MAX_MIRRORS=8，u32 足够）
    var first_try = true; // 首次尝试直接用派发时负载均衡分配的镜像，不重选
    var rounds: usize = 0; // 已完成的镜像轮数；每个分片最多重试 n_mirrors 轮
    while (true) {
        if (!first_try) {
            // 重试选镜像：健康分最高的未试镜像；同分轮转打破平局，保证公平遍历所有镜像
            var best_m: usize = task.mirror_i;
            var best_key: i64 = -999999;
            for (0..cfg.n_mirrors) |mi| {
                const tried = (tried_bitmap >> @intCast(mi)) & 1;
                if (tried != 0) continue;
                const score = g_mstats.ok(mi) - @as(i64, g_mstats.err(mi)) * 3;
                const key: i64 = @as(i64, 10000) + score;
                if (key > best_key) {
                    best_key = key;
                    best_m = mi;
                }
            }
            if (best_key == -999999) {
                // 全部试过 -> 新一轮，允许再试；从轮转指针开始找
                const rr = g_mirror_rr.fetchAdd(1, .monotonic);
                best_m = rr % cfg.n_mirrors;
            } else {
                // 未试镜像里可能有多个同分，用轮转指针挑靠后的，避免总选同一个
                var best_m2: usize = best_m;
                var best_key2: i64 = best_key;
                for (0..cfg.n_mirrors) |step| {
                    const mi = (g_mirror_rr.load(.monotonic) + step) % cfg.n_mirrors;
                    if (((tried_bitmap >> @intCast(mi)) & 1) != 0) continue;
                    const score = g_mstats.ok(mi) - @as(i64, g_mstats.err(mi)) * 3;
                    const key: i64 = @as(i64, 10000) + score;
                    if (key >= best_key2) {
                        best_key2 = key;
                        best_m2 = mi;
                    }
                }
                best_m = best_m2;
            }
            g_log.printf(io, "换镜像 chunk{s} m{d} -> m{d}\n", .{ label, task.mirror_i, best_m });
            task.mirror_i = best_m;
        }
        tried_bitmap |= @as(u32, 1) << @intCast(task.mirror_i);
        first_try = false;

        const url = cfg.mirrors[task.mirror_i];
        var retry = false;
        if (fetchRange(io, url, task.start + got, task.end, task.cancel)) |res| {
            defer a.free(res.body);
            const need = want - got;
            if (res.body.len != need) {
                g_log.printf(io, "BAD chunk{s} code={d} body={d}/{d}B m{d} -> 换镜像\n", .{ label, res.code, res.body.len, need, task.mirror_i });
                g_mstats.addErr(task.mirror_i);
                retry = true;
            } else if (Dir.createFileAbsolute(io, part_path, .{ .truncate = true })) |f| {
                defer f.close(io);
                f.writePositionalAll(io, res.body, 0) catch |e| {
                    g_log.printf(io, "BAD chunk{s} 写入失败 {s}\n", .{ label, @errorName(e) });
                    return;
                };
                g_mstats.addOk(task.mirror_i);
                const done = g_done_chunks.fetchAdd(1, .monotonic);
                g_log.printf(io, "完成 chunk{s} via m{d} +{d}B（进度 {d}/{d}）\n", .{ label, task.mirror_i, res.body.len, done + 1, g_total_chunks.load(.monotonic) });
                return;
            } else |e| {
                g_log.printf(io, "BAD chunk{s} 无法创建分片 {s}\n", .{ label, @errorName(e) });
                return;
            }
        } else |err| {
            // 被外部取消（如全局 SIGINT）则不重试直接退出
            if (err == error.Cancelled) return;
            g_log.printf(io, "BAD chunk{s} {s} m{d} -> 换镜像\n", .{ label, @errorName(err), task.mirror_i });
            g_mstats.addErr(task.mirror_i);
            retry = true;
        }

        // 重试上限：每个镜像轮流试，至少把所有镜像各试一遍才算失败。
        // --retries 是"每个镜像"上的尝试次数（默认 3），总上限 = n_mirrors × retries。
        // 轮转规则：bitmap 轮转一轮 = 每个镜像各试一次；一轮结束 bitmap 清零进入下一轮，
        // 避免同一个坏镜像在新轮里被优先重试。
        if (retry) {
            if (task.attempts >= cfg.n_mirrors * cfg.retries) {
                if (trySplit(task)) return; // 弱网模式：拆分派给不同镜像
                g_log.printf(io, "放弃 chunk{s}（{d} 个镜像 × {d} 次全部用尽）\n", .{ label, cfg.n_mirrors, cfg.retries });
                g_chunk_fail.store(1, .monotonic);
                return;
            }
            if (rounds >= cfg.n_mirrors) {
                // 每个镜像已试过一轮 -> 新一轮，bitmap 清零重新轮转
                rounds = 1;
                tried_bitmap = 0;
            } else {
                rounds += 1;
            }
            task.attempts += 1;
            continue;
        }
    }
}

var g_split_count: std.atomic.Value(u32) = std.atomic.Value(u32).init(0);

// 弱网模式：把失败分片对半拆成两个子分片入队（由主循环派发）。
// 返回 true 表示已拆分（父任务使命完成）。
fn trySplit(task: ChunkTask) bool {
    const io = g_shared.io;
    if (!g_shared.cfg.weak_net) return false;
    // 子分片也可以继续拆（递归），只要剩余够大
    const want = task.end - task.start + 1;
    const got = partSize(g_shared.io, g_shared.parts_dir, task.idx, g_shared.a);
    const need = want - got;
    if (need < 65536) return false; // 小于 64KB 不值得再拆
    const half = need / 2;
    const s1 = task.start + got; // 已下载部分跳过
    const s2 = s1 + half;
    var t1 = task;
    t1.idx = 1000000 + task.idx * 2;
    t1.start = s1;
    t1.end = s2 - 1;
    t1.attempts = 0;
    t1.parent_idx = task.idx;
    t1.sub = .{ 0, half };
    t1.mirror_i = (task.mirror_i + 1) % g_shared.cfg.n_mirrors;
    var t2 = task;
    t2.idx = 1000000 + task.idx * 2 + 1;
    t2.start = s2;
    t2.end = task.end;
    t2.attempts = 0;
    t2.parent_idx = task.idx;
    t2.sub = .{ 1, need - half };
    t2.mirror_i = (task.mirror_i + 2) % g_shared.cfg.n_mirrors;
    // 子分片写到独立 part 文件；合并时父分片文件若存在会被子分片覆盖内容（见 merge）
    g_queue.push(g_shared.io, t1) catch return false;
    g_queue.push(g_shared.io, t2) catch return false;
    _ = g_split_count.fetchAdd(1, .monotonic);
    g_log.printf(io, "拆分 chunk{d} -> [{d}..{d}] m{d} + [{d}..{d}] m{d}\n", .{ task.idx, s1, s2 - 1, t1.mirror_i, s2, task.end, t2.mirror_i });
    return true;
}

// ---------- sha256 ----------
fn sha256Hex(io: Io, path: []const u8, a: mem.Allocator) ![]const u8 {
    const file = try Dir.openFileAbsolute(io, path, .{});
    defer file.close(io);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var buf: [65536]u8 = undefined;
    while (true) {
        const slice = [_][]u8{&buf};
        const n = file.readStreaming(io, &slice) catch break;
        if (n == 0) break;
        hash.update(buf[0..n]);
    }
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    const hx = "0123456789abcdef";
    const out = try a.alloc(u8, 64);
    for (digest, 0..) |b, i| {
        out[i * 2] = hx[b >> 4];
        out[i * 2 + 1] = hx[b & 0xf];
    }
    return out;
}

fn partSize(io: Io, parts_dir: []const u8, idx: usize, a: mem.Allocator) usize {
    const p = std.fmt.allocPrint(a, "{s}/part_{d}", .{ parts_dir, idx }) catch return 0;
    defer a.free(p);
    const f = Dir.openFileAbsolute(io, p, .{ .path_only = true }) catch return 0;
    defer f.close(io);
    const st = f.stat(io) catch return 0;
    return @intCast(st.size);
}

// ---------- main ----------
pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const a = init.gpa;

    var config = Config{ .url = "", .out = "" };

    // 先把 argv 收集进切片（Iterator 无 peek）
    var argv_list = std.ArrayList([]const u8).empty;
    defer argv_list.deinit(a);
    // initAllocator 跨平台兼容（Windows/WASI 必须用它，init 会 compileError）
    var it0 = try process.Args.Iterator.initAllocator(init.minimal.args, a);
    defer it0.deinit();
    while (it0.next()) |arg| try argv_list.append(a, arg);

    var i: usize = 1;
    while (i < argv_list.items.len) : (i += 1) {
        const arg0 = argv_list.items[i];
        const next = if (i + 1 < argv_list.items.len) argv_list.items[i + 1] else null;

        // 短参数（curl 兼容）
        if (mem.eql(u8, arg0, "-o") or mem.eql(u8, arg0, "--output")) {
            if (next) |v| { config.out = v; i += 1; } else { printUsage(); process.exit(1); }
        } else if (mem.eql(u8, arg0, "-L") or mem.eql(u8, arg0, "--location")) {
            // 默认就跟随重定向，兼容保留
        } else if (mem.eql(u8, arg0, "-s") or mem.eql(u8, arg0, "--silent")) {
            config.show_progress = false;
        } else if (mem.eql(u8, arg0, "-#") or mem.eql(u8, arg0, "--progress-bar")) {
            config.show_progress = true;
        } else if (mem.eql(u8, arg0, "-J") or mem.eql(u8, arg0, "--remote-header-name")) {
            config.remote_name = true;
        } else if (mem.eql(u8, arg0, "-O") or mem.eql(u8, arg0, "--remote-name")) {
            config.remote_name = true;
        } else if (mem.eql(u8, arg0, "-k")) {
            // 旧版 -k 是分片 MB；为兼容 curl -k 改成 --chunk
            // 这里保持旧行为：-k <MB>
            if (next) |v| {
                const mb = std.fmt.parseInt(usize, v, 10) catch 1;
                config.chunk_size = mb * 1_000_000; i += 1;
            }
        } else if (mem.eql(u8, arg0, "-h") or mem.eql(u8, arg0, "--help")) {
            printUsage();
            process.exit(0);
        } else if (mem.eql(u8, arg0, "--version") or mem.eql(u8, arg0, "-V")) {
            std.debug.print("ghdl 1.3.1 (leak fixes)\n", .{});
            process.exit(0);
        } else if (mem.eql(u8, arg0, "--sha256") and next != null) {
            config.sha256_hex = next.?; i += 1;
        } else if (mem.eql(u8, arg0, "--chunk") and next != null) {
            const mb = std.fmt.parseInt(usize, next.?, 10) catch 1;
            config.chunk_size = mb * 1_000_000; i += 1;
        } else if (mem.eql(u8, arg0, "-j") or mem.eql(u8, arg0, "--parallel")) {
            if (next) |v| config.jobs = std.fmt.parseInt(usize, v, 10) catch 8; i += 1;
        } else if (mem.eql(u8, arg0, "--connect-timeout") and next != null) {
            config.connect_timeout = std.fmt.parseInt(u32, next.?, 10) catch 15; i += 1;
        } else if (mem.eql(u8, arg0, "--idle-timeout") and next != null) {
            config.idle_timeout = std.fmt.parseInt(u32, next.?, 10) catch 15; i += 1;
        } else if (mem.eql(u8, arg0, "--weak-net")) {
            config.weak_net = true;
        } else if (mem.eql(u8, arg0, "--retries") and next != null) {
            config.retries = std.fmt.parseInt(usize, next.?, 10) catch 3; i += 1;
        } else if (mem.eql(u8, arg0, "-H") or mem.eql(u8, arg0, "--header")) {
            if (next) |v| {
                if (config.n_headers < config.header_lines.len) {
                    config.header_lines[config.n_headers] = v;
                    config.n_headers += 1;
                }
                i += 1;
            }
        } else if (mem.eql(u8, arg0, "--mirror") and next != null) {
            if (config.n_mirrors < MAX_MIRRORS) {
                config.mirrors[config.n_mirrors] = next.?;
                config.n_mirrors += 1;
            }
            i += 1;
        } else if (arg0.len > 0 and arg0[0] != '-') {
            // URL（必须以 http:// 或 https:// 开头）
            if (mem.startsWith(u8, arg0, "http://") or mem.startsWith(u8, arg0, "https://")) {
                config.url = arg0;
            } else {
                std.debug.print("无效 URL: {s}（需以 http:// 或 https:// 开头）\n", .{arg0});
                process.exit(1);
            }
        } else {
            std.debug.print("未知参数: {s}（用 -h 查看帮助）\n", .{arg0});
            process.exit(1);
        }
    }
    if (config.url.len == 0) {
        printUsage();
        process.exit(1);
    }

    // 全局状态初始化
    g_mstats.init();
    for (&g_cancel_pool) |*c| c.* = std.atomic.Value(bool).init(false);

    // 共享 Client（探测 + 所有并发任务共用；全程不 deinit）
    var client = http.Client{ .allocator = a, .io = io };

    // 镜像池：手动 --mirror 优先，GitHub release 自动追加代理镜像
    var n_auto_mirrors: usize = 0; // 自动追加的镜像数（结束时需 free）
    if (config.n_mirrors == 0 and config.url.len > 0) {
        if (mem.indexOf(u8, config.url, "github.com") != null and
            mem.indexOf(u8, config.url, "/releases/download/") != null)
        {
            config.mirrors[0] = try std.fmt.allocPrint(a, "https://gh-proxy.com/{s}", .{config.url});
            config.mirrors[1] = try std.fmt.allocPrint(a, "https://ghfast.top/{s}", .{config.url});
            config.mirrors[2] = try std.fmt.allocPrint(a, "https://gh-proxy.net/{s}", .{config.url});
            config.mirrors[3] = try std.fmt.allocPrint(a, "https://cdn.gh-proxy.com/{s}", .{config.url});
            config.mirrors[4] = config.url;
            config.n_mirrors = 5;
            n_auto_mirrors = 4; // 结束时需 free（mirrors[4] 是 config.url，不拥有）
        } else {
            config.mirrors[0] = config.url;
            config.n_mirrors = 1;
        }
    }

    // 输出路径与分片目录（-O/-J 用 URL 文件名；-o 指定；否则默认 attachments/）
    var out_path: []const u8 = config.out;
    if (out_path.len == 0) {
        var base = std.fs.path.basename(config.url);
        // 去掉 query/fragment
        if (mem.indexOfScalar(u8, base, '?')) |q| base = base[0..q];
        if (mem.indexOfScalar(u8, base, '#')) |h| base = base[0..h];
        if (base.len == 0) base = "download";
        out_path = try std.fmt.allocPrint(a, "/var/minis/attachments/{s}", .{base});
    }
    const parts_dir = try std.fmt.allocPrint(a, "{s}.parts", .{out_path});
    Dir.createDirPath(.cwd(), io, parts_dir) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => return err,
    };

    // 设置全局共享状态（fetchRange / downloadChunk 依赖）
    g_shared = .{ .io = io, .client = &client, .a = a, .cfg = config, .parts_dir = parts_dir, .log = &g_log, .queue = &g_queue };

    // 探测大小（用共享 client，单发安全）
    var size: usize = 0;
    for (config.mirrors[0..config.n_mirrors]) |m| {
        size = probeSize(m) catch |err| blk: {
            std.debug.print("probe {s}: {s}\n", .{ m, @errorName(err) });
            break :blk 0;
        };
        if (size > 0) break;
    }
    if (size == 0) {
        std.debug.print("ERROR: 无法获取文件大小（所有源不可达）\n", .{});
        process.exit(1);
    }

    const n_chunks = (size + config.chunk_size - 1) / config.chunk_size;
    std.debug.print("size={d} chunks={d} mirrors={d} out={s}\n", .{ size, n_chunks, config.n_mirrors, out_path });
    // g_log.begin(io) 已在下方任务队列初始化处调用

    // 任务队列（弱网模式会动态追加子分片）
    g_queue = .{ .a = a };
    g_total_chunks.store(n_chunks, .monotonic);
    g_done_chunks.store(0, .monotonic);
    g_log.begin(io);
    for (0..n_chunks) |idx| {
        const got = partSize(io, parts_dir, idx, a);
        const want = @min(config.chunk_size, size - idx * config.chunk_size);
        if (got < want) {
            const base = idx * config.chunk_size;
            // 重跑时若已有子分片文件，按其区间入队；否则整分片入队
            var enqueued_sub = false;
            for (0..2) |s| {
                const sp = std.fmt.allocPrint(a, "{s}/part_{d}_{d}", .{ parts_dir, idx, s }) catch continue;
                defer a.free(sp);
                const f = Dir.openFileAbsolute(io, sp, .{ .path_only = true }) catch continue;
                defer f.close(io);
                const st = f.stat(io) catch continue;
                const sub_size: usize = @intCast(st.size);
                // 子分片区间：s=0 从 base 起 half；s=1 从 base+half 起（与 trySplit 一致）
                const half = want / 2;
                const s_start = if (s == 0) base else base + half;
                const s_end = if (s == 0) base + half - 1 else base + want - 1;
                if (sub_size < s_end - s_start + 1) {
                    enqueued_sub = true;
                    try g_queue.push(io, .{
                        .idx = 1000000 + idx * 2 + s,
                        .start = s_start,
                        .end = s_end,
                        .mirror_i = (idx + s + 1) % config.n_mirrors,
                        .parent_idx = idx,
                        .sub = .{ s, if (s == 0) half else want - half },
                    });
                }
            }
            if (!enqueued_sub) {
                try g_queue.push(io, .{
                    .idx = idx,
                    .start = base,
                    .end = base + want - 1,
                    .mirror_i = idx % config.n_mirrors,
                });
            }
        }
    }
    const pending_count = g_queue.len(io);
    std.debug.print("  pending: {d} chunks\n", .{pending_count});

    // 启动进度线程（用 Io.async 而非 Group，避免双重 await 冲突）
    if (pending_count > 0 and config.show_progress) {
        g_total = size;
        g_done.store(false, .monotonic);
        g_chunk_fail.store(0, .monotonic);
        g_prog_fut = io.async(progressThread, .{io});
    } else {
        g_done.store(true, .monotonic);
        g_chunk_fail.store(0, .monotonic);
    }

    // 动态调度循环：worker 从队列取任务；队列空且无运行中任务时退出。
    // 弱网模式拆分出的子任务运行中追加进队列，total_chunks 随拆分增长。
    var g = Io.Group.init;
    var mirror_load: [MAX_MIRRORS]std.atomic.Value(u32) = undefined;
    for (&mirror_load) |*ml| ml.* = std.atomic.Value(u32).init(0);
    g_mirror_load = &mirror_load;

    while (true) {
        // 有空位就补位派发
        while (g_running.load(.monotonic) < config.jobs) {
            const task = g_queue.pop(io) orelse break;
            // 负载均衡：选活跃任务最少且健康分高的镜像（子任务保留已分配的镜像）
            var task2 = task;
            if (task2.sub == null) {
                var best_m: usize = task2.mirror_i;
                var best_key: i64 = std.math.maxInt(i64);
                for (0..config.n_mirrors) |mi| {
                    const load = mirror_load[mi].load(.monotonic);
                    const score = g_mstats.err(mi) * 100 + g_mstats.ok(mi) * 10;
                    const key = @as(i64, load) * 1000 + score;
                    if (key < best_key) {
                        best_key = key;
                        best_m = mi;
                    }
                }
                task2.mirror_i = best_m;
            }
            _ = mirror_load[task2.mirror_i].fetchAdd(1, .monotonic);
            _ = g_running.fetchAdd(1, .monotonic);
            g.async(io, downloadChunk, .{ io, task2 });
        }
        // 进度线程结束判定：完成数达到当前总任务数（拆分会增长 g_total_chunks）
        g_done.store(g_done_chunks.load(.monotonic) >= g_total_chunks.load(.monotonic), .monotonic);
        // 队列空 && 没有运行中的任务 -> 全部结束
        if (g_queue.len(io) == 0 and g_running.load(.monotonic) == 0) break;
        io.sleep(.fromNanoseconds(20 * std.time.ns_per_ms), .real) catch break;
    }
    g.await(io) catch {};
    g_done.store(true, .monotonic);
    if (g_prog_fut) |*f| _ = f.await(io);

    // 分片重试耗尽：直接报错退出，不进入合并（分片已落盘，重跑可断点续传）
    if (g_chunk_fail.load(.monotonic) != 0) {
        std.debug.print("ERROR: 存在重试耗尽的分片，退出。重跑可从断点继续。\n", .{});
        process.exit(1);
    }

    // 缺失分片检查：父分片文件存在，或其两个子分片文件都存在
    var missing: usize = 0;
    for (0..n_chunks) |idx| {
        const p = std.fmt.allocPrint(a, "{s}/part_{d}", .{ parts_dir, idx }) catch continue;
        defer a.free(p);
        const has_parent = blk: {
            const f = Dir.openFileAbsolute(io, p, .{ .path_only = true }) catch break :blk false;
            defer f.close(io);
            break :blk true;
        };
        if (has_parent) continue;
        var ok = true;
        for (0..2) |s| {
            const sp = std.fmt.allocPrint(a, "{s}/part_{d}_{d}", .{ parts_dir, idx, s }) catch continue;
            defer a.free(sp);
            const f = Dir.openFileAbsolute(io, sp, .{ .path_only = true }) catch {
                ok = false;
                break;
            };
            f.close(io);
        }
        if (!ok) missing += 1;
    }
    if (missing > 0) {
        std.debug.print("ERROR: {d} 个分片缺失，重跑可从断点继续。\n", .{missing});
        process.exit(1);
    }

    // 合并
    var final_size: usize = 0;
    {
        const out_f = try Dir.createFileAbsolute(io, out_path, .{});
        defer out_f.close(io);
        var wbuf: [65536]u8 = undefined;
        var w = out_f.writer(io, &wbuf);
        // 把分片文件内容按字节流写入 writer
        const writePart = struct {
            fn run(io2: Io, w2: anytype, path: []const u8, total: *usize) !void {
                const f = try Dir.openFileAbsolute(io2, path, .{});
                defer f.close(io2);
                var rbuf: [65536]u8 = undefined;
                while (true) {
                    const slice = [_][]u8{&rbuf};
                    const n = f.readStreaming(io2, &slice) catch break;
                    if (n == 0) break;
                    const wslice = [_][]const u8{rbuf[0..n]};
                    _ = w2.interface.writeVec(&wslice) catch break;
                    total.* += n;
                }
            }
        }.run;
        for (0..n_chunks) |idx| {
            const want = @min(config.chunk_size, size - idx * config.chunk_size);
            const p = std.fmt.allocPrint(a, "{s}/part_{d}", .{ parts_dir, idx }) catch continue;
            defer a.free(p);
            const f = Dir.openFileAbsolute(io, p, .{ .path_only = true }) catch null;
            if (f) |file| {
                defer file.close(io);
                try writePart(io, &w, p, &final_size);
            } else {
                // 无父文件：拼接子分片 part_{idx}_{0|1}，覆盖 [idx*chunk, idx*chunk+want)
                for (0..2) |s| {
                    const sp = std.fmt.allocPrint(a, "{s}/part_{d}_{d}", .{ parts_dir, idx, s }) catch continue;
                    defer a.free(sp);
                    const sf = Dir.openFileAbsolute(io, sp, .{ .path_only = true }) catch {
                        std.debug.print("ERROR: 分片 {d} 子分片 {d} 缺失\n", .{ idx, s });
                        process.exit(1);
                    };
                    defer sf.close(io);
                    const st = try sf.stat(io);
                    // 校验子分片区间不重叠且落在父区间内（简单起见按顺序拼接并核总量）
                    _ = st;
                    try writePart(io, &w, sp, &final_size);
                }
            }
            _ = want;
        }
        w.end() catch {};
    }
    if (final_size != size) {
        std.debug.print("ERROR: 合并后 {d} != {d}\n", .{ final_size, size });
        process.exit(1);
    }

    // sha256 校验
    if (config.sha256_hex) |want| {
        const got = try sha256Hex(io, out_path, a);
        defer a.free(got);
        if (!mem.eql(u8, got, want)) {
            std.debug.print("ERROR: sha256 不匹配\n  got  {s}\n  want {s}\n", .{ got, want });
            process.exit(1);
        }
        std.debug.print("sha256: OK\n", .{});
    }

    // 收尾清理：释放全部堆分配（SafeAllocator 退出时检查泄漏）
    g_queue.items.deinit(a);
    a.free(parts_dir);
    if (out_path.ptr != config.out.ptr) a.free(out_path);
    for (0..n_auto_mirrors) |k| a.free(config.mirrors[k]);

    // 清理：所有请求已结束，此时 deinit client 是安全的
    client.deinit();
    Dir.deleteTree(.cwd(), io, parts_dir) catch {};
    std.debug.print("DONE: {s} ({d} bytes)\n", .{ out_path, final_size });
}