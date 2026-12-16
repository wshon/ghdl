# ghdl — 多镜像并行分片下载器

用 Zig 0.17 编写的快速、可断点续传的并行文件下载器，专为弱网环境和 GitHub Releases 优化。

## 特性

- **多镜像并行下载**：自动故障转移，失败立刻轮换镜像
- **GitHub Release 自动加速**：`github.com/*/releases/download/*` URL 自动追加 gh-proxy 等 4 个代理镜像
- **Range 分片下载**：断点续传，中断后重跑自动补齐
- **严格校验**：只接受 HTTP 206 + 字节数精确匹配；403/404/重定向页面一律拒绝
- **弱网递归拆分**（`--weak-net`）：重试耗尽后把分片对半拆给不同镜像，下限 64KB
- **实时进度条**：百分比 / 速率 / 剩余时间（300ms 刷新）
- **SHA256 校验**（可选）：`--sha256 <hash>`
- **curl 兼容参数**：`-o/-O/-J/-L/-s/-#/-H/-k/--connect-timeout/--idle-timeout/--retries/--mirror/-j/--chunk`
- **零泄漏**：退出时 SafeAllocator 检查 0 泄漏

## 构建

```bash
zig build                    # 本机编译，产物在 zig-out/bin/ghdl
zig build -Drelease -Dtarget=x86_64-linux-musl   # 交叉编译
```

打 `v*` tag 推送会触发 GitHub Actions 自动构建 6 个平台并挂载到 Release（linux x86_64/aarch64 × musl/gnu + macOS x86_64/arm64）。

## 快速开始

```bash
# 从 Release 下载对应平台的二进制后：
./ghdl "https://github.com/tiann/iDroid/releases/download/v0.9/iDroid-v0.9.apk"

# 弱网模式
./scripts/ghdl --weak-net "https://example.com/big-file.iso"

# 带 SHA256 校验
./scripts/ghdl "https://example.com/file.zip" --sha256 <hash>
```

## Shell 轻量版

`scripts/ghdl.sh` 是纯 shell 实现，无依赖，适合没有二进制的场景（功能子集）。

## 许可证

MIT