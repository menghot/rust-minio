# CLAUDE.md

这是基于 Rust 的高性能、类 MinIO 对象存储系统 的详细设计
Rust 高性能对象存储系统设计方案 (类 MinIO)

1. 核心设计原则去中心化 (Decentralized)：

不依赖中心化元数据索引数据库，通过对象名哈希（Deterministic Hashing）计算存储位置，消除性能瓶颈。
自包含性 (Self-Contained)：元数据（xl.meta）与分片数据共存。即使索引损坏，也可通过扫描磁盘重建集群状态。
零拷贝 (Zero-Copy)：利用 Bytes 引用计数和 io_uring 技术，确保数据在网卡、内存与磁盘间传输时减少 CPU 拷贝。
故障域隔离 (Failure Domain Awareness)：强制将同一对象的不同分片分配在不同物理节点，确保“整机掉线”级的高可用性。

2. 系统架构要点Protocol 层，提供完全兼容 S3 的 RESTful API 以及 MinIO Admin API。

Object 层 (大脑)：处理纠删码（EC）逻辑、流水线调度、多池（Multi-Pool）路由及写入法定人数（Quorum）判定。
Storage 层 (基石)：抽象 StorageApi，通过 tokio-uring 提供本地磁盘 IO，或通过自定义 RPC 提供远程节点访问。
数据布局：采用 XL 存储格式。对象被切分为 \(K\) 数据分片 + \(M\) 校验分片。

3. 核心技术特色多池化扩容 (Server Pools)：扩容时以独立“池”为单位加入集群。新旧池哈希空间隔离，扩容无需数据迁移。

排他性节点分配算法：基于 hash(obj_name) 定位起始磁盘。自动跳过已选中机器的其余磁盘，确保一个对象的 \(K+M\) 个分片分布在 \(K+M\) 台不同的物理机上。
流水线化 IO (Pipelining)：将“网络接收、EC 编码、磁盘分发”拆分为异步流水线，使硬件（CPU、网卡、磁盘）始终处于满载状态。

4. 性能与高可用亮点异步 EC 计算 (Rayon + SIMD)：将计算密集型任务卸载至 Rayon 线程池，避免阻塞 Tokio 异步运行时。

调用 Intel ISA-L (AVX-512/AVX2) 指令集加速纠删码运算，性能提升 10 倍以上。
Quorum 写入控制器：掩盖长尾延迟：在 \(K+M\) 个分片写入中，只要最快的 \(K+1\) 个节点返回成功，即向客户端响应 200 OK。
极端 IO 优化：在 Linux 环境下支持 O_DIRECT 模式，绕过内核 Page Cache。使用 裸 TCP + Bincode + LengthDelimitedCodec 实现极简内部通信协议，性能优于 gRPC。

5. 开发过程回顾
阶段一：协议接入 —— Axum 搭建 S3 基础框架。
阶段二：计算加速 —— 封装 AsyncEcEncoder，实现基于 Rayon 的异步纠删码计算。
阶段三：分布式架构 —— 实现排他性分配算法与多池路由逻辑。
阶段四：性能突击 —— 引入 tokio-util 编解码器与 FuturesUnordered 驱动的 Quorum 控制器。
阶段五：云原生适配 —— 参数化配置支持 K8S 动态部署，支持从单机到 11 节点（8+3）的灵活测试。