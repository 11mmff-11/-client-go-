# client-go-demo

基于 client-go 的 Kubernetes 集群自动化控制器与资源采集工具集。

涵盖 client-go 核心机制（Informer、Lister、WorkQueue）的渐进式实践，以及 Kafka 事件流处理。

## 项目结构

```
.
├── basic-client/                   # 基础 client-go API 调用
├── informer-demo/
│   ├── 01_basic_informer/          # Informer 事件监听（Node Add/Update/Delete）
│   ├── 02_lister_cache/            # Lister 缓存定时读取节点状态
│   └── 03_gpu_collector/           # GPU 资源采集器（capacity/allocatable/allocated）
├── configmap-controller/           # ConfigMap 变更 → Deployment 镜像滚动更新
├── pod-label-controller/           # Pod 创建自动打标签
├── context-demo/                   # Context timeout/cancel 实验
├── kafka-demo/                     # Kafka GPU 指标 + 事件流处理（独立 module）
└── kafka-cluster.yaml              # Strimzi KRaft 模式 Kafka 集群配置
```

## 模块说明

### basic-client

最基础的 client-go 用法：通过 kubeconfig 连接集群，使用 Clientset 查询 Namespace、Pod、Deployment，以及创建资源。

```bash
go run ./basic-client/
```

### informer-demo

Informer 机制的三个渐进式 Demo：

| 目录 | 功能 | 核心 API |
|------|------|----------|
| `01_basic_informer` | 监听 Node 事件（Add/Update/Delete），打印回调信息 | `SharedInformerFactory` + `AddEventHandler` |
| `02_lister_cache` | 每 30 秒从 Lister 缓存读取所有节点的 Ready 状态 | `NodeLister.List()` |
| `03_gpu_collector` | 定时采集集群 GPU 资源（capacity / allocatable / allocated） | `NodeLister` + `PodLister` |

```bash
go run ./informer-demo/01_basic_informer/
go run ./informer-demo/02_lister_cache/
go run ./informer-demo/03_gpu_collector/
```

### configmap-controller

基于 WorkQueue + Informer 的自定义控制器。监听 `demo-app` Namespace 下 ConfigMap 的 `image` 字段变化，自动触发关联 Deployment 的镜像滚动更新。

核心流程：
1. Informer 监听 ConfigMap UpdateEvent
2. 对比 `image` 字段是否变化，变了才入队
3. Worker 从队列取 key，通过 Lister 读缓存获取最新 ConfigMap
4. 幂等性校验（Deployment 当前镜像是否已一致）
5. Strategic Merge Patch 更新 Deployment 镜像

```bash
go run ./configmap-controller/
```

### pod-label-controller

基于 WorkQueue + Informer 的 Pod 自动打标签控制器。监听 `demo-app` Namespace 下 Pod 创建事件，自动为新 Pod 添加 `app=argo-test` 标签。

```bash
go run ./pod-label-controller/
```

### context-demo

三组对比实验，演示 Go Context 在网络编程中的作用：

| 实验 | 场景 | 效果 |
|------|------|------|
| `no-context` | 无超时控制，连接无响应服务 | 程序永久阻塞 |
| `timeout` | `context.WithTimeout` 3 秒超时 | 超时自动退出 |
| `cancel` | `context.WithCancel` 手动取消 | 优雅关闭后台协程 |

```bash
go run ./context-demo/ timeout
go run ./context-demo/ cancel
```

### kafka-demo

基于 franz-go 的 Kafka 生产/消费模块（独立 go module），包含：

- **GPU 指标流**：模拟 GPU 指标（温度、利用率、显存）发送到 `gpu-metrics` Topic
- **集群事件流**：6 类事件（PodScheduled / PodEvicted / GPUError / NodeDrain / GPUMigration / PodFailed）发送到 `gpu-events` Topic，Consumer 按类型分发处理

```bash
cd kafka-demo
go run . producer         # GPU 指标生产者
go run . consumer         # GPU 指标消费者
go run . event-producer   # 集群事件生产者
go run . event-consumer   # 集群事件消费者
```

## 技术栈

- Go 1.26
- client-go v0.36.1（Informer / Lister / WorkQueue）
- franz-go（Kafka 客户端）
- Strimzi（Kafka on K8s，KRaft 模式）

## 前置条件

- 可用的 Kubernetes 集群（kubeconfig 配置在 `~/.kube/config`）
- GPU 节点需要 NVIDIA Device Plugin（`03_gpu_collector` 采集 `nvidia.com/gpu` 资源）
- Kafka 模块需要部署 Strimzi Kafka 集群（参考 `kafka-cluster.yaml`）
