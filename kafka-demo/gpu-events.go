package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// 事件类型枚举
type EventType string

const (
	EventPodScheduled EventType = "PodScheduled" // 新 Pod 调度到 GPU 节点
	EventPodEvicted   EventType = "PodEvicted"   // Pod 被驱逐
	EventGPUError     EventType = "GPUError"     // GPU 硬件错误
	EventNodeDrain    EventType = "NodeDrain"    // 节点进入维护
	EventGPUMigration EventType = "GPUMigration" // GPU 实例迁移
	EventPodFailed    EventType = "PodFailed"    // 任务异常退出
)

// 事件信封（所有事件共用）
type GPUEvent struct {
	Type      EventType       `json:"type"`
	NodeName  string          `json:"node_name"`
	Timestamp int64           `json:"timestamp"`
	Payload   json.RawMessage `json:"payload"`
}

// ============================================================
// 各事件 Payload
// ============================================================

// PodScheduled：新的 GPU 任务被调度到节点
type PodScheduledPayload struct {
	PodName   string `json:"pod_name"`
	Namespace string `json:"namespace"`
	GPUCount  int    `json:"gpu_count"`  // 请求了几张卡
	GPUModel  string `json:"gpu_model"`  // 调度到什么型号的卡
	Scheduler string `json:"scheduler"`  // 谁调度的（default-scheduler / custom）
}

// PodEvicted：Pod 被驱逐
type PodEvictedPayload struct {
	PodName   string `json:"pod_name"`
	Namespace string `json:"namespace"`
	Reason    string `json:"reason"`  // NodeDrain / Preempted / ResourcePressure
	Message   string `json:"message"` // K8s 给的详细信息
}

// GPUError：GPU 硬件错误
type GPUErrorPayload struct {
	GPUIndex  int    `json:"gpu_index"`
	GPUModel  string `json:"gpu_model"`
	ErrorType string `json:"error_type"` // ECC / XID / Thermal
	XidCode   int    `json:"xid_code"`   // NVIDIA XID 错误码（0 表示非 XID 错误）
	Message   string `json:"message"`
}

// NodeDrain：节点进入维护模式
type NodeDrainPayload struct {
	Reason       string `json:"reason"`        // hardware_maintenance / os_upgrade / k8s_upgrade
	Operator     string `json:"operator"`      // 谁执行的（你的名字或系统自动）
	AffectedPods int    `json:"affected_pods"` // 这个节点上有多少 Pod 会被驱逐
}

// GPUMigration：GPU 实例从 A 节点迁移到 B 节点
type GPUMigrationPayload struct {
	PodName    string `json:"pod_name"`
	Namespace  string `json:"namespace"`
	FromNode   string `json:"from_node"`
	ToNode     string `json:"to_node"`
	GPUCount   int    `json:"gpu_count"`
	Reason     string `json:"reason"` // load_balance / node_drain / manual
	Operator   string `json:"operator"`
}

// PodFailed：任务异常退出
type PodFailedPayload struct {
	PodName   string `json:"pod_name"`
	Namespace string `json:"namespace"`
	ExitCode  int    `json:"exit_code"`
	Reason    string `json:"reason"`  // OOMKilled / Error / DeadlineExceeded
	Message   string `json:"message"` // 容器的终止信息
}

// ============================================================
// 模拟生成随机事件
// ============================================================

var nodes = []string{"node-1", "node-2", "node-3"}

func randomEvent() (string, GPUEvent) {
	node := nodes[rand.Intn(len(nodes))]
	now := time.Now().Unix()

	types := []EventType{
		EventPodScheduled, EventPodEvicted, EventGPUError,
		EventNodeDrain, EventGPUMigration, EventPodFailed,
	}
	eventType := types[rand.Intn(len(types))]

	var payload []byte

	switch eventType {
	case EventPodScheduled:
		payload, _ = json.Marshal(PodScheduledPayload{
			PodName:   fmt.Sprintf("training-job-%d", rand.Intn(1000)),
			Namespace: "ai-platform",
			GPUCount:  rand.Intn(4) + 1,
			GPUModel:  "NVIDIA A100",
			Scheduler: "default-scheduler",
		})
	case EventPodEvicted:
		reasons := []string{"NodeDrain", "Preempted", "ResourcePressure"}
		payload, _ = json.Marshal(PodEvictedPayload{
			PodName:   fmt.Sprintf("training-job-%d", rand.Intn(1000)),
			Namespace: "ai-platform",
			Reason:    reasons[rand.Intn(len(reasons))],
			Message:   "The node was low on resource: memory.",
		})
	case EventGPUError:
		errorTypes := []string{"ECC", "XID", "Thermal"}
		payload, _ = json.Marshal(GPUErrorPayload{
			GPUIndex:  rand.Intn(8),
			GPUModel:  "NVIDIA A100",
			ErrorType: errorTypes[rand.Intn(len(errorTypes))],
			XidCode:   48,
			Message:   "Double bit ECC error detected",
		})
	case EventNodeDrain:
		reasons := []string{"hardware_maintenance", "os_upgrade", "k8s_upgrade"}
		payload, _ = json.Marshal(NodeDrainPayload{
			Reason:       reasons[rand.Intn(len(reasons))],
			Operator:     "mengfan",
			AffectedPods: rand.Intn(10) + 1,
		})
	case EventGPUMigration:
		from := nodes[rand.Intn(len(nodes))]
		to := nodes[rand.Intn(len(nodes))]
		for to == from {
			to = nodes[rand.Intn(len(nodes))]
		}
		payload, _ = json.Marshal(GPUMigrationPayload{
			PodName:   fmt.Sprintf("inference-svc-%d", rand.Intn(100)),
			Namespace: "ai-platform",
			FromNode:  from,
			ToNode:    to,
			GPUCount:  rand.Intn(2) + 1,
			Reason:    "load_balance",
			Operator:  "mengfan",
		})
	case EventPodFailed:
		reasons := []string{"OOMKilled", "Error", "DeadlineExceeded"}
		payload, _ = json.Marshal(PodFailedPayload{
			PodName:   fmt.Sprintf("training-job-%d", rand.Intn(1000)),
			Namespace: "ai-platform",
			ExitCode:  137,
			Reason:    reasons[rand.Intn(len(reasons))],
			Message:   "Container killed due to OOM",
		})
	}

	return node, GPUEvent{
		Type:      eventType,
		NodeName:  node,
		Timestamp: now,
		Payload:   payload,
	}
}

// ============================================================
// 事件 Producer：每 30 秒发送一个随机事件到 gpu-events
// ============================================================

func runEventProducer(ctx context.Context) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
	)
	if err != nil {
		fmt.Printf("创建 Event Producer 失败: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	fmt.Println("Event Producer 启动，每 30 秒发送一个随机事件到 gpu-events...")

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			fmt.Println("Event Producer 收到退出信号，正在 flush...")
			client.Flush(context.Background())
			fmt.Println("Event Producer 已退出")
			return

		case <-ticker.C:
			node, event := randomEvent()
			value, _ := json.Marshal(event)

			record := &kgo.Record{
				Topic: "gpu-events",
				Key:   []byte(node),
				Value: value,
			}

			produceCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			client.Produce(produceCtx, record, func(r *kgo.Record, err error) {
				cancel()
				if err != nil {
					fmt.Printf("[gpu-events] 发送失败: %v\n", err)
					return
				}
				fmt.Printf("[gpu-events] 发送成功 → P:%d Offset:%d Type:%s Node:%s\n",
					r.Partition, r.Offset, event.Type, node)
			})
		}
	}
}

// ============================================================
// 事件 Consumer：消费 gpu-events 并按类型处理
// ============================================================

func runEventConsumer(ctx context.Context) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumeTopics("gpu-events"),
		kgo.ConsumerGroup("gpu-event-group"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		fmt.Printf("创建 Event Consumer 失败: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	fmt.Println("Event Consumer 启动，等待 gpu-events 消息...")

	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			fmt.Println("Event Consumer 收到退出信号，正在提交 offset...")
			client.CommitUncommittedOffsets(context.Background())
			fmt.Println("Event Consumer 已退出")
			return
		}

		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				fmt.Printf("消费错误: topic=%s partition=%d err=%v\n",
					e.Topic, e.Partition, e.Err)
			}
			continue
		}

		fetches.EachRecord(func(record *kgo.Record) {
			var event GPUEvent
			if err := json.Unmarshal(record.Value, &event); err != nil {
				fmt.Printf("事件解析失败: %v\n", err)
				return
			}

			fmt.Printf("[事件] P:%d Offset:%d | %s %s → ", record.Partition, record.Offset, event.NodeName, event.Type)

			switch event.Type {
			case EventPodScheduled:
				var p PodScheduledPayload
				json.Unmarshal(event.Payload, &p)
				fmt.Printf("%s 请求 %d 张 %s\n", p.PodName, p.GPUCount, p.GPUModel)
			case EventPodEvicted:
				var p PodEvictedPayload
				json.Unmarshal(event.Payload, &p)
				fmt.Printf("%s 被驱逐，原因: %s\n", p.PodName, p.Reason)
			case EventGPUError:
				var p GPUErrorPayload
				json.Unmarshal(event.Payload, &p)
				fmt.Printf("GPU%d %s错误 (XID:%d)\n", p.GPUIndex, p.ErrorType, p.XidCode)
			case EventNodeDrain:
				var p NodeDrainPayload
				json.Unmarshal(event.Payload, &p)
				fmt.Printf("维护: %s, 操作人: %s, 影响 %d 个Pod\n", p.Reason, p.Operator, p.AffectedPods)
			case EventGPUMigration:
				var p GPUMigrationPayload
				json.Unmarshal(event.Payload, &p)
				fmt.Printf("%s 从 %s → %s (%d张卡)\n", p.PodName, p.FromNode, p.ToNode, p.GPUCount)
			case EventPodFailed:
				var p PodFailedPayload
				json.Unmarshal(event.Payload, &p)
				fmt.Printf("%s 退出码:%d 原因: %s\n", p.PodName, p.ExitCode, p.Reason)
			}
		})
	}
}
