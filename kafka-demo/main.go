package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type GPUMetric struct {
	NodeName       string  `json:"node_name"`
	GPUIndex       int     `json:"gpu_index"`
	GPUModel       string  `json:"gpu_model"`
	UtilizationGPU float64 `json:"utilization_gpu"`
	MemoryUsed     int64   `json:"memory_used_mb"`
	MemoryTotal    int64   `json:"memory_total_mb"`
	Temperature    float64 `json:"temperature"`
	Timestamp      int64   `json:"timestamp"`
}

const (
	broker       = "gpu-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092"
	topicMetrics = "gpu-metrics"
)

// ============================================================
// 指标 Producer：每 10 秒发送模拟 GPU 指标到 gpu-metrics
// ============================================================

func runProducer(ctx context.Context) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.DefaultProduceTopic(topicMetrics),
	)
	if err != nil {
		fmt.Printf("创建 Producer 失败: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	fmt.Println("Metric Producer 启动，每 10 秒发送一条 GPU 指标到 gpu-metrics...")

	nodes := []string{"node-1", "node-2", "node-3"}
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			fmt.Println("Metric Producer 收到退出信号，正在 flush...")
			if err := client.Flush(context.Background()); err != nil {
				fmt.Printf("Flush 失败: %v\n", err)
			}
			fmt.Println("Metric Producer 已退出")
			return

		case <-ticker.C:
			node := nodes[rand.Intn(len(nodes))]
			metric := GPUMetric{
				NodeName:       node,
				GPUIndex:       rand.Intn(8),
				GPUModel:       "NVIDIA A100",
				UtilizationGPU: float64(rand.Intn(100)),
				MemoryUsed:     int64(rand.Intn(40000)),
				MemoryTotal:    40960,
				Temperature:    float64(50 + rand.Intn(40)),
				Timestamp:      time.Now().Unix(),
			}

			value, err := json.Marshal(metric)
			if err != nil {
				fmt.Printf("JSON 序列化失败: %v\n", err)
				continue
			}

			record := &kgo.Record{
				Key:   []byte(node),
				Value: value,
			}

			produceCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			client.Produce(produceCtx, record, func(r *kgo.Record, err error) {
				cancel()
				if err != nil {
					fmt.Printf("[gpu-metrics] 发送失败: %v\n", err)
					return
				}
				fmt.Printf("[gpu-metrics] 发送成功 → P:%d Offset:%d Key:%s\n",
					r.Partition, r.Offset, string(r.Key))
			})
		}
	}
}

// ============================================================
// 指标 Consumer：消费 gpu-metrics
// ============================================================

func runConsumer(ctx context.Context) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumeTopics(topicMetrics),
		kgo.ConsumerGroup("gpu-monitor-group"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		fmt.Printf("创建 Consumer 失败: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	fmt.Println("Metric Consumer 启动，等待 gpu-metrics 消息...")

	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			fmt.Println("Metric Consumer 收到退出信号，正在提交 offset...")
			client.CommitUncommittedOffsets(context.Background())
			fmt.Println("Metric Consumer 已退出")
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
			var metric GPUMetric
			if err := json.Unmarshal(record.Value, &metric); err != nil {
				fmt.Printf("JSON 反序列化失败: %v\n", err)
				return
			}
			fmt.Printf("[指标] P:%d Offset:%d | %s GPU%d 利用率:%.0f%% 温度:%.0f°C\n",
				record.Partition, record.Offset,
				metric.NodeName, metric.GPUIndex, metric.UtilizationGPU, metric.Temperature)

			if metric.UtilizationGPU < 10 {
				fmt.Printf("  ⚠ 警告: %s GPU%d 利用率过低 (%.1f%%)\n",
					metric.NodeName, metric.GPUIndex, metric.UtilizationGPU)
			}
		})
	}
}

// ============================================================
// Main
// ============================================================

func main() {
	if len(os.Args) < 2 {
		fmt.Println("用法: kafka-demo <命令>")
		fmt.Println("  producer        发送 GPU 指标到 gpu-metrics")
		fmt.Println("  consumer        消费 gpu-metrics")
		fmt.Println("  event-producer  发送随机事件到 gpu-events")
		fmt.Println("  event-consumer  消费 gpu-events")
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	switch os.Args[1] {
	case "producer":
		runProducer(ctx)
	case "consumer":
		runConsumer(ctx)
	case "event-producer":
		runEventProducer(ctx)
	case "event-consumer":
		runEventConsumer(ctx)
	default:
		fmt.Printf("未知命令: %s\n", os.Args[1])
		os.Exit(1)
	}
}
