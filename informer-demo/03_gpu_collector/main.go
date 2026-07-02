// 示例3: GPU 节点状态采集器（接近实际任务）
// 目标: Informer 监听事件 + Lister 定时读缓存 + 计算 GPU allocated
// 这就是你计划里"用 client-go 写一个 GPU 节点状态采集器"的骨架
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

const gpuResourceName corev1.ResourceName = "nvidia.com/gpu"

// GPUNodeMetric 采集到的数据结构，后续会发到 Kafka
type GPUNodeMetric struct {
	NodeName     string `json:"node_name"`
	Timestamp    string `json:"timestamp"`
	GPUCapacity  int64  `json:"gpu_capacity"`
	GPUAllocatable int64  `json:"gpu_allocatable"`
	GPUAllocated int64  `json:"gpu_allocated"`
	GPUAvailable int64  `json:"gpu_available"`
	PodCount     int    `json:"pod_count"`
	IsReady      bool   `json:"is_ready"`
}

func main() {
	home, _ := os.UserHomeDir()
	config, err := clientcmd.BuildConfigFromFlags("", filepath.Join(home, ".kube", "config"))
	if err != nil {
		fmt.Printf("读取kubeconfig失败: %v\n", err)
		os.Exit(1)
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		fmt.Printf("创建客户端失败: %v\n", err)
		os.Exit(1)
	}

	factory := informers.NewSharedInformerFactory(clientset, 30*time.Second)

	nodeLister := factory.Core().V1().Nodes().Lister()
	podLister := factory.Core().V1().Pods().Lister()
	nodeInformer := factory.Core().V1().Nodes().Informer()

	// ========== 事件回调: 监听节点变更 ==========
	nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			node := obj.(*corev1.Node)
			if hasGPU(node) {
				fmt.Printf("[事件] GPU 节点加入: %s (GPU: %s)\n",
					node.Name, node.Status.Capacity[gpuResourceName])
			}
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldNode := oldObj.(*corev1.Node)
			newNode := newObj.(*corev1.Node)
			if !hasGPU(newNode) {
				return
			}
			// 只在 Ready 状态变化时打印，过滤掉 Resync 噪音
			oldReady := isNodeReady(oldNode)
			newReady := isNodeReady(newNode)
			if oldReady != newReady {
				fmt.Printf("[事件] GPU 节点状态变更: %s Ready: %v -> %v\n",
					newNode.Name, oldReady, newReady)
			}
		},
		DeleteFunc: func(obj interface{}) {
			node := obj.(*corev1.Node)
			if hasGPU(node) {
				fmt.Printf("[事件] GPU 节点移除: %s\n", node.Name)
			}
		},
	})

	stopCh := make(chan struct{})
	defer close(stopCh)
	factory.Start(stopCh)
	factory.WaitForCacheSync(stopCh)
	fmt.Println("缓存同步完成，开始采集...")

	// ========== 定时采集: 每 30 秒读缓存，计算 GPU 分配情况 ==========
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	collect(nodeLister, podLister)

	for range ticker.C {
		collect(nodeLister, podLister)
	}
}

func collect(
	nodeLister interface{ List(labels.Selector) ([]*corev1.Node, error) },
	podLister interface{ List(labels.Selector) ([]*corev1.Pod, error) },
) {
	nodes, _ := nodeLister.List(labels.Everything())
	allPods, _ := podLister.List(labels.Everything())

	fmt.Printf("\n========== 采集时间: %s ==========\n", time.Now().Format("15:04:05"))

	for _, node := range nodes {
		if !hasGPU(node) {
			continue
		}

		capacity := getGPUQuantity(node.Status.Capacity)
		allocatable := getGPUQuantity(node.Status.Allocatable)
		allocated := calcAllocatedGPU(node.Name, allPods)

		metric := GPUNodeMetric{
			NodeName:       node.Name,
			Timestamp:      time.Now().Format(time.RFC3339),
			GPUCapacity:    capacity,
			GPUAllocatable: allocatable,
			GPUAllocated:   allocated,
			GPUAvailable:   allocatable - allocated,
			PodCount:       countNodePods(node.Name, allPods),
			IsReady:        isNodeReady(node),
		}

		// 序列化为 JSON，后续这里替换成发送到 Kafka
		data, _ := json.MarshalIndent(metric, "  ", "  ")
		fmt.Printf("  %s\n", data)
	}
}

// ========== 工具函数 ==========

func hasGPU(node *corev1.Node) bool {
	gpu, ok := node.Status.Capacity[gpuResourceName]
	return ok && !gpu.IsZero()
}

func isNodeReady(node *corev1.Node) bool {
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func getGPUQuantity(resources corev1.ResourceList) int64 {
	if gpu, ok := resources[gpuResourceName]; ok {
		return gpu.Value()
	}
	return 0
}

// 遍历所有 Pod，累加该节点上 Pod 的 GPU requests
func calcAllocatedGPU(nodeName string, pods []*corev1.Pod) int64 {
	var total int64
	for _, pod := range pods {
		if pod.Spec.NodeName != nodeName {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, c := range pod.Spec.Containers {
			if req, ok := c.Resources.Requests[gpuResourceName]; ok {
				total += req.Value()
			}
		}
	}
	return total
}

func countNodePods(nodeName string, pods []*corev1.Pod) int {
	count := 0
	for _, pod := range pods {
		if pod.Spec.NodeName == nodeName {
			count++
		}
	}
	return count
}

// 消除编译器未使用警告
var _ = resource.MustParse
