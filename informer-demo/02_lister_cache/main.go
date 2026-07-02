// 示例2: 用 Lister 从缓存读数据（不打 API Server）
// 目标: 理解 Informer 缓存的读取方式，以及定时任务怎么和 Informer 配合
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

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

	// ========== 关键区别: 这次我们拿 Lister，而不是 Informer ==========
	// Lister 是缓存的只读视图，调用它不会产生 API 请求
	nodeLister := factory.Core().V1().Nodes().Lister()
	podLister := factory.Core().V1().Pods().Lister()

	// 仍然需要启动 factory，Lister 依赖 Informer 填充缓存
	stopCh := make(chan struct{})
	defer close(stopCh)
	factory.Start(stopCh)
	factory.WaitForCacheSync(stopCh)
	fmt.Println("缓存同步完成")

	// ========== 定时任务: 每 10 秒从缓存读一次节点状态 ==========
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	printNodeStatus(nodeLister, podLister)

	for range ticker.C {
		printNodeStatus(nodeLister, podLister)
	}
}

func printNodeStatus(nodeLister interface {
	List(selector labels.Selector) (ret []*corev1.Node, err error)
}, podLister interface {
	List(selector labels.Selector) (ret []*corev1.Pod, err error)
}) {
	fmt.Println("\n========== 节点状态 ==========")
	fmt.Printf("时间: %s\n", time.Now().Format("15:04:05"))

	// 从缓存读所有节点，labels.Everything() = 不过滤
	nodes, err := nodeLister.List(labels.Everything())
	if err != nil {
		fmt.Printf("读取节点失败: %v\n", err)
		return
	}

	// 从缓存读所有 Pod
	allPods, err := podLister.List(labels.Everything())
	if err != nil {
		fmt.Printf("读取Pod失败: %v\n", err)
		return
	}

	// 按节点分组统计 Pod
	nodePodCount := make(map[string]int)
	for _, pod := range allPods {
		if pod.Spec.NodeName != "" {
			nodePodCount[pod.Spec.NodeName]++
		}
	}

	for _, node := range nodes {
		// 读取资源容量
		cpuCap := node.Status.Capacity.Cpu().String()
		memCap := node.Status.Capacity.Memory().String()

		// GPU 资源（如果有的话）
		gpuCap := "0"
		if gpu, ok := node.Status.Capacity["nvidia.com/gpu"]; ok {
			gpuCap = gpu.String()
		}
		gpuAlloc := "0"
		if gpu, ok := node.Status.Allocatable["nvidia.com/gpu"]; ok {
			gpuAlloc = gpu.String()
		}

		// 判断节点是否 Ready
		ready := "Unknown"
		for _, cond := range node.Status.Conditions {
			if cond.Type == corev1.NodeReady {
				if cond.Status == corev1.ConditionTrue {
					ready = "Ready"
				} else {
					ready = "NotReady"
				}
			}
		}

		fmt.Printf("  节点: %-30s 状态: %-10s CPU: %-5s 内存: %-12s GPU(capacity/allocatable): %s/%s  Pod数: %d\n",
			node.Name, ready, cpuCap, memCap, gpuCap, gpuAlloc, nodePodCount[node.Name])
	}
}
