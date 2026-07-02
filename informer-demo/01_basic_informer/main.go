// 示例1: 最基础的 Node Informer
// 目标: 理解 Informer 的创建、回调注册、启动流程
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	// ========== 第一步: 和你之前写的一样，创建 clientset ==========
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

	// ========== 第二步: 创建 SharedInformerFactory ==========
	// 它是所有 Informer 的工厂，内部共享同一个连接
	// 30*time.Second 是 Resync 周期：即使没有事件，也会每 30 秒触发一次 OnUpdate
	// 确保缓存和 API Server 保持一致
	factory := informers.NewSharedInformerFactory(clientset, 30*time.Second)

	// ========== 第三步: 从工厂获取 Node Informer ==========
	// 这一行背后: factory 会为 Node 资源创建一个 Reflector（负责 List+Watch）
	// 和一个 Indexer（本地缓存）
	nodeInformer := factory.Core().V1().Nodes().Informer()

	// ========== 第四步: 注册事件回调 ==========
	// 这就是你写业务逻辑的地方
	nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		// 新节点加入集群（或 Informer 首次启动 List 到的每个节点）
		AddFunc: func(obj interface{}) {
			node := obj.(*corev1.Node)
			fmt.Printf("[ADD] 节点: %s\n", node.Name)
		},
		// 节点状态更新（标签变了、状态变了、Resync 触发等）
		UpdateFunc: func(oldObj, newObj interface{}) {
			node := newObj.(*corev1.Node)
			fmt.Printf("[UPDATE] 节点: %s\n", node.Name)
		},
		// 节点被删除
		DeleteFunc: func(obj interface{}) {
			node := obj.(*corev1.Node)
			fmt.Printf("[DELETE] 节点: %s\n", node.Name)
		},
	})

	// ========== 第五步: 启动 ==========
	// stopCh 用于通知所有 Informer 停止工作
	stopCh := make(chan struct{})
	defer close(stopCh)

	// Start 会启动所有通过 factory 创建的 Informer
	// 每个 Informer 内部启一个 goroutine 跑 Reflector（List+Watch）
	factory.Start(stopCh)

	// 等待首次 List 完成，缓存同步好了才能用
	// 如果这步没过，说明集群连不上
	fmt.Println("等待缓存同步...")
	factory.WaitForCacheSync(stopCh)
	fmt.Println("缓存同步完成，开始监听事件...")

	// 阻塞主 goroutine，持续监听
	// 你会看到: 启动时打印一波 [ADD]（List 到的所有节点）
	// 之后每 30 秒打印 [UPDATE]（Resync）
	// 如果有节点真的变了，也会触发 [UPDATE]
	select {}
}
