package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	listersv1 "k8s.io/client-go/listers/core/v1"

	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/workqueue"
)

// 1.连接集群，通过kubeconfig连接
func Get_KubeConfig() (*rest.Config, error) {
	home, _ := os.UserHomeDir()
	kubeconfig := filepath.Join(home, ".kube", "config")

	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		fmt.Printf("读取kubeconfig失败: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("集群地址: %s\n", config.Host)
	return config, nil
}

// 2.创建客户端
func Set_Client(config *rest.Config) (*kubernetes.Clientset, error) {
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		fmt.Printf("创建客户端失败: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("客户端创建成功")
	return clientset, nil
}

// 3.启动 Informer 工厂，注册回调，启动 Worker
func Start_Factory(c *kubernetes.Clientset) {
	factory := informers.NewSharedInformerFactoryWithOptions(c, 30*time.Second, informers.WithNamespace("demo-app"))

	podInformer := factory.Core().V1().Pods() // 保留上层对象，既能拿 Informer 又能拿 Lister

	queue := workqueue.NewRateLimitingQueue(workqueue.DefaultControllerRateLimiter())

	// 注册回调函数：只往队列扔 key，不做业务逻辑
	podInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			key, err := cache.MetaNamespaceKeyFunc(obj)
			if err != nil {
				fmt.Printf("生成key失败: %v\n", err)
				return
			}
			queue.Add(key)
		},
	})

	stopCh := make(chan struct{})
	factory.Start(stopCh)
	factory.WaitForCacheSync(stopCh)
	fmt.Println("缓存同步完成，开始处理事件")

	// 启动 Worker 协程
	go Worker(c, queue, podInformer.Lister())

	select {} // 阻塞主协程
}

// 4.Worker：从队列取 key，检查标签，没有则打上
func Worker(client *kubernetes.Clientset, queue workqueue.RateLimitingInterface, lister listersv1.PodLister) {
	for {
		key, shutdown := queue.Get()
		if shutdown {
			return
		}

		namespace, name, err := cache.SplitMetaNamespaceKey(key.(string))
		if err != nil {
			fmt.Printf("分割key失败: %v\n", err)
			queue.Done(key)
			continue
		}

		pod, err := lister.Pods(namespace).Get(name)
		if err != nil {
			fmt.Printf("从缓存获取Pod失败: %v\n", err)
			queue.Done(key)
			continue
		}

		// 检查是否已有 app=monitored 标签
		if pod.Labels["app"] == "argo-test" {
			queue.Done(key)
			continue
		}

		// 没有标签，调 API Server 打上
		patchData := map[string]interface{}{
			"metadata": map[string]interface{}{
				"labels": map[string]string{
					"app": "argo-test",
				},
			},
		}
		patchBytes, _ := json.Marshal(patchData)

		_, err = client.CoreV1().Pods(namespace).Patch(
			context.TODO(),
			name,
			types.MergePatchType,
			patchBytes,
			metav1.PatchOptions{},
		)
		if err != nil {
			fmt.Printf("打标签失败 %s/%s: %v\n", namespace, name, err)
		} else {
			fmt.Printf("打标签成功 %s/%s\n", namespace, name)
		}

		queue.Done(key) // 不管成功失败都要 Done
	}
}

func main() {
	config, _ := Get_KubeConfig()
	client, _ := Set_Client(config)
	Start_Factory(client)
}
