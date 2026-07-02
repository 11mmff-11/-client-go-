package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	v1 "k8s.io/api/core/v1"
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

func K8s_config() (*rest.Config, error) {
	home, _ := os.UserHomeDir()
	config_path := filepath.Join(home, ".kube", "config")

	config, err := clientcmd.BuildConfigFromFlags("", config_path)
	if err != nil {
		fmt.Printf("读取kubeconfig失败: %v\n", err)
		os.Exit(1)
	}
	return config, nil
}

func Client_Set(c *rest.Config) (*kubernetes.Clientset, error) {
	client, err := kubernetes.NewForConfig(c)
	if err != nil {
		fmt.Printf("创建客户端失败: %v\n", err)
		os.Exit(1)
	}
	return client, nil
}

func S_factory(c *kubernetes.Clientset) {
	factory := informers.NewSharedInformerFactoryWithOptions(c, 30*time.Second, informers.WithNamespace("demo-app"))

	cmInformer := factory.Core().V1().ConfigMaps()

	queue := workqueue.NewRateLimitingQueue(workqueue.DefaultControllerRateLimiter())

	// 注册回调函数：对比 image 字段是否变化，变了才往队列扔 key
	cmInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldCM := oldObj.(*v1.ConfigMap)
			newCM := newObj.(*v1.ConfigMap)

			// image 没变，不用处理
			if oldCM.Data["image"] == newCM.Data["image"] {
				return
			}

			key, err := cache.MetaNamespaceKeyFunc(newObj)
			if err != nil {
				fmt.Printf("生成key失败: %v\n", err)
				return
			}
			fmt.Printf("检测到 image 变化: %s → %s\n", oldCM.Data["image"], newCM.Data["image"])
			queue.Add(key)
		},
	})

	stopCh := make(chan struct{})
	factory.Start(stopCh)
	factory.WaitForCacheSync(stopCh)
	fmt.Println("缓存同步完成，开始监听 ConfigMap 变化")

	go Worker(c, queue, cmInformer.Lister())
	select {}
}

func Worker(client *kubernetes.Clientset, queue workqueue.RateLimitingInterface, lister listersv1.ConfigMapLister) {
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

		cm, err := lister.ConfigMaps(namespace).Get(name)
		if err != nil {
			fmt.Printf("从缓存获取ConfigMap失败: %v\n", err)
			queue.Done(key)
			continue
		}

		// 从 ConfigMap 读取新镜像和关联的 Deployment 名称
		newImage := cm.Data["image"]
		deployName := cm.Data["deployment"]
		if newImage == "" || deployName == "" {
			fmt.Printf("ConfigMap %s 缺少 image 或 deployment 字段，跳过\n", name)
			queue.Done(key)
			continue
		}

		//幂等性检验,查询对应deployment的信息
		deployment, err := client.AppsV1().Deployments(namespace).Get(context.TODO(), deployName, metav1.GetOptions{})
		if err != nil {
			fmt.Printf("获取Deployment失败: %v\n", err)
			queue.Done(key)
			continue
		}
		if deployment.Spec.Template.Spec.Containers[0].Image == newImage {
			fmt.Printf("Deployment %s 镜像已经是 %s，跳过\n", deployName, newImage)
			queue.Done(key)
			continue
		}

		// 构造 Patch：更新 Deployment 第一个容器的镜像
		patchData := map[string]interface{}{
			"spec": map[string]interface{}{
				"template": map[string]interface{}{
					"spec": map[string]interface{}{
						"containers": []map[string]interface{}{
							{
								"name":  "app",
								"image": newImage,
							},
						},
					},
				},
			},
		}
		patchBytes, _ := json.Marshal(patchData)

		// 注意：Deployment 在 AppsV1 组，不是 CoreV1
		_, err = client.AppsV1().Deployments(namespace).Patch(
			context.TODO(),
			deployName,
			types.StrategicMergePatchType,
			patchBytes,
			metav1.PatchOptions{},
		)
		if err != nil {
			fmt.Printf("更新 Deployment 失败 %s/%s: %v\n", namespace, deployName, err)
			queue.AddRateLimited(key) // 失败放回队列重试
			queue.Done(key)
			continue
		}

		fmt.Printf("更新成功: Deployment %s/%s 镜像更新为 %s\n", namespace, deployName, newImage)
		queue.Forget(key) // 成功，清除重试计数器
		queue.Done(key)
	}
}

func main() {
	config, _ := K8s_config()
	client, _ := Client_Set(config)
	S_factory(client)
}
