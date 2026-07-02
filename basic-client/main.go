package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	home, _ := os.UserHomeDir()
	fmt.Println("home", home)
	// 这行代码的作用是构建 kubeconfig 文件的路径，通常是 ~/.kube/config
	kubeconfig := filepath.Join(home, ".kube", "config")

	//将kubeconfig中的对象解析为go的配置对象
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		fmt.Printf("读取kubeconfig失败: %v\n", err)
		os.Exit(1)

	}

	fmt.Printf("集群URL和证书信息为: %s, %v\n", config.Host, config.TLSClientConfig)

	//创建客户端
	//Clientset 是 client-go 的核心，它按 GVR 分组，包含所有内置资源的客户端
	// 比如 clientset.CoreV1() 对应核心组，clientset.AppsV1() 对应 apps 组

	clientset, err := kubernetes.NewForConfig(config) //这个函数会根据 config 创建一个 RESTClient，并把它封装成 Clientset
	if err != nil {
		fmt.Printf("创建客户端失败: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("客户端创建成功: %v\n", clientset)

	//调用API,类似与kubectl
	ctx := context.Background() //创建一个上下文对象，根节点，可控制请求的生命周期

	//调用api，查询namespace
	//metav1.ListOptions{}是一个结构体，包含了查询时的过滤选项，比如 LabelSelector、FieldSelector 等等
	namespaces, err := clientset.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
	if err != nil {
		fmt.Printf("查询namespace失败: %v\n", err)
		os.Exit(1)
	}
	for _, ns := range namespaces.Items {
		fmt.Printf("namespace: %s\n", ns.Name)
	}

	pods, err := clientset.CoreV1().Pods("cattle-system").Get(ctx, "rancher-6d7769df4b-cd7rs", metav1.GetOptions{})
	if err != nil {
		fmt.Printf("查询pod失败: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("pod: %s name, %s ip, %s status\n", pods.Name, pods.Status.PodIP, pods.Status.Phase)

	deployments, err := clientset.AppsV1().Deployments("cattle-system").List(ctx, metav1.ListOptions{})
	if err != nil {
		fmt.Printf("查询deployment失败: %v\n", err)
		os.Exit(1)
	}
	for _, deployment := range deployments.Items {
		fmt.Printf("deployment: %s name, %v status\n", deployment.Name, deployment.Status)
	}

	//创建一个namespace

	kafkaNamespace, err := clientset.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "kafka",
		},
	}, metav1.CreateOptions{})
	if err != nil {
		fmt.Printf("创建namespace失败: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("创建namespace成功: %s\n", kafkaNamespace.Name)
}
