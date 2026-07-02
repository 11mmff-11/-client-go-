package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"time"
)

// ============================================================
// 模拟一个"卡住"的服务器 —— 接收连接但永远不响应
// 这就是 Broker 挂了或网络分区时的真实情况
// ============================================================

func startBlackHoleServer() net.Listener {
	ln, _ := net.Listen("tcp", "127.0.0.1:19092")
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			// 接受连接后什么都不做，模拟 Broker 无响应
			_ = conn
			fmt.Println("[服务端] 收到连接，但我选择沉默...")
		}
	}()
	return ln
}

// ============================================================
// 实验 1：没有 Context —— 程序卡死
// ============================================================

func withoutContext() {
	fmt.Println("\n========== 实验 1：没有 Context ==========")
	fmt.Println("尝试连接一个永远不响应的服务...")
	fmt.Println("（如果你不手动 Ctrl+C，这个程序永远不会结束）")
	fmt.Println()

	start := time.Now()

	// 直接 Dial，没有超时控制
	conn, err := net.Dial("tcp", "127.0.0.1:19092")
	if err != nil {
		fmt.Printf("[%.1fs] 连接失败: %v\n", time.Since(start).Seconds(), err)
		return
	}
	defer conn.Close()

	fmt.Printf("[%.1fs] 连接成功，发送数据...\n", time.Since(start).Seconds())

	// 写数据进去（对面不读，TCP 缓冲区满后就会阻塞）
	// 但第一次写通常能成功（TCP 缓冲区还没满）
	_, err = conn.Write([]byte("hello kafka"))
	if err != nil {
		fmt.Printf("[%.1fs] 发送失败: %v\n", time.Since(start).Seconds(), err)
		return
	}
	fmt.Printf("[%.1fs] 发送成功，等待响应...\n", time.Since(start).Seconds())

	// 等待响应 —— 对面永远不会回复，这里永远阻塞
	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		fmt.Printf("[%.1fs] 读取失败: %v\n", time.Since(start).Seconds(), err)
		return
	}
	fmt.Printf("[%.1fs] 收到响应: %s\n", time.Since(start).Seconds(), string(buf[:n]))
}

// ============================================================
// 实验 2：有 Context + Timeout —— 超时后自动退出
// ============================================================

func withContext() {
	fmt.Println("\n========== 实验 2：有 Context（3 秒超时） ==========")
	fmt.Println("尝试连接同一个永远不响应的服务...")
	fmt.Println("（3 秒后会自动取消）")
	fmt.Println()

	start := time.Now()

	// 创建一个 3 秒超时的 context
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// 用 DialContext，把 context 传进去
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", "127.0.0.1:19092")
	if err != nil {
		fmt.Printf("[%.1fs] 连接失败: %v\n", time.Since(start).Seconds(), err)
		return
	}
	defer conn.Close()

	fmt.Printf("[%.1fs] 连接成功，发送数据...\n", time.Since(start).Seconds())

	_, err = conn.Write([]byte("hello kafka"))
	if err != nil {
		fmt.Printf("[%.1fs] 发送失败: %v\n", time.Since(start).Seconds(), err)
		return
	}
	fmt.Printf("[%.1fs] 发送成功，等待响应...\n", time.Since(start).Seconds())

	// 用 context 的 deadline 设置读超时
	deadline, _ := ctx.Deadline()
	conn.SetReadDeadline(deadline)

	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		fmt.Printf("[%.1fs] 读取失败: %v ← context 超时生效！\n", time.Since(start).Seconds(), err)
		fmt.Println("程序没有卡死，可以继续执行其他逻辑（重试、告警等）")
		return
	}
	fmt.Printf("[%.1fs] 收到响应: %s\n", time.Since(start).Seconds(), string(buf[:n]))
}

// ============================================================
// 实验 3：手动取消 —— 模拟 Ctrl+C 优雅关闭
// ============================================================

func withCancel() {
	fmt.Println("\n========== 实验 3：手动 Cancel ==========")
	fmt.Println("启动一个后台任务，1.5 秒后手动取消它...")
	fmt.Println()

	start := time.Now()

	ctx, cancel := context.WithCancel(context.Background())

	// 启动一个后台 goroutine，模拟持续消费 Kafka 消息
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; ; i++ {
			select {
			case <-ctx.Done():
				// context 被取消了
				fmt.Printf("[%.1fs] 后台任务收到取消信号: %v\n", time.Since(start).Seconds(), ctx.Err())
				fmt.Printf("[%.1fs] 正在清理资源（提交 offset、关闭连接）...\n", time.Since(start).Seconds())
				time.Sleep(200 * time.Millisecond) // 模拟清理
				fmt.Printf("[%.1fs] 清理完成，优雅退出\n", time.Since(start).Seconds())
				return
			case <-time.After(500 * time.Millisecond):
				// 每 500ms 模拟消费一条消息
				fmt.Printf("[%.1fs] 消费第 %d 条消息...\n", time.Since(start).Seconds(), i)
			}
		}
	}()

	// 主 goroutine 等 1.5 秒后取消
	time.Sleep(1500 * time.Millisecond)
	fmt.Printf("[%.1fs] 主程序调用 cancel()，通知后台任务停止\n", time.Since(start).Seconds())
	cancel()

	// 等待后台任务完成清理
	<-done
	fmt.Printf("[%.1fs] 程序正常结束\n", time.Since(start).Seconds())
}

// ============================================================
// Main
// ============================================================

func main() {
	if len(os.Args) < 2 {
		fmt.Println("用法:")
		fmt.Println("  go run main.go no-context    → 实验1: 无 context，程序卡死")
		fmt.Println("  go run main.go timeout       → 实验2: 有 timeout，3秒自动退出")
		fmt.Println("  go run main.go cancel        → 实验3: 手动 cancel，优雅关闭")
		os.Exit(1)
	}

	// 启动黑洞服务器（实验1和2需要）
	ln := startBlackHoleServer()
	defer ln.Close()
	fmt.Println("[准备] 黑洞服务器已启动在 127.0.0.1:19092（模拟挂掉的 Broker）")

	switch os.Args[1] {
	case "no-context":
		withoutContext()
	case "timeout":
		withContext()
	case "cancel":
		withCancel()
	default:
		fmt.Println("未知命令，请用: no-context / timeout / cancel")
	}
}
