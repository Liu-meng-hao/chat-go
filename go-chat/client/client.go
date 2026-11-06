package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	// 单行注释：服务端地址通过环境变量注入。容器环境下不能用 localhost（那指向客户端自己），需指向 compose 的服务名。
	addr := os.Getenv("CHAT_SERVER")
	if addr == "" {
		addr = "localhost:8000"
	}

	// 单行注释：改为带重试的连接，吸收容器编排下客户端先于服务端就绪的时间差。
	conn, err := dialWithRetry(addr)
	if err != nil {
		log.Fatal("无法连接到服务端:", err)
	}
	defer conn.Close()

	fmt.Println("已连接，等待响应...")

	// 单行注释：在此处注入系统信号劫持器，为整个客户端的生命周期提供安全退出保障。
	setupSignalHandler(conn)

	go readFromServer(conn)
	writeToServer(conn)
}

/**
 * @description 连接服务端的重试参数。
 * @details
 * 原因：无论容器编排还是手工分开启动，客户端都可能先于服务端就绪。此时 Dial 会被立即拒绝，
 *       而原本的 log.Fatal 会让进程当场闪退，用户看到的就是"客户端一起来就退出了"。
 * 实现：有限次退避重试，窗口与服务端 initDB 的等待时间对齐，避免无限重试掩盖真实的地址错误。
 */
const (
	dialRetries  = 10
	dialInterval = 2 * time.Second
)

/**
 * @description 带重试地连接服务端。
 * @param {string} addr - 形如 host:port 的目标地址
 * @return {net.Conn} 建立成功的连接
 * @return {error} 重试耗尽后返回最后一次的失败原因
 * @details
 * 原因：容器启动顺序不保证端口就绪时刻，一次性 Dial 的失败概率与编排时序强相关，属于环境噪声而非真实故障。
 * 实现：每次失败输出一行进度提示便于观察，不打印完整错误避免刷屏；最终失败时交由调用方统一报错。
 */
func dialWithRetry(addr string) (net.Conn, error) {
	var lastErr error
	for i := 1; i <= dialRetries; i++ {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			return conn, nil
		}
		lastErr = err
		fmt.Printf("等待服务端就绪 (%d/%d) ...\n", i, dialRetries)
		time.Sleep(dialInterval)
	}
	return nil, lastErr
}

/**
 * @description 接收服务端网络流并转储。
 * @param {net.Conn} conn - 建立的 TCP 连接实例
 */
func readFromServer(conn net.Conn) {
	// 单行注释：服务端正常关闭连接（发 FIN）时，io.Copy 返回的是 nil 错误，只判 err 会让进程继续挂在键盘输入上，
	// 单行注释：用户看到的就是"输完密码什么也不显示"。流一旦结束即代表会话终止，必须明确退出。
	_, err := io.Copy(os.Stdout, conn)
	if err != nil {
		log.Fatal("\n与服务端的连接已断开: ", err)
	}
	fmt.Println("\n[本地提示] 服务端已关闭连接，本次会话结束")
	os.Exit(0)
}

/**
 * @description 持续捕获本地终端的键盘输入流，经过超长过滤与擦除处理后推至服务端。
 * @param {net.Conn} conn - 建立的 TCP 连接实例
 * @details
 * 原因：系统原生的 bufio.Scanner.Scan() 存在 64KB Token 限制，恶意或无意粘贴超长无换行文本会导致客户端抛出 ErrTooLong 异常并闪退。
 * 实现：将输入引擎替换为 bufio.Reader。利用 ReadLine() 的 isPrefix 特性捕捉越界报文，在本地内存截取安全长度，并通过局部死循环排空残余字节，将安全风险在发网前化解。
 */
func writeToServer(conn net.Conn) {
	// 单行注释：实例化基础 Reader，接管 os.Stdin 的标准输入流，默认提供 4KB 的安全缓冲大小，防止一次性读入超大报文。
	reader := bufio.NewReader(os.Stdin)

	for {
		// 单行注释：尝试读取终端当前行的输入。若超长，则 line 仅包含前部分字节，isPrefix 被置为 true。
		line, isPrefix, err := reader.ReadLine()
		if err != nil {
			// 单行注释：捕获终端被强行关闭（如 Ctrl+D）或其他底层读取异常，安全跳出输入循环。
			break
		}

		text := string(line)

		if isPrefix {
			// 单行注释：通过终端输出回显警告用户，避免其对发出内容的完整性产生误解。
			fmt.Println("本地提示: 粘贴的内容过长，已在本地自动截断。")

			// 单行注释：启动脏数据排空机制，利用 isPrefix 标志位持续消耗本地键盘缓冲区中的剩余无用字节。
			for isPrefix {
				_, isPrefix, _ = reader.ReadLine()
			}
		}

		// 单行注释：清除首尾的无效空白符，为后续的发送与指令校验提供干净的字符串。
		text = strings.TrimSpace(text)

		// 单行注释：拦截退出指令，利用主动关闭连接（四次挥手）通知服务端，完成平滑下线。
		if text == "/quit" {
			fmt.Println("正在退出聊天室...")
			conn.Close()
			os.Exit(0)
		}

		if len(text) > 0 {
			// 单行注释：利用 ANSI 转义序列 (\033[1A 和 \033[K) 将终端光标上移并擦除本地回显，将视觉控制权交还服务端。
			fmt.Print("\033[1A\033[K")

			// 单行注释：追加换行符并将截断校验后的合法字符串写入网络套接字，推送给服务端。
			fmt.Fprintln(conn, text)
		}
	}
}

/**
 * @description 注册并挂起系统级中断信号监听协程。
 * @param {net.Conn} conn - 建立的 TCP 连接实例
 * @details
 * 原因：终端下按下 Ctrl+C 会触发系统的 SIGINT 信号导致进程瞬间暴毙，TCP 挥手流程缺失，造成服务端连接假死残留。
 * 实现：利用 signal.Notify 劫持系统中断指令（SIGINT/SIGTERM）重定向至自定义通道，在后台协程中阻塞等待该信号，一旦捕获，主动调用 conn.Close() 完成 TCP 正常挥手后再自我了断。
 */
func setupSignalHandler(conn net.Conn) {
	// 单行注释：声明一个容量为 1 的缓冲通道用于接收系统信号，防止信号到来时因没有协程接收而阻塞底层 runtime。
	sigChan := make(chan os.Signal, 1)

	// 单行注释：向系统注册拦截 os.Interrupt (Ctrl+C) 和 SIGTERM (进程终止) 信号，将其路由至 sigChan。
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		// 单行注释：阻塞挂起，直到从通道中取出被劫持的系统信号。
		<-sigChan
		fmt.Println("\n[本地提示] 收到终止信号，正在安全退出聊天室...")

		// 单行注释：抢在进程销毁前，主动向服务端发送 TCP FIN 包，触发服务端的 leave 逻辑释放资源。
		conn.Close()
		os.Exit(0)
	}()
}
