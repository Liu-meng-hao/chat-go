//go:build windows

package term

import (
	"os"
	"syscall"
	"unsafe"
)

/**
 * @description 初始化并强行开启 Windows 控制台的 ANSI 转义序列支持。
 * @details
 * 原因：自 Windows 10 (TH2) 起，CMD 实际上已经支持 ANSI，但出于向下兼容默认处于关闭状态。若不手动激活，客户端用于擦除本地回显的 \033[1A 等控制码会变成乱码直接输出。
 * 实现：利用 Go 的 init 函数在程序启动时自动拦截。通过 syscall 动态加载操作系统的 kernel32.dll，提取终端控制的底层 API，向标准输出句柄中强行注入 0x0004 (ENABLE_VIRTUAL_TERMINAL_PROCESSING) 标志位。
 */
func init() {
	// 单行注释：获取当前标准输出（终端屏幕）的底层系统文件描述符句柄。
	handle := syscall.Handle(os.Stdout.Fd())

	// 单行注释：懒加载 Windows 核心动态链接库，避免非执行态下的依赖检查。
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	setConsoleMode := kernel32.NewProc("SetConsoleMode")
	getConsoleMode := kernel32.NewProc("GetConsoleMode")

	var mode uint32

	// 单行注释：调用 Windows 系统底层 API，获取控制台当前的模式状态并存入 mode 变量。
	getConsoleMode.Call(uintptr(handle), uintptr(unsafe.Pointer(&mode)))

	// 单行注释：0x0004 即 ENABLE_VIRTUAL_TERMINAL_PROCESSING，利用按位或 (|) 运算无损追加该特性。
	mode |= 0x0004

	// 单行注释：将修改后的复合模式重新刷入系统内核，瞬间唤醒 CMD 的 ANSI 渲染能力。
	setConsoleMode.Call(uintptr(handle), uintptr(mode))
}
