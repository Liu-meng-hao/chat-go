//go:build !windows

package main

/**
 * @description 非 Windows 系统的占位初始化函数。
 * @details
 * 原因：macOS 和各种 Linux 发行版的终端默认已原生支持 ANSI 序列，无需调用任何系统 API 进行干预。
 * 实现：提供一个完全为空的 init 函数。通过顶部的条件编译指令 (//go:build !windows)，保证 Go 编译器在非 Windows 环境下只编译本文件，从而完美避开底层 API 的跨平台报错。
 */
func init() {
	// 单行注释：无需任何操作，原生环境已支持。
}
