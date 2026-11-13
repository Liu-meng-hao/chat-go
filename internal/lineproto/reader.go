// Package lineproto 提供客户端与服务端共用的行协议读取与超长截断防御。
package lineproto

import (
	"bufio"
	"io"
	"strings"
)

// MaxLineBytes 是行协议单行上限，客户端与服务端共用，避免一端截断另一端不知情。
const MaxLineBytes = 1024

/**
 * @description 行协议读取器，包装 bufio.Reader。
 * @details
 * 原因：isPrefix 截断与残余字节排空逻辑原先在 client 与 server 中各实现了一遍，收敛到一处消除重复实现带来的行为漂移风险。
 * 实现：定长缓冲接管输入流，超长行只保留首段并自动排空残余字节，调用方通过 truncated 标志决定是否追加警示。
 */
type Reader struct {
	r *bufio.Reader
}

/**
 * @description 创建定长缓冲的行读取器。
 * @param {io.Reader} r - 底层输入流（网络连接或标准输入）
 * @param {int} size - 缓冲配额（字节），超出即触发截断
 * @return {*Reader} 行读取器实例
 */
func NewReader(r io.Reader, size int) *Reader {
	return &Reader{r: bufio.NewReaderSize(r, size)}
}

/**
 * @description 读取一行并清洗首尾空白。
 * @return {string} 清洗后的文本内容
 * @return {bool} truncated - true 表示原始输入超出缓冲配额已被截断（残余字节已在内部排空）
 * @return {error} 底层读取错误（EOF 或网络异常），非 nil 时调用方应结束读取循环
 */
func (r *Reader) ReadLine() (text string, truncated bool, err error) {
	line, isPrefix, err := r.r.ReadLine()
	if err != nil {
		return "", false, err
	}

	truncated = isPrefix

	// 单行注释：碎纸机模式，循环消耗底层的剩余非法字节，防止脏数据在下一轮被误当作合法输入。
	for isPrefix {
		_, isPrefix, _ = r.r.ReadLine()
	}

	return strings.TrimSpace(string(line)), truncated, nil
}
