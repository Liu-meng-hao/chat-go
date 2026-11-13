// Package idgen 生成 26 位、时间有序的 ULID，仅依赖标准库。
package idgen

import (
	"crypto/rand"
	"encoding/binary"
	"math/big"
	"time"
)

// crockford 是 ULID 使用的 Crockford Base32 字母表。
const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

/**
 * @description 生成 26 位 ULID。
 * @return {string} 前 10 位编码毫秒时间戳，后 16 位编码 80 位随机数
 * @details 时间有序，利于按 id 排序与分页；同一毫秒内靠随机位区分，碰撞概率可忽略。
 */
func New() string {
	var raw [16]byte
	ms := uint64(time.Now().UnixMilli())
	raw[0] = byte(ms >> 40)
	raw[1] = byte(ms >> 32)
	raw[2] = byte(ms >> 24)
	raw[3] = byte(ms >> 16)
	raw[4] = byte(ms >> 8)
	raw[5] = byte(ms)
	if _, err := rand.Read(raw[6:]); err != nil {
		// 单行注释：极少数平台随机源故障时退回时间纳秒，仍保证唯一性优先于强度。
		binary.BigEndian.PutUint64(raw[8:], uint64(time.Now().UnixNano()))
	}

	// 单行注释：128 位整体编码为 26 个 5 bit 分组（高位补 2 个 0），首字符自然不超过 '7'。
	n := new(big.Int).SetBytes(raw[:])
	mask := big.NewInt(31)
	out := make([]byte, 26)
	for i := 25; i >= 0; i-- {
		idx := new(big.Int).And(n, mask).Int64()
		out[i] = crockford[idx]
		n.Rsh(n, 5)
	}
	return string(out)
}
