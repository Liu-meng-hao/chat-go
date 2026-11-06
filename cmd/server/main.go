// 服务端装配入口：只做依赖装配，不写业务逻辑。
package main

import (
	"log"
	"os"

	"walk-go/internal/account"
	"walk-go/internal/chat"
	"walk-go/internal/store/mysql"
	"walk-go/internal/transport/tcp"
)

func main() {
	// 单行注释：连接串经环境变量注入；本地裸跑未设置时回退到占位符兜底配置。
	dsn := os.Getenv("CHAT_DB_DSN")
	if dsn == "" {
		dsn = mysql.DefaultDSN
	}

	// 单行注释：账号存储依赖 MySQL，连接探活与迁移失败则直接终止启动（不做内存降级）。
	db, err := mysql.Open(dsn)
	if err != nil {
		log.Fatalf("数据库不可用，启动中止: %v", err)
	}

	// 单行注释：监听地址通过环境变量注入。容器环境下必须绑定 0.0.0.0，否则只监听容器回环，其他容器无法接入。
	addr := os.Getenv("CHAT_ADDR")
	if addr == "" {
		addr = ":8000"
	}

	hub := chat.NewHub()
	go hub.Run()

	srv := &tcp.Server{
		Addr:    addr,
		Hub:     hub,
		Account: account.NewService(db),
	}
	log.Fatal(srv.ListenAndServe())
}
