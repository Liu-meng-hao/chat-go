// 服务端装配入口：只做依赖装配 + 优雅停机，不写业务逻辑。
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"walk-go/internal/account"
	"walk-go/internal/activity"
	"walk-go/internal/chat"
	"walk-go/internal/config"
	"walk-go/internal/mqueue"
	"walk-go/internal/store/mysql"
	redisstore "walk-go/internal/store/redis"
	"walk-go/internal/transport/tcp"
	"walk-go/internal/user"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("配置错误: %v", err)
	}

	db, err := mysql.Open(ctx, cfg.DB)
	if err != nil {
		log.Fatalf("数据库不可用，启动中止: %v", err)
	}
	defer db.Close()

	rd, err := redisstore.Open(ctx, cfg.Redis)
	if err != nil {
		log.Fatalf("Redis 不可用: %v", err)
	}
	defer rd.Close()

	// 单行注释：上次进程被强杀时会留下未闭合会话，启动时统一收敛，避免在线时长永远悬空。
	if n, err := db.CloseStaleSessions(ctx, time.Now()); err != nil {
		log.Printf("收敛历史会话失败: %v", err)
	} else if n > 0 {
		log.Printf("已收敛 %d 条未闭合会话", n)
	}

	users := user.NewService(db, rd, cfg.CacheTTL)
	presence := user.NewPresence(rd)
	rank := activity.NewRanker(rd, cfg.Rank.Flush, cfg.Rank.DayTTL)

	// 单行注释：启动时先重放 spool，再启动消费者，保证上次停机落盘的消息不被新一轮消费绕过。
	spool := mqueue.NewSpool(cfg.Queue.SpoolDir)
	if n, err := spool.Replay(ctx, db); err != nil {
		log.Printf("spool 重放失败: %v", err)
	} else if n > 0 {
		log.Printf("spool 重放完成，共 %d 条", n)
	}

	producer := mqueue.NewProducer(rd, db, spool, cfg.Queue.Batch, cfg.Queue.MaxLen)
	consumer := mqueue.NewConsumer(rd, db, cfg.Queue.Batch, cfg.Queue.Group, cfg.Queue.Consumer)

	go rank.Run(ctx)
	go producer.Run()
	if rd.Enabled() {
		go func() {
			if err := consumer.Run(ctx); err != nil {
				log.Printf("消费者退出: %v", err)
			}
		}()
	}

	// 单行注释：Redis 被清空后总榜会永久空白，用 MySQL 聚合结果做一次幂等重建。
	if totals, err := db.ActivityTotals(ctx); err != nil {
		log.Printf("读取总榜重建数据失败: %v", err)
	} else {
		entries := make([]activity.Entry, 0, len(totals))
		for _, row := range totals {
			entries = append(entries, activity.Entry{UserID: row.UserID, Score: row.Score})
		}
		if err := rank.RebuildIfEmpty(ctx, entries); err != nil {
			log.Printf("总榜重建失败: %v", err)
		}
	}

	hub := chat.NewHub()
	go hub.Run()

	srv := &tcp.Server{
		Addr:        cfg.Addr,
		Hub:         hub,
		Account:     account.NewService(db),
		Users:       users,
		Rank:        rank,
		Presence:    presence,
		Queue:       producer,
		DB:          db,
		Max:         cfg.MaxClients,
		SessionIdle: cfg.SessionIdle,
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil {
			log.Printf("监听退出: %v", err)
		}
		stop()
	}

	// 单行注释：先断新流量，再排空缓冲，最后关连接——顺序即依赖。
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("关闭监听超时: %v", err)
	}
	if err := producer.Close(shutdownCtx); err != nil {
		log.Printf("排空消息队列超时: %v", err)
	}
	if err := rank.Flush(shutdownCtx); err != nil {
		log.Printf("排名缓冲收尾失败（可由 MySQL 重建）: %v", err)
	}
	log.Println("服务已退出")
}
