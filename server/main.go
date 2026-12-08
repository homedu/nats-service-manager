package main

import (
	"context"
	"encoding/json"
	"log"
	"os/signal"
	"syscall"
	"time"

	natsmgr "github.com/homedu/nats-service-manager" // 按 go.mod module 路径调整
	"github.com/nats-io/nats.go"
)

func main() {
	nc, err := nats.Connect("localhost:4222",
		nats.Name("demo-service"),
		nats.MaxReconnects(-1),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()

	mgr := natsmgr.NewManager(nc)

	// 1) 最简单：echo，8 个并发 worker，队列默认 16
	must(mgr.Register("demo.echo", 8,
		func(ctx context.Context, msg *nats.Msg) ([]byte, error) {
			return msg.Data, nil
		}))

	// 2) 多实例部署：加入 queue group；单请求 3s 超时；队列满直接回 503
	must(mgr.Register("order.create", 4,
		func(ctx context.Context, msg *nats.Msg) ([]byte, error) {
			var req struct {
				Item string `json:"item"`
			}
			if err := json.Unmarshal(msg.Data, &req); err != nil {
				// 返回 *natsmgr.Error，调用方会收到 422 与该信息
				return nil, &natsmgr.Error{
					Code:    422,
					Message: "validation failed",
					Data:    []byte(`{"field":"item","reason":"required"}`),
					Header:  nats.Header{"X-Trace-Id": {"abc"}},
				}
			}

			select {
			case <-time.After(200 * time.Millisecond): // 模拟业务耗时
			case <-ctx.Done(): // 超时或关闭时及时退出
				return nil, ctx.Err()
			}

			return []byte(`{"ok": true}`), nil
		},
		natsmgr.WithQueueGroup("order-workers"),
		natsmgr.WithQueueSize(64),
		natsmgr.WithHandlerTimeout(3*time.Second),
		natsmgr.WithOverflow(natsmgr.OverflowReject),
	))

	// 3) fire-and-forget（无 Reply）的事件消费，并发 2
	must(mgr.Register("events.audit", 2,
		func(ctx context.Context, msg *nats.Msg) ([]byte, error) {
			log.Printf("audit: %s", msg.Data)
			return nil, nil // 没有 Reply 时返回值会被忽略
		}))

	//////////////////////////////////////////////////////////////

	log.Println("registered subjects:", mgr.Subjects())

	if err := mgr.Start(); err != nil {
		log.Fatal(err)
	}
	log.Println("service started")

	// 等待退出信号
	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-sigCtx.Done()

	// 优雅关闭：最多等 15 秒
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := mgr.Close(ctx); err != nil {
		log.Printf("shutdown: %v", err)
	}
	log.Printf("stats: %+v", mgr.Stats())
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
