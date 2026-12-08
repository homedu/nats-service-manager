package main

import (
	"context"
	"errors"
	"log"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
)

func main() {
	nc, err := nats.Connect(nats.DefaultURL,
		nats.Name("demo-service"),
		nats.MaxReconnects(-1),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()

	// 演示客户端调用
	go demoClient(nc)

	// 等待退出信号
	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-sigCtx.Done()
}

func demoClient(nc *nats.Conn) {
	time.Sleep(500 * time.Millisecond)

	// 正常请求
	resp, err := nc.Request("demo.echo", []byte("hello"), time.Second)
	if err != nil {
		log.Printf("echo: %v", err)
	} else {
		log.Printf("echo reply: %s", resp.Data)
	}

	// 业务错误：读取错误头
	resp, err = nc.Request("order.create", []byte(`{"FOO", "BAR"}`), time.Second)
	if err == nil {
		if code := resp.Header.Get("Nats-Service-Error-Code"); code != "" {
			c, _ := strconv.Atoi(code)
			msg := resp.Header.Get("Nats-Service-Error")
			detail := resp.Data
			hdr := resp.Header.Get("X-Trace-Id")
			log.Printf("order error: code=%d | msg=%s | detail=%s | X-Trace-Id:%s", c, msg, string(detail), hdr)
		} else {
			log.Printf("echo reply: %s", resp.Data)
		}
	} else if errors.Is(err, nats.ErrNoResponders) {
		log.Println("no responders")
	}

	// 事件（无 Reply）
	_ = nc.Publish("events.audit", []byte(`{"user":"alice"}`))
}
