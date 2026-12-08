// Package natsmgr 在单个 NATS 连接之上，为每个 Subject 提供独立的 Worker Pool。
//
// 特性：
//   - 一个连接管理多个订阅，统一 Start / Close
//   - 每个 Subject 独立并发数、队列长度、可选 Queue Group、单请求超时
//   - 队列满时可选择阻塞（背压）或立即回复 503
//   - 自动 Request-Reply；handler 出错 / panic 时回复错误头，调用方不会干等超时
//   - 安全的优雅关闭：Drain -> 等待回调结束 -> 关闭队列 -> 等待 worker -> 超时强制取消
//   - Start 失败自动回滚，可重试
package natsmgr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
)

// Handler 处理一条消息。返回值作为 Reply 的 payload（仅当请求带 Reply 时才发送）。
// 返回 *Error 可自定义错误码与对外可见的错误信息；其他 error 统一回复 500。
type Handler func(ctx context.Context, msg *nats.Msg) ([]byte, error)

// Error 是业务可返回的带状态码错误，Message 会返回给调用方。
type Error struct {
	Code    int         // 写入 Nats-Service-Error-Code 头
	Message string      // 写入 Nats-Service-Error 头
	Data    []byte      // 可选：错误响应的 body（例如 JSON 错误详情）
	Header  nats.Header // 可选：额外的自定义头
}

func (e *Error) Error() string { return fmt.Sprintf("%d: %s", e.Code, e.Message) }

// 错误头约定，与官方 nats.go/micro 保持一致。
const (
	hdrErrCode = "Nats-Service-Error-Code"
	hdrErr     = "Nats-Service-Error"
)

// OverflowPolicy 决定队列满时的行为。
type OverflowPolicy int

const (
	// OverflowBlock 队列满时阻塞订阅回调（背压）。
	// 注意：长时间阻塞会触发 NATS Slow Consumer，由服务端/客户端丢弃消息。
	OverflowBlock OverflowPolicy = iota
	// OverflowReject 队列满时立即回复 503（无 Reply 的消息直接丢弃并记日志）。
	OverflowReject
)

// ---------- 配置项 ----------

type serviceConfig struct {
	queue     string
	queueSize int
	timeout   time.Duration
	overflow  OverflowPolicy
}

// ServiceOption 用于定制单个 Subject 的行为。
type ServiceOption func(*serviceConfig)

// WithQueueGroup 使用 QueueSubscribe，多实例部署时同一消息只会被一个实例收到。
func WithQueueGroup(name string) ServiceOption {
	return func(c *serviceConfig) { c.queue = name }
}

// WithQueueSize 设置内部任务队列长度，默认 concurrency*2。
func WithQueueSize(n int) ServiceOption {
	return func(c *serviceConfig) { c.queueSize = n }
}

// WithHandlerTimeout 为每次 handler 调用设置超时（通过 ctx 传递）。0 表示不限。
func WithHandlerTimeout(d time.Duration) ServiceOption {
	return func(c *serviceConfig) { c.timeout = d }
}

// WithOverflow 设置队列满时的策略。
func WithOverflow(p OverflowPolicy) ServiceOption {
	return func(c *serviceConfig) { c.overflow = p }
}

// ManagerOption 用于定制 Manager。
type ManagerOption func(*Manager)

// WithLogger 注入自定义 slog.Logger。
func WithLogger(l *slog.Logger) ManagerOption {
	return func(m *Manager) {
		if l != nil {
			m.log = l
		}
	}
}

// WithFlushTimeout 设置 Start 时 Flush 的超时，默认 5s。
func WithFlushTimeout(d time.Duration) ManagerOption {
	return func(m *Manager) { m.flushTimeout = d }
}

// ---------- service ----------

type enqResult int

const (
	enqOK enqResult = iota
	enqFull
	enqClosed
)

type service struct {
	subject     string
	concurrency int
	handler     Handler
	cfg         serviceConfig

	sub *nats.Subscription

	// 以下字段在每次 Start 时重新初始化。
	jobs chan *nats.Msg
	quit chan struct{} // 关闭后，被背压阻塞的回调会立即返回
	once sync.Once

	mu     sync.RWMutex // 保护 "发送 jobs" 与 "close(jobs)" 互斥
	closed bool

	received atomic.Int64
	handled  atomic.Int64
	failed   atomic.Int64
	rejected atomic.Int64
}

func (s *service) init() {
	s.jobs = make(chan *nats.Msg, s.cfg.queueSize)
	s.quit = make(chan struct{})
	s.once = sync.Once{}
	s.closed = false
}

// enqueue 在订阅回调中调用。持有读锁期间 close(jobs) 无法发生，因此不会 panic。
func (s *service) enqueue(msg *nats.Msg) enqResult {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return enqClosed
	}

	if s.cfg.overflow == OverflowReject {
		select {
		case s.jobs <- msg:
			return enqOK
		default:
			return enqFull
		}
	}

	select {
	case s.jobs <- msg:
		return enqOK
	case <-s.quit:
		return enqClosed
	}
}

// abort 唤醒所有被背压阻塞的回调（仅在超时/回滚时使用）。
func (s *service) abort() { s.once.Do(func() { close(s.quit) }) }

// closeJobs 关闭队列。必须在订阅回调不再产生新消息（或已 abort）后调用。
func (s *service) closeJobs() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.jobs)
	}
}

// ---------- Manager ----------

type Manager struct {
	nc  *nats.Conn
	log *slog.Logger

	flushTimeout time.Duration

	mu       sync.Mutex
	services []*service
	started  bool
	closed   bool

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewManager(nc *nats.Conn, opts ...ManagerOption) *Manager {
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		nc:           nc,
		log:          slog.Default(),
		flushTimeout: 5 * time.Second,
		ctx:          ctx,
		cancel:       cancel,
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

// Register 注册一个 Subject。必须在 Start 之前调用。
func (m *Manager) Register(subject string, concurrency int, handler Handler, opts ...ServiceOption) error {
	cfg := serviceConfig{queueSize: concurrency * 2}
	for _, o := range opts {
		o(&cfg)
	}

	if subject == "" || concurrency <= 0 || cfg.queueSize <= 0 || handler == nil {
		return errors.New("natsmgr: invalid service configuration")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.started || m.closed {
		return errors.New("natsmgr: manager already started or closed")
	}
	for _, s := range m.services {
		if s.subject == subject && s.cfg.queue == cfg.queue {
			return fmt.Errorf("natsmgr: duplicate subject: %s", subject)
		}
	}

	m.services = append(m.services, &service{
		subject:     subject,
		concurrency: concurrency,
		handler:     handler,
		cfg:         cfg,
	})
	return nil
}

// Start 订阅所有 Subject 并启动 worker。失败时自动回滚，可再次调用。
func (m *Manager) Start() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.started || m.closed {
		return errors.New("natsmgr: manager already started or closed")
	}
	if m.nc == nil || m.nc.IsClosed() {
		return errors.New("natsmgr: invalid NATS connection")
	}
	if len(m.services) == 0 {
		return errors.New("natsmgr: no service registered")
	}

	rollback := func() {
		for _, s := range m.services {
			if s.sub != nil {
				_ = s.sub.Unsubscribe()
				s.sub = nil
			}
			s.abort() // 此时 worker 未启动，回调可能阻塞在满队列上
			s.closeJobs()
		}
	}

	// 先订阅、后启动 worker：失败时只需回滚订阅，不会泄漏 goroutine。
	for _, s := range m.services {
		s.init()

		cb := m.callback(s)

		var (
			sub *nats.Subscription
			err error
		)
		if s.cfg.queue != "" {
			sub, err = m.nc.QueueSubscribe(s.subject, s.cfg.queue, cb)
		} else {
			sub, err = m.nc.Subscribe(s.subject, cb)
		}
		if err != nil {
			rollback()
			return fmt.Errorf("natsmgr: subscribe %s: %w", s.subject, err)
		}
		s.sub = sub
	}

	if err := m.nc.FlushTimeout(m.flushTimeout); err != nil {
		rollback()
		return fmt.Errorf("natsmgr: flush: %w", err)
	}

	for _, s := range m.services {
		for i := 0; i < s.concurrency; i++ {
			m.wg.Add(1)
			go m.worker(s)
		}
	}

	m.started = true
	m.log.Info("natsmgr started", "services", len(m.services))
	return nil
}

// callback 构造订阅回调：只负责入队，不做业务处理。
func (m *Manager) callback(s *service) nats.MsgHandler {
	return func(msg *nats.Msg) {
		s.received.Add(1)

		switch s.enqueue(msg) {
		case enqOK:
		case enqFull:
			s.rejected.Add(1)
			m.log.Warn("queue full, message rejected", "subject", s.subject)
			m.respondErr(msg, 503, "service busy")
		case enqClosed:
			s.rejected.Add(1)
			m.respondErr(msg, 503, "service shutting down")
		}
	}
}

func (m *Manager) worker(s *service) {
	defer m.wg.Done()
	for msg := range s.jobs {
		m.handle(s, msg)
	}
}

func (m *Manager) handle(s *service, msg *nats.Msg) {
	ctx := m.ctx
	cancel := func() {}
	if s.cfg.timeout > 0 {
		ctx, cancel = context.WithTimeout(m.ctx, s.cfg.timeout)
	}
	defer cancel()

	start := time.Now()
	result, err := m.safeCall(ctx, s, msg)

	if err != nil {
		s.failed.Add(1)
		m.log.Error("handler error",
			"subject", s.subject, "err", err, "elapsed", time.Since(start))

		var be *Error
		switch {
		case errors.As(err, &be):
			m.respondError(msg, be)
		case errors.Is(err, context.DeadlineExceeded):
			m.respondErr(msg, 504, "handler timeout")
		default:
			// 不向调用方暴露内部错误细节。
			m.respondErr(msg, 500, "internal error")
		}
		return
	}

	s.handled.Add(1)
	if msg.Reply != "" {
		if err := msg.Respond(result); err != nil {
			m.log.Error("reply error", "subject", s.subject, "err", err)
		}
	}
}

// safeCall 隔离 handler 的 panic，避免带崩整个进程。
func (m *Manager) safeCall(ctx context.Context, s *service, msg *nats.Msg) (res []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
			m.log.Error("handler panic",
				"subject", s.subject, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
		}
	}()
	return s.handler(ctx, msg)
}

func (m *Manager) respondErr(msg *nats.Msg, code int, text string) {
	m.respondError(msg, &Error{Code: code, Message: text})
}

func (m *Manager) respondError(msg *nats.Msg, e *Error) {
	if msg.Reply == "" {
		return
	}
	resp := nats.NewMsg(msg.Reply)
	for k, vs := range e.Header {
		for _, v := range vs {
			resp.Header.Add(k, v)
		}
	}
	// 错误头最后写入，避免被自定义头覆盖。
	resp.Header.Set(hdrErrCode, strconv.Itoa(e.Code))
	resp.Header.Set(hdrErr, e.Message)
	resp.Data = e.Data
	if err := msg.RespondMsg(resp); err != nil {
		m.log.Error("error reply failed", "subject", msg.Subject, "err", err)
	}
}

// Close 优雅关闭：
//  1. Drain 所有订阅（停止接收新消息，已到达的回调继续执行）
//  2. 等待 Drain 真正完成
//  3. 关闭队列，worker 处理完剩余任务后退出
//  4. ctx 超时则取消 handler 的 context 强制收尾
//
// 注意：Close 不会关闭传入的 nats.Conn，连接由调用方管理。
func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	started := m.started
	m.mu.Unlock()

	if !started {
		m.cancel()
		return nil
	}

	var errs []error

	// 1. 发起 Drain（异步，立即返回）
	for _, s := range m.services {
		if err := s.sub.Drain(); err != nil {
			errs = append(errs, fmt.Errorf("drain %s: %w", s.subject, err))
			_ = s.sub.Unsubscribe() // 兜底，确保不再收到新消息
		}
	}

	// 2. 等待订阅真正关闭，此后不会再有回调执行
	drainTimedOut := false
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
wait:
	for _, s := range m.services {
		for s.sub.IsValid() {
			select {
			case <-ctx.Done():
				errs = append(errs, fmt.Errorf("wait drain: %w", ctx.Err()))
				drainTimedOut = true
				break wait
			case <-ticker.C:
			}
		}
	}

	// 3. 关闭队列
	for _, s := range m.services {
		if drainTimedOut {
			s.abort() // 唤醒仍被背压阻塞的回调，否则 closeJobs 会等它们
		}
		s.closeJobs()
	}

	// 4. 等待 worker 处理完剩余任务
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		m.cancel() // 通知仍在运行的 handler 退出
		errs = append(errs, fmt.Errorf("wait workers: %w", ctx.Err()))
	}

	m.cancel()
	m.log.Info("natsmgr closed")
	return errors.Join(errs...)
}

// ---------- 查询 ----------

// ServiceInfo 描述一个已注册的 Subject 及其配置。
type ServiceInfo struct {
	Subject     string
	Queue       string // Queue Group，空表示未使用
	Concurrency int
	QueueSize   int
	Timeout     time.Duration
	Overflow    OverflowPolicy
}

// Subjects 返回所有已注册的 Subject，顺序与注册顺序一致。
// Start 前后均可调用。
func (m *Manager) Subjects() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]string, 0, len(m.services))
	for _, s := range m.services {
		out = append(out, s.subject)
	}
	return out
}

// Services 返回所有已注册 Subject 的详细配置。
func (m *Manager) Services() []ServiceInfo {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]ServiceInfo, 0, len(m.services))
	for _, s := range m.services {
		out = append(out, ServiceInfo{
			Subject:     s.subject,
			Queue:       s.cfg.queue,
			Concurrency: s.concurrency,
			QueueSize:   s.cfg.queueSize,
			Timeout:     s.cfg.timeout,
			Overflow:    s.cfg.overflow,
		})
	}
	return out
}

// ---------- 统计 ----------

// ServiceStats 是单个 Subject 的运行统计。
type ServiceStats struct {
	Received int64 // 收到的消息数
	Handled  int64 // 处理成功数
	Failed   int64 // handler 返回错误或 panic 数
	Rejected int64 // 因队列满/关闭被拒绝数
	Queued   int   // 当前队列中待处理数
}

// Stats 返回各 Subject 的统计快照。
func (m *Manager) Stats() map[string]ServiceStats {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make(map[string]ServiceStats, len(m.services))
	for _, s := range m.services {
		queued := 0
		if s.jobs != nil {
			queued = len(s.jobs)
		}
		out[s.subject] = ServiceStats{
			Received: s.received.Load(),
			Handled:  s.handled.Load(),
			Failed:   s.failed.Load(),
			Rejected: s.rejected.Load(),
			Queued:   queued,
		}
	}
	return out
}