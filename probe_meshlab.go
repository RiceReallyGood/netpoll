// mesh-lab 端到端链路打点：netpoll 侧读路径探针。
//
// 这是侵入式插桩，不适合上游化，故独立成文件，便于 rebase 时定位与摘除。
//
// # 要解决什么
//
// Kitex 客户端阻塞在 Peek 上等响应，实测这一段占端到端时延的 95% 以上。
// 但它是个黑盒：里面混着「对端真的还没回」「已经回了但 epoll 还没轮到我」
// 「读完了但 goroutine 还没被调度起来」三件完全不同的事，
// 优化方向截然相反，却无法区分。
//
// # 并发模型：为什么必须全原子
//
// 时间戳由 **poller goroutine** 写、由 **RPC goroutine** 读。
//
// 初版设计押在一条假设上：poller 写完时间戳后会 c.readTrigger <- err，
// RPC goroutine 在 waitRead 里 <-c.readTrigger，channel 收发构成同步边，
// 于是普通字段读写就够了。
//
// 这条假设是**错的**，-race 直接证伪。看 connection_impl.go 里 waitRead 的开头：
//
//	if n <= c.inputBuffer.Len() {
//	    return nil          // ← 数据已在缓冲区，压根不碰 channel
//	}
//
// 快路径上没有任何同步边，而 poller 此刻正在为下一批数据写时间戳。
// 所以每个字段都必须原子访问。
//
// # 快照一致性
//
// 全原子只保证「不撕裂」，不保证「同一轮」——读到的五个时刻可能横跨两轮读。
// 这里不上 seqlock（Go 没有可用的写法，普通写夹在原子操作之间照样被判竞争），
// 改为让消费方自己校验因果顺序：五个时刻必须单调不减，否则丢弃该样本。
// 这在统计上是安全的：横跨轮次是小概率事件，而错误样本会表现为负时长，
// 不校验的话会污染分位数。
//
// # 为什么存相对纳秒而不是 time.Time
//
// 原子操作只能作用于 int64。存 UnixNano 会丢掉 monotonic 读数，
// 之后相减就退化成墙上钟，受 NTP 阶跃影响。
// 这里存的是相对 probeBase 的纳秒数（time.Since 走 monotonic），
// 取用时 probeBase.Add(d) 还原——Time.Add 保留 monotonic 读数，
// 因此还原出的 Time 仍可与 Kitex 的 time.Now() 精确相减。
package netpoll

import (
	"sync/atomic"
	"time"
)

// probeBase 是所有探针时刻的公共原点。
var probeBase = time.Now()

// probeNow 返回相对 probeBase 的纳秒数。time.Since 内部走单调时钟。
func probeNow() int64 { return int64(time.Since(probeBase)) }

// probeActive 是当前开启了读打点的连接数。
//
// poller 每次 epoll 唤醒都得决定要不要取时间戳，但那一刻还不知道本批事件属于
// 哪些连接（要知道就得先遍历一遍）。用一个全局计数做前置判断：
// 没有任何连接在打点时，每次唤醒只多一次原子读（约 1 ns），
// 而无条件调 time.Now() 要约 40 ns。压测下 poller 每秒唤醒十万次量级，
// 这个差别不可忽略。
var probeActive int64

func probeAnyActive() bool { return atomic.LoadInt64(&probeActive) > 0 }

// ReadProbe 是挂在连接上的探针槽位，字段私有且一律原子访问。
// 取用请走 LoadReadProbe，它返回一份已校验的快照。
type ReadProbe struct {
	on int32

	epollWake  int64
	dispatch   int64
	readvStart int64
	readvDone  int64
	trigger    int64
	rounds     int64
}

// active 判断是否需要打点。
//
// 允许 nil 接收者：poller 的 handler 也会处理非连接的 operator（如唤醒用的
// pipe fd），那些 operator 的 Probe 为 nil。
func (p *ReadProbe) active() bool {
	return p != nil && atomic.LoadInt32(&p.on) == 1
}

func (p *ReadProbe) setEpollWake(v int64) { atomic.StoreInt64(&p.epollWake, v) }
func (p *ReadProbe) markDispatch()        { atomic.StoreInt64(&p.dispatch, probeNow()) }
func (p *ReadProbe) markReadvStart()      { atomic.StoreInt64(&p.readvStart, probeNow()) }
func (p *ReadProbe) markReadvDone()       { atomic.StoreInt64(&p.readvDone, probeNow()) }

// markTrigger 记录「数据已进 LinkBuffer，即将唤醒等待方」。
// rounds 后增：先有 trigger 才有 rounds，消费方据此判断是否多轮。
func (p *ReadProbe) markTrigger() {
	atomic.StoreInt64(&p.trigger, probeNow())
	atomic.AddInt64(&p.rounds, 1)
}

func (p *ReadProbe) reset() {
	atomic.StoreInt64(&p.epollWake, 0)
	atomic.StoreInt64(&p.dispatch, 0)
	atomic.StoreInt64(&p.readvStart, 0)
	atomic.StoreInt64(&p.readvDone, 0)
	atomic.StoreInt64(&p.trigger, 0)
	atomic.StoreInt64(&p.rounds, 0)
}

// ReadProbeSnapshot 是一次读唤醒中各阶段的时刻。
//
// 相邻两项之差的含义：
//
//	EpollWake  → Dispatch     同批 epoll 事件里排在本连接前面的连接占用的时间
//	Dispatch   → ReadvStart   LinkBuffer 取缓冲区
//	ReadvStart → ReadvDone    readv 系统调用
//	ReadvDone  → Trigger      LinkBuffer bookAck 与唤醒判断
//	Trigger    → mesh_first_byte   **goroutine 调度延迟**
type ReadProbeSnapshot struct {
	EpollWake  time.Time
	Dispatch   time.Time
	ReadvStart time.Time
	ReadvDone  time.Time
	Trigger    time.Time

	// Rounds 是本次等待期间完成的读轮数。>1 说明报文被拆成多个 TCP 段。
	Rounds int64

	// Consistent 表示五个时刻通过了因果校验（均非零且单调不减）。
	//
	// 为 false 的两种成因：这次读走了快路径没有唤醒（各项为零），
	// 或快照横跨了两轮读。两种情况下的差值都无意义，必须丢弃。
	Consistent bool
}

// ReadProbeConn 是可选接口，由调用方（Kitex）按需断言取用。
//
// 刻意**不**加进 Connection 接口：那会迫使所有实现（含各类 mock）跟着改，
// 而这套插桩本来就不该出现在上游。
type ReadProbeConn interface {
	// SetReadProbe 开启或关闭本连接的读路径打点。
	//
	// 开启时会清空上一次的残留。只应在采样命中的 RPC 上开启：
	// 未开启时 poller 热路径只多一次原子读加一次分支。
	SetReadProbe(on bool)

	// LoadReadProbe 取回上一次读唤醒的各阶段时刻。
	// 返回值的 Consistent 为 false 时必须丢弃，不要试图部分采信。
	LoadReadProbe() ReadProbeSnapshot
}

// SetReadProbe implements ReadProbeConn.
//
// 用 CAS 而非直接 Store：重复开启或重复关闭不应把全局计数带偏。
// reset 放在置位之前——置位之后 poller 随时可能写入，那时再清就会丢数据。
func (c *connection) SetReadProbe(on bool) {
	if on {
		c.readProbe.reset()
		if atomic.CompareAndSwapInt32(&c.readProbe.on, 0, 1) {
			atomic.AddInt64(&probeActive, 1)
		}
		return
	}
	if atomic.CompareAndSwapInt32(&c.readProbe.on, 1, 0) {
		atomic.AddInt64(&probeActive, -1)
	}
}

// LoadReadProbe implements ReadProbeConn.
func (c *connection) LoadReadProbe() ReadProbeSnapshot {
	p := &c.readProbe
	ew := atomic.LoadInt64(&p.epollWake)
	dp := atomic.LoadInt64(&p.dispatch)
	rs := atomic.LoadInt64(&p.readvStart)
	rd := atomic.LoadInt64(&p.readvDone)
	tg := atomic.LoadInt64(&p.trigger)

	snap := ReadProbeSnapshot{Rounds: atomic.LoadInt64(&p.rounds)}
	// 全部非零且单调不减，才认为这五个时刻来自同一轮读。
	snap.Consistent = ew > 0 && ew <= dp && dp <= rs && rs <= rd && rd <= tg
	if !snap.Consistent {
		return snap
	}
	snap.EpollWake = probeBase.Add(time.Duration(ew))
	snap.Dispatch = probeBase.Add(time.Duration(dp))
	snap.ReadvStart = probeBase.Add(time.Duration(rs))
	snap.ReadvDone = probeBase.Add(time.Duration(rd))
	snap.Trigger = probeBase.Add(time.Duration(tg))
	return snap
}
