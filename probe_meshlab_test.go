package netpoll

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestReadProbeHappensBefore 验证探针设计赖以成立的那条假设：
//
//	时间戳由 poller goroutine 写、由 RPC goroutine 读，中间只隔着
//	c.readTrigger 这次 channel 收发。如果 channel 真的构成同步边，
//	那么普通字段读写就是安全的，不需要给每个时间戳套原子操作。
//
// 这个假设错了就是数据竞争。必须用 -race 跑本测试来证伪。
func TestReadProbeHappensBefore(t *testing.T) {
	r, w := GetSysFdPairs()
	rconn, wconn := &connection{}, &connection{}
	MustNil(t, rconn.init(&netFD{fd: r}, nil))
	MustNil(t, wconn.init(&netFD{fd: w}, nil))

	const size = 256
	const cycles = 500
	msg := make([]byte, size)

	var consistent, inconsistent int
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < cycles; i++ {
			// 每轮都开关一次，模拟按请求采样：探针只在被采样的 RPC 期间打开。
			rconn.SetReadProbe(true)

			buf, err := rconn.Reader().Next(size)
			MustNil(t, err)
			Equal(t, len(buf), size)

			// 必须在阻塞读返回之后读取——那次 channel 收发是唯一的同步边。
			p := rconn.LoadReadProbe()
			rconn.SetReadProbe(false)
			rconn.Reader().Release()

			// 走快路径（数据早已在缓冲区）或快照横跨两轮时，Consistent 为 false，
			// 这是设计内的正常情况，消费方应当整条丢弃。
			if !p.Consistent {
				inconsistent++
				continue
			}
			consistent++
			// 通过校验的快照必须满足完整因果顺序。
			if p.EpollWake.After(p.Dispatch) {
				t.Errorf("EpollWake 晚于 Dispatch: %v > %v", p.EpollWake, p.Dispatch)
			}
			if p.ReadvStart.After(p.ReadvDone) {
				t.Errorf("ReadvStart 晚于 ReadvDone")
			}
			if p.ReadvDone.After(p.Trigger) {
				t.Errorf("ReadvDone 晚于 Trigger")
			}
			if p.Rounds < 1 {
				t.Errorf("通过校验却没有 Rounds: %d", p.Rounds)
			}
		}
	}()

	for i := 0; i < cycles; i++ {
		n, err := wconn.Write(msg)
		MustNil(t, err)
		Equal(t, n, len(msg))
	}
	wg.Wait()
	rconn.Close()
	wconn.Close()

	t.Logf("通过校验 %d 条，丢弃 %d 条", consistent, inconsistent)
	// 全部被丢弃说明探针根本没采到数据，那是插桩位置错了，不是并发问题。
	if consistent == 0 {
		t.Fatalf("%d 轮里没有任何一条快照通过校验，探针未生效", cycles)
	}
}

// TestReadProbeYieldOnRequestResponse 验证真实 RPC 模式下的采样良率。
//
// TestReadProbeHappensBefore 里 writer 全力灌数据，reader 几乎每次都走
// 「数据已在缓冲区」的快路径，探针拿不到唤醒，良率只有个位数百分比。
// 那个数字容易被误读成「探针基本采不到」，但它是测试场景的产物，不是设计缺陷。
//
// 真实场景是请求—响应：客户端发出请求后，响应必然还没到，读**一定**阻塞。
// 本测试用严格 ping-pong 复现这个模式，良率应当接近 100%。
// 若这里也低，才说明插桩位置真有问题。
func TestReadProbeYieldOnRequestResponse(t *testing.T) {
	r, w := GetSysFdPairs()
	rconn, wconn := &connection{}, &connection{}
	MustNil(t, rconn.init(&netFD{fd: r}, nil))
	MustNil(t, wconn.init(&netFD{fd: w}, nil))
	defer func() {
		rconn.Close()
		wconn.Close()
	}()

	const size = 256
	const cycles = 200
	msg := make([]byte, size)

	// 严格交替：reader 先就位等待，writer 才发出下一条。
	ready := make(chan struct{})
	var consistent int

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < cycles; i++ {
			rconn.SetReadProbe(true)
			ready <- struct{}{} // 通知 writer：我已准备好阻塞

			buf, err := rconn.Reader().Next(size)
			MustNil(t, err)
			Equal(t, len(buf), size)

			p := rconn.LoadReadProbe()
			rconn.SetReadProbe(false)
			rconn.Reader().Release()
			if p.Consistent {
				consistent++
			}
		}
	}()

	for i := 0; i < cycles; i++ {
		<-ready
		// 让 reader 真正进入阻塞，再发数据。
		time.Sleep(200 * time.Microsecond)
		n, err := wconn.Write(msg)
		MustNil(t, err)
		Equal(t, n, len(msg))
	}
	wg.Wait()

	rate := float64(consistent) / float64(cycles) * 100
	t.Logf("请求—响应模式良率: %d/%d = %.1f%%", consistent, cycles, rate)
	// 阈值定在 90%：留出偶发的多轮读与调度抖动，但明显低于此即为插桩缺陷。
	if rate < 90 {
		t.Errorf("良率 %.1f%% 过低，插桩位置可能有问题", rate)
	}
}

// TestReadProbeGateBalanced 验证全局计数不会被重复开关带偏。
//
// probeActive 是 poller 热路径上的前置判断：它若因为重复 SetReadProbe(true)
// 而永久大于 0，未采样时也会白白调 time.Now()，插桩开销就渗进了压测基线。
func TestReadProbeGateBalanced(t *testing.T) {
	start := atomic.LoadInt64(&probeActive)

	r, w := GetSysFdPairs()
	rconn, wconn := &connection{}, &connection{}
	MustNil(t, rconn.init(&netFD{fd: r}, nil))
	MustNil(t, wconn.init(&netFD{fd: w}, nil))
	defer func() {
		rconn.Close()
		wconn.Close()
	}()

	// 重复开启只应计一次。
	rconn.SetReadProbe(true)
	rconn.SetReadProbe(true)
	rconn.SetReadProbe(true)
	if got := atomic.LoadInt64(&probeActive) - start; got != 1 {
		t.Fatalf("重复开启后计数应为 1，实为 %d", got)
	}

	// 重复关闭同理，且不得跌破起点。
	rconn.SetReadProbe(false)
	rconn.SetReadProbe(false)
	if got := atomic.LoadInt64(&probeActive) - start; got != 0 {
		t.Fatalf("关闭后计数应归零，实为 %d", got)
	}
}

// TestReadProbeResetClearsStaleData 验证开启时清空残留。
//
// 不清的话，某次 RPC 若没走到唤醒分支，就会读到上一次 RPC 的时刻，
// 算出一个看似合理实则毫无意义的时延。
func TestReadProbeResetClearsStaleData(t *testing.T) {
	r, w := GetSysFdPairs()
	rconn, wconn := &connection{}, &connection{}
	MustNil(t, rconn.init(&netFD{fd: r}, nil))
	MustNil(t, wconn.init(&netFD{fd: w}, nil))
	defer func() {
		rconn.Close()
		wconn.Close()
	}()

	rconn.SetReadProbe(true)
	rconn.readProbe.setEpollWake(probeNow())
	rconn.readProbe.markDispatch()
	rconn.readProbe.markReadvStart()
	rconn.readProbe.markReadvDone()
	rconn.readProbe.markTrigger()
	if p := rconn.LoadReadProbe(); !p.Consistent || p.Rounds != 1 {
		t.Fatalf("手工填满后应通过校验，实为 %+v", p)
	}
	rconn.SetReadProbe(false)

	rconn.SetReadProbe(true)
	p := rconn.LoadReadProbe()
	if p.Consistent || p.Rounds != 0 {
		t.Fatalf("重新开启后应无残留，实为 %+v", p)
	}
}
