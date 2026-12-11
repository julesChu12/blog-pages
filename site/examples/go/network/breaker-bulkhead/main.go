package main

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	errCircuitOpen  = errors.New("circuit breaker is open")
	errBulkheadFull = errors.New("bulkhead concurrency limit reached")
)

type breakerState int

const (
	stateClosed breakerState = iota
	stateOpen
	stateHalfOpen
)

// CircuitBreaker 按连续失败次数跳闸（Closed -> Open -> Half-Open）
type CircuitBreaker struct {
	mu               sync.Mutex
	state            breakerState
	consecutiveFails int
	failThreshold    int
	openUntil        time.Time
	cooldown         time.Duration
	generation       uint64
}

func newCircuitBreaker(failThreshold int, cooldown time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		state:         stateClosed,
		failThreshold: failThreshold,
		cooldown:      cooldown,
	}
}

func (cb *CircuitBreaker) execute(fn func() error) error {
	cb.mu.Lock()
	now := time.Now()
	switch cb.state {
	case stateOpen:
		if now.Before(cb.openUntil) {
			cb.mu.Unlock()
			return errCircuitOpen // 冷却期内直接快失败，完全不发网络请求
		}
		// 冷却期到，切入半开，只放 1 个侦察兵试探
		cb.state = stateHalfOpen
	case stateHalfOpen:
		cb.mu.Unlock()
		return errCircuitOpen
	}
	generation := cb.generation
	cb.mu.Unlock()

	err := fn()

	cb.mu.Lock()
	defer cb.mu.Unlock()
	// 跳闸前已发出的请求仍可返回给调用者，结果不计入新一轮。
	if generation != cb.generation {
		return err
	}
	if err == nil {
		cb.state = stateClosed
		cb.consecutiveFails = 0
		return nil
	}
	cb.consecutiveFails++
	if cb.state == stateHalfOpen || cb.consecutiveFails >= cb.failThreshold {
		cb.generation++
		cb.state = stateOpen
		cb.openUntil = time.Now().Add(cb.cooldown)
	}
	return err
}

// Bulkhead 舱壁隔离：用带缓冲 channel 信号量把单个下游的并发槽位锁死，防止拖垮核心服务
type Bulkhead struct {
	sem chan struct{}
}

func newBulkhead(maxConcurrent int) *Bulkhead {
	return &Bulkhead{sem: make(chan struct{}, maxConcurrent)}
}

func (b *Bulkhead) tryRun(fn func() error) error {
	select {
	case b.sem <- struct{}{}:
		defer func() { <-b.sem }()
		return fn()
	default:
		return errBulkheadFull // 槽位已满立刻快速失败走降级，绝不排队卡死调用方
	}
}

func demoCircuitBreaker() {
	fmt.Println("=== 1. 熔断器三态机演练（连续失败 3 次跳闸，冷却 120ms 后半开探活恢复）===")
	cb := newCircuitBreaker(3, 120*time.Millisecond)
	downstreamHealthy := false

	callDownstream := func(id int) {
		err := cb.execute(func() error {
			if !downstreamHealthy {
				return errors.New("503 logistics unavailable")
			}
			return nil
		})
		switch {
		case err == nil:
			fmt.Printf("  请求 #%d -> 下游 200 OK（熔断器 CLOSED）\n", id)
		case errors.Is(err, errCircuitOpen):
			fmt.Printf("  请求 #%d -> [熔断拦截快失败] 走降级返回默认运费 ¥10（0 网络耗时）\n", id)
		default:
			fmt.Printf("  请求 #%d -> 下游报错: %v\n", id, err)
		}
	}

	// 1~3 次连续失败 -> 触发跳闸 OPEN
	for i := 1; i <= 3; i++ {
		callDownstream(i)
	}
	// 4~5 次在冷却期内 -> 直接快失败走降级
	callDownstream(4)
	callDownstream(5)

	// 等冷却期满，下游恢复健康 -> 第 6 次作为侦察兵 HALF-OPEN 探活成功 -> 切回 CLOSED
	time.Sleep(130 * time.Millisecond)
	downstreamHealthy = true
	fmt.Println("  -- 冷却 120ms 到期且下游恢复 --")
	callDownstream(6)
	callDownstream(7)
	fmt.Println()
}

func demoBulkheadIsolation() {
	fmt.Println("=== 2. 舱壁隔离演练：推荐服务卡成 150ms 慢接口，观察独立下单槽位 ===")
	recommendWall := newBulkhead(3) // 非核心推荐服务只给 3 个并发槽位
	orderWall := newBulkhead(10)    // 核心下单服务独享 10 个独立槽位

	var recOK, recDegraded, orderOK atomic.Int64
	var wg sync.WaitGroup

	// 10 个并发打慢推荐服务：只放 3 个真正进下游，其余 7 个瞬间走空列表降级
	for range 10 {
		wg.Go(func() {
			err := recommendWall.tryRun(func() error {
				time.Sleep(150 * time.Millisecond) // 模拟推荐服务卡顿
				return nil
			})
			if errors.Is(err, errBulkheadFull) {
				recDegraded.Add(1)
			} else {
				recOK.Add(1)
			}
		})
	}

	// 与此同时 10 个核心下单并发进来：走自己独立隔舱，10ms 全部成功！
	orderStart := time.Now()
	var orderWG sync.WaitGroup
	for range 10 {
		orderWG.Go(func() {
			err := orderWall.tryRun(func() error {
				time.Sleep(10 * time.Millisecond)
				return nil
			})
			if err == nil {
				orderOK.Add(1)
			}
		})
	}
	orderWG.Wait()
	orderCost := time.Since(orderStart).Round(time.Millisecond)
	wg.Wait()

	fmt.Printf("  非核心推荐（限 3 槽，下游卡 150ms）：通过=%d，舱壁快降级=%d\n", recOK.Load(), recDegraded.Load())
	fmt.Printf("  核心下单（独立 10 槽，正常 10ms）：成功=%d/10，总耗时=%v\n", orderOK.Load(), orderCost)
}

func main() {
	demoCircuitBreaker()
	demoBulkheadIsolation()
}
