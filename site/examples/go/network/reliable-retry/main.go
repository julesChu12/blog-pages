package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// retryBudget 重试预算（令牌桶思想）：每次正常请求补充少量重试额度，大面积故障时自动熔断重试，防重试风暴
type retryBudget struct {
	mu       sync.Mutex
	tokens   float64
	maxToken float64
	ratio    float64 // 如 0.2 表示最多允许 20% 的额外重试流量
}

func newRetryBudget(initial, maxToken, ratio float64) *retryBudget {
	return &retryBudget{tokens: initial, maxToken: maxToken, ratio: ratio}
}

func (b *retryBudget) recordRequest() {
	b.mu.Lock()
	b.tokens = min(b.maxToken, b.tokens+b.ratio)
	b.mu.Unlock()
}

func (b *retryBudget) allowRetry() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

// isRetryableStatus 只重试瞬态服务端/限流错误；400/401/403/404 业务参数错绝不重试
func isRetryableStatus(code int) bool {
	return code == http.StatusTooManyRequests ||
		code == http.StatusBadGateway ||
		code == http.StatusServiceUnavailable ||
		code == http.StatusGatewayTimeout
}

// fullJitterBackoff 指数退避 + Full Jitter 随机抖动，打散并发请求防齐步惊群
func fullJitterBackoff(attempt int, base, maxDelay time.Duration) time.Duration {
	exp := min(base<<attempt, maxDelay)
	if exp <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(exp) + 1))
}

const maxResponseBytes = 1 << 20

var errResponseTooLarge = errors.New("response exceeds 1 MiB")

func transientNetworkError(err error) bool {
	var netErr net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) ||
		(errors.As(err, &netErr) && netErr.Timeout())
}

// doWithRetry 为同一请求重建 Body。支付 POST 仅用于支持幂等账本的接口。
func doWithRetry(
	ctx context.Context,
	client *http.Client,
	budget *retryBudget,
	request *http.Request,
	maxAttempts int,
	baseBackoff time.Duration,
	maxBackoff time.Duration,
) (statusCode int, body []byte, attempts int, err error) {
	if budget != nil {
		budget.recordRequest()
	}

	for attempt := range maxAttempts {
		if err := ctx.Err(); err != nil {
			return 0, nil, attempts, err
		}
		attempts++

		req := request.Clone(ctx)
		if attempt > 0 && request.Body != nil {
			req.Body, err = request.GetBody()
			if err != nil {
				return 0, nil, attempt, err
			}
		}
		statusCode = 0
		resp, reqErr := client.Do(req)
		if reqErr == nil {
			data, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
			resp.Body.Close()
			statusCode = resp.StatusCode
			if len(data) > maxResponseBytes {
				return statusCode, nil, attempts, errResponseTooLarge
			}
			if readErr == nil && !isRetryableStatus(statusCode) {
				return statusCode, data, attempts, nil
			}
			if readErr != nil {
				reqErr = readErr
			} else {
				reqErr = fmt.Errorf("retryable http status %d", statusCode)
			}
			if readErr != nil && !transientNetworkError(readErr) {
				return statusCode, nil, attempts, readErr
			}
		} else if !transientNetworkError(reqErr) {
			return 0, nil, attempts, reqErr
		}

		// 若外层总截止时间已到，立刻收手，绝不再重试
		if ctx.Err() != nil {
			return statusCode, nil, attempts, ctx.Err()
		}
		replayable := req.Method == http.MethodGet || req.Method == http.MethodHead ||
			(req.Method == http.MethodPost && req.Header.Get("Idempotency-Key") != "")
		if !replayable || (request.Body != nil && request.GetBody == nil) || attempt == maxAttempts-1 {
			return statusCode, nil, attempts, reqErr
		}
		if budget != nil && !budget.allowRetry() {
			return statusCode, nil, attempts, fmt.Errorf("retry budget exhausted: %w", reqErr)
		}

		// 关键：退避等待必须用 select 监听 ctx.Done()，绝不能裸写 time.Sleep！
		wait := fullJitterBackoff(attempt, baseBackoff, maxBackoff)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return statusCode, nil, attempts, ctx.Err()
		case <-timer.C:
		}
	}
	return statusCode, nil, attempts, errors.New("unreachable")
}

// 示例使用固定的本地 URL。
func newRequest(method, url string, body io.Reader) *http.Request {
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		panic(err)
	}
	return req
}

func main() {
	// 模拟下游支付网关：支持 Idempotency-Key 幂等防重扣
	var (
		ledgerMu    sync.Mutex
		paidLedger  = make(map[string]string)
		realCharges atomic.Int64
		payHit      atomic.Int64
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/pay":
			idemKey := r.Header.Get("Idempotency-Key")
			if idemKey == "" {
				http.Error(w, "missing Idempotency-Key", http.StatusBadRequest)
				return
			}
			hit := payHit.Add(1)
			if hit == 1 {
				// 第 1 次：模拟网关瞬态 503 过载
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			// 第 2 次及以后：检查 Idempotency-Key 幂等防重扣！
			ledgerMu.Lock()
			receipt, exists := paidLedger[idemKey]
			if !exists {
				realCharges.Add(1)
				receipt = fmt.Sprintf(`{"idem_key":"%s","status":"PAID","charge_no":%d}`, idemKey, realCharges.Load())
				paidLedger[idemKey] = receipt
			}
			ledgerMu.Unlock()

			if hit == 2 {
				// 第 2 次故意在「扣款落库成功之后」返回 504（模拟回包超时），考验第 3 次重试是否重扣！
				w.WriteHeader(http.StatusGatewayTimeout)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(receipt))

		case "/bad-param":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"insufficient_balance"}`))

		case "/always-503":
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	client := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     30 * time.Second,
		},
	}

	// 1. 瞬态 503 + 扣款后回包 504 + 带 Idempotency-Key 第 3 次重试拿回原回执（仅真实扣款 1 次！）
	fmt.Println("=== 1. POST 扣款重试（第 1 次 503、第 2 次扣款后回包 504、第 3 次带 Idempotency-Key 幂等返回）===")
	ctx1, cancel1 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel1()
	payRequest := newRequest(http.MethodPost, srv.URL+"/pay", bytes.NewReader([]byte(`{"order":9001,"amount":9900}`)))
	payRequest.Header.Set("Idempotency-Key", "pay-order-9001")
	code, body, attempts, err := doWithRetry(ctx1, client, nil, payRequest, 4, 20*time.Millisecond, 200*time.Millisecond)
	if err != nil {
		log.Fatalf("case 1 err: %v", err)
	}
	fmt.Printf("  结果：HTTP=%d 尝试=%d 次 真实扣款=%d 次（绝不重扣！） 回执=%s\n\n",
		code, attempts, realCharges.Load(), string(body))

	// 2. 400 永久业务错误：绝不重试
	fmt.Println("=== 2. 400 永久业务错误（余额不足）：命中分类立刻返回，尝试 1 次不重试 ===")
	code, body, attempts, err = doWithRetry(context.Background(), client, nil, newRequest(http.MethodPost, srv.URL+"/bad-param", nil), 4, 20*time.Millisecond, 200*time.Millisecond)
	fmt.Printf("  结果：HTTP=%d 尝试=%d 次 err=%v body=%s\n\n", code, attempts, err, string(body))

	// 3. 受总截止时间（120ms）严格约束：退避等待中途立刻被 ctx 取消唤醒
	fmt.Println("=== 3. 总截止时间 120ms 约束（单次退避上限 600ms，验证 select <-ctx.Done() 准时止损）===")
	ctx3, cancel3 := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel3()
	start := time.Now()
	_, _, attempts, err = doWithRetry(ctx3, client, nil, newRequest(http.MethodGet, srv.URL+"/always-503", nil), 5, 250*time.Millisecond, 600*time.Millisecond)
	fmt.Printf("  结果：尝试=%d 次 实际耗时=%v err=%v\n\n", attempts, time.Since(start).Round(time.Millisecond), err)

	// 4. 重试预算（Retry Budget = 20%）防重试风暴：20 并发打挂掉的下游，总重试被死死压在预算内
	fmt.Println("=== 4. 重试预算（20%）防风暴：20 个并发请求全遇 503 ===")
	budget := newRetryBudget(0, 10, 0.2) // 20 次请求共产生 4 次重试预算，而不是 20×3=60 次放大！
	var totalAttempts, budgetBlocked atomic.Int64
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			_, _, a, e := doWithRetry(context.Background(), client, budget, newRequest(http.MethodGet, srv.URL+"/always-503", nil), 4, 5*time.Millisecond, 20*time.Millisecond)
			totalAttempts.Add(int64(a))
			if e != nil && bytes.Contains([]byte(e.Error()), []byte("retry budget exhausted")) {
				budgetBlocked.Add(1)
			}
		})
	}
	wg.Wait()
	fmt.Printf("  20 个并发失败请求：若无预算将打向服务端 80 次；开 20%% 预算后实际仅发出 %d 次（其中 %d 个请求因预算耗尽而停止）\n",
		totalAttempts.Load(), budgetBlocked.Load())
}
