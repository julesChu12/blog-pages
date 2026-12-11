package main

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"
)

type poolStats struct {
	newConns    atomic.Int64
	reusedConns atomic.Int64
}

func runBurst(client *http.Client, url string, workers, waves int, drainBody bool) (newC, reusedC int64) {
	var st poolStats
	for range waves {
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				trace := &httptrace.ClientTrace{
					GotConn: func(info httptrace.GotConnInfo) {
						if info.Reused {
							st.reusedConns.Add(1)
						} else {
							st.newConns.Add(1)
						}
					},
				}
				req, err := http.NewRequest(http.MethodGet, url, nil)
				if err != nil {
					return
				}
				req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
				resp, err := client.Do(req)
				if err != nil {
					return
				}
				if drainBody {
					// 关键：把响应体彻底读干后再 Close，连接才能安全放回空闲池复用！
					_, _ = io.Copy(io.Discard, resp.Body)
				}
				resp.Body.Close()
			})
		}
		wg.Wait()
	}
	return st.newConns.Load(), st.reusedConns.Load()
}

// demoStaleIdleEOF 观察服务端空闲回收后下一次 POST 的结果
func demoStaleIdleEOF() {
	fmt.Println("=== 4. 观察空闲回收边界：客户端 IdleConnTimeout(30s) > 服务端 IdleTimeout(120ms) ===")
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	srv.Config.IdleTimeout = 120 * time.Millisecond // 服务端 120ms 就主动断空闲连接
	srv.Start()
	defer srv.Close()

	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			MaxIdleConnsPerHost: 10,
			IdleConnTimeout:     30 * time.Second, // 远大于服务端 120ms！
		},
	}

	// 第 1 次 POST 建连并放回空闲池
	resp, err := client.Post(srv.URL, "application/json", bytes.NewBufferString(`{"order":1}`))
	if err != nil {
		log.Fatalf("first post: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	// 刚好卡在服务端刚发 FIN 关连接的临界窗口再发非幂等 POST
	failed := 0
	for range 5 {
		time.Sleep(125 * time.Millisecond)
		r2, err := client.Post(srv.URL, "application/json", bytes.NewBufferString(`{"order":2}`))
		if err != nil {
			failed++
			fmt.Printf("  POST 请求失败: %v\n", err)
			continue
		}
		_, _ = io.Copy(io.Discard, r2.Body)
		r2.Body.Close()
	}
	if failed == 0 {
		fmt.Println("  本轮 5 次 POST 均成功。")
	}
	fmt.Println("  较短的客户端空闲超时可降低复用到刚关闭连接的概率。")
}

func main() {
	// 返回 8KB 响应体，模拟真实业务 JSON，确保未读干时内核缓冲仍有残留字节
	payload := bytes.Repeat([]byte("a"), 8192)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(3 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	const (
		workers = 20
		waves   = 5 // 共 100 次并发请求
		total   = workers * waves
	)

	// 场景 1：照搬默认 Transport（MaxIdleConnsPerHost = 2！）
	defaultClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: http.DefaultTransport.(*http.Transport).Clone(),
	}
	n1, r1 := runBurst(defaultClient, srv.URL, workers, waves, true)
	fmt.Printf("=== 1. 默认配置 (MaxIdleConnsPerHost=2) 跑 %d 次并发请求 ===\n", total)
	fmt.Printf("  新建 TCP 连接 = %3d 次 | 复用连接 = %3d 次 | 复用率 = %.0f%%\n\n",
		n1, r1, float64(r1)*100/float64(total))

	// 场景 2：池子调大了，但代码只调 resp.Body.Close()、忘了先读干 Body！
	noDrainClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     30 * time.Second,
		},
	}
	n2, r2 := runBurst(noDrainClient, srv.URL, workers, waves, false)
	fmt.Printf("=== 2. 池子调大到 64，但只 Close() 不读完 resp.Body 跑 %d 次 ===\n", total)
	fmt.Printf("  新建 TCP 连接 = %3d 次 | 复用连接 = %3d 次 | 复用率 = %.0f%%\n\n",
		n2, r2, float64(r2)*100/float64(total))

	// 场景 3：生产正确姿势（调大 MaxIdleConnsPerHost + 读干 Body 再 Close）
	goodClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     30 * time.Second,
		},
	}
	n3, r3 := runBurst(goodClient, srv.URL, workers, waves, true)
	fmt.Printf("=== 3. 读完响应体并扩大空闲池 (MaxIdleConnsPerHost=64 + 读干 Body 再 Close) 跑 %d 次 ===\n", total)
	fmt.Printf("  新建 TCP 连接 = %3d 次 | 复用连接 = %3d 次 | 复用率 = %.0f%%\n\n",
		n3, r3, float64(r3)*100/float64(total))

	demoStaleIdleEOF()
}
