package main

import (
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync"
	"time"
)

func tlsVersionName(v uint16) string {
	switch v {
	case tls.VersionTLS12:
		return "TLS 1.2"
	case tls.VersionTLS13:
		return "TLS 1.3"
	default:
		return fmt.Sprintf("0x%x", v)
	}
}

func doTracedRequest(client *http.Client, url, label string) {
	// httptrace.ClientTrace 的回调可能在不同 goroutine 上并发触发（甚至在请求结束后触发），
	// 且双栈拨号可能同时发起多次 ConnectStart，因此使用互斥锁与按连接地址区分的计时表保护。
	var (
		mu                                      sync.Mutex
		dnsStart, tlsStart, wroteReq            time.Time
		connStarts                              = make(map[string]time.Time)
		dnsDur, tcpDur, tlsDur, ttfbDur         time.Duration
		reused, wasIdle                         bool
		tlsVer                                  string
	)

	trace := &httptrace.ClientTrace{
		DNSStart: func(_ httptrace.DNSStartInfo) {
			mu.Lock()
			dnsStart = time.Now()
			mu.Unlock()
		},
		DNSDone: func(_ httptrace.DNSDoneInfo) {
			mu.Lock()
			if !dnsStart.IsZero() {
				dnsDur = time.Since(dnsStart)
			}
			mu.Unlock()
		},
		ConnectStart: func(network, addr string) {
			mu.Lock()
			connStarts[network+"/"+addr] = time.Now()
			mu.Unlock()
		},
		ConnectDone: func(network, addr string, err error) {
			mu.Lock()
			if startAt, ok := connStarts[network+"/"+addr]; ok {
				delete(connStarts, network+"/"+addr)
				if err == nil {
					tcpDur = time.Since(startAt)
				}
			}
			mu.Unlock()
		},
		TLSHandshakeStart: func() {
			mu.Lock()
			tlsStart = time.Now()
			mu.Unlock()
		},
		TLSHandshakeDone: func(cs tls.ConnectionState, err error) {
			mu.Lock()
			if !tlsStart.IsZero() {
				tlsDur = time.Since(tlsStart)
			}
			if err == nil {
				tlsVer = tlsVersionName(cs.Version)
			}
			mu.Unlock()
		},
		GotConn: func(info httptrace.GotConnInfo) {
			mu.Lock()
			reused = info.Reused
			wasIdle = info.WasIdle
			mu.Unlock()
		},
		WroteRequest: func(_ httptrace.WroteRequestInfo) {
			mu.Lock()
			wroteReq = time.Now()
			mu.Unlock()
		},
		GotFirstResponseByte: func() {
			mu.Lock()
			if !wroteReq.IsZero() {
				ttfbDur = time.Since(wroteReq)
			}
			mu.Unlock()
		},
	}

	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		log.Fatalf("new request: %v", err)
	}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))

	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		log.Fatalf("do request: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	total := time.Since(start)

	mu.Lock()
	gotReused, gotWasIdle := reused, wasIdle
	gotTLSVer := tlsVer
	gotDNSDur, gotTCPDur, gotTLSDur, gotTTFBDur := dnsDur, tcpDur, tlsDur, ttfbDur
	mu.Unlock()

	if gotTLSVer == "" {
		gotTLSVer = "(复用免握手)"
	}
	fmt.Printf("  [%s]\n", label)
	fmt.Printf("    连接复用=%-5v (来自空闲池=%-5v) | TLS=%s\n", gotReused, gotWasIdle, gotTLSVer)
	fmt.Printf("    DNS=%-8v | TCP=%-8v | TLS=%-8v | 写完至首字节=%-8v | 总耗时=%v\n",
		gotDNSDur.Round(time.Microsecond),
		gotTCPDur.Round(time.Microsecond),
		gotTLSDur.Round(time.Microsecond),
		gotTTFBDur.Round(time.Microsecond),
		total.Round(time.Microsecond),
	)
}

func main() {
	// 启动本地真实 HTTPS 测试服务，模拟下游支付网关处理耗时 15ms
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(15 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"paid":true}`))
	}))
	defer srv.Close()

	client := srv.Client() // 已信任本地自签测试证书，并自带默认 Keep-Alive Transport

	fmt.Println("=== 使用 net/http/httptrace 拆解本地 HTTPS 请求逐段耗时 ===")
	doTracedRequest(client, srv.URL, "第 1 次请求（冷建连：TCP + TLS 握手）")
	doTracedRequest(client, srv.URL, "第 2 次请求（复用同一条长连接）")
}
