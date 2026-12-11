package main

import (
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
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
	var (
		dnsStart, connStart, tlsStart, wroteReq time.Time
		dnsDur, tcpDur, tlsDur, ttfbDur         time.Duration
		reused, wasIdle                         bool
		tlsVer                                  string
	)

	trace := &httptrace.ClientTrace{
		DNSStart: func(_ httptrace.DNSStartInfo) { dnsStart = time.Now() },
		DNSDone:  func(_ httptrace.DNSDoneInfo) { dnsDur = time.Since(dnsStart) },
		ConnectStart: func(_, _ string) {
			connStart = time.Now()
		},
		ConnectDone: func(_, _ string, _ error) {
			tcpDur = time.Since(connStart)
		},
		TLSHandshakeStart: func() { tlsStart = time.Now() },
		TLSHandshakeDone: func(cs tls.ConnectionState, _ error) {
			tlsDur = time.Since(tlsStart)
			tlsVer = tlsVersionName(cs.Version)
		},
		GotConn: func(info httptrace.GotConnInfo) {
			reused = info.Reused
			wasIdle = info.WasIdle
		},
		WroteRequest: func(_ httptrace.WroteRequestInfo) {
			wroteReq = time.Now()
		},
		GotFirstResponseByte: func() {
			ttfbDur = time.Since(wroteReq)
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

	if tlsVer == "" {
		tlsVer = "(复用免握手)"
	}
	fmt.Printf("  [%s]\n", label)
	fmt.Printf("    连接复用=%-5v (来自空闲池=%-5v) | TLS=%s\n", reused, wasIdle, tlsVer)
	fmt.Printf("    DNS=%-8v | TCP=%-8v | TLS=%-8v | 写完至首字节=%-8v | 总耗时=%v\n",
		dnsDur.Round(time.Microsecond),
		tcpDur.Round(time.Microsecond),
		tlsDur.Round(time.Microsecond),
		ttfbDur.Round(time.Microsecond),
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
