package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
)

const maxFrameBytes = 1 << 20 // 1 MiB 安全上限，防止恶意超大长度头把服务端内存打爆 (OOM)

// writeFrame Length-Prefixed 封包：[4 字节大端长度头] + [消息体字节]
func writeFrame(w io.Writer, payload []byte) error {
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// readFrame 用 io.ReadFull 精准按长度读齐一帧，同时解决「粘包」和「拆包/半包」
func readFrame(r io.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n > maxFrameBytes {
		return nil, fmt.Errorf("frame too large: %d bytes", n)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		// 已读完合法的非零长度头，但正文 0 字节就遇到对端关闭时，io.ReadFull 会返回 io.EOF；
		// 需转为 io.ErrUnexpectedEOF，避免调用方把它和帧边界处的正常关闭混为一谈。
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return payload, nil
}

// demoRawTCPGluing 反例：裸 TCP 连续发 5 条消息，接收端直接 Read 现场复现粘包
func demoRawTCPGluing() {
	fmt.Println("=== 1. 反例：裸 TCP 连续 Write 5 条 JSON，服务端直接 Read 复现粘包 ===")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	var wg sync.WaitGroup
	wg.Go(func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		buf := make([]byte, 256)
		readNum := 0
		for {
			n, err := conn.Read(buf)
			if n > 0 {
				readNum++
				fmt.Printf("  [裸 Read #%d] 一次读到 %d 字节 -> %s\n", readNum, n, string(buf[:n]))
			}
			if err != nil {
				return
			}
		}
	})

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	for i := 1; i <= 5; i++ {
		msg := fmt.Sprintf(`{"order_id":%d}`, 1000+i)
		_, _ = conn.Write([]byte(msg))
	}
	conn.Close()
	wg.Wait()
	fmt.Println()
}

// demoLengthPrefixed 正例：4 字节长度头 + io.ReadFull，同时验证连续小包（防粘包）和超大包（防拆包）
func demoLengthPrefixed() {
	fmt.Println("=== 2. 正例：4 字节长度头 + io.ReadFull（5 条连续小包 + 1 条 12KB 大包）===")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	var wg sync.WaitGroup
	wg.Go(func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		reader := bufio.NewReader(conn)
		frameIdx := 0
		for {
			payload, err := readFrame(reader)
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				log.Printf("readFrame err: %v", err)
				return
			}
			frameIdx++
			preview := string(payload)
			if len(preview) > 48 {
				preview = preview[:32] + "...(省略)..." + preview[len(preview)-12:]
			}
			fmt.Printf("  [完整帧 #%d] 长度=%5d 字节 -> %s\n", frameIdx, len(payload), preview)
		}
	})

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	for i := 1; i <= 5; i++ {
		msg := fmt.Sprintf(`{"order_id":%d}`, 1000+i)
		if err := writeFrame(conn, []byte(msg)); err != nil {
			log.Fatalf("writeFrame: %v", err)
		}
	}
	// 再发一条 12KB 大消息（远超单个 TCP 报文 1460B MSS），验证跨多包拆分后仍能完整拼齐
	bigPayload := fmt.Sprintf(`{"order_id":9999,"detail":"%s"}`, strings.Repeat("A", 12000))
	if err := writeFrame(conn, []byte(bigPayload)); err != nil {
		log.Fatalf("write bigFrame: %v", err)
	}
	conn.Close()
	wg.Wait()
}

func main() {
	demoRawTCPGluing()
	demoLengthPrefixed()
}
