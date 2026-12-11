package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"time"

	"github.com/quic-go/quic-go"

	"tesla-voice-quic/internal/protocol"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18113", "QUIC server host:port")
	sni := flag.String("sni", "assistant-api.prd.cnn1.vn.cloud.tesla.cn", "TLS SNI hostname")
	caFile := flag.String("ca", "", "CA PEM file for verifying server cert")
	wavFile := flag.String("wav", "", "16kHz mono PCM16 WAV file to send")
	codec := flag.String("codec", "ogg", "Audio stream format: ogg (Ogg Opus via ffmpeg) or pcm (raw PCM16LE)")
	useUni := flag.Bool("uni", false, "Send audio over unidirectional QUIC stream instead of bidirectional")
	cancelMs := flag.Int("cancel-ms", 0, "If >0, send interaction_cancel after N milliseconds")
	flag.Parse()

	if *wavFile == "" {
		log.Fatal("please specify --wav")
	}

	rootCAs, err := x509.SystemCertPool()
	if err != nil || rootCAs == nil {
		rootCAs = x509.NewCertPool()
	}
	if *caFile != "" {
		pemBytes, err := os.ReadFile(*caFile)
		if err != nil {
			log.Fatalf("read ca: %v", err)
		}
		if !rootCAs.AppendCertsFromPEM(pemBytes) {
			log.Fatalf("append ca failed")
		}
	}

	tlsConf := &tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: *sni,
		RootCAs:    rootCAs,
		NextProtos: []string{"assistant-v1"},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := quic.DialAddr(ctx, *addr, tlsConf, &quic.Config{KeepAlivePeriod: 10 * time.Second})
	if err != nil {
		log.Fatalf("QUIC dial failed: %v", err)
	}
	defer conn.CloseWithError(0, "done")

	st := conn.ConnectionState().TLS
	fmt.Printf("connected alpn=%s tls=%x server=%s\n", st.NegotiatedProtocol, st.Version, st.ServerName)

	ctrl, err := conn.OpenStreamSync(ctx)
	if err != nil {
		log.Fatalf("open control stream: %v", err)
	}
	defer ctrl.Close()

	sid := fmt.Sprintf("test-%d", time.Now().Unix())
	if err := protocol.WriteJSON(ctrl, map[string]any{
		"command":         "connected",
		"session_id":      sid,
		"language":        "zh-CN",
		"gui_language":    "zh-CN",
		"vehicle_country": "CN",
		"product_release": "2026.26.6.5",
		"assistant_type":  "doubao",
		"api_level":       1,
	}); err != nil {
		log.Fatalf("send connected: %v", err)
	}

	rawAudio := *codec == "pcm"
	if err := protocol.WriteJSON(ctrl, map[string]any{
		"command":         "interaction_start",
		"session_id":      sid,
		"interaction_idx": 1,
		"language":        "zh-CN",
		"gui_language":    "zh-CN",
		"raw_audio":       rawAudio,
		"sample_rate":     16000,
		"is_dictation":    false,
		"is_wake_word":    false,
	}); err != nil {
		log.Fatalf("send interaction_start: %v", err)
	}

	// Wait for interaction_ack first.
	ackMsg, ackRaw, err := protocol.ReadJSON(ctrl)
	if err != nil {
		log.Fatalf("read interaction_ack: %v", err)
	}
	fmt.Printf("recv: %s\n", string(ackRaw))
	if ack, _ := ackMsg["interaction_ack"].(bool); !ack {
		log.Fatalf("expected interaction_ack=true, got: %s", string(ackRaw))
	}

	// Prepare audio payload (Ogg Opus or raw PCM16LE).
	var audioBytes []byte
	if *codec == "ogg" {
		cmd := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-loglevel", "error",
			"-i", *wavFile, "-c:a", "libopus", "-ar", "48000", "-ac", "1", "-f", "ogg", "pipe:1")
		audioBytes, err = cmd.Output()
		if err != nil {
			log.Fatalf("ffmpeg encode ogg opus failed: %v", err)
		}
	} else {
		cmd := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-loglevel", "error",
			"-i", *wavFile, "-f", "s16le", "-ac", "1", "-ar", "16000", "pipe:1")
		audioBytes, err = cmd.Output()
		if err != nil {
			log.Fatalf("ffmpeg decode pcm failed: %v", err)
		}
	}

	// Open audio stream and stream audio.
	var audioWriter io.WriteCloser
	if *useUni {
		audioWriter, err = conn.OpenUniStreamSync(ctx)
	} else {
		audioWriter, err = conn.OpenStreamSync(ctx)
	}
	if err != nil {
		log.Fatalf("open audio stream: %v", err)
	}

	go func() {
		defer audioWriter.Close()
		r := bytes.NewReader(audioBytes)
		chunk := make([]byte, 3200)
		start := time.Now()
		for {
			if *cancelMs > 0 && time.Since(start) >= time.Duration(*cancelMs)*time.Millisecond {
				_ = protocol.WriteJSON(ctrl, map[string]any{
					"command":         "interaction_cancel",
					"session_id":      sid,
					"interaction_idx": 1,
					"overruns":        0,
					"underruns":       0,
				})
				fmt.Println("sent interaction_cancel")
				return
			}
			n, rerr := r.Read(chunk)
			if n > 0 {
				if _, werr := audioWriter.Write(chunk[:n]); werr != nil {
					return
				}
			}
			if rerr != nil {
				return
			}
			time.Sleep(40 * time.Millisecond)
		}
	}()

	if *cancelMs > 0 {
		time.Sleep(time.Duration(*cancelMs+300) * time.Millisecond)
		fmt.Println("cancel test completed")
		return
	}

	// Read utterance drafts, final utterance, and response.
	for {
		msg, raw, err := protocol.ReadJSON(ctrl)
		if err != nil {
			log.Fatalf("read control reply: %v", err)
		}
		fmt.Printf("recv: %s\n", string(raw))
		if resp, ok := msg["response"].(string); ok && resp != "" {
			b, _ := json.Marshal(msg)
			fmt.Printf("final_response_ok: %s\n", string(b))
			return
		}
		if rerr, ok := msg["remote_error"].(string); ok && rerr != "" {
			log.Fatalf("remote_error: %s", rerr)
		}
	}
}
