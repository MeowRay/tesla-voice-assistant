package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go"

	"tesla-voice-quic/internal/protocol"
)

const (
	alpnProto         = "assistant-v1"
	pcmRate           = 16000
	pcmChunkBytes     = 3200 // 100 ms @ 16 kHz mono PCM16LE
	maxTurnAudio      = 30 * pcmRate * 2
	vadStartRMS       = 260.0 // voice onset RMS threshold (16-bit PCM)
	vadContRMS        = 210.0 // ongoing voice RMS threshold
	preRollChunks     = 5     // 500 ms pre-roll before VAD trigger
	vadSilenceCommit  = 550 * time.Millisecond
	vadDraftQuiet     = 450 * time.Millisecond
	fallbackQuietDur  = 950 * time.Millisecond
	noDraftSilenceDur = 900 * time.Millisecond
)

type certReloader struct {
	certPath string
	keyPath  string

	mu        sync.RWMutex
	cert      *tls.Certificate
	certMtime time.Time
	keyMtime  time.Time
}

func newCertReloader(certPath, keyPath string) (*certReloader, error) {
	cr := &certReloader{certPath: certPath, keyPath: keyPath}
	if _, err := cr.loadIfChanged(); err != nil {
		return nil, err
	}
	return cr, nil
}

func (cr *certReloader) loadIfChanged() (*tls.Certificate, error) {
	ci, err := os.Stat(cr.certPath)
	if err != nil {
		return nil, err
	}
	ki, err := os.Stat(cr.keyPath)
	if err != nil {
		return nil, err
	}
	cr.mu.RLock()
	if cr.cert != nil && ci.ModTime().Equal(cr.certMtime) && ki.ModTime().Equal(cr.keyMtime) {
		c := cr.cert
		cr.mu.RUnlock()
		return c, nil
	}
	cr.mu.RUnlock()

	cr.mu.Lock()
	defer cr.mu.Unlock()
	c, err := tls.LoadX509KeyPair(cr.certPath, cr.keyPath)
	if err != nil {
		return nil, err
	}
	cr.cert = &c
	cr.certMtime = ci.ModTime()
	cr.keyMtime = ki.ModTime()
	log.Printf("loaded TLS keypair from %s", cr.certPath)
	return cr.cert, nil
}

func (cr *certReloader) GetCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	return cr.loadIfChanged()
}

type interaction struct {
	sessionID      string
	interactionIdx int
	rawAudio       bool
	sampleRate     int
	isDictation    bool
	chatMode       bool
	language       string
	city           string
	vin            string
	vehicleType    string
	parked         string
	ctx            context.Context
	cancel         context.CancelFunc
	startedAt      time.Time
}

type connState struct {
	id         uint64
	remoteAddr string
	wsURL      string
	rtCfg      realtimeConfig
	ble        *bleClient
	ha         *haClient
	webSearch  *webSearchClient
	vin        string
	conn       *quic.Conn

	ctrlMu     sync.Mutex
	ctrlStream *quic.Stream

	mu              sync.Mutex
	sessionID       string
	vehicleType     string
	parked          string
	active          *interaction
	interactionCond *sync.Cond

	replyEndCh chan struct{}
}

func newConnState(id uint64, conn *quic.Conn, wsURL string, rtCfg realtimeConfig, ble *bleClient, ha *haClient, wsClient *webSearchClient, clientVIN string) *connState {
	cs := &connState{
		id:         id,
		remoteAddr: conn.RemoteAddr().String(),
		wsURL:      wsURL,
		rtCfg:      rtCfg,
		ble:        ble,
		ha:         ha,
		webSearch:  wsClient,
		vin:        clientVIN,
		conn:       conn,
		replyEndCh: make(chan struct{}, 1),
	}
	cs.interactionCond = sync.NewCond(&cs.mu)
	return cs
}

func (cs *connState) currentToolContext(it *interaction) bleToolContext {
	cs.mu.Lock()
	parked := cs.parked
	cs.mu.Unlock()
	vin := cs.vin
	if vin == "" && it != nil {
		vin = it.vin
	}
	if parked == "" && it != nil {
		parked = it.parked
	}
	return bleToolContext{VIN: vin, Parked: parked}
}

func (cs *connState) setControlStream(s *quic.Stream) {
	cs.ctrlMu.Lock()
	cs.ctrlStream = s
	cs.ctrlMu.Unlock()
}

func (cs *connState) sendControl(msg map[string]any) error {
	cs.ctrlMu.Lock()
	defer cs.ctrlMu.Unlock()
	if cs.ctrlStream == nil {
		return errors.New("control stream not ready")
	}
	_ = cs.ctrlStream.SetWriteDeadline(time.Now().Add(10 * time.Second))
	b, _ := json.Marshal(msg)
	log.Printf("[conn=%d] CTRL -> %s", cs.id, string(b))
	return protocol.WriteJSON(cs.ctrlStream, msg)
}

func (cs *connState) signalReplyEnd() {
	select {
	case cs.replyEndCh <- struct{}{}:
	default:
	}
}

func (cs *connState) resetReplyEnd() {
	for {
		select {
		case <-cs.replyEndCh:
		default:
			return
		}
	}
}

func pcmRMS(chunk []byte) float64 {
	n := len(chunk) / 2
	if n == 0 {
		return 0
	}
	var sum float64
	for i := 0; i < n*2; i += 2 {
		s := int16(binary.LittleEndian.Uint16(chunk[i : i+2]))
		f := float64(s)
		sum += f * f
	}
	return math.Sqrt(sum / float64(n))
}

func summarizeControlMsg(msg map[string]any, raw []byte) string {
	if len(raw) <= 600 {
		return string(raw)
	}
	trimmed := make(map[string]any, len(msg))
	for k, v := range msg {
		switch k {
		case "app_names":
			if m, ok := v.(map[string]any); ok {
				trimmed[k] = fmt.Sprintf("<%d apps>", len(m))
			} else {
				trimmed[k] = "<omitted>"
			}
		case "vehicle_context":
			if m, ok := v.(map[string]any); ok {
				trimmed[k] = fmt.Sprintf("<%d ctx keys>", len(m))
			} else {
				trimmed[k] = "<omitted>"
			}
		default:
			trimmed[k] = v
		}
	}
	b, err := json.Marshal(trimmed)
	if err != nil {
		return string(raw[:300]) + " ... " + string(raw[len(raw)-250:])
	}
	return string(b)
}

// replyAudioStreamer pipes raw 24 kHz mono PCM16LE chunks straight through a live ffmpeg
// libopus encoder (20 ms frames, 20 ms Ogg pages) into a server-initiated QUIC uni-stream.
type replyAudioStreamer struct {
	cs          *connState
	ctx         context.Context
	cancel      context.CancelFunc
	inRate      int
	outRate     int
	cmd         *exec.Cmd
	stdin       io.WriteCloser
	uni         *quic.SendStream
	copyDone    chan struct{}
	oggWritten  atomic.Int64
	pcmWritten  atomic.Int64
	closed      bool
	startedAt   time.Time
}

func newReplyAudioStreamer(parentCtx context.Context, cs *connState, inRate, outRate int) (*replyAudioStreamer, error) {
	if inRate <= 0 {
		inRate = 24000
	}
	switch outRate {
	case 8000, 12000, 16000, 24000, 48000:
	default:
		outRate = 24000
	}
	ctx, cancel := context.WithTimeout(parentCtx, 45*time.Second)

	cs.resetReplyEnd()
	uni, err := cs.conn.OpenUniStreamSync(ctx)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("open server uni stream: %w", err)
	}

	cmd := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-loglevel", "error",
		"-f", "s16le", "-ar", strconv.Itoa(inRate), "-ac", "1", "-i", "pipe:0",
		"-c:a", "libopus", "-ar", strconv.Itoa(outRate), "-ac", "1", "-b:a", "32k",
		"-frame_duration", "20", "-page_duration", "20000", "-flush_packets", "1",
		"-f", "ogg", "pipe:1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		_ = uni.Close()
		cancel()
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		_ = uni.Close()
		cancel()
		return nil, err
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf
	if err := cmd.Start(); err != nil {
		_ = uni.Close()
		cancel()
		return nil, err
	}

	st := &replyAudioStreamer{
		cs:        cs,
		ctx:       ctx,
		cancel:    cancel,
		inRate:    inRate,
		outRate:   outRate,
		cmd:       cmd,
		stdin:     stdin,
		uni:       uni,
		copyDone:  make(chan struct{}),
		startedAt: time.Now(),
	}

	go func() {
		defer close(st.copyDone)
		buf := make([]byte, 4096)
		for {
			n, rerr := stdout.Read(buf)
			if n > 0 {
				_ = uni.SetWriteDeadline(time.Now().Add(10 * time.Second))
				wn, werr := uni.Write(buf[:n])
				st.oggWritten.Add(int64(wn))
				if werr != nil {
					log.Printf("[conn=%d] stream uni id=%d write err: %v", cs.id, uni.StreamID(), werr)
					break
				}
			}
			if rerr != nil {
				break
			}
		}
		_ = uni.Close()
		if err := cmd.Wait(); err != nil && ctx.Err() == nil && stderrBuf.Len() > 0 {
			log.Printf("[conn=%d] reply ffmpeg exit err=%v stderr=%s", cs.id, err, stderrBuf.String())
		}
	}()

	log.Printf("[conn=%d] streaming reply uni id=%d opened (%d Hz -> %d Hz 20ms Ogg Opus)", cs.id, uni.StreamID(), inRate, outRate)
	return st, nil
}

func (st *replyAudioStreamer) WritePCM(pcm []byte) error {
	if len(pcm) == 0 || st.closed {
		return nil
	}
	n, err := st.stdin.Write(pcm)
	st.pcmWritten.Add(int64(n))
	return err
}

func (st *replyAudioStreamer) Close() time.Duration {
	if st.closed {
		return 0
	}
	st.closed = true
	_ = st.stdin.Close()
	select {
	case <-st.copyDone:
	case <-time.After(10 * time.Second):
	}
	st.cancel()
	pcmB := st.pcmWritten.Load()
	oggB := st.oggWritten.Load()
	dur := time.Duration(float64(pcmB) / float64(st.inRate*2) * float64(time.Second))
	log.Printf("[conn=%d] streaming reply uni id=%d finished pcm=%dB ogg=%dB est_dur=%s wall=%s",
		st.cs.id, st.uni.StreamID(), pcmB, oggB, dur.Round(time.Millisecond), time.Since(st.startedAt).Round(time.Millisecond))
	return dur
}

func (cs *connState) startInteraction(parentCtx context.Context, msg map[string]any) *interaction {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	if cs.active != nil {
		cs.active.cancel()
	}

	sid := strField(msg, "session_id")
	if sid == "" {
		sid = cs.sessionID
	} else {
		cs.sessionID = sid
	}
	idx := intField(msg, "interaction_idx", 1)
	sr := intField(msg, "sample_rate", pcmRate)
	if sr <= 0 {
		sr = pcmRate
	}
	chatMode := boolField(msg, "chat_mode")
	timeout := 60 * time.Second
	if chatMode {
		timeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(parentCtx, timeout)
	it := &interaction{
		sessionID:      sid,
		interactionIdx: idx,
		rawAudio:       boolField(msg, "raw_audio"),
		sampleRate:     sr,
		isDictation:    boolField(msg, "is_dictation"),
		chatMode:       chatMode,
		language:       strField(msg, "language"),
		city:           strField(msg, "ctx_city"),
		vin:            cs.vin,
		vehicleType:    cs.vehicleType,
		parked:         cs.parked,
		ctx:            ctx,
		cancel:         cancel,
		startedAt:      time.Now(),
	}
	cs.active = it
	cs.interactionCond.Broadcast()
	return it
}

func (cs *connState) cancelInteraction(idx int) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.active != nil && (idx <= 0 || cs.active.interactionIdx == idx) {
		cs.active.cancel()
		cs.active = nil
	}
}

func (cs *connState) waitInteraction(ctx context.Context, timeout time.Duration) *interaction {
	deadline := time.Now().Add(timeout)
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			cs.interactionCond.Broadcast()
		case <-time.After(timeout):
			cs.interactionCond.Broadcast()
		case <-done:
		}
	}()

	cs.mu.Lock()
	defer cs.mu.Unlock()
	for cs.active == nil && ctx.Err() == nil && time.Now().Before(deadline) {
		cs.interactionCond.Wait()
	}
	return cs.active
}

func (cs *connState) handleControlStream(ctx context.Context, stream *quic.Stream) {
	cs.setControlStream(stream)
	defer stream.Close()

	log.Printf("[conn=%d] control stream opened id=%d", cs.id, stream.StreamID())
	for {
		msg, raw, err := protocol.ReadJSON(stream)
		if err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				log.Printf("[conn=%d] control stream closed", cs.id)
			} else {
				log.Printf("[conn=%d] control stream read error: %v", cs.id, err)
			}
			return
		}
		log.Printf("[conn=%d] CTRL <- %s", cs.id, summarizeControlMsg(msg, raw))

		cmd := strField(msg, "command")
		if sid := strField(msg, "session_id"); sid != "" {
			cs.mu.Lock()
			cs.sessionID = sid
			cs.mu.Unlock()
		}

		switch cmd {
		case "connected":
			log.Printf("[conn=%d] car-assist connected session=%s lang=%s release=%s country=%s ass=%s",
				cs.id,
				strField(msg, "session_id"),
				strField(msg, "language"),
				strField(msg, "product_release"),
				strField(msg, "vehicle_country"),
				strField(msg, "assistant_type"),
			)

		case "vehicle_context_update":
			if vc, ok := msg["vehicle_context"].(map[string]any); ok {
				cs.mu.Lock()
				if vt := strField(vc, "vehicle_type"); vt != "" {
					cs.vehicleType = vt
				}
				if pk := strField(vc, "vehicle_is_parked"); pk != "" {
					cs.parked = pk
				}
				cs.mu.Unlock()
			}

		case "session_new", "interaction_new", "interaction_finish", "shadow_compare", "interaction_error":
			// Informational telemetry/lifecycle messages from car-assist.

		case "reply_start":
			log.Printf("[conn=%d] car reply_start idx=%d", cs.id, intField(msg, "interaction_idx", 0))

		case "reply_end":
			log.Printf("[conn=%d] car reply_end idx=%d played_ms=%d",
				cs.id, intField(msg, "interaction_idx", 0), intField(msg, "played_duration_ms", 0))
			cs.signalReplyEnd()

		case "interaction_start":
			it := cs.startInteraction(ctx, msg)
			log.Printf("[conn=%d] interaction_start idx=%d chat_mode=%v raw_audio=%v rate=%d media_server=%v",
				cs.id, it.interactionIdx, it.chatMode, it.rawAudio, it.sampleRate, boolField(msg, "media_server"))
			ack := map[string]any{
				"session_id":      it.sessionID,
				"interaction_idx": it.interactionIdx,
				"interaction_ack": true,
			}
			if err := cs.sendControl(ack); err != nil {
				log.Printf("[conn=%d] send interaction_ack failed: %v", cs.id, err)
				return
			}

		case "interaction_cancel":
			idx := intField(msg, "interaction_idx", 0)
			log.Printf("[conn=%d] interaction_cancel idx=%d", cs.id, idx)
			cs.signalReplyEnd()
			cs.cancelInteraction(idx)

		case "go_away":
			log.Printf("[conn=%d] client sent go_away", cs.id)
			return

		default:
			log.Printf("[conn=%d] other control command=%q", cs.id, cmd)
		}
	}
}

func (cs *connState) handleAudioStream(ctx context.Context, streamID quic.StreamID, r io.Reader) {
	it := cs.waitInteraction(ctx, 3*time.Second)
	if it == nil {
		log.Printf("[conn=%d] audio stream id=%d arrived without active interaction, draining", cs.id, streamID)
		_, _ = io.Copy(io.Discard, r)
		return
	}

	itCtx := it.ctx
	br := bufio.NewReaderSize(r, 8192)
	magic, err := br.Peek(4)
	if err != nil && !errors.Is(err, io.EOF) && len(magic) == 0 {
		log.Printf("[conn=%d] audio stream id=%d peek error: %v", cs.id, streamID, err)
		return
	}
	if len(magic) == 0 {
		log.Printf("[conn=%d] audio stream id=%d empty", cs.id, streamID)
		return
	}

	codec := "raw_pcm"
	if bytes.Equal(magic, []byte("OggS")) {
		codec = "ogg_opus"
	} else if bytes.Equal(magic, []byte("RIFF")) {
		codec = "wav"
	}
	useRT := cs.rtCfg.enabledFor(it)
	targetRate := pcmRate
	chunkSz := pcmChunkBytes
	if useRT {
		targetRate = realtimePCMRate
		chunkSz = realtimePCMChunkBytes
	}

	log.Printf("[conn=%d] audio stream id=%d started idx=%d chat_mode=%v backend=%s codec=%s raw_audio=%v rate=%d->%d",
		cs.id, streamID, it.interactionIdx, it.chatMode, map[bool]string{true: "realtime:" + cs.rtCfg.Model, false: "pipeline"}[useRT],
		codec, it.rawAudio, it.sampleRate, targetRate)

	var pcmReader io.Reader = br
	var ffCmd *exec.Cmd
	var ffDone chan error

	needFFmpeg := codec == "ogg_opus" || codec == "wav" || (codec == "raw_pcm" && it.sampleRate != targetRate)
	if needFFmpeg {
		var ffArgs []string
		switch codec {
		case "ogg_opus":
			ffArgs = []string{"-hide_banner", "-loglevel", "error", "-f", "ogg", "-i", "pipe:0", "-f", "s16le", "-ac", "1", "-ar", strconv.Itoa(targetRate), "pipe:1"}
		case "wav":
			ffArgs = []string{"-hide_banner", "-loglevel", "error", "-f", "wav", "-i", "pipe:0", "-f", "s16le", "-ac", "1", "-ar", strconv.Itoa(targetRate), "pipe:1"}
		default:
			ffArgs = []string{"-hide_banner", "-loglevel", "error", "-f", "s16le", "-ar", strconv.Itoa(it.sampleRate), "-ac", "1", "-i", "pipe:0", "-f", "s16le", "-ac", "1", "-ar", strconv.Itoa(targetRate), "pipe:1"}
		}
		ffCmd = exec.CommandContext(itCtx, "ffmpeg", ffArgs...)
		ffCmd.Stdin = br
		stdout, err := ffCmd.StdoutPipe()
		if err != nil {
			log.Printf("[conn=%d] ffmpeg stdout pipe error: %v", cs.id, err)
			return
		}
		var stderrBuf bytes.Buffer
		ffCmd.Stderr = &stderrBuf
		if err := ffCmd.Start(); err != nil {
			log.Printf("[conn=%d] ffmpeg start error: %v", cs.id, err)
			return
		}
		pcmReader = stdout
		ffDone = make(chan error, 1)
		go func() {
			err := ffCmd.Wait()
			if err != nil && itCtx.Err() == nil {
				log.Printf("[conn=%d] ffmpeg exit err=%v stderr=%s", cs.id, err, stderrBuf.String())
			}
			ffDone <- err
		}()
	}

	pcmCh := make(chan []byte, 64)
	go func() {
		defer close(pcmCh)
		for {
			buf := make([]byte, chunkSz)
			n, rerr := io.ReadFull(pcmReader, buf)
			if n > 0 {
				if n%2 == 1 {
					n--
				}
				if n > 0 {
					select {
					case pcmCh <- buf[:n]:
					case <-itCtx.Done():
						return
					default:
						// Drop newest chunk if consumer is busy during playback drain.
					}
				}
			}
			if rerr != nil {
				return
			}
		}
	}()

	var bridgeErr error
	if useRT {
		bridgeErr = cs.bridgeRealtime(itCtx, it, pcmCh)
	} else {
		bridgeErr = cs.bridgeStreamTurns(itCtx, it, pcmCh)
	}
	if bridgeErr != nil && itCtx.Err() == nil {
		log.Printf("[conn=%d] audio bridge error idx=%d: %v", cs.id, it.interactionIdx, bridgeErr)
		_ = cs.sendControl(map[string]any{
			"session_id":      it.sessionID,
			"interaction_idx": it.interactionIdx,
			"remote_error":    bridgeErr.Error(),
		})
	}

	if ffDone != nil {
		select {
		case <-ffDone:
		case <-time.After(2 * time.Second):
		}
	}
}

func (cs *connState) drainPCMWhileWaiting(ctx context.Context, pcmCh <-chan []byte, waitForReplyEnd bool, maxWait time.Duration) bool {
	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	for {
		if waitForReplyEnd {
			select {
			case <-ctx.Done():
				return true
			case _, ok := <-pcmCh:
				if !ok {
					return true
				}
			case <-cs.replyEndCh:
				return false
			case <-timer.C:
				return false
			}
		} else {
			select {
			case <-ctx.Done():
				return true
			case _, ok := <-pcmCh:
				if !ok {
					return true
				}
			case <-timer.C:
				return false
			}
		}
	}
}

func (cs *connState) bridgeStreamTurns(ctx context.Context, it *interaction, pcmCh <-chan []byte) error {
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	ws, _, err := dialer.DialContext(ctx, cs.wsURL, nil)
	if err != nil {
		return fmt.Errorf("connect voice backend: %w", err)
	}
	defer ws.Close()

	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-ctx.Done():
			_ = ws.Close()
		case <-stopWatch:
		}
	}()

	for turnNum := 1; ; turnNum++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		eof, playedDur, err := cs.runOneTurn(ctx, ws, it, pcmCh, turnNum)
		if err != nil {
			return err
		}
		if eof || !it.chatMode {
			return nil
		}
		if playedDur > 0 {
			// Wait for car reply_end (or estimated duration + 2s fallback) while draining speaker echo.
			maxWait := playedDur + 2*time.Second
			if maxWait < 2*time.Second {
				maxWait = 2 * time.Second
			}
			if maxWait > 30*time.Second {
				maxWait = 30 * time.Second
			}
			if cs.drainPCMWhileWaiting(ctx, pcmCh, true, maxWait) {
				return nil
			}
			if cs.drainPCMWhileWaiting(ctx, pcmCh, false, 300*time.Millisecond) {
				return nil
			}
		}
	}
}

func (cs *connState) runOneTurn(ctx context.Context, ws *websocket.Conn, it *interaction, pcmCh <-chan []byte, turnNum int) (bool, time.Duration, error) {
	// In continuous chat_mode, wait for real speech energy (VAD) before starting a backend turn,
	// keeping a 500ms pre-roll buffer so idle silence never consumes the 30s turn limit or times out WS.
	var preRoll [][]byte
	if it.chatMode {
		for {
			select {
			case <-ctx.Done():
				return true, 0, ctx.Err()
			case chunk, ok := <-pcmCh:
				if !ok {
					return true, 0, nil
				}
				rms := pcmRMS(chunk)
				preRoll = append(preRoll, chunk)
				if len(preRoll) > preRollChunks+1 {
					preRoll = preRoll[len(preRoll)-(preRollChunks+1):]
				}
				if rms >= vadStartRMS {
					goto startTurn
				}
			}
		}
	}

startTurn:
	listenMsg := map[string]any{
		"type":         "listen",
		"format":       "pcm_s16le",
		"rate":         pcmRate,
		"channels":     1,
		"stream_audio": it.chatMode,
	}
	vctx := map[string]string{}
	if it.city != "" {
		vctx["city"] = it.city
	}
	if it.vin != "" {
		vctx["vin"] = it.vin
	}
	if it.vehicleType != "" {
		vctx["vehicle_type"] = it.vehicleType
	}
	if it.parked != "" {
		vctx["parked"] = it.parked
	}
	if len(vctx) > 0 {
		listenMsg["context"] = vctx
	}
	if err := ws.WriteJSON(listenMsg); err != nil {
		return true, 0, fmt.Errorf("ws listen: %w", err)
	}

	var ready struct {
		Type string `json:"type"`
		Turn string `json:"turn"`
	}
	if err := ws.ReadJSON(&ready); err != nil {
		return true, 0, fmt.Errorf("ws ready: %w", err)
	}
	if ready.Type != "ready" || ready.Turn == "" {
		return true, 0, fmt.Errorf("unexpected ready response: %+v", ready)
	}

	type wsOutcome struct {
		heard       string
		intent      string
		reply       string
		streamedDur time.Duration
		firstAudio  time.Duration
		err         error
	}

	var draftMu sync.Mutex
	var lastDraft string
	var lastDraftAt time.Time
	var commitAt atomic.Int64

	resCh := make(chan wsOutcome, 1)

	go func() {
		var out wsOutcome
		var streamer *replyAudioStreamer
		expectAudioChunk := false
		chunkRate := 24000
		defer func() {
			if streamer != nil {
				out.streamedDur = streamer.Close()
			}
		}()

		for {
			mt, raw, err := ws.ReadMessage()
			if err != nil {
				out.err = err
				resCh <- out
				return
			}
			if mt == websocket.BinaryMessage && expectAudioChunk {
				expectAudioChunk = false
				if it.chatMode && len(raw) > 0 {
					if streamer == nil {
						if t0 := commitAt.Load(); t0 > 0 {
							out.firstAudio = time.Since(time.Unix(0, t0))
						}
						st, serr := newReplyAudioStreamer(ctx, cs, chunkRate, it.sampleRate)
						if serr != nil {
							log.Printf("[conn=%d] open reply streamer failed: %v", cs.id, serr)
						} else {
							streamer = st
						}
					}
					if streamer != nil {
						if werr := streamer.WritePCM(raw); werr != nil {
							log.Printf("[conn=%d] write streaming PCM failed: %v", cs.id, werr)
						}
					}
				}
				continue
			}
			var ev map[string]any
			if err := json.Unmarshal(raw, &ev); err != nil {
				continue
			}
			switch strField(ev, "type") {
			case "draft":
				text := strField(ev, "text")
				if text != "" {
					draftMu.Lock()
					if text != lastDraft {
						lastDraft = text
						lastDraftAt = time.Now()
					}
					draftMu.Unlock()
					_ = cs.sendControl(map[string]any{
						"session_id":      it.sessionID,
						"interaction_idx": it.interactionIdx,
						"utterance":       text,
						"final":           false,
					})
				}
			case "audio_chunk":
				expectAudioChunk = true
				chunkRate = intField(ev, "rate", 24000)
			case "result":
				out.heard = strField(ev, "heard")
				out.intent = strField(ev, "intent")
				out.reply = strField(ev, "reply")
				if !it.chatMode {
					resCh <- out
					return
				}
			case "done":
				if streamer != nil {
					out.streamedDur = streamer.Close()
					streamer = nil
				}
				resCh <- out
				return
			case "cancelled":
				out.err = context.Canceled
				resCh <- out
				return
			}
		}
	}()

	totalBytes := 0
	for _, chunk := range preRoll {
		if totalBytes+len(chunk) > maxTurnAudio {
			chunk = chunk[:maxTurnAudio-totalBytes]
		}
		if len(chunk) > 0 {
			if err := ws.WriteMessage(websocket.BinaryMessage, chunk); err != nil {
				return true, 0, fmt.Errorf("ws write preroll: %w", err)
			}
			totalBytes += len(chunk)
		}
	}

	lastVoiceAt := time.Now()
	streamEOF := false
	ticker := time.NewTicker(80 * time.Millisecond)
	defer ticker.Stop()

readLoop:
	for {
		select {
		case <-ctx.Done():
			return true, 0, ctx.Err()
		case chunk, ok := <-pcmCh:
			if !ok {
				streamEOF = true
				break readLoop
			}
			if pcmRMS(chunk) >= vadContRMS {
				lastVoiceAt = time.Now()
			}
			if totalBytes+len(chunk) > maxTurnAudio {
				chunk = chunk[:maxTurnAudio-totalBytes]
			}
			if len(chunk) > 0 {
				if err := ws.WriteMessage(websocket.BinaryMessage, chunk); err != nil {
					return true, 0, fmt.Errorf("ws write pcm: %w", err)
				}
				totalBytes += len(chunk)
			}
			if totalBytes >= maxTurnAudio {
				log.Printf("[conn=%d] turn=%d reached 30s audio cap, committing", cs.id, turnNum)
				break readLoop
			}
		case <-ticker.C:
			draftMu.Lock()
			hasDraft := lastDraft != ""
			draftQuiet := time.Since(lastDraftAt)
			draftMu.Unlock()
			voiceQuiet := time.Since(lastVoiceAt)

			if hasDraft {
				if (voiceQuiet >= vadSilenceCommit && draftQuiet >= vadDraftQuiet) || draftQuiet >= fallbackQuietDur {
					log.Printf("[conn=%d] turn=%d endpoint triggered (voiceQuiet=%s draftQuiet=%s bytes=%d)",
						cs.id, turnNum, voiceQuiet.Round(time.Millisecond), draftQuiet.Round(time.Millisecond), totalBytes)
					break readLoop
				}
			} else if it.chatMode && (voiceQuiet >= noDraftSilenceDur || totalBytes >= 4*pcmRate*2) {
				log.Printf("[conn=%d] turn=%d idle VAD false-trigger commit (voiceQuiet=%s bytes=%d)",
					cs.id, turnNum, voiceQuiet.Round(time.Millisecond), totalBytes)
				break readLoop
			}
		}
	}

	if ctx.Err() != nil {
		return true, 0, ctx.Err()
	}
	if totalBytes == 0 && streamEOF {
		return true, 0, nil
	}

	commitAt.Store(time.Now().UnixNano())
	if err := ws.WriteJSON(map[string]any{
		"type": "end",
		"turn": ready.Turn,
	}); err != nil {
		return true, 0, fmt.Errorf("ws end: %w", err)
	}

	var out wsOutcome
	select {
	case out = <-resCh:
	case <-ctx.Done():
		return true, 0, ctx.Err()
	case <-time.After(30 * time.Second):
		return true, 0, errors.New("backend result timeout")
	}

	if out.err != nil {
		return true, 0, out.err
	}

	if !it.chatMode {
		_ = ws.WriteJSON(map[string]any{"type": "cancel", "turn": ready.Turn})
		_, _, _ = ws.ReadMessage()
	}

	log.Printf("[conn=%d] turn=%d done idx=%d chat_mode=%v bytes=%d intent=%s first_audio=%s est_dur=%s heard=%q reply=%q",
		cs.id, turnNum, it.interactionIdx, it.chatMode, totalBytes, out.intent,
		out.firstAudio.Round(time.Millisecond), out.streamedDur.Round(time.Millisecond), out.heard, out.reply)

	if out.heard == "" {
		if it.chatMode {
			return streamEOF, 0, nil
		}
		_ = cs.sendControl(map[string]any{
			"session_id":      it.sessionID,
			"interaction_idx": it.interactionIdx,
			"response":        out.reply,
			"commands":        []any{},
		})
		return streamEOF, 0, nil
	}

	if it.chatMode {
		_ = cs.sendControl(map[string]any{
			"session_id":      it.sessionID,
			"interaction_idx": it.interactionIdx,
			"utterance":       out.heard,
			"final":           false,
		})
		return streamEOF, out.streamedDur, nil
	}

	// Non-chat voice command mode: send final:true + response + commands:[] so car-assist
	// triggers handleInteractionFinish and showResponse() -> D-Bus updateAssistantResponse.
	if err := cs.sendControl(map[string]any{
		"session_id":      it.sessionID,
		"interaction_idx": it.interactionIdx,
		"utterance":       out.heard,
		"final":           true,
		"confidence":      0.95,
		"response":        out.reply,
		"commands":        []any{},
	}); err != nil {
		return true, 0, err
	}

	return streamEOF, 0, nil
}

func handleConn(parentCtx context.Context, id uint64, conn *quic.Conn, wsURL string, rtCfg realtimeConfig, ble *bleClient, ha *haClient, wsClient *webSearchClient) {
	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()
	defer conn.CloseWithError(0, "closed")

	tlsState := conn.ConnectionState().TLS
	clientCertInfo := "none"
	clientVIN := ""
	if len(tlsState.PeerCertificates) > 0 {
		cn := strings.TrimSpace(tlsState.PeerCertificates[0].Subject.CommonName)
		clientCertInfo = fmt.Sprintf("CN=%s Issuer=%s", cn, tlsState.PeerCertificates[0].Issuer.CommonName)
		if isLikelyVIN(strings.ToUpper(cn)) {
			clientVIN = strings.ToUpper(cn)
		}
	}
	log.Printf("[conn=%d] QUIC accepted remote=%s sni=%s alpn=%s client_cert=(%s) vin=%q",
		id, conn.RemoteAddr(), tlsState.ServerName, tlsState.NegotiatedProtocol, clientCertInfo, clientVIN)

	cs := newConnState(id, conn, wsURL, rtCfg, ble, ha, wsClient, clientVIN)
	var ctrlAssigned atomic.Bool

	go func() {
		for {
			uni, err := conn.AcceptUniStream(ctx)
			if err != nil {
				return
			}
			go cs.handleAudioStream(ctx, uni.StreamID(), uni)
		}
	}()

	for {
		stream, err := conn.AcceptStream(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("[conn=%d] QUIC connection closed: %v", id, err)
			}
			return
		}
		if ctrlAssigned.CompareAndSwap(false, true) {
			go cs.handleControlStream(ctx, stream)
		} else {
			go func(s *quic.Stream) {
				defer s.Close()
				cs.handleAudioStream(ctx, s.StreamID(), s)
			}(stream)
		}
	}
}

func strField(m map[string]any, k string) string {
	if v, ok := m[k].(string); ok {
		return v
	}
	return ""
}

func boolField(m map[string]any, k string) bool {
	if v, ok := m[k].(bool); ok {
		return v
	}
	return false
}

func intField(m map[string]any, k string, def int) int {
	switch v := m[k].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return int(i)
		}
	}
	return def
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
}

func main() {
	listenAddr := flag.String("listen", envOr("QUIC_LISTEN_ADDR", "0.0.0.0:18113"), "UDP listen address")
	healthAddr := flag.String("health", envOr("QUIC_HEALTH_ADDR", "127.0.0.1:18114"), "HTTP healthcheck listen address")
	certPath := flag.String("cert", envOr("QUIC_CERT_FILE", "/certs/fullchain.pem"), "TLS certificate chain PEM")
	keyPath := flag.String("key", envOr("QUIC_KEY_FILE", "/certs/server.key"), "TLS private key PEM")
	wsURL := flag.String("ws", envOr("VOICE_WS_URL", "ws://tesla-voice-service:18765/ws"), "Backend voice WebSocket URL")
	flag.Parse()

	bleTimeoutSec := 18
	if v, err := strconv.Atoi(strings.TrimSpace(os.Getenv("BLE_TIMEOUT_SEC"))); err == nil && v >= 5 && v <= 60 {
		bleTimeoutSec = v
	}
	bleCfg := bleConfig{
		Enabled:          envBool("BLE_CONTROL_ENABLED", false),
		ProxyURL:         strings.TrimSpace(os.Getenv("BLE_PROXY_URL")),
		DefaultVIN:       strings.ToUpper(strings.TrimSpace(os.Getenv("BLE_PROXY_VIN"))),
		ConfirmSensitive: envBool("BLE_CONFIRM_SENSITIVE", true),
		Timeout:          time.Duration(bleTimeoutSec) * time.Second,
	}
	var ble *bleClient
	if bleCfg.active() {
		ble = newBLEClient(bleCfg)
	}

	haTimeoutSec := 12
	if v, err := strconv.Atoi(strings.TrimSpace(os.Getenv("HA_TIMEOUT_SEC"))); err == nil && v >= 4 && v <= 60 {
		haTimeoutSec = v
	}
	haCfg := haConfig{
		Enabled:     envBool("HA_CONTROL_ENABLED", false),
		DevicesFile: envOr("HA_DEVICES_FILE", "/config/ha_devices.json"),
		Timeout:     time.Duration(haTimeoutSec) * time.Second,
	}
	var ha *haClient
	if haCfg.Enabled {
		var haErr error
		ha, haErr = newHAClient(haCfg)
		if haErr != nil {
			log.Printf("HA control init warning (disabled): %v", haErr)
		}
	}
	haSummary := ""
	if ha != nil && ha.active() {
		haSummary = ha.deviceSummaryText()
	}

	wsTimeoutSec := 15
	if v, err := strconv.Atoi(strings.TrimSpace(os.Getenv("WEB_SEARCH_TIMEOUT_SEC"))); err == nil && v >= 5 && v <= 60 {
		wsTimeoutSec = v
	}
	wsEffort := strings.TrimSpace(os.Getenv("WEB_SEARCH_EFFORT"))
	if strings.EqualFold(wsEffort, "omit") || strings.EqualFold(wsEffort, "off") {
		wsEffort = ""
	}
	wsFallbackURL := strings.TrimSpace(os.Getenv("WEB_SEARCH_FALLBACK_URL"))
	if strings.EqualFold(wsFallbackURL, "none") || strings.EqualFold(wsFallbackURL, "off") {
		wsFallbackURL = ""
	}
	wsFallbackEffort := strings.TrimSpace(os.Getenv("WEB_SEARCH_FALLBACK_EFFORT"))
	if strings.EqualFold(wsFallbackEffort, "omit") || strings.EqualFold(wsFallbackEffort, "off") {
		wsFallbackEffort = ""
	}
	wsCfg := webSearchConfig{
		Enabled:        envBool("WEB_SEARCH_ENABLED", false),
		BaseURL:        strings.TrimSpace(envOr("WEB_SEARCH_BASE_URL", envOr("LLM_BASE_URL", "https://api.openai.com"))),
		APIKey:         strings.TrimSpace(envOr("WEB_SEARCH_API_KEY", envOr("LLM_API_KEY", os.Getenv("REALTIME_API_KEY")))),
		Model:          strings.TrimSpace(envOr("WEB_SEARCH_MODEL", "gpt-4.1-mini")),
		Effort:         wsEffort,
		ContextSize:    strings.TrimSpace(envOr("WEB_SEARCH_CONTEXT_SIZE", "low")),
		Timeout:        time.Duration(wsTimeoutSec) * time.Second,
		FallbackURL:    wsFallbackURL,
		FallbackAPIKey: strings.TrimSpace(envOr("WEB_SEARCH_FALLBACK_API_KEY", os.Getenv("REALTIME_API_KEY"))),
		FallbackModel:  strings.TrimSpace(envOr("WEB_SEARCH_FALLBACK_MODEL", "gpt-4.1-mini")),
		FallbackEffort: wsFallbackEffort,
	}
	var wsClient *webSearchClient
	if wsCfg.active() {
		wsClient = newWebSearchClient(wsCfg)
	}

	rtCfg := realtimeConfig{
		Mode:         strings.ToLower(strings.TrimSpace(envOr("VOICE_BACKEND_MODE", "pipeline"))),
		WSURL:        envOr("REALTIME_WS_URL", "wss://api.openai.com/v1/realtime"),
		APIKey:       strings.TrimSpace(os.Getenv("REALTIME_API_KEY")),
		Model:        envOr("REALTIME_MODEL", "gpt-realtime"),
		Voice:        envOr("REALTIME_VOICE", "marin"),
		Instructions: os.Getenv("REALTIME_INSTRUCTIONS"),
		EchoGate:     envBool("REALTIME_ECHO_GATE", true),
		BLE:          bleCfg,
		HASummary:    haSummary,
		WebSearch:    wsCfg,
	}

	reloader, err := newCertReloader(*certPath, *keyPath)
	if err != nil {
		log.Fatalf("load TLS certs failed: %v", err)
	}

	tlsConf := &tls.Config{
		MinVersion:     tls.VersionTLS13,
		NextProtos:     []string{alpnProto},
		GetCertificate: reloader.GetCertificate,
		ClientAuth:     tls.RequestClientCert,
	}

	quicConf := &quic.Config{
		InitialPacketSize:       1200,
		DisablePathMTUDiscovery: true,
		KeepAlivePeriod:         15 * time.Second,
		MaxIdleTimeout:          5 * time.Minute,
		MaxIncomingStreams:      64,
		MaxIncomingUniStreams:   64,
	}

	listener, err := quic.ListenAddr(*listenAddr, tlsConf, quicConf)
	if err != nil {
		log.Fatalf("quic listen %s failed: %v", *listenAddr, err)
	}
	defer listener.Close()

	var activeConns atomic.Int64
	var nextID atomic.Uint64

	if *healthAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":                "ok",
				"service":               "tesla-voice-quic",
				"alpn":                  alpnProto,
				"listen":                *listenAddr,
				"backend_mode":          rtCfg.Mode,
				"backend_ws":            *wsURL,
				"realtime_ready":        rtCfg.Mode == "realtime" && rtCfg.APIKey != "",
				"realtime_model":        rtCfg.Model,
				"realtime_voice":        rtCfg.Voice,
				"realtime_echo_gate":    rtCfg.EchoGate,
				"ble_control_enabled":   bleCfg.active(),
				"ble_proxy_url":         bleCfg.ProxyURL,
				"ble_confirm_sensitive": bleCfg.ConfirmSensitive,
				"ha":                    ha.healthInfo(),
				"web_search":            wsClient.healthInfo(),
				"active_conns":          activeConns.Load(),
			})
		})
		go func() {
			if err := http.ListenAndServe(*healthAddr, mux); err != nil {
				log.Printf("health server error: %v", err)
			}
		}()
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("Tesla car-assist QUIC server listening on udp://%s (ALPN=%s, mode=%s, realtime_model=%s, realtime_voice=%s, ble=%v proxy=%s confirm=%v, ha=%v devices=%q, web_search=%v model=%s/%s fallback=%s, pipeline_ws=%s)",
		*listenAddr, alpnProto, rtCfg.Mode, rtCfg.Model, rtCfg.Voice, bleCfg.active(), bleCfg.ProxyURL, bleCfg.ConfirmSensitive, ha.active(), haSummary, wsClient.active(), wsCfg.Model, wsCfg.Effort, wsCfg.FallbackModel, *wsURL)

	go func() {
		<-ctx.Done()
		_ = listener.Close()
	}()

	for {
		conn, err := listener.Accept(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Printf("shutting down QUIC server")
				return
			}
			log.Printf("accept error: %v", err)
			continue
		}
		id := nextID.Add(1)
		activeConns.Add(1)
		go func(c *quic.Conn, cid uint64) {
			defer activeConns.Add(-1)
			handleConn(ctx, cid, c, *wsURL, rtCfg, ble, ha, wsClient)
		}(conn, id)
	}
}
