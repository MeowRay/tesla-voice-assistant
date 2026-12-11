package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	realtimePCMRate       = 24000
	realtimePCMChunkBytes = 4800 // 100 ms @ 24 kHz mono PCM16LE
)

type realtimeConfig struct {
	Mode         string // "realtime" | "pipeline"
	WSURL        string
	APIKey       string
	Model        string
	Voice        string
	Instructions string
	EchoGate     bool
	BLE          bleConfig
	HASummary    string
	WebSearch    webSearchConfig
}

func (rc realtimeConfig) enabledFor(it *interaction) bool {
	return strings.EqualFold(rc.Mode, "realtime") && rc.APIKey != "" && it != nil && it.chatMode
}

func buildRealtimeInstructions(rc realtimeConfig, it *interaction) string {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		loc = time.FixedZone("CST", 8*3600)
	}
	now := time.Now().In(loc)
	weekdays := []string{"日", "一", "二", "三", "四", "五", "六"}
	timeInfo := fmt.Sprintf("当前北京时间是%d年%d月%d日 星期%s %02d:%02d。",
		now.Year(), int(now.Month()), now.Day(), weekdays[int(now.Weekday())], now.Hour(), now.Minute())

	var ctxParts []string
	if it.city != "" {
		ctxParts = append(ctxParts, "车辆当前定位城市："+it.city)
	}
	if it.vehicleType != "" {
		ctxParts = append(ctxParts, "车型："+it.vehicleType)
	}
	switch it.parked {
	case "true":
		ctxParts = append(ctxParts, "状态：驻车中")
	case "false":
		ctxParts = append(ctxParts, "状态：行驶中")
	}
	ctxInfo := ""
	if len(ctxParts) > 0 {
		ctxInfo = strings.Join(ctxParts, "；") + "。"
	}

	if strings.TrimSpace(rc.Instructions) != "" {
		return strings.TrimSpace(rc.Instructions) + "\n" + timeInfo + ctxInfo
	}
	controlNote := "如涉及空调、导航、屏幕亮度等车辆控制请求，请简短说明当前为测试语音对话模式，暂未联动实车控制。"
	if rc.BLE.active() {
		confirmRule := ""
		if rc.BLE.ConfirmSensitive {
			confirmRule = "涉及敏感操作（打开前备箱、打开后备箱、解锁车门、鸣笛）时，如果车主尚未明确二次确认，请先用一句话口头确认，得到车主同意后再以 confirmed=true 重新调用工具。"
		}
		controlNote = "你已接入实车蓝牙控车与实时车况查询工具（get_vehicle_status、control_climate、control_body、control_charging、control_media）。" +
			"当车主查询电量、续航、充电状态、车内外温度、空调座椅状态、胎压、门窗后备箱与锁车状态、里程、软件更新，或要求控制空调温度、座椅加热通风、方向盘加热、除霜、生物防御、宠物/露营/保持模式、车窗、前后备箱、锁车解锁、充电、哨兵、闪灯鸣笛、媒体播放与音量时，请直接调用对应工具并根据返回结果自然播报，绝不编造未查询的数值。" +
			confirmRule +
			"车辆行驶中请尊重工具返回的安全拦截提示并简短向车主说明原因。如涉及导航搜地址、屏幕亮度等未接入的车机功能，请简短说明暂不支持。调用工具前无需多余铺垫，直接调用即可。"
	}
	if strings.TrimSpace(rc.HASummary) != "" {
		haNote := "此外你已接入 Home Assistant 智能家居白名单工具（query_home_device、control_home_device），当前支持的家居设备：" + rc.HASummary + "。" +
			"当用户询问家居设备状态或要求打开/关闭这些设备（例如车库门或开关）时，请直接调用对应工具，对门类设备必须明确传 open 或 close，并根据工具返回的 executed 和 message 如实口语播报（若设备已处于目标状态则如实告知未重复操作）。"
		if rc.BLE.active() {
			controlNote += haNote
		} else {
			controlNote = haNote + controlNote
		}
	}
	if rc.WebSearch.active() {
		controlNote += "你同时已接入实时联网搜索工具 web_search：当用户询问天气、最新新闻、股价汇率、赛事比分、限行政策、商品价格、营业时间或其他需要最新互联网信息的事实问题时，请直接调用 web_search 并用1到3句自然口语中文播报结果，不要念出网址或域名；普通闲聊、已知常识、控车和控家居不要调用 web_search。"
	}
	return fmt.Sprintf(
		"你是特斯拉车载中文实时语音助手，底层使用的是 OpenAI 的 %s 实时语音模型。"+
			"当用户询问你是什么模型或版本时，请直接、如实告知你是 %s 实时语音模型。"+
			"%s%s"+
			"请始终用自然、亲切、简短口语化的中文直接回答，通常控制在1到3句话，适合在车内听觉播报。"+
			"%s",
		rc.Model, rc.Model, timeInfo, ctxInfo, controlNote,
	)
}

func (cs *connState) bridgeRealtime(ctx context.Context, it *interaction, pcmCh <-chan []byte) error {
	rc := cs.rtCfg
	u, err := url.Parse(rc.WSURL)
	if err != nil {
		return fmt.Errorf("invalid REALTIME_WS_URL: %w", err)
	}
	q := u.Query()
	if rc.Model != "" {
		q.Set("model", rc.Model)
	}
	u.RawQuery = q.Encode()

	headers := http.Header{}
	headers.Set("Authorization", "Bearer "+rc.APIKey)
	if strings.Contains(strings.ToLower(rc.Model), "preview") {
		headers.Set("OpenAI-Beta", "realtime=v1")
	}

	tDial := time.Now()
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	ws, resp, err := dialer.DialContext(ctx, u.String(), headers)
	if err != nil {
		status := ""
		if resp != nil {
			status = fmt.Sprintf(" (HTTP %d)", resp.StatusCode)
		}
		return fmt.Errorf("dial openai realtime%s: %w", status, err)
	}
	ws.SetReadLimit(16 * 1024 * 1024)
	defer ws.Close()

	log.Printf("[conn=%d] realtime connected model=%s voice=%s dial=%s",
		cs.id, rc.Model, rc.Voice, time.Since(tDial).Round(time.Millisecond))

	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-ctx.Done():
			_ = ws.Close()
		case <-stopWatch:
		}
	}()

	var wsMu sync.Mutex
	sendWS := func(payload any) error {
		wsMu.Lock()
		defer wsMu.Unlock()
		_ = ws.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return ws.WriteJSON(payload)
	}

	// Read initial session.created event to detect GA vs legacy preview schema.
	_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, firstRaw, err := ws.ReadMessage()
	if err != nil {
		return fmt.Errorf("realtime read session.created: %w", err)
	}
	var firstEv map[string]any
	if err := json.Unmarshal(firstRaw, &firstEv); err != nil {
		return fmt.Errorf("realtime parse session.created: %w", err)
	}
	sessObj, _ := firstEv["session"].(map[string]any)
	_, isGA := sessObj["type"]
	instructions := buildRealtimeInstructions(rc, it)

	var sessPayload map[string]any
	if isGA {
		sessPayload = map[string]any{
			"type":         "realtime",
			"instructions": instructions,
			"audio": map[string]any{
				"input": map[string]any{
					"format": map[string]any{
						"type": "audio/pcm",
						"rate": realtimePCMRate,
					},
					"transcription": map[string]any{
						"model":    "gpt-4o-mini-transcribe",
						"language": "zh",
					},
					"turn_detection": map[string]any{
						"type":                "server_vad",
						"threshold":           0.45,
						"prefix_padding_ms":   300,
						"silence_duration_ms": 550,
						"create_response":     true,
						"interrupt_response":  !rc.EchoGate,
					},
				},
				"output": map[string]any{
					"format": map[string]any{
						"type": "audio/pcm",
						"rate": realtimePCMRate,
					},
					"voice": rc.Voice,
				},
			},
		}
	} else {
		sessPayload = map[string]any{
			"modalities":          []string{"audio", "text"},
			"instructions":        instructions,
			"voice":               rc.Voice,
			"input_audio_format":  "pcm16",
			"output_audio_format": "pcm16",
			"input_audio_transcription": map[string]any{
				"model":    "gpt-4o-mini-transcribe",
				"language": "zh",
			},
			"turn_detection": map[string]any{
				"type":                "server_vad",
				"threshold":           0.45,
				"prefix_padding_ms":   300,
				"silence_duration_ms": 550,
				"create_response":     true,
				"interrupt_response":  !rc.EchoGate,
			},
		}
	}
	var tools []map[string]any
	if cs.ble != nil && cs.ble.cfg.active() {
		tools = append(tools, realtimeToolDefs(cs.ble.cfg.ConfirmSensitive)...)
	}
	if cs.ha != nil && cs.ha.active() {
		tools = append(tools, cs.ha.realtimeToolDefs()...)
	}
	if cs.webSearch != nil && cs.webSearch.active() {
		tools = append(tools, webSearchToolDef())
	}
	if len(tools) > 0 {
		sessPayload["tools"] = tools
		sessPayload["tool_choice"] = "auto"
	}
	sessUpdate := map[string]any{
		"type":    "session.update",
		"session": sessPayload,
	}
	if err := sendWS(sessUpdate); err != nil {
		return fmt.Errorf("realtime send session.update: %w", err)
	}

	var replyActive atomic.Bool
	var toolBusy atomic.Bool
	var replyGen atomic.Uint64
	sessionReady := make(chan struct{})
	var readyOnce sync.Once

	// Mic uploader goroutine: buffers initial PCM while session.updated completes so
	// speech spoken right after launching Doubao is never lost, then streams 24 kHz PCM16LE.
	go func() {
		var pending [][]byte
		var sentChunks int
		for {
			select {
			case <-ctx.Done():
				return
			case <-sessionReady:
				goto flushAndUpload
			case chunk, ok := <-pcmCh:
				if !ok {
					return
				}
				pending = append(pending, chunk)
				if len(pending) > 40 {
					pending = pending[len(pending)-40:]
				}
			}
		}
	flushAndUpload:
		for _, chunk := range pending {
			if err := sendWS(map[string]any{
				"type":  "input_audio_buffer.append",
				"audio": base64.StdEncoding.EncodeToString(chunk),
			}); err != nil {
				if ctx.Err() == nil {
					log.Printf("[conn=%d] realtime flush upload err: %v", cs.id, err)
				}
				return
			}
			sentChunks++
		}
		if len(pending) > 0 {
			log.Printf("[conn=%d] realtime flushed %d buffered mic chunks after session.updated", cs.id, len(pending))
		}
		pending = nil

		for {
			select {
			case <-ctx.Done():
				return
			case chunk, ok := <-pcmCh:
				if !ok {
					log.Printf("[conn=%d] realtime mic pcmCh closed after %d chunks", cs.id, sentChunks)
					return
				}
				if toolBusy.Load() || (rc.EchoGate && replyActive.Load()) {
					continue
				}
				if err := sendWS(map[string]any{
					"type":  "input_audio_buffer.append",
					"audio": base64.StdEncoding.EncodeToString(chunk),
				}); err != nil {
					if ctx.Err() == nil {
						log.Printf("[conn=%d] realtime mic upload err after %d chunks: %v", cs.id, sentChunks, err)
					}
					return
				}
				sentChunks++
			}
		}
	}()

	// Event reader loop: OpenAI Realtime -> car-assist QUIC server uni-stream + control transcript.
	type pendingToolCall struct {
		CallID string
		Name   string
		Args   string
	}
	callNames := make(map[string]string)
	var pendingCalls []pendingToolCall

	var streamer *replyAudioStreamer
	var transcriptBuf strings.Builder
	var speechStoppedAt time.Time
	var respCreatedAt time.Time
	var ttfa time.Duration
	var turnCount int

	closeStreamerAndWaitEcho := func() {
		if streamer == nil {
			return
		}
		estDur := streamer.Close()
		streamer = nil
		if !rc.EchoGate {
			return
		}
		gen := replyGen.Load()
		go func(myGen uint64, dur time.Duration) {
			maxWait := dur + 1500*time.Millisecond
			if maxWait < 1500*time.Millisecond {
				maxWait = 1500 * time.Millisecond
			}
			if maxWait > 35*time.Second {
				maxWait = 35 * time.Second
			}
			timer := time.NewTimer(maxWait)
			defer timer.Stop()
			select {
			case <-cs.replyEndCh:
			case <-timer.C:
			case <-ctx.Done():
				return
			}
			// Short echo tail before re-opening mic to OpenAI VAD.
			select {
			case <-time.After(250 * time.Millisecond):
			case <-ctx.Done():
				return
			}
			if replyGen.Load() == myGen {
				_ = sendWS(map[string]any{"type": "input_audio_buffer.clear"})
				replyActive.Store(false)
			}
		}(gen, estDur)
	}
	defer func() {
		if streamer != nil {
			_ = streamer.Close()
			streamer = nil
		}
	}()

	_ = ws.SetReadDeadline(time.Time{})
	for {
		_, raw, err := ws.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("realtime read: %w", err)
		}
		var ev map[string]any
		if err := json.Unmarshal(raw, &ev); err != nil {
			continue
		}
		evType := strField(ev, "type")
		switch evType {
		case "session.updated":
			log.Printf("[conn=%d] realtime session.updated model=%s voice=%s echo_gate=%v ble=%v ha=%v web_search=%v",
				cs.id, rc.Model, rc.Voice, rc.EchoGate, cs.ble != nil && cs.ble.cfg.active(), cs.ha != nil && cs.ha.active(), cs.webSearch.active())
			readyOnce.Do(func() { close(sessionReady) })

		case "input_audio_buffer.speech_started":
			log.Printf("[conn=%d] realtime speech_started", cs.id)

		case "input_audio_buffer.speech_stopped":
			speechStoppedAt = time.Now()
			log.Printf("[conn=%d] realtime speech_stopped", cs.id)

		case "conversation.item.input_audio_transcription.completed":
			heard := strings.TrimSpace(strField(ev, "transcript"))
			if heard != "" {
				log.Printf("[conn=%d] realtime heard=%q", cs.id, heard)
				_ = cs.sendControl(map[string]any{
					"session_id":      it.sessionID,
					"interaction_idx": it.interactionIdx,
					"utterance":       heard,
					"final":           false,
				})
			}

		case "response.created":
			respCreatedAt = time.Now()
			transcriptBuf.Reset()
			pendingCalls = nil
			ttfa = 0
			turnCount++

		case "response.output_item.added":
			if item, ok := ev["item"].(map[string]any); ok && strField(item, "type") == "function_call" {
				if cid := strField(item, "call_id"); cid != "" {
					callNames[cid] = strField(item, "name")
				}
				if rc.EchoGate {
					replyGen.Add(1)
					replyActive.Store(true)
				}
			}

		case "response.function_call_arguments.done":
			cid := strField(ev, "call_id")
			name := strField(ev, "name")
			if name == "" {
				name = callNames[cid]
			}
			args := strField(ev, "arguments")
			if cid != "" && name != "" {
				pendingCalls = append(pendingCalls, pendingToolCall{
					CallID: cid,
					Name:   name,
					Args:   args,
				})
				log.Printf("[conn=%d] realtime tool_call queued turn=%d id=%s name=%s args=%s",
					cs.id, turnCount, cid, name, truncateForLog(args, 200))
			}

		case "response.output_audio.delta", "response.audio.delta":
			b64 := strField(ev, "delta")
			if b64 == "" {
				continue
			}
			pcm, derr := base64.StdEncoding.DecodeString(b64)
			if derr != nil || len(pcm) == 0 {
				continue
			}
			if streamer == nil {
				ref := speechStoppedAt
				if ref.IsZero() {
					ref = respCreatedAt
				}
				if !ref.IsZero() {
					ttfa = time.Since(ref)
				}
				if rc.EchoGate {
					replyGen.Add(1)
					replyActive.Store(true)
				}
				st, serr := newReplyAudioStreamer(ctx, cs, realtimePCMRate, it.sampleRate)
				if serr != nil {
					log.Printf("[conn=%d] realtime open reply streamer failed: %v", cs.id, serr)
					replyActive.Store(false)
					continue
				}
				streamer = st
				log.Printf("[conn=%d] realtime turn=%d first_audio=%s", cs.id, turnCount, ttfa.Round(time.Millisecond))
			}
			if werr := streamer.WritePCM(pcm); werr != nil {
				log.Printf("[conn=%d] realtime write PCM failed: %v", cs.id, werr)
			}

		case "response.output_audio_transcript.delta", "response.audio_transcript.delta":
			transcriptBuf.WriteString(strField(ev, "delta"))

		case "response.output_audio.done", "response.audio.done":
			closeStreamerAndWaitEcho()

		case "response.done":
			if len(pendingCalls) > 0 && ((cs.ble != nil && cs.ble.cfg.active()) || (cs.ha != nil && cs.ha.active()) || cs.webSearch.active()) {
				if streamer != nil {
					_ = streamer.Close()
					streamer = nil
				}
				calls := pendingCalls
				pendingCalls = nil
				toolBusy.Store(true)
				if rc.EchoGate {
					replyGen.Add(1)
					replyActive.Store(true)
				}
				tc := cs.currentToolContext(it)
				city := it.city
				log.Printf("[conn=%d] realtime turn=%d executing %d tool(s) vin=%s parked=%q city=%q",
					cs.id, turnCount, len(calls), tc.VIN, tc.Parked, city)
				go func(calls []pendingToolCall, tc bleToolContext, city string) {
					defer toolBusy.Store(false)
					for _, call := range calls {
						if ctx.Err() != nil {
							return
						}
						var output string
						if cs.webSearch.active() && cs.webSearch.handlesTool(call.Name) {
							toolCtx, cancel := context.WithTimeout(ctx, cs.webSearch.cfg.Timeout*2+2*time.Second)
							output = cs.webSearch.executeTool(toolCtx, city, call.Args)
							cancel()
						} else if cs.ha != nil && cs.ha.active() && cs.ha.handlesTool(call.Name) {
							toolCtx, cancel := context.WithTimeout(ctx, cs.ha.cfg.Timeout)
							output = cs.ha.executeTool(toolCtx, call.Name, call.Args)
							cancel()
						} else if cs.ble != nil && cs.ble.cfg.active() {
							toolCtx, cancel := context.WithTimeout(ctx, cs.ble.cfg.Timeout)
							output = cs.ble.executeTool(toolCtx, tc, call.Name, call.Args)
							cancel()
						} else {
							output = jsonToolResult(map[string]any{"ok": false, "error": fmt.Sprintf("工具 %s 未启用", call.Name)})
						}
						if err := sendWS(map[string]any{
							"type": "conversation.item.create",
							"item": map[string]any{
								"type":    "function_call_output",
								"call_id": call.CallID,
								"output":  output,
							},
						}); err != nil {
							log.Printf("[conn=%d] realtime send function_call_output err: %v", cs.id, err)
							replyActive.Store(false)
							return
						}
					}
					if err := sendWS(map[string]any{"type": "response.create"}); err != nil {
						log.Printf("[conn=%d] realtime send response.create err: %v", cs.id, err)
						replyActive.Store(false)
					}
				}(calls, tc, city)
				continue
			}

			if streamer != nil {
				closeStreamerAndWaitEcho()
			} else if rc.EchoGate && replyActive.Load() && !toolBusy.Load() {
				// Response ended without audio; make sure echo gate does not stay latched.
				replyActive.Store(false)
			}
			log.Printf("[conn=%d] realtime turn=%d done ttfa=%s reply=%q",
				cs.id, turnCount, ttfa.Round(time.Millisecond), strings.TrimSpace(transcriptBuf.String()))

		case "error":
			log.Printf("[conn=%d] realtime server error: %s", cs.id, string(raw))
			readyOnce.Do(func() { close(sessionReady) })
		}
	}
}
