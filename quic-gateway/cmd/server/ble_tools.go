package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const milesToKm = 1.60934

type bleConfig struct {
	Enabled          bool
	ProxyURL         string
	DefaultVIN       string
	ConfirmSensitive bool
	Timeout          time.Duration
}

func (bc bleConfig) active() bool {
	return bc.Enabled && strings.TrimSpace(bc.ProxyURL) != ""
}

type bleToolContext struct {
	VIN    string
	Parked string // "true" | "false" | ""
}

type bleClient struct {
	cfg  bleConfig
	http *http.Client
}

func newBLEClient(cfg bleConfig) *bleClient {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 18 * time.Second
	}
	return &bleClient{
		cfg: cfg,
		http: &http.Client{
			Timeout: timeout,
		},
	}
}

func isLikelyVIN(s string) bool {
	s = strings.TrimSpace(s)
	if len(s) != 17 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isDigit := c >= '0' && c <= '9'
		isUpper := c >= 'A' && c <= 'Z'
		if !isDigit && !isUpper {
			return false
		}
		if c == 'I' || c == 'O' || c == 'Q' {
			return false
		}
	}
	return true
}

func (c *bleClient) resolveVIN(tc bleToolContext) (string, error) {
	if cand := strings.ToUpper(strings.TrimSpace(tc.VIN)); isLikelyVIN(cand) {
		return cand, nil
	}
	if cand := strings.ToUpper(strings.TrimSpace(c.cfg.DefaultVIN)); isLikelyVIN(cand) {
		return cand, nil
	}
	return "", fmt.Errorf("未识别到有效车辆 VIN，请在服务端配置 BLE_PROXY_VIN 或确认车机 mTLS 证书")
}

func (c *bleClient) baseURL() string {
	return strings.TrimRight(strings.TrimSpace(c.cfg.ProxyURL), "/")
}

type bleProxyEnvelope struct {
	Response struct {
		Result   bool            `json:"result"`
		Reason   string          `json:"reason"`
		VIN      string          `json:"vin"`
		Command  string          `json:"command"`
		Response json.RawMessage `json:"response"`
	} `json:"response"`
}

func (c *bleClient) postCommand(ctx context.Context, vin, cmd string, body map[string]any) (json.RawMessage, error) {
	endpoint := fmt.Sprintf("%s/api/1/vehicles/%s/command/%s?wait=true", c.baseURL(), url.PathEscape(vin), url.PathEscape(cmd))
	var reqBody io.Reader
	if len(body) > 0 {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("marshal command body: %w", err)
		}
		reqBody = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, reqBody)
	if err != nil {
		return nil, err
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	return c.doProxyRequest(req)
}

func (c *bleClient) getVehicleData(ctx context.Context, vin string, endpoints []string, wakeup bool) (json.RawMessage, error) {
	q := url.Values{}
	if len(endpoints) > 0 {
		q.Set("endpoints", strings.Join(endpoints, ","))
	}
	if wakeup {
		q.Set("wakeup", "true")
	}
	endpoint := fmt.Sprintf("%s/api/1/vehicles/%s/vehicle_data?%s", c.baseURL(), url.PathEscape(vin), q.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	return c.doProxyRequest(req)
}

func (c *bleClient) getBodyControllerState(ctx context.Context, vin string) (json.RawMessage, error) {
	endpoint := fmt.Sprintf("%s/api/1/vehicles/%s/body_controller_state", c.baseURL(), url.PathEscape(vin))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	return c.doProxyRequest(req)
}

func (c *bleClient) doProxyRequest(req *http.Request) (json.RawMessage, error) {
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("蓝牙控车代理连接失败（车辆可能不在蓝牙覆盖范围内或代理离线）: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("读取蓝牙代理响应失败: %w", err)
	}
	var env bleProxyEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("蓝牙代理返回异常（HTTP %d）: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if !env.Response.Result {
		reason := strings.TrimSpace(env.Response.Reason)
		if reason == "" {
			reason = fmt.Sprintf("HTTP %d", resp.StatusCode)
		}
		return nil, fmt.Errorf("%s", reason)
	}
	return env.Response.Response, nil
}

// realtimeToolDefs returns the OpenAI Realtime function tool definitions (flat Realtime schema).
func realtimeToolDefs(confirmSensitive bool) []map[string]any {
	confirmNote := "驻车状态下可直接执行。"
	if confirmSensitive {
		confirmNote = "对 open_front_trunk、open_rear_trunk、unlock_doors、honk_horn 四个敏感动作，必须先向车主口头确认并得到明确同意后，才能将 confirmed 设为 true 执行。"
	}
	return []map[string]any{
		{
			"type":        "function",
			"name":        "get_vehicle_status",
			"description": "查询当前特斯拉车辆实时状态：电量与续航、充电功率、车内外温度与空调座椅状态、四轮胎压、门窗后备箱与锁车/哨兵状态、档位与总里程、媒体及软件更新。",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"categories": map[string]any{
						"type":        "array",
						"description": "需要查询的状态类别，可多选，尽量只选用户问到的类别以加快速度。",
						"items": map[string]any{
							"type": "string",
							"enum": []string{"charge", "climate", "tires", "closures", "drive", "media", "software"},
						},
					},
					"wakeup": map[string]any{
						"type":        "boolean",
						"description": "仅当车辆处于休眠状态且需要唤醒读取时设为 true，默认 false。",
					},
				},
				"required": []string{"categories"},
			},
		},
		{
			"type":        "function",
			"name":        "control_climate",
			"description": "控制车内空调、主副驾温度、座椅加热/通风、方向盘加热、自动座椅温控、最大除霜、生物防御模式、空调保持/宠物/露营模式、座舱过热保护。",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"action": map[string]any{
						"type": "string",
						"enum": []string{
							"ac_on", "ac_off", "set_temps",
							"seat_heater", "seat_cooler", "steering_wheel_heater", "auto_seat_climate",
							"defrost_max", "bioweapon_mode", "climate_keeper", "cabin_overheat_protection",
						},
					},
					"driver_temp": map[string]any{
						"type":        "number",
						"description": "主驾设定温度（摄氏度，15 到 28），仅 set_temps 使用。",
					},
					"passenger_temp": map[string]any{
						"type":        "number",
						"description": "副驾设定温度（摄氏度，15 到 28），仅 set_temps 使用；省略时与 driver_temp 相同。",
					},
					"seat_position": map[string]any{
						"type":        "string",
						"enum":        []string{"front_left", "front_right", "rear_left", "rear_center", "rear_right", "all"},
						"description": "座椅位置：front_left=主驾, front_right=副驾, rear_left/rear_center/rear_right=后排, all=前排全部（用于 auto_seat_climate）。",
					},
					"level": map[string]any{
						"type":        "integer",
						"description": "座椅加热或通风档位：0=关闭, 1=低, 2=中, 3=高。",
					},
					"on": map[string]any{
						"type":        "boolean",
						"description": "开关状态，用于 steering_wheel_heater、auto_seat_climate、defrost_max、bioweapon_mode、cabin_overheat_protection。",
					},
					"keeper_mode": map[string]any{
						"type":        "string",
						"enum":        []string{"off", "keep", "dog", "camp"},
						"description": "空调保持模式：off=关, keep=保持温度, dog=宠物模式, camp=露营模式。",
					},
					"fan_only": map[string]any{
						"type":        "boolean",
						"description": "仅 cabin_overheat_protection 使用：true 表示仅通风不含空调制冷。",
					},
				},
				"required": []string{"action"},
			},
		},
		{
			"type":        "function",
			"name":        "control_body",
			"description": "控制车身部件：车窗留缝透气/一键关窗、后备箱开/关、前备箱打开、锁车/解锁、哨兵模式开关、闪灯、鸣笛。" + confirmNote,
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"action": map[string]any{
						"type": "string",
						"enum": []string{
							"vent_windows", "close_windows",
							"open_rear_trunk", "close_rear_trunk", "open_front_trunk",
							"lock_doors", "unlock_doors",
							"sentry_on", "sentry_off",
							"flash_lights", "honk_horn",
						},
					},
					"confirmed": map[string]any{
						"type":        "boolean",
						"description": "仅当已向车主口头确认敏感操作并得到明确同意时设为 true，默认 false。",
					},
				},
				"required": []string{"action"},
			},
		},
		{
			"type":        "function",
			"name":        "control_charging",
			"description": "控制车辆充电：打开/关闭充电口盖、开始/停止充电、设置充电电量上限（50%-100%）、设置充电电流（1-48A）。",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"action": map[string]any{
						"type": "string",
						"enum": []string{
							"open_charge_port", "close_charge_port",
							"charge_start", "charge_stop",
							"set_charge_limit", "set_charging_amps",
						},
					},
					"percent": map[string]any{
						"type":        "integer",
						"description": "充电电量上限百分比（50 到 100），仅 set_charge_limit 使用。",
					},
					"amps": map[string]any{
						"type":        "integer",
						"description": "充电电流安培数（1 到 48），仅 set_charging_amps 使用。",
					},
				},
				"required": []string{"action"},
			},
		},
		{
			"type":        "function",
			"name":        "control_media",
			"description": "控制车机媒体播放与音量：播放/暂停、设置音量（0 到 10）、调高/调低音量、下一曲/上一曲。",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"action": map[string]any{
						"type": "string",
						"enum": []string{"toggle_playback", "set_volume", "volume_up", "volume_down", "next_track", "prev_track"},
					},
					"volume": map[string]any{
						"type":        "number",
						"description": "目标音量数值（0 到 10，支持 0.5 步进），仅 set_volume 使用。",
					},
				},
				"required": []string{"action"},
			},
		},
	}
}

func (c *bleClient) executeTool(ctx context.Context, tc bleToolContext, name, rawArgs string) string {
	t0 := time.Now()
	result := c.dispatchTool(ctx, tc, name, rawArgs)
	raw, err := json.Marshal(result)
	if err != nil {
		raw = []byte(`{"ok":false,"error":"internal marshal error"}`)
	}
	log.Printf("[ble-tool] name=%s vin=%s parked=%q elapsed=%s args=%s result=%s",
		name, tc.VIN, tc.Parked, time.Since(t0).Round(time.Millisecond), truncateForLog(rawArgs, 200), truncateForLog(string(raw), 320))
	return string(raw)
}

func truncateForLog(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

func (c *bleClient) dispatchTool(ctx context.Context, tc bleToolContext, name, rawArgs string) map[string]any {
	if !c.cfg.active() {
		return map[string]any{"ok": false, "error": "蓝牙控车功能未启用"}
	}
	vin, err := c.resolveVIN(tc)
	if err != nil {
		return map[string]any{"ok": false, "error": err.Error()}
	}
	var args map[string]any
	if strings.TrimSpace(rawArgs) != "" {
		if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
			return map[string]any{"ok": false, "error": fmt.Sprintf("参数解析失败: %v", err)}
		}
	}
	if args == nil {
		args = map[string]any{}
	}

	switch name {
	case "get_vehicle_status":
		return c.handleGetStatus(ctx, vin, args)
	case "control_climate":
		return c.handleClimate(ctx, vin, tc.Parked, args)
	case "control_body":
		return c.handleBody(ctx, vin, tc.Parked, args)
	case "control_charging":
		return c.handleCharging(ctx, vin, tc.Parked, args)
	case "control_media":
		return c.handleMedia(ctx, vin, args)
	default:
		return map[string]any{"ok": false, "error": fmt.Sprintf("不支持的工具: %s", name)}
	}
}

func normalizeCategory(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "charge", "charge_state", "battery", "电量", "续航", "充电", "电池":
		return "charge"
	case "climate", "climate_state", "hvac", "ac", "空调", "温度", "座椅":
		return "climate"
	case "tires", "tire", "tpms", "tire_pressure_state", "胎压", "轮胎":
		return "tires"
	case "closures", "closures_state", "doors", "windows", "lock", "门窗", "锁车", "车门", "车窗", "后备箱", "哨兵":
		return "closures"
	case "drive", "drive_state", "odometer", "里程", "挡位", "档位", "行驶":
		return "drive"
	case "media", "media_state", "媒体", "音乐", "音量":
		return "media"
	case "software", "software_update_state", "软件", "更新", "系统版本":
		return "software"
	default:
		return ""
	}
}

func (c *bleClient) handleGetStatus(ctx context.Context, vin string, args map[string]any) map[string]any {
	var cats []string
	seen := map[string]bool{}
	if rawList, ok := args["categories"].([]any); ok {
		for _, item := range rawList {
			if s, ok := item.(string); ok {
				if norm := normalizeCategory(s); norm != "" && !seen[norm] {
					seen[norm] = true
					cats = append(cats, norm)
				}
			}
		}
	}
	if len(cats) == 0 {
		cats = []string{"charge", "climate"}
	}
	wakeup := boolField(args, "wakeup")

	endpointMap := map[string]string{
		"charge":   "charge_state",
		"climate":  "climate_state",
		"tires":    "tire_pressure_state",
		"closures": "closures_state",
		"drive":    "drive_state",
		"media":    "media_state",
		"software": "software_update_state",
	}
	var endpoints []string
	needBodyState := false
	for _, cat := range cats {
		if ep, ok := endpointMap[cat]; ok {
			endpoints = append(endpoints, ep)
		}
		if cat == "closures" {
			needBodyState = true
		}
	}

	rawVD, err := c.getVehicleData(ctx, vin, endpoints, wakeup)
	if err != nil {
		return map[string]any{"ok": false, "error": err.Error()}
	}
	var vd map[string]json.RawMessage
	if err := json.Unmarshal(rawVD, &vd); err != nil {
		return map[string]any{"ok": false, "error": fmt.Sprintf("解析车况数据失败: %v", err)}
	}

	out := map[string]any{
		"ok":    true,
		"vin":   vin,
		"units": "距离为公里(km)，温度为摄氏度(°C)，胎压为 bar",
	}
	for _, cat := range cats {
		ep := endpointMap[cat]
		subRaw, ok := vd[ep]
		if !ok || len(subRaw) == 0 {
			continue
		}
		switch cat {
		case "charge":
			out["charge"] = summarizeChargeState(subRaw)
		case "climate":
			out["climate"] = summarizeClimateState(subRaw)
		case "drive":
			out["drive"] = summarizeDriveState(subRaw)
		default:
			var obj any
			if json.Unmarshal(subRaw, &obj) == nil {
				out[cat] = obj
			}
		}
	}
	if needBodyState {
		if bcsRaw, berr := c.getBodyControllerState(ctx, vin); berr == nil {
			var bcs any
			if json.Unmarshal(bcsRaw, &bcs) == nil {
				out["body_controller_state"] = bcs
			}
		}
	}
	return out
}

func round1(v float64) float64 {
	return math.Round(v*10) / 10
}

func summarizeChargeState(raw json.RawMessage) map[string]any {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	res := map[string]any{}
	copyKeys := []string{
		"battery_level", "usable_battery_level", "charging_state",
		"charge_limit_soc", "charger_power", "charger_actual_current",
		"charger_voltage", "charge_amps", "minutes_to_full_charge",
		"charge_port_door_open", "charge_energy_added",
	}
	for _, k := range copyKeys {
		if v, ok := m[k]; ok {
			res[k] = v
		}
	}
	if miles, ok := m["battery_range"].(float64); ok && miles > 0 {
		res["battery_range_km"] = round1(miles * milesToKm)
	}
	if miles, ok := m["est_battery_range"].(float64); ok && miles > 0 {
		res["est_battery_range_km"] = round1(miles * milesToKm)
	}
	return res
}

func summarizeClimateState(raw json.RawMessage) map[string]any {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	res := map[string]any{}
	copyKeys := []string{
		"is_climate_on", "inside_temp", "outside_temp",
		"driver_temp_setting", "passenger_temp_setting", "fan_status",
		"seat_heater_left", "seat_heater_right",
		"seat_heater_rear_left", "seat_heater_rear_center", "seat_heater_rear_right",
		"steering_wheel_heater", "steering_wheel_heat_level",
		"is_front_defroster_on", "is_rear_defroster_on",
		"bioweapon_mode", "climate_keeper_mode", "cabin_overheat_protection",
	}
	for _, k := range copyKeys {
		if v, ok := m[k]; ok {
			res[k] = v
		}
	}
	return res
}

func summarizeDriveState(raw json.RawMessage) map[string]any {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	res := map[string]any{}
	for _, k := range []string{"shift_state", "power"} {
		if v, ok := m[k]; ok {
			res[k] = v
		}
	}
	if mph, ok := m["speed"].(float64); ok {
		res["speed_kmh"] = round1(mph * milesToKm)
	}
	if miles, ok := m["odometer"].(float64); ok && miles > 0 {
		res["odometer_km"] = round1(miles * milesToKm)
	}
	return res
}

func floatField(m map[string]any, k string) (float64, bool) {
	v, ok := m[k]
	if !ok || v == nil {
		return 0, false
	}
	switch x := v.(type) {
	case float64:
		return x, true
	case int:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func boolFieldOpt(m map[string]any, k string) (bool, bool) {
	v, ok := m[k]
	if !ok || v == nil {
		return false, false
	}
	b, ok := v.(bool)
	return b, ok
}

func (c *bleClient) handleClimate(ctx context.Context, vin, parked string, args map[string]any) map[string]any {
	action := strings.ToLower(strings.TrimSpace(strField(args, "action")))
	switch action {
	case "ac_on":
		if _, err := c.postCommand(ctx, vin, "auto_conditioning_start", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已打开空调"}

	case "ac_off":
		if _, err := c.postCommand(ctx, vin, "auto_conditioning_stop", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已关闭空调"}

	case "set_temps":
		dt, ok := floatField(args, "driver_temp")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少 driver_temp 参数"}
		}
		pt, ok := floatField(args, "passenger_temp")
		if !ok {
			pt = dt
		}
		if dt < 15 || dt > 28 || pt < 15 || pt > 28 {
			return map[string]any{"ok": false, "error": "空调温度必须在 15 到 28 摄氏度之间"}
		}
		body := map[string]any{"driver_temp": dt, "passenger_temp": pt}
		if _, err := c.postCommand(ctx, vin, "set_temps", body); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "driver_temp": dt, "passenger_temp": pt}

	case "seat_heater":
		seat := strings.ToLower(strings.TrimSpace(strField(args, "seat_position")))
		if seat == "" {
			seat = "front_left"
		}
		if seat == "all" {
			seat = "front_left"
		}
		lvlFloat, ok := floatField(args, "level")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少座椅加热档位 level（0-3）"}
		}
		lvl := int(math.Round(lvlFloat))
		if lvl < 0 || lvl > 3 {
			return map[string]any{"ok": false, "error": "座椅加热档位必须在 0 到 3 之间"}
		}
		body := map[string]any{"seat_position": seat, "level": lvl}
		if _, err := c.postCommand(ctx, vin, "remote_seat_heater_request", body); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "seat_position": seat, "level": lvl}

	case "seat_cooler":
		seat := strings.ToLower(strings.TrimSpace(strField(args, "seat_position")))
		if seat == "" || seat == "all" {
			seat = "front_left"
		}
		if seat != "front_left" && seat != "front_right" {
			return map[string]any{"ok": false, "error": "座椅通风仅支持前排 front_left 或 front_right"}
		}
		lvlFloat, ok := floatField(args, "level")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少座椅通风档位 level（0-3）"}
		}
		lvl := int(math.Round(lvlFloat))
		if lvl < 0 || lvl > 3 {
			return map[string]any{"ok": false, "error": "座椅通风档位必须在 0 到 3 之间"}
		}
		body := map[string]any{"seat_position": seat, "seat_cooler_level": lvl}
		if _, err := c.postCommand(ctx, vin, "remote_seat_cooler_request", body); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "seat_position": seat, "level": lvl}

	case "steering_wheel_heater":
		on, ok := boolFieldOpt(args, "on")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少 on 布尔参数"}
		}
		if _, err := c.postCommand(ctx, vin, "remote_steering_wheel_heater_request", map[string]any{"on": on}); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "on": on}

	case "auto_seat_climate":
		seat := strings.ToLower(strings.TrimSpace(strField(args, "seat_position")))
		if seat == "" {
			seat = "all"
		}
		if seat != "front_left" && seat != "front_right" && seat != "all" {
			return map[string]any{"ok": false, "error": "自动座椅温控仅支持 front_left、front_right 或 all"}
		}
		on, ok := boolFieldOpt(args, "on")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少 on 布尔参数"}
		}
		body := map[string]any{"auto_seat_position": seat, "auto_climate_on": on}
		if _, err := c.postCommand(ctx, vin, "remote_auto_seat_climate_request", body); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "seat_position": seat, "on": on}

	case "defrost_max":
		on, ok := boolFieldOpt(args, "on")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少 on 布尔参数"}
		}
		if _, err := c.postCommand(ctx, vin, "set_preconditioning_max", map[string]any{"on": on}); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "on": on}

	case "bioweapon_mode":
		on, ok := boolFieldOpt(args, "on")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少 on 布尔参数"}
		}
		if _, err := c.postCommand(ctx, vin, "set_bioweapon_mode", map[string]any{"on": on, "manual_override": true}); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "on": on}

	case "climate_keeper":
		mode := strings.ToLower(strings.TrimSpace(strField(args, "keeper_mode")))
		switch mode {
		case "off", "keep", "dog", "camp":
		default:
			return map[string]any{"ok": false, "error": "keeper_mode 必须为 off、keep、dog 或 camp"}
		}
		if parked == "false" && mode != "off" {
			return map[string]any{"ok": false, "blocked": "driving", "error": "车辆正在行驶中，驻车后才可开启保持/宠物/露营模式"}
		}
		if _, err := c.postCommand(ctx, vin, "set_climate_keeper_mode", map[string]any{"climate_keeper_mode": mode}); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "keeper_mode": mode}

	case "cabin_overheat_protection":
		on, ok := boolFieldOpt(args, "on")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少 on 布尔参数"}
		}
		fanOnly := boolField(args, "fan_only")
		if _, err := c.postCommand(ctx, vin, "set_cabin_overheat_protection", map[string]any{"on": on, "fan_only": fanOnly}); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "on": on, "fan_only": fanOnly}

	default:
		return map[string]any{"ok": false, "error": fmt.Sprintf("不支持的空调控制动作: %s", action)}
	}
}

func (c *bleClient) handleBody(ctx context.Context, vin, parked string, args map[string]any) map[string]any {
	action := strings.ToLower(strings.TrimSpace(strField(args, "action")))
	confirmed := boolField(args, "confirmed")

	// Driving-state safety guard.
	drivingBlocked := map[string]string{
		"open_rear_trunk":  "打开后备箱",
		"close_rear_trunk": "关闭后备箱",
		"open_front_trunk": "打开前备箱",
		"unlock_doors":     "解锁车门",
		"sentry_on":        "开启哨兵模式",
		"sentry_off":       "关闭哨兵模式",
		"flash_lights":     "闪灯",
		"honk_horn":        "鸣笛",
	}
	if parked == "false" {
		if label, blocked := drivingBlocked[action]; blocked {
			return map[string]any{
				"ok":      false,
				"blocked": "driving",
				"action":  action,
				"error":   fmt.Sprintf("车辆正在行驶中，出于安全限制禁止执行“%s”", label),
			}
		}
	}

	// Sensitive-action verbal confirmation guard.
	sensitiveLabels := map[string]string{
		"open_front_trunk": "打开前备箱（开启后需要手动合上）",
		"open_rear_trunk":  "打开后备箱",
		"unlock_doors":     "解锁车门",
		"honk_horn":        "鸣笛",
	}
	if c.cfg.ConfirmSensitive && !confirmed {
		if label, isSensitive := sensitiveLabels[action]; isSensitive {
			return map[string]any{
				"ok":                 false,
				"needs_confirmation": true,
				"action":             action,
				"message":            fmt.Sprintf("“%s”属于敏感操作，请先用一句话向车主确认是否执行，待车主明确同意后再次调用并将 confirmed 设为 true。", label),
			}
		}
	}

	var (
		cmd  string
		body map[string]any
		desc string
	)
	switch action {
	case "vent_windows":
		cmd, body, desc = "window_control", map[string]any{"command": "vent"}, "已将车窗留缝透气"
	case "close_windows":
		cmd, body, desc = "window_control", map[string]any{"command": "close"}, "已关闭全部车窗"
	case "open_rear_trunk":
		cmd, desc = "open_trunk", "已打开后备箱"
	case "close_rear_trunk":
		cmd, desc = "close_trunk", "已关闭后备箱"
	case "open_front_trunk":
		cmd, body, desc = "actuate_trunk", map[string]any{"which_trunk": "front"}, "已打开前备箱"
	case "lock_doors":
		cmd, desc = "door_lock", "已锁车"
	case "unlock_doors":
		cmd, desc = "door_unlock", "已解锁车门"
	case "sentry_on":
		cmd, body, desc = "set_sentry_mode", map[string]any{"on": true}, "已开启哨兵模式"
	case "sentry_off":
		cmd, body, desc = "set_sentry_mode", map[string]any{"on": false}, "已关闭哨兵模式"
	case "flash_lights":
		cmd, desc = "flash_lights", "已闪灯"
	case "honk_horn":
		cmd, desc = "honk_horn", "已鸣笛"
	default:
		return map[string]any{"ok": false, "error": fmt.Sprintf("不支持的车身控制动作: %s", action)}
	}

	if _, err := c.postCommand(ctx, vin, cmd, body); err != nil {
		return map[string]any{"ok": false, "action": action, "error": err.Error()}
	}
	return map[string]any{"ok": true, "action": action, "message": desc}
}

func (c *bleClient) handleCharging(ctx context.Context, vin, parked string, args map[string]any) map[string]any {
	action := strings.ToLower(strings.TrimSpace(strField(args, "action")))
	if parked == "false" {
		switch action {
		case "open_charge_port", "close_charge_port", "charge_start", "charge_stop":
			return map[string]any{"ok": false, "blocked": "driving", "action": action, "error": "车辆正在行驶中，无法操作充电口或启停充电"}
		}
	}

	switch action {
	case "open_charge_port":
		if _, err := c.postCommand(ctx, vin, "charge_port_door_open", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已打开充电口盖"}
	case "close_charge_port":
		if _, err := c.postCommand(ctx, vin, "charge_port_door_close", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已关闭充电口盖"}
	case "charge_start":
		if _, err := c.postCommand(ctx, vin, "charge_start", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已开始充电"}
	case "charge_stop":
		if _, err := c.postCommand(ctx, vin, "charge_stop", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已停止充电"}
	case "set_charge_limit":
		pctFloat, ok := floatField(args, "percent")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少充电上限 percent（50-100）"}
		}
		pct := int(math.Round(pctFloat))
		if pct < 50 || pct > 100 {
			return map[string]any{"ok": false, "error": "充电上限百分比必须在 50 到 100 之间"}
		}
		if _, err := c.postCommand(ctx, vin, "set_charge_limit", map[string]any{"percent": pct}); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "percent": pct}
	case "set_charging_amps":
		ampsFloat, ok := floatField(args, "amps")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少充电电流 amps（1-48）"}
		}
		amps := int(math.Round(ampsFloat))
		if amps < 1 || amps > 48 {
			return map[string]any{"ok": false, "error": "充电电流必须在 1 到 48 安培之间"}
		}
		if _, err := c.postCommand(ctx, vin, "set_charging_amps", map[string]any{"charging_amps": amps}); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "amps": amps}
	default:
		return map[string]any{"ok": false, "error": fmt.Sprintf("不支持的充电控制动作: %s", action)}
	}
}

func (c *bleClient) handleMedia(ctx context.Context, vin string, args map[string]any) map[string]any {
	action := strings.ToLower(strings.TrimSpace(strField(args, "action")))
	switch action {
	case "toggle_playback":
		if _, err := c.postCommand(ctx, vin, "media_toggle_playback", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已切换媒体播放状态"}
	case "set_volume":
		vol, ok := floatField(args, "volume")
		if !ok {
			return map[string]any{"ok": false, "error": "缺少音量参数 volume（0-10）"}
		}
		if vol < 0 || vol > 10 {
			return map[string]any{"ok": false, "error": "音量必须在 0 到 10 之间"}
		}
		if _, err := c.postCommand(ctx, vin, "adjust_volume", map[string]any{"volume": vol}); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "volume": vol}
	case "volume_up":
		if _, err := c.postCommand(ctx, vin, "media_volume_up", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已调高音量"}
	case "volume_down":
		if _, err := c.postCommand(ctx, vin, "media_volume_down", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已调低音量"}
	case "next_track":
		if _, err := c.postCommand(ctx, vin, "media_next_track", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已切换到下一曲"}
	case "prev_track":
		if _, err := c.postCommand(ctx, vin, "media_prev_track", nil); err != nil {
			return map[string]any{"ok": false, "action": action, "error": err.Error()}
		}
		return map[string]any{"ok": true, "action": action, "message": "已切换到上一曲"}
	default:
		return map[string]any{"ok": false, "error": fmt.Sprintf("不支持的媒体控制动作: %s", action)}
	}
}
