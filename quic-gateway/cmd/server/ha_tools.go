package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type haConfig struct {
	Enabled     bool
	DevicesFile string
	Timeout     time.Duration
}

type haDevicesFileSchema struct {
	Instances map[string]haInstanceConfig `json:"instances"`
	Devices   map[string]haDeviceConfig   `json:"devices"`
}

type haInstanceConfig struct {
	Name      string `json:"name"`
	RestURL   string `json:"rest_url"`
	TokenEnv  string `json:"token_env"`
	MCPURLEnv string `json:"mcp_url_env"`
}

type haDeviceConfig struct {
	Instance         string   `json:"instance"`
	Name             string   `json:"name"`
	Aliases          []string `json:"aliases"`
	Kind             string   `json:"kind"` // idempotent_gate | cover | switch | light | script | scene
	EntityID         string   `json:"entity_id"`
	StateEntity      string   `json:"state_entity"`
	OpenState        string   `json:"open_state"`
	ClosedState      string   `json:"closed_state"`
	IdempotentScript string   `json:"idempotent_script"`
	ToggleScript     string   `json:"toggle_script"`
	CooldownSec      int      `json:"cooldown_sec"`
	Confirm          bool     `json:"confirm"`
	Description      string   `json:"description"`
}

type haEntityState struct {
	EntityID    string         `json:"entity_id"`
	State       string         `json:"state"`
	Attributes  map[string]any `json:"attributes"`
	LastChanged string         `json:"last_changed"`
}

type haInstanceConn struct {
	id        string
	name      string
	transport string // "rest" | "mcp"
	restURL   string
	token     string
	mcpURL    string
	http      *http.Client

	mcpMu        sync.Mutex
	mcpSessionID string
	rpcID        atomic.Int64
}

type haClient struct {
	cfg         haConfig
	instances   map[string]*haInstanceConn
	devices     map[string]haDeviceConfig
	deviceOrder []string

	cooldownMu sync.Mutex
	lastExec   map[string]time.Time
}

func newHAClient(cfg haConfig) (*haClient, error) {
	if !cfg.Enabled || strings.TrimSpace(cfg.DevicesFile) == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(cfg.DevicesFile)
	if err != nil {
		return nil, fmt.Errorf("read HA_DEVICES_FILE %s: %w", cfg.DevicesFile, err)
	}
	var schema haDevicesFileSchema
	if err := json.Unmarshal(raw, &schema); err != nil {
		return nil, fmt.Errorf("parse HA_DEVICES_FILE %s: %w", cfg.DevicesFile, err)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 12 * time.Second
	}
	httpCli := &http.Client{Timeout: timeout}

	instances := make(map[string]*haInstanceConn)
	for id, icfg := range schema.Instances {
		token := ""
		if strings.TrimSpace(icfg.TokenEnv) != "" {
			token = strings.TrimSpace(os.Getenv(strings.TrimSpace(icfg.TokenEnv)))
		}
		mcpURL := ""
		if strings.TrimSpace(icfg.MCPURLEnv) != "" {
			mcpURL = strings.TrimSpace(os.Getenv(strings.TrimSpace(icfg.MCPURLEnv)))
		}
		restURL := strings.TrimRight(strings.TrimSpace(icfg.RestURL), "/")
		name := strings.TrimSpace(icfg.Name)
		if name == "" {
			name = id
		}
		if restURL != "" && token != "" {
			instances[id] = &haInstanceConn{
				id:        id,
				name:      name,
				transport: "rest",
				restURL:   restURL,
				token:     token,
				http:      httpCli,
			}
		} else if mcpURL != "" {
			instances[id] = &haInstanceConn{
				id:        id,
				name:      name,
				transport: "mcp",
				mcpURL:    mcpURL,
				http:      httpCli,
			}
		} else {
			log.Printf("HA instance %q (%s) skipped: neither %s nor %s is set", id, name, icfg.TokenEnv, icfg.MCPURLEnv)
		}
	}

	devices := make(map[string]haDeviceConfig)
	var order []string
	for key, dev := range schema.Devices {
		if _, ok := instances[dev.Instance]; !ok {
			log.Printf("HA device %q skipped: instance %q not configured", key, dev.Instance)
			continue
		}
		if strings.TrimSpace(dev.OpenState) == "" {
			dev.OpenState = "on"
		}
		if strings.TrimSpace(dev.ClosedState) == "" {
			dev.ClosedState = "off"
		}
		if dev.CooldownSec <= 0 {
			dev.CooldownSec = 6
		}
		if strings.TrimSpace(dev.Name) == "" {
			dev.Name = key
		}
		devices[key] = dev
		order = append(order, key)
	}
	sort.Strings(order)

	return &haClient{
		cfg:         cfg,
		instances:   instances,
		devices:     devices,
		deviceOrder: order,
		lastExec:    make(map[string]time.Time),
	}, nil
}

func (c *haClient) active() bool {
	return c != nil && c.cfg.Enabled && len(c.devices) > 0
}

func (c *haClient) handlesTool(name string) bool {
	return name == "query_home_device" || name == "control_home_device"
}

func (c *haClient) healthInfo() map[string]any {
	if !c.active() {
		return map[string]any{
			"enabled": false,
			"devices": []string{},
		}
	}
	instTransports := make(map[string]string, len(c.instances))
	for id, inst := range c.instances {
		instTransports[id] = inst.transport
	}
	return map[string]any{
		"enabled":   true,
		"devices":   c.deviceOrder,
		"instances": instTransports,
	}
}

func (c *haClient) deviceSummaryText() string {
	if !c.active() {
		return ""
	}
	parts := make([]string, 0, len(c.deviceOrder))
	for _, key := range c.deviceOrder {
		dev := c.devices[key]
		s := fmt.Sprintf("%s(%s)", dev.Name, key)
		if dev.Confirm {
			s += "[需口头确认]"
		}
		parts = append(parts, s)
	}
	return strings.Join(parts, "、")
}

func (c *haClient) realtimeToolDefs() []map[string]any {
	if !c.active() {
		return nil
	}
	descList := make([]string, 0, len(c.deviceOrder))
	for _, key := range c.deviceOrder {
		dev := c.devices[key]
		item := fmt.Sprintf("%s=%s", key, dev.Name)
		if len(dev.Aliases) > 0 {
			item += "(" + strings.Join(dev.Aliases, "/") + ")"
		}
		descList = append(descList, item)
	}
	deviceHelp := "白名单家居设备标识，可选：" + strings.Join(descList, "；")

	return []map[string]any{
		{
			"type":        "function",
			"name":        "query_home_device",
			"description": "查询已接入 Home Assistant 白名单家居设备的实时状态（例如查询车库门当前是打开还是关闭）。" + deviceHelp,
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"device": map[string]any{
						"type":        "string",
						"enum":        c.deviceOrder,
						"description": deviceHelp,
					},
				},
				"required": []string{"device"},
			},
		},
		{
			"type": "function",
			"name": "control_home_device",
			"description": "控制已接入 Home Assistant 白名单家居设备（幂等安全控制，不支持盲目 toggle）。" +
				deviceHelp +
				"。对大门/门禁类设备必须明确传 open（打开）或 close（关闭），系统会自动检查门磁状态，已处于目标状态时不会重复触发遥控器。",
			"parameters": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"device": map[string]any{
						"type":        "string",
						"enum":        c.deviceOrder,
						"description": deviceHelp,
					},
					"action": map[string]any{
						"type":        "string",
						"enum":        []string{"open", "close", "turn_on", "turn_off", "run"},
						"description": "明确的目标动作：open=打开、close=关闭、turn_on=开启、turn_off=关闭、run=执行场景/脚本。",
					},
					"confirmed": map[string]any{
						"type":        "boolean",
						"description": "仅当工具提示需要二次确认并获得用户明确同意后传 true。",
					},
				},
				"required": []string{"device", "action"},
			},
		},
	}
}

func (c *haClient) resolveDevice(raw string) (string, haDeviceConfig, bool) {
	q := strings.TrimSpace(raw)
	if q == "" && len(c.deviceOrder) == 1 {
		k := c.deviceOrder[0]
		return k, c.devices[k], true
	}
	ql := strings.ToLower(q)
	if dev, ok := c.devices[ql]; ok {
		return ql, dev, true
	}
	for _, key := range c.deviceOrder {
		dev := c.devices[key]
		if strings.EqualFold(key, q) || strings.EqualFold(dev.Name, q) {
			return key, dev, true
		}
		for _, alias := range dev.Aliases {
			if strings.EqualFold(strings.TrimSpace(alias), q) {
				return key, dev, true
			}
		}
	}
	// Substring fallback for natural spoken variants like "家里的车库门"
	for _, key := range c.deviceOrder {
		dev := c.devices[key]
		if dev.Name != "" && strings.Contains(q, dev.Name) {
			return key, dev, true
		}
		for _, alias := range dev.Aliases {
			if a := strings.TrimSpace(alias); a != "" && strings.Contains(q, a) {
				return key, dev, true
			}
		}
	}
	return "", haDeviceConfig{}, false
}

func normalizeHAAction(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "open", "打开", "开启门", "开门":
		return "open"
	case "close", "关闭", "关上", "关门":
		return "close"
	case "turn_on", "on", "开", "启动":
		return "turn_on"
	case "turn_off", "off", "关", "停止":
		return "turn_off"
	case "run", "trigger", "execute", "执行":
		return "run"
	case "toggle", "切换":
		return "toggle"
	default:
		return s
	}
}

func jsonToolResult(m map[string]any) string {
	b, err := json.Marshal(m)
	if err != nil {
		return `{"ok":false,"error":"marshal tool result failed"}`
	}
	return string(b)
}

func (c *haClient) executeTool(ctx context.Context, name, rawArgs string) string {
	if !c.active() {
		return jsonToolResult(map[string]any{"ok": false, "error": "Home Assistant 控家功能未启用"})
	}
	t0 := time.Now()
	var res map[string]any
	switch name {
	case "query_home_device":
		res = c.execQueryDevice(ctx, rawArgs)
	case "control_home_device":
		res = c.execControlDevice(ctx, rawArgs)
	default:
		res = map[string]any{"ok": false, "error": fmt.Sprintf("未知 Home Assistant 工具: %s", name)}
	}
	okVal, _ := res["ok"].(bool)
	log.Printf("[ha-tool] name=%s ok=%v dur=%s args=%s",
		name, okVal, time.Since(t0).Round(time.Millisecond), truncateForLog(rawArgs, 180))
	return jsonToolResult(res)
}

func (c *haClient) execQueryDevice(ctx context.Context, rawArgs string) map[string]any {
	var args struct {
		Device string `json:"device"`
	}
	if strings.TrimSpace(rawArgs) != "" {
		if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
			return map[string]any{"ok": false, "error": fmt.Sprintf("参数解析失败: %v", err)}
		}
	}
	key, dev, ok := c.resolveDevice(args.Device)
	if !ok {
		return map[string]any{"ok": false, "error": fmt.Sprintf("未在白名单中找到家居设备 %q，可选：%s", args.Device, c.deviceSummaryText())}
	}
	inst := c.instances[dev.Instance]
	entity := strings.TrimSpace(dev.StateEntity)
	if entity == "" {
		entity = strings.TrimSpace(dev.EntityID)
	}
	if entity == "" {
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": "该设备未配置状态传感器实体"}
	}

	st, err := inst.getState(ctx, entity)
	if err != nil {
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": err.Error()}
	}

	rawState := strings.ToLower(strings.TrimSpace(st.State))
	out := map[string]any{
		"ok":           true,
		"device":       key,
		"name":         dev.Name,
		"instance":     inst.name,
		"entity_id":    entity,
		"raw_state":    st.State,
		"last_changed": st.LastChanged,
	}

	if dev.Kind == "idempotent_gate" {
		switch rawState {
		case strings.ToLower(dev.OpenState):
			out["state"] = "open"
			out["message"] = fmt.Sprintf("%s当前处于打开状态", dev.Name)
		case strings.ToLower(dev.ClosedState):
			out["state"] = "closed"
			out["message"] = fmt.Sprintf("%s当前处于关闭状态", dev.Name)
		default:
			out["state"] = "unavailable"
			out["message"] = fmt.Sprintf("%s门磁状态异常（%s），暂时无法确认开关状态", dev.Name, st.State)
		}
		return out
	}

	out["state"] = rawState
	switch rawState {
	case "open":
		out["message"] = fmt.Sprintf("%s当前处于打开状态", dev.Name)
	case "closed":
		out["message"] = fmt.Sprintf("%s当前处于关闭状态", dev.Name)
	case "on":
		out["message"] = fmt.Sprintf("%s当前处于开启状态", dev.Name)
	case "off":
		out["message"] = fmt.Sprintf("%s当前处于关闭状态", dev.Name)
	default:
		out["message"] = fmt.Sprintf("%s当前状态为 %s", dev.Name, st.State)
	}
	return out
}

func (c *haClient) execControlDevice(ctx context.Context, rawArgs string) map[string]any {
	var args struct {
		Device    string `json:"device"`
		Action    string `json:"action"`
		Confirmed bool   `json:"confirmed"`
	}
	if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
		return map[string]any{"ok": false, "error": fmt.Sprintf("参数解析失败: %v", err)}
	}
	key, dev, ok := c.resolveDevice(args.Device)
	if !ok {
		return map[string]any{"ok": false, "error": fmt.Sprintf("未在白名单中找到家居设备 %q，可选：%s", args.Device, c.deviceSummaryText())}
	}
	action := normalizeHAAction(args.Action)
	if action == "toggle" {
		return map[string]any{
			"ok":      false,
			"device":  key,
			"name":    dev.Name,
			"error":   "出于安全限制不支持盲目 toggle，请明确指定打开(open)或关闭(close)",
		}
	}
	if dev.Confirm && !args.Confirmed {
		return map[string]any{
			"ok":                 false,
			"needs_confirmation": true,
			"device":             key,
			"name":               dev.Name,
			"action":             action,
			"message":            fmt.Sprintf("控制%s属于敏感操作，请先用一句话向用户确认，待同意后将 confirmed 设为 true 再调用。", dev.Name),
		}
	}

	inst := c.instances[dev.Instance]
	switch dev.Kind {
	case "idempotent_gate":
		return c.execIdempotentGate(ctx, inst, key, dev, action)
	case "cover":
		return c.execCover(ctx, inst, key, dev, action)
	case "switch", "light":
		return c.execSwitchOrLight(ctx, inst, key, dev, action)
	case "script", "scene":
		return c.execScriptOrScene(ctx, inst, key, dev, action)
	default:
		return map[string]any{"ok": false, "device": key, "error": fmt.Sprintf("不支持的设备类型: %s", dev.Kind)}
	}
}

func (c *haClient) execIdempotentGate(ctx context.Context, inst *haInstanceConn, key string, dev haDeviceConfig, action string) map[string]any {
	switch action {
	case "open", "turn_on":
		action = "open"
	case "close", "turn_off":
		action = "close"
	default:
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": fmt.Sprintf("%s仅支持 open 或 close，收到 %q", dev.Name, action)}
	}

	// Preferred path: invoke the HA-side idempotent script atomically with return_response=true.
	if scriptRef := strings.TrimSpace(dev.IdempotentScript); scriptRef != "" {
		domain, service := splitEntityService(scriptRef, "script")
		resp, err := inst.callService(ctx, domain, service, "", map[string]any{"target_action": action}, true)
		if err != nil {
			return map[string]any{"ok": false, "device": key, "name": dev.Name, "action": action, "error": err.Error()}
		}
		executed, _ := resp["executed"].(bool)
		if executed {
			c.markExecuted(key)
		}
		okVal := true
		if v, exists := resp["ok"].(bool); exists {
			okVal = v
		}
		out := map[string]any{
			"ok":       okVal,
			"device":   key,
			"name":     dev.Name,
			"action":   action,
			"executed": executed,
		}
		for _, field := range []string{"state", "previous_state", "cooldown", "message"} {
			if v, exists := resp[field]; exists {
				out[field] = v
			}
		}
		if _, hasMsg := out["message"]; !hasMsg {
			if executed {
				if action == "open" {
					out["message"] = fmt.Sprintf("已触发打开%s", dev.Name)
				} else {
					out["message"] = fmt.Sprintf("已触发关闭%s", dev.Name)
				}
			} else {
				out["message"] = fmt.Sprintf("%s未执行重复操作", dev.Name)
			}
		}
		return out
	}

	// Fallback path: gateway-side check state_entity -> guard cooldown -> call toggle_script.
	if strings.TrimSpace(dev.StateEntity) == "" || strings.TrimSpace(dev.ToggleScript) == "" {
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": "设备缺少 state_entity 或 toggle_script 配置"}
	}
	st, err := inst.getState(ctx, dev.StateEntity)
	if err != nil {
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "action": action, "error": err.Error()}
	}
	rawState := strings.ToLower(strings.TrimSpace(st.State))
	openVal := strings.ToLower(dev.OpenState)
	closedVal := strings.ToLower(dev.ClosedState)
	if rawState != openVal && rawState != closedVal {
		return map[string]any{
			"ok":       false,
			"executed": false,
			"device":   key,
			"name":     dev.Name,
			"state":    st.State,
			"message":  fmt.Sprintf("%s门磁状态异常（%s），为安全起见未操作", dev.Name, st.State),
		}
	}
	isOpen := rawState == openVal
	if action == "open" && isOpen {
		return map[string]any{
			"ok":       true,
			"executed": false,
			"device":   key,
			"name":     dev.Name,
			"state":    "open",
			"action":   action,
			"message":  fmt.Sprintf("%s目前已经是打开状态，未重复操作", dev.Name),
		}
	}
	if action == "close" && !isOpen {
		return map[string]any{
			"ok":       true,
			"executed": false,
			"device":   key,
			"name":     dev.Name,
			"state":    "closed",
			"action":   action,
			"message":  fmt.Sprintf("%s目前已经是关闭状态，未重复操作", dev.Name),
		}
	}
	if rem := c.cooldownRemaining(key, time.Duration(dev.CooldownSec)*time.Second); rem > 0 {
		return map[string]any{
			"ok":       true,
			"executed": false,
			"cooldown": true,
			"device":   key,
			"name":     dev.Name,
			"action":   action,
			"message":  fmt.Sprintf("%s刚刚操作过，正在动作中，请稍候", dev.Name),
		}
	}
	domain, service := splitEntityService(dev.ToggleScript, "script")
	if _, err := inst.callService(ctx, domain, service, "", nil, false); err != nil {
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "action": action, "error": err.Error()}
	}
	c.markExecuted(key)
	msg := fmt.Sprintf("已触发打开%s", dev.Name)
	if action == "close" {
		msg = fmt.Sprintf("已触发关闭%s", dev.Name)
	}
	return map[string]any{
		"ok":       true,
		"executed": true,
		"device":   key,
		"name":     dev.Name,
		"action":   action,
		"message":  msg,
	}
}

func (c *haClient) execCover(ctx context.Context, inst *haInstanceConn, key string, dev haDeviceConfig, action string) map[string]any {
	service := ""
	msg := ""
	switch action {
	case "open", "turn_on":
		service = "open_cover"
		msg = fmt.Sprintf("已打开%s", dev.Name)
	case "close", "turn_off":
		service = "close_cover"
		msg = fmt.Sprintf("已关闭%s", dev.Name)
	default:
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": fmt.Sprintf("不支持的窗帘/门动作: %s", action)}
	}
	if _, err := inst.callService(ctx, "cover", service, dev.EntityID, nil, false); err != nil {
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": err.Error()}
	}
	return map[string]any{"ok": true, "executed": true, "device": key, "name": dev.Name, "action": action, "message": msg}
}

func (c *haClient) execSwitchOrLight(ctx context.Context, inst *haInstanceConn, key string, dev haDeviceConfig, action string) map[string]any {
	service := ""
	msg := ""
	switch action {
	case "turn_on", "open":
		service = "turn_on"
		msg = fmt.Sprintf("已打开%s", dev.Name)
	case "turn_off", "close":
		service = "turn_off"
		msg = fmt.Sprintf("已关闭%s", dev.Name)
	default:
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": fmt.Sprintf("不支持的开关动作: %s", action)}
	}
	if _, err := inst.callService(ctx, dev.Kind, service, dev.EntityID, nil, false); err != nil {
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": err.Error()}
	}
	return map[string]any{"ok": true, "executed": true, "device": key, "name": dev.Name, "action": action, "message": msg}
}

func (c *haClient) execScriptOrScene(ctx context.Context, inst *haInstanceConn, key string, dev haDeviceConfig, action string) map[string]any {
	if action != "run" && action != "turn_on" && action != "open" {
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": fmt.Sprintf("场景/脚本仅支持 run，收到 %q", action)}
	}
	if dev.Kind == "scene" {
		if _, err := inst.callService(ctx, "scene", "turn_on", dev.EntityID, nil, false); err != nil {
			return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": err.Error()}
		}
		return map[string]any{"ok": true, "executed": true, "device": key, "name": dev.Name, "message": fmt.Sprintf("已执行场景%s", dev.Name)}
	}
	domain, service := splitEntityService(dev.EntityID, "script")
	if _, err := inst.callService(ctx, domain, service, "", nil, false); err != nil {
		return map[string]any{"ok": false, "device": key, "name": dev.Name, "error": err.Error()}
	}
	return map[string]any{"ok": true, "executed": true, "device": key, "name": dev.Name, "message": fmt.Sprintf("已执行%s", dev.Name)}
}

func (c *haClient) cooldownRemaining(key string, dur time.Duration) time.Duration {
	if dur <= 0 {
		return 0
	}
	c.cooldownMu.Lock()
	defer c.cooldownMu.Unlock()
	last, ok := c.lastExec[key]
	if !ok {
		return 0
	}
	rem := dur - time.Since(last)
	if rem < 0 {
		return 0
	}
	return rem
}

func (c *haClient) markExecuted(key string) {
	c.cooldownMu.Lock()
	c.lastExec[key] = time.Now()
	c.cooldownMu.Unlock()
}

func splitEntityService(ref, defaultDomain string) (string, string) {
	ref = strings.TrimSpace(ref)
	if idx := strings.IndexByte(ref, '.'); idx > 0 && idx < len(ref)-1 {
		return ref[:idx], ref[idx+1:]
	}
	return defaultDomain, ref
}

func (inst *haInstanceConn) getState(ctx context.Context, entityID string) (haEntityState, error) {
	if inst.transport == "rest" {
		return inst.restGetState(ctx, entityID)
	}
	return inst.mcpGetState(ctx, entityID)
}

func (inst *haInstanceConn) callService(ctx context.Context, domain, service, entityID string, data map[string]any, returnResponse bool) (map[string]any, error) {
	if inst.transport == "rest" {
		return inst.restCallService(ctx, domain, service, entityID, data, returnResponse)
	}
	return inst.mcpCallService(ctx, domain, service, entityID, data, returnResponse)
}

func (inst *haInstanceConn) restGetState(ctx context.Context, entityID string) (haEntityState, error) {
	endpoint := fmt.Sprintf("%s/api/states/%s", inst.restURL, url.PathEscape(entityID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return haEntityState{}, err
	}
	req.Header.Set("Authorization", "Bearer "+inst.token)
	resp, err := inst.http.Do(req)
	if err != nil {
		return haEntityState{}, fmt.Errorf("连接 Home Assistant(%s) 失败: %w", inst.name, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return haEntityState{}, fmt.Errorf("读取 Home Assistant 状态失败: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return haEntityState{}, fmt.Errorf("Home Assistant 查询状态失败 (HTTP %d): %s", resp.StatusCode, truncateForLog(strings.TrimSpace(string(raw)), 160))
	}
	var st haEntityState
	if err := json.Unmarshal(raw, &st); err != nil {
		return haEntityState{}, fmt.Errorf("解析 Home Assistant 状态失败: %w", err)
	}
	return st, nil
}

func (inst *haInstanceConn) restCallService(ctx context.Context, domain, service, entityID string, data map[string]any, returnResponse bool) (map[string]any, error) {
	endpoint := fmt.Sprintf("%s/api/services/%s/%s", inst.restURL, url.PathEscape(domain), url.PathEscape(service))
	if returnResponse {
		endpoint += "?return_response=true"
	}
	body := make(map[string]any, len(data)+1)
	for k, v := range data {
		body[k] = v
	}
	if entityID != "" {
		body["entity_id"] = entityID
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+inst.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := inst.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("调用 Home Assistant(%s) 服务失败: %w", inst.name, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("读取 Home Assistant 服务响应失败: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("Home Assistant 服务执行失败 (HTTP %d): %s", resp.StatusCode, truncateForLog(strings.TrimSpace(string(raw)), 160))
	}
	if !returnResponse || len(bytes.TrimSpace(raw)) == 0 {
		return map[string]any{}, nil
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return map[string]any{}, nil
	}
	if sr, ok := parsed["service_response"].(map[string]any); ok {
		return sr, nil
	}
	return parsed, nil
}

func (inst *haInstanceConn) mcpEnsureSession(ctx context.Context) (string, error) {
	inst.mcpMu.Lock()
	defer inst.mcpMu.Unlock()
	if inst.mcpSessionID != "" {
		return inst.mcpSessionID, nil
	}
	return inst.mcpInitLocked(ctx)
}

func (inst *haInstanceConn) mcpInitLocked(ctx context.Context) (string, error) {
	initReq := map[string]any{
		"jsonrpc": "2.0",
		"id":      inst.rpcID.Add(1),
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2024-11-05",
			"capabilities":    map[string]any{},
			"clientInfo": map[string]any{
				"name":    "tesla-voice-quic",
				"version": "1.0",
			},
		},
	}
	_, sid, status, err := inst.mcpPostRaw(ctx, "", initReq)
	if err != nil {
		return "", fmt.Errorf("Home Assistant(%s) MCP 初始化失败: %w", inst.name, err)
	}
	if status < 200 || status >= 300 {
		return "", fmt.Errorf("Home Assistant(%s) MCP 初始化返回 HTTP %d", inst.name, status)
	}
	inst.mcpSessionID = sid
	// Best-effort notifications/initialized
	_, _, _, _ = inst.mcpPostRaw(ctx, sid, map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/initialized",
	})
	return sid, nil
}

func (inst *haInstanceConn) mcpPostRaw(ctx context.Context, sid string, payload map[string]any) (map[string]any, string, int, error) {
	rawReq, err := json.Marshal(payload)
	if err != nil {
		return nil, sid, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, inst.mcpURL, bytes.NewReader(rawReq))
	if err != nil {
		return nil, sid, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if sid != "" {
		req.Header.Set("mcp-session-id", sid)
	}
	resp, err := inst.http.Do(req)
	if err != nil {
		return nil, sid, 0, err
	}
	defer resp.Body.Close()
	if newSID := strings.TrimSpace(resp.Header.Get("mcp-session-id")); newSID != "" {
		sid = newSID
	}
	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, sid, resp.StatusCode, err
	}
	if len(bytes.TrimSpace(rawResp)) == 0 {
		return nil, sid, resp.StatusCode, nil
	}
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.Contains(ct, "text/event-stream") {
		obj, perr := parseLastSSEJSON(rawResp)
		return obj, sid, resp.StatusCode, perr
	}
	var obj map[string]any
	if err := json.Unmarshal(rawResp, &obj); err != nil {
		return nil, sid, resp.StatusCode, err
	}
	return obj, sid, resp.StatusCode, nil
}

func parseLastSSEJSON(raw []byte) (map[string]any, error) {
	var last map[string]any
	var buf []string
	flush := func() {
		if len(buf) == 0 {
			return
		}
		joined := strings.Join(buf, "\n")
		buf = nil
		var obj map[string]any
		if err := json.Unmarshal([]byte(joined), &obj); err == nil {
			last = obj
		}
	}
	for _, line := range strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n") {
		if strings.HasPrefix(line, "data:") {
			buf = append(buf, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		} else if strings.TrimSpace(line) == "" {
			flush()
		}
	}
	flush()
	if last == nil {
		return nil, fmt.Errorf("empty SSE JSON payload")
	}
	return last, nil
}

func (inst *haInstanceConn) mcpCallTool(ctx context.Context, toolName string, arguments map[string]any) (string, error) {
	sid, err := inst.mcpEnsureSession(ctx)
	if err != nil {
		return "", err
	}
	reqBody := map[string]any{
		"jsonrpc": "2.0",
		"id":      inst.rpcID.Add(1),
		"method":  "tools/call",
		"params": map[string]any{
			"name":      toolName,
			"arguments": arguments,
		},
	}
	obj, _, status, err := inst.mcpPostRaw(ctx, sid, reqBody)
	if err != nil || status == http.StatusBadRequest || status == http.StatusNotFound || status == http.StatusGone || obj == nil {
		// Re-initialize MCP session once and retry (e.g. HA restarted or session expired).
		inst.mcpMu.Lock()
		inst.mcpSessionID = ""
		newSID, rerr := inst.mcpInitLocked(ctx)
		inst.mcpMu.Unlock()
		if rerr != nil {
			if err != nil {
				return "", fmt.Errorf("Home Assistant(%s) MCP 调用失败: %w", inst.name, err)
			}
			return "", rerr
		}
		reqBody["id"] = inst.rpcID.Add(1)
		obj, _, status, err = inst.mcpPostRaw(ctx, newSID, reqBody)
		if err != nil {
			return "", fmt.Errorf("Home Assistant(%s) MCP 调用失败: %w", inst.name, err)
		}
	}
	if status < 200 || status >= 300 {
		return "", fmt.Errorf("Home Assistant(%s) MCP 返回 HTTP %d", inst.name, status)
	}
	if rpcErr, ok := obj["error"].(map[string]any); ok {
		return "", fmt.Errorf("Home Assistant(%s) MCP 错误: %v", inst.name, rpcErr["message"])
	}
	res, _ := obj["result"].(map[string]any)
	contents, _ := res["content"].([]any)
	var parts []string
	for _, item := range contents {
		if m, ok := item.(map[string]any); ok && strField(m, "type") == "text" {
			parts = append(parts, strField(m, "text"))
		}
	}
	text := strings.Join(parts, "\n")
	if isErr, _ := res["isError"].(bool); isErr {
		return "", fmt.Errorf("Home Assistant(%s) 执行异常: %s", inst.name, truncateForLog(text, 180))
	}
	return text, nil
}

func (inst *haInstanceConn) mcpGetState(ctx context.Context, entityID string) (haEntityState, error) {
	text, err := inst.mcpCallTool(ctx, "ha_get_state", map[string]any{"entity_id": entityID})
	if err != nil {
		return haEntityState{}, err
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(text), &payload); err != nil {
		return haEntityState{}, fmt.Errorf("解析 HA 状态响应失败: %w", err)
	}
	var stMap map[string]any
	if dataObj, ok := payload["data"].(map[string]any); ok {
		if statesMap, ok := dataObj["states"].(map[string]any); ok {
			if single, ok := statesMap[entityID].(map[string]any); ok {
				stMap = single
			}
		} else if strField(dataObj, "entity_id") == entityID || strField(dataObj, "state") != "" {
			stMap = dataObj
		}
	}
	if stMap == nil && strField(payload, "state") != "" {
		stMap = payload
	}
	if stMap == nil {
		return haEntityState{}, fmt.Errorf("未在 Home Assistant 中找到实体 %s", entityID)
	}
	attrs, _ := stMap["attributes"].(map[string]any)
	return haEntityState{
		EntityID:    entityID,
		State:       strField(stMap, "state"),
		Attributes:  attrs,
		LastChanged: strField(stMap, "last_changed"),
	}, nil
}

func (inst *haInstanceConn) mcpCallService(ctx context.Context, domain, service, entityID string, data map[string]any, returnResponse bool) (map[string]any, error) {
	args := map[string]any{
		"domain":          domain,
		"service":         service,
		"return_response": returnResponse,
	}
	if entityID != "" {
		args["entity_id"] = entityID
	}
	if len(data) > 0 {
		args["data"] = data
	}
	text, err := inst.mcpCallTool(ctx, "ha_call_service", args)
	if err != nil {
		return nil, err
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(text), &payload); err != nil {
		return map[string]any{}, nil
	}
	if succ, exists := payload["success"].(bool); exists && !succ {
		msg := strField(payload, "error")
		if msg == "" {
			msg = strField(payload, "message")
		}
		if msg == "" {
			msg = truncateForLog(text, 160)
		}
		return nil, fmt.Errorf("Home Assistant 服务失败: %s", msg)
	}
	if sr, ok := payload["service_response"].(map[string]any); ok {
		return sr, nil
	}
	return payload, nil
}
