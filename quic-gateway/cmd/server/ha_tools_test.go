package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func writeTempHADevices(t *testing.T, schema haDevicesFileSchema) string {
	t.Helper()
	raw, err := json.Marshal(schema)
	if err != nil {
		t.Fatalf("marshal schema: %v", err)
	}
	p := filepath.Join(t.TempDir(), "ha_devices.json")
	if err := os.WriteFile(p, raw, 0o600); err != nil {
		t.Fatalf("write temp devices: %v", err)
	}
	return p
}

func TestHAIdempotentGateRESTScriptAndState(t *testing.T) {
	gateOpen := atomic.Bool{}
	var scriptCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-ha-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/states/binary_sensor.garage_door_status":
			st := "off"
			if gateOpen.Load() {
				st = "on"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entity_id":    "binary_sensor.garage_door_status",
				"state":        st,
				"last_changed": "2026-12-07T18:00:00+08:00",
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/services/script/garage_door_idempotent":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			target, _ := body["target_action"].(string)
			isOpen := gateOpen.Load()
			if target == "close" && !isOpen {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"service_response": map[string]any{
						"ok":       true,
						"executed": false,
						"state":    "closed",
						"message":  "车库门目前已经是关闭状态，未重复操作",
					},
				})
				return
			}
			if target == "open" && !isOpen {
				scriptCalls.Add(1)
				gateOpen.Store(true)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"service_response": map[string]any{
						"ok":       true,
						"executed": true,
						"state":    "closed",
						"message":  "已触发打开车库门",
					},
				})
				return
			}
			if target == "open" && isOpen {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"service_response": map[string]any{
						"ok":       true,
						"executed": false,
						"state":    "open",
						"message":  "车库门目前已经是打开状态，未重复操作",
					},
				})
				return
			}
			if target == "close" && isOpen {
				scriptCalls.Add(1)
				gateOpen.Store(false)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"service_response": map[string]any{
						"ok":       true,
						"executed": true,
						"state":    "open",
						"message":  "已触发关闭车库门",
					},
				})
				return
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	t.Setenv("TEST_HA_TOKEN", "test-ha-token")
	cfgPath := writeTempHADevices(t, haDevicesFileSchema{
		Instances: map[string]haInstanceConfig{
			"home": {Name: "home-ha", RestURL: srv.URL, TokenEnv: "TEST_HA_TOKEN"},
		},
		Devices: map[string]haDeviceConfig{
			"garage_door": {
				Instance:         "home",
				Name:             "车库门",
				Aliases:          []string{"院门"},
				Kind:             "idempotent_gate",
				StateEntity:      "binary_sensor.garage_door_status",
				OpenState:        "on",
				ClosedState:      "off",
				IdempotentScript: "script.garage_door_idempotent",
			},
		},
	})

	cli, err := newHAClient(haConfig{Enabled: true, DevicesFile: cfgPath, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("newHAClient: %v", err)
	}
	if !cli.active() {
		t.Fatalf("expected haClient active")
	}

	ctx := context.Background()

	// 1. Query closed state via Chinese alias
	var out map[string]any
	_ = json.Unmarshal([]byte(cli.executeTool(ctx, "query_home_device", `{"device":"院门"}`)), &out)
	if out["ok"] != true || out["state"] != "closed" {
		t.Fatalf("expected closed state, got %v", out)
	}

	// 2. Close while already closed -> executed=false, 0 relay actuations
	_ = json.Unmarshal([]byte(cli.executeTool(ctx, "control_home_device", `{"device":"garage_door","action":"close"}`)), &out)
	if out["ok"] != true || out["executed"] != false || scriptCalls.Load() != 0 {
		t.Fatalf("expected no-op close, got %v calls=%d", out, scriptCalls.Load())
	}

	// 3. Reject blind toggle
	_ = json.Unmarshal([]byte(cli.executeTool(ctx, "control_home_device", `{"device":"garage_door","action":"toggle"}`)), &out)
	if out["ok"] != false || scriptCalls.Load() != 0 {
		t.Fatalf("expected toggle rejection, got %v", out)
	}

	// 4. Open while closed -> executed=true, 1 actuation
	_ = json.Unmarshal([]byte(cli.executeTool(ctx, "control_home_device", `{"device":"车库门","action":"open"}`)), &out)
	if out["ok"] != true || out["executed"] != true || scriptCalls.Load() != 1 {
		t.Fatalf("expected open actuation, got %v calls=%d", out, scriptCalls.Load())
	}

	// 5. Open again while already open -> executed=false, still 1 actuation
	_ = json.Unmarshal([]byte(cli.executeTool(ctx, "control_home_device", `{"device":"garage_door","action":"open"}`)), &out)
	if out["ok"] != true || out["executed"] != false || scriptCalls.Load() != 1 {
		t.Fatalf("expected no-op second open, got %v calls=%d", out, scriptCalls.Load())
	}

	// 6. Close while open -> executed=true, 2 actuations
	_ = json.Unmarshal([]byte(cli.executeTool(ctx, "control_home_device", `{"device":"garage_door","action":"close"}`)), &out)
	if out["ok"] != true || out["executed"] != true || scriptCalls.Load() != 2 {
		t.Fatalf("expected close actuation, got %v calls=%d", out, scriptCalls.Load())
	}
}

func TestHAIdempotentGateMCPFallbackAndGuards(t *testing.T) {
	var toggleCalls atomic.Int32
	sensorState := "unavailable"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		method, _ := req["method"].(string)
		w.Header().Set("Content-Type", "text/event-stream")
		if method == "initialize" {
			w.Header().Set("mcp-session-id", "sess-1")
			_, _ = w.Write([]byte("event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocolVersion\":\"2024-11-05\"}}\n\n"))
			return
		}
		if method == "notifications/initialized" {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		params, _ := req["params"].(map[string]any)
		toolName, _ := params["name"].(string)
		var text string
		switch toolName {
		case "ha_get_state":
			b, _ := json.Marshal(map[string]any{
				"data": map[string]any{
					"success": true,
					"states": map[string]any{
						"binary_sensor.garage_door_status": map[string]any{
							"entity_id": "binary_sensor.garage_door_status",
							"state":     sensorState,
						},
					},
				},
			})
			text = string(b)
		case "ha_call_service":
			toggleCalls.Add(1)
			text = `{"success":true,"message":"ok"}`
		}
		respObj, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      req["id"],
			"result": map[string]any{
				"content": []map[string]any{{"type": "text", "text": text}},
			},
		})
		_, _ = w.Write([]byte("event: message\ndata: " + string(respObj) + "\n\n"))
	}))
	defer srv.Close()

	t.Setenv("TEST_HA_MCP_URL", srv.URL)
	cfgPath := writeTempHADevices(t, haDevicesFileSchema{
		Instances: map[string]haInstanceConfig{
			"home": {Name: "home-ha", MCPURLEnv: "TEST_HA_MCP_URL"},
		},
		Devices: map[string]haDeviceConfig{
			"garage_door": {
				Instance:     "home",
				Name:         "车库门",
				Kind:         "idempotent_gate",
				StateEntity:  "binary_sensor.garage_door_status",
				ToggleScript: "script.garage_door_toggle",
				CooldownSec:  10,
				Confirm:      true,
			},
		},
	})

	cli, err := newHAClient(haConfig{Enabled: true, DevicesFile: cfgPath, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("newHAClient: %v", err)
	}
	ctx := context.Background()

	// 1. Confirm guard blocks before touching HA
	var out map[string]any
	_ = json.Unmarshal([]byte(cli.executeTool(ctx, "control_home_device", `{"device":"garage_door","action":"open"}`)), &out)
	if out["needs_confirmation"] != true || toggleCalls.Load() != 0 {
		t.Fatalf("expected confirmation prompt, got %v", out)
	}

	// 2. Sensor unavailable blocks actuation even when confirmed
	_ = json.Unmarshal([]byte(cli.executeTool(ctx, "control_home_device", `{"device":"garage_door","action":"open","confirmed":true}`)), &out)
	if out["ok"] != false || toggleCalls.Load() != 0 {
		t.Fatalf("expected unavailable rejection, got %v", out)
	}

	// 3. Sensor closed -> open actuates once, immediate repeat hits cooldown
	sensorState = "off"
	_ = json.Unmarshal([]byte(cli.executeTool(ctx, "control_home_device", `{"device":"garage_door","action":"open","confirmed":true}`)), &out)
	if out["ok"] != true || out["executed"] != true || toggleCalls.Load() != 1 {
		t.Fatalf("expected single toggle actuation, got %v calls=%d", out, toggleCalls.Load())
	}
	_ = json.Unmarshal([]byte(cli.executeTool(ctx, "control_home_device", `{"device":"garage_door","action":"open","confirmed":true}`)), &out)
	if out["cooldown"] != true || out["executed"] != false || toggleCalls.Load() != 1 {
		t.Fatalf("expected cooldown block on rapid retry, got %v calls=%d", out, toggleCalls.Load())
	}
}
