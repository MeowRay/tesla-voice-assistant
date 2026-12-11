package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBLEToolsSafetyAndDispatch(t *testing.T) {
	var lastMethod, lastPath, lastQuery string
	var lastBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastMethod = r.Method
		lastPath = r.URL.Path
		lastQuery = r.URL.RawQuery
		lastBody = nil
		_ = json.NewDecoder(r.Body).Decode(&lastBody)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/vehicle_data"):
			_, _ = w.Write([]byte(`{"response":{"result":true,"reason":"ok","response":{"charge_state":{"battery_level":80,"battery_range":250.0,"charging_state":"Disconnected"},"climate_state":{"is_climate_on":true,"inside_temp":22.5,"outside_temp":18.0}}}}`))
		case strings.HasSuffix(r.URL.Path, "/body_controller_state"):
			_, _ = w.Write([]byte(`{"response":{"result":true,"reason":"ok","response":{"vehicleLockState":"VEHICLELOCKSTATE_LOCKED"}}}`))
		default:
			_, _ = w.Write([]byte(`{"response":{"result":true,"reason":"The command was successfully processed."}}`))
		}
	}))
	defer srv.Close()

	client := newBLEClient(bleConfig{
		Enabled:          true,
		ProxyURL:         srv.URL,
		DefaultVIN:       "5YJ3E1EA1NF000001",
		ConfirmSensitive: true,
		Timeout:          5 * time.Second,
	})

	t.Run("driving blocks trunk and unlock", func(t *testing.T) {
		raw := client.executeTool(context.Background(), bleToolContext{Parked: "false"}, "control_body", `{"action":"open_rear_trunk","confirmed":true}`)
		var out map[string]any
		_ = json.Unmarshal([]byte(raw), &out)
		if out["ok"] != false || out["blocked"] != "driving" {
			t.Fatalf("expected driving block, got %s", raw)
		}
	})

	t.Run("sensitive action requires confirmation", func(t *testing.T) {
		raw := client.executeTool(context.Background(), bleToolContext{Parked: "true"}, "control_body", `{"action":"open_front_trunk"}`)
		var out map[string]any
		_ = json.Unmarshal([]byte(raw), &out)
		if out["ok"] != false || out["needs_confirmation"] != true {
			t.Fatalf("expected confirmation prompt, got %s", raw)
		}

		raw2 := client.executeTool(context.Background(), bleToolContext{Parked: "true"}, "control_body", `{"action":"open_front_trunk","confirmed":true}`)
		var out2 map[string]any
		_ = json.Unmarshal([]byte(raw2), &out2)
		if out2["ok"] != true {
			t.Fatalf("expected confirmed open_front_trunk to succeed, got %s", raw2)
		}
		if lastMethod != http.MethodPost || lastPath != "/api/1/vehicles/5YJ3E1EA1NF000001/command/actuate_trunk" || lastQuery != "wait=true" {
			t.Fatalf("unexpected request: %s %s?%s", lastMethod, lastPath, lastQuery)
		}
		if lastBody["which_trunk"] != "front" {
			t.Fatalf("unexpected body: %#v", lastBody)
		}
	})

	t.Run("set_temps validates range and sends metric", func(t *testing.T) {
		bad := client.executeTool(context.Background(), bleToolContext{Parked: "false"}, "control_climate", `{"action":"set_temps","driver_temp":35}`)
		if !strings.Contains(bad, `"ok":false`) {
			t.Fatalf("expected temp validation error, got %s", bad)
		}
		ok := client.executeTool(context.Background(), bleToolContext{Parked: "false"}, "control_climate", `{"action":"set_temps","driver_temp":22}`)
		if !strings.Contains(ok, `"ok":true`) {
			t.Fatalf("expected set_temps ok, got %s", ok)
		}
		if lastPath != "/api/1/vehicles/5YJ3E1EA1NF000001/command/set_temps" || lastBody["driver_temp"] != float64(22) || lastBody["passenger_temp"] != float64(22) {
			t.Fatalf("unexpected set_temps call: %s %#v", lastPath, lastBody)
		}
	})

	t.Run("get_vehicle_status converts miles to km and normalizes Chinese categories", func(t *testing.T) {
		raw := client.executeTool(context.Background(), bleToolContext{VIN: "5YJ3E1EA1NF000001", Parked: "true"}, "get_vehicle_status", `{"categories":["电量","climate"]}`)
		var out map[string]any
		_ = json.Unmarshal([]byte(raw), &out)
		if out["ok"] != true {
			t.Fatalf("expected status ok, got %s", raw)
		}
		ch, _ := out["charge"].(map[string]any)
		if ch["battery_range_km"] != 402.3 {
			t.Fatalf("expected 402.3 km, got %#v", ch["battery_range_km"])
		}
	})
}
