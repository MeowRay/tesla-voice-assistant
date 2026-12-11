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

func TestWebSearchPrimaryFallbackAndCleaning(t *testing.T) {
	t.Run("cleanSearchTextForVoice strips markdown links and raw urls", func(t *testing.T) {
		in := "上海今天**阴转小雨**。([tianqi.eastday.com](https://tianqi.eastday.com/a)) 参考 [天气网](https://weather.com.cn) https://example.com/foo"
		got := cleanSearchTextForVoice(in)
		if strings.Contains(got, "http") || strings.Contains(got, "eastday") || strings.Contains(got, "**") {
			t.Fatalf("expected cleaned voice text, got %q", got)
		}
		if !strings.Contains(got, "阴转小雨") || !strings.Contains(got, "天气网") {
			t.Fatalf("unexpected cleaned text: %q", got)
		}
	})

	t.Run("primary succeeds with reasoning effort", func(t *testing.T) {
		var gotModel, gotEffort string
		primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			gotModel, _ = body["model"].(string)
			if rm, ok := body["reasoning"].(map[string]any); ok {
				gotEffort, _ = rm["effort"].(string)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"completed","output":[{"type":"web_search_call","status":"completed"},{"type":"message","content":[{"type":"output_text","text":"今天上海多云，气温12度。([weather.com.cn](https://weather.com.cn))"}]}]}`))
		}))
		defer primary.Close()

		c := newWebSearchClient(webSearchConfig{
			Enabled:     true,
			BaseURL:     primary.URL,
			APIKey:      "test-key",
			Model:       "gpt-5-mini",
			Effort:      "low",
			ContextSize: "low",
			Timeout:     5 * time.Second,
		})
		raw := c.executeTool(context.Background(), "上海市", `{"query":"今天上海天气"}`)
		var out map[string]any
		_ = json.Unmarshal([]byte(raw), &out)
		if out["ok"] != true || out["provider"] != "primary" || out["used_web_search"] != true {
			t.Fatalf("unexpected result: %s", raw)
		}
		if gotModel != "gpt-5-mini" || gotEffort != "low" {
			t.Fatalf("unexpected model/effort: %s / %s", gotModel, gotEffort)
		}
		if ans, _ := out["answer"].(string); strings.Contains(ans, "http") || !strings.Contains(ans, "12度") {
			t.Fatalf("unexpected answer: %q", ans)
		}
	})

	t.Run("primary 429 automatically falls back to fallback server", func(t *testing.T) {
		primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
		}))
		defer primary.Close()

		var fallbackHasReasoning bool
		fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_, fallbackHasReasoning = body["reasoning"]
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"completed","output":[{"type":"web_search_call"},{"type":"message","content":[{"type":"output_text","text":"备用源查到最新结果。"}]}]}`))
		}))
		defer fallback.Close()

		c := newWebSearchClient(webSearchConfig{
			Enabled:        true,
			BaseURL:        primary.URL,
			APIKey:         "p-key",
			Model:          "gpt-5-mini",
			Effort:         "low",
			FallbackURL:    fallback.URL,
			FallbackAPIKey: "f-key",
			FallbackModel:  "gpt-4.1-mini",
			FallbackEffort: "",
			Timeout:        5 * time.Second,
		})
		raw := c.executeTool(context.Background(), "上海市", `{"query":"测试"}`)
		var out map[string]any
		_ = json.Unmarshal([]byte(raw), &out)
		if out["ok"] != true || out["provider"] != "fallback" || out["model"] != "gpt-4.1-mini" {
			t.Fatalf("expected fallback success, got %s", raw)
		}
		if fallbackHasReasoning {
			t.Fatalf("fallback gpt-4.1-mini must not send reasoning parameter")
		}
	})
}
