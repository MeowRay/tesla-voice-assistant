package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"
)

type webSearchConfig struct {
	Enabled        bool
	BaseURL        string
	APIKey         string
	Model          string
	Effort         string // e.g. "none", "low", or "" to omit
	ContextSize    string // "low" | "medium" | "high"
	Timeout        time.Duration
	FallbackURL    string
	FallbackAPIKey string
	FallbackModel  string
	FallbackEffort string
}

func (wc webSearchConfig) hasPrimary() bool {
	return strings.TrimSpace(wc.BaseURL) != "" && strings.TrimSpace(wc.APIKey) != "" && strings.TrimSpace(wc.Model) != ""
}

func (wc webSearchConfig) hasFallback() bool {
	return strings.TrimSpace(wc.FallbackURL) != "" && strings.TrimSpace(wc.FallbackAPIKey) != "" && strings.TrimSpace(wc.FallbackModel) != ""
}

func (wc webSearchConfig) active() bool {
	return wc.Enabled && (wc.hasPrimary() || wc.hasFallback())
}

type webSearchClient struct {
	cfg  webSearchConfig
	http *http.Client
}

func newWebSearchClient(cfg webSearchConfig) *webSearchClient {
	if strings.TrimSpace(cfg.ContextSize) == "" {
		cfg.ContextSize = "low"
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 15 * time.Second
	}
	return &webSearchClient{
		cfg: cfg,
		http: &http.Client{
			Timeout: cfg.Timeout,
		},
	}
}

func (c *webSearchClient) active() bool {
	return c != nil && c.cfg.active()
}

func (c *webSearchClient) handlesTool(name string) bool {
	return name == "web_search"
}

func (c *webSearchClient) healthInfo() map[string]any {
	if !c.active() {
		return map[string]any{"enabled": false}
	}
	return map[string]any{
		"enabled":          true,
		"base_url":         c.cfg.BaseURL,
		"model":            c.cfg.Model,
		"effort":           c.cfg.Effort,
		"context_size":     c.cfg.ContextSize,
		"fallback_enabled": c.cfg.hasFallback(),
		"fallback_model":   c.cfg.FallbackModel,
	}
}

func webSearchToolDef() map[string]any {
	return map[string]any{
		"type":        "function",
		"name":        "web_search",
		"description": "联网搜索互联网实时信息，用于查询天气、最新新闻、股价汇率、赛事比分、限行政策、商品价格、门店营业时间或任何不确定的最新事实。普通闲聊、已知常识和控车操作不要调用。",
		"parameters": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"query": map[string]any{
					"type":        "string",
					"description": "简洁明确的中文或英文搜索问题/关键词，例如“上海今天天气和气温”或“今天特斯拉股价”。",
				},
			},
			"required": []string{"query"},
		},
	}
}

var (
	reParenMDLink = regexp.MustCompile(`[（(]\s*\[[^\]]*\]\(https?://[^)]+\)\s*[）)]`)
	reMDLink      = regexp.MustCompile(`\[([^\]]+)\]\(https?://[^)]+\)`)
	reRawURL      = regexp.MustCompile(`https?://\S+`)
	reMultiSpace  = regexp.MustCompile(`\s+`)
)

func cleanSearchTextForVoice(s string) string {
	s = reParenMDLink.ReplaceAllString(s, "")
	s = reMDLink.ReplaceAllStringFunc(s, func(match string) string {
		sub := reMDLink.FindStringSubmatch(match)
		if len(sub) < 2 {
			return ""
		}
		label := strings.TrimSpace(sub[1])
		// Drop bare domain labels like "tianqi.eastday.com"
		if strings.Contains(label, ".") && !strings.Contains(label, " ") {
			return ""
		}
		return label
	})
	s = reRawURL.ReplaceAllString(s, "")
	s = strings.NewReplacer("**", "", "__", "", "`", "", "###", "", "##", "", "#", "").Replace(s)
	s = reMultiSpace.ReplaceAllString(s, " ")
	s = strings.TrimSpace(s)
	runes := []rune(s)
	if len(runes) > 500 {
		s = string(runes[:500]) + "…"
	}
	return s
}

func responsesEndpoint(baseURL string) string {
	b := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if strings.HasSuffix(b, "/responses") {
		return b
	}
	if strings.HasSuffix(b, "/v1") {
		return b + "/responses"
	}
	return b + "/v1/responses"
}

func (c *webSearchClient) callResponses(ctx context.Context, baseURL, apiKey, model, effort, query, city string) (string, bool, error) {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		loc = time.FixedZone("CST", 8*3600)
	}
	now := time.Now().In(loc)
	weekdays := []string{"日", "一", "二", "三", "四", "五", "六"}
	ctxHeader := fmt.Sprintf("当前北京时间：%d年%d月%d日 星期%s %02d:%02d",
		now.Year(), int(now.Month()), now.Day(), weekdays[int(now.Weekday())], now.Hour(), now.Minute())
	if strings.TrimSpace(city) != "" {
		ctxHeader += "；车辆当前定位城市：" + strings.TrimSpace(city)
	}
	prompt := fmt.Sprintf("%s。\n请联网搜索并直接给出准确、简洁的中文事实摘要（2到4句话，适合语音播报，不要包含网址、域名或Markdown格式）：\n%s",
		ctxHeader, strings.TrimSpace(query))

	payload := map[string]any{
		"model": model,
		"tools": []map[string]any{
			{
				"type":                "web_search",
				"search_context_size": c.cfg.ContextSize,
			},
		},
		"input": prompt,
	}
	if eff := strings.TrimSpace(effort); eff != "" {
		payload["reasoning"] = map[string]any{"effort": eff}
	}

	rawReq, err := json.Marshal(payload)
	if err != nil {
		return "", false, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, responsesEndpoint(baseURL), bytes.NewReader(rawReq))
	if err != nil {
		return "", false, err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(apiKey))
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return "", false, err
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return "", false, err
	}
	var parsed struct {
		Status     string `json:"status"`
		OutputText string `json:"output_text"`
		Error      *struct {
			Message string `json:"message"`
			Code    string `json:"code"`
		} `json:"error"`
		Output []struct {
			Type    string `json:"type"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
	}
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return "", false, fmt.Errorf("HTTP %d invalid JSON: %s", resp.StatusCode, truncateForLog(string(rawResp), 160))
	}
	if resp.StatusCode >= 400 || parsed.Error != nil {
		msg := fmt.Sprintf("HTTP %d", resp.StatusCode)
		if parsed.Error != nil && parsed.Error.Message != "" {
			msg = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, parsed.Error.Message)
		}
		return "", false, fmt.Errorf("%s", msg)
	}

	var sb strings.Builder
	usedWS := false
	for _, item := range parsed.Output {
		if item.Type == "web_search_call" {
			usedWS = true
		}
		if item.Type == "message" {
			for _, cItem := range item.Content {
				if cItem.Text != "" {
					sb.WriteString(cItem.Text)
				}
			}
		}
	}
	text := strings.TrimSpace(sb.String())
	if text == "" {
		text = strings.TrimSpace(parsed.OutputText)
	}
	text = cleanSearchTextForVoice(text)
	if text == "" {
		return "", usedWS, fmt.Errorf("empty search output")
	}
	return text, usedWS, nil
}

func (c *webSearchClient) executeTool(ctx context.Context, city, rawArgs string) string {
	t0 := time.Now()
	res := c.dispatch(ctx, city, rawArgs)
	raw, err := json.Marshal(res)
	if err != nil {
		raw = []byte(`{"ok":false,"error":"internal marshal error"}`)
	}
	log.Printf("[web-search] city=%q elapsed=%s args=%s result=%s",
		city, time.Since(t0).Round(time.Millisecond), truncateForLog(rawArgs, 180), truncateForLog(string(raw), 300))
	return string(raw)
}

func (c *webSearchClient) dispatch(ctx context.Context, city, rawArgs string) map[string]any {
	if !c.cfg.active() {
		return map[string]any{"ok": false, "error": "联网搜索功能未启用"}
	}
	var args map[string]any
	if strings.TrimSpace(rawArgs) != "" {
		if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
			return map[string]any{"ok": false, "error": fmt.Sprintf("参数解析失败: %v", err)}
		}
	}
	query := strings.TrimSpace(strField(args, "query"))
	if query == "" {
		return map[string]any{"ok": false, "error": "缺少搜索关键词 query"}
	}

	var primaryErr error
	if c.cfg.hasPrimary() {
		ans, usedWS, err := c.callResponses(ctx, c.cfg.BaseURL, c.cfg.APIKey, c.cfg.Model, c.cfg.Effort, query, city)
		if err == nil {
			return map[string]any{
				"ok":              true,
				"provider":        "primary",
				"model":           c.cfg.Model,
				"used_web_search": usedWS,
				"answer":          ans,
			}
		}
		primaryErr = err
		log.Printf("[web-search] primary failed (model=%s): %v", c.cfg.Model, err)
	}

	if c.cfg.hasFallback() && ctx.Err() == nil {
		ans, usedWS, err := c.callResponses(ctx, c.cfg.FallbackURL, c.cfg.FallbackAPIKey, c.cfg.FallbackModel, c.cfg.FallbackEffort, query, city)
		if err == nil {
			return map[string]any{
				"ok":              true,
				"provider":        "fallback",
				"model":           c.cfg.FallbackModel,
				"used_web_search": usedWS,
				"answer":          ans,
			}
		}
		log.Printf("[web-search] fallback failed (model=%s): %v", c.cfg.FallbackModel, err)
		return map[string]any{
			"ok":    false,
			"error": fmt.Sprintf("联网搜索失败（主源与备用源均不可用）: %v", err),
		}
	}

	if primaryErr != nil {
		return map[string]any{"ok": false, "error": fmt.Sprintf("联网搜索失败: %v", primaryErr)}
	}
	return map[string]any{"ok": false, "error": "未配置有效的联网搜索服务"}
}
