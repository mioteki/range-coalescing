package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type ToxiClient struct {
	baseURL string
	client  *http.Client
}

func NewToxiClient(baseURL string) *ToxiClient {
	return &ToxiClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Timeout: 10 * time.Second},
	}
}

func (t *ToxiClient) EnsureProxy(ctx context.Context, name, listen, upstream string) error {
	resp, err := t.do(ctx, http.MethodGet, "/proxies/"+name, nil)
	if err == nil && resp.StatusCode == http.StatusOK {
		resp.Body.Close()
		return nil
	}
	if resp != nil {
		resp.Body.Close()
	}

	payload := map[string]any{
		"name":     name,
		"listen":   listen,
		"upstream": upstream,
		"enabled":  true,
	}
	resp, err = t.do(ctx, http.MethodPost, "/proxies", payload)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("create proxy failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return nil
}

func (t *ToxiClient) Configure(ctx context.Context, proxyName string, latencyMs, jitterMs, rateKBps int) error {
	resp, err := t.do(ctx, http.MethodGet, "/proxies/"+proxyName+"/toxics", nil)
	if err != nil {
		return err
	}
	b, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("list toxics failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}

	var existing []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(b, &existing); err != nil {
		return err
	}
	for _, tox := range existing {
		delResp, err := t.do(ctx, http.MethodDelete, "/proxies/"+proxyName+"/toxics/"+tox.Name, nil)
		if err != nil {
			return err
		}
		delResp.Body.Close()
	}

	if latencyMs > 0 {
		if err := t.addToxic(ctx, proxyName, map[string]any{
			"name":       "s3_latency",
			"type":       "latency",
			"stream":     "downstream",
			"toxicity":   1.0,
			"attributes": map[string]int{"latency": latencyMs, "jitter": jitterMs},
		}); err != nil {
			return err
		}
	}
	if rateKBps > 0 {
		if err := t.addToxic(ctx, proxyName, map[string]any{
			"name":       "s3_bandwidth",
			"type":       "bandwidth",
			"stream":     "downstream",
			"toxicity":   1.0,
			"attributes": map[string]int{"rate": rateKBps},
		}); err != nil {
			return err
		}
	}
	return nil
}

func (t *ToxiClient) addToxic(ctx context.Context, proxyName string, payload map[string]any) error {
	resp, err := t.do(ctx, http.MethodPost, "/proxies/"+proxyName+"/toxics", payload)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("add toxic failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return nil
}

func (t *ToxiClient) do(ctx context.Context, method, path string, payload any) (*http.Response, error) {
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, t.baseURL+path, body)
	if err != nil {
		return nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return t.client.Do(req)
}
