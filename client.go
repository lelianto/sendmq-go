// Package sendmq provides a client for the SendMQ HTTP API.
package sendmq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const maxResponse = 4 * 1024 * 1024

var resourceID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

type Client struct {
	baseURL string
	apiKey  string
	http    *http.Client
}

type APIError struct {
	Status    int
	Code      string
	RequestID string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("SendMQ request failed (HTTP %d)", e.Status)
}

func NewClient(apiKey, baseURL string) (*Client, error) {
	if !validToken(apiKey) {
		return nil, errors.New("invalid SendMQ API key")
	}
	if baseURL == "" {
		baseURL = "https://sendmq.com"
	}
	origin, err := url.Parse(baseURL)
	if err != nil || origin.Hostname() == "" || origin.User != nil ||
		strings.ContainsAny(baseURL, "?#\\") || (origin.Path != "" && origin.Path != "/") ||
		origin.Port() == "0" {
		return nil, errors.New("base URL must be an HTTP(S) origin")
	}
	addr, _ := netip.ParseAddr(origin.Hostname())
	if origin.Scheme != "https" && !(origin.Scheme == "http" && addr.IsLoopback()) {
		return nil, errors.New("use HTTPS or an explicit loopback HTTP address")
	}
	return &Client{
		baseURL: strings.TrimSuffix(baseURL, "/"), apiKey: apiKey,
		http: &http.Client{
			Timeout:       30 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

type JobInput struct {
	URL          string            `json:"url"`
	Method       string            `json:"method,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	Body         any               `json:"body,omitempty"`
	Queue        string            `json:"queue,omitempty"`
	Priority     string            `json:"priority,omitempty"`
	DelaySeconds int               `json:"delay_seconds,omitempty"`
	Retry        *RetryOptions     `json:"retry,omitempty"`
	Metadata     map[string]string `json:"metadata,omitempty"`
	Tags         []string          `json:"tags,omitempty"`
}

type RetryOptions struct {
	MaxAttempts      int `json:"max_attempts,omitempty"`
	InitialBackoffMS int `json:"initial_backoff_ms,omitempty"`
	MaxBackoffMS     int `json:"max_backoff_ms,omitempty"`
}

type Job struct {
	ID          string            `json:"id"`
	Queue       string            `json:"queue"`
	Status      string            `json:"status"`
	DeliveryID  string            `json:"delivery_id"`
	ScheduledAt time.Time         `json:"scheduled_at"`
	Metadata    map[string]string `json:"metadata"`
	Tags        []string          `json:"tags"`
}

type ListJobsOptions struct {
	Tag, Status, Queue, Before string
	Limit                      int
}

type JobPage struct {
	Jobs           []Job  `json:"jobs"`
	NextPageCursor string `json:"next_page_cursor"`
}

type WebhookInput struct {
	EventType   string        `json:"event_type"`
	Payload     any           `json:"payload"`
	EndpointIDs []string      `json:"endpoint_ids,omitempty"`
	Retry       *RetryOptions `json:"retry,omitempty"`
}

type PublishedWebhook struct {
	EventID    string `json:"event_id"`
	Deliveries []struct {
		ID         string `json:"id"`
		DeliveryID string `json:"delivery_id"`
	} `json:"deliveries"`
}

func (c *Client) CreateJob(ctx context.Context, input JobInput, idempotencyKey string) (Job, error) {
	var job Job
	err := c.request(ctx, http.MethodPost, "/v1/jobs", idempotencyKey, input, &job)
	return job, err
}

func (c *Client) GetJob(ctx context.Context, id string) (Job, error) {
	return c.jobRequest(ctx, http.MethodGet, id, "")
}

func (c *Client) RetryJob(ctx context.Context, id string) (Job, error) {
	return c.jobRequest(ctx, http.MethodPost, id, "/retry")
}

func (c *Client) jobRequest(ctx context.Context, method, id, action string) (Job, error) {
	var job Job
	if !resourceID.MatchString(id) {
		return job, errors.New("invalid SendMQ job ID")
	}
	err := c.request(ctx, method, "/v1/jobs/"+id+action, "", nil, &job)
	return job, err
}

func (c *Client) ListJobs(ctx context.Context, options ListJobsOptions) (JobPage, error) {
	var page JobPage
	query := url.Values{}
	for name, value := range map[string]string{"tag": options.Tag, "status": options.Status, "queue": options.Queue, "before": options.Before} {
		if value != "" {
			query.Set(name, value)
		}
	}
	if options.Limit != 0 {
		query.Set("limit", strconv.Itoa(options.Limit))
	}
	path := "/v1/jobs"
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	err := c.request(ctx, http.MethodGet, path, "", nil, &page)
	return page, err
}

func (c *Client) PublishWebhook(ctx context.Context, input WebhookInput, idempotencyKey string) (PublishedWebhook, error) {
	var result PublishedWebhook
	err := c.request(ctx, http.MethodPost, "/v1/webhooks/deliver", idempotencyKey, input, &result)
	return result, err
}

// CreateSchedule accepts the fields from CreateScheduleRequest in the API contract.
func (c *Client) CreateSchedule(ctx context.Context, input map[string]any) (json.RawMessage, error) {
	var schedule json.RawMessage
	err := c.request(ctx, http.MethodPost, "/v1/schedules", "", input, &schedule)
	return schedule, err
}

func (c *Client) GetSchedule(ctx context.Context, id string) (json.RawMessage, error) {
	var schedule json.RawMessage
	if !resourceID.MatchString(id) {
		return nil, errors.New("invalid SendMQ schedule ID")
	}
	err := c.request(ctx, http.MethodGet, "/v1/schedules/"+id, "", nil, &schedule)
	return schedule, err
}

func validToken(value string) bool {
	return value != "" && strings.IndexFunc(value, func(r rune) bool { return r < 33 || r > 126 }) == -1
}

func (c *Client) request(ctx context.Context, method, path, key string, body, result any) error {
	if key != "" && (len(key) > 255 || !validToken(key)) {
		return errors.New("invalid Idempotency-Key")
	}
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode SendMQ request: %w", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		failure := &APIError{Status: resp.StatusCode, RequestID: resp.Header.Get("X-Request-Id")}
		var envelope struct {
			Error struct{ Code string } `json:"error"`
		}
		if len(raw) <= maxResponse && json.Unmarshal(raw, &envelope) == nil {
			failure.Code = envelope.Error.Code
		}
		return failure
	}
	if err != nil {
		return err
	}
	if len(raw) > maxResponse {
		return errors.New("SendMQ response exceeds the SDK limit")
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '{' {
		return errors.New("SendMQ returned an invalid JSON object")
	}
	return json.Unmarshal(raw, result)
}
