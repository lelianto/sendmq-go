package sendmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestJobContractAndRedirect(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/jobs":
			if r.Header.Get("Authorization") != "Bearer fixture" {
				t.Error("missing auth")
			}
			if r.Method == "POST" {
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				if body["metadata"].(map[string]any)["invoice"] != "42" || r.Header.Get("Idempotency-Key") != "invoice-42" {
					t.Error("missing labels or idempotency")
				}
				w.WriteHeader(202)
				fmt.Fprint(w, `{"id":"job_123","status":"pending"}`)
				return
			}
			if r.URL.Query().Get("tag") != "payments" {
				t.Error("missing filter")
			}
			fmt.Fprint(w, `{"jobs":[{"id":"job_123"}],"next_page_cursor":"next"}`)
		case "/v1/jobs/job_123":
			http.Redirect(w, r, "/unexpected", 302)
		default:
			t.Error("redirect was followed")
		}
	}))
	defer server.Close()
	client, err := NewClient("fixture", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	job, err := client.CreateJob(context.Background(), JobInput{URL: "https://example.com", Metadata: map[string]string{"invoice": "42"}}, "invoice-42")
	if err != nil || job.ID != "job_123" {
		t.Fatalf("job %+v, error %v", job, err)
	}
	page, err := client.ListJobs(context.Background(), ListJobsOptions{Tag: "payments"})
	if err != nil || page.NextPageCursor != "next" {
		t.Fatalf("page %+v, error %v", page, err)
	}
	var apiErr *APIError
	_, err = client.GetJob(context.Background(), "job_123")
	if !errors.As(err, &apiErr) || apiErr.Status != 302 || strings.Contains(err.Error(), "fixture") {
		t.Fatalf("unexpected error %v", err)
	}
}
