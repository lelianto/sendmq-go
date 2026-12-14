// Command contract exercises the SDK against a disposable SendMQ workspace.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	sendmq "github.com/lelianto/sendmq-go"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := sendmq.NewClient(os.Getenv("SENDMQ_API_KEY"), os.Getenv("SENDMQ_API_URL"))
	if err != nil {
		return err
	}
	target := os.Getenv("SENDMQ_TARGET_URL")
	endpoint := os.Getenv("SENDMQ_ENDPOINT_ID")
	if target == "" || endpoint == "" {
		return errors.New("set the fixture receiver and webhook endpoint")
	}
	input := sendmq.JobInput{URL: target, Body: map[string]string{"sdk": "go"},
		Tags: []string{"sdk-go"}, Metadata: map[string]string{"sdk": "go"}}
	job, err := client.CreateJob(ctx, input, "sdk-go-job")
	if err != nil {
		return err
	}
	replay, err := client.CreateJob(ctx, input, "sdk-go-job")
	if err != nil || replay.ID != job.ID || job.ID == "" {
		return fmt.Errorf("job replay: %v", err)
	}
	found, err := client.GetJob(ctx, job.ID)
	if err != nil || found.Metadata["sdk"] != "go" {
		return fmt.Errorf("job lookup: %v", err)
	}
	var apiError *sendmq.APIError
	if _, err := client.RetryJob(ctx, job.ID); !errors.As(err, &apiError) ||
		apiError.Status != 409 || apiError.Code != "INVALID_STATE_TRANSITION" {
		return fmt.Errorf("retry error mapping: %v", err)
	}
	page, err := client.ListJobs(ctx, sendmq.ListJobsOptions{Tag: "sdk-go"})
	if err != nil || len(page.Jobs) != 1 || page.Jobs[0].ID != job.ID {
		return fmt.Errorf("job tag filter: %v", err)
	}
	event, err := client.PublishWebhook(ctx, sendmq.WebhookInput{EventType: "sdk.contract", EndpointIDs: []string{endpoint},
		Payload: map[string]string{"sdk": "go"}}, "sdk-go-event")
	if err != nil || len(event.Deliveries) != 1 {
		return fmt.Errorf("webhook publish: %v", err)
	}
	schedule, err := client.CreateSchedule(ctx, map[string]any{
		"url": target, "method": "GET", "schedule_type": "cron", "status": "paused",
		"expression": "cron(0 9 * * ? *)", "timezone": "UTC",
	})
	if err != nil {
		return err
	}
	var details struct{ ID, Status string }
	if err := json.Unmarshal(schedule, &details); err != nil || details.Status != "paused" {
		return fmt.Errorf("create paused schedule: %v", err)
	}
	if _, err := client.GetSchedule(ctx, details.ID); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]string{"job_id": job.ID, "delivery_id": event.Deliveries[0].ID})
}
