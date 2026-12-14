# SendMQ Go SDK

The intended distribution module path is `github.com/lelianto/sendmq-go`. Use Go 1.23 or newer. During local development, point a `replace` directive at this directory. Once a public tag is available, install with `go get github.com/lelianto/sendmq-go@v0.1.0`.

```go
client, err := sendmq.NewClient(os.Getenv("SENDMQ_API_KEY"), "")
if err != nil {
    return err
}
job, err := client.CreateJob(ctx, sendmq.JobInput{
    URL:      os.Getenv("SENDMQ_TARGET_URL"),
    Body:     map[string]string{"invoice_id": "inv-42"},
    Metadata: map[string]string{"invoice_id": "inv-42"},
    Tags:     []string{"payments"},
}, "invoice:42")
if err != nil {
    return err
}
status, err := client.GetJob(ctx, job.ID)
```

The package has no external dependencies. It supports enqueue, job status, filtered listing, retry, webhook publish, and schedule create/get. List with `ListJobsOptions{Tag: "payments"}` and pass `NextPageCursor` as `Before` for another page. Use `errors.As` with `*sendmq.APIError` to read status, API code, and request ID.

Use a context deadline for a shorter request budget. The default client has a 30-second HTTP timeout and does not follow redirects. Supply a stable idempotency key if job or webhook submission may be retried. An explicit loopback HTTP origin is allowed for local testing. Use HTTPS elsewhere.

[SendMQ API documentation](https://sendmq.com/docs)
