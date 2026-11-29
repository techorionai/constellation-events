// Package webhooksender is the port that sends one signed request to the URL of
// an endpoint.
package webhooksender

import (
	"context"
	"time"

	"github.com/techorionai/constellation-platform-go/webhook"
)

// Request is one send.
type Request struct {
	// URL is the URL of the endpoint. It can have a token of the receiver. An
	// implementation never logs it.
	URL string
	// MessageID is the value of the header webhook-id.
	MessageID string
	// Body is the CloudEvent in JSON.
	Body []byte
	// Secrets are the signing secrets, newest first. They have the form
	// whsec_ and base64. An implementation never logs them.
	Secrets []string
	// Time is the send time. It is the header webhook-timestamp.
	Time time.Time
}

// Response is the result of one send. It has no response body.
type Response struct {
	// StatusCode is the HTTP status. It is 0 if the send had no response.
	StatusCode int
	// Result is the classification of the send.
	Result webhook.Result
}

// Sender sends a request. It checks the address of each connection and follows
// no redirect.
type Sender interface {
	Send(ctx context.Context, r Request) Response
}
