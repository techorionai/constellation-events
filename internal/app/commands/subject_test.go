package commands_test

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/techorionai/constellation-platform-go/outbox"
	"github.com/techorionai/constellation-platform-go/webhook"
	"gopkg.in/yaml.v3"

	"github.com/techorionai/constellation-events/api/openapi"
	"github.com/techorionai/constellation-events/internal/app/commands"
	"github.com/techorionai/constellation-events/resources/test/mock"
)

// U2: the real event of each own event type matches the type constant and the
// subject pattern of its event model in the contract. The events come from the
// commands, so a call site that stops the use of EndpointSubject fails the
// test.
func TestU2_EventSubjectsMatchContract(t *testing.T) {
	var doc struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]struct {
					Pattern string `yaml:"pattern"`
				} `yaml:"properties"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(openapi.Spec, &doc); err != nil {
		t.Fatal(err)
	}
	models := map[string]string{
		commands.EventEndpointCreated:       "WebhookEndpointCreatedEvent",
		commands.EventEndpointUpdated:       "WebhookEndpointUpdatedEvent",
		commands.EventEndpointDeleted:       "WebhookEndpointDeletedEvent",
		commands.EventEndpointEnabled:       "WebhookEndpointEnabledEvent",
		commands.EventEndpointDisabled:      "WebhookEndpointDisabledEvent",
		commands.EventEndpointSecretRotated: "WebhookEndpointSecretRotatedEvent",
	}
	ctx := context.Background()

	// Real events from the endpoint commands.
	f := newEPFixture(t)
	id := f.create(t, "https://hooks.example/h").Endpoint.ID
	ref := commands.EndpointRef{ID: id, Principal: admin}
	if _, err := f.svc.Update().Execute(ctx, commands.UpdateWebhookEndpoint{
		ID: id, URL: commands.Patch[string]{Set: true, Value: "https://other.example/h"}, Principal: admin,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Disable().Execute(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Enable().Execute(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.RotateSecret().Execute(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Delete().Execute(ctx, ref); err != nil {
		t.Fatal(err)
	}
	real := map[string]outbox.Event{}
	for _, e := range f.events.Events() {
		real[e.Type] = e
	}
	// The automatic disable event from the delivery worker.
	d := newDeliver(t, &mock.Sender{Response: mock.Retry(webhook.KindTimeout, 0)}, nil)
	since := eventTime.Add(-73 * time.Hour)
	d.repo.Failing = &since
	d.deliver.Process(ctx, claimed("https://hooks.example/h"))
	autoEvents := d.events.Events()
	if len(autoEvents) != 1 {
		t.Fatalf("automatic disable events = %d", len(autoEvents))
	}

	check := func(t *testing.T, model string, e outbox.Event, wantType string) {
		t.Helper()
		if e.Type != wantType {
			t.Fatalf("event type = %q, want %q", e.Type, wantType)
		}
		p := doc.Components.Schemas[model].Properties["subject"].Pattern
		if p == "" {
			t.Fatalf("model %s has no subject pattern", model)
		}
		re := regexp.MustCompile(p)
		if !re.MatchString(e.Subject) {
			t.Fatalf("subject %q does not match %q", e.Subject, p)
		}
	}
	for eventType, model := range models {
		t.Run(eventType, func(t *testing.T) {
			e, ok := real[eventType]
			if !ok {
				t.Fatalf("no event of type %s", eventType)
			}
			check(t, model, e, eventType)
		})
	}
	t.Run("automatic disable", func(t *testing.T) {
		e := autoEvents[0]
		if !strings.HasSuffix(e.Subject, ep1) {
			t.Fatalf("subject %q has no endpoint ID %s", e.Subject, ep1)
		}
		p := doc.Components.Schemas[models[commands.EventEndpointDisabled]].Properties["subject"].Pattern
		if !regexp.MustCompile(p).MatchString(e.Subject) {
			t.Fatalf("subject %q does not match %q", e.Subject, p)
		}
		if e.Type != commands.EventEndpointDisabled {
			t.Fatalf("event type = %q", e.Type)
		}
	})
	t.Run("uppercase ID", func(t *testing.T) {
		u, err := uuid.NewV7()
		if err != nil {
			t.Fatal(err)
		}
		p := doc.Components.Schemas[models[commands.EventEndpointCreated]].Properties["subject"].Pattern
		re := regexp.MustCompile(p)
		if !re.MatchString(commands.EndpointSubject(u.String())) {
			t.Fatalf("a UUIDv7 subject does not match %q", p)
		}
		if re.MatchString(commands.EndpointSubject(strings.ToUpper(u.String()))) {
			t.Fatalf("an uppercase subject matches %q", p)
		}
	})
}
