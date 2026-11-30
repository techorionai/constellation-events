package commands_test

import (
	"regexp"
	"testing"

	"github.com/google/uuid"
	"gopkg.in/yaml.v3"

	"github.com/techorionai/constellation-events/api/openapi"
	"github.com/techorionai/constellation-events/internal/app/commands"
)

// U2: the subject of each own event matches the subject pattern of the event
// model in the contract.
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
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatal(err)
	}
	for eventType, model := range models {
		t.Run(eventType, func(t *testing.T) {
			p := doc.Components.Schemas[model].Properties["subject"].Pattern
			if p == "" {
				t.Fatalf("model %s has no subject pattern", model)
			}
			re := regexp.MustCompile(p)
			if s := commands.EndpointSubject(id.String()); !re.MatchString(s) {
				t.Fatalf("subject %q does not match %q", s, p)
			}
			if s := commands.EndpointSubject("0190AAAA-0000-7000-8000-000000000000"); re.MatchString(s) {
				t.Fatalf("uppercase subject %q matches %q", s, p)
			}
		})
	}
}
