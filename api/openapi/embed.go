// Package openapi holds the copies of the files of constellation-contracts
// that the service reads at run time: the OpenAPI file, for the
// x-required-scopes values of the operations, and the permission manifest of
// the events service.
package openapi

import "embed"

// Spec is the OpenAPI file of constellation-contracts.
//
//go:embed Constellation.Events.openapi.yaml
var Spec []byte

// Files holds the permission manifest of the events service as
// events-manifest.json and its own event type registration as
// events-event-types.json.
//
//go:embed events-manifest.json events-event-types.json
var Files embed.FS

// Paths of the files in Files.
const (
	// EventsManifestPath is the path of the manifest.
	EventsManifestPath = "events-manifest.json"
	// EventsEventTypesPath is the path of the event type registration.
	EventsEventTypesPath = "events-event-types.json"
)
