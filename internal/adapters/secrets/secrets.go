// Package secrets is the adapter of the signing secrets on the secrets store of
// platform-go.
package secrets

import (
	"context"
	"errors"

	"github.com/techorionai/constellation-platform-go/secrets"

	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
)

// Store keeps the secrets of the endpoints with envelope encryption.
type Store struct {
	svc *secrets.Service
}

var _ webhookendpoints.Secrets = (*Store)(nil)

// New makes the store.
func New(svc *secrets.Service) *Store { return &Store{svc: svc} }

// Put stores the secret of the slot of the endpoint.
func (s *Store) Put(ctx context.Context, endpointID, slot, secret string) error {
	return s.svc.Put(ctx, domain.SecretName(endpointID, slot), []byte(secret))
}

// Get returns the secret of the slot.
func (s *Store) Get(ctx context.Context, endpointID, slot string) (string, error) {
	v, err := s.svc.Get(ctx, domain.SecretName(endpointID, slot))
	if errors.Is(err, secrets.ErrNotFound) {
		return "", webhookendpoints.ErrNotFound
	}
	if errors.Is(err, secrets.ErrUnknownKey) || errors.Is(err, secrets.ErrDecrypt) || errors.Is(err, secrets.ErrUnsupportedFormat) {
		return "", webhookendpoints.ErrUnreadable
	}
	if err != nil {
		return "", err
	}
	return string(v), nil
}

// Delete deletes the secret of the slot.
func (s *Store) Delete(ctx context.Context, endpointID, slot string) error {
	err := s.svc.Delete(ctx, domain.SecretName(endpointID, slot))
	if errors.Is(err, secrets.ErrNotFound) {
		return nil
	}
	return err
}
