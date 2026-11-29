package services

import (
	"context"
	"fmt"

	clientpg "github.com/techorionai/constellation-platform-go/clients/postgres"
	"github.com/techorionai/constellation-platform-go/secrets"
	secretspg "github.com/techorionai/constellation-platform-go/secrets/postgres"

	"github.com/techorionai/constellation-events/internal/config"
)

// maxRewrapPasses bounds the passes of RewrapSecrets, so that a record that
// changes at each pass cannot keep the command in a loop.
const maxRewrapPasses = 1000

// RewrapSecrets wraps the data key of each secret with the current master key.
// It runs the rewrap again until no record has a conflict. The result is the
// sum of all passes. A record that no key can open counts in Failed.
func RewrapSecrets(ctx context.Context, cfg config.SecretsCLI, batchSize int) (secrets.RewrapResult, error) {
	ring, err := secrets.NewKeyRing(cfg.Secrets)
	if err != nil {
		return secrets.RewrapResult{}, fmt.Errorf("secrets: %w", err)
	}
	db, err := clientpg.New(ctx, cfg.Database)
	if err != nil {
		return secrets.RewrapResult{}, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	defer db.Close()
	svc := secrets.NewService(ring, secretspg.NewRepository(db.Pool))
	var total secrets.RewrapResult
	for range maxRewrapPasses {
		res, err := svc.Rewrap(ctx, batchSize)
		total.Rewrapped += res.Rewrapped
		total.Failed = res.Failed
		total.Conflicts += res.Conflicts
		if err != nil {
			return total, err
		}
		if res.Conflicts == 0 {
			return total, nil
		}
	}
	return total, fmt.Errorf("records still change after %d passes", maxRewrapPasses)
}
