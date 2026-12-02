package scenario

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"

	"go.etcd.io/etcd/server/v3/embed"
)

func TestEmbeddedRetriesPortCollision(t *testing.T) {
	ctx := testContext(t)
	attempts := 0
	server, err := startEmbeddedWithStarter(ctx, t.TempDir(), 0, func(cfg *embed.Config) (*embed.Etcd, error) {
		attempts++
		if attempts == 1 {
			return nil, fmt.Errorf("bind: %w", syscall.EADDRINUSE)
		}
		return embed.StartEtcd(cfg)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.close()
	if attempts != 2 {
		t.Fatalf("got %d attempts, want 2", attempts)
	}
	if _, err := server.client.Put(ctx, "port-retry", "ok"); err != nil {
		t.Fatal(err)
	}
}

func TestEmbeddedRetryIsBoundedAndOnlyForPortCollision(t *testing.T) {
	other := errors.New("other startup failure")
	for _, tc := range []struct {
		name     string
		failure  error
		attempts int
	}{
		{"port collision", syscall.EADDRINUSE, embeddedPortAttempts},
		{"other failure", other, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempts := 0
			_, err := startEmbeddedWithStarter(context.Background(), t.TempDir(), 0, func(*embed.Config) (*embed.Etcd, error) {
				attempts++
				return nil, tc.failure
			})
			if !errors.Is(err, tc.failure) || attempts != tc.attempts {
				t.Fatalf("got error %v after %d attempts, want %v after %d", err, attempts, tc.failure, tc.attempts)
			}
		})
	}
}
