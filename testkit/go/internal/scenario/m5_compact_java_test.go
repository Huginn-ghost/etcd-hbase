//go:build m5compactintegration

package scenario

import (
	"context"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The Java integration fixture supplies an isolated, freshly initialized endpoint.
// This entry is selected explicitly by the Java fixture, never by the default Go suite.
func TestM5CompactJavaInterop(t *testing.T) {
	endpoint := os.Getenv("ETCD_HBASE_J52_JAVA_ENDPOINT")
	if endpoint == "" {
		t.Fatal("requires the Java MiniCluster integration fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	connection, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	runM5CompactBoundaryScenario(t, ctx, connection)
}
