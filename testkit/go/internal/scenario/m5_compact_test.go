package scenario

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// This is a native oracle, not evidence that the Java Compact RPC is assembled.
func TestM5CompactPinnedNativeBoundaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	native, err := startEmbedded(ctx, filepath.Join(t.TempDir(), "native"))
	if err != nil {
		t.Fatal(err)
	}
	defer native.close()
	runM5CompactBoundaryScenario(t, ctx, native.client.ActiveConnection())
}

// The Java integration fixture supplies an isolated, freshly initialized endpoint.
// A skipped invocation is never evidence for the Java target.
func TestM5CompactJavaInterop(t *testing.T) {
	endpoint := os.Getenv("ETCD_HBASE_J52_JAVA_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires the Java MiniCluster integration fixture")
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

func runM5CompactBoundaryScenario(t *testing.T, ctx context.Context, connection *grpc.ClientConn) {
	t.Helper()
	kv := etcdserverpb.NewKVClient(connection)
	requireM5InitialCompactBoundaries(t, ctx, kv)
	key := []byte("m5/compact/boundary")
	for index := 0; index < 4; index++ {
		response, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: key, Value: []byte{byte(index)}})
		if err != nil || response.GetHeader().GetRevision() != int64(index+2) {
			t.Fatalf("put %d: %v %v", index, response, err)
		}
	}
	compact, err := kv.Compact(ctx, &etcdserverpb.CompactionRequest{Revision: 4, Physical: true})
	if err != nil || compact.GetHeader().GetRevision() != 5 {
		t.Fatalf("physical compact 4: %v %v", compact, err)
	}
	requireM5RejectedCompactions(t, ctx, kv)
	requireM5RangeCompactBoundaries(t, ctx, kv, key)
	for _, revision := range []int64{3, 4, 5, 0, -1} {
		t.Run("watch/"+fmt.Sprint(revision), func(t *testing.T) {
			requireM5WatchCompactBoundary(t, ctx, connection, key, revision)
		})
	}
}

func requireM5InitialCompactBoundaries(t *testing.T, ctx context.Context, kv etcdserverpb.KVClient) {
	t.Helper()
	for _, test := range []struct {
		revision  int64
		compacted bool
	}{{-2, true}, {-1, true}, {0, false}, {0, true}, {-1, true}} {
		response, failure := kv.Compact(ctx, &etcdserverpb.CompactionRequest{Revision: test.revision})
		if test.compacted {
			requireMvccError(t, failure, rpctypes.ErrGRPCCompacted)
			if response != nil {
				t.Fatalf("rejected initial compact %d returned a response", test.revision)
			}
		} else if failure != nil || response.GetHeader().GetRevision() != 1 {
			t.Fatalf("initial compact %d: %v %v", test.revision, response, failure)
		}
	}
}

func requireM5RejectedCompactions(t *testing.T, ctx context.Context, kv etcdserverpb.KVClient) {
	t.Helper()
	for _, test := range []struct {
		revision int64
		expected error
	}{{3, rpctypes.ErrGRPCCompacted}, {4, rpctypes.ErrGRPCCompacted}, {6, rpctypes.ErrGRPCFutureRev}, {0, rpctypes.ErrGRPCCompacted}, {-1, rpctypes.ErrGRPCCompacted}} {
		response, err := kv.Compact(ctx, &etcdserverpb.CompactionRequest{Revision: test.revision})
		requireMvccError(t, err, test.expected)
		if response != nil {
			t.Fatalf("rejected compact %d returned a response: %v", test.revision, response)
		}
	}
}

func requireM5RangeCompactBoundaries(t *testing.T, ctx context.Context, kv etcdserverpb.KVClient, key []byte) {
	t.Helper()
	for _, test := range []struct {
		revision int64
		code     codes.Code
		value    byte
	}{{3, codes.OutOfRange, 0}, {4, codes.OK, 2}, {5, codes.OK, 3}, {0, codes.OK, 3}, {-1, codes.OK, 3}} {
		response, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: key, Revision: test.revision})
		if status.Code(err) != test.code {
			t.Fatalf("range %d: %v", test.revision, err)
		}
		if test.code != codes.OK {
			requireMvccError(t, err, rpctypes.ErrGRPCCompacted)
			continue
		}
		if response.GetHeader().GetRevision() != 5 || len(response.Kvs) != 1 || len(response.Kvs[0].Value) != 1 || response.Kvs[0].Value[0] != test.value {
			t.Fatalf("range %d returned unexpected boundary data: %v", test.revision, response)
		}
	}
}

func requireM5WatchCompactBoundary(t *testing.T, ctx context.Context, connection *grpc.ClientConn, key []byte, revision int64) {
	t.Helper()
	watchCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	stream, err := etcdserverpb.NewWatchClient(connection).Watch(watchCtx)
	if err != nil {
		t.Fatal(err)
	}
	err = stream.Send(&etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{CreateRequest: &etcdserverpb.WatchCreateRequest{Key: key, StartRevision: revision}}})
	if err != nil {
		t.Fatal(err)
	}
	created, err := stream.Recv()
	if err != nil || !created.GetCreated() || created.GetCanceled() {
		t.Fatalf("watch %d Created response: %v %v", revision, created, err)
	}
	if revision == 0 {
		_, err = etcdserverpb.NewKVClient(connection).Put(ctx, &etcdserverpb.PutRequest{Key: key, Value: []byte{4}})
		if err != nil {
			t.Fatal(err)
		}
	}
	next, err := stream.Recv()
	if err != nil {
		t.Fatalf("watch %d after Created: %v", revision, err)
	}
	if next.WatchId != created.WatchId {
		t.Fatalf("watch %d response changed identity: %v", revision, next)
	}
	requireM5WatchBoundaryResponse(t, revision, next)
}

func requireM5WatchBoundaryResponse(t *testing.T, revision int64, response *etcdserverpb.WatchResponse) {
	t.Helper()
	if revision < 4 && revision != 0 {
		if !response.Canceled || response.CompactRevision != 4 || len(response.Events) != 0 {
			t.Fatalf("compacted watch %d: %v", revision, response)
		}
		return
	}
	expected := revision
	if revision == 0 {
		expected = 6
	}
	if response.Canceled || len(response.Events) == 0 || response.Events[0].Kv.ModRevision != expected {
		t.Fatalf("events at %d: %v", revision, response)
	}
}

func requireMvccError(t *testing.T, actual, expected error) {
	t.Helper()
	if status.Code(actual) != status.Code(expected) || status.Convert(actual).Message() != status.Convert(expected).Message() {
		t.Fatalf("error identity: got %v; want %v", actual, expected)
	}
}
