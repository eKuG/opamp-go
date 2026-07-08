//go:build linux

package server

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	sharedinternal "github.com/open-telemetry/opamp-go/internal"
	"github.com/open-telemetry/opamp-go/server/types"
)

// peerUcred returns the credentials of the process connected on the other end of
// conn, obtained from the kernel via SO_PEERCRED. This is the mechanism the
// consumer (supervisor) uses to authenticate that the peer is the collector.
func peerUcred(t *testing.T, conn net.Conn) *syscall.Ucred {
	unixConn, ok := conn.(*net.UnixConn)
	require.True(t, ok, "expected the underlying connection to be a *net.UnixConn")

	raw, err := unixConn.SyscallConn()
	require.NoError(t, err)

	var ucred *syscall.Ucred
	var sockErr error
	require.NoError(t, raw.Control(func(fd uintptr) {
		ucred, sockErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}))
	require.NoError(t, sockErr)
	return ucred
}

// TestServerUnixSocketPeerCred verifies that, when serving over a Unix domain
// socket via the injected Listener, the server-side connection exposes the
// peer's kernel-vouched credentials so the application can enforce a peer-UID
// check.
func TestServerUnixSocketPeerCred(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "opamp.sock")
	ln, err := net.Listen("unix", socketPath)
	require.NoError(t, err)

	var mu sync.Mutex
	var serverConn net.Conn
	connected := make(chan struct{})

	callbacks := types.Callbacks{
		OnConnecting: func(_ *http.Request) types.ConnectionResponse {
			return types.ConnectionResponse{
				Accept: true,
				ConnectionCallbacks: types.ConnectionCallbacks{
					OnConnected: func(_ context.Context, conn types.Connection) {
						mu.Lock()
						serverConn = conn.Connection()
						mu.Unlock()
						close(connected)
					},
				},
			}
		},
	}

	srv := New(&sharedinternal.NopLogger{})
	require.NoError(t, srv.Start(StartSettings{
		Settings:   Settings{Callbacks: callbacks},
		Listener:   ln,
		ListenPath: "/v1/opamp",
	}))
	defer srv.Stop(context.Background())

	require.Equal(t, "unix", srv.Addr().Network())

	dialer := *websocket.DefaultDialer
	dialer.NetDialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	}
	clientConn, _, err := dialer.Dial("ws://localhost/v1/opamp", nil)
	require.NoError(t, err)
	defer clientConn.Close()

	<-connected

	mu.Lock()
	conn := serverConn
	mu.Unlock()

	ucred := peerUcred(t, conn)
	// The test process is the peer, so its credentials must match ours.
	// EqualValues: Ucred.Pid is int32 while Ucred.Uid is uint32.
	assert.EqualValues(t, os.Getpid(), ucred.Pid)
	assert.EqualValues(t, os.Getuid(), ucred.Uid)
}
