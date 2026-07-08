package client

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/open-telemetry/opamp-go/client/types"
	"github.com/open-telemetry/opamp-go/protobufs"
	"github.com/open-telemetry/opamp-go/server"
	servertypes "github.com/open-telemetry/opamp-go/server/types"
)

// TestWSClientOverUnixSocket exercises the full WebSocket OpAMP handshake over a
// filesystem-path Unix domain socket, using the server-side Listener injection
// and the client-side DialContext hook. No TCP/UDP port is opened for the link.
func TestWSClientOverUnixSocket(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "opamp.sock")

	ln, err := net.Listen("unix", socketPath)
	require.NoError(t, err)

	var serverConnIsUnix atomic.Bool
	var serverConnected atomic.Bool
	gotMessage := make(chan *protobufs.AgentToServer, 1)

	callbacks := servertypes.Callbacks{
		OnConnecting: func(_ *http.Request) servertypes.ConnectionResponse {
			return servertypes.ConnectionResponse{
				Accept: true,
				ConnectionCallbacks: servertypes.ConnectionCallbacks{
					OnConnected: func(_ context.Context, conn servertypes.Connection) {
						// The underlying conn must be a Unix socket so that the
						// consumer can authenticate the peer via SO_PEERCRED.
						_, ok := conn.Connection().(*net.UnixConn)
						serverConnIsUnix.Store(ok)
						serverConnected.Store(true)
					},
					OnMessage: func(_ context.Context, _ servertypes.Connection, message *protobufs.AgentToServer) *protobufs.ServerToAgent {
						select {
						case gotMessage <- message:
						default:
						}
						return &protobufs.ServerToAgent{InstanceUid: message.InstanceUid}
					},
				},
			}
		},
	}

	srv := server.New(nil)
	require.NoError(t, srv.Start(server.StartSettings{
		Settings:   server.Settings{Callbacks: callbacks},
		Listener:   ln,
		ListenPath: "/v1/opamp",
	}))
	defer srv.Stop(context.Background())

	// The server must be listening on the Unix socket, not on a TCP/UDP port.
	require.Equal(t, "unix", srv.Addr().Network())
	require.Equal(t, socketPath, srv.Addr().String())

	client := NewWebSocket(nil)
	var clientConnected atomic.Bool
	settings := types.StartSettings{
		// The URL host is cosmetic; DialContext dials the socket regardless.
		OpAMPServerURL: "ws://localhost/v1/opamp",
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		},
		Callbacks: types.Callbacks{
			OnConnect: func(_ context.Context) {
				clientConnected.Store(true)
			},
		},
	}
	prepareClient(t, &settings, client)
	require.NoError(t, client.Start(context.Background(), settings))
	defer client.Stop(context.Background())

	eventually(t, clientConnected.Load)
	eventually(t, serverConnected.Load)
	assert.True(t, serverConnIsUnix.Load(), "server-side connection should be a *net.UnixConn")

	select {
	case msg := <-gotMessage:
		assert.NotNil(t, msg)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the first AgentToServer message over the Unix socket")
	}
}

// TestHTTPClientRejectsDialContext verifies the HTTP transport fails loudly
// instead of silently ignoring the caller's DialContext override.
func TestHTTPClientRejectsDialContext(t *testing.T) {
	client := NewHTTP(nil)
	settings := types.StartSettings{
		OpAMPServerURL: "http://localhost/v1/opamp",
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", "/nonexistent.sock")
		},
	}
	prepareClient(t, &settings, client)
	require.Error(t, client.Start(context.Background(), settings))
}
