package rpc

import (
	"bytes"
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/clyso/chorus/pkg/testutil"
	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

var _ Proxy = &mockProxy{}

type mockProxy struct{}

func (m mockProxy) GetCredentials(_ context.Context) (*pb.GetProxyCredentialsResponse, error) {
	return &pb.GetProxyCredentialsResponse{Address: "address", Credentials: []*pb.Credential{{
		Alias:     "admin",
		AccessKey: "access",
		SecretKey: "secret",
	}}}, nil
}

func TestProxyClient_GetCredentials(t *testing.T) {
	c := testutil.SetupRedis(t)
	r := require.New(t)
	ctx := t.Context()
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = ProxyServe(ctx, c, &mockProxy{})
	}()
	t.Cleanup(func() {
		wg.Wait()
	})
	time.Sleep(50 * time.Millisecond)
	tst := ProxyClient{c}
	res, err := tst.GetCredentials(ctx)
	r.NoError(err)
	r.EqualValues("address", res.Address)
	r.Len(res.Credentials, 1)
	r.EqualValues("admin", res.Credentials[0].Alias)
	r.EqualValues("access", res.Credentials[0].AccessKey)
	r.EqualValues("secret", res.Credentials[0].SecretKey)
}

// slowSubscribeConn delays SUBSCRIBE commands but reports them as written.
type slowSubscribeConn struct {
	net.Conn
	mu sync.Mutex
}

func (c *slowSubscribeConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	if !bytes.Contains(bytes.ToLower(b), []byte("subscribe")) {
		defer c.mu.Unlock()
		return c.Conn.Write(b)
	}
	delayed := bytes.Clone(b)
	go func() {
		defer c.mu.Unlock()
		time.Sleep(200 * time.Millisecond)
		_, _ = c.Conn.Write(delayed)
	}()
	return len(b), nil
}

func TestProxyClient_GetCredentials_slowSubscribe(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	addr := testutil.SetupRedisAddr(t)
	serverClient := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = serverClient.Close() })
	slowClient := redis.NewClient(&redis.Options{
		Addr: addr,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			var d net.Dialer
			conn, err := d.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &slowSubscribeConn{Conn: conn}, nil
		},
	})
	t.Cleanup(func() { _ = slowClient.Close() })

	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = ProxyServe(ctx, serverClient, &mockProxy{})
	}()
	t.Cleanup(wg.Wait)
	r.Eventually(func() bool {
		subs, err := serverClient.PubSubNumSub(ctx, proxyCreds).Result()
		return err == nil && subs[proxyCreds] == 1
	}, time.Second, 10*time.Millisecond, "proxy did not subscribe to requests")

	res, err := (&ProxyClient{slowClient}).GetCredentials(ctx)
	r.NoError(err, "reply must not be published before the reply subscription is confirmed")
	r.EqualValues("address", res.Address)
}
