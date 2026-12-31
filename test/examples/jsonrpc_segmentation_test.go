package examples_test

import (
	"bufio"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/wrap"
	"github.com/sourcegraph/jsonrpc2"
	"github.com/stretchr/testify/require"
)

func TestJSONRPCSegmentedStream(t *testing.T) {
	for _, segment := range []int{0, 1} {
		t.Run(fmt.Sprintf("MaxSegment=%d", segment), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)

				ln := vnet.MustListen("tcp", "10.0.0.1:7000")
				done := make(chan struct{})
				var serverErr error
				go func() {
					defer close(done)
					conn, err := ln.Accept()
					if err != nil {
						serverErr = err
						return
					}
					defer conn.Close()
					for id := range 3 {
						body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"result":"ok"}`, id)
						if _, err := fmt.Fprintf(conn, "Content-Length: %d\r\n\r\n%s", len(body), body); err != nil {
							serverErr = err
							return
						}
					}
				}()
				defer func() {
					_ = vnet.Close()
					<-done
				}()

				conn, err := vnet.Dial("tcp", "10.0.0.1:7000")
				require.NoError(t, err)
				defer conn.Close()

				r := bufio.NewReader(wrap.WrapConn(conn, wrap.StreamFault{MaxSegment: segment}))
				for id := range uint64(3) {
					var resp jsonrpc2.Response
					require.NoError(t, jsonrpc2.VSCodeObjectCodec{}.ReadObject(r, &resp), "message %d", id)
					require.Equal(t, id, resp.ID.Num)
					require.NotNil(t, resp.Result)
					require.JSONEq(t, `"ok"`, string(*resp.Result))
				}
				<-done
				require.NoError(t, serverErr)
			})
		})
	}
}
