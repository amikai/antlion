package modbustest

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

func TestWaitForRequestPreCanceledContextAndSimultaneousBroadcast(t *testing.T) {
	t.Run("PreCanceledContextAfterMatchingRecord", func(t *testing.T) {
		srv := NewUnstartedServer(t)
		srv.mu.Lock()
		srv.core.recordCommitted(RecordedRequest{
			Seq:     1,
			Request: Frame{Header: MBAPHeader{TransactionID: 42, UnitID: 1}, Function: FuncReadCoils},
		})
		srv.mu.Unlock()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		got, err := srv.WaitForRequest(ctx, func(r RecordedRequest) bool {
			return r.Request.Header.TransactionID == 42
		})
		if err != nil || got.Seq != 1 {
			t.Fatalf("WaitForRequest with pre-canceled ctx = (%+v, %v), want Seq=1 nil", got, err)
		}

		if _, err := srv.WaitForRequest(ctx, func(r RecordedRequest) bool { return r.Seq == 99 }); !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitForRequest unmatched with pre-canceled ctx err = %v, want context.Canceled", err)
		}
	})

	t.Run("SimultaneousCancellationAndBroadcast", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv := NewUnstartedServer(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var got RecordedRequest
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				got, err = srv.WaitForRequest(ctx, func(r RecordedRequest) bool { return r.Seq == 1 })
			}()
			synctest.Wait()

			srv.mu.Lock()
			cancel()
			srv.core.recordCommitted(RecordedRequest{Seq: 1})
			srv.broadcastLocked()
			srv.mu.Unlock()

			<-done
			if err != nil || got.Seq != 1 {
				t.Fatalf("WaitForRequest = (%+v, %v), want Seq=1 nil", got, err)
			}
		})
	})
}
