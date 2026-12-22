package bulkhead

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/soumyadeepSaha/xyz/internal/platform/apperr"
)

func TestCapsConcurrencyAndSheds(t *testing.T) {
	b := New(2, 2, time.Second)
	var active, peak, ok, shed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := b.Do(context.Background(), "k", func() error {
				n := active.Add(1)
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				time.Sleep(50 * time.Millisecond)
				active.Add(-1)
				return nil
			})
			var ae *apperr.Error
			switch {
			case err == nil:
				ok.Add(1)
			case errors.As(err, &ae) && ae.Status == 429:
				shed.Add(1)
			default:
				t.Errorf("unexpected error %v", err)
			}
		}()
	}
	wg.Wait()
	if peak.Load() != 2 {
		t.Fatalf("peak concurrency %d, want 2", peak.Load())
	}
	if ok.Load() != 4 || shed.Load() != 4 {
		t.Fatalf("ok=%d shed=%d, want 4/4", ok.Load(), shed.Load())
	}
}

func TestFullLineIsVisibleBeforeJoiningIt(t *testing.T) {
	b := New(1, 1, time.Second)
	if b.Full("k") {
		t.Fatal("an unused key cannot be full")
	}
	release, waiting := make(chan struct{}), make(chan error, 2)
	for range 2 { // one runs, one waits
		go func() { waiting <- b.Do(context.Background(), "k", func() error { <-release; return nil }) }()
	}
	for end := time.Now().Add(time.Second); !b.Full("k") && time.Now().Before(end); time.Sleep(time.Millisecond) {
	}
	if !b.Full("k") || b.Full("other") {
		t.Fatalf("full: k=%v other=%v, want true and false", b.Full("k"), b.Full("other"))
	}
	close(release)
	for range 2 {
		if err := <-waiting; err != nil {
			t.Fatal(err)
		}
	}
	if b.Full("k") {
		t.Fatal("still full after everybody left")
	}
}
