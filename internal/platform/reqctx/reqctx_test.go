package reqctx

import (
	"testing"

	"github.com/google/uuid"
)

func TestSampledKeepsWholeRequests(t *testing.T) {
	kept := 0
	for range 20000 {
		id := uuid.NewString()
		small, large := Sampled(id, 0.02), Sampled(id, 0.05)
		if small != Sampled(id, 0.02) {
			t.Fatal("the same id must always get the same answer")
		}
		if small && !large {
			t.Fatal("a request logged at 2% must also be shipped at 5%")
		}
		if large {
			kept++
		}
	}
	if kept < 800 || kept > 1200 {
		t.Fatalf("kept %d of 20000 at 5%%, want about 1000", kept)
	}
	if !Sampled(TracePrefix+"x", 0) {
		t.Fatal("a followed request is always kept")
	}
}
