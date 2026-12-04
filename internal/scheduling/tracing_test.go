package scheduling

import (
	"context"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// The package tracer delegates to the first global provider ever installed.
// Later otel.SetTracerProvider calls are ignored, and go test -count=N reuses
// this process, so a second recorder would never receive spans. One recorder
// and one provider are installed for the process; each run clears the
// recorder first. This must stay the only test in the binary that installs
// a provider, or that first install wins and this recorder stays empty.
var (
	traceOnce sync.Once
	traceRec  *tracetest.SpanRecorder
)

func TestBookTracesEachInsertAttempt(t *testing.T) {
	traceOnce.Do(func() {
		traceRec = tracetest.NewSpanRecorder()
		otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(traceRec)))
	})
	traceRec.Reset()

	f, svc, req := newFixture(t)
	f.conflicts = []Conflict{ConflictBay}
	if _, err := svc.Book(context.Background(), req); err != nil {
		t.Fatalf("Book: %v", err)
	}

	var book sdktrace.ReadOnlySpan
	var attempts []sdktrace.ReadOnlySpan
	for _, s := range traceRec.Ended() {
		switch s.Name() {
		case "scheduling.Book":
			book = s
		case "scheduling.insert_attempt":
			attempts = append(attempts, s)
		}
	}
	if book == nil || len(attempts) != 2 {
		t.Fatalf("book span %v, %d attempt spans; want 1 and 2", book != nil, len(attempts))
	}
	for _, a := range attempts {
		if a.Parent().SpanID() != book.SpanContext().SpanID() {
			t.Fatal("insert_attempt is not a child of scheduling.Book")
		}
	}
	ev := attempts[0].Events()
	if len(ev) != 1 || ev[0].Name != "insert_conflict" || ev[0].Attributes[0].Value.AsString() != "bay" {
		t.Fatalf("first attempt events = %+v, want one insert_conflict on bay", ev)
	}
	if len(attempts[1].Events()) != 0 {
		t.Fatal("successful attempt should have no conflict event")
	}
}
