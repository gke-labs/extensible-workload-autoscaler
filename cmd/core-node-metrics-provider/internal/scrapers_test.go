package internal

import (
	"context"
	"sync"
	"testing"
	"time"
)

// recordingScrapes records the scrapes of a scraperSet.
type recordingScrapes struct {
	mu sync.Mutex
	// scrapes counts the scrapes of each target.
	scrapes map[target]int
	// goroutines holds the distinct goroutine contexts that scraped each
	// target, i.e. how many times its scraper was started.
	goroutines map[target]map[context.Context]bool
}

func newRecordingScrapes() *recordingScrapes {
	return &recordingScrapes{
		scrapes:    make(map[target]int),
		goroutines: make(map[target]map[context.Context]bool),
	}
}

func (r *recordingScrapes) scrape(ctx context.Context, t target) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.scrapes[t]++
	if r.goroutines[t] == nil {
		r.goroutines[t] = make(map[context.Context]bool)
	}
	r.goroutines[t][ctx] = true
}

func (r *recordingScrapes) snapshot(t target) (scrapes, goroutines int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.scrapes[t], len(r.goroutines[t])
}

// waitFor polls cond until it holds or the test times out.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestScraperSet(t *testing.T) {
	rec := newRecordingScrapes()
	s := newScraperSet(time.Millisecond, rec.scrape)
	ctx := t.Context()

	a := target{exporter: exporterPrometheus, url: "http://a"}
	b := target{exporter: exporterPrometheus, url: "http://b"}
	// The same URL read by another exporter is a separate target.
	kubeletA := target{exporter: exporterKubelet, url: "http://a"}

	// Three targets: one goroutine each, scraping repeatedly.
	s.sync(ctx, []target{a, b, kubeletA})
	waitFor(t, "all targets to be scraped repeatedly", func() bool {
		na, _ := rec.snapshot(a)
		nb, _ := rec.snapshot(b)
		nk, _ := rec.snapshot(kubeletA)
		return na >= 3 && nb >= 3 && nk >= 3
	})

	// A changed target replaces the previous one: its goroutine is stopped
	// and a new one started. An unchanged target keeps its goroutine, and a
	// removed one is stopped.
	a2 := target{exporter: exporterPrometheus, url: "http://a", token: "new"}
	s.sync(ctx, []target{a2, b})
	if _, ok := s.running[a]; ok {
		t.Errorf("the scraper of the previous target is still running")
	}
	if _, ok := s.running[kubeletA]; ok {
		t.Errorf("the scraper of a removed target is still running")
	}
	na, _ := rec.snapshot(a)
	nk, _ := rec.snapshot(kubeletA)
	waitFor(t, "the changed target to be scraped", func() bool {
		n, _ := rec.snapshot(a2)
		return n >= 1
	})
	time.Sleep(20 * time.Millisecond)
	if na2, _ := rec.snapshot(a); na2 != na {
		t.Errorf("the previous target was scraped %d times after being replaced", na2-na)
	}
	if nk2, _ := rec.snapshot(kubeletA); nk2 != nk {
		t.Errorf("a removed target was scraped %d times after removal", nk2-nk)
	}
	if _, g := rec.snapshot(b); g != 1 {
		t.Errorf("an unchanged target was scraped by %d goroutines, want 1", g)
	}

	// stop stops every goroutine.
	s.stop()
	n2, _ := rec.snapshot(a2)
	time.Sleep(20 * time.Millisecond)
	if n3, _ := rec.snapshot(a2); n3 != n2 {
		t.Errorf("a target was scraped %d times after stop", n3-n2)
	}
	if len(s.running) != 0 {
		t.Errorf("%d scrapers still registered after stop", len(s.running))
	}
}
