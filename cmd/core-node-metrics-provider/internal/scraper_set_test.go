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

var (
	targetA        = target{exporter: exporterPrometheus, url: "http://a"}
	targetB        = target{exporter: exporterPrometheus, url: "http://b"}
	targetKubeletA = target{exporter: exporterKubelet, url: "http://a"}
)

// newTestScraperSet returns a scraperSet that scrapes every millisecond and
// records its scrapes. It is stopped at the end of the test.
func newTestScraperSet(t *testing.T) (*scraperSet, *recordingScrapes) {
	t.Helper()
	rec := newRecordingScrapes()
	s := newScraperSet(time.Millisecond, rec.scrape)
	t.Cleanup(s.stop)
	return s, rec
}

// waitForScrapes waits until the target has been scraped at least n times.
func waitForScrapes(t *testing.T, rec *recordingScrapes, tg target, n int) {
	t.Helper()
	waitFor(t, "scrapes of "+tg.url, func() bool {
		got, _ := rec.snapshot(tg)
		return got >= n
	})
}

// assertNotScraped checks that the target isn't scraped anymore.
func assertNotScraped(t *testing.T, rec *recordingScrapes, tg target) {
	t.Helper()
	before, _ := rec.snapshot(tg)
	time.Sleep(20 * time.Millisecond)
	if after, _ := rec.snapshot(tg); after != before {
		t.Errorf("target %v was scraped %d more times, want 0", tg, after-before)
	}
}

func TestScraperSetScrapesNewTargets(t *testing.T) {
	s, rec := newTestScraperSet(t)

	s.sync(t.Context(), []target{targetA, targetB})

	waitForScrapes(t, rec, targetA, 3)
	waitForScrapes(t, rec, targetB, 3)
}

func TestScraperSetSameURLDifferentExporters(t *testing.T) {
	s, rec := newTestScraperSet(t)

	s.sync(t.Context(), []target{targetA, targetKubeletA})

	waitForScrapes(t, rec, targetA, 1)
	waitForScrapes(t, rec, targetKubeletA, 1)
	if len(s.running) != 2 {
		t.Errorf("%d scrapers running, want 2", len(s.running))
	}
}

func TestScraperSetKeepsUnchangedTarget(t *testing.T) {
	s, rec := newTestScraperSet(t)
	s.sync(t.Context(), []target{targetA})
	waitForScrapes(t, rec, targetA, 1)

	s.sync(t.Context(), []target{targetA})
	waitForScrapes(t, rec, targetA, 3)

	if _, goroutines := rec.snapshot(targetA); goroutines != 1 {
		t.Errorf("target scraped by %d goroutines, want 1", goroutines)
	}
}

func TestScraperSetRestartsChangedTarget(t *testing.T) {
	s, rec := newTestScraperSet(t)
	s.sync(t.Context(), []target{targetA})
	waitForScrapes(t, rec, targetA, 1)

	changed := targetA
	changed.token = "new"
	s.sync(t.Context(), []target{changed})

	if _, ok := s.running[targetA]; ok {
		t.Errorf("the scraper of the previous target is still running")
	}
	assertNotScraped(t, rec, targetA)
	waitForScrapes(t, rec, changed, 1)
}

func TestScraperSetStopsRemovedTarget(t *testing.T) {
	s, rec := newTestScraperSet(t)
	s.sync(t.Context(), []target{targetA, targetB})
	waitForScrapes(t, rec, targetB, 1)

	s.sync(t.Context(), []target{targetA})

	if _, ok := s.running[targetB]; ok {
		t.Errorf("the scraper of the removed target is still running")
	}
	assertNotScraped(t, rec, targetB)
}

func TestScraperSetStopStopsAll(t *testing.T) {
	s, rec := newTestScraperSet(t)
	s.sync(t.Context(), []target{targetA, targetB})
	waitForScrapes(t, rec, targetA, 1)
	waitForScrapes(t, rec, targetB, 1)

	s.stop()

	if len(s.running) != 0 {
		t.Errorf("%d scrapers still registered after stop", len(s.running))
	}
	assertNotScraped(t, rec, targetA)
	assertNotScraped(t, rec, targetB)
}
