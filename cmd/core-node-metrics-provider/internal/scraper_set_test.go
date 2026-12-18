package internal

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// The tests run in a synctest bubble, whose fake clock only advances when
// every goroutine of the bubble is blocked: time.Sleep(testInterval) makes each
// scraper tick exactly once, and synctest.Wait() waits until the scrapers are
// done scraping.
const testInterval = time.Second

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

// count returns the number of scrapes of a target.
func (r *recordingScrapes) count(t target) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.scrapes[t]
}

// starts returns the number of times the scraper of a target was started.
func (r *recordingScrapes) starts(t target) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.goroutines[t])
}

// newTestScraperSet returns a scraperSet that records its scrapes; the test
// targets are scraped every testInterval. It is stopped at the end of the test.
func newTestScraperSet(t *testing.T) (*scraperSet, *recordingScrapes) {
	rec := newRecordingScrapes()
	s := newScraperSet(func(tg target) func(ctx context.Context) {
		return func(ctx context.Context) {
			rec.scrape(ctx, tg)
		}
	})
	t.Cleanup(s.stop)
	return s, rec
}

func TestScraperSetScrapesNewTargets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, rec := newTestScraperSet(t)
		a := target{exporter: exporterPrometheus, url: "http://a", interval: testInterval}
		b := target{exporter: exporterPrometheus, url: "http://b", interval: testInterval}

		s.sync(t.Context(), []target{a, b})
		synctest.Wait()
		// A new target is scraped right away...
		if got := rec.count(a); got != 1 {
			t.Errorf("target a scraped %d times right after sync, want 1", got)
		}
		if got := rec.count(b); got != 1 {
			t.Errorf("target b scraped %d times right after sync, want 1", got)
		}

		// ...then every interval.
		time.Sleep(2 * testInterval)
		synctest.Wait()
		if got := rec.count(a); got != 3 {
			t.Errorf("target a scraped %d times after 2 intervals, want 3", got)
		}
		if got := rec.count(b); got != 3 {
			t.Errorf("target b scraped %d times after 2 intervals, want 3", got)
		}
	})
}

func TestScraperSetSameURLDifferentExporters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, rec := newTestScraperSet(t)
		prometheus := target{exporter: exporterPrometheus, url: "http://a", interval: testInterval}
		kubelet := target{exporter: exporterKubelet, url: "http://a", interval: testInterval}

		s.sync(t.Context(), []target{prometheus, kubelet})
		synctest.Wait()

		if len(s.running) != 2 {
			t.Errorf("%d scrapers running, want 2", len(s.running))
		}
		if got := rec.count(prometheus); got != 1 {
			t.Errorf("Prometheus target scraped %d times, want 1", got)
		}
		if got := rec.count(kubelet); got != 1 {
			t.Errorf("kubelet target scraped %d times, want 1", got)
		}
	})
}

func TestScraperSetKeepsUnchangedTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, rec := newTestScraperSet(t)
		a := target{exporter: exporterPrometheus, url: "http://a", interval: testInterval}
		s.sync(t.Context(), []target{a})
		synctest.Wait()

		s.sync(t.Context(), []target{a})
		time.Sleep(testInterval)
		synctest.Wait()

		// A restarted scraper would have scraped once more, right away.
		if got := rec.count(a); got != 2 {
			t.Errorf("target scraped %d times, want 2", got)
		}
		if got := rec.starts(a); got != 1 {
			t.Errorf("scraper started %d times, want 1", got)
		}
	})
}

func TestScraperSetRestartsChangedTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, rec := newTestScraperSet(t)
		old := target{exporter: exporterPrometheus, url: "http://a", token: "old", interval: testInterval}
		changed := target{exporter: exporterPrometheus, url: "http://a", token: "new", interval: testInterval}
		s.sync(t.Context(), []target{old})
		synctest.Wait()

		s.sync(t.Context(), []target{changed})
		time.Sleep(testInterval)
		synctest.Wait()

		if _, ok := s.running[old]; ok {
			t.Errorf("the scraper of the previous target is still running")
		}
		if got := rec.count(old); got != 1 {
			t.Errorf("previous target scraped %d times, want 1", got)
		}
		if got := rec.count(changed); got != 2 {
			t.Errorf("changed target scraped %d times, want 2", got)
		}
	})
}

func TestScraperSetRestartsTargetWithChangedInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, rec := newTestScraperSet(t)
		old := target{exporter: exporterPrometheus, url: "http://a", interval: testInterval}
		changed := target{exporter: exporterPrometheus, url: "http://a", interval: 2 * testInterval}
		s.sync(t.Context(), []target{old})
		synctest.Wait()

		s.sync(t.Context(), []target{changed})
		time.Sleep(2 * testInterval)
		synctest.Wait()

		if got := rec.count(old); got != 1 {
			t.Errorf("previous target scraped %d times, want 1", got)
		}
		// Scraped right away, then once at the new interval (twice at the
		// previous one).
		if got := rec.count(changed); got != 2 {
			t.Errorf("changed target scraped %d times, want 2", got)
		}
	})
}

func TestScraperSetStopsRemovedTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, rec := newTestScraperSet(t)
		a := target{exporter: exporterPrometheus, url: "http://a", interval: testInterval}
		b := target{exporter: exporterPrometheus, url: "http://b", interval: testInterval}
		s.sync(t.Context(), []target{a, b})
		synctest.Wait()

		s.sync(t.Context(), []target{a})
		time.Sleep(testInterval)
		synctest.Wait()

		if _, ok := s.running[b]; ok {
			t.Errorf("the scraper of the removed target is still running")
		}
		if got := rec.count(b); got != 1 {
			t.Errorf("removed target scraped %d times, want 1", got)
		}
		if got := rec.count(a); got != 2 {
			t.Errorf("kept target scraped %d times, want 2", got)
		}
	})
}

func TestScraperSetStopStopsAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, rec := newTestScraperSet(t)
		a := target{exporter: exporterPrometheus, url: "http://a", interval: testInterval}
		b := target{exporter: exporterPrometheus, url: "http://b", interval: testInterval}
		s.sync(t.Context(), []target{a, b})
		synctest.Wait()

		s.stop()
		time.Sleep(testInterval)
		synctest.Wait()

		if len(s.running) != 0 {
			t.Errorf("%d scrapers still registered after stop", len(s.running))
		}
		if got := rec.count(a); got != 1 {
			t.Errorf("target a scraped %d times, want 1", got)
		}
		if got := rec.count(b); got != 1 {
			t.Errorf("target b scraped %d times, want 1", got)
		}
	})
}
