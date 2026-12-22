package logtest

import (
	"bufio"
	"bytes"
	"log/slog"
	"regexp"
	"sync"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
)

// LogBuffer is a buffer containing log entries. Thread-safe.
type LogBuffer struct {
	mu  sync.RWMutex
	buf *bytes.Buffer
}
type CancelFunc func()

// InitRecording initializes a logger that writes to a buffer. Returns a
// cancel function that restores the previous logger.
func InitRecording(opts ...log.InitOption) (*LogBuffer, CancelFunc) {
	previousLogger := slog.Default()
	logBuffer := &LogBuffer{buf: bytes.NewBuffer([]byte{})}
	allOpts := append(append([]log.InitOption(nil), opts...), log.WithWriter(logBuffer))
	log.Init(allOpts...)
	return logBuffer, func() { slog.SetDefault(previousLogger) }
}

// Write implements [io.Writer].
func (b *LogBuffer) Write(p []byte) (n int, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// Lines returns all lines in the log buffer.
func (b *LogBuffer) Lines() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()

	var lines []string
	scanner := bufio.NewScanner(bytes.NewReader(b.buf.Bytes()))
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	return lines
}

// Reset clears the log buffer.
func (b *LogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

// MatchingLines returns all lines in the log buffer that match the given pattern.
// Panics if the pattern is invalid.
func (b *LogBuffer) MatchingLines(pattern string) []string {
	var matching []string
	re := regexp.MustCompile(pattern)
	for _, line := range b.Lines() {
		if re.MatchString(line) {
			matching = append(matching, line)
		}
	}
	return matching
}
