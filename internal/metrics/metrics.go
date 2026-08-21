// Package metrics collects lightweight counters for the broker components so
// operators can observe write, read, retry and retention activity.
package metrics

import (
	"fmt"
	"sort"
	"strings"
)

// Metrics is a simple labelled counter registry.
type Metrics struct {
	counters map[string]int64
}

// New creates an empty registry.
func New() *Metrics {
	return &Metrics{counters: make(map[string]int64)}
}

// Incr increments one counter by one.
func (m *Metrics) Incr(name string) {
	m.Add(name, 1)
}

// Add increments one counter by the given delta.
func (m *Metrics) Add(name string, delta int64) {
	m.counters[name] += delta
}

// Count returns the value of one counter.
func (m *Metrics) Count(name string) int64 {
	return m.counters[name]
}

// Snapshot returns a defensive copy of every counter.
func (m *Metrics) Snapshot() map[string]int64 {
	result := make(map[string]int64, len(m.counters))
	for name, value := range m.counters {
		result[name] = value
	}
	return result
}

// Reset clears every counter.
func (m *Metrics) Reset() {
	m.counters = make(map[string]int64)
}

// Render prints all counters sorted by name.
func (m *Metrics) Render() string {
	names := make([]string, 0, len(m.counters))
	for name := range m.counters {
		names = append(names, name)
	}
	sort.Strings(names)
	var builder strings.Builder
	for _, name := range names {
		builder.WriteString(fmt.Sprintf("%s=%d\n", name, m.counters[name]))
	}
	return builder.String()
}
