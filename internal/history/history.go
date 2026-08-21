// Package history archives the lifecycle events of topics, partitions,
// producers, consumers and admin operations for audit and replay.
package history

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// Entry is one archived lifecycle event.
type Entry struct {
	At        time.Time
	Component string
	Subject   string
	Detail    string
}

// Archive keeps an ordered log of lifecycle entries.
type Archive struct {
	entries []Entry
	limit   int
}

// New creates an archive keeping up to the given number of entries.
func New(limit int) *Archive {
	return &Archive{limit: limit}
}

// Append records one lifecycle event.
func (a *Archive) Append(component, subject, detail string) {
	a.AppendAt(time.Now(), component, subject, detail)
}

// AppendAt records one lifecycle event with an explicit timestamp.
func (a *Archive) AppendAt(at time.Time, component, subject, detail string) {
	a.entries = append(a.entries, Entry{At: at, Component: component, Subject: subject, Detail: detail})
	if a.limit > 0 && len(a.entries) > a.limit {
		a.entries = a.entries[len(a.entries)-a.limit:]
	}
}

// Entries returns a defensive copy of the archived entries.
func (a *Archive) Entries() []Entry {
	return append([]Entry(nil), a.entries...)
}

// Len returns the number of archived entries.
func (a *Archive) Len() int {
	return len(a.entries)
}

// Subjects returns the distinct subjects of one component, sorted.
func (a *Archive) Subjects(component string) []string {
	seen := make(map[string]bool)
	for _, entry := range a.entries {
		if entry.Component == component {
			seen[entry.Subject] = true
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Last returns the most recent entry, or nil when the archive is empty.
func (a *Archive) Last() *Entry {
	if len(a.entries) == 0 {
		return nil
	}
	last := a.entries[len(a.entries)-1]
	return &last
}

// Replay renders the whole archive as text, oldest first.
func (a *Archive) Replay() string {
	var builder strings.Builder
	for _, entry := range a.entries {
		builder.WriteString(fmt.Sprintf("%s [%s] %s %s\n",
			entry.At.Format(time.RFC3339), entry.Component, entry.Subject, entry.Detail))
	}
	return builder.String()
}

// Rollup counts entries per component.
func (a *Archive) Rollup() map[string]int {
	counts := make(map[string]int)
	for _, entry := range a.entries {
		counts[entry.Component]++
	}
	return counts
}
