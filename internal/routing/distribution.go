package routing

import (
	"fmt"
	"math"
	"sort"
)

// Distribution returns how many sample keys hash to each partition of a
// topic; the admin surface uses it to see whether every partition receives
// writes after an expansion.
func (r *Router) Distribution(keys []string, topic string) (map[int]int, error) {
	result := make(map[int]int)
	for _, key := range keys {
		partition, err := r.Select(key, topic)
		if err != nil {
			return nil, err
		}
		result[partition]++
	}
	return result, nil
}

// BalanceScore returns the coefficient of variation of the write distribution
// over the sample keys; zero means perfectly balanced, larger values mean
// some partitions are starved while others carry the load.
func (r *Router) BalanceScore(keys []string, topic string) (float64, error) {
	distribution, err := r.Distribution(keys, topic)
	if err != nil {
		return 0, err
	}
	count, err := r.PartitionCount(topic)
	if err != nil {
		return 0, err
	}
	if count == 0 || len(keys) == 0 {
		return 0, nil
	}
	counts := make([]int, 0, count)
	for partition := 0; partition < count; partition++ {
		counts = append(counts, distribution[partition])
	}
	mean := float64(len(keys)) / float64(count)
	sum := 0.0
	for _, value := range counts {
		diff := float64(value) - mean
		sum += diff * diff
	}
	if mean == 0 {
		return 0, nil
	}
	return math.Sqrt(sum/float64(count)) / mean, nil
}

// RenderDistribution formats a partition distribution for the demo log.
func RenderDistribution(distribution map[int]int) string {
	keys := make([]int, 0, len(distribution))
	for partition := range distribution {
		keys = append(keys, partition)
	}
	sort.Ints(keys)
	result := ""
	for i, partition := range keys {
		if i > 0 {
			result += " "
		}
		result += fmt.Sprintf("p%d=%d", partition, distribution[partition])
	}
	return result
}
