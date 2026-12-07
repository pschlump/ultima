package types

import (
	"fmt"
	"math"
	"testing"
)

func benchmarkZSet(n int) *ZSet {
	z := NewZSet()
	for i := 0; i < n; i++ {
		z.Add(fmt.Sprintf("member-%08d", i), float64(i%1000))
	}
	return z
}

func BenchmarkZSetScoreRangeLoc(b *testing.B) {
	for _, n := range []int{100, 10000} {
		z := benchmarkZSet(n)
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				lo, hi := z.ScoreRangeLoc(100, 500, false, false)
				if lo < 0 || hi < lo {
					b.Fatal(lo, hi)
				}
			}
		})
	}
}

func TestZSetScoreRangeLocAllBounds(t *testing.T) {
	z := NewZSet()
	for _, entry := range []ZElem{
		{Score: math.Inf(-1), Member: "a"},
		{Score: -1, Member: "b"},
		{Score: -1, Member: "c"},
		{Score: 0, Member: "d"},
		{Score: 1, Member: "e"},
		{Score: 1, Member: "f"},
		{Score: math.Inf(1), Member: "g"},
	} {
		z.Add(entry.Member, entry.Score)
	}
	scores := []float64{math.Inf(-1), -1, 0, 1, math.Inf(1)}
	for _, minScore := range scores {
		for _, maxScore := range scores {
			for _, minExclusive := range []bool{false, true} {
				for _, maxExclusive := range []bool{false, true} {
					wantLo, wantHi := 0, z.Len()
					for i := 0; i < z.Len(); i++ {
						entry, _ := z.At(i)
						belowMin := entry.Score < minScore || minExclusive && entry.Score == minScore
						if belowMin {
							wantLo = i + 1
						}
						aboveMax := entry.Score > maxScore || maxExclusive && entry.Score == maxScore
						if aboveMax && wantHi == z.Len() {
							wantHi = i
						}
					}
					lo, hi := z.ScoreRangeLoc(minScore, maxScore, minExclusive, maxExclusive)
					if lo != wantLo || hi != wantHi {
						t.Fatalf("ScoreRangeLoc(%v, %v, %v, %v) = [%d,%d), want [%d,%d)",
							minScore, maxScore, minExclusive, maxExclusive, lo, hi, wantLo, wantHi)
					}
				}
			}
		}
	}
}
