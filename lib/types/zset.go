package types

import (
	"bytes"
	"math"

	"github.com/pschlump/pluto/skip_list_ts"
)

// ZElem is one sorted-set element. Ordering is Redis's: score first,
// then member bytes — so members with equal scores sort lexically, which
// is what the BYLEX commands assume.
type ZElem struct {
	Score  float64
	Member string
}

func cmpZElem(a, b ZElem) int {
	switch {
	case a.Score < b.Score:
		return -1
	case a.Score > b.Score:
		return 1
	}
	return bytes.Compare([]byte(a.Member), []byte(b.Member))
}

// ZSet is the Redis sorted-set value: a pluto skip_list_ts ordered by
// (score, member) plus a member→score map (§5.1, §5.3 #1). The skiplist
// carries span counters, so rank and by-index access are O(log n).
type ZSet struct {
	sl    *skip_list_ts.SkipList[ZElem]
	m     map[string]float64
	bytes int64 // sum of member lengths, for MemUsage
}

// NewZSet returns an empty sorted set.
func NewZSet() *ZSet {
	return &ZSet{
		sl: skip_list_ts.NewSkipListFunc(cmpZElem),
		m:  make(map[string]float64),
	}
}

// Len returns the cardinality.
func (z *ZSet) Len() int { return len(z.m) }

// Score returns the member's score.
func (z *ZSet) Score(member string) (float64, bool) {
	s, ok := z.m[member]
	return s, ok
}

// Add inserts member with score, or updates the score when the member
// exists. Reports whether the member is new.
func (z *ZSet) Add(member string, score float64) bool {
	if cur, ok := z.m[member]; ok {
		if cur == score {
			return false
		}
		z.sl.Delete(ZElem{Score: cur, Member: member})
		z.sl.Insert(ZElem{Score: score, Member: member})
		z.m[member] = score
		return false
	}
	z.sl.Insert(ZElem{Score: score, Member: member})
	z.m[member] = score
	z.bytes += int64(len(member))
	return true
}

// Remove deletes member, reporting whether it existed.
func (z *ZSet) Remove(member string) bool {
	s, ok := z.m[member]
	if !ok {
		return false
	}
	delete(z.m, member)
	z.bytes -= int64(len(member))
	return z.sl.Delete(ZElem{Score: s, Member: member})
}

// Rank returns the member's 0-based ascending rank.
func (z *ZSet) Rank(member string) (int, bool) {
	s, ok := z.m[member]
	if !ok {
		return 0, false
	}
	return z.sl.Rank(ZElem{Score: s, Member: member})
}

// At returns the element at 0-based ascending rank i.
func (z *ZSet) At(i int) (ZElem, bool) {
	return z.sl.AtIndex(i)
}

// Each calls fn for every element in ascending (score, member) order —
// the snapshot dump order (M5c, design doc §13.1).
func (z *ZSet) Each(fn func(member string, score float64)) {
	for el := range z.sl.All() {
		fn(el.Member, el.Score)
	}
}

// RemoveRankRange deletes the elements at 0-based ranks [start, stop]
// (inclusive, already clamped by the caller) and returns how many.
func (z *ZSet) RemoveRankRange(start, stop int) int {
	n := 0
	for i := stop; i >= start; i-- {
		el, ok := z.sl.AtIndex(i)
		if !ok {
			continue
		}
		z.sl.Delete(el)
		delete(z.m, el.Member)
		z.bytes -= int64(len(el.Member))
		n++
	}
	return n
}

// ScoreRangeLoc returns the half-open ascending rank window [lo, hi) of
// elements inside the score range. Each bound is one skiplist Ceil plus Rank,
// so the lookup is O(log n), including exclusive bounds.
func (z *ZSet) ScoreRangeLoc(minS, maxS float64, minExcl, maxExcl bool) (lo, hi int) {
	lo = z.scoreRankBound(minS, minExcl)
	hi = z.scoreRankBound(maxS, !maxExcl)
	return lo, hi
}

// scoreRankBound returns the insertion rank at score, or immediately after
// its representable scores when after is true. An empty member sorts before
// every member with the same score, making Ceil select the first one.
func (z *ZSet) scoreRankBound(score float64, after bool) int {
	n := z.sl.Len()
	if after {
		if math.IsInf(score, 1) {
			return n
		}
		score = math.Nextafter(score, math.Inf(1))
	}
	el, ok := z.sl.Ceil(ZElem{Score: score})
	if !ok {
		return n
	}
	rank, ok := z.sl.Rank(el)
	if !ok {
		return n
	}
	return rank
}

// LexRangeLoc is ScoreRangeLoc over member bytes: the window of elements
// whose member lies in the lexicographic range. minKind/maxKind are '<'
// for "-", '>' for "+", '[' for inclusive and '(' for exclusive bounds.
// Like Redis, this assumes equal scores (members then sort lexically).
func (z *ZSet) LexRangeLoc(minKind byte, minM string, maxKind byte, maxM string) (lo, hi int) {
	n := z.sl.Len()
	switch minKind {
	case '<':
		lo = 0
	case '>':
		lo = n
	default:
		lo = sortSearch(n, func(i int) bool {
			el, _ := z.sl.AtIndex(i)
			c := bytes.Compare([]byte(el.Member), []byte(minM))
			if minKind == '(' {
				return c > 0
			}
			return c >= 0
		})
	}
	switch maxKind {
	case '<':
		hi = 0
	case '>':
		hi = n
	default:
		hi = sortSearch(n, func(i int) bool {
			el, _ := z.sl.AtIndex(i)
			c := bytes.Compare([]byte(el.Member), []byte(maxM))
			if maxKind == '(' {
				return c >= 0
			}
			return c > 0
		})
	}
	return lo, hi
}

// sortSearch is sort.Search without the import ceremony at call sites.
func sortSearch(n int, f func(int) bool) int {
	lo, hi := 0, n
	for lo < hi {
		mid := (lo + hi) / 2
		if f(mid) {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}
