// Package pairwise builds all-pairs test grids. A grid covers every pair of
// values from any two dimensions in at least one row, with far fewer rows
// than the full product. The result is deterministic: the same dimensions
// always give the same rows.
package pairwise

// Pair names one value of one dimension next to one value of another.
type Pair struct {
	DimA, ValA, DimB, ValB int
}

// Generate returns rows of value indexes, one index per dimension. dims[i]
// is the number of values of dimension i. A dimension with no values gives
// no rows. One dimension gives one row per value.
//
// The algorithm is greedy. Each new row starts from the first pair that no
// row covers yet. Every other dimension then takes the value that covers the
// most uncovered pairs with the values already chosen. Ties go to the lowest
// index.
func Generate(dims ...int) [][]int {
	for _, n := range dims {
		if n <= 0 {
			return nil
		}
	}
	switch len(dims) {
	case 0:
		return nil
	case 1:
		rows := make([][]int, dims[0])
		for v := range rows {
			rows[v] = []int{v}
		}
		return rows
	}

	uncovered := map[Pair]bool{}
	for _, p := range allPairs(dims) {
		uncovered[p] = true
	}
	var rows [][]int
	for len(uncovered) > 0 {
		seed := firstUncovered(dims, uncovered)
		row := make([]int, len(dims))
		set := make([]bool, len(dims))
		row[seed.DimA], row[seed.DimB] = seed.ValA, seed.ValB
		set[seed.DimA], set[seed.DimB] = true, true
		for d := range dims {
			if set[d] {
				continue
			}
			best, bestGain := 0, -1
			for v := 0; v < dims[d]; v++ {
				gain := 0
				for o := range dims {
					if set[o] && uncovered[ordered(d, v, o, row[o])] {
						gain++
					}
				}
				if gain > bestGain {
					best, bestGain = v, gain
				}
			}
			row[d], set[d] = best, true
		}
		for a := range dims {
			for b := a + 1; b < len(dims); b++ {
				delete(uncovered, Pair{a, row[a], b, row[b]})
			}
		}
		rows = append(rows, row)
	}
	return rows
}

// Uncovered returns the pairs that no row covers, in a fixed order. A
// grid from Generate has none.
func Uncovered(dims []int, rows [][]int) []Pair {
	covered := map[Pair]bool{}
	for _, row := range rows {
		for a := range row {
			for b := a + 1; b < len(row); b++ {
				covered[Pair{a, row[a], b, row[b]}] = true
			}
		}
	}
	var out []Pair
	for _, p := range allPairs(dims) {
		if !covered[p] {
			out = append(out, p)
		}
	}
	return out
}

func ordered(d, v, o, w int) Pair {
	if d < o {
		return Pair{d, v, o, w}
	}
	return Pair{o, w, d, v}
}

func allPairs(dims []int) []Pair {
	var out []Pair
	for a := range dims {
		for b := a + 1; b < len(dims); b++ {
			for va := 0; va < dims[a]; va++ {
				for vb := 0; vb < dims[b]; vb++ {
					out = append(out, Pair{a, va, b, vb})
				}
			}
		}
	}
	return out
}

func firstUncovered(dims []int, uncovered map[Pair]bool) Pair {
	for _, p := range allPairs(dims) {
		if uncovered[p] {
			return p
		}
	}
	panic("pairwise: no uncovered pair")
}
