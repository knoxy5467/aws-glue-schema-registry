package pairwise

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGenerate_CoversEveryPair(t *testing.T) {
	shapes := [][]int{{2, 2}, {3, 3, 3}, {2, 3, 4}, {5, 4, 3, 3, 2}, {4, 4, 4, 4}, {2, 2, 2, 2, 2, 2, 2}, {6, 1, 3}, {10, 9, 3, 3}}
	for _, dims := range shapes {
		t.Run(fmt.Sprint(dims), func(t *testing.T) {
			rows := Generate(dims...)
			require.Empty(t, Uncovered(dims, rows))
			require.Equal(t, rows, Generate(dims...), "the grid must be deterministic")
			full := 1
			for _, n := range dims {
				full *= n
			}
			require.LessOrEqual(t, len(rows), full)
			for _, row := range rows {
				require.Len(t, row, len(dims))
				for d, v := range row {
					require.True(t, v >= 0 && v < dims[d], "row %v value %d out of range", row, d)
				}
			}
		})
	}
}

// The row counts are pinned, so a change to the generator shows up here
// before it changes the grids that use it. The lower bound is the product
// of the two largest dimensions. The greedy pass meets it in every shape
// here except 3x3x3, which takes one row more.
func TestGenerate_RowCountsAreStable(t *testing.T) {
	shapes := []struct {
		dims []int
		rows int
	}{{[]int{2, 2}, 4}, {[]int{3, 3, 3}, 10}, {[]int{5, 4, 3, 3, 2}, 20}, {[]int{10, 9, 3, 3}, 90}}
	for _, tc := range shapes {
		t.Run(fmt.Sprint(tc.dims), func(t *testing.T) {
			require.Equal(t, tc.rows, len(Generate(tc.dims...)))
		})
	}
}

func TestGenerate_EdgeShapes(t *testing.T) {
	require.Nil(t, Generate())
	require.Nil(t, Generate(3, 0, 2))
	require.Equal(t, [][]int{{0}, {1}, {2}}, Generate(3))
	require.Equal(t, [][]int{{0, 0}}, Generate(1, 1))
}

func TestUncovered_NamesTheMissingPairs(t *testing.T) {
	require.Equal(t, []Pair{{0, 1, 1, 1}}, Uncovered([]int{2, 2}, [][]int{{0, 0}, {0, 1}, {1, 0}}))
}
