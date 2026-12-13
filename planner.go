// Package rangecoalesce plans and executes coalesced byte-range reads against S3-compatible object storage.
package rangecoalesce

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
)

var (
	// ErrInvalidOption indicates a negative planning constraint.
	ErrInvalidOption = errors.New("invalid plan option")
	// ErrInvalidFragment indicates a fragment with an empty key, negative offset, non-positive length, or offset+length overflow.
	ErrInvalidFragment = errors.New("invalid fragment")
)

// Fragment describes a requested byte slice inside an object stored in S3-compatible storage.
type Fragment struct {
	ArchiveKey string
	Offset     int64
	Length     int64
}

// PlanOptions configures range coalescing constraints.
// Zero values for RangeSize or ItemsInRange disable the corresponding limit.
// Setting GapSize = 0 and ItemsInRange = 1 reproduces baseline per-fragment fetching.
type PlanOptions struct {
	GapSize      int64
	RangeSize    int64
	ItemsInRange int
}

// ItemPlacement maps a requested fragment to its byte slice inside a PlannedRange response buffer.
type ItemPlacement struct {
	InputIndex  int
	LocalOffset int64
	Length      int64
}

// PlannedRange represents a single contiguous HTTP GET Range request and the fragments it covers.
type PlannedRange struct {
	ArchiveKey string
	Offset     int64
	Length     int64
	Items      []ItemPlacement
}

// PlanStats summarizes request count and byte overhead for a generated plan.
type PlanStats struct {
	Requests    int
	UsefulBytes int64
	TotalBytes  int64
	ExcessBytes int64
}

type indexedFragment struct {
	inputIdx int
	frag     Fragment
}

// Plan groups input fragments by ArchiveKey, sorts them deterministically by Offset,
// and coalesces adjacent fragments in a single greedy pass under opts.
func Plan(fragments []Fragment, opts PlanOptions) ([]PlannedRange, error) {
	if opts.GapSize < 0 {
		return nil, fmt.Errorf("%w: negative GapSize %d", ErrInvalidOption, opts.GapSize)
	}
	if opts.RangeSize < 0 {
		return nil, fmt.Errorf("%w: negative RangeSize %d", ErrInvalidOption, opts.RangeSize)
	}
	if opts.ItemsInRange < 0 {
		return nil, fmt.Errorf("%w: negative ItemsInRange %d", ErrInvalidOption, opts.ItemsInRange)
	}
	if len(fragments) == 0 {
		return nil, nil
	}

	byKey := make(map[string][]indexedFragment)
	for i, f := range fragments {
		if f.ArchiveKey == "" {
			return nil, fmt.Errorf("%w: fragment %d has empty ArchiveKey", ErrInvalidFragment, i)
		}
		if f.Offset < 0 || f.Length <= 0 || f.Length > math.MaxInt64-f.Offset {
			return nil, fmt.Errorf("%w: fragment %d has range [%d, +%d)", ErrInvalidFragment, i, f.Offset, f.Length)
		}
		byKey[f.ArchiveKey] = append(byKey[f.ArchiveKey], indexedFragment{
			inputIdx: i,
			frag:     f,
		})
	}

	// Single backing slice avoids per-range growth allocations; 3-index slicing prevents append aliasing.
	allItems := make([]ItemPlacement, 0, len(fragments))
	result := make([]PlannedRange, 0, len(byKey))

	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		list := byKey[key]
		slices.SortFunc(list, func(a, b indexedFragment) int {
			return cmp.Or(
				cmp.Compare(a.frag.Offset, b.frag.Offset),
				cmp.Compare(a.frag.Length, b.frag.Length),
				cmp.Compare(a.inputIdx, b.inputIdx),
			)
		})

		itemStart := len(allItems)
		curStart := list[0].frag.Offset
		curEnd := curStart + list[0].frag.Length
		allItems = append(allItems, ItemPlacement{
			InputIndex:  list[0].inputIdx,
			LocalOffset: 0,
			Length:      list[0].frag.Length,
		})

		for _, entry := range list[1:] {
			fStart := entry.frag.Offset
			fEnd := fStart + entry.frag.Length

			gap := max(fStart-curEnd, 0)
			newEnd := max(curEnd, fEnd)
			newLen := newEnd - curStart

			itemCount := len(allItems) - itemStart
			canMerge := gap <= opts.GapSize &&
				(opts.RangeSize == 0 || newLen <= opts.RangeSize) &&
				(opts.ItemsInRange == 0 || itemCount < opts.ItemsInRange)

			if canMerge {
				curEnd = newEnd
				allItems = append(allItems, ItemPlacement{
					InputIndex:  entry.inputIdx,
					LocalOffset: fStart - curStart,
					Length:      entry.frag.Length,
				})
				continue
			}

			itemEnd := len(allItems)
			result = append(result, PlannedRange{
				ArchiveKey: key,
				Offset:     curStart,
				Length:     curEnd - curStart,
				Items:      allItems[itemStart:itemEnd:itemEnd],
			})
			itemStart = itemEnd
			curStart = fStart
			curEnd = fEnd
			allItems = append(allItems, ItemPlacement{
				InputIndex:  entry.inputIdx,
				LocalOffset: 0,
				Length:      entry.frag.Length,
			})
		}

		itemEnd := len(allItems)
		result = append(result, PlannedRange{
			ArchiveKey: key,
			Offset:     curStart,
			Length:     curEnd - curStart,
			Items:      allItems[itemStart:itemEnd:itemEnd],
		})
	}

	return result, nil
}

// ComputeStats calculates request count, unique useful bytes, total bytes, and excess bytes for a plan.
func ComputeStats(fragments []Fragment, plan []PlannedRange) PlanStats {
	var s PlanStats
	s.Requests = len(plan)
	for _, p := range plan {
		s.TotalBytes += p.Length
	}
	if len(fragments) > 0 {
		sorted := slices.Clone(fragments)
		slices.SortFunc(sorted, func(a, b Fragment) int {
			return cmp.Or(
				cmp.Compare(a.ArchiveKey, b.ArchiveKey),
				cmp.Compare(a.Offset, b.Offset),
				cmp.Compare(a.Length, b.Length),
			)
		})
		curKey := sorted[0].ArchiveKey
		curStart := sorted[0].Offset
		curEnd := curStart + sorted[0].Length
		for _, f := range sorted[1:] {
			fEnd := f.Offset + f.Length
			if f.ArchiveKey != curKey || f.Offset > curEnd {
				s.UsefulBytes += curEnd - curStart
				curKey = f.ArchiveKey
				curStart = f.Offset
				curEnd = fEnd
				continue
			}
			curEnd = max(curEnd, fEnd)
		}
		s.UsefulBytes += curEnd - curStart
	}
	s.ExcessBytes = max(s.TotalBytes-s.UsefulBytes, 0)
	return s
}
