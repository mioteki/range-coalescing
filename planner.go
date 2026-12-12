package rangecoalesce

import (
	"errors"
	"fmt"
	"sort"
)

var (
	// ErrInvalidOption indicates a negative planning constraint.
	ErrInvalidOption = errors.New("invalid plan option")
	// ErrInvalidFragment indicates a fragment with an empty key, negative offset, or non-positive length.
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
	keys := make([]string, 0)
	for i, f := range fragments {
		if f.ArchiveKey == "" {
			return nil, fmt.Errorf("%w: fragment %d has empty ArchiveKey", ErrInvalidFragment, i)
		}
		if f.Offset < 0 || f.Length <= 0 {
			return nil, fmt.Errorf("%w: fragment %d has range [%d, +%d)", ErrInvalidFragment, i, f.Offset, f.Length)
		}
		if _, exists := byKey[f.ArchiveKey]; !exists {
			keys = append(keys, f.ArchiveKey)
		}
		byKey[f.ArchiveKey] = append(byKey[f.ArchiveKey], indexedFragment{
			inputIdx: i,
			frag:     f,
		})
	}
	sort.Strings(keys)

	result := make([]PlannedRange, 0, len(keys))
	for _, key := range keys {
		list := byKey[key]
		sort.Slice(list, func(i, j int) bool {
			if list[i].frag.Offset != list[j].frag.Offset {
				return list[i].frag.Offset < list[j].frag.Offset
			}
			if list[i].frag.Length != list[j].frag.Length {
				return list[i].frag.Length < list[j].frag.Length
			}
			return list[i].inputIdx < list[j].inputIdx
		})

		curStart := list[0].frag.Offset
		curEnd := list[0].frag.Offset + list[0].frag.Length
		curItems := []ItemPlacement{{
			InputIndex:  list[0].inputIdx,
			LocalOffset: 0,
			Length:      list[0].frag.Length,
		}}

		for _, entry := range list[1:] {
			fStart := entry.frag.Offset
			fEnd := fStart + entry.frag.Length

			gap := fStart - curEnd
			if gap < 0 {
				gap = 0 // overlapping or duplicate fragments
			}

			newEnd := curEnd
			if fEnd > newEnd {
				newEnd = fEnd
			}
			newLen := newEnd - curStart

			canMerge := gap <= opts.GapSize &&
				(opts.RangeSize == 0 || newLen <= opts.RangeSize) &&
				(opts.ItemsInRange == 0 || len(curItems) < opts.ItemsInRange)

			if canMerge {
				curEnd = newEnd
				curItems = append(curItems, ItemPlacement{
					InputIndex:  entry.inputIdx,
					LocalOffset: fStart - curStart,
					Length:      entry.frag.Length,
				})
			} else {
				result = append(result, PlannedRange{
					ArchiveKey: key,
					Offset:     curStart,
					Length:     curEnd - curStart,
					Items:      curItems,
				})
				curStart = fStart
				curEnd = fEnd
				curItems = []ItemPlacement{{
					InputIndex:  entry.inputIdx,
					LocalOffset: 0,
					Length:      entry.frag.Length,
				}}
			}
		}

		result = append(result, PlannedRange{
			ArchiveKey: key,
			Offset:     curStart,
			Length:     curEnd - curStart,
			Items:      curItems,
		})
	}

	return result, nil
}

// ComputeStats calculates request count, useful bytes, total bytes, and excess bytes for a plan.
func ComputeStats(fragments []Fragment, plan []PlannedRange) PlanStats {
	var s PlanStats
	s.Requests = len(plan)
	for _, f := range fragments {
		s.UsefulBytes += f.Length
	}
	for _, p := range plan {
		s.TotalBytes += p.Length
	}
	s.ExcessBytes = s.TotalBytes - s.UsefulBytes
	return s
}
