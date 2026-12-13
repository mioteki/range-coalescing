package archive

import (
	"archive/zip"
	"bytes"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestBuildArchiveExactGapsAndValidZstd(t *testing.T) {
	const kiB = 1024
	gaps := []int{0, 64, 4 * kiB, 64 * kiB, 256 * kiB}

	for _, g := range gaps {
		arc, err := BuildArchive(42+int64(g), 6, 8*kiB, g)
		if err != nil {
			t.Fatalf("gap=%d BuildArchive failed: %v", g, err)
		}

		zr, err := zip.NewReader(bytes.NewReader(arc.Data), int64(len(arc.Data)))
		if err != nil {
			t.Fatalf("gap=%d zip.NewReader failed: %v", g, err)
		}
		if len(zr.File) == 0 {
			t.Fatalf("gap=%d empty zip", g)
		}

		dec, err := zstd.NewReader(nil)
		if err != nil {
			t.Fatal(err)
		}
		for i, ent := range arc.Entries {
			if ent.Size != 8*kiB {
				t.Errorf("gap=%d entry %d size=%d, want %d", g, i, ent.Size, 8*kiB)
			}
			slice := arc.Data[ent.ZipOffset : ent.ZipOffset+ent.Size]
			if _, err := dec.DecodeAll(slice, nil); err != nil {
				t.Fatalf("gap=%d entry %d zstd decode failed: %v", g, i, err)
			}
			if i > 0 {
				prevEnd := arc.Entries[i-1].ZipOffset + arc.Entries[i-1].Size
				gotGap := int(ent.ZipOffset - prevEnd)
				if gotGap != g {
					t.Errorf("gap=%d between %d and %d = %d, want %d", g, i-1, i, gotGap, g)
				}
			}
		}
		dec.Close()
	}
}

func TestBuildControlArchive(t *testing.T) {
	const kiB = 1024
	arc, err := BuildControlArchive(7)
	if err != nil {
		t.Fatalf("BuildControlArchive failed: %v", err)
	}
	wantGaps := []uint64{4 * kiB, 32 * kiB, 96 * kiB, 384 * kiB, 768 * kiB}
	if len(arc.Entries) != 6 {
		t.Fatalf("len(Entries) = %d, want 6", len(arc.Entries))
	}
	for i := 1; i < len(arc.Entries); i++ {
		gotGap := arc.Entries[i].ZipOffset - (arc.Entries[i-1].ZipOffset + arc.Entries[i-1].Size)
		if gotGap != wantGaps[i-1] {
			t.Errorf("gap %d = %d, want %d", i-1, gotGap, wantGaps[i-1])
		}
	}
}

func TestBuildRealisticArchive(t *testing.T) {
	sizes := []int{2048, 4096, 8192, 16384, 32768, 262144}
	arc, err := BuildRealisticArchive(99, sizes, func(idx int) bool {
		return idx%2 == 0
	})
	if err != nil {
		t.Fatalf("BuildRealisticArchive failed: %v", err)
	}
	zr, err := zip.NewReader(bytes.NewReader(arc.Data), int64(len(arc.Data)))
	if err != nil {
		t.Fatalf("zip.NewReader failed: %v", err)
	}
	if len(zr.File) != len(sizes) {
		t.Fatalf("zip entries = %d, want %d", len(zr.File), len(sizes))
	}
	dec, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()

	selectedCount := 0
	for i, ent := range arc.Entries {
		if ent.Selected != (i%2 == 0) {
			t.Errorf("entry %d Selected=%v, want %v", i, ent.Selected, i%2 == 0)
		}
		if ent.Selected {
			selectedCount++
		}
		slice := arc.Data[ent.ZipOffset : ent.ZipOffset+ent.Size]
		if _, err := dec.DecodeAll(slice, nil); err != nil {
			t.Fatalf("entry %d zstd decode failed: %v", i, err)
		}
	}
	if selectedCount != 3 {
		t.Fatalf("selectedCount = %d, want 3", selectedCount)
	}
}
