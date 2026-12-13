package archive

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand"

	"github.com/google/uuid"
	"github.com/klauspost/compress/zstd"
)

type EntryMeta struct {
	ID        uuid.UUID
	ZipOffset uint64
	Size      uint64
	Selected  bool
}

type BuiltArchive struct {
	ID      uuid.UUID
	Data    []byte
	Entries []EntryMeta
}

// BuildArchive creates an uncompressed-container ZIP archive containing frameCount
// independently decompressible zstd frames separated by exact gapBytes offsets.
func BuildArchive(rngSeed int64, frameCount int, targetFrameBytes int, gapBytes int) (BuiltArchive, error) {
	if frameCount <= 0 {
		return BuiltArchive{}, fmt.Errorf("frameCount must be positive, got %d", frameCount)
	}
	if targetFrameBytes < 64 {
		return BuiltArchive{}, fmt.Errorf("targetFrameBytes must be >= 64, got %d", targetFrameBytes)
	}
	if gapBytes < 0 {
		return BuiltArchive{}, fmt.Errorf("gapBytes must be non-negative, got %d", gapBytes)
	}

	gaps := make([]int, frameCount-1)
	for i := range gaps {
		gaps[i] = gapBytes
	}
	return buildWithGaps(rngSeed, frameCount, targetFrameBytes, gaps)
}

// BuildControlArchive creates the 2 MiB control archive from Table 1 & Table 2:
// six 4 KiB zstd frames separated by gaps of 4, 32, 96, 384, and 768 KiB.
func BuildControlArchive(rngSeed int64) (BuiltArchive, error) {
	const kiB = 1024
	gaps := []int{4 * kiB, 32 * kiB, 96 * kiB, 384 * kiB, 768 * kiB}
	return buildWithGaps(rngSeed, 6, 4*kiB, gaps)
}

func buildWithGaps(rngSeed int64, frameCount int, targetFrameBytes int, gaps []int) (BuiltArchive, error) {
	rng := rand.New(rand.NewSource(rngSeed))
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		return BuiltArchive{}, err
	}
	defer enc.Close()

	frames := make([][]byte, frameCount)
	for i := 0; i < frameCount; i++ {
		frames[i] = buildSizedZstdFrame(enc, rng, targetFrameBytes, i)
	}

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	entries := make([]EntryMeta, 0, frameCount)

	// Pack adjacent/tiny-gap frames inside a single Store entry because each separate ZIP
	// local file header consumes at least 30 + len(name) bytes.
	canUseSeparateEntries := true
	for _, g := range gaps {
		if g < 128 {
			canUseSeparateEntries = false
			break
		}
	}

	if !canUseSeparateEntries {
		var combined bytes.Buffer
		relOffsets := make([]uint64, frameCount)
		for i, fr := range frames {
			relOffsets[i] = uint64(combined.Len())
			combined.Write(fr)
			if i < len(gaps) && gaps[i] > 0 {
				pad := make([]byte, gaps[i])
				rng.Read(pad)
				combined.Write(pad)
			}
		}
		baseOff, err := writeRawEntry(zw, &buf, "frames.bin", combined.Bytes())
		if err != nil {
			return BuiltArchive{}, err
		}
		for i, fr := range frames {
			entries = append(entries, EntryMeta{
				ID:        newDeterministicUUID(rng),
				ZipOffset: baseOff + relOffsets[i],
				Size:      uint64(len(fr)),
				Selected:  true,
			})
		}
	} else {
		for i, fr := range frames {
			name := fmt.Sprintf("f_%04d.zst", i)
			off, err := writeRawEntry(zw, &buf, name, fr)
			if err != nil {
				return BuiltArchive{}, err
			}
			entries = append(entries, EntryMeta{
				ID:        newDeterministicUUID(rng),
				ZipOffset: off,
				Size:      uint64(len(fr)),
				Selected:  true,
			})

			if i < len(gaps) {
				fillerName := fmt.Sprintf("pad_%04d.bin", i)
				nextName := fmt.Sprintf("f_%04d.zst", i+1)
				// ZIP local header size is 30 + len(name) when Extra is empty and Flags is 0.
				overhead := (30 + len(fillerName)) + (30 + len(nextName))
				padLen := gaps[i] - overhead
				if padLen < 0 {
					return BuiltArchive{}, fmt.Errorf("gap %d too small for separate entry overhead %d", gaps[i], overhead)
				}
				pad := make([]byte, padLen)
				rng.Read(pad)
				if _, err := writeRawEntry(zw, &buf, fillerName, pad); err != nil {
					return BuiltArchive{}, err
				}
			}
		}
	}

	if err := zw.Close(); err != nil {
		return BuiltArchive{}, err
	}

	return BuiltArchive{
		ID:      newDeterministicUUID(rng),
		Data:    buf.Bytes(),
		Entries: entries,
	}, nil
}

// BuildRealisticArchive creates a ZIP archive of variable-size compressible zstd log frames,
// marking only frames where selectFn(i) is true as selected for gateway retrieval.
func BuildRealisticArchive(
	rngSeed int64,
	frameSizes []int,
	selectFn func(idx int) bool,
) (BuiltArchive, error) {
	if len(frameSizes) == 0 {
		return BuiltArchive{}, fmt.Errorf("frameSizes must be non-empty")
	}
	rng := rand.New(rand.NewSource(rngSeed))
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		return BuiltArchive{}, err
	}
	defer enc.Close()

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	entries := make([]EntryMeta, 0, len(frameSizes))

	for i, targetSz := range frameSizes {
		fr := buildCompressibleLogFrame(enc, rng, targetSz, i)
		name := fmt.Sprintf("log_%04d.zst", i)
		off, err := writeRawEntry(zw, &buf, name, fr)
		if err != nil {
			return BuiltArchive{}, err
		}
		entries = append(entries, EntryMeta{
			ID:        newDeterministicUUID(rng),
			ZipOffset: off,
			Size:      uint64(len(fr)),
			Selected:  selectFn == nil || selectFn(i),
		})
	}

	if err := zw.Close(); err != nil {
		return BuiltArchive{}, err
	}
	return BuiltArchive{
		ID:      newDeterministicUUID(rng),
		Data:    buf.Bytes(),
		Entries: entries,
	}, nil
}

func buildCompressibleLogFrame(enc *zstd.Encoder, rng *rand.Rand, targetCompressed int, idx int) []byte {
	// Structured logs typically compress ~3x-4x under zstd; tune raw line count to stay near targetCompressed.
	rawEst := targetCompressed * 3
	if rawEst < 256 {
		rawEst = 256
	}
	makePayload := func(approxBytes int) []byte {
		var b bytes.Buffer
		services := []string{"auth-gw", "billing-api", "ingest-worker", "s3-proxy", "query-planner"}
		levels := []string{"INFO", "WARN", "ERROR", "DEBUG"}
		for line := 0; b.Len() < approxBytes; line++ {
			fmt.Fprintf(&b, "2026-12-13T16:%02d:%02d.%03dZ level=%s svc=%s req=%08x latency_ms=%d bytes=%d msg=\"frame=%d line=%d\"\n",
				(idx+line)%60, rng.Intn(60), rng.Intn(1000),
				levels[rng.Intn(len(levels))],
				services[rng.Intn(len(services))],
				rng.Uint32(), 1+rng.Intn(450), 128+rng.Intn(65536),
				idx, line)
		}
		return b.Bytes()
	}

	var best []byte
	for attempt := 0; attempt < 3; attempt++ {
		frame := enc.EncodeAll(makePayload(rawEst), nil)
		best = frame
		if len(frame) == 0 {
			break
		}
		ratio := float64(targetCompressed) / float64(len(frame))
		if ratio >= 0.85 && ratio <= 1.15 {
			return frame
		}
		rawEst = int(float64(rawEst) * ratio)
		if rawEst < 128 {
			rawEst = 128
		}
	}
	return best
}

func writeRawEntry(zw *zip.Writer, buf *bytes.Buffer, name string, payload []byte) (uint64, error) {
	hdr := &zip.FileHeader{
		Name:               name,
		Method:             zip.Store,
		CRC32:              crc32.ChecksumIEEE(payload),
		CompressedSize64:   uint64(len(payload)),
		UncompressedSize64: uint64(len(payload)),
	}
	fw, err := zw.CreateRaw(hdr)
	if err != nil {
		return 0, err
	}
	if err := zw.Flush(); err != nil {
		return 0, err
	}
	payloadOffset := uint64(buf.Len())
	if _, err := fw.Write(payload); err != nil {
		return 0, err
	}
	if err := zw.Flush(); err != nil {
		return 0, err
	}
	return payloadOffset, nil
}

func buildSizedZstdFrame(enc *zstd.Encoder, rng *rand.Rand, targetBytes int, idx int) []byte {
	// Random payload avoids zstd compression shrinkage, letting compressed size track rawLen closely.
	rawLen := targetBytes - 16
	if rawLen < 16 {
		rawLen = 16
	}
	for attempt := 0; attempt < 4; attempt++ {
		raw := make([]byte, rawLen)
		binary.LittleEndian.PutUint64(raw[:8], uint64(idx))
		rng.Read(raw[8:])
		frame := enc.EncodeAll(raw, nil)
		diff := targetBytes - len(frame)
		if diff == 0 {
			return frame
		}
		rawLen += diff
		if rawLen < 16 {
			return frame
		}
	}
	raw := make([]byte, rawLen)
	binary.LittleEndian.PutUint64(raw[:8], uint64(idx))
	rng.Read(raw[8:])
	return enc.EncodeAll(raw, nil)
}

func newDeterministicUUID(rng *rand.Rand) uuid.UUID {
	var b [16]byte
	rng.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return uuid.UUID(b)
}
