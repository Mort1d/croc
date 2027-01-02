package croc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"

	"github.com/cespare/xxhash/v2"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/utils"
)

const (
	receiveBlockSize = models.TCP_BUFFER_SIZE / 2
	blocksPerPage    = 256
)

var zeroReceiveBlock [receiveBlockSize]byte

var receiveWriteBuffers = sync.Pool{New: func() any { return new([receiveBlockSize]byte) }}

var errReceiveDestinationChanged = errors.New("receive destination changed during transfer")

// Store eight bytes per nonzero block in dense portions of a file and allocate
// nothing for untouched pages of a newly preallocated file.
type receiveContents struct {
	pages map[int64]*[blocksPerPage]uint64
}

func receiveBlockHash(data []byte) uint64 {
	if bytes.Equal(data, zeroReceiveBlock[:len(data)]) {
		return 0
	}
	return max(1, xxhash.Sum64(data))
}

func (c *receiveContents) record(offset int64, data []byte) {
	c.setDigest(offset/receiveBlockSize, receiveBlockHash(data))
}

func (c *receiveContents) setDigest(block int64, digest uint64) {
	pageIndex := block / blocksPerPage
	page := c.pages[pageIndex]
	if page == nil {
		if digest == 0 {
			return
		}
		if c.pages == nil {
			c.pages = make(map[int64]*[blocksPerPage]uint64)
		}
		page = new([blocksPerPage]uint64)
		c.pages[pageIndex] = page
	}
	page[block%blocksPerPage] = digest
}

func (c *receiveContents) matchesBlock(offset int64, data []byte) bool {
	return c.digest(offset/receiveBlockSize) == receiveBlockHash(data)
}

func (c *receiveContents) digest(block int64) uint64 {
	if page := c.pages[block/blocksPerPage]; page != nil {
		return page[block%blocksPerPage]
	}
	return 0
}

func (c *receiveContents) matches(ctx context.Context, file *os.File, size int64) (bool, error) {
	var buffer [receiveBlockSize]byte
	for offset := int64(0); offset < size; {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		block := buffer[:min(receiveBlockSize, size-offset)]
		if _, err := file.ReadAt(block, offset); err != nil {
			return false, err
		}
		if !c.matchesBlock(offset, block) {
			return false, nil
		}
		offset += int64(len(block))
	}
	err := ctx.Err()
	return err == nil, err
}

type receiveWriteRange struct{ first, last int64 }

// receiveWrites tracks the contents expected from croc's own writes. Disjoint
// block ranges can write concurrently. Metadata is checked before the first
// write and after the last operation in each concurrent group. Content checks
// also cover edits that keep mtime.
type receiveWrites struct {
	file     *os.File
	size     int64
	sparse   bool
	mu       sync.Mutex
	ready    *sync.Cond
	active   []receiveWriteRange
	writing  bool
	info     os.FileInfo
	contents *receiveContents
	writeErr error
	closed   bool
}

func trackReceiveWrites(file *os.File, existingSize, size int64, scanMissing bool, prior *receiveContents) (*receiveWrites, []int64, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	w := &receiveWrites{file: file, size: size, info: info, contents: new(receiveContents)}
	w.ready = sync.NewCond(&w.mu)
	if info.Size() != size {
		return nil, nil, w.changedError()
	}
	w.sparse = existingSize == 0 && size != 0 && supportsReceiveHoles(file)
	inspect := func(offset int64, block []byte) error {
		w.contents.record(offset, block)
		return nil
	}
	if prior != nil {
		w.contents = prior
		inspect = func(offset int64, block []byte) error {
			if !prior.matchesBlock(offset, block) {
				return w.changedError()
			}
			return nil
		}
	}
	missing := []int64{}
	if scanMissing {
		missing, err = utils.InspectMissingChunksFile(file, size, receiveBlockSize, inspect)
		if err != nil {
			return nil, nil, err
		}
	} else {
		// Truncate adds zeros, so only bytes that predate the truncate need reading.
		var buffer [receiveBlockSize]byte
		for offset := int64(0); offset < min(existingSize, size); {
			block := buffer[:min(receiveBlockSize, size-offset)]
			if _, err := file.ReadAt(block, offset); err != nil {
				return nil, nil, err
			}
			if err := inspect(offset, block); err != nil {
				return nil, nil, err
			}
			offset += int64(len(block))
		}
	}
	if err := w.checkVersion(); err != nil {
		return nil, nil, err
	}
	return w, missing, nil
}

func (w *receiveWrites) changedError() error {
	return fmt.Errorf("%w: %q", errReceiveDestinationChanged, w.file.Name())
}

func (w *receiveWrites) checkVersion() error {
	info, err := w.file.Stat()
	if err == nil && !sameVersion(w.info, info) {
		return w.changedError()
	}
	return err
}

func (w *receiveWrites) WriteAt(data []byte, position int64) (int, error) {
	invalid := position < 0 || position > w.size || int64(len(data)) > w.size-position
	if invalid || len(data) == 0 {
		w.mu.Lock()
		defer w.mu.Unlock()
		for !invalid && len(w.active) != 0 && !w.closed && w.writeErr == nil {
			w.ready.Wait()
		}
		if w.closed {
			return 0, os.ErrClosed
		}
		if w.writeErr != nil {
			return 0, w.writeErr
		}
		if invalid {
			return 0, os.ErrInvalid
		}
		w.writeErr = w.checkVersion()
		return 0, w.writeErr
	}
	end := position + int64(len(data))
	rangeToWrite := receiveWriteRange{first: position / receiveBlockSize, last: (end - 1) / receiveBlockSize}
	// An incoming chunk spans at most two blocks. Keep larger writes valid too.
	var localDigests [2]uint64
	blockCount := int(rangeToWrite.last - rangeToWrite.first + 1)
	digests := localDigests[:min(blockCount, len(localDigests))]
	if blockCount > len(digests) {
		digests = make([]uint64, blockCount)
	}
	if err := w.beginWrite(rangeToWrite, digests); err != nil {
		return 0, err
	}
	n, err := w.writeAt(data, position, rangeToWrite.first, digests)
	return n, w.endWrite(rangeToWrite, digests, err)
}

func (w *receiveWrites) beginWrite(blocks receiveWriteRange, digests []uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for {
		if w.closed {
			return os.ErrClosed
		}
		if w.writeErr != nil {
			return w.writeErr
		}
		if !slices.ContainsFunc(w.active, func(active receiveWriteRange) bool {
			return blocks.first <= active.last && active.first <= blocks.last
		}) {
			break
		}
		w.ready.Wait()
	}
	for i := range digests {
		digests[i] = w.contents.digest(blocks.first + int64(i))
	}
	w.active = append(w.active, blocks)
	return nil
}

func (w *receiveWrites) writeAt(data []byte, position, firstBlock int64, digests []uint64) (int, error) {
	var buffer *[receiveBlockSize]byte
	defer func() {
		if buffer != nil {
			receiveWriteBuffers.Put(buffer)
		}
	}()
	offset := position
	for i, digest := range digests {
		blockStart := (firstBlock + int64(i)) * receiveBlockSize
		blockSize := min(receiveBlockSize, w.size-blockStart)
		start := offset - blockStart
		part := data[offset-position:]
		part = part[:min(int64(len(part)), blockSize-start)]
		completeBlock := start == 0 && int64(len(part)) == blockSize
		verifiedHole := len(part) == receiveBlockSize && digest == 0 && w.sparse && w.blockIsHole(blockStart, blockStart+blockSize)
		expected := part
		if !verifiedHole {
			if buffer == nil {
				buffer = receiveWriteBuffers.Get().(*[receiveBlockSize]byte)
			}
			block := buffer[:blockSize]
			if _, err := w.file.ReadAt(block, blockStart); err != nil {
				if errors.Is(err, io.EOF) {
					return 0, w.changedError()
				}
				return 0, err
			}
			if digest != receiveBlockHash(block) {
				return 0, w.changedError()
			}
			if !completeBlock {
				copy(block[start:], part)
				expected = block
			}
		}
		digests[i] = receiveBlockHash(expected)
		offset += int64(len(part))
	}
	w.mu.Lock()
	if w.writeErr == nil && !w.writing {
		w.writeErr = w.checkVersion()
		w.writing = true
	}
	err := w.writeErr
	w.mu.Unlock()
	if err != nil {
		return 0, err
	}
	return w.file.WriteAt(data, position)
}

func (w *receiveWrites) endWrite(blocks receiveWriteRange, digests []uint64, err error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.writeErr == nil {
		w.writeErr = err
	}
	if w.writeErr == nil {
		for i, digest := range digests {
			w.contents.setDigest(blocks.first+int64(i), digest)
		}
	}
	index := slices.Index(w.active, blocks)
	last := len(w.active) - 1
	w.active[index] = w.active[last]
	w.active = w.active[:last]
	if len(w.active) == 0 && w.writeErr == nil {
		w.writing = false
		info, err := w.file.Stat()
		if err == nil && info.Size() != w.size {
			err = w.changedError()
		}
		if err == nil {
			w.info = info
		}
		w.writeErr = err
	}
	w.ready.Broadcast()
	return w.writeErr
}

func (w *receiveWrites) close(ctx context.Context, verifyContents bool) (os.FileInfo, *receiveContents, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, nil, os.ErrClosed
	}
	w.closed = true
	w.ready.Broadcast()
	for len(w.active) != 0 {
		w.ready.Wait()
	}
	if w.writeErr == nil {
		w.writeErr = ctx.Err()
	}
	if w.writeErr == nil {
		w.writeErr = w.checkVersion()
	}
	if verifyContents && w.writeErr == nil {
		// A disconnected --stdout transfer will delete its staging file before
		// the next offer has a chance to check the saved contents.
		matches, err := w.contents.matches(ctx, w.file, w.size)
		switch {
		case err != nil:
			w.writeErr = err
		case !matches:
			w.writeErr = w.changedError()
		default:
			w.writeErr = w.checkVersion()
		}
	}
	if w.writeErr != nil {
		w.contents = nil
		return nil, nil, w.file.Close()
	}
	contents := w.contents
	w.contents = nil
	return w.info, contents, w.file.Close()
}

func sameVersion(a, b os.FileInfo) bool {
	return a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}
