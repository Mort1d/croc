package croc

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

const receiveWriteWorkers = 4

func receiveWriteTestBlocks() [receiveWriteWorkers][]byte {
	var blocks [receiveWriteWorkers][]byte
	for worker := range blocks {
		blocks[worker] = bytes.Repeat([]byte{byte(worker + 1)}, receiveBlockSize)
	}
	return blocks
}

func writeReceiveTestBlocks(w io.WriterAt, size int64, blocks [receiveWriteWorkers][]byte) error {
	var workers sync.WaitGroup
	var writeErrors [receiveWriteWorkers]error
	for worker, block := range blocks {
		workers.Go(func() {
			for offset := int64(worker * receiveBlockSize); offset < size; offset += receiveWriteWorkers * receiveBlockSize {
				n, err := w.WriteAt(block, offset)
				if err == nil && n != len(block) {
					err = io.ErrShortWrite
				}
				if err != nil {
					writeErrors[worker] = fmt.Errorf("write at %d: %w", offset, err)
					return
				}
			}
		})
	}
	workers.Wait()
	return errors.Join(writeErrors[:]...)
}

func TestReceiveConcurrentWritesResume(t *testing.T) {
	t.Chdir(t.TempDir())
	const writtenSize = 512 * receiveBlockSize
	file := FileInfo{Name: "data", FolderRemote: ".", Size: writtenSize + receiveBlockSize, Mode: 0o644}
	client := renameTestClient(t, defaultHashAlgorithm)
	client.Options.Rename = false
	asked := answerOverwrite(t, "n")
	offerAgain(t, client, 0, file)
	blocks := receiveWriteTestBlocks()
	if err := writeReceiveTestBlocks(client.receiveWrites, writtenSize, blocks); err != nil {
		t.Fatal(err)
	}

	offerAgain(t, client, 1, file)
	if *asked != 0 || !client.lifecycleSnapshot().RecipientRequested {
		t.Fatalf("partial file was not resumed, asked %d times", *asked)
	}
	missing := []int64{receiveBlockSize, writtenSize, 1}
	if !slices.Equal(client.CurrentFileChunkRanges, missing) {
		t.Fatalf("requested chunk ranges = %v, want %v", client.CurrentFileChunkRanges, missing)
	}
	got, err := os.ReadFile(file.Name)
	if err != nil || int64(len(got)) != file.Size {
		t.Fatalf("read %d bytes, want %d, err %v", len(got), file.Size, err)
	}
	for offset := 0; offset < writtenSize; offset += receiveBlockSize {
		want := blocks[(offset/receiveBlockSize)%len(blocks)]
		if !bytes.Equal(got[offset:offset+receiveBlockSize], want) {
			t.Fatalf("unexpected contents at offset %d", offset)
		}
	}
	if !bytes.Equal(got[writtenSize:], make([]byte, receiveBlockSize)) {
		t.Fatal("the unwritten final block changed")
	}
}

func TestReceiveConcurrentWritesToSameBlock(t *testing.T) {
	const (
		blockCount = 16
		halfBlock  = receiveBlockSize / 2
		size       = blockCount * receiveBlockSize
	)
	file, err := os.CreateTemp(t.TempDir(), "receive-*.bin")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := file.Truncate(size); err != nil {
		t.Fatal(err)
	}
	writer, _, err := trackReceiveWrites(file, 0, size, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	halves := [][]byte{bytes.Repeat([]byte("a"), halfBlock), bytes.Repeat([]byte("b"), halfBlock)}
	for offset := int64(0); offset < size; offset += receiveBlockSize {
		var workers sync.WaitGroup
		start := make(chan struct{})
		for i, data := range halves {
			position := offset + int64(i*halfBlock)
			workers.Go(func() {
				<-start
				if n, err := writer.WriteAt(data, position); err != nil || n != len(data) {
					t.Errorf("write at %d: wrote %d bytes, want %d, err %v", position, n, len(data), err)
				}
			})
		}
		close(start)
		workers.Wait()
	}
	info, contents, err := writer.close(t.Context(), true)
	if err != nil || info == nil || contents == nil {
		t.Fatalf("could not verify the written file on close: %v", err)
	}
	want := bytes.Repeat(slices.Concat(halves...), blockCount)
	if got, err := os.ReadFile(file.Name()); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("written file differs from the two halves of each block: read %d bytes, err %v", len(got), err)
	}
}

func BenchmarkReceiveWriteTracking(b *testing.B) {
	const size = 128 << 20
	blocks := receiveWriteTestBlocks()
	for _, variant := range []struct {
		name    string
		tracked bool
	}{
		{name: "plain"},
		{name: "tracked", tracked: true},
	} {
		b.Run(variant.name, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "receive.bin")
			b.SetBytes(size)
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				file, err := os.Create(path)
				if err != nil {
					b.Fatal(err)
				}
				if err := file.Truncate(size); err != nil {
					b.Fatal(errors.Join(err, file.Close()))
				}
				var writer io.WriterAt = file
				if variant.tracked {
					writer, _, err = trackReceiveWrites(file, 0, size, false, nil)
					if err != nil {
						b.Fatal(errors.Join(err, file.Close()))
					}
				}
				b.StartTimer()
				err = writeReceiveTestBlocks(writer, size, blocks)
				b.StopTimer()
				if err := errors.Join(err, file.Close()); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}
