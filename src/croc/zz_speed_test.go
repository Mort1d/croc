package croc

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"
)

// Writes 128 MiB in 32 KiB chunks from four workers, three times per variant.
func TestZZSpeed(t *testing.T) {
	const chunk, chunks, workers = 32 << 10, 4 << 10, 4
	run := func(kind string) time.Duration {
		f, err := os.Create(t.TempDir() + "/f")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err = f.Truncate(chunk * chunks); err != nil {
			t.Fatal(err)
		}
		w := trackReceiveWrites(f)
		var group sync.WaitGroup
		start := time.Now()
		for worker := range workers {
			group.Go(func() {
				data := make([]byte, chunk)
				data[0] = 1
				for i := worker; i < chunks; i += workers {
					pos := int64(i) * chunk
					var err error
					if kind == "tracked" {
						_, err = w.WriteAt(data, pos)
					} else {
						_, err = f.WriteAt(data, pos)
						if kind == "stat per chunk" {
							_, _ = f.Stat()
						}
					}
					if err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		group.Wait()
		return time.Since(start)
	}
	kinds := []string{"plain", "tracked", "stat per chunk"}
	times := map[string][]time.Duration{}
	for range 3 {
		for _, kind := range kinds {
			times[kind] = append(times[kind], run(kind))
		}
	}
	for _, kind := range kinds {
		slices.Sort(times[kind])
		fmt.Printf("SPEED %-15s min %v median %v\n", kind, times[kind][0].Round(time.Millisecond), times[kind][1].Round(time.Millisecond))
	}
	// The bookkeeping alone, without the disk.
	f, _ := os.Create(t.TempDir() + "/g")
	defer f.Close()
	one := []byte{1}
	for _, kind := range kinds {
		w := trackReceiveWrites(f)
		start := time.Now()
		for range 20000 {
			if kind == "tracked" {
				_, _ = w.WriteAt(one, 0)
			} else {
				_, _ = f.WriteAt(one, 0)
				if kind == "stat per chunk" {
					_, _ = f.Stat()
				}
			}
		}
		fmt.Printf("SPEED one-byte write, %-15s %v each\n", kind, time.Since(start)/20000)
	}
}
