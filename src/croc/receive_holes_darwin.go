package croc

import (
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

func supportsReceiveHoles(file *os.File) bool {
	var fs unix.Statfs_t
	err := unix.Fstatfs(int(file.Fd()), &fs)
	runtime.KeepAlive(file)
	// Avoid an additional filesystem request on network mounts.
	return err == nil && fs.Flags&unix.MNT_LOCAL != 0 && unix.ByteSliceToString(fs.Fstypename[:]) == "apfs"
}

func (w *receiveWrites) blockIsHole(start, end int64) bool {
	// Transfer I/O uses explicit offsets, independently of this seek.
	nextData, err := w.file.Seek(start, unix.SEEK_DATA)
	if err == nil {
		return nextData >= end
	}
	if errors.Is(err, unix.ENXIO) {
		// ENXIO also covers a start beyond EOF, for example after truncation.
		info, err := w.file.Stat()
		return err == nil && info.Size() == w.size
	}
	return false
}
