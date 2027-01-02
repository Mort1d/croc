//go:build !darwin

package croc

import "os"

func supportsReceiveHoles(*os.File) bool { return false }

func (*receiveWrites) blockIsHole(start, end int64) bool { return false }
