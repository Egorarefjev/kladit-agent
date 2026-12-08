package inteldrm

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"unsafe"
)

// MemoryKind never infers VRAM from host RAM. The DRM query must succeed before
// distinguishing shared from dedicated memory. Failed queries stay unknown.
type Memory struct {
	Kind        string
	Total, Used *uint64
}

func unknownMemory() Memory { return Memory{Kind: "unknown"} }

// ReadMemory uses only the bounded read-only DRM memory-region query. It does
// not grant the caller new device access. i915 free-space accounting needs
// CAP_PERFMON/CAP_SYS_ADMIN, so used bytes are deliberately unavailable there.
func ReadMemory(path, driver string) Memory {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return unknownMemory()
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	var stat syscall.Stat_t
	minor, minorErr := strconv.ParseUint(strings.TrimPrefix(filepath.Base(path), "renderD"), 10, 32)
	if !renderName.MatchString(filepath.Base(path)) || minorErr != nil || minor < 128 || syscall.Fstat(fd, &stat) != nil || stat.Mode&syscall.S_IFMT != syscall.S_IFCHR || stat.Uid != 0 || stat.Nlink != 1 || major(uint64(stat.Rdev)) != 226 || (uint64(stat.Rdev)&0xff|uint64(stat.Rdev)>>12&0xffffff00) != minor {
		return unknownMemory()
	}
	var pinned runtime.Pinner
	defer pinned.Unpin()
	var data []byte
	if driver == "xe" {
		q := struct {
			Extensions  uint64
			Query, Size uint32
			Data        uint64
			Reserved    [2]uint64
		}{Query: 1}
		if ioctl(fd, 0xc0286440, unsafe.Pointer(&q)) != nil || q.Size < 8 || q.Size > 16384 {
			return unknownMemory()
		}
		data = make([]byte, q.Size)
		pinned.Pin(&data[0])
		q.Data = uint64(uintptr(unsafe.Pointer(&data[0])))
		if ioctl(fd, 0xc0286440, unsafe.Pointer(&q)) != nil || int(q.Size) != len(data) {
			return unknownMemory()
		}
		runtime.KeepAlive(data)
	} else if driver == "i915" {
		item := struct {
			ID     uint64
			Length int32
			Flags  uint32
			Data   uint64
		}{ID: 4}
		pinned.Pin(&item)
		q := struct {
			Count, Flags uint32
			Items        uint64
		}{Count: 1, Items: uint64(uintptr(unsafe.Pointer(&item)))}
		if ioctl(fd, 0xc0106479, unsafe.Pointer(&q)) != nil || item.Length < 16 || item.Length > 16384 {
			return unknownMemory()
		}
		data = make([]byte, item.Length)
		pinned.Pin(&data[0])
		item.Data = uint64(uintptr(unsafe.Pointer(&data[0])))
		if ioctl(fd, 0xc0106479, unsafe.Pointer(&q)) != nil || int(item.Length) != len(data) {
			return unknownMemory()
		}
		runtime.KeepAlive(item)
		runtime.KeepAlive(data)
	} else {
		return unknownMemory()
	}
	return parseMemory(data, driver)
}

func major(rdev uint64) uint64 { return rdev>>8&0xfff | rdev>>32&0xfffff000 }

func ioctl(fd int, request uintptr, p unsafe.Pointer) error {
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), request, uintptr(p))
	if errno != 0 {
		return fmt.Errorf("DRM query unavailable")
	}
	return nil
}

func parseMemory(data []byte, driver string) Memory {
	header := 8
	if driver == "i915" {
		header = 16
	} else if driver != "xe" {
		return unknownMemory()
	}
	if len(data) < header {
		return unknownMemory()
	}
	n := int(binary.NativeEndian.Uint32(data))
	if n < 1 || n > 128 || len(data) != header+n*88 {
		return unknownMemory()
	}
	var total, used uint64
	seen := map[uint32]bool{}
	for i := 0; i < n; i++ {
		r := data[header+i*88 : header+(i+1)*88]
		id := binary.NativeEndian.Uint32(r)
		if seen[id] {
			return unknownMemory()
		}
		seen[id] = true
		class := binary.NativeEndian.Uint16(r)
		if class > 1 {
			return unknownMemory()
		}
		if class != 1 {
			continue
		}
		t, u := binary.NativeEndian.Uint64(r[8:]), binary.NativeEndian.Uint64(r[16:])
		if t == 0 || t > (1<<53-1)-total || u > t {
			return unknownMemory()
		}
		total += t
		if driver == "xe" {
			used += u
		}
	}
	if total == 0 {
		return Memory{Kind: "shared"}
	}
	m := Memory{Kind: "dedicated", Total: &total}
	if driver == "xe" {
		m.Used = &used
	}
	return m
}
