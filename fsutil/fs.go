package fsutil

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// DirLock 表示数据库目录上的独占劝告锁，防止多实例并发写入同一数据目录。
type DirLock struct {
	file *os.File
	path string
}

// LockDir 在 dir 内创建并获取 flock.lock 的非阻塞独占文件锁。
func LockDir(dir string) (*DirLock, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create lock dir %q: %w", dir, err)
	}
	lockPath := filepath.Join(dir, "flock.lock")
	file, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("open lock file %q: %w", lockPath, err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("acquire lock on %q: %w", lockPath, err)
	}
	return &DirLock{file: file, path: lockPath}, nil
}

// Unlock 释放目录文件锁并关闭底层文件句柄。
func (lock *DirLock) Unlock() error {
	if lock == nil || lock.file == nil {
		return nil
	}
	unlockErr := syscall.Flock(int(lock.file.Fd()), syscall.LOCK_UN)
	closeErr := lock.file.Close()
	lock.file = nil
	return errors.Join(unlockErr, closeErr)
}

// MkdirAllFailIfExist 创建目标目录；若目录已存在则直接报错，保证新 part 目录名唯一。
func MkdirAllFailIfExist(path string) error {
	parent := filepath.Dir(path)
	if err := os.MkdirAll(parent, 0755); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0755); err != nil {
		return err
	}
	return SyncPath(parent)
}

// SyncPath 将目录或文件的元数据与内容刷盘，确保重命名等操作持久化。
func SyncPath(path string) error {
	handle, err := os.Open(path)
	if err != nil {
		return err
	}
	defer handle.Close()
	if err := handle.Sync(); err != nil && !errors.Is(err, syscall.EINVAL) {
		return err
	}
	return nil
}

// WriteFileAtomically 通过“临时文件写入 + fsync + rename + 父目录同步”保证元数据文件更新的原子性。
func WriteFileAtomically(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	tmpFile, err := os.CreateTemp(dir, filepath.Base(path)+".tmp.*")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := writeAll(tmpFile, data); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Chmod(0644); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return SyncPath(dir)
}

func writeAll(file *os.File, data []byte) error {
	written := 0
	for written < len(data) {
		count, err := file.Write(data[written:])
		written += count
		if err != nil {
			return err
		}
	}
	return nil
}

// IsPathExist 判断指定路径是否存在。
func IsPathExist(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// RemoveDirAtomically 先将待删除目录原子重命名为临时目录，再异步清理内部文件，避免崩溃后留下半截 part。
func RemoveDirAtomically(dir string) error {
	if !IsPathExist(dir) {
		return nil
	}
	parent := filepath.Dir(dir)
	trashDir, err := os.MkdirTemp(parent, filepath.Base(dir)+".trash.*")
	if err != nil {
		return os.RemoveAll(dir)
	}
	_ = os.RemoveAll(trashDir)
	if err := os.Rename(dir, trashDir); err != nil {
		return os.RemoveAll(dir)
	}
	_ = SyncPath(parent)
	return os.RemoveAll(trashDir)
}
