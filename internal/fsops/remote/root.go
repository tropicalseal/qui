// Copyright (c) 2025-2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package remote

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"sync"

	"github.com/pkg/sftp"

	"github.com/autobrr/qui/internal/fsops"
	"github.com/autobrr/qui/internal/sshpool"
	"github.com/autobrr/qui/pkg/hardlinktree"
)

const (
	rootDirMode  fs.FileMode = 0o775
	rootFileMode fs.FileMode = 0o664
)

var (
	_ fsops.RootOpener                 = (*Backend)(nil)
	_ fsops.RootLstaterWithoutIdentity = (*root)(nil)
)

func (b *Backend) OpenRoot(ctx context.Context, dir string) (fsops.Root, error) {
	client, err := b.client(ctx)
	if err != nil {
		return nil, err
	}
	dir = path.Clean(dir)
	if err := mkdirs(ctx, client, dir); err != nil {
		return nil, err
	}
	return &root{b: b, dir: dir}, nil
}

func mkdirs(ctx context.Context, client *sftp.Client, dir string) error {
	made, err := mkdirAll(ctx, client, dir)
	for _, d := range made {
		_ = awaitMutation(ctx, func() error { return client.Chmod(d, rootDirMode) })
	}
	return err
}

type root struct {
	b   *Backend
	dir string
}

func (r *root) open(ctx context.Context, op, name string) (*sftp.Client, string, error) {
	client, _, err := r.walk(ctx, op, false, name)
	if err != nil {
		return nil, "", err
	}
	return client, path.Join(r.dir, name), nil
}

func (r *root) look(ctx context.Context, op, name string) (*sftp.Client, string, os.FileInfo, error) {
	client, fi, err := r.walk(ctx, op, true, name)
	if err != nil {
		return nil, "", nil, err
	}
	return client, path.Join(r.dir, name), fi, nil
}

func (r *root) walk(ctx context.Context, op string, withFile bool, names ...string) (*sftp.Client, os.FileInfo, error) {
	for _, name := range names {
		if err := hardlinktree.ValidateRelativePath(fsops.SlashPaths, name); err != nil {
			return nil, nil, pathError(op, name, err)
		}
	}
	client, err := r.b.client(ctx)
	if err != nil {
		return nil, nil, err
	}
	var paths []string
	index := map[string]int{}
	chains := make([][]int, len(names))
	for i, name := range names {
		folder := r.dir
		for part := range strings.SplitSeq(path.Dir(name), "/") {
			if part == "." {
				break
			}
			folder = path.Join(folder, part)
			at, ok := index[folder]
			if !ok {
				at = len(paths)
				index[folder] = at
				paths = append(paths, folder)
			}
			chains[i] = append(chains[i], at)
		}
	}
	if withFile {
		paths = append(paths, path.Join(r.dir, names[0]))
	}
	infos, errs := lstatAll(ctx, client, paths)
	for _, chain := range chains {
		for _, at := range chain {
			if errors.Is(errs[at], fs.ErrNotExist) {
				break
			}
			if errs[at] != nil {
				return nil, nil, errs[at]
			}
			if !infos[at].IsDir() {
				return nil, nil, pathError(op, paths[at], errors.New("not a folder"))
			}
		}
	}
	if !withFile {
		return client, nil, nil
	}
	last := len(paths) - 1
	return client, infos[last], errs[last]
}

func lstatAll(ctx context.Context, client *sftp.Client, paths []string) ([]os.FileInfo, []error) {
	infos := make([]os.FileInfo, len(paths))
	errs := make([]error, len(paths))
	var wg sync.WaitGroup
	for i, p := range paths {
		wg.Go(func() { infos[i], errs[i] = lstat(ctx, client, p) })
	}
	wg.Wait()
	return infos, errs
}

func (r *root) Lstat(ctx context.Context, name string) (*fsops.LstatInfo, error) {
	info, err := r.LstatWithoutIdentity(ctx, name)
	if err != nil {
		return nil, err
	}
	r.b.setIdentity(ctx, info, false)
	return info, nil
}

func (r *root) LstatWithoutIdentity(ctx context.Context, name string) (*fsops.LstatInfo, error) {
	_, p, fi, err := r.look(ctx, "lstat", name)
	if err != nil {
		return nil, err
	}
	return &fsops.LstatInfo{FileInfo: fileInfo(fi, p)}, nil
}

func (r *root) Create(ctx context.Context, name string) (fsops.FileWriter, error) {
	client, p, err := r.open(ctx, "create", name)
	if err != nil {
		return nil, err
	}
	if err := mkdirs(ctx, client, path.Dir(p)); err != nil {
		return nil, err
	}
	f, err := client.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		if _, statErr := lstat(ctx, client, p); statErr == nil {
			return nil, pathError("create", p, fs.ErrExist)
		}
		return nil, requestError("create", p, err)
	}
	_ = f.Chmod(rootFileMode)
	return &file{f: f, client: client, path: p}, nil
}

func (r *root) OpenWrite(ctx context.Context, name string, offset int64) (fsops.FileWriter, error) {
	_, p, fi, err := r.look(ctx, "open", name)
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, pathError("open", p, errors.New("not a regular file"))
	}
	return r.b.open(ctx, p, os.O_WRONLY, offset)
}

func (r *root) RenameNoReplace(ctx context.Context, oldName, newName string) error {
	client, _, err := r.walk(ctx, "rename", false, oldName, newName)
	if err != nil {
		return err
	}
	oldPath, newPath := path.Join(r.dir, oldName), path.Join(r.dir, newName)
	if _, ok := client.HasExtension(sshpool.HardlinkExtension); ok {
		if err := awaitMutation(ctx, func() error { return client.Link(oldPath, newPath) }); err == nil {
			return unlink(ctx, client, oldPath, false)
		}
	}
	if _, err := lstat(ctx, client, newPath); err == nil {
		return pathError("rename", newPath, fs.ErrExist)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := awaitMutation(ctx, func() error { return client.Rename(oldPath, newPath) }); err != nil {
		if _, statErr := lstat(ctx, client, newPath); statErr == nil {
			return pathError("rename", newPath, fs.ErrExist)
		}
		return requestError("rename", newPath, err)
	}
	return nil
}

func (r *root) Link(ctx context.Context, oldName, newName string) error {
	client, _, err := r.walk(ctx, "link", false, oldName, newName)
	if err != nil {
		return err
	}
	oldPath, newPath := path.Join(r.dir, oldName), path.Join(r.dir, newName)
	if _, ok := client.HasExtension(sshpool.HardlinkExtension); !ok {
		return pathError("link", newPath, fmt.Errorf("%w: server does not advertise %s", fsops.ErrUnsupported, sshpool.HardlinkExtension))
	}
	if err := mkdirs(ctx, client, path.Dir(newPath)); err != nil {
		return err
	}
	if err := awaitMutation(ctx, func() error { return client.Link(oldPath, newPath) }); err != nil {
		if _, statErr := lstat(ctx, client, newPath); statErr == nil {
			return pathError("link", newPath, fs.ErrExist)
		}
		return requestError("link", newPath, err)
	}
	return nil
}

func (r *root) Remove(ctx context.Context, name string) error {
	client, p, fi, err := r.look(ctx, "remove", name)
	if err != nil {
		return err
	}
	return unlink(ctx, client, p, fi.IsDir())
}

func (r *root) Close() error { return nil }
