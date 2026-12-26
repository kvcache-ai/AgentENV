package main

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"agentenv/guest/windows-envd/internal/proto/filesystem"
	"agentenv/guest/windows-envd/internal/proto/filesystem/filesystemconnect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fileService struct {
	filesystemconnect.UnimplementedFilesystemHandler
	agent *agent
}

func (a *agent) localPath(path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(a.workspace, path)
}

func (a *agent) fileEntry(path string, info fs.FileInfo) *filesystem.EntryInfo {
	kind := filesystem.FileType_FILE_TYPE_FILE
	switch {
	case info.Mode()&os.ModeSymlink != 0:
		kind = filesystem.FileType_FILE_TYPE_SYMLINK
	case info.IsDir():
		kind = filesystem.FileType_FILE_TYPE_DIRECTORY
	case !info.Mode().IsRegular():
		kind = filesystem.FileType_FILE_TYPE_UNSPECIFIED
	}
	entry := &filesystem.EntryInfo{
		Path: path, Name: info.Name(), Type: kind, Size: info.Size(), Mode: uint32(info.Mode().Perm()),
		Permissions: info.Mode().String(), ModifiedTime: timestamppb.New(info.ModTime()),
	}
	if kind == filesystem.FileType_FILE_TYPE_SYMLINK {
		if target, err := os.Readlink(path); err == nil {
			entry.SymlinkTarget = &target
		}
	}
	return entry
}

func filesystemError(err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, fs.ErrPermission):
		return connect.NewError(connect.CodePermissionDenied, err)
	case errors.Is(err, fs.ErrInvalid):
		return connect.NewError(connect.CodeInvalidArgument, err)
	default:
		return connect.NewError(connect.CodeFailedPrecondition, err)
	}
}

func (s *fileService) Stat(_ context.Context, request *connect.Request[filesystem.StatRequest]) (*connect.Response[filesystem.StatResponse], error) {
	path := s.agent.localPath(request.Msg.Path)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, filesystemError(err)
	}
	return connect.NewResponse(&filesystem.StatResponse{Entry: s.agent.fileEntry(path, info)}), nil
}

func (s *fileService) MakeDir(_ context.Context, request *connect.Request[filesystem.MakeDirRequest]) (*connect.Response[filesystem.MakeDirResponse], error) {
	path := s.agent.localPath(request.Msg.Path)
	if err := os.MkdirAll(path, 0o755); err != nil {
		return nil, filesystemError(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, filesystemError(err)
	}
	return connect.NewResponse(&filesystem.MakeDirResponse{Entry: s.agent.fileEntry(path, info)}), nil
}

func (s *fileService) Move(_ context.Context, request *connect.Request[filesystem.MoveRequest]) (*connect.Response[filesystem.MoveResponse], error) {
	if request.Msg.Source == "" || request.Msg.Destination == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("source and destination paths are required"))
	}
	source := s.agent.localPath(request.Msg.Source)
	dest := s.agent.localPath(request.Msg.Destination)
	if err := os.Rename(source, dest); err != nil {
		return nil, filesystemError(err)
	}
	info, err := os.Lstat(dest)
	if err != nil {
		return nil, filesystemError(err)
	}
	return connect.NewResponse(&filesystem.MoveResponse{Entry: s.agent.fileEntry(dest, info)}), nil
}

func (s *fileService) Remove(_ context.Context, request *connect.Request[filesystem.RemoveRequest]) (*connect.Response[filesystem.RemoveResponse], error) {
	if strings.TrimSpace(request.Msg.Path) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("path is required"))
	}
	if err := os.RemoveAll(s.agent.localPath(request.Msg.Path)); err != nil {
		return nil, filesystemError(err)
	}
	return connect.NewResponse(&filesystem.RemoveResponse{}), nil
}

func (s *fileService) ListDir(ctx context.Context, request *connect.Request[filesystem.ListDirRequest]) (*connect.Response[filesystem.ListDirResponse], error) {
	root := s.agent.localPath(request.Msg.Path)
	depth := max(request.Msg.Depth, 1)
	result := &filesystem.ListDirResponse{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if path == root {
			if !entry.IsDir() {
				return fs.ErrInvalid
			}
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		result.Entries = append(result.Entries, s.agent.fileEntry(path, info))
		if entry.IsDir() && uint32(strings.Count(relative, string(os.PathSeparator))+1) >= depth {
			return filepath.SkipDir
		}
		return nil
	})
	if err != nil {
		return nil, filesystemError(err)
	}
	return connect.NewResponse(result), nil
}

func (a *agent) download(w http.ResponseWriter, r *http.Request) {
	path := a.localPath(r.URL.Query().Get("path"))
	file, err := os.Open(path)
	if err != nil {
		writeFileError(w, err)
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		writeFileError(w, err)
		return
	}
	if !info.Mode().IsRegular() {
		writeError(w, http.StatusBadRequest, "path must name a regular file")
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, info.Name(), info.ModTime(), file)
}

type uploadedFile struct {
	Name string `json:"name"`
	Path string `json:"path"`
	Type string `json:"type"`
}

func (a *agent) upload(w http.ResponseWriter, r *http.Request) {
	reader, err := r.MultipartReader()
	if err != nil {
		writeError(w, http.StatusBadRequest, "multipart file upload is required")
		return
	}
	explicit := r.URL.Query().Get("path")
	var entries []uploadedFile
	for {
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid multipart upload")
			return
		}
		name := part.FileName()
		if name == "" {
			part.Close()
			continue
		}
		path := a.localPath(name)
		if explicit != "" {
			path = a.localPath(explicit)
			if info, err := os.Stat(path); err == nil && info.IsDir() {
				path = filepath.Join(path, name)
			} else if len(entries) != 0 {
				part.Close()
				writeError(w, http.StatusBadRequest, "uploading multiple files requires a destination directory")
				return
			}
		}
		err = writeFile(path, part)
		part.Close()
		if err != nil {
			writeFileError(w, err)
			return
		}
		entries = append(entries, uploadedFile{Name: filepath.Base(path), Path: path, Type: "file"})
	}
	if len(entries) == 0 {
		writeError(w, http.StatusBadRequest, "no files were uploaded")
		return
	}
	writeJSON(w, entries)
}

func writeFile(path string, source io.Reader) error {
	parent := filepath.Dir(path)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(parent, ".agentenv-upload-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	_, copyErr := io.Copy(temp, source)
	closeErr := temp.Close()
	if err := errors.Join(copyErr, closeErr); err != nil {
		return err
	}
	return os.Rename(temp.Name(), path)
}

func writeFileError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, fs.ErrNotExist):
		status = http.StatusNotFound
	case errors.Is(err, fs.ErrPermission):
		status = http.StatusForbidden
	case errors.Is(err, fs.ErrInvalid):
		status = http.StatusBadRequest
	}
	writeError(w, status, err.Error())
}
