package coordinator

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"

	"fabrenetes/internal/api"
)

func (s *Coordinator) ConfigurePackages(directory string) error {
	if directory == "" {
		cache, err := os.UserCacheDir()
		if err != nil {
			return err
		}
		directory = filepath.Join(cache, "fabrenetes", "packages")
	}
	err := os.MkdirAll(directory, 0700)
	if err != nil {
		return fmt.Errorf("create package directory: %w", err)
	}
	s.packageDir = directory
	return nil
}

func (s *Coordinator) uploadPackage(w http.ResponseWriter, r *http.Request) {
	if s.packageDir == "" {
		writeError(w, http.StatusServiceUnavailable, "package storage is not configured")
		return
	}
	reader, err := r.MultipartReader()
	if err != nil {
		writeError(w, http.StatusBadRequest, "send application files as multipart/form-data")
		return
	}
	staging, err := os.MkdirTemp(s.packageDir, ".upload-*")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not store application files")
		return
	}
	defer os.RemoveAll(staging)

	entries, err := readPackageFiles(reader, filepath.Join(staging, "files"))
	if err != nil {
		var pathError *os.PathError
		if errors.As(err, &pathError) && !errors.Is(err, os.ErrExist) && !errors.Is(err, syscall.ENOTDIR) {
			writeError(w, http.StatusInternalServerError, "could not store application files")
		} else {
			writeError(w, http.StatusBadRequest, "invalid application files: "+err.Error())
		}
		return
	}

	manifest, err := json.Marshal(entries)
	if err == nil {
		err = os.WriteFile(filepath.Join(staging, "manifest.json"), manifest, 0600)
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not save application file list")
		return
	}
	id := fmt.Sprintf("%x", sha256.Sum256(manifest))
	err = os.Rename(staging, filepath.Join(s.packageDir, id))
	if err != nil && !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, os.ErrExist) {
		writeError(w, http.StatusInternalServerError, "could not store application files")
		return
	}
	writeJSON(w, http.StatusCreated, api.Package{ID: id})
}

func readPackageFiles(reader *multipart.Reader, directory string) ([]api.PackageEntry, error) {
	var entries []api.PackageEntry
	seen := make(map[string]bool)
	for {
		part, err := reader.NextRawPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		disposition, fields, err := mime.ParseMediaType(part.Header.Get("Content-Disposition"))
		if err != nil || disposition != "form-data" {
			return nil, errors.New("each file needs a form field and filename")
		}
		path, err := url.PathUnescape(fields["filename"])
		if err != nil || !api.ValidPackagePath(path) {
			return nil, errors.New("invalid relative file path")
		}
		if seen[path] {
			return nil, fmt.Errorf("duplicate path %q", path)
		}
		seen[path] = true
		entry := api.PackageEntry{Path: path}
		target := filepath.Join(directory, filepath.FromSlash(path))
		switch fields["name"] {
		case "directory":
			entry.Directory = true
			size, err := io.Copy(io.Discard, io.LimitReader(part, 1))
			if err != nil {
				return nil, err
			}
			if size != 0 {
				return nil, errors.New("directory contains file data")
			}
			err = os.MkdirAll(target, 0700)
			if err != nil {
				return nil, err
			}
		case "executable", "file":
			entry.Executable = fields["name"] == "executable"
			entry.SHA256, err = storePackageFile(part, target)
			if err != nil {
				return nil, err
			}
		default:
			return nil, errors.New("expected a file, executable, or directory")
		}
		entries = append(entries, entry)
	}
	if len(entries) == 0 {
		return nil, errors.New("select at least one file or directory")
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	return entries, nil
}

func storePackageFile(source io.Reader, target string) (string, error) {
	err := os.MkdirAll(filepath.Dir(target), 0700)
	if err != nil {
		return "", err
	}
	file, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", err
	}
	digest := sha256.New()
	_, err = io.Copy(io.MultiWriter(file, digest), source)
	closeErr := file.Close()
	if err != nil {
		return "", err
	}
	if closeErr != nil {
		return "", closeErr
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func (s *Coordinator) downloadPackage(w http.ResponseWriter, r *http.Request) {
	file, err := s.packagePath(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusNotFound, "package does not exist")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	http.ServeFile(w, r, file)
}

func (s *Coordinator) downloadPackageFile(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	path := r.PathValue("path")
	if s.packageDir == "" || !validPackageID(id) || !api.ValidPackagePath(path) {
		writeError(w, http.StatusNotFound, "file does not exist")
		return
	}
	file, err := os.Open(filepath.Join(s.packageDir, id, "files", filepath.FromSlash(path)))
	if err != nil {
		writeError(w, http.StatusNotFound, "file does not exist")
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		writeError(w, http.StatusNotFound, "file does not exist")
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, info.Name(), info.ModTime(), file)
}

func validPackageID(id string) bool {
	digest, err := hex.DecodeString(id)
	return err == nil && len(digest) == sha256.Size && strings.ToLower(id) == id
}

func (s *Coordinator) packagePath(id string) (string, error) {
	if !validPackageID(id) || s.packageDir == "" {
		return "", errors.New("package does not exist")
	}
	path := filepath.Join(s.packageDir, id, "manifest.json")
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.New("package does not exist")
	}
	return path, nil
}

func (s *Coordinator) checkImageUpload(id string) error {
	manifest, err := s.packagePath(id)
	if err != nil {
		return err
	}
	files, err := os.ReadDir(filepath.Join(filepath.Dir(manifest), "files"))
	if err != nil {
		return err
	}
	if len(files) != 1 || !files[0].Type().IsRegular() {
		return errors.New("upload one saved container image file")
	}
	return nil
}
