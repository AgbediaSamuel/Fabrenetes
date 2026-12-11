package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"fabrenetes/internal/api"
)

type packageStore struct {
	mu      sync.Mutex
	imageMu sync.Mutex
	images  map[string]string
	baseURL string
	dir     string
	client  *http.Client
}

type preparation struct {
	directory string
	image     string
	err       error
}

func retryableDownload(err error) bool {
	var responseErr *responseError
	if errors.As(err, &responseErr) {
		return responseErr.retryable()
	}
	var requestErr *url.Error
	var connectionErr *net.OpError
	return errors.As(err, &requestErr) || errors.As(err, &connectionErr) || errors.Is(err, io.ErrUnexpectedEOF)
}

func (s *packageStore) prepare(ctx context.Context, id string) (string, error) {
	source, err := s.fetch(ctx, id)
	if err != nil {
		return "", err
	}
	instances := filepath.Join(s.dir, "instances")
	err = os.MkdirAll(instances, 0700)
	if err != nil {
		return "", err
	}
	directory, err := os.MkdirTemp(instances, "instance-")
	if err != nil {
		return "", err
	}
	err = copyPackage(ctx, source, directory)
	if err != nil {
		os.RemoveAll(directory)
		return "", err
	}
	return directory, nil
}

func (s *packageStore) fetch(ctx context.Context, id string) (string, error) {
	digest, err := hex.DecodeString(id)
	if err != nil || len(digest) != sha256.Size || strings.ToLower(id) != id {
		return "", fmt.Errorf("invalid package ID %q", id)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	err = ctx.Err()
	if err != nil {
		return "", err
	}
	directory := filepath.Join(s.dir, "packages")
	err = os.MkdirAll(directory, 0700)
	if err != nil {
		return "", err
	}
	cache := filepath.Join(directory, id)
	_, err = os.Stat(cache)
	if err == nil {
		return cache, nil
	}
	if !os.IsNotExist(err) {
		return "", err
	}

	endpoint := s.baseURL + "/packages/" + id
	response, err := s.get(ctx, endpoint)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(data)
	if hex.EncodeToString(hash[:]) != id {
		return "", errors.New("downloaded manifest does not match its checksum")
	}
	var entries []api.PackageEntry
	err = json.Unmarshal(data, &entries)
	if err != nil {
		return "", err
	}
	staging, err := os.MkdirTemp(directory, "download-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(staging)
	for _, entry := range entries {
		if !api.ValidPackagePath(entry.Path) {
			return "", fmt.Errorf("unsupported package path %q", entry.Path)
		}
		target := filepath.Join(staging, filepath.FromSlash(entry.Path))
		if entry.Directory {
			err = os.MkdirAll(target, 0700)
		} else {
			path := url.URL{Path: entry.Path}
			err = s.downloadFile(ctx, endpoint+"/files/"+path.EscapedPath(), target, entry)
		}
		if err != nil {
			return "", fmt.Errorf("prepare %q: %w", entry.Path, err)
		}
	}
	err = os.Rename(staging, cache)
	if err != nil {
		return "", err
	}
	return cache, nil
}

func (s *packageStore) get(ctx context.Context, endpoint string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	response, err := s.client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("download package: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		response.Body.Close()
		return nil, &responseError{code: response.StatusCode, message: "package download failed"}
	}
	return response, nil
}

func (s *packageStore) downloadFile(ctx context.Context, endpoint, target string, entry api.PackageEntry) error {
	response, err := s.get(ctx, endpoint)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	mode := os.FileMode(0600)
	if entry.Executable {
		mode = 0700
	}
	hash := sha256.New()
	err = writePackageFile(ctx, target, io.TeeReader(response.Body, hash), mode)
	if err != nil {
		return err
	}
	if hex.EncodeToString(hash.Sum(nil)) != entry.SHA256 {
		return errors.New("downloaded file does not match its checksum")
	}
	return nil
}

func copyPackage(ctx context.Context, source, directory string) error {
	root := os.DirFS(source)
	return fs.WalkDir(root, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		err = ctx.Err()
		if err != nil {
			return err
		}
		target := filepath.Join(directory, filepath.FromSlash(path))
		if entry.IsDir() {
			return os.MkdirAll(target, 0700)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		file, err := root.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()
		return writePackageFile(ctx, target, file, info.Mode().Perm())
	})
}

func writePackageFile(ctx context.Context, target string, source io.Reader, mode os.FileMode) error {
	err := os.MkdirAll(filepath.Dir(target), 0700)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	_, err = io.Copy(file, packageReader{ctx: ctx, reader: source})
	closeErr := file.Close()
	if err != nil {
		return err
	}
	return closeErr
}

type packageReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r packageReader) Read(data []byte) (int, error) {
	err := r.ctx.Err()
	if err != nil {
		return 0, err
	}
	return r.reader.Read(data)
}
