package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"

	"fabrenetes/internal/api"
)

func uploadPackage(ctx context.Context, address string, paths []string) (string, error) {
	endpoint, err := url.JoinPath(address, "packages")
	if err != nil {
		return "", err
	}
	reader, writer := io.Pipe()
	defer reader.Close()
	form := multipart.NewWriter(writer)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, reader)
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", form.FormDataContentType())
	go func() {
		err := writePackageFiles(ctx, form, paths)
		writer.CloseWithError(err)
	}()
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", err
	}
	var uploaded api.Package
	err = readCoordinatorResponse(response, &uploaded)
	if err != nil {
		return "", err
	}
	if uploaded.ID == "" {
		return "", errors.New("package upload returned no package ID")
	}
	return uploaded.ID, nil
}

func writePackageFiles(ctx context.Context, form *multipart.Writer, paths []string) error {
	for _, root := range paths {
		root = filepath.Clean(root)
		err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			name, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			if name == "." {
				if info.IsDir() {
					return nil
				}
				name = filepath.Base(path)
			}
			name = url.PathEscape(filepath.ToSlash(name))
			if info.IsDir() {
				_, err = form.CreateFormFile("directory", name)
				return err
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("cannot upload %s: select regular files or directories", path)
			}
			kind := "file"
			if info.Mode().Perm()&0111 != 0 {
				kind = "executable"
			}
			file, err := os.Open(path)
			if err != nil {
				return err
			}
			defer file.Close()
			part, err := form.CreateFormFile(kind, name)
			if err != nil {
				return err
			}
			_, err = io.Copy(part, file)
			return err
		})
		if err != nil {
			return err
		}
	}
	return form.Close()
}
