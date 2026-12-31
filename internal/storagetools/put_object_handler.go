package storagetools

import (
	"context"
	"fmt"
	"io"
	"os"
	"path"

	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/compression"
	"github.com/wal-g/wal-g/internal/crypto"
	"github.com/wal-g/wal-g/utility"
)

func HandlePutObject(
	ctx context.Context,
	source io.Reader,
	dstPath string,
	uploader internal.Uploader,
	overwrite, encrypt, compress bool,
) error {
	dstPath = utility.SanitizePath(dstPath)
	objectPath := dstPath
	if compress && uploader.Compression() != nil {
		objectPath = utility.AddFileExtension(objectPath, uploader.Compression().FileExtension())
	}
	err := checkOverwrite(ctx, objectPath, uploader, overwrite)
	if err != nil {
		return fmt.Errorf("check file overwrite: %v", err)
	}

	storageFolderPath := utility.SanitizePath(path.Dir(dstPath))
	if storageFolderPath != "" && storageFolderPath != "." {
		uploader.ChangeDirectory(storageFolderPath)
	}

	fileName := utility.SanitizePath(path.Base(dstPath))
	err = uploadFile(ctx, fileName, source, uploader, encrypt, compress)
	if err != nil {
		return fmt.Errorf("upload: %v", err)
	}
	return nil
}

// checkOverwrite expects the path the object is stored at, including the compression extension.
func checkOverwrite(ctx context.Context, objectPath string, uploader internal.Uploader, overwrite bool) error {
	exists, err := uploader.Folder().Exists(ctx, objectPath)
	if err != nil {
		return fmt.Errorf("check object existence: %v", err)
	}
	if exists && !overwrite {
		return fmt.Errorf("object %s already exists. To overwrite it, add the -f flag", objectPath)
	}
	return nil
}

func OpenLocalFile(localPath string) (io.ReadCloser, error) {
	localFile, err := os.Open(localPath)
	if err != nil {
		return nil, fmt.Errorf("open the local file: %v", err)
	}

	fileInfo, err := localFile.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat() the local file: %v", err)
	}

	if fileInfo.IsDir() {
		return nil, fmt.Errorf("provided local path (%s) points to a directory, exiting", localPath)
	}

	return localFile, nil
}

func uploadFile(ctx context.Context, name string, content io.Reader, uploader internal.Uploader, encrypt, compress bool) error {
	var crypter crypto.Crypter
	if encrypt {
		crypter = internal.ConfigureCrypter()
	}

	var compressor compression.Compressor
	if compress && uploader.Compression() != nil {
		compressor = uploader.Compression()
		name = utility.AddFileExtension(name, uploader.Compression().FileExtension())
	}

	uploadContents := internal.CompressAndEncrypt(ctx, content, compressor, crypter)
	return uploader.Upload(ctx, name, uploadContents)
}
