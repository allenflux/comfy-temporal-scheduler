package internals3

import (
	"comfy-temporal-scheduler/internal/config"
	"context"
	"errors"
	"fmt"
	"log"
	"mime"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type Uploader struct {
	cfg             config.InternalS3Config
	mu              sync.RWMutex
	client          *s3.Client
	lastHealthCheck time.Time
}

func NewUploader(cfg config.InternalS3Config) (*Uploader, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("s3 endpoint is required")
	}
	if strings.TrimSpace(cfg.AccessKey) == "" {
		return nil, errors.New("s3 access key is required")
	}
	if strings.TrimSpace(cfg.SecretKey) == "" {
		return nil, errors.New("s3 secret key is required")
	}
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, errors.New("s3 bucket is required")
	}
	if cfg.HealthCheckEvery <= 0 {
		cfg.HealthCheckEvery = 5 * time.Minute
	}

	u := &Uploader{cfg: cfg}
	if _, err := u.getClient(context.Background()); err != nil {
		return nil, err
	}
	return u, nil
}

func (u *Uploader) UploadFile(ctx context.Context, key string, localPath string, contentType string) (string, error) {
	if strings.TrimSpace(key) == "" {
		return "", errors.New("s3 key is required")
	}
	if strings.TrimSpace(localPath) == "" {
		return "", errors.New("localPath is required")
	}

	client, err := u.getClient(ctx)
	if err != nil {
		return "", err
	}

	if err := u.ensureBucketWithRetry(ctx, client, u.cfg.Bucket); err != nil {
		return "", err
	}

	if contentType == "" {
		contentType = mime.TypeByExtension(strings.ToLower(filepath.Ext(localPath)))
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	f, err := os.Open(localPath)
	if err != nil {
		return "", fmt.Errorf("open local file failed: %w", err)
	}
	defer func(f *os.File) {
		err := f.Close()
		if err != nil {
			log.Printf("failed to close file: %s\n", err)
		}
	}(f)

	var lastErr error
	for i := 0; i < 3; i++ {
		_, err = client.PutObject(ctx, &s3.PutObjectInput{
			Bucket:      aws.String(u.cfg.Bucket),
			Key:         aws.String(key),
			Body:        f,
			ContentType: aws.String(contentType),
		})
		if err == nil {
			return u.buildObjectURL(key), nil
		}

		lastErr = err
		log.Printf("s3 put object retry=%d bucket=%s key=%s err=%v", i+1, u.cfg.Bucket, key, err)

		// 文件指针重置
		if _, seekErr := f.Seek(0, 0); seekErr != nil {
			return "", fmt.Errorf("reset file reader failed after put error: %w", seekErr)
		}

		time.Sleep(time.Duration(1<<i) * time.Second)
	}

	return "", fmt.Errorf("put object failed after retries: %w", lastErr)
}

func (u *Uploader) getClient(ctx context.Context) (*s3.Client, error) {
	u.mu.RLock()
	c := u.client
	lastCheck := u.lastHealthCheck
	u.mu.RUnlock()

	if c != nil && time.Since(lastCheck) < u.cfg.HealthCheckEvery {
		return c, nil
	}

	u.mu.Lock()
	defer u.mu.Unlock()

	// 双检，避免重复重建
	if u.client != nil && time.Since(u.lastHealthCheck) < u.cfg.HealthCheckEvery {
		return u.client, nil
	}

	if u.client == nil {
		client, err := u.newClient(ctx)
		if err != nil {
			return nil, err
		}
		u.client = client
		u.lastHealthCheck = time.Now()
		log.Printf("internal s3 client initialized endpoint=%s", u.cfg.Endpoint)
		return u.client, nil
	}

	if err := u.healthCheck(ctx, u.client); err != nil {
		log.Printf("internal s3 health check failed, recreating client: %v", err)
		client, createErr := u.newClient(ctx)
		if createErr != nil {
			return nil, createErr
		}
		u.client = client
	}
	u.lastHealthCheck = time.Now()
	return u.client, nil
}

func (u *Uploader) newClient(ctx context.Context) (*s3.Client, error) {
	creds := credentials.NewStaticCredentialsProvider(u.cfg.AccessKey, u.cfg.SecretKey, "")

	awsCfg, err := awsconfig.LoadDefaultConfig(
		ctx,
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(creds),
	)
	if err != nil {
		return nil, fmt.Errorf("load aws config failed: %w", err)
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.UsePathStyle = true
		o.BaseEndpoint = aws.String(strings.TrimRight(u.cfg.Endpoint, "/"))
	})

	return client, nil
}

func (u *Uploader) healthCheck(ctx context.Context, client *s3.Client) error {
	// 用 HeadBucket，逻辑最贴你 Python 的 ensure / check bucket
	_, err := client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(u.cfg.Bucket),
	})
	return err
}

func (u *Uploader) ensureBucketWithRetry(ctx context.Context, client *s3.Client, bucket string) error {
	var lastErr error
	for i := 0; i < 2; i++ {
		err := u.ensureBucket(ctx, client, bucket)
		if err == nil {
			return nil
		}
		lastErr = err
		log.Printf("ensure bucket retry=%d bucket=%s err=%v", i+1, bucket, err)
		time.Sleep(time.Duration(1<<i) * time.Second)
	}
	return fmt.Errorf("ensure bucket failed: %w", lastErr)
}

func (u *Uploader) ensureBucket(ctx context.Context, client *s3.Client, bucket string) error {
	_, err := client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(bucket),
	})
	if err == nil {
		return nil
	}

	_, createErr := client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(bucket),
	})
	if createErr != nil {
		// 有些 S3 兼容存储在 bucket 已存在时也会报错，这里做一次兜底再 Head 一次
		_, headErr := client.HeadBucket(ctx, &s3.HeadBucketInput{
			Bucket: aws.String(bucket),
		})
		if headErr == nil {
			return nil
		}
		return fmt.Errorf("create bucket failed: %w", createErr)
	}

	log.Printf("s3 bucket created bucket=%s", bucket)
	return nil
}

func (u *Uploader) buildObjectURL(key string) string {
	key = strings.TrimLeft(key, "/")

	if strings.TrimSpace(u.cfg.PublicBaseURL) != "" {
		return strings.TrimRight(u.cfg.PublicBaseURL, "/") + "/" + key
	}

	// 如果没配 public base url，就按 endpoint/path-style 拼
	return strings.TrimRight(u.cfg.Endpoint, "/") + "/" + u.cfg.Bucket + "/" + key
}
