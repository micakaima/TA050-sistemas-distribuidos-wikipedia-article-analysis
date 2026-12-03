package image_downloader

import (
	"errors"
	"fmt"
)

const (
	ExternalAPIError       string = "External API error: %s"
	InternalErrorPrefix    string = "Internal error: "
	Error404Error          string = "Status Not Found (Error 404)"
	FailedAllAttemptsError string = "Failed all attempts for download"
	MissingImageURLError   string = "Missing Image URL Error"
	RateLimitedError       string = "Rate limited, max wait exceeded"
)

var (
	ErrInterrupted = errors.New("download interrupted by shutdown")
	ErrNotFound    = fmt.Errorf(ExternalAPIError, Error404Error)
	ErrRateLimited = fmt.Errorf(ExternalAPIError, RateLimitedError)
)
