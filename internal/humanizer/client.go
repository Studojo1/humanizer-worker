package humanizer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Client is an HTTP client for the humanizer service.
type Client struct {
	baseURL    string
	httpClient *http.Client
}

// NewClient creates a new humanizer service client.
func NewClient(baseURL string) *Client {
	if baseURL == "" {
		baseURL = "http://humanizer-svc:8000"
	}
	return &Client{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 2 * time.Hour, // Increased to 2 hours for massive files (100-500MB)
			Transport: &http.Transport{
				MaxIdleConns:          100,
				MaxIdleConnsPerHost:   10,
				IdleConnTimeout:       90 * time.Second,
				DisableKeepAlives:     false,
				DisableCompression:    false,
				ResponseHeaderTimeout: 30 * time.Second, // Reduced to 30s for initial POST request
				ExpectContinueTimeout: 1 * time.Second,
			},
		},
	}
}

// HumanizeRequest is the request payload for the humanizer service.
type HumanizeRequest struct {
	BlobURL string `json:"blob_url"`
	JobID   string `json:"job_id"`
}

// HumanizeResult contains the result of humanization.
type HumanizeResult struct {
	ResultBlobURL       string `json:"result_blob_url"`
	ParagraphsProcessed int    `json:"paragraphs_processed"`
	ParagraphsHumanized int    `json:"paragraphs_humanized"`
	ParagraphsReverted  int    `json:"paragraphs_reverted"`
}

// Humanize sends a blob URL to the humanizer service and returns the result blob URL.
// The service now returns 202 Accepted and processes asynchronously, so we poll for completion.
func (c *Client) Humanize(ctx context.Context, blobURL, jobID string) (resultBlobURL string, result *HumanizeResult, err error) {
	// Create JSON request
	reqBody := HumanizeRequest{
		BlobURL: blobURL,
		JobID:   jobID,
	}

	jsonData, err := json.Marshal(reqBody)
	if err != nil {
		return "", nil, fmt.Errorf("marshal request: %w", err)
	}

	// Create request with body that can be read multiple times
	// Use a short timeout context for the initial POST request (30 seconds)
	// The service should return 202 Accepted immediately
	postCtx, postCancel := context.WithTimeout(ctx, 30*time.Second)
	defer postCancel()

	reqBodyReader := bytes.NewReader(jsonData)
	req, err := http.NewRequestWithContext(postCtx, "POST", c.baseURL+"/humanize", reqBodyReader)
	if err != nil {
		return "", nil, fmt.Errorf("create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Length", fmt.Sprintf("%d", len(jsonData)))

	// Send request with retry on EOF errors
	var resp *http.Response
	var lastErr error
	maxRetries := 3
	for attempt := 0; attempt < maxRetries; attempt++ {
		// Recreate the request for each retry (body can only be read once)
		if attempt > 0 {
			// Recreate timeout context for retry
			postCtx, postCancel = context.WithTimeout(ctx, 30*time.Second)
			defer postCancel()
			reqBodyReader = bytes.NewReader(jsonData)
			req, err = http.NewRequestWithContext(postCtx, "POST", c.baseURL+"/humanize", reqBodyReader)
			if err != nil {
				return "", nil, fmt.Errorf("create request: %w", err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Length", fmt.Sprintf("%d", len(jsonData)))
		}
		
		resp, lastErr = c.httpClient.Do(req)
		if lastErr == nil {
			break // Success
		}
		
		// Check if it's an EOF error or connection error that we should retry
		errStr := lastErr.Error()
		isEOF := errStr == "EOF" || 
		         errStr == "unexpected EOF" || 
		         errStr == "connection reset by peer" || 
		         errStr == "broken pipe" ||
		         errStr == "Post \""+c.baseURL+"/humanize\": EOF" ||
		         errStr == "http: ContentLength=" ||
		         (len(errStr) >= 3 && errStr[len(errStr)-3:] == "EOF")
		
		// Also check for network errors that might be retryable
		isNetworkError := errStr == "connection refused" ||
		                  errStr == "no such host" ||
		                  errStr == "timeout" ||
		                  errStr == "context deadline exceeded"
		
		shouldRetry := (isEOF || isNetworkError) && attempt < maxRetries-1
		
		if !shouldRetry {
			// Not retryable or last attempt
			if ctx.Err() != nil {
				return "", nil, fmt.Errorf("request context error: %w (original: %v)", ctx.Err(), lastErr)
			}
			return "", nil, fmt.Errorf("send request: %w", lastErr)
		}
		
		// Wait before retry (exponential backoff: 2s, 4s, 8s)
		backoff := time.Duration(1<<uint(attempt+1)) * time.Second
		time.Sleep(backoff)
	}
	
	if resp == nil {
		if ctx.Err() != nil {
			return "", nil, fmt.Errorf("request context error: %w (original: %v)", ctx.Err(), lastErr)
		}
		return "", nil, fmt.Errorf("send request: %w", lastErr)
	}
	defer resp.Body.Close()

	// Handle 202 Accepted (async processing)
	if resp.StatusCode == http.StatusAccepted {
		// Poll for completion
		return c.pollForResult(ctx, jobID)
	}

	// Handle 200 OK (legacy synchronous response)
	if resp.StatusCode == http.StatusOK {
		var resultResp HumanizeResult
		if err := json.NewDecoder(resp.Body).Decode(&resultResp); err != nil {
			return "", nil, fmt.Errorf("decode response: %w", err)
		}
		return resultResp.ResultBlobURL, &resultResp, nil
	}

	// Error response
	body, _ := io.ReadAll(resp.Body)
	return "", nil, fmt.Errorf("humanizer service returned %d: %s", resp.StatusCode, string(body))
}

// pollForResult polls the progress endpoint until completion, then fetches the result.
func (c *Client) pollForResult(ctx context.Context, jobID string) (resultBlobURL string, result *HumanizeResult, err error) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	consecutiveErrors := 0
	maxConsecutiveErrors := 30 // Allow up to 60 seconds of errors before giving up

	for {
		select {
		case <-ctx.Done():
			return "", nil, fmt.Errorf("context cancelled while polling: %w", ctx.Err())
		case <-ticker.C:
			// Check progress
			progressURL := fmt.Sprintf("%s/humanize/%s/progress", c.baseURL, jobID)
			req, err := http.NewRequestWithContext(ctx, "GET", progressURL, nil)
			if err != nil {
				consecutiveErrors++
				if consecutiveErrors >= maxConsecutiveErrors {
					return "", nil, fmt.Errorf("too many errors creating progress request: %w", err)
				}
				continue
			}

			resp, err := c.httpClient.Do(req)
			if err != nil {
				consecutiveErrors++
				// Log error but continue polling (service might be restarting)
				if consecutiveErrors%10 == 0 {
					// Log every 10th error to avoid spam
				}
				if consecutiveErrors >= maxConsecutiveErrors {
					return "", nil, fmt.Errorf("too many errors fetching progress: %w", err)
				}
				continue
			}

			// Reset error counter on success
			consecutiveErrors = 0

			if resp.StatusCode == http.StatusOK {
				var progressData struct {
					Progress       int    `json:"progress"`
					Status         string `json:"status"`
					CurrentSection string `json:"current_section"`
				}
				if err := json.NewDecoder(resp.Body).Decode(&progressData); err == nil {
					resp.Body.Close()

					if progressData.Status == "completed" {
						// Fetch result
						return c.fetchResult(ctx, jobID)
					} else if progressData.Status == "failed" {
						// Try to get error from result endpoint
						resultURL := fmt.Sprintf("%s/humanize/%s/result", c.baseURL, jobID)
						resultReq, err := http.NewRequestWithContext(ctx, "GET", resultURL, nil)
						if err == nil {
							resultResp, err := c.httpClient.Do(resultReq)
							if err == nil && resultResp.StatusCode == http.StatusInternalServerError {
								body, _ := io.ReadAll(resultResp.Body)
								resultResp.Body.Close()
								return "", nil, fmt.Errorf("humanization failed: %s", string(body))
							}
							if resultResp != nil {
								resultResp.Body.Close()
							}
						}
						return "", nil, fmt.Errorf("humanization failed")
					}
					// Still processing, continue polling
				} else {
					resp.Body.Close()
				}
			} else if resp.StatusCode == http.StatusNotFound {
				// Job not found - might be starting up, continue polling
				resp.Body.Close()
				// Don't increment error counter for 404s
			} else {
				// Other error status
				resp.Body.Close()
				consecutiveErrors++
				if consecutiveErrors >= maxConsecutiveErrors {
					return "", nil, fmt.Errorf("progress endpoint returned error status: %d", resp.StatusCode)
				}
			}
		}
	}
}

// fetchResult fetches the final result from the result endpoint.
func (c *Client) fetchResult(ctx context.Context, jobID string) (resultBlobURL string, result *HumanizeResult, err error) {
	resultURL := fmt.Sprintf("%s/humanize/%s/result", c.baseURL, jobID)
	req, err := http.NewRequestWithContext(ctx, "GET", resultURL, nil)
	if err != nil {
		return "", nil, fmt.Errorf("create result request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", nil, fmt.Errorf("fetch result: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return "", nil, fmt.Errorf("humanizer service returned %d: %s", resp.StatusCode, string(body))
	}

	var resultResp HumanizeResult
	if err := json.NewDecoder(resp.Body).Decode(&resultResp); err != nil {
		return "", nil, fmt.Errorf("decode result: %w", err)
	}

	return resultResp.ResultBlobURL, &resultResp, nil
}

