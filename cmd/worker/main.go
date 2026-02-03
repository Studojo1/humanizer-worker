package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/studojo/humanizer-worker/internal/blob"
	"github.com/studojo/humanizer-worker/internal/humanizer"
)

func main() {
	rabbitURL := os.Getenv("RABBITMQ_URL")
	if rabbitURL == "" {
		rabbitURL = "amqp://guest:guest@localhost:5672/"
	}
	resultsExchange := os.Getenv("RESULTS_EXCHANGE")
	if resultsExchange == "" {
		resultsExchange = "cp.results"
	}
	azureAccountName := os.Getenv("AZURE_STORAGE_ACCOUNT_NAME")
	azureAccountKey := os.Getenv("AZURE_STORAGE_ACCOUNT_KEY")
	azureContainerName := os.Getenv("AZURE_STORAGE_CONTAINER_NAME")
	if azureContainerName == "" {
		azureContainerName = "humanizer"
	}
	useLocalstack := os.Getenv("USE_LOCALSTACK") == "true"
	localstackEndpoint := os.Getenv("LOCALSTACK_ENDPOINT")
	if localstackEndpoint == "" {
		localstackEndpoint = "http://localstack:4566"
	}
	humanizerServiceURL := os.Getenv("HUMANIZER_SERVICE_URL")
	if humanizerServiceURL == "" {
		humanizerServiceURL = "http://humanizer-svc:8000"
	}

	// Setup blob storage
	var blobClient blob.Client
	var err error
	if useLocalstack {
		blobClient, err = blob.NewLocalstackClient(localstackEndpoint, azureAccountName, azureAccountKey, azureContainerName)
	} else {
		blobClient, err = blob.NewAzureClient(azureAccountName, azureAccountKey, azureContainerName)
	}
	if err != nil {
		slog.Error("blob client init failed", "error", err)
		os.Exit(1)
	}

	// Setup humanizer service client
	humanizerClient := humanizer.NewClient(humanizerServiceURL)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Connect to RabbitMQ
	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		slog.Error("amqp dial failed", "error", err)
		os.Exit(1)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		slog.Error("amqp channel failed", "error", err)
		os.Exit(1)
	}
	defer ch.Close()

	// Declare exchange and queue
	if err := ch.ExchangeDeclare("cp.jobs", "topic", true, false, false, false, nil); err != nil {
		slog.Error("declare jobs exchange failed", "error", err)
		os.Exit(1)
	}
	if err := ch.ExchangeDeclare(resultsExchange, "topic", true, false, false, false, nil); err != nil {
		slog.Error("declare results exchange failed", "error", err)
		os.Exit(1)
	}

	// Declare queue for humanizer jobs
	q, err := ch.QueueDeclare("humanizer.jobs", true, false, false, false, nil)
	if err != nil {
		slog.Error("declare queue failed", "error", err)
		os.Exit(1)
	}
	// Bind to humanizer routing key
	if err := ch.QueueBind(q.Name, "job.humanizer", "cp.jobs", false, nil); err != nil {
		slog.Error("bind queue failed", "error", err, "job_type", "humanizer")
		os.Exit(1)
	}

	deliveries, err := ch.Consume(q.Name, "humanizer-worker", false, false, false, false, nil)
	if err != nil {
		slog.Error("consume failed", "error", err)
		os.Exit(1)
	}

	slog.Info("humanizer worker started", "queue", q.Name)

	for {
		select {
		case <-ctx.Done():
			slog.Info("worker shutting down")
			return
		case d, ok := <-deliveries:
			if !ok {
				slog.Warn("deliveries closed, reconnecting...")
				time.Sleep(5 * time.Second)
				return
			}
			go handleJob(ctx, ch, d, humanizerClient, blobClient, resultsExchange, humanizerServiceURL)
		}
	}
}

type JobCommand struct {
	JobID         string          `json:"job_id"`
	Type          string          `json:"type"`
	UserID        string          `json:"user_id"`
	Payload       json.RawMessage `json:"payload"`
	CorrelationID string          `json:"correlation_id"`
}

func handleJob(ctx context.Context, ch *amqp.Channel, d amqp.Delivery,
	humanizerClient *humanizer.Client, blobClient blob.Client, resultsExchange string, humanizerServiceURL string) {
	var cmd JobCommand
	if err := json.Unmarshal(d.Body, &cmd); err != nil {
		slog.Error("unmarshal job command failed", "error", err, "body", string(d.Body))
		_ = d.Nack(false, false)
		return
	}

	slog.Info("processing job", "job_id", cmd.JobID, "type", cmd.Type)

	if cmd.Type != "humanizer" {
		slog.Error("unknown job type", "job_id", cmd.JobID, "type", cmd.Type)
		errMsg := fmt.Sprintf("unknown job type: %s", cmd.Type)
		publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
		_ = d.Ack(false)
		return
	}

	// Parse payload
	var payloadMap map[string]interface{}
	if err := json.Unmarshal(cmd.Payload, &payloadMap); err != nil {
		slog.Error("unmarshal payload failed", "job_id", cmd.JobID, "error", err)
		errMsg := fmt.Sprintf("invalid payload: %v", err)
		publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
		_ = d.Ack(false)
		return
	}

	// Get file URL from payload
	fileURL, ok := payloadMap["file_url"].(string)
	if !ok || fileURL == "" {
		// Fallback to file_data for backward compatibility
		if fileData, ok := payloadMap["file_data"].(string); ok && fileData != "" {
			slog.Warn("file_data is deprecated, use file_url instead", "job_id", cmd.JobID)
			// Decode base64 and upload to blob first
			decoded, err := base64.StdEncoding.DecodeString(fileData)
			if err != nil {
				slog.Error("base64 decode failed", "job_id", cmd.JobID, "error", err)
				errMsg := fmt.Sprintf("invalid base64 file data: %v", err)
				publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
				_ = d.Ack(false)
				return
			}
			// Save to temp file and upload
			tmpFile, err := os.CreateTemp("", "humanizer-input-*.docx")
			if err != nil {
				slog.Error("create temp file failed", "job_id", cmd.JobID, "error", err)
				errMsg := fmt.Sprintf("create temp file failed: %v", err)
				publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
				_ = d.Ack(false)
				return
			}
			tmpFile.Write(decoded)
			tmpFile.Close()
			fileURL, err = blobClient.Upload(ctx, cmd.JobID+"-input", tmpFile.Name())
			os.Remove(tmpFile.Name())
			if err != nil {
				slog.Error("upload input file failed", "job_id", cmd.JobID, "error", err)
				errMsg := fmt.Sprintf("upload input file failed: %v", err)
				publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
				_ = d.Ack(false)
				return
			}
		} else {
			slog.Error("file_url not found in payload", "job_id", cmd.JobID)
			errMsg := "file_url required in payload"
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}
	}

	// Call humanizer service with blob URL (service will download and upload directly)
	// Create a context with 2 hour timeout for massive files (100-500MB)
	humanizeCtx, humanizeCancel := context.WithTimeout(ctx, 2*time.Hour)
	defer humanizeCancel()

	// Start progress polling in background
	progressCtx, progressCancel := context.WithCancel(humanizeCtx)
	defer progressCancel()
	go pollAndPublishProgress(progressCtx, ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, humanizerServiceURL)

	resultBlobURL, result, err := humanizerClient.Humanize(humanizeCtx, fileURL, cmd.JobID)
	progressCancel() // Stop progress polling
	
	if err != nil {
		slog.Error("humanization failed", "job_id", cmd.JobID, "error", err)
		errMsg := err.Error()
		publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
		_ = d.Ack(false)
		return
	}

	// Use the result blob URL from the service
	downloadURL := resultBlobURL

	// Clean up original uploaded file if it was from blob storage
	if fileURL, ok := payloadMap["file_url"].(string); ok && fileURL != "" {
		// Extract blob path from URL for cleanup
		// Note: We can't delete from external URLs, but we can log it for manual cleanup
		// In production, you might want to add a cleanup job or use blob lifecycle policies
		slog.Info("original file uploaded from blob storage", "job_id", cmd.JobID, "file_url", fileURL)
		// TODO: Add cleanup logic if needed (requires blob storage client with delete permissions)
	}

	// Publish success result
	resultJSON, _ := json.Marshal(map[string]interface{}{
		"download_url":         downloadURL,
		"paragraphs_processed":  result.ParagraphsProcessed,
		"paragraphs_humanized": result.ParagraphsHumanized,
		"paragraphs_reverted":   result.ParagraphsReverted,
	})
	publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "COMPLETED", resultJSON, nil)
	_ = d.Ack(false)
	slog.Info("job completed", "job_id", cmd.JobID, "download_url", downloadURL)
}

func pollAndPublishProgress(ctx context.Context, ch *amqp.Channel, exchange, jobID, jobType, correlationID, humanizerURL string) {
	// Poll progress every 2 seconds
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	
	lastProgress := -1
	consecutiveErrors := 0
	maxConsecutiveErrors := 10 // Allow up to 20 seconds of errors before giving up
	
	// Create HTTP client with timeout
	httpClient := &http.Client{
		Timeout: 5 * time.Second,
	}
	
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Fetch progress from humanizer service
			progressURL := fmt.Sprintf("%s/humanize/%s/progress", humanizerURL, jobID)
			req, err := http.NewRequestWithContext(ctx, "GET", progressURL, nil)
			if err != nil {
				consecutiveErrors++
				if consecutiveErrors >= maxConsecutiveErrors {
					slog.Warn("too many consecutive errors creating request, stopping progress polling", "job_id", jobID, "errors", consecutiveErrors)
					return
				}
				continue
			}
			
			resp, err := httpClient.Do(req)
			if err != nil {
				consecutiveErrors++
				// Log error but continue polling (service might be restarting)
				if consecutiveErrors%5 == 0 {
					slog.Debug("progress fetch error (will retry)", "job_id", jobID, "error", err, "consecutive_errors", consecutiveErrors)
				}
				if consecutiveErrors >= maxConsecutiveErrors {
					slog.Warn("too many consecutive errors fetching progress, stopping progress polling", "job_id", jobID, "errors", consecutiveErrors)
					return
				}
				continue
			}
			
			// Reset error counter on success
			consecutiveErrors = 0
			
			if resp.StatusCode == 200 {
				var progressData struct {
					Progress       int    `json:"progress"`
					Status         string `json:"status"`
					CurrentSection string `json:"current_section"`
				}
				if err := json.NewDecoder(resp.Body).Decode(&progressData); err == nil {
					resp.Body.Close()
					
					// Only publish if progress changed
					if progressData.Progress != lastProgress {
						publishProgress(ch, exchange, jobID, jobType, correlationID, progressData.Progress, progressData.CurrentSection)
						lastProgress = progressData.Progress
					}
					
					// Stop polling if completed or failed
					if progressData.Status == "completed" || progressData.Status == "failed" {
						return
					}
				} else {
					resp.Body.Close()
					slog.Debug("failed to decode progress response", "job_id", jobID, "error", err)
				}
			} else if resp.StatusCode == 404 {
				// Job not found - might be starting up, continue polling
				resp.Body.Close()
				slog.Debug("progress endpoint returned 404, job might not be initialized yet", "job_id", jobID)
			} else {
				// Other error status
				resp.Body.Close()
				slog.Debug("progress endpoint returned error status", "job_id", jobID, "status", resp.StatusCode)
			}
		}
	}
}

func publishProgress(ch *amqp.Channel, exchange, jobID, jobType, correlationID string, progress int, currentSection string) {
	routingKey := "progress." + jobType
	event := map[string]interface{}{
		"job_id":          jobID,
		"type":             jobType,
		"progress":         progress,
		"current_section":  currentSection,
		"correlation_id":   correlationID,
	}
	
	body, err := json.Marshal(event)
	if err != nil {
		slog.Error("marshal progress event failed", "job_id", jobID, "error", err)
		return
	}
	
	err = ch.PublishWithContext(context.Background(), exchange, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		Body:         body,
		DeliveryMode: amqp.Persistent,
	})
	if err != nil {
		slog.Error("publish progress failed", "job_id", jobID, "error", err)
	} else {
		slog.Debug("published progress", "job_id", jobID, "progress", progress)
	}
}

func publishResult(ch *amqp.Channel, exchange, jobID, jobType, correlationID, status string, result []byte, errMsg *string) {
	routingKey := "result." + jobType
	event := map[string]interface{}{
		"job_id":         jobID,
		"type":            jobType,
		"status":          status,
		"correlation_id":  correlationID,
	}
	if len(result) > 0 {
		var resultObj interface{}
		if err := json.Unmarshal(result, &resultObj); err == nil {
			event["result"] = resultObj
		} else {
			event["result"] = json.RawMessage(result)
		}
	}
	if errMsg != nil {
		event["error"] = *errMsg
	}
	body, err := json.Marshal(event)
	if err != nil {
		slog.Error("marshal result event failed", "job_id", jobID, "error", err)
		return
	}
	err = ch.PublishWithContext(context.Background(), exchange, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		Body:         body,
		DeliveryMode: amqp.Persistent,
	})
	if err != nil {
		slog.Error("publish result failed", "job_id", jobID, "status", status, "error", err)
	} else {
		slog.Info("published result", "job_id", jobID, "status", status)
	}
}

