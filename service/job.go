package service

import (
	"context"
	"fmt"
	"jobqueue/entity"
	_interface "jobqueue/interface"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

type jobService struct {
	jobRepo          _interface.JobRepository
	workerPool       chan struct{}
	processingMu     sync.RWMutex
	processing       map[string]*processingState
	retryDelays      []time.Duration
	maxRetries       int
	unstableJobMu    sync.Mutex
	unstableAttempts map[string]int
	shutdownOnce     sync.Once
	shutdownCh       chan struct{}
	wg               sync.WaitGroup
}

type processingState struct {
	jobID     string
	createdAt time.Time
}

const (
	StatusPending   = "pending"
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
)

// Initiator ...
type Initiator func(s *jobService) *jobService

func (q *jobService) GetAllJobs(ctx context.Context) ([]*entity.Job, error) {
	jobs, err := q.jobRepo.FindAll(ctx)
	if err != nil {
		zap.L().Error("Failed to get all jobs", zap.Error(err))
		return nil, err
	}

	zap.L().Info("Retrieved all jobs", zap.Int("count", len(jobs)))
	return jobs, nil
}

func (q *jobService) GetJobById(ctx context.Context, id string) (*entity.Job, error) {
	job, err := q.jobRepo.FindByID(ctx, id)
	if err != nil {
		zap.L().Error("Failed to get job by ID", zap.String("id", id), zap.Error(err))
		return nil, err
	}

	zap.L().Info("Retrieved job by ID", zap.String("id", id), zap.String("status", job.Status))
	return job, nil
}

func (q *jobService) GetAllJobStatus(ctx context.Context) (*entity.JobStatus, error) {
	jobs, err := q.jobRepo.FindAll(ctx)
	if err != nil {
		zap.L().Error("Failed to get job status", zap.Error(err))
		return nil, err
	}

	status := &entity.JobStatus{
		Pending:   0,
		Running:   0,
		Failed:    0,
		Completed: 0,
	}

	for _, job := range jobs {
		switch job.Status {
		case StatusPending:
			status.Pending++
		case StatusRunning:
			status.Running++
		case StatusFailed:
			status.Failed++
		case StatusCompleted:
			status.Completed++
		}
	}

	zap.L().Info("Job status retrieved",
		zap.Int32("pending", status.Pending),
		zap.Int32("running", status.Running),
		zap.Int32("failed", status.Failed),
		zap.Int32("completed", status.Completed))

	return status, nil
}

func (q *jobService) Enqueue(ctx context.Context, taskName string) (string, error) {
	// Periksa pekerjaan yang ada dengan tugas yang sama yang masih aktif
	q.processingMu.Lock()
	if state, exists := q.processing[taskName]; exists {
		zap.L().Warn("Job already being processed",
			zap.String("task", taskName),
			zap.String("existingJobID", state.jobID))
		q.processingMu.Unlock()
		return state.jobID, nil
	}

	// buat pekerjaan baru
	jobID := uuid.New().String()

	// Tandai sebagai sedang diproses segera
	q.processing[taskName] = &processingState{
		jobID:     jobID,
		createdAt: time.Now(),
	}
	q.processingMu.Unlock()

	job := &entity.Job{
		ID:       jobID,
		Task:     taskName,
		Status:   StatusPending,
		Attempts: 0,
	}

	if err := q.jobRepo.Save(ctx, job); err != nil {
		// Batalkan status pemrosesan
		q.processingMu.Lock()
		delete(q.processing, taskName)
		q.processingMu.Unlock()

		zap.L().Error("Failed to save job", zap.Error(err))
		return "", err
	}

	zap.L().Info("Job enqueued", zap.String("id", jobID), zap.String("task", taskName))

	// Proses pekerjaan secara asynchronous
	q.wg.Add(1)
	go q.processJob(ctx, job)

	return jobID, nil
}

func (q *jobService) SimultaneousCreateJob(ctx context.Context, job1, job2, job3 string) ([]string, error) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	jobIDs := make([]string, 0, 3)
	tasks := []string{job1, job2, job3}
	errChan := make(chan error, 3)

	for _, task := range tasks {
		wg.Add(1)
		go func(taskName string) {
			defer wg.Done()

			jobID, err := q.Enqueue(ctx, taskName)
			if err != nil {
				zap.L().Error("Failed to enqueue job", zap.String("task", taskName), zap.Error(err))
				errChan <- err
				return
			}

			mu.Lock()
			jobIDs = append(jobIDs, jobID)
			mu.Unlock()
		}(task)
	}

	wg.Wait()
	close(errChan)

	// Periksa apakah ada kesalahan
	var firstErr error
	for err := range errChan {
		if firstErr == nil {
			firstErr = err
		}
	}

	if firstErr != nil {
		zap.L().Error("Some jobs failed to enqueue", zap.Error(firstErr))
	}

	zap.L().Info("Simultaneous jobs created", zap.Int("count", len(jobIDs)))
	return jobIDs, nil
}

func (q *jobService) SimulateUnstableJob(ctx context.Context) (string, error) {
	taskName := fmt.Sprintf("unstable-job-%s", uuid.New().String())

	// Inisialisasi percobaan pekerjaan tidak stabil
	q.unstableJobMu.Lock()
	if q.unstableAttempts == nil {
		q.unstableAttempts = make(map[string]int)
	}
	q.unstableJobMu.Unlock()

	jobID, err := q.Enqueue(ctx, taskName)
	if err != nil {
		return "", err
	}

	zap.L().Info("Unstable job created", zap.String("id", jobID))
	return jobID, nil
}

func (q *jobService) processJob(ctx context.Context, job *entity.Job) {
	defer q.wg.Done()

	// Periksa sinyal shutdown
	select {
	case <-q.shutdownCh:
		zap.L().Info("Shutdown signal received, skipping job", zap.String("id", job.ID))
		return
	default:
	}

	// Tunggu slot pekerja yang tersedia
	select {
	case q.workerPool <- struct{}{}:
		defer func() { <-q.workerPool }()
	case <-ctx.Done():
		zap.L().Info("Context cancelled before processing", zap.String("id", job.ID))
		q.cleanupProcessing(job.Task)
		return
	case <-q.shutdownCh:
		zap.L().Info("Shutdown during worker wait", zap.String("id", job.ID))
		return
	}

	// Perbarui status menjadi sedang berjalan
	job.Status = StatusRunning
	if err := q.jobRepo.Save(ctx, job); err != nil {
		zap.L().Error("Failed to update job status to running", zap.String("id", job.ID), zap.Error(err))
		q.cleanupProcessing(job.Task)
		return
	}

	zap.L().Info("Processing job", zap.String("id", job.ID), zap.String("task", job.Task))

	// Logika retry: maxRetries = 3 berarti total 3 percobaan (0, 1, 2)
	for attempt := int32(0); attempt < int32(q.maxRetries); attempt++ {
		// Periksa konteks sebelum setiap percobaan
		select {
		case <-ctx.Done():
			zap.L().Info("Context cancelled during processing", zap.String("id", job.ID))
			q.finalizeJob(ctx, job, StatusFailed)
			return
		case <-q.shutdownCh:
			zap.L().Info("Shutdown during processing", zap.String("id", job.ID))
			return
		default:
		}

		job.Attempts = attempt + 1
		if err := q.jobRepo.Save(ctx, job); err != nil {
			zap.L().Error("Failed to update job attempts", zap.String("id", job.ID), zap.Error(err))
		}

		// Simulasikan eksekusi pekerjaan
		err := q.executeTask(job)

		if err == nil {
			// Pekerjaan berhasil
			q.finalizeJob(ctx, job, StatusCompleted)
			zap.L().Info("Job completed successfully",
				zap.String("id", job.ID),
				zap.String("task", job.Task),
				zap.Int32("attempts", job.Attempts))
			return
		}

		// Pekerjaan gagal
		zap.L().Warn("Job execution failed",
			zap.String("id", job.ID),
			zap.String("task", job.Task),
			zap.Int32("attempt", attempt+1),
			zap.Error(err))

		// Periksa apakah kita harus mencoba lagi
		if attempt < int32(q.maxRetries)-1 {
			delay := q.retryDelays[attempt]
			zap.L().Info("Retrying job after delay",
				zap.String("id", job.ID),
				zap.Duration("delay", delay))

			// Interruptible sleep
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				zap.L().Info("Context cancelled during retry delay", zap.String("id", job.ID))
				q.finalizeJob(ctx, job, StatusFailed)
				return
			case <-q.shutdownCh:
				return
			}
		}
	}

	// Semua percobaan habis, tandai sebagai gagal
	q.finalizeJob(ctx, job, StatusFailed)
	zap.L().Error("Job failed after all retries",
		zap.String("id", job.ID),
		zap.String("task", job.Task),
		zap.Int32("attempts", job.Attempts))
}

func (q *jobService) finalizeJob(ctx context.Context, job *entity.Job, status string) {
	job.Status = status
	if err := q.jobRepo.Save(ctx, job); err != nil {
		zap.L().Error("Failed to update job final status",
			zap.String("id", job.ID),
			zap.String("status", status),
			zap.Error(err))
	}

	q.cleanupProcessing(job.Task)
}

func (q *jobService) cleanupProcessing(taskName string) {
	q.processingMu.Lock()
	delete(q.processing, taskName)
	q.processingMu.Unlock()
}

func (q *jobService) executeTask(job *entity.Job) error {
	// simulasikan pekerjaan
	time.Sleep(500 * time.Millisecond)

	// Penanganan khusus untuk unstable-job
	if len(job.Task) >= 12 && job.Task[:12] == "unstable-job" {
		q.unstableJobMu.Lock()
		defer q.unstableJobMu.Unlock()

		if q.unstableAttempts == nil {
			q.unstableAttempts = make(map[string]int)
		}

		q.unstableAttempts[job.ID]++
		attemptCount := q.unstableAttempts[job.ID]

		// Gagal pada 2 percobaan pertama, berhasil pada percobaan ke-3
		if attemptCount <= 2 {
			zap.L().Info("Unstable job failing intentionally",
				zap.String("id", job.ID),
				zap.Int("attempt", attemptCount))
			return fmt.Errorf("unstable job failure simulation (attempt %d)", attemptCount)
		}

		zap.L().Info("Unstable job succeeding",
			zap.String("id", job.ID),
			zap.Int("attempt", attemptCount))

		// Bersihkan pelacakan percobaan
		delete(q.unstableAttempts, job.ID)
		return nil
	}

	// Pekerjaan reguler berhasil
	return nil
}

func (q *jobService) Shutdown(timeout time.Duration) error {
	var shutdownErr error
	q.shutdownOnce.Do(func() {
		zap.L().Info("Initiating graceful shutdown")
		close(q.shutdownCh)

		// Tunggu semua pekerja selesai dengan batas waktu
		done := make(chan struct{})
		go func() {
			q.wg.Wait()
			close(done)
		}()

		select {
		case <-done:
			zap.L().Info("All workers finished gracefully")
		case <-time.After(timeout):
			zap.L().Warn("Shutdown timeout reached, some workers may not have finished")
			shutdownErr = fmt.Errorf("shutdown timeout after %v", timeout)
		}
	})
	return shutdownErr
}

// Layanan Pekerjaan Baru
func NewJobService() Initiator {
	return func(s *jobService) *jobService {
		// Inisialisasi default
		s.workerPool = make(chan struct{}, 100) // Maksimum 100 pekerja bersamaan
		s.processing = make(map[string]*processingState)
		s.retryDelays = []time.Duration{
			1 * time.Second,
			2 * time.Second,
			3 * time.Second,
		}
		s.maxRetries = 3
		s.unstableAttempts = make(map[string]int)
		s.shutdownCh = make(chan struct{})
		return s
	}
}

func (i Initiator) SetJobRepository(jobRepository _interface.JobRepository) Initiator {
	return func(s *jobService) *jobService {
		i(s).jobRepo = jobRepository
		return s
	}
}

// Build
func (i Initiator) Build() _interface.JobService {
	return i(&jobService{})
}
