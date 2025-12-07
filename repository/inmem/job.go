package inmemrepo

import (
	"context"
	"errors"
	"jobqueue/entity"
	_interface "jobqueue/interface"
	"sync"
)

type jobRepository struct {
	mu      sync.RWMutex
	inMemDb map[string]*entity.Job
}

// Save Job - creates a copy to avoid external mutations
func (t *jobRepository) Save(ctx context.Context, job *entity.Job) error {
	if job == nil {
		return errors.New("job cannot be nil")
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	jobCopy := &entity.Job{
		ID:       job.ID,
		Task:     job.Task,
		Status:   job.Status,
		Attempts: job.Attempts,
	}

	t.inMemDb[job.ID] = jobCopy
	return nil
}

func (t *jobRepository) FindByID(ctx context.Context, id string) (*entity.Job, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	job, exists := t.inMemDb[id]
	if !exists {
		return nil, errors.New("job not found")
	}

	jobCopy := &entity.Job{
		ID:       job.ID,
		Task:     job.Task,
		Status:   job.Status,
		Attempts: job.Attempts,
	}

	return jobCopy, nil
}

func (t *jobRepository) FindAll(ctx context.Context) ([]*entity.Job, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	jobs := make([]*entity.Job, 0, len(t.inMemDb))
	for _, job := range t.inMemDb {

		jobCopy := &entity.Job{
			ID:       job.ID,
			Task:     job.Task,
			Status:   job.Status,
			Attempts: job.Attempts,
		}
		jobs = append(jobs, jobCopy)
	}
	return jobs, nil
}

type Initiator func(s *jobRepository) *jobRepository

func NewJobRepository() Initiator {
	return func(q *jobRepository) *jobRepository {
		return q
	}
}

func (i Initiator) SetInMemConnection(inMemDb map[string]*entity.Job) Initiator {
	return func(s *jobRepository) *jobRepository {
		i(s).inMemDb = inMemDb
		return s
	}
}

// Build
func (i Initiator) Build() _interface.JobRepository {
	return i(&jobRepository{})
}
