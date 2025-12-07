package query

import (
	"context"
	_dataloader "jobqueue/delivery/graphql/dataloader"
	"jobqueue/delivery/graphql/resolver"
	_interface "jobqueue/interface"

	"go.uber.org/zap"
)

type JobQuery struct {
	jobService _interface.JobService
	dataloader *_dataloader.GeneralDataloader
}

func (q JobQuery) Jobs(ctx context.Context) ([]*resolver.JobResolver, error) {
	zap.L().Info("Jobs query called")

	jobs, err := q.jobService.GetAllJobs(ctx)
	if err != nil {
		zap.L().Error("Failed to get all jobs", zap.Error(err))
		return nil, err
	}

	resolvers := make([]*resolver.JobResolver, 0, len(jobs))
	for _, job := range jobs {
		resolvers = append(resolvers, &resolver.JobResolver{
			Data:       *job,
			JobService: q.jobService,
			Dataloader: q.dataloader,
		})
	}

	return resolvers, nil
}

func (q JobQuery) Job(ctx context.Context, args struct {
	ID string
}) (*resolver.JobResolver, error) {
	zap.L().Info("Job query called", zap.String("id", args.ID))

	job, err := q.jobService.GetJobById(ctx, args.ID)
	if err != nil {
		zap.L().Error("Failed to get job by ID", zap.String("id", args.ID), zap.Error(err))
		return nil, err
	}

	return &resolver.JobResolver{
		Data:       *job,
		JobService: q.jobService,
		Dataloader: q.dataloader,
	}, nil
}

func (q JobQuery) JobStatus(ctx context.Context) (*resolver.JobStatusResolver, error) {
	zap.L().Info("JobStatus query called")

	status, err := q.jobService.GetAllJobStatus(ctx)
	if err != nil {
		zap.L().Error("Failed to get job status", zap.Error(err))
		return nil, err
	}

	return &resolver.JobStatusResolver{
		Data:       *status,
		JobService: q.jobService,
		Dataloader: q.dataloader,
	}, nil
}

func NewJobQuery(jobService _interface.JobService,
	dataloader *_dataloader.GeneralDataloader) JobQuery {
	return JobQuery{
		jobService: jobService,
		dataloader: dataloader,
	}
}
