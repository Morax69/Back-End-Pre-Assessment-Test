package mutation

import (
	"context"
	_dataloader "jobqueue/delivery/graphql/dataloader"
	"jobqueue/delivery/graphql/resolver"
	_interface "jobqueue/interface"

	"go.uber.org/zap"
)

type JobMutation struct {
	jobService _interface.JobService
	dataloader *_dataloader.GeneralDataloader
}

func (q JobMutation) Enqueue(ctx context.Context, args struct {
	Task string
}) (*resolver.JobResolver, error) {
	zap.L().Info("Enqueue mutation called", zap.String("task", args.Task))

	jobID, err := q.jobService.Enqueue(ctx, args.Task)
	if err != nil {
		zap.L().Error("Failed to enqueue job", zap.Error(err))
		return nil, err
	}

	job, err := q.jobService.GetJobById(ctx, jobID)
	if err != nil {
		zap.L().Error("Failed to get job after enqueue", zap.Error(err))
		return nil, err
	}

	return &resolver.JobResolver{
		Data:       *job,
		JobService: q.jobService,
		Dataloader: q.dataloader,
	}, nil
}

func (q JobMutation) SimultaneousCreateJob(ctx context.Context, args struct {
	Job1 string
	Job2 string
	Job3 string
}) ([]*resolver.JobResolver, error) {
	zap.L().Info("SimultaneousCreateJob mutation called",
		zap.String("job1", args.Job1),
		zap.String("job2", args.Job2),
		zap.String("job3", args.Job3))

	jobIDs, err := q.jobService.SimultaneousCreateJob(ctx, args.Job1, args.Job2, args.Job3)
	if err != nil {
		zap.L().Error("Failed to create simultaneous jobs", zap.Error(err))
		return nil, err
	}

	resolvers := make([]*resolver.JobResolver, 0, len(jobIDs))
	for _, jobID := range jobIDs {
		job, err := q.jobService.GetJobById(ctx, jobID)
		if err != nil {
			zap.L().Error("Failed to get job", zap.String("id", jobID), zap.Error(err))
			continue
		}

		resolvers = append(resolvers, &resolver.JobResolver{
			Data:       *job,
			JobService: q.jobService,
			Dataloader: q.dataloader,
		})
	}

	return resolvers, nil
}

func (q JobMutation) SimulateUnstableJob(ctx context.Context) (*resolver.JobResolver, error) {
	zap.L().Info("SimulateUnstableJob mutation called")

	jobID, err := q.jobService.SimulateUnstableJob(ctx)
	if err != nil {
		zap.L().Error("Failed to simulate unstable job", zap.Error(err))
		return nil, err
	}

	job, err := q.jobService.GetJobById(ctx, jobID)
	if err != nil {
		zap.L().Error("Failed to get unstable job", zap.Error(err))
		return nil, err
	}

	return &resolver.JobResolver{
		Data:       *job,
		JobService: q.jobService,
		Dataloader: q.dataloader,
	}, nil
}

func NewJobMutation(jobService _interface.JobService, dataloader *_dataloader.GeneralDataloader) JobMutation {
	return JobMutation{
		jobService: jobService,
		dataloader: dataloader,
	}
}
