package slurmbridge

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	schedulerinterface "github.com/ray-project/kuberay/ray-operator/controllers/ray/batchscheduler/interface"
)

type SchedulerFactory struct {
	schedulerinterface.DefaultBatchSchedulerFactory
}

type scheduler struct {
	schedulerinterface.DefaultBatchScheduler
}

func GetPluginName() string {
	return "slurm-bridge"
}

func (*SchedulerFactory) New(_ context.Context, _ *rest.Config, _ client.Client) (schedulerinterface.BatchScheduler, error) {
	return &scheduler{}, nil
}

func (*scheduler) Name() string {
	return "slurm-bridge-scheduler"
}

func (s *scheduler) AddMetadataToChildResource(_ context.Context, _ metav1.Object, child metav1.Object, _ string) {
	if pod, ok := child.(*corev1.Pod); ok {
		pod.Spec.SchedulerName = s.Name()
	}
}
