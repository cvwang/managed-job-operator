/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"math"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	batchv1alpha1 "github.com/example/managed-job-operator/api/v1alpha1"
)

const labelOwner = "batch.example.com/managed-job"

// +kubebuilder:rbac:groups=batch.example.com,resources=managedjobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch.example.com,resources=managedjobs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=batch.example.com,resources=managedjobs/finalizers,verbs=update
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

type ManagedJobReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

func (r *ManagedJobReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	mj := &batchv1alpha1.ManagedJob{}
	if err := r.Get(ctx, req.NamespacedName, mj); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Nothing to do once we've reached a terminal state.
	switch mj.Status.Phase {
	case batchv1alpha1.ManagedJobPhaseSucceeded, batchv1alpha1.ManagedJobPhaseFailed:
		return ctrl.Result{}, nil
	}

	// ── WaitingForRetry ───────────────────────────────────────────────────────
	if mj.Status.Phase == batchv1alpha1.ManagedJobPhaseWaitingForRetry {
		if mj.Status.NextRetryTime == nil {
			// Corrupted state – attempt recovery by launching immediately.
			return r.launchJob(ctx, mj)
		}
		if remaining := time.Until(mj.Status.NextRetryTime.Time); remaining > 0 {
			logger.Info("backoff not yet elapsed", "remaining", remaining.Round(time.Second))
			return ctrl.Result{RequeueAfter: remaining}, nil
		}
		return r.launchJob(ctx, mj)
	}

	// ── Pending / first run ───────────────────────────────────────────────────
	if mj.Status.Phase == "" || mj.Status.Phase == batchv1alpha1.ManagedJobPhasePending {
		return r.launchJob(ctx, mj)
	}

	// ── Running ───────────────────────────────────────────────────────────────
	if mj.Status.ActiveJobName == "" {
		// Phase is Running but we have no job name recorded; wait for the next
		// watch event to re-trigger (avoids a tight requeue loop).
		return ctrl.Result{}, nil
	}

	job := &batchv1.Job{}
	err := r.Get(ctx, client.ObjectKey{Namespace: mj.Namespace, Name: mj.Status.ActiveJobName}, job)
	if err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("active Job not found, treating as failure")
			return r.handleFailure(ctx, mj, "Job was deleted externally")
		}
		return ctrl.Result{}, fmt.Errorf("fetching Job %s: %w", mj.Status.ActiveJobName, err)
	}

	switch {
	case jobSucceeded(job):
		logger.Info("Job succeeded", "job", job.Name)
		patch := client.MergeFrom(mj.DeepCopy())
		mj.Status.Phase = batchv1alpha1.ManagedJobPhaseSucceeded
		mj.Status.ActiveJobName = ""
		return ctrl.Result{}, r.Status().Patch(ctx, mj, patch)

	case jobFailed(job):
		reason := failureReason(job)
		logger.Info("Job failed", "job", job.Name, "reason", reason)
		return r.handleFailure(ctx, mj, reason)

	default:
		// Still running – the Owns() watch will re-trigger when the Job finishes.
		return ctrl.Result{}, nil
	}
}

// launchJob creates the next Job attempt and advances status to Running.
func (r *ManagedJobReconciler) launchJob(ctx context.Context, mj *batchv1alpha1.ManagedJob) (ctrl.Result, error) {
	nextAttempt := mj.Status.Attempts + 1
	jobName := fmt.Sprintf("%s-attempt-%d", mj.Name, nextAttempt)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: mj.Namespace,
			Labels:    map[string]string{labelOwner: mj.Name},
		},
		// Deep-copy so we don't mutate the ManagedJob's spec in-place.
		Spec: *mj.Spec.JobTemplate.Spec.DeepCopy(),
	}
	// ManagedJob owns all retry logic; suppress the Job's built-in backoff.
	job.Spec.BackoffLimit = ptr(int32(0))

	if err := ctrl.SetControllerReference(mj, job, r.Scheme); err != nil {
		return ctrl.Result{}, fmt.Errorf("setting owner reference: %w", err)
	}

	if err := r.Create(ctx, job); err != nil && !apierrors.IsAlreadyExists(err) {
		return ctrl.Result{}, fmt.Errorf("creating Job %s: %w", jobName, err)
	}

	patch := client.MergeFrom(mj.DeepCopy())
	mj.Status.Phase = batchv1alpha1.ManagedJobPhaseRunning
	mj.Status.Attempts = nextAttempt
	mj.Status.ActiveJobName = jobName
	mj.Status.NextRetryTime = nil
	return ctrl.Result{}, r.Status().Patch(ctx, mj, patch)
}

// handleFailure records the failure and either schedules a retry or marks
// the ManagedJob as permanently failed.
func (r *ManagedJobReconciler) handleFailure(ctx context.Context, mj *batchv1alpha1.ManagedJob, reason string) (ctrl.Result, error) {
	patch := client.MergeFrom(mj.DeepCopy())
	mj.Status.LastFailureReason = reason
	mj.Status.ActiveJobName = ""

	if mj.Status.Attempts <= mj.Spec.MaxRetries {
		// Delay = BackoffBaseSeconds * 2^(attempts-1)
		base := mj.Spec.BackoffBaseSeconds
		if base == 0 {
			base = 10
		}
		delay := time.Duration(float64(base)*math.Pow(2, float64(mj.Status.Attempts-1))) * time.Second
		retryAt := metav1.NewTime(time.Now().Add(delay))
		mj.Status.Phase = batchv1alpha1.ManagedJobPhaseWaitingForRetry
		mj.Status.NextRetryTime = &retryAt
		if err := r.Status().Patch(ctx, mj, patch); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: delay}, nil
	}

	mj.Status.Phase = batchv1alpha1.ManagedJobPhaseFailed
	return ctrl.Result{}, r.Status().Patch(ctx, mj, patch)
}

// SetupWithManager registers the controller. Owns(&batchv1.Job{}) ensures a
// reconcile is triggered whenever a child Job's status changes.
func (r *ManagedJobReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&batchv1alpha1.ManagedJob{}).
		Owns(&batchv1.Job{}).
		Complete(r)
}

// ── helpers ───────────────────────────────────────────────────────────────────

func jobSucceeded(j *batchv1.Job) bool {
	for _, c := range j.Status.Conditions {
		if c.Type == batchv1.JobComplete && c.Status == "True" {
			return true
		}
	}
	return false
}

func jobFailed(j *batchv1.Job) bool {
	for _, c := range j.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == "True" {
			return true
		}
	}
	return false
}

func failureReason(j *batchv1.Job) string {
	for _, c := range j.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == "True" {
			if c.Message != "" {
				return c.Message
			}
			return c.Reason
		}
	}
	return "unknown"
}

func ptr[T any](v T) *T { return &v }
