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

package v1alpha1

import (
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ManagedJobPhase is the lifecycle state of a ManagedJob.
type ManagedJobPhase string

const (
	ManagedJobPhasePending         ManagedJobPhase = "Pending"
	ManagedJobPhaseRunning         ManagedJobPhase = "Running"
	ManagedJobPhaseWaitingForRetry ManagedJobPhase = "WaitingForRetry"
	ManagedJobPhaseSucceeded       ManagedJobPhase = "Succeeded"
	ManagedJobPhaseFailed          ManagedJobPhase = "Failed"
)

type ManagedJobSpec struct {
	// JobTemplate is the Job to run for each attempt.
	JobTemplate batchv1.JobTemplateSpec `json:"jobTemplate"`

	// MaxRetries is the maximum number of retries after the initial attempt.
	// Total attempts = MaxRetries + 1.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=0
	MaxRetries int32 `json:"maxRetries,omitempty"`

	// BackoffBaseSeconds is the base for exponential backoff.
	// Retry N waits BackoffBaseSeconds * 2^(N-1) seconds.
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=1
	BackoffBaseSeconds int64 `json:"backoffBaseSeconds,omitempty"`
}

type ManagedJobStatus struct {
	// Phase is the current lifecycle phase.
	Phase ManagedJobPhase `json:"phase,omitempty"`

	// Attempts is the total number of Job attempts made so far.
	Attempts int32 `json:"attempts,omitempty"`

	// LastFailureReason records the failure message from the most recent attempt.
	LastFailureReason string `json:"lastFailureReason,omitempty"`

	// NextRetryTime is the earliest time the next attempt will be launched.
	NextRetryTime *metav1.Time `json:"nextRetryTime,omitempty"`

	// ActiveJobName is the name of the currently running Job, if any.
	ActiveJobName string `json:"activeJobName,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=mj
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Attempts",type="integer",JSONPath=".status.attempts"
// +kubebuilder:printcolumn:name="Next Retry",type="date",JSONPath=".status.nextRetryTime"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type ManagedJob struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ManagedJobSpec   `json:"spec,omitempty"`
	Status ManagedJobStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type ManagedJobList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ManagedJob `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ManagedJob{}, &ManagedJobList{})
}
