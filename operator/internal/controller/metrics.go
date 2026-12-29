/*
 * Copyright © 2026 Clyso GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package controller

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/clyso/chorus/operator/api/v1alpha1"
)

const collectTimeout = 5 * time.Second

var lastSuccessfulBackupDesc = prometheus.NewDesc(
	"chorus_replication_last_successful_backup_timestamp_seconds",
	"When the last finished backup run without failures started, as in the status of the Replication resource. 0 if there is none.",
	[]string{"namespace", "name"}, nil)

// backupCollector reads the resources on each scrape, so it does not need Chorus and has no deleted resources.
type backupCollector struct {
	reader client.Reader
}

// NewBackupCollector needs a reader with a cache.
func NewBackupCollector(reader client.Reader) prometheus.Collector {
	return &backupCollector{reader: reader}
}

func (c *backupCollector) Describe(descs chan<- *prometheus.Desc) {
	descs <- lastSuccessfulBackupDesc
}

func (c *backupCollector) Collect(metrics chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), collectTimeout)
	defer cancel()
	var list v1alpha1.ReplicationList
	if err := c.reader.List(ctx, &list); err != nil {
		// the other metrics must stay available
		ctrl.Log.WithName("metrics").Error(err, "unable to list replications")
		return
	}
	for i := range list.Items {
		repl := &list.Items[i]
		if repl.Spec.Mode != v1alpha1.ModeBackup {
			continue
		}
		value := 0.0
		if last := repl.Status.LastSuccessfulBackup; last != nil {
			value = float64(last.Unix())
		}
		metrics <- prometheus.MustNewConstMetric(lastSuccessfulBackupDesc, prometheus.GaugeValue, value, repl.Namespace, repl.Name)
	}
}
