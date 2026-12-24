// Copyright 2026 Clyso GmbH
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package swift

import (
	"context"
	"strings"
	"testing"

	"github.com/gophercloud/gophercloud/v2"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/containers"
	"github.com/gophercloud/gophercloud/v2/openstack/objectstorage/v1/objects"
	"github.com/stretchr/testify/require"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/service/worker"
	"github.com/clyso/chorus/test/app"
)

func swiftObjContent(t *testing.T, c *gophercloud.ServiceClient, container, obj string) string {
	t.Helper()
	res := objects.Download(t.Context(), c, container, obj, objects.DownloadOpts{})
	if res.Err != nil {
		return ""
	}
	data, err := res.ExtractContent()
	require.NoError(t, err)
	return string(data)
}

func Test_RestartReplication(t *testing.T) {
	r := require.New(t)
	ctx := t.Context()
	swiftClient, err := clients.AsSwift(ctx, swiftTestKey, testAcc)
	r.NoError(err)
	cephClient, err := clients.AsSwift(ctx, cephTestKey, testAcc)
	r.NoError(err)

	const container, laterContainer, obj = "restart-cont", "restart-later-cont", "obj.txt"
	t.Cleanup(func() {
		for _, c := range []*gophercloud.ServiceClient{swiftClient, cephClient} {
			for _, cont := range []string{container, laterContainer} {
				_ = objects.Delete(context.Background(), c, cont, obj, objects.DeleteOpts{})
				_ = containers.Delete(context.Background(), c, cont)
			}
		}
	})
	put := func(cont, content string) {
		t.Helper()
		r.NoError(objects.Create(ctx, swiftClient, cont, obj, objects.CreateOpts{Content: strings.NewReader(content)}).Err)
	}
	r.NoError(containers.Create(ctx, swiftClient, container, containers.CreateOpts{}).Err)
	put(container, "initial")

	workerConf, err := worker.GetConfig()
	r.NoError(err)
	workerConf.Log.Level = "warn"
	workerConf.Storage = swiftConf
	workerConf.Api.HttpPort = 0
	e := app.SetupChorus(t, workerConf, nil)
	id := &pb.ReplicationID{User: testAcc, FromStorage: swiftTestKey, ToStorage: cephTestKey}
	_, err = e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: id})
	r.NoError(err)
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryLong)
	r.Equal("initial", swiftObjContent(t, cephClient, container, obj))

	put(container, "changed on source")
	r.NoError(containers.Create(ctx, swiftClient, laterContainer, containers.CreateOpts{}).Err)
	put(laterContainer, "later")

	_, err = e.PolicyClient.RestartReplication(ctx, id)
	r.NoError(err)
	var repl *pb.Replication
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(ctx, id)
		return err == nil && repl.IsInitDone
	}, e.WaitLong, e.RetryLong)
	r.NotEqual(repl.CreatedAt.AsTime(), repl.InitStartedAt.AsTime())
	r.Equal("changed on source", swiftObjContent(t, cephClient, container, obj), "object changed on the source must be copied")
	r.Equal("later", swiftObjContent(t, cephClient, laterContainer, obj), "container created on the source must be replicated")
	r.Equal(repl.InitObjListed, repl.InitObjDone)
	r.Zero(repl.InitObjFailed + repl.InitListFailed)
}
