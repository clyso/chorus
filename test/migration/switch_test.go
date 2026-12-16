/*
 * Copyright © 2024 Clyso GmbH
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

package migration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	mclient "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
	"github.com/clyso/chorus/test/app"
)

const (
	switchPartSize       = 1024
	switchWriteCount     = 500
	switchObjectType     = "binary/octet-stream"
	switchWriteHeadStart = 666 * time.Millisecond
)

func (obj testObj) put(ctx context.Context, client *mclient.Client, options mclient.PutObjectOptions) error {
	data := bytes.NewReader(obj.data)
	_, err := client.PutObject(ctx, obj.bucket, obj.name, data, data.Size(), options)
	if err != nil {
		return fmt.Errorf("unable to upload %q to %s: %w", obj.name, client.EndpointURL(), err)
	}
	return nil
}

func (obj testObj) checkAfterSwitch(t *testing.T, client *mclient.Client) {
	t.Helper()
	r := require.New(t)
	ctx := t.Context()
	endpoint := client.EndpointURL()

	// A failed request alone cannot establish that the deletion replicated.
	if obj.data == nil {
		_, err := client.StatObject(ctx, obj.bucket, obj.name, mclient.StatObjectOptions{})
		var response mclient.ErrorResponse
		r.ErrorAs(err, &response, "checking deletion of %q at %s", obj.name, endpoint)
		r.Equal(mclient.NoSuchKey, response.Code, "checking deletion of %q at %s", obj.name, endpoint)
		return
	}

	object, err := client.GetObject(ctx, obj.bucket, obj.name, mclient.GetObjectOptions{})
	r.NoError(err, "opening %q at %s", obj.name, endpoint)

	data, err := io.ReadAll(object)
	closeErr := object.Close()
	r.NoError(err, "reading %q at %s", obj.name, endpoint)
	r.NoError(closeErr, "closing %q at %s", obj.name, endpoint)
	r.Equal(obj.data, data, "contents of %q at %s", obj.name, endpoint)
}

// Keep the SDK part number and ETag together so concurrent uploads can be
// completed in object order, irrespective of the order responses arrive.
func (obj testObj) uploadPart(ctx context.Context, client *awss3.Client, uploadID *string, number int32, data []byte) (types.CompletedPart, error) {
	part, err := client.UploadPart(ctx, &awss3.UploadPartInput{
		Body:          bytes.NewReader(data),
		Bucket:        &obj.bucket,
		ContentLength: aws.Int64(int64(len(data))),
		Key:           &obj.name,
		PartNumber:    &number,
		UploadId:      uploadID,
	})
	if err != nil {
		return types.CompletedPart{}, fmt.Errorf("unable to upload part %d of %q: %w", number, obj.name, err)
	}

	return types.CompletedPart{
		PartNumber: &number,
		ETag:       part.ETag,
	}, nil
}

func (obj testObj) uploadPartsConcurrently(ctx context.Context, client *awss3.Client) error {
	upload, err := client.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{
		Bucket:      &obj.bucket,
		ContentType: aws.String(switchObjectType),
		Key:         &obj.name,
	})
	if err != nil {
		return fmt.Errorf("unable to start multipart upload of %q: %w", obj.name, err)
	}

	chunks := slices.Collect(slices.Chunk(obj.data, switchPartSize))
	parts := make([]types.CompletedPart, len(chunks))
	group, partCtx := errgroup.WithContext(ctx)
	for i, data := range chunks {
		group.Go(func() error {
			part, err := obj.uploadPart(partCtx, client, upload.UploadId, int32(i+1), data)
			if err != nil {
				return err
			}

			parts[i] = part
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}

	// Wait cancels the group context, so completion belongs to the writer.
	_, err = client.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
		Bucket:          &obj.bucket,
		Key:             &obj.name,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
		UploadId:        upload.UploadId,
	})
	return err
}

func TestApi_ZeroDowntimeSwitch(t *testing.T) {
	r := require.New(t)
	tstCtx := t.Context()
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	bucket := "switch-bucket"

	exists, err := e.MainClient.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)

	t.Log("Seeding the source bucket before starting replication")
	err = e.MainClient.MakeBucket(tstCtx, bucket, mclient.MakeBucketOptions{})
	r.NoError(err)

	obj1 := getTestObj("obj1", bucket)
	obj2 := getTestObj("photo/sept/obj2", bucket)
	obj3 := getTestObj("photo/obj3", bucket)
	obj4 := getTestObj("obj4", bucket)
	obj5 := getTestObj("obj5", bucket)
	obj6 := getTestObj("obj6", bucket)

	sourceOptions := mclient.PutObjectOptions{ContentType: switchObjectType}
	r.NoError(obj1.put(tstCtx, e.MainClient, sourceOptions))
	r.NoError(obj2.put(tstCtx, e.MainClient, sourceOptions))
	r.NoError(obj3.put(tstCtx, e.MainClient, sourceOptions))
	r.NoError(obj4.put(tstCtx, e.MainClient, sourceOptions))
	r.NoError(obj5.put(tstCtx, e.MainClient, sourceOptions))
	r.NoError(obj6.put(tstCtx, e.MainClient, sourceOptions))

	exists, err = e.MainClient.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.True(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)

	replID := &pb.ReplicationID{
		User:        user,
		FromStorage: "main",
		ToStorage:   "f1",
		FromBucket:  &bucket,
		ToBucket:    &bucket,
	}
	_, err = e.PolicyClient.AddReplication(tstCtx, &pb.AddReplicationRequest{
		Id: replID,
	})
	r.NoError(err)

	// wait until repl started
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(tstCtx, replID)
		if err != nil {
			return false
		}
		started := repl.InitObjListed > 0
		return started
	}, e.WaitLong, e.RetryLong)

	t.Log("Updating objects through Proxy while the initial migration is running")
	proxyOptions := mclient.PutObjectOptions{
		ContentType:          switchObjectType,
		DisableContentSha256: true,
	}

	obj7 := getTestObj("photo/sept/obj7", bucket)
	r.NoError(obj7.put(tstCtx, e.ProxyClient, proxyOptions))

	obj8 := getTestObj("obj8", bucket)
	r.NoError(obj8.put(tstCtx, e.ProxyClient, proxyOptions))

	obj1 = getTestObj(obj1.name, obj1.bucket)
	r.NoError(obj1.put(tstCtx, e.ProxyClient, proxyOptions))

	obj4 = getTestObj(obj4.name, obj4.bucket)
	r.NoError(obj4.put(tstCtx, e.ProxyClient, proxyOptions))

	objects := []testObj{
		obj1,
		obj2,
		obj3,
		obj4,
		obj5,
		obj6,
		obj7,
		obj8,
	}

	// check that storages are in sync
	r.Eventually(func() bool {
		exists, err := e.F1Client.BucketExists(tstCtx, bucket)
		return err == nil && exists
	}, e.WaitLong, e.RetryLong)

	r.Eventually(func() bool {
		obsf1, _ := listObjects(e.F1Client, bucket, "")
		return len(objects) == len(obsf1)
	}, e.WaitLong, e.RetryLong)

	// wait init replication is done
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(tstCtx, replID)
		if err != nil {
			return false
		}
		return repl.IsInitDone
	}, e.WaitLong, e.RetryLong)

	r.Eventually(func() bool {
		diff := replicationDiff(t, e, replID)
		return diff.IsMatch
	}, e.WaitLong, e.RetryLong)

	repl, err := e.PolicyClient.GetReplication(tstCtx, replID)
	r.NoError(err)
	r.NotNil(repl)
	t.Logf("Replication events completed %d/%d", repl.EventsDone, repl.Events)
	r.False(repl.HasSwitch)
	r.True(repl.IsInitDone)

	t.Log("Writing, deleting and uploading multipart objects while the switch starts")
	writer, writeCtx := errgroup.WithContext(tstCtx)
	writer.Go(func() error {
		for range switchWriteCount {
			if err := writeCtx.Err(); err != nil {
				return err
			}

			obj := &objects[rand.Intn(len(objects))]
			switch rand.Intn(3) {
			case 0:
				if err := e.ProxyClient.RemoveObject(writeCtx, bucket, obj.name, mclient.RemoveObjectOptions{}); err != nil {
					return fmt.Errorf("unable to remove %q during switch: %w", obj.name, err)
				}
				obj.data = nil

			case 1:
				*obj = getTestObj(obj.name, obj.bucket)
				if err := obj.put(writeCtx, e.ProxyClient, proxyOptions); err != nil {
					return err
				}

			case 2:
				*obj = getTestObj(obj.name, obj.bucket)
				if err := obj.uploadPartsConcurrently(writeCtx, e.ProxyAwsClient); err != nil {
					return err
				}
			}
		}
		return nil
	})

	time.Sleep(switchWriteHeadStart)
	_, err = e.PolicyClient.SwitchWithZeroDowntime(tstCtx, &pb.SwitchZeroDowntimeRequest{
		ReplicationId: replID,
		MultipartTtl:  durationpb.New(time.Minute),
	})
	r.NoError(err)
	t.Log("switch created", time.Now())

	repl = nil
	repls, err := e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	for i, rr := range repls.Replications {
		if *rr.Id.FromBucket == bucket && rr.Id.FromStorage == "main" && rr.Id.ToStorage == "f1" {
			repl = repls.Replications[i]
			break
		}
	}
	r.NotNil(repl)
	r.True(repl.HasSwitch)

	switchInfo, err := e.PolicyClient.GetSwitchStatus(tstCtx, replID)
	r.NoError(err)
	r.EqualValues(pb.ReplicationSwitch_IN_PROGRESS, switchInfo.LastStatus)
	r.Nil(switchInfo.DowntimeOpts)
	r.NotNil(switchInfo.LastStartedAt)
	r.EqualValues(time.Minute, switchInfo.MultipartTtl.AsDuration())
	r.True(proto.Equal(replID, switchInfo.ReplicationId))
	r.True(switchInfo.ZeroDowntime)
	r.NoError(writer.Wait(), "all writes through the switching proxy should finish")

	r.Eventually(func() bool {
		switchInfo, err = e.PolicyClient.GetSwitchStatus(tstCtx, replID)
		if err != nil {
			return false
		}
		return switchInfo.LastStatus == pb.ReplicationSwitch_DONE
	}, e.WaitLong*2, e.RetryLong)

	r.Eventually(func() bool {
		// wait for completion of multipart uploads to old storage started before switch.
		repl, err = e.PolicyClient.GetReplication(tstCtx, replID)
		if err != nil {
			return false
		}
		return repl.Events == repl.EventsDone
	}, e.WaitLong, e.RetryLong)

	r.NotNil(repl)
	r.True(repl.HasSwitch)
	r.True(repl.IsInitDone)
	r.EqualValues(repl.Events, repl.EventsDone)
	t.Log("switch done", repl.Events, repl.EventsDone)

	t.Log("Verifying each object through Proxy and directly on the destination")
	for _, object := range objects {
		object.checkAfterSwitch(t, e.ProxyClient)
		object.checkAfterSwitch(t, e.F1Client)
	}

	switchInfo, err = e.PolicyClient.GetSwitchStatus(tstCtx, replID)
	r.NoError(err)
	r.EqualValues(pb.ReplicationSwitch_DONE, switchInfo.LastStatus)
	r.Nil(switchInfo.DowntimeOpts)
	r.NotNil(switchInfo.LastStartedAt)
	r.NotNil(switchInfo.DoneAt)
	r.EqualValues(time.Minute, switchInfo.MultipartTtl.AsDuration())
	r.True(proto.Equal(replID, switchInfo.ReplicationId))
	r.True(switchInfo.ZeroDowntime)
	r.NotEmpty(switchInfo.History)
}

// Regression test for https://github.com/clyso/chorus/issues/267:
func TestApi_ZeroDowntimeSwitch_ReadDuringSwitch(t *testing.T) {
	const backlogSize = 200
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	tstCtx := t.Context()
	bucket := "switch-read-bucket"
	r := require.New(t)

	// minio-go retries 5xx responses with backoff, so a read failing during the switch
	// could be retried until the switch is done and the failure would be masked.
	// Use a dedicated proxy client with retries disabled instead of e.ProxyClient.
	proxyCreds, err := e.ProxyClient.GetCreds()
	r.NoError(err)
	noRetryProxyClient, err := mclient.New(e.ProxyClient.EndpointURL().Host, &mclient.Options{
		Creds:      credentials.NewStaticV4(proxyCreds.AccessKeyID, proxyCreds.SecretAccessKey, ""),
		Secure:     false,
		MaxRetries: 1, // single attempt, no retries
		Region:     "us-east-1",
	})
	r.NoError(err)

	// fill main bucket with init data
	r.NoError(e.MainClient.MakeBucket(tstCtx, bucket, mclient.MakeBucketOptions{}))
	syncedObj := getTestObj("synced", bucket)
	_, err = e.MainClient.PutObject(tstCtx, syncedObj.bucket, syncedObj.name, bytes.NewReader(syncedObj.data), int64(len(syncedObj.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)

	replID := &pb.ReplicationID{
		User:        user,
		FromStorage: "main",
		ToStorage:   "f1",
		FromBucket:  &bucket,
		ToBucket:    &bucket,
	}
	_, err = e.PolicyClient.AddReplication(tstCtx, &pb.AddReplicationRequest{Id: replID})
	r.NoError(err)
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(tstCtx, replID)
		if err != nil {
			return false
		}
		return repl.IsInitDone
	}, e.WaitLong, e.RetryLong)
	r.Eventually(func() bool {
		_, err := e.F1Client.StatObject(tstCtx, bucket, syncedObj.name, mclient.StatObjectOptions{})
		return err == nil
	}, e.WaitLong, e.RetryLong)

	// Keep the switch IN_PROGRESS: it completes only after the event backlog is drained, so the queue is paused again right after the switch starts.
	// If the backlog assertion below fails, the worker drained the events in the short window between Resume and Pause.
	_, err = e.PolicyClient.PauseReplication(tstCtx, replID)
	r.NoError(err)
	backlog := make([]testObj, backlogSize)
	for i := range backlog {
		backlog[i] = getTestObj(fmt.Sprintf("backlog/%d", i), bucket)
		_, err = e.ProxyClient.PutObject(tstCtx, bucket, backlog[i].name, bytes.NewReader(backlog[i].data), int64(len(backlog[i].data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
		r.NoError(err)
	}
	repl, err := e.PolicyClient.GetReplication(tstCtx, replID)
	r.NoError(err)
	r.True(repl.IsPaused)
	r.GreaterOrEqual(repl.Events-repl.EventsDone, int64(backlogSize))

	_, err = e.PolicyClient.ResumeReplication(tstCtx, replID)
	r.NoError(err)
	_, err = e.PolicyClient.SwitchWithZeroDowntime(tstCtx, &pb.SwitchZeroDowntimeRequest{
		ReplicationId: replID,
		MultipartTtl:  durationpb.New(time.Minute),
	})
	r.NoError(err)
	_, err = e.PolicyClient.PauseReplication(tstCtx, replID)
	r.NoError(err)

	switchInfo, err := e.PolicyClient.GetSwitchStatus(tstCtx, replID)
	r.NoError(err)
	r.EqualValues(pb.ReplicationSwitch_IN_PROGRESS, switchInfo.LastStatus)
	repl, err = e.PolicyClient.GetReplication(tstCtx, replID)
	r.NoError(err)
	r.True(repl.IsPaused)
	r.Positive(repl.Events-repl.EventsDone, "event backlog was drained before the queue was paused: switch can complete before reads")
	t.Log("unprocessed events during switch", repl.Events-repl.EventsDone)

	// object written before the switch with its event still in the paused queue.
	// Take the last one: the queue is FIFO, so it is the least likely to be processed in the resume window.
	notReplicatedObj := backlog[backlogSize-1]
	_, err = e.MainClient.StatObject(tstCtx, bucket, notReplicatedObj.name, mclient.StatObjectOptions{})
	r.NoError(err, "backlog object must be in the old storage")
	_, err = e.F1Client.StatObject(tstCtx, bucket, notReplicatedObj.name, mclient.StatObjectOptions{})
	r.Error(err, "backlog object must not be replicated to the new storage yet")

	// write during the switch: it goes to the new storage
	newObj := getTestObj("new", bucket)
	_, err = e.ProxyClient.PutObject(tstCtx, newObj.bucket, newObj.name, bytes.NewReader(newObj.data), int64(len(newObj.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.NoError(err)
	_, err = e.F1Client.StatObject(tstCtx, bucket, newObj.name, mclient.StatObjectOptions{})
	r.NoError(err, "object written during the switch must be in the new storage")
	_, err = e.MainClient.StatObject(tstCtx, bucket, newObj.name, mclient.StatObjectOptions{})
	r.Error(err, "object written during the switch must not be in the old storage")

	// read through proxy during the switch
	tests := []struct {
		name string
		obj  testObj
	}{
		{name: "replicated before switch", obj: syncedObj},
		{name: "not yet replicated: served from old storage", obj: notReplicatedObj},
		{name: "written during switch: served from new storage", obj: newObj},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			info, err := noRetryProxyClient.StatObject(tstCtx, bucket, tt.obj.name, mclient.StatObjectOptions{})
			r.NoError(err)
			r.EqualValues(len(tt.obj.data), info.Size)

			objData, err := noRetryProxyClient.GetObject(tstCtx, bucket, tt.obj.name, mclient.GetObjectOptions{})
			r.NoError(err)
			objBytes, err := io.ReadAll(objData)
			r.NoError(err)
			r.True(bytes.Equal(tt.obj.data, objBytes))
		})
	}
	// list works during the switch. Object writes do not increment the bucket version,
	// so list is routed to the new storage and does not show not yet replicated objects.
	// This is current behaviour, not a requirement, so it is not asserted.
	listed, err := listObjects(noRetryProxyClient, bucket, "")
	r.NoError(err)
	r.Contains(listed, syncedObj.name)
	r.Contains(listed, newObj.name)

	// switch is still in progress: all reads above were done during the switch
	switchInfo, err = e.PolicyClient.GetSwitchStatus(tstCtx, replID)
	r.NoError(err)
	r.EqualValues(pb.ReplicationSwitch_IN_PROGRESS, switchInfo.LastStatus)

	// drain backlog and let the switch finish
	_, err = e.PolicyClient.ResumeReplication(tstCtx, replID)
	r.NoError(err)
	r.Eventually(func() bool {
		switchInfo, err = e.PolicyClient.GetSwitchStatus(tstCtx, replID)
		if err != nil {
			return false
		}
		return switchInfo.LastStatus == pb.ReplicationSwitch_DONE
	}, e.WaitLong*2, e.RetryLong)
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(tstCtx, replID)
		if err != nil {
			return false
		}
		return repl.Events == repl.EventsDone
	}, e.WaitLong, e.RetryLong)

	// objects read during the switch are in the new storage
	for _, tt := range tests {
		objData, err := e.F1Client.GetObject(tstCtx, bucket, tt.obj.name, mclient.GetObjectOptions{})
		r.NoError(err, tt.obj.name)
		objBytes, err := io.ReadAll(objData)
		r.NoError(err, tt.obj.name)
		r.True(bytes.Equal(tt.obj.data, objBytes), tt.obj.name)
	}
}

func TestApi_switch_multipart(t *testing.T) {
	r := require.New(t)
	tstCtx := t.Context()
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	bucket := "switch-bucket-multipart"

	exists, err := e.MainClient.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)

	t.Log("Seeding the source bucket before starting replication")
	err = e.MainClient.MakeBucket(tstCtx, bucket, mclient.MakeBucketOptions{})
	r.NoError(err)

	obj1 := getTestObj("obj1", bucket)
	obj2 := getTestObj("photo/sept/obj2", bucket)
	obj3 := getTestObj("photo/obj3", bucket)
	obj4 := getTestObj("obj4", bucket)

	sourceOptions := mclient.PutObjectOptions{ContentType: switchObjectType}
	r.NoError(obj1.put(tstCtx, e.MainClient, sourceOptions))
	r.NoError(obj2.put(tstCtx, e.MainClient, sourceOptions))
	r.NoError(obj3.put(tstCtx, e.MainClient, sourceOptions))
	r.NoError(obj4.put(tstCtx, e.MainClient, sourceOptions))

	exists, err = e.MainClient.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.True(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)

	replID := &pb.ReplicationID{
		User:        user,
		FromBucket:  &bucket,
		FromStorage: "main",
		ToStorage:   "f1",
		ToBucket:    &bucket,
	}
	_, err = e.PolicyClient.AddReplication(tstCtx, &pb.AddReplicationRequest{
		Id: replID,
	})
	r.NoError(err)

	// wait until repl started
	r.Eventually(func() bool {
		repl, err := e.PolicyClient.GetReplication(tstCtx, replID)
		if err != nil {
			return false
		}
		started := repl.InitObjListed > 0
		return started
	}, e.WaitLong, e.RetryLong)

	t.Log("Updating objects through Proxy while the initial migration is running")
	proxyOptions := mclient.PutObjectOptions{
		ContentType:          switchObjectType,
		DisableContentSha256: true,
	}

	obj7 := getTestObj("photo/sept/obj7", bucket)
	r.NoError(obj7.put(tstCtx, e.ProxyClient, proxyOptions))

	obj4 = getTestObj(obj4.name, obj4.bucket)
	r.NoError(obj4.put(tstCtx, e.ProxyClient, proxyOptions))

	// check that storages are in sync
	r.Eventually(func() bool {
		exists, err := e.F1Client.BucketExists(tstCtx, bucket)
		return err == nil && exists
	}, e.WaitLong, e.RetryLong)

	f1Stream, err := e.PolicyClient.StreamReplication(tstCtx, replID)
	r.NoError(err)
	defer f1Stream.CloseSend()
	r.Eventually(func() bool {
		m, err := f1Stream.Recv()
		if err != nil {
			return false
		}
		return m.IsInitDone
	}, e.WaitLong, e.RetryLong)

	r.Eventually(func() bool {
		diff := replicationDiff(t, e, replID)
		return diff.IsMatch
	}, e.WaitLong, e.RetryLong)

	t.Log("Starting a multipart upload that will span the switch")
	obj4 = getTestObj(obj4.name, obj4.bucket)
	objects := []testObj{
		obj1,
		obj2,
		obj3,
		obj4,
		obj7,
	}

	upload, err := e.ProxyAwsClient.CreateMultipartUpload(tstCtx, &awss3.CreateMultipartUploadInput{
		Bucket:      &bucket,
		ContentType: aws.String(switchObjectType),
		Key:         &obj4.name,
	})
	r.NoError(err)

	chunks := slices.Collect(slices.Chunk(obj4.data, switchPartSize))
	r.GreaterOrEqual(len(chunks), 3, "the test needs parts on both sides of the switch")
	parts := make([]types.CompletedPart, len(chunks))
	for i, data := range chunks {
		if i == len(chunks)/2 {
			t.Log("Starting the switch halfway through the upload")
			_, err = e.PolicyClient.SwitchWithZeroDowntime(tstCtx, &pb.SwitchZeroDowntimeRequest{
				ReplicationId: replID,
				MultipartTtl:  durationpb.New(time.Minute),
			})
			r.NoError(err)
		}

		parts[i], err = obj4.uploadPart(tstCtx, e.ProxyAwsClient, upload.UploadId, int32(i+1), data)
		r.NoError(err)
	}

	_, err = e.ProxyAwsClient.CompleteMultipartUpload(tstCtx, &awss3.CompleteMultipartUploadInput{
		Bucket:          &bucket,
		Key:             &obj4.name,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
		UploadId:        upload.UploadId,
	})
	r.NoError(err)

	r.Eventually(func() bool {
		switchInfo, err := e.PolicyClient.GetSwitchStatus(tstCtx, replID)
		if err != nil {
			return false
		}
		return switchInfo.LastStatus == pb.ReplicationSwitch_DONE
	}, e.WaitLong*2, e.RetryLong)

	r.Eventually(func() bool {
		// wait for completion of multipart uploads to old storage started before switch.
		repl, err := e.PolicyClient.GetReplication(tstCtx, replID)
		if err != nil {
			return false
		}
		return repl.Events == repl.EventsDone
	}, e.WaitLong, e.RetryLong)

	t.Log("Verifying each object through Proxy and directly on the destination")
	for _, object := range objects {
		object.checkAfterSwitch(t, e.ProxyClient)
		object.checkAfterSwitch(t, e.F1Client)
	}
}

type multipartReplicationCase struct {
	name        string
	bucketLevel bool
}

// TestApi_ZeroDowntimeSwitch_WaitsForPreSwitchMultipart checks that zero-downtime
// switch does not complete while a multipart upload started on the old storage
// before the switch is still open (bounded by multipart_ttl).
func TestApi_ZeroDowntimeSwitch_WaitsForPreSwitchMultipart(t *testing.T) {
	tests := []multipartReplicationCase{
		{
			name:        "bucket-level",
			bucketLevel: true,
		},
		{name: "user-level"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := require.New(t)
			e := app.SetupEmbedded(t, workerConf, proxyConf)
			ctx := t.Context()
			bucket := "switch-pre-mpu-" + tt.name

			r.NoError(e.MainClient.MakeBucket(ctx, bucket, mclient.MakeBucketOptions{}))
			replID := &pb.ReplicationID{
				User:        user,
				FromStorage: "main",
				ToStorage:   "f1",
			}
			if tt.bucketLevel {
				replID.FromBucket = &bucket
				replID.ToBucket = &bucket
			}
			_, err := e.PolicyClient.AddReplication(ctx, &pb.AddReplicationRequest{Id: replID})
			r.NoError(err)
			r.Eventually(func() bool {
				repl, err := e.PolicyClient.GetReplication(ctx, replID)
				return err == nil && repl.IsInitDone
			}, e.WaitLong, e.RetryLong)

			// start multipart upload through proxy before switch: it lives on old storage
			obj := getTestObj("mpu-obj", bucket)
			half := len(obj.data) / 2
			upload, err := e.ProxyAwsClient.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{
				Bucket:      &bucket,
				ContentType: aws.String(switchObjectType),
				Key:         &obj.name,
			})
			r.NoError(err)

			part1, err := obj.uploadPart(ctx, e.ProxyAwsClient, upload.UploadId, 1, obj.data[:half])
			r.NoError(err)

			// start switch with multipart TTL much longer than test duration
			_, err = e.PolicyClient.SwitchWithZeroDowntime(ctx, &pb.SwitchZeroDowntimeRequest{
				ReplicationId: replID,
				MultipartTtl:  durationpb.New(time.Hour),
			})
			r.NoError(err)

			// switch must wait for multipart upload started before switch.
			// e.WaitShort spans many worker SwitchRetryInterval periods.
			r.Never(func() bool {
				switchInfo, err := e.PolicyClient.GetSwitchStatus(ctx, replID)
				return err == nil && switchInfo.LastStatus == pb.ReplicationSwitch_DONE
			}, e.WaitShort, e.RetryLong, "switch completed while multipart upload started before switch is still open on old storage")

			// finish upload through proxy after switch was started
			part2, err := obj.uploadPart(ctx, e.ProxyAwsClient, upload.UploadId, 2, obj.data[half:])
			r.NoError(err)

			_, err = e.ProxyAwsClient.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
				Bucket: &bucket,
				Key:    &obj.name,
				MultipartUpload: &types.CompletedMultipartUpload{
					Parts: []types.CompletedPart{
						part1,
						part2,
					},
				},
				UploadId: upload.UploadId,
			})
			r.NoError(err)

			// switch is done after upload completion
			r.Eventually(func() bool {
				switchInfo, err := e.PolicyClient.GetSwitchStatus(ctx, replID)
				return err == nil && switchInfo.LastStatus == pb.ReplicationSwitch_DONE
			}, e.WaitLong, e.RetryLong)

			// object is available through proxy and in new storage
			clients := []*mclient.Client{
				e.ProxyClient,
				e.F1Client,
			}
			for _, client := range clients {
				r.Eventually(func() bool {
					objData, err := client.GetObject(ctx, bucket, obj.name, mclient.GetObjectOptions{})
					if err != nil {
						return false
					}

					objBytes, readErr := io.ReadAll(objData)
					closeErr := objData.Close()
					return readErr == nil && closeErr == nil && bytes.Equal(obj.data, objBytes)
				}, e.WaitLong, e.RetryLong, client.EndpointURL().String())
			}
		})
	}
}

func TestApi_scheduled_switch(t *testing.T) {
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	tstCtx := t.Context()
	var (
		bucket = "switch-bucket-scheduled"
	)

	r := require.New(t)
	exists, err := e.MainClient.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)

	// fill main bucket with init data
	err = e.MainClient.MakeBucket(tstCtx, bucket, mclient.MakeBucketOptions{})
	r.NoError(err)

	obj1 := getTestObj("obj1", bucket)
	_, err = e.MainClient.PutObject(tstCtx, obj1.bucket, obj1.name, bytes.NewReader(obj1.data), int64(len(obj1.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)
	obj2 := getTestObj("photo/sept/obj2", bucket)
	_, err = e.MainClient.PutObject(tstCtx, obj2.bucket, obj2.name, bytes.NewReader(obj2.data), int64(len(obj2.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)
	obj3 := getTestObj("photo/obj3", bucket)
	_, err = e.MainClient.PutObject(tstCtx, obj3.bucket, obj3.name, bytes.NewReader(obj3.data), int64(len(obj3.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)
	obj4 := getTestObj("obj4", bucket)
	_, err = e.MainClient.PutObject(tstCtx, obj4.bucket, obj4.name, bytes.NewReader(obj4.data), int64(len(obj4.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)

	exists, err = e.MainClient.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.True(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)

	replID := &pb.ReplicationID{
		User:        user,
		FromBucket:  &bucket,
		ToBucket:    &bucket,
		FromStorage: "main",
		ToStorage:   "f1",
	}
	_, err = e.PolicyClient.AddReplication(tstCtx, &pb.AddReplicationRequest{
		Id: replID,
	})
	r.NoError(err)
	var repl *pb.Replication
	repls, err := e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(repls.Replications, 1)
	repl = repls.Replications[0]
	r.False(repl.HasSwitch)
	r.False(repl.IsArchived)

	// wait until repl started
	r.Eventually(func() bool {
		repls, err := e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
		if err != nil {
			return false
		}
		started := false
		for _, repl := range repls.Replications {
			if repl.Id.ToStorage == "f1" {
				started = started || (repl.InitObjListed > 0)
			}
		}
		return started
	}, e.WaitLong, e.RetryLong)

	// perform updates after migration started
	obj7 := getTestObj("photo/sept/obj7", bucket)
	_, err = e.ProxyClient.PutObject(tstCtx, obj7.bucket, obj7.name, bytes.NewReader(obj7.data), int64(len(obj7.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.NoError(err)

	obj4 = getTestObj(obj4.name, obj4.bucket)
	_, err = e.ProxyClient.PutObject(tstCtx, obj4.bucket, obj4.name, bytes.NewReader(obj4.data), int64(len(obj4.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.NoError(err)

	// start scheduled switch on init done:
	_, err = e.PolicyClient.SwitchWithDowntime(tstCtx, &pb.SwitchDowntimeRequest{
		ReplicationId: replID,
		DowntimeOpts: &pb.SwitchDowntimeOpts{
			StartOnInitDone:     true,
			SkipBucketCheck:     true,
			ContinueReplication: false,
		},
	})
	r.NoError(err)

	// check that replication policy now has linked switch
	repls, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(repls.Replications, 1)
	repl = repls.Replications[0]
	r.True(repl.HasSwitch)
	r.False(repl.IsArchived)

	// wait until switch is in progress
	r.Eventually(func() bool {
		switchInfo, err := e.PolicyClient.GetSwitchStatus(tstCtx, replID)
		if err != nil {
			return false
		}
		return switchInfo.LastStatus > pb.ReplicationSwitch_NOT_STARTED
	}, e.WaitLong, e.RetryLong)

	//check that bucket is blocked
	_, err = e.ProxyClient.PutObject(tstCtx, obj4.bucket, obj4.name, bytes.NewReader(obj4.data), int64(len(obj4.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.Error(err)

	// wait for switch to be done
	r.Eventually(func() bool {
		switchInfo, err := e.PolicyClient.GetSwitchStatus(tstCtx, replID)
		if err != nil {
			return false
		}
		return switchInfo.LastStatus == pb.ReplicationSwitch_DONE
	}, e.WaitLong*2, e.RetryLong)
	// check that data is in sync
	diff := replicationDiff(t, e, replID)
	r.True(diff.IsMatch)

	var objects = []testObj{obj1, obj2, obj3, obj4, obj7}
	for _, object := range objects {
		// f1 equal to actual data
		objData, err := e.ProxyClient.GetObject(tstCtx, bucket, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err := io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
		objData, err = e.F1Client.GetObject(tstCtx, bucket, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err = io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
	}

	//check that writes unblocked and now routed to f1
	// update obj1
	obj1 = getTestObj(obj1.name, obj1.bucket)
	_, err = e.ProxyClient.PutObject(tstCtx, obj1.bucket, obj1.name, bytes.NewReader(obj1.data), int64(len(obj1.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.NoError(err)
	objects[0] = obj1

	// now updates only in f1:
	diff = replicationDiff(t, e, replID)
	r.False(diff.IsMatch)
	// obj1 is different
	r.Len(diff.Differ, 1)
	r.Equal(obj1.name, diff.Differ[0])
	r.Empty(diff.MissTo)
	r.Empty(diff.MissFrom)

	for _, object := range objects {
		// check against source
		objData, err := e.ProxyClient.GetObject(tstCtx, bucket, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err := io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
		objData, err = e.F1Client.GetObject(tstCtx, bucket, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err = io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
		// in main obj1 is old
		objData, err = e.MainClient.GetObject(tstCtx, bucket, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err = io.ReadAll(objData)
		r.NoError(err)
		if object.name == obj1.name {
			r.False(bytes.Equal(object.data, objBytes), object.name)
		} else {
			r.True(bytes.Equal(object.data, objBytes), object.name)
		}
	}

	// check that replication is archived
	repls, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(repls.Replications, 1)
	repl = repls.Replications[0]
	r.True(repl.HasSwitch)
	r.True(repl.IsInitDone)
	r.True(repl.IsArchived)
	r.EqualValues(repl.Events, repl.EventsDone)

}

func TestApi_scheduled_switch_continue_replication(t *testing.T) {
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	tstCtx := t.Context()
	var (
		bucket = "switch-bucket-scheduled-continue"
	)

	r := require.New(t)
	exists, err := e.MainClient.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)

	// fill main bucket with init data
	err = e.MainClient.MakeBucket(tstCtx, bucket, mclient.MakeBucketOptions{})
	r.NoError(err)

	obj1 := getTestObj("obj1", bucket)
	_, err = e.MainClient.PutObject(tstCtx, obj1.bucket, obj1.name, bytes.NewReader(obj1.data), int64(len(obj1.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)
	obj2 := getTestObj("photo/sept/obj2", bucket)
	_, err = e.MainClient.PutObject(tstCtx, obj2.bucket, obj2.name, bytes.NewReader(obj2.data), int64(len(obj2.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)
	obj3 := getTestObj("photo/obj3", bucket)
	_, err = e.MainClient.PutObject(tstCtx, obj3.bucket, obj3.name, bytes.NewReader(obj3.data), int64(len(obj3.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)
	obj4 := getTestObj("obj4", bucket)
	_, err = e.MainClient.PutObject(tstCtx, obj4.bucket, obj4.name, bytes.NewReader(obj4.data), int64(len(obj4.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)

	exists, err = e.MainClient.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.True(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket)
	r.NoError(err)
	r.False(exists)

	replID := &pb.ReplicationID{
		User:        user,
		FromBucket:  &bucket,
		ToBucket:    &bucket,
		FromStorage: "main",
		ToStorage:   "f1",
	}
	_, err = e.PolicyClient.AddReplication(tstCtx, &pb.AddReplicationRequest{
		Id: replID,
	})
	r.NoError(err)
	var repl *pb.Replication
	repls, err := e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(repls.Replications, 1)
	repl = repls.Replications[0]
	r.False(repl.HasSwitch)
	r.False(repl.IsArchived)

	// wait until repl started
	r.Eventually(func() bool {
		repls, err := e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
		if err != nil {
			return false
		}
		started := false
		for _, repl := range repls.Replications {
			if repl.Id.ToStorage == "f1" {
				started = started || (repl.InitObjListed > 0)
			}
		}
		return started
	}, e.WaitLong, e.RetryLong)

	// perform updates after migration started
	obj7 := getTestObj("photo/sept/obj7", bucket)
	_, err = e.ProxyClient.PutObject(tstCtx, obj7.bucket, obj7.name, bytes.NewReader(obj7.data), int64(len(obj7.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.NoError(err)

	obj4 = getTestObj(obj4.name, obj4.bucket)
	_, err = e.ProxyClient.PutObject(tstCtx, obj4.bucket, obj4.name, bytes.NewReader(obj4.data), int64(len(obj4.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.NoError(err)

	// start scheduled switch on init done with continue replication:
	_, err = e.PolicyClient.SwitchWithDowntime(tstCtx, &pb.SwitchDowntimeRequest{
		ReplicationId: replID,
		DowntimeOpts: &pb.SwitchDowntimeOpts{
			StartOnInitDone:     true,
			SkipBucketCheck:     true,
			ContinueReplication: true, // continue replication after switch
		},
	})
	r.NoError(err)

	// check that replication policy now has linked switch
	repls, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(repls.Replications, 1)
	repl = repls.Replications[0]
	r.True(repl.HasSwitch)
	r.False(repl.IsArchived)

	// wait until switch is in progress
	r.Eventually(func() bool {
		switchInfo, err := e.PolicyClient.GetSwitchStatus(tstCtx, replID)
		if err != nil {
			return false
		}
		return switchInfo.LastStatus > pb.ReplicationSwitch_NOT_STARTED
	}, e.WaitLong, e.RetryLong)

	//check that bucket is blocked
	_, err = e.ProxyClient.PutObject(tstCtx, obj4.bucket, obj4.name, bytes.NewReader(obj4.data), int64(len(obj4.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.Error(err)

	// wait for switch to be done
	r.Eventually(func() bool {
		switchInfo, err := e.PolicyClient.GetSwitchStatus(tstCtx, replID)
		if err != nil {
			return false
		}
		return switchInfo.LastStatus == pb.ReplicationSwitch_DONE
	}, e.WaitLong*2, e.RetryLong)
	// check that data is in sync
	diff := replicationDiff(t, e, replID)
	r.True(diff.IsMatch)

	var objects = []testObj{obj1, obj2, obj3, obj4, obj7}
	for _, object := range objects {
		// f1 equal to actual data
		objData, err := e.ProxyClient.GetObject(tstCtx, bucket, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err := io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
		objData, err = e.F1Client.GetObject(tstCtx, bucket, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err = io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
	}

	//check that writes unblocked and now routed to f1
	// update obj1
	obj1 = getTestObj(obj1.name, obj1.bucket)
	_, err = e.ProxyClient.PutObject(tstCtx, obj1.bucket, obj1.name, bytes.NewReader(obj1.data), int64(len(obj1.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.NoError(err)
	objects[0] = obj1

	// check that there is new replication to previous main
	repls, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(repls.Replications, 2)

	replPrev, replNew := repls.Replications[0], repls.Replications[1]
	if !replPrev.IsArchived {
		replPrev, replNew = replNew, replPrev
	}
	// validate prev replication
	r.True(replPrev.IsArchived)
	r.NotNil(replPrev.ArchivedAt)
	r.True(replPrev.HasSwitch)
	r.True(replPrev.IsInitDone)
	r.EqualValues(replPrev.Events, replPrev.EventsDone)
	r.EqualValues(replPrev.Id.FromStorage, "main")
	r.EqualValues(replPrev.Id.ToStorage, "f1")
	r.EqualValues(*replPrev.Id.FromBucket, bucket)
	r.EqualValues(replPrev.Id.User, user)
	// validate new replication
	r.False(replNew.IsArchived)
	r.True(replNew.IsInitDone)
	r.True(replNew.HasSwitch)
	r.EqualValues(replNew.Id.FromStorage, "f1")
	r.EqualValues(replNew.Id.ToStorage, "main")
	r.EqualValues(*replNew.Id.FromBucket, bucket)
	r.EqualValues(replNew.Id.User, user)

	// wait until new replication catch up
	r.Eventually(func() bool {
		repls, err := e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
		if err != nil {
			return false
		}
		for _, rr := range repls.Replications {
			if rr.IsArchived {
				continue
			}
			return rr.Events == rr.EventsDone && rr.Events > 0
		}
		return false
	}, e.WaitLong, e.RetryLong)

	// now f1 and main are in sync again
	diff = replicationDiff(t, e, replID)
	r.True(diff.IsMatch)

	for _, object := range objects {
		// check against source
		objData, err := e.ProxyClient.GetObject(tstCtx, bucket, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err := io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
		objData, err = e.F1Client.GetObject(tstCtx, bucket, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err = io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
		// in main obj1 is old
		objData, err = e.MainClient.GetObject(tstCtx, bucket, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err = io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
	}
	switchInfo, err := e.PolicyClient.GetSwitchStatus(tstCtx, replID)
	r.NoError(err)
	r.True(proto.Equal(replID, switchInfo.ReplicationId))
	r.EqualValues(pb.ReplicationSwitch_DONE, switchInfo.LastStatus)
}

func Test_User_switch(t *testing.T) {
	e := app.SetupEmbedded(t, workerConf, proxyConf)
	tstCtx := t.Context()
	var (
		bucket1 = "user-switch-1"
		bucket2 = "user-switch-2"
	)

	r := require.New(t)
	exists, err := e.MainClient.BucketExists(tstCtx, bucket1)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket1)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket1)
	r.NoError(err)
	r.False(exists)
	exists, err = e.MainClient.BucketExists(tstCtx, bucket2)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket2)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket2)
	r.NoError(err)
	r.False(exists)

	replID := &pb.ReplicationID{
		User:        user,
		FromStorage: "main",
		ToStorage:   "f1",
	}
	_, err = e.PolicyClient.GetReplication(tstCtx, replID)
	r.Error(err)

	// fill main buckets with init data
	err = e.MainClient.MakeBucket(tstCtx, bucket1, mclient.MakeBucketOptions{})
	r.NoError(err)
	// bucket1: obj1, obj2, obj3
	obj1 := getTestObj("obj1", bucket1)
	_, err = e.MainClient.PutObject(tstCtx, obj1.bucket, obj1.name, bytes.NewReader(obj1.data), int64(len(obj1.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)
	obj2 := getTestObj("photo/sept/obj2", bucket1)
	_, err = e.MainClient.PutObject(tstCtx, obj2.bucket, obj2.name, bytes.NewReader(obj2.data), int64(len(obj2.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)
	obj3 := getTestObj("photo/obj3", bucket1)
	_, err = e.MainClient.PutObject(tstCtx, obj3.bucket, obj3.name, bytes.NewReader(obj3.data), int64(len(obj3.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)

	err = e.MainClient.MakeBucket(tstCtx, bucket2, mclient.MakeBucketOptions{})
	r.NoError(err)
	// bucket2: obj1 (same as in bucket1),  obj4
	_, err = e.MainClient.PutObject(tstCtx, bucket2, obj1.name, bytes.NewReader(obj1.data), int64(len(obj1.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)
	obj4 := getTestObj("photo/obj3", bucket2)
	_, err = e.MainClient.PutObject(tstCtx, obj4.bucket, obj4.name, bytes.NewReader(obj4.data), int64(len(obj4.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	r.NoError(err)

	// check buckets exists only in main
	exists, err = e.MainClient.BucketExists(tstCtx, bucket1)
	r.NoError(err)
	r.True(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket1)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket1)
	r.NoError(err)
	r.False(exists)
	exists, err = e.MainClient.BucketExists(tstCtx, bucket2)
	r.NoError(err)
	r.True(exists)
	exists, err = e.F1Client.BucketExists(tstCtx, bucket2)
	r.NoError(err)
	r.False(exists)
	exists, err = e.F2Client.BucketExists(tstCtx, bucket2)
	r.NoError(err)
	r.False(exists)

	// create replication for user
	_, err = e.PolicyClient.AddReplication(tstCtx, &pb.AddReplicationRequest{
		Id: replID,
	})
	r.NoError(err)
	// get replication from list
	repls, err := e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{})
	r.NoError(err)
	r.Len(repls.Replications, 1)
	userRepl := repls.Replications[0]
	r.False(userRepl.HasSwitch)
	r.False(userRepl.IsArchived)

	repls, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{
		HideUserReplications:   false,
		HideBucketReplications: true,
	})
	r.NoError(err)
	r.Len(repls.Replications, 1)
	repls, err = e.PolicyClient.ListReplications(tstCtx, &pb.ListReplicationsRequest{
		HideUserReplications:   true,
		HideBucketReplications: false,
	})
	r.NoError(err)
	r.Len(repls.Replications, 0)

	// get replication by id
	repl, err := e.PolicyClient.GetReplication(tstCtx, replID)
	r.NoError(err)
	r.EqualValues(user, repl.Id.User)
	r.EqualValues("main", repl.Id.FromStorage)
	r.EqualValues("f1", repl.Id.ToStorage)
	r.Nil(repl.Id.FromBucket)
	r.Nil(repl.Id.ToBucket)
	r.False(repl.HasSwitch)
	r.False(repl.IsArchived)
	r.NotNil(repl.CreatedAt)

	// wait until repl started
	r.Eventually(func() bool {
		repl, err = e.PolicyClient.GetReplication(tstCtx, replID)
		if err != nil {
			return false
		}
		return repl.InitObjListed > 0
	}, e.WaitLong, e.RetryLong)

	// perform updates after migration started

	// bucket1: obj1, obj2, obj3  + obj5 (new) + obj3 (updated) - obj2 (deleted)
	obj5 := getTestObj("photo/sept/obj5", bucket1)
	_, err = e.ProxyClient.PutObject(tstCtx, obj5.bucket, obj5.name, bytes.NewReader(obj5.data), int64(len(obj5.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.NoError(err)
	obj3 = getTestObj("photo/obj3", bucket1)
	_, err = e.ProxyClient.PutObject(tstCtx, obj3.bucket, obj3.name, bytes.NewReader(obj3.data), int64(len(obj3.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream"})
	err = e.ProxyClient.RemoveObject(tstCtx, bucket1, obj2.name, mclient.RemoveObjectOptions{})
	r.NoError(err)

	// bucket2: obj1 (same as in bucket1),  obj4  + obj6 (new)
	obj6 := getTestObj("photo/sept/obj6", bucket2)
	_, err = e.ProxyClient.PutObject(tstCtx, obj6.bucket, obj6.name, bytes.NewReader(obj6.data), int64(len(obj6.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.NoError(err)
	r.NoError(err)

	// start scheduled switch on init done:
	_, err = e.PolicyClient.SwitchWithDowntime(tstCtx, &pb.SwitchDowntimeRequest{
		ReplicationId: replID,
		DowntimeOpts: &pb.SwitchDowntimeOpts{
			StartOnInitDone:     true,
			SkipBucketCheck:     true,
			ContinueReplication: false,
		},
	})
	r.NoError(err)

	// check that replication policy now has linked switch
	repl, err = e.PolicyClient.GetReplication(tstCtx, replID)
	r.NoError(err)
	r.True(repl.HasSwitch)
	r.False(repl.IsArchived)

	// wait until switch is in progress
	r.Eventually(func() bool {
		switchInfo, err := e.PolicyClient.GetSwitchStatus(tstCtx, replID)
		if err != nil {
			return false
		}
		return switchInfo.LastStatus > pb.ReplicationSwitch_NOT_STARTED
	}, e.WaitLong, e.RetryLong)

	//check that bucket1 is blocked
	_, err = e.ProxyClient.PutObject(tstCtx, bucket1, obj4.name, bytes.NewReader(obj4.data), int64(len(obj4.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.Error(err)
	//check that bucket2 is blocked
	_, err = e.ProxyClient.PutObject(tstCtx, bucket2, obj4.name, bytes.NewReader(obj4.data), int64(len(obj4.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.Error(err)

	// wait for switch to be done
	r.Eventually(func() bool {
		switchInfo, err := e.PolicyClient.GetSwitchStatus(tstCtx, replID)
		if err != nil {
			return false
		}
		return switchInfo.LastStatus == pb.ReplicationSwitch_DONE
	}, e.WaitLong*2, e.RetryLong)

	// check that all events are processed
	repl, err = e.PolicyClient.GetReplication(tstCtx, replID)
	r.NoError(err)
	r.True(repl.HasSwitch)
	r.True(repl.IsInitDone)
	r.EqualValues(repl.Events, repl.EventsDone)

	// check that data is in sync
	b1ID := proto.Clone(replID).(*pb.ReplicationID)
	b1ID.ToBucket = &bucket1
	b1ID.FromBucket = &bucket1
	diff := replicationDiff(t, e, b1ID)
	r.True(diff.IsMatch)
	b2ID := proto.Clone(replID).(*pb.ReplicationID)
	b2ID.ToBucket = &bucket2
	b2ID.FromBucket = &bucket2
	diff = replicationDiff(t, e, b2ID)
	r.True(diff.IsMatch)

	// bucket1: obj1,  obj3  obj5
	var objects = []testObj{obj1, obj3, obj5}
	for _, object := range objects {
		// f1 equal to actual data
		objData, err := e.ProxyClient.GetObject(tstCtx, bucket1, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err := io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
		objData, err = e.F1Client.GetObject(tstCtx, bucket1, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err = io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
		objData, err = e.MainClient.GetObject(tstCtx, bucket1, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err = io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
	}
	b1ObjF1, err := listObjects(e.F1Client, bucket1, "")
	r.NoError(err)
	r.Len(b1ObjF1, 3)
	b1ObjM, err := listObjects(e.MainClient, bucket1, "")
	r.NoError(err)
	r.Len(b1ObjM, 3)
	b1ObjP, err := listObjects(e.ProxyClient, bucket1, "")
	r.NoError(err)
	r.Len(b1ObjP, 3)
	r.ElementsMatch(b1ObjF1, b1ObjM)

	// bucket2: obj1 (same as in bucket1),  obj4  + obj6 (new)
	objects = []testObj{obj1, obj4, obj6}
	for _, object := range objects {
		// f1 equal to actual data
		objData, err := e.ProxyClient.GetObject(tstCtx, bucket2, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err := io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
		objData, err = e.F1Client.GetObject(tstCtx, bucket2, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err = io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
		objData, err = e.MainClient.GetObject(tstCtx, bucket2, object.name, mclient.GetObjectOptions{})
		r.NoError(err, object.name)
		objBytes, err = io.ReadAll(objData)
		r.NoError(err)
		r.True(bytes.Equal(object.data, objBytes), object.name)
	}
	b2ObjF1, err := listObjects(e.F1Client, bucket2, "")
	r.NoError(err)
	r.Len(b2ObjF1, 3)
	b2ObjM, err := listObjects(e.MainClient, bucket2, "")
	r.NoError(err)
	r.Len(b2ObjM, 3)
	b2ObjP, err := listObjects(e.ProxyClient, bucket2, "")
	r.NoError(err)
	r.Len(b2ObjP, 3)
	r.ElementsMatch(b2ObjF1, b2ObjM)

	//check that writes unblocked and now routed to f1
	obj7 := getTestObj("obj7", bucket2)
	_, err = e.ProxyClient.PutObject(tstCtx, obj7.bucket, obj7.name, bytes.NewReader(obj7.data), int64(len(obj7.data)), mclient.PutObjectOptions{ContentType: "binary/octet-stream", DisableContentSha256: true})
	r.NoError(err)
	// obj only in f1
	objData, err := e.ProxyClient.GetObject(tstCtx, bucket2, obj7.name, mclient.GetObjectOptions{})
	r.NoError(err)
	objBytes, err := io.ReadAll(objData)
	r.NoError(err)
	r.True(bytes.Equal(obj7.data, objBytes))
	objData, err = e.F1Client.GetObject(tstCtx, bucket2, obj7.name, mclient.GetObjectOptions{})
	r.NoError(err)
	objBytes, err = io.ReadAll(objData)
	r.NoError(err)
	r.True(bytes.Equal(obj7.data, objBytes))
	// not in main
	objData, err = e.MainClient.GetObject(tstCtx, bucket2, obj7.name, mclient.GetObjectOptions{})
	r.NoError(err)
	objBytes, err = io.ReadAll(objData)
	r.Error(err)

	// check that replication is archived
	repl, err = e.PolicyClient.GetReplication(tstCtx, replID)
	r.NoError(err)
	r.True(repl.HasSwitch)
	r.True(repl.IsInitDone)
	r.True(repl.IsArchived)
	r.EqualValues(repl.Events, repl.EventsDone)
}
