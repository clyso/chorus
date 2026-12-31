/*
 * Copyright © 2023 Clyso GmbH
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

package api

import (
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/clyso/chorus/proto/gen/go/chorus"
)

func StorageHeader() string {
	return "NAME\tADDRESS\tPROVIDER\tUSERS"
}

func StorageRow(in *pb.Storage) string {
	name := in.Name
	if in.IsMain {
		name += " [MAIN]"
	}
	var users []string
	for _, c := range in.Credentials {
		users = append(users, c.Alias)
	}
	return fmt.Sprintf("%s\t%s\t%s\t%s", name, in.Address, in.Provider, strings.Join(users, ","))
}

var ReplColumns = []string{"NAME", "PROGRESS", "OBJECTS", "EVENTS", "FAILED", "LAG", "PAUSED", "AGE", "STARTED", "ARCHIVED", "HAS_SWITCH", "MODE", "OPTIONS"}

// DashColumnCount is the number of leading ReplColumns, up to AGE, that fit the dashboard width.
const DashColumnCount = 8

func ReplHeader() string {
	return strings.Join(ReplColumns, "\t")
}

func ReplRow(in *pb.Replication) string {
	return strings.Join(ReplFields(in), "\t")
}

func ReplFields(in *pb.Replication) []string {
	switchStatus := "-"
	if in.HasSwitch {
		switchStatus = in.SwitchInfo.LastStatus.String()
	}
	return []string{
		ReplIDToString(in.Id),
		ToPercentage(ToProgress(in)),
		fmt.Sprintf("%d/%d", in.InitObjDone, in.InitObjListed),
		fmt.Sprintf("%d/%d", in.EventsDone, in.Events),
		replFailedToString(in),
		DurationToStr(in.EventLag.AsDuration()),
		strconv.FormatBool(in.IsPaused),
		DateToAge(in.CreatedAt),
		DateToAge(in.InitStartedAt),
		strconv.FormatBool(in.IsArchived),
		switchStatus,
		strings.ToLower(strings.TrimPrefix(in.Mode.String(), "MODE_")),
		replOptsToString(in),
	}
}

func replFailedToString(in *pb.Replication) string {
	var res []string
	if in.InitObjFailed != 0 {
		res = append(res, fmt.Sprintf("objects=%d", in.InitObjFailed))
	}
	if in.InitListFailed != 0 {
		res = append(res, fmt.Sprintf("listings=%d", in.InitListFailed))
	}
	if in.EventsFailed != 0 {
		res = append(res, fmt.Sprintf("events=%d", in.EventsFailed))
	}
	if len(res) == 0 {
		return "-"
	}
	return strings.Join(res, ",")
}

type ReplOption struct {
	Field func(*pb.ReplicationOpts) **bool
	Name  string
	Usage string
}

var ReplOptions = []ReplOption{
	{Name: "versioning", Usage: "copy bucket versioning and all object versions", Field: func(o *pb.ReplicationOpts) **bool { return &o.Versioning }},
	{Name: "tagging", Usage: "copy object and bucket tags", Field: func(o *pb.ReplicationOpts) **bool { return &o.Tagging }},
	{Name: "acl", Usage: "copy object and bucket ACLs", Field: func(o *pb.ReplicationOpts) **bool { return &o.Acl }},
	{Name: "lifecycle", Usage: "copy bucket lifecycle configuration", Field: func(o *pb.ReplicationOpts) **bool { return &o.Lifecycle }},
	{Name: "policy", Usage: "copy bucket policy", Field: func(o *pb.ReplicationOpts) **bool { return &o.Policy }},
	{
		Name:  "preserve-acl-grants",
		Usage: "copy ACL grants unchanged instead of mapping the source owner to the destination owner",
		Field: func(o *pb.ReplicationOpts) **bool { return &o.PreserveAclGrants },
	},
}

const sseModePrefix = "SSE_MODE_"

func SSEModeValues() string {
	names := make([]string, 0, len(pb.SSEMode_name))
	for i := range len(pb.SSEMode_name) {
		names = append(names, sseModeToString(pb.SSEMode(i)))
	}
	return strings.Join(names, ", ")
}

func sseModeToString(mode pb.SSEMode) string {
	return strings.ToLower(strings.TrimPrefix(mode.String(), sseModePrefix))
}

func ParseSSEMode(s string) (pb.SSEMode, bool) {
	mode, ok := pb.SSEMode_value[sseModePrefix+strings.ToUpper(s)]
	return pb.SSEMode(mode), ok
}

func replOptsToString(in *pb.Replication) string {
	var res []string
	if opts := in.Opts; opts != nil {
		for _, o := range ReplOptions {
			if v := *o.Field(opts); v != nil {
				res = append(res, fmt.Sprintf("%s=%t", o.Name, *v))
			}
		}
		if opts.Schedule != nil {
			res = append(res, fmt.Sprintf("schedule=%q", *opts.Schedule))
		}
		if opts.Sse != nil {
			res = append(res, "sse="+sseModeToString(*opts.Sse))
		}
	}
	switch in.GetEncryptionMode() {
	case pb.EncryptionMode_ENCRYPTION_MODE_ENCRYPT:
		res = append(res, "encryption=encrypt")
	case pb.EncryptionMode_ENCRYPTION_MODE_DECRYPT:
		res = append(res, "encryption=decrypt")
	}
	if in.Cipher != nil {
		res = append(res, "cipher="+*in.Cipher)
	}
	if in.KeyKind != nil {
		switch *in.KeyKind {
		case pb.KeyKind_KEY_KIND_RAW:
			res = append(res, "key-kind=raw")
		case pb.KeyKind_KEY_KIND_SEED:
			res = append(res, "key-kind=seed")
		case pb.KeyKind_KEY_KIND_TRANSIT:
			res = append(res, "key-kind=transit")
		}
	}
	if in.Names != nil {
		res = append(res, "names="+*in.Names)
	}
	if len(res) == 0 {
		return "-"
	}
	return strings.Join(res, ",")
}

func PrintReplStatus(w io.Writer, in *pb.Replication) {
	fields := ReplFields(in)
	for i, col := range ReplColumns {
		fmt.Fprintf(w, "%s:\t%s\n", col, fields[i])
	}
	fmt.Fprintf(w, "INIT_STARTED_AT:\t%s\n", DateToStr(in.InitStartedAt))
	fmt.Fprintf(w, "INIT_DONE_AT:\t%s\n", DateToStr(in.InitDoneAt))
	history := "-"
	if len(in.InitHistory) != 0 {
		history = strings.Join(in.InitHistory, "\n\t")
	}
	fmt.Fprintf(w, "INIT_HISTORY:\t%s\n", history)
}

func ReplIDToString(in *pb.ReplicationID) string {
	from := in.FromStorage
	if in.FromBucket != nil && *in.FromBucket != "" {
		from += ":" + *in.FromBucket
	}
	to := in.ToStorage
	if in.ToBucket != nil && *in.ToBucket != "" {
		to += ":" + *in.ToBucket
	}
	return fmt.Sprintf("%s:%s->%s", in.User, from, to)
}

func ToProgress(in *pb.Replication) float64 {
	p := 0.0
	todo := in.InitObjListed + in.Events
	done := in.InitObjDone + in.EventsDone
	if todo != 0 {
		p = float64(done) / float64(todo)
	} else if in.IsInitDone {
		p = 1.0
	}
	// counters can be all done before the init replication is, e.g. right after a restart
	if !in.IsInitDone {
		p = min(p, 0.99)
	}
	return p
}

func ToPercentage(in float64) string {
	progress := ""
	switch {
	case in < 0.1:
		progress = "[          ]"
	case in < 0.2:
		progress = "[#         ]"
	case in <= 0.3:
		progress = "[##        ]"
	case in <= 0.4:
		progress = "[###       ]"
	case in <= 0.5:
		progress = "[####      ]"
	case in <= 0.6:
		progress = "[#####     ]"
	case in <= 0.7:
		progress = "[######    ]"
	case in <= 0.8:
		progress = "[#######   ]"
	case in <= 0.9:
		progress = "[########  ]"
	case in < 1:
		progress = "[######### ]"
	default:
		progress = "[##########]"
	}
	in *= 100
	progress += fmt.Sprintf(" %5.1f %%", in)
	return progress
}

func ByteCountIEC(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB",
		float64(b)/float64(div), "KMGTPE"[exp])
}

func DateToAge(d *timestamppb.Timestamp) string {
	if d == nil {
		return "-"
	}
	age := time.Since(d.AsTime())
	return DurationToStr(age)
}

func DateToStr(d *timestamppb.Timestamp) string {
	if d == nil {
		return "-"
	}
	return d.AsTime().Local().Format("2006-01-02 15:04:05 MST")
}

func DurationToStr(age time.Duration) string {
	if age <= time.Second {
		return age.Round(time.Millisecond).String()
	}
	if age <= time.Minute {
		return fmt.Sprintf("%ds", int(age.Seconds()))
	}
	if age <= time.Hour {
		return fmt.Sprintf("%dm", int(age.Minutes()))
	}
	if age <= 24*time.Hour {
		return fmt.Sprintf("%dh%dm", int(age.Hours()), int(age.Minutes())%60)
	}
	if age <= 7*24*time.Hour {
		return fmt.Sprintf("%dd%dh", int(age.Hours()/24), int(age.Hours())%24)
	}
	return fmt.Sprintf("%dd", int(age.Hours()/24))
}

func DiffHeader() string {
	return "STORAGES\tSTATUS\tQUEUED\tCOMPLETED\tATTEMPTED\tFAILED"
}

func DiffRow(in *pb.DiffCheck) string {
	locations := diffLocationNames(in.Locations)
	status, stats := diffStatusAndStats(in)

	return fmt.Sprintf("%s\t%s\t%s", strings.Join(locations, ", "), status, stats)
}

func diffLocationNames(locations []*pb.MigrateLocation) []string {
	names := make([]string, len(locations))
	for i, location := range locations {
		names[i] = fmt.Sprintf("%s:%s", location.Storage, location.Bucket)
	}
	return names
}

func diffStatusAndStats(in *pb.DiffCheck) (string, string) {
	// List keeps the locations and leaves status fields at their defaults when
	// the saved settings or check queue cannot be found.
	if !in.Ready && in.Queued == 0 {
		return "unavailable", "-\t-\t-\t-"
	}

	// display check status if fix not started or if consistent
	// display fix status otherwise
	if in.Consistent || in.FixQueued == 0 {
		stats, failed := diffQueueStats(in.Queued, in.Completed, in.Attempted, in.Failed)
		switch {
		case failed:
			return "check failed", stats
		case !in.Ready:
			return "check in progress", stats
		case !in.Consistent:
			return "not consistent", stats
		default:
			return "consistent", stats
		}
	}

	stats, failed := diffQueueStats(in.FixQueued, in.FixCompleted, in.FixAttempted, in.FixFailed)
	switch {
	case failed:
		return "fix failed", stats
	case !in.FixReady:
		return "fix in progress", stats
	default:
		return "fixed", stats
	}
}

func diffQueueStats(queued, completed, attempted, failed uint64) (string, bool) {
	stats := fmt.Sprintf("%d\t%d\t%d\t%d", queued, completed, attempted, failed)
	return stats, failed > 0 && completed+failed == queued
}

func DiffReportBrief(in *pb.DiffCheck) string {
	brief := fmt.Sprintf(`CHECK
READY:	%t
QUEUED:	%d
COMPLETED:	%d
ATTEMPTED:	%d
FAILED:	%d
CONSISTENT:	%t
VERSIONED:	%t
IGNORE SIZES:	%t
IGNORE ETAGS:	%t`, in.Ready, in.Queued, in.Completed, in.Attempted, in.Failed,
		in.Consistent, in.Versioned, in.IgnoreSizes, in.IgnoreEtags)
	if in.FixQueued == 0 {
		return brief
	}

	return brief + fmt.Sprintf(`

FIX
READY:	%t
QUEUED:	%d
COMPLETED:	%d
ATTEMPTED:	%d
FAILED:	%d`, in.FixReady, in.FixQueued, in.FixCompleted, in.FixAttempted, in.FixFailed)
}

func DiffReportHeader(locations []*pb.MigrateLocation, versioned bool, withSize bool, withEtag bool) string {
	columns := []string{"PATH"}
	if versioned {
		columns = append(columns, "VERSION IDX")
	}
	if withSize {
		columns = append(columns, "SIZE")
	}
	if withEtag {
		columns = append(columns, "ETAG")
	}
	columns = append(columns, diffLocationNames(locations)...)
	return strings.Join(columns, "\t")
}

func DiffReportRow(locations []*pb.MigrateLocation, entry *pb.DiffCheckReportEntry, versioned bool, withSize bool, withEtag bool) string {
	columns := []string{entry.Object}
	if versioned {
		columns = append(columns, strconv.FormatUint(entry.VersionIdx, 10))
	}
	if withSize {
		columns = append(columns, strconv.FormatUint(entry.Size, 10))
	}
	if withEtag {
		columns = append(columns, entry.Etag)
	}
	for _, location := range locations {
		if slices.ContainsFunc(entry.StorageEntries, func(e *pb.DiffCheckStorageEntry) bool {
			return e.Storage == location.Storage && e.Bucket == location.Bucket
		}) {
			columns = append(columns, "✓")
		} else {
			columns = append(columns, "X")
		}
	}
	return strings.Join(columns, "\t")
}

func SwitchHeader() string {
	return "REPLICATION_ID\tTYPE\tSTATUS\tLAST_STARTED\tDONE"
}

func PrintSwitchRow(w io.Writer, in *pb.ReplicationSwitch, wide bool) {
	fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n",
		ReplIDToString(in.ReplicationId),
		switchType(in),
		in.LastStatus.String(),
		DateToAge(in.LastStartedAt),
		DateToAge(in.DoneAt))
	if wide {
		for _, hist := range in.History {
			fmt.Fprintf(w, "\t%s\n", hist)
		}
	}
}

func switchType(in *pb.ReplicationSwitch) string {
	if in.ZeroDowntime {
		return "ZERO_DOWNTIME"
	}
	if in.DowntimeOpts == nil {
		return "DOWNTIME: IMMEDIATE"
	}
	if in.DowntimeOpts.StartOnInitDone {
		return "DOWNTIME: ON_INIT_DONE"
	}
	if in.DowntimeOpts.StartAt != nil {
		return fmt.Sprintf("DOWNTIME: AT %s", DateToStr(in.DowntimeOpts.StartAt))
	}
	if in.DowntimeOpts.Cron != nil && *in.DowntimeOpts.Cron != "" {
		return fmt.Sprintf("DOWNTIME: CRON [%s]", *in.DowntimeOpts.Cron)
	}
	return "DOWNTIME: IMMEDIATE"
}
