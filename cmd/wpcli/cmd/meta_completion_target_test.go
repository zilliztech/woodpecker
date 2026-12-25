package cmd

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	pb "google.golang.org/protobuf/proto"

	"github.com/zilliztech/woodpecker/proto"
)

func TestMetaSegmentPatchCompletionTargetLAC(t *testing.T) {
	cli, kb, endpoint := metaValidationFixture(t)
	putMetaValidationRecord(t, cli, kb.BuildLogKey("a"), &proto.LogMeta{LogId: 1, TruncatedSegmentId: -1, TruncatedEntryId: -1})
	key := kb.BuildSegmentInstanceKey("a", "7")
	for _, tc := range []struct {
		name         string
		before, want *int64
		patch, diff  string
	}{
		{"pin_zero", nil, pb.Int64(0), `{"completion_target_lac":0}`, `{"before":null,"after":"0"}`},
		{"lower", pb.Int64(1), pb.Int64(0), `{"completionTargetLac":"0"}`, `{"before":"1","after":"0"}`},
		{"increase", pb.Int64(0), pb.Int64(1), `{"completion_target_lac":1}`, `{"before":"0","after":"1"}`},
		{"empty", pb.Int64(0), pb.Int64(-1), `{"completion_target_lac":-1}`, `{"before":"0","after":"-1"}`},
		{"clear", pb.Int64(0), nil, `{"completion_target_lac":null}`, `{"before":"0","after":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			segment := &proto.SegmentMetadata{
				SegNo: 7, CreateTime: 100, State: proto.SegmentState_Active, LastEntryId: -1, CompletionTargetLac: tc.before,
				Quorum: &proto.QuorumInfo{Id: 1, Es: 3, Wq: 3, Aq: 2, Nodes: []string{"a:18080", "b:18080", "c:18080"}},
			}
			putMetaValidationRecord(t, cli, key, segment)
			before, err := metaGet(cli, key)
			require.NoError(t, err)
			dir := t.TempDir()
			patch, backup := filepath.Join(dir, "patch.json"), filepath.Join(dir, "before.json")
			require.NoError(t, os.WriteFile(patch, []byte(tc.patch), 0o600))
			args := []string{"meta", "segment", "patch", "a", "7", "--patch-file", patch}

			out, err := runMetaCommand(t, endpoint, kb.Prefix(), args...)
			require.NoError(t, err)
			var preview struct {
				Changes  map[string]json.RawMessage `json:"changes"`
				Warnings []string                   `json:"warnings"`
			}
			require.NoError(t, json.Unmarshal([]byte(out), &preview))
			require.Len(t, preview.Changes, 1)
			require.JSONEq(t, tc.diff, string(preview.Changes["completion_target_lac"]))
			require.NotEmpty(t, preview.Warnings)
			require.Contains(t, preview.Warnings[0], "acknowledged entries")
			unchanged, err := metaGet(cli, key)
			require.NoError(t, err)
			require.Equal(t, before, unchanged, "preview must not write")

			_, err = runMetaCommand(t, endpoint, kb.Prefix(), append(args, "--apply", "--offline",
				"--expected-revision", fmt.Sprint(before.ModRevision), "--reason", "repair completion target", "--backup", backup)...)
			require.NoError(t, err)
			data, err := os.ReadFile(backup)
			require.NoError(t, err)
			require.Contains(t, string(data), base64.StdEncoding.EncodeToString(before.Value))
			after, err := metaGet(cli, key)
			require.NoError(t, err)
			var stored proto.SegmentMetadata
			require.NoError(t, pb.Unmarshal(after.Value, &stored))
			segment.CompletionTargetLac = tc.want
			require.True(t, pb.Equal(segment, &stored), "expected %v, got %v", segment, &stored)
		})
	}
}

func TestMetaCompletionTargetConstraints(t *testing.T) {
	active := &proto.SegmentMetadata{
		CreateTime: 100, State: proto.SegmentState_Active, LastEntryId: -1, CompletionTargetLac: pb.Int64(1),
	}
	patched, err := patchMetaMessage("segment", active, []byte(`{"size":42}`))
	require.NoError(t, err)
	require.Equal(t, pb.Int64(1), patched.(*proto.SegmentMetadata).CompletionTargetLac)

	for _, patch := range []string{
		`{"completion_target_lac":-2}`, `{"completion_target_lac":"null"}`, `{"completion_target_lac":1.5}`,
		`{"completion_target_lac":null,"completionTargetLac":0}`, `{"lastEntryId":null}`,
	} {
		_, err := patchMetaMessage("segment", active, []byte(patch))
		require.Error(t, err, patch)
	}

	// A lifecycle correction must not carry an old decision into Completed.
	_, err = patchMetaMessage("segment", active, []byte(`{"state":"Completed","completionTime":101,"lastEntryId":1}`))
	require.ErrorContains(t, err, "only Active segments")
	completed, err := patchMetaMessage("segment", active, []byte(`{"state":"Completed","completionTime":101,"lastEntryId":1,"completion_target_lac":null}`))
	require.NoError(t, err)
	require.Nil(t, completed.(*proto.SegmentMetadata).CompletionTargetLac)
	_, err = patchMetaMessage("segment", completed, []byte(`{"completion_target_lac":0}`))
	require.ErrorContains(t, err, "only Active segments")
	require.Equal(t, pb.Int64(1), active.CompletionTargetLac)
}

func TestMetaClearInvalidCompletionTarget(t *testing.T) {
	active := &proto.SegmentMetadata{
		CreateTime: 100, State: proto.SegmentState_Active, LastEntryId: -1, CompletionTargetLac: pb.Int64(-2),
	}
	require.Contains(t, validateMetaFields(active), "completion_target_lac must be >= -1")
	repaired, err := patchMetaMessage("segment", active, []byte(`{"completion_target_lac":null}`))
	require.NoError(t, err)
	require.Nil(t, repaired.(*proto.SegmentMetadata).CompletionTargetLac)
}
