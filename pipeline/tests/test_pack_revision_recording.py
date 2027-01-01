# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""REQ-PLATFORM-037 AC-005, exercised end-to-end through the real engine.

A pack edit never changes the behaviour of a run already in flight; a change
takes effect no earlier than the next node attempt, and each attempt records
the pack revision it resolved against. `create_node_run` is called once per
node *attempt* already (a fresh row per run, and per retry), so this proves
the guarantee by running the same pipeline twice with a pack edit in between
and checking that only the second run's rows pick it up -- the first run's
rows, already written, are untouched.
"""

from pathlib import Path

import yaml


class TestPackRevisionRecording:
    def _write_pack_pipeline(self, e2e_harness) -> tuple[Path, Path]:
        """Write a minimal script-only pipeline under an authored pack.

        Returns `(pipeline_path, pack_marker_path)`: the marker is a second
        file in the same pack whose content the test edits between runs, so
        the pack's resolved revision changes independently of the pipeline
        YAML itself.
        """
        pack_root = e2e_harness.workspace_root / ".artalized" / "packs" / "testpack"
        pipelines_dir = pack_root / "pipelines"
        pipelines_dir.mkdir(parents=True)
        pipeline_path = pipelines_dir / "revision-e2e.yaml"
        pipeline_path.write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "pack-revision-e2e",
                        "nodes": {"only": {"type": "script", "script": "printf ok"}},
                    }
                }
            )
        )
        marker = pack_root / "marker.txt"
        marker.write_text("v1\n")
        return pipeline_path, marker

    def test_two_runs_after_a_pack_edit_record_different_revisions(self, e2e_harness) -> None:
        pipeline_path, marker = self._write_pack_pipeline(e2e_harness)

        first = e2e_harness.run("pack-revision-e2e", pipeline_path)
        first_revision = first.node_runs()[0]["pack_revision"]

        marker.write_text("v2\n")

        second = e2e_harness.run("pack-revision-e2e", pipeline_path)
        second_revision = second.node_runs()[0]["pack_revision"]

        assert first_revision is not None
        assert first_revision.startswith("authored:testpack@sha256:")
        assert second_revision is not None
        assert second_revision != first_revision

    def test_the_earlier_runs_row_is_never_retroactively_changed(self, e2e_harness) -> None:
        """The first run's own stored row is re-read, not recomputed, after the edit."""
        pipeline_path, marker = self._write_pack_pipeline(e2e_harness)

        first = e2e_harness.run("pack-revision-e2e", pipeline_path)
        recorded_at_write_time = first.node_runs()[0]["pack_revision"]

        marker.write_text("v2\n")

        # Re-reading the same run's already-written row still returns exactly
        # what was recorded before the edit -- nothing re-resolves it.
        reread = first.identity_store.list_node_runs(first.run_id)[0]["pack_revision"]
        assert reread == recorded_at_write_time

    def test_a_workspace_owned_pipeline_records_no_pack_revision(self, e2e_harness) -> None:
        """A node belonging to no pack records `None`, not a fabricated identity."""
        pipeline_path = e2e_harness.write_pipeline(
            {
                "pipeline": {
                    "id": "no-pack-e2e",
                    "nodes": {"only": {"type": "script", "script": "printf ok"}},
                }
            }
        )

        result = e2e_harness.run("no-pack-e2e", pipeline_path)

        assert result.node_runs()[0]["pack_revision"] is None
