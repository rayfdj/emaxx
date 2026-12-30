#!/usr/bin/env python3
"""Offline unit tests for grouped_gate.py's fail-closed scheduler."""

from pathlib import Path
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import grouped_gate as gate


class GroupedGateTests(unittest.TestCase):
    def inventory(self):
        names = [
            *(prefix + "case" for prefix in gate.EVAL_PREFIXES),
            gate.PRIMITIVES_PREFIX + "case",
            gate.COMPAT_RUNTIME_PREFIX + "case",
            gate.TTY_PREFIX + "case",
            gate.BATCH_PREFIX + "case",
            "buffer::tests::case",
        ]
        return sorted(names)

    def test_inventory_parser_rejects_duplicates(self):
        with self.assertRaisesRegex(gate.GateError, "duplicate"):
            gate.parse_inventory("same: test\nsame: test\n")

    def test_complete_library_partition_is_exact_and_disjoint(self):
        inventory = self.inventory()
        groups, _ = gate.classify_inventory(inventory, "lib")
        scheduled = [name for names in groups.values() for name in names]
        self.assertEqual(sorted(scheduled), inventory)
        self.assertEqual(len(scheduled), len(set(scheduled)))
        self.assertEqual(groups["lightweight"], ["buffer::tests::case"])

    def test_eval_scope_selects_only_the_five_known_eval_groups(self):
        inventory = self.inventory()
        groups, phases = gate.classify_inventory(inventory, "eval")
        self.assertEqual(sum(map(len, groups.values())), 5)
        self.assertEqual(
            [[spec.name for spec in phase] for phase in phases],
            [["eval_01", "eval_02"], ["eval_03", "eval_04"], ["eval_05"]],
        )

    def test_unknown_eval_group_fails_closed(self):
        with self.assertRaisesRegex(gate.GateError, "explicit resource classification"):
            gate.classify_inventory(
                self.inventory() + ["lisp::eval::tests::eval_06::case"], "lib"
            )

    def test_result_validation_checks_inventory_complement(self):
        result = gate.parse_test_result(
            "test result: ok. 3 passed; 0 failed; 1 ignored; 0 measured; "
            "6 filtered out; finished in 1.25s"
        )
        gate.validate_test_result(
            result, expected=4, total=10, expected_ignored=1
        )
        with self.assertRaisesRegex(gate.GateError, "complement"):
            gate.validate_test_result(
                result, expected=4, total=11, expected_ignored=1
            )

    def test_failed_result_is_never_accepted(self):
        result = gate.parse_test_result(
            "test result: FAILED. 3 passed; 1 failed; 0 ignored; 0 measured; "
            "6 filtered out; finished in 1.25s"
        )
        with self.assertRaisesRegex(gate.GateError, "did not pass"):
            gate.validate_test_result(
                result, expected=4, total=10, expected_ignored=0
            )

    def test_new_ignored_outcome_is_never_accepted(self):
        result = gate.parse_test_result(
            "test result: ok. 3 passed; 0 failed; 1 ignored; 0 measured; "
            "6 filtered out; finished in 1.25s"
        )
        with self.assertRaisesRegex(gate.GateError, "exact ignored inventory"):
            gate.validate_test_result(
                result, expected=4, total=10, expected_ignored=0
            )

    def test_template_groups_are_forced_to_one_test_thread(self):
        for group in (
            *gate.EVAL_GROUPS,
            gate.PRIMITIVES_GROUP,
            gate.COMPAT_RUNTIME_GROUP,
            gate.TTY_GROUP,
        ):
            self.assertTrue(group.template)
            self.assertEqual(group.test_threads, 1)
            self.assertIn("1", group.command(Path("/tmp/libtests")))

    def test_lightweight_command_skips_every_classified_prefix(self):
        command = gate.LIGHTWEIGHT_GROUP.command(Path("/tmp/libtests"))
        for prefix in gate.CLASSIFIED_PREFIXES:
            self.assertIn(prefix, command)

    def listing(self, inventory, code=0):
        return subprocess.CompletedProcess(
            ["/tmp/libtests"],
            code,
            stdout="".join(f"{name}: test\n" for name in inventory),
            stderr="",
        )

    def test_listing_gives_the_schedule_s_own_group_and_runs_no_test(self):
        inventory = self.inventory() + [
            "lisp::types::tests::case",
            "lisp::eval::roots::tests::case",
        ]
        groups, _ = gate.classify_inventory(sorted(inventory), "lib")
        with (
            mock.patch.object(
                gate, "discover_test_binary", return_value=Path("/tmp/libtests")
            ) as build,
            mock.patch.object(
                gate.subprocess, "run", return_value=self.listing(inventory)
            ) as run,
        ):
            for group in groups:
                self.assertEqual(gate.group_names(group, "gate"), groups[group])
            self.assertEqual(
                gate.group_names("lightweight", "gate"),
                [
                    "buffer::tests::case",
                    "lisp::eval::roots::tests::case",
                    "lisp::types::tests::case",
                ],
            )
        self.assertEqual(build.call_args.args[0], "gate")
        for call in run.call_args_list:
            self.assertEqual(
                call.args[0], ["/tmp/libtests", "--list", "--format=terse"]
            )

    def list_group(self, group):
        # An artifact root that exists: a listing that went on into the
        # gate would stop there with 2, before any build or test.
        with tempfile.TemporaryDirectory() as directory:
            return gate.main(["--list-group", group, "--artifact-root", directory])

    def test_listing_mode_prints_the_names_and_makes_no_artifact_root(self):
        with (
            mock.patch.object(
                gate, "group_names", return_value=["a::one", "b::two"]
            ) as names,
            mock.patch.object(gate, "write_summary") as summary,
            mock.patch("builtins.print") as output,
        ):
            self.assertEqual(self.list_group("lightweight"), 0)
        names.assert_called_once_with("lightweight", "gate")
        summary.assert_not_called()
        output.assert_called_once_with("a::one\nb::two")

    def test_listing_fails_where_the_schedule_would(self):
        for inventory, code, error in (
            (self.inventory() + ["lisp::eval::tests::eval_06::case"], 0,
             "explicit resource classification"),
            ([name for name in self.inventory()
              if name != "buffer::tests::case"], 0, "selected no tests"),
            (self.inventory(), 101, "listing tests failed with 101"),
        ):
            with self.subTest(error=error):
                with (
                    mock.patch.object(
                        gate,
                        "discover_test_binary",
                        return_value=Path("/tmp/libtests"),
                    ),
                    mock.patch.object(
                        gate.subprocess,
                        "run",
                        return_value=self.listing(inventory, code),
                    ),
                ):
                    with self.assertRaisesRegex(gate.GateError, error):
                        gate.group_names("lightweight", "gate")
                    with (
                        mock.patch("builtins.print") as output,
                        mock.patch.object(gate, "write_summary") as summary,
                    ):
                        self.assertEqual(self.list_group("lightweight"), 1)
                    summary.assert_not_called()
                    self.assertEqual(len(output.call_args_list), 1)
                    self.assertIn(
                        "GROUPED GATE LISTING FAILED",
                        output.call_args.args[0],
                    )
                    self.assertIs(output.call_args.kwargs["file"], sys.stderr)

    def test_listing_refuses_a_name_that_is_no_library_group(self):
        with (
            mock.patch("sys.stderr"),
            self.assertRaises(SystemExit) as refused,
        ):
            gate.main(["--list-group", "bins"])
        self.assertEqual(refused.exception.code, 2)

    def test_test_targets_come_from_cargo_metadata(self):
        manifest = str((gate.PROJECT_ROOT / "Cargo.toml").resolve())
        metadata = {
            "packages": [
                {
                    "manifest_path": manifest,
                    "targets": [
                        {"name": "emaxx", "kind": ["lib"], "test": True},
                        {"name": "emaxx", "kind": ["bin"], "test": True},
                        {
                            "name": "compat-harness",
                            "kind": ["bin"],
                            "test": True,
                        },
                        {"name": "cli", "kind": ["test"], "test": True},
                        {
                            "name": "package_lifecycle",
                            "kind": ["test"],
                            "test": True,
                        },
                    ],
                }
            ]
        }
        self.assertEqual(
            gate.parse_cargo_test_targets(metadata),
            {
                "bins": ["compat-harness", "emaxx"],
                "integrations": ["cli", "package_lifecycle"],
            },
        )

    def test_full_scope_runs_the_library_doctests_after_the_targets(self):
        stages = gate.cargo_stages(
            {"bins": ["compat-harness", "emaxx"], "integrations": ["cli", "runtime_ownership"]}
        )
        self.assertEqual(
            stages,
            [
                ("bins", ("--bins",), 2),
                ("integration", ("--test", "cli", "--test", "runtime_ownership"), 2),
                ("doc", ("--doc",), 2),
            ],
        )

    def test_phase_cleans_up_first_worker_if_second_launch_fails(self):
        first = mock.Mock()
        first.spec.name = "eval_01"
        with (
            mock.patch.object(
                gate,
                "start_group",
                side_effect=[first, gate.GateError("launch failed")],
            ),
            mock.patch.object(gate, "terminate_group") as terminate,
        ):
            with self.assertRaisesRegex(gate.GateError, "launch failed"):
                gate.run_phase(
                    gate.EVAL_PHASES[0],
                    {"eval_01": ["one"], "eval_02": ["two"]},
                    Path("/tmp/libtests"),
                    Path("/tmp"),
                    repetition=1,
                    total=2,
                    timeout_seconds=1,
                    ignored_names=frozenset(),
                )
        terminate.assert_called_once_with(first)
        first.log_handle.close.assert_called_once()

    def test_gate_environment_overrides_unsafe_thread_count(self):
        with mock.patch.dict(os.environ, {"RUST_TEST_THREADS": "99"}):
            environment = gate.gate_environment(template=True)
        self.assertEqual(environment["RUST_TEST_THREADS"], "1")
        self.assertEqual(environment["EMAXX_IMAGE_TEMPLATE"], "1")

    def test_group_checks_preserve_the_actual_process_outcome(self):
        complete = (
            "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; "
            "0 filtered out; finished in 0.01s\n"
        )
        incomplete = complete.replace("1 passed", "0 passed")
        for code, output, error in (
            (9, "", "exited with 9"),
            (0, "", "found 0"),
            (7, complete, "exited with 7"),
            (0, incomplete, "inventory contains 1"),
            (0, complete, None),
        ):
            with self.subTest(code=code, output=output):
                with tempfile.TemporaryDirectory() as directory:
                    path = Path(directory) / "group.log"
                    command = [
                        sys.executable, "-c",
                        "import sys; sys.stdout.write(sys.argv[1]); sys.exit(int(sys.argv[2]))",
                        output, str(code),
                    ]
                    stream = path.open("wb")
                    process = subprocess.Popen(
                        command, stdout=stream, stderr=subprocess.STDOUT,
                        start_new_session=os.name == "posix",
                    )
                    running = gate.RunningGroup(
                        gate.LIGHTWEIGHT_GROUP, 1, 0, command, path, stream,
                        process, time.monotonic(),
                    )
                    if error is None:
                        result = gate.finish_group(running, 1, 10)
                        self.assertEqual(result["result"]["passed"], 1)
                    else:
                        with self.assertRaisesRegex(gate.GateError, error):
                            gate.finish_group(running, 1, 10)
                    recorded = json.loads(path.with_suffix(".json").read_text())
                    self.assertEqual(recorded["exit_code"], code)
                    self.assertEqual(recorded["expected_tests"], 1)
                    self.assertEqual(recorded["command"], command)
                    self.assertFalse(recorded["timed_out"])
                    self.assertEqual(path.read_text(), output)


if __name__ == "__main__":
    unittest.main()
