"""Unit tests for the pod settings (priority class, node selector, preferred
node labels, supplemental groups). They need no cluster: the Kubernetes API is
mocked.
"""

import threading
from types import SimpleNamespace
from unittest import mock

import pytest
import snakemake.cli
from snakemake_interface_common.exceptions import WorkflowError
from snakemake_interface_executor_plugins.registry import ExecutorPluginRegistry

from snakemake_executor_plugin_kubernetes import (
    Executor,
    ExecutorSettings,
    parse_node_selector,
    parse_preferred_node_labels,
    parse_supplemental_groups,
    parse_tolerations,
)

HPC_TERM = ("brivmrc.org/role", "In", ["hpc"], 100)
HPC_TOLERATION = ("brivmrc.org/role", "Equal", "hpc", "NoSchedule")


def test_node_selector_parses_pairs():
    assert parse_node_selector(["brivmrc.org/role=hpc", "a=b=c", "empty="]) == {
        "brivmrc.org/role": "hpc",
        "a": "b=c",
        "empty": "",
    }


def test_node_selector_empty():
    assert parse_node_selector([]) == {}


@pytest.mark.parametrize("arg", ["brivmrc.org/role", "=hpc", ""])
def test_node_selector_rejects(arg):
    with pytest.raises(WorkflowError):
        parse_node_selector([arg])


def test_preferred_node_labels_parse():
    assert parse_preferred_node_labels(
        ["brivmrc.org/tier=1:100", "zone=a", "low=x:1", "empty=:7"]
    ) == [
        ("brivmrc.org/tier", "1", 100),
        ("zone", "a", 50),
        ("low", "x", 1),
        ("empty", "", 7),
    ]


@pytest.mark.parametrize(
    "arg",
    [
        "brivmrc.org/tier",  # no '='
        "=1:100",  # empty key
        "",
        "t=1:0",  # weight out of range
        "t=1:101",
        "t=1:-5",
        "t=1:",  # empty weight
        "t=1:high",
        "t=1:2.5",
    ],
)
def test_preferred_node_labels_reject(arg):
    with pytest.raises(WorkflowError):
        parse_preferred_node_labels([arg])


def test_supplemental_groups_parse():
    # ints from argparse, strings if constructed by hand
    assert parse_supplemental_groups([64739, "100", 0]) == [64739, 100, 0]
    assert parse_supplemental_groups([]) == []


@pytest.mark.parametrize("arg", [-1, "-1", "abc", "", "1.5", 2.0, True, None])
def test_supplemental_groups_reject(arg):
    with pytest.raises(WorkflowError):
        parse_supplemental_groups([arg])


def test_tolerations_parse():
    assert parse_tolerations(
        [
            "brivmrc.org/reserved-for=pipeline-pilot:NoSchedule",
            "dedicated:NoExecute",
            "nvidia.com/gpu=:PreferNoSchedule",
        ]
    ) == [
        ("brivmrc.org/reserved-for", "Equal", "pipeline-pilot", "NoSchedule"),
        ("dedicated", "Exists", None, "NoExecute"),
        ("nvidia.com/gpu", "Equal", "", "PreferNoSchedule"),
    ]
    assert parse_tolerations([]) == []


@pytest.mark.parametrize(
    "arg",
    [
        "brivmrc.org/reserved-for=pipeline-pilot",
        "brivmrc.org/reserved-for",
        "key=value:noschedule",
        "key=value:",
        ":NoSchedule",
        "=value:NoSchedule",
    ],
)
def test_tolerations_reject(arg):
    with pytest.raises(WorkflowError):
        parse_tolerations([arg])


def test_cli_flags_reach_settings():
    plugin = ExecutorPluginRegistry().get_plugin("kubernetes")
    parser = snakemake.cli.get_argument_parser()
    args = parser.parse_args(
        [
            "--kubernetes-priority-class-name",
            "bri-pipeline-critical",
            "--kubernetes-node-selector",
            "brivmrc.org/role=hpc",
            "a=b",
            "--kubernetes-preferred-node-labels",
            "brivmrc.org/tier=1:100",
            "--kubernetes-supplemental-groups",
            "64739",
            "100",
            "--kubernetes-tolerations",
            "brivmrc.org/reserved-for=pipeline-pilot:NoSchedule",
        ]
    )
    settings = plugin.get_settings(args)
    assert settings.priority_class_name == "bri-pipeline-critical"
    assert settings.node_selector == ["brivmrc.org/role=hpc", "a=b"]
    assert settings.preferred_node_labels == ["brivmrc.org/tier=1:100"]
    assert settings.supplemental_groups == [64739, 100]
    assert settings.tolerations == [
        "brivmrc.org/reserved-for=pipeline-pilot:NoSchedule"
    ]


def test_profile_keys_reach_settings(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    profile.mkdir()
    (profile / "config.yaml").write_text(
        "executor: kubernetes\n"
        "kubernetes-priority-class-name: bri-pipeline-critical\n"
        "kubernetes-node-selector:\n"
        "  - brivmrc.org/role=hpc\n"
        "kubernetes-preferred-node-labels:\n"
        "  - brivmrc.org/tier=1:100\n"
        "kubernetes-supplemental-groups: [64739]\n"
        "kubernetes-tolerations:\n"
        "  - brivmrc.org/reserved-for=pipeline-pilot:NoSchedule\n"
    )
    monkeypatch.chdir(tmp_path)
    _, args = snakemake.cli.parse_args(["--profile", str(profile)])
    settings = ExecutorPluginRegistry().get_plugin("kubernetes").get_settings(args)
    assert settings.priority_class_name == "bri-pipeline-critical"
    assert settings.node_selector == ["brivmrc.org/role=hpc"]
    assert settings.preferred_node_labels == ["brivmrc.org/tier=1:100"]
    assert settings.supplemental_groups == [64739]
    assert settings.tolerations == [
        "brivmrc.org/reserved-for=pipeline-pilot:NoSchedule"
    ]


def make_executor(tmp_path, settings):
    """An Executor whose __post_init__ and run_job run against a mocked API."""
    executor = Executor.__new__(Executor)
    executor.workflow = SimpleNamespace(
        executor_settings=settings,
        persistence=SimpleNamespace(aux_path=tmp_path),
        remote_execution_settings=SimpleNamespace(container_image="image:tag"),
    )
    executor.logger = mock.MagicMock()
    executor.lock = threading.Lock()
    executor.envvars = lambda: {}
    with (
        mock.patch("kubernetes.config.load_incluster_config"),
        mock.patch("kubernetes.client.CoreV1Api"),
        mock.patch("kubernetes.client.BatchV1Api"),
    ):
        executor.__post_init__()
    executor.format_job_exec = lambda job: "true"
    executor.report_job_submission = mock.MagicMock()
    return executor


def submit_pod_spec(executor, **resources):
    job = SimpleNamespace(
        resources=resources, jobid=1, attempt=1, is_containerized=False
    )
    executor.run_job(job)
    body = executor.batchapi.create_namespaced_job.call_args.args[1]
    return body.spec.template.spec


def preferred_terms(pod_spec):
    node_affinity = pod_spec.affinity.node_affinity
    terms = node_affinity.preferred_during_scheduling_ignored_during_execution
    return [
        (
            t.preference.match_expressions[0].key,
            t.preference.match_expressions[0].operator,
            t.preference.match_expressions[0].values,
            t.weight,
        )
        for t in terms
    ]


def tolerations_of(pod_spec):
    return [(t.key, t.operator, t.value, t.effect) for t in pod_spec.tolerations]


def test_pod_spec_unchanged_when_unset(tmp_path):
    executor = make_executor(tmp_path, ExecutorSettings())
    pod_spec = submit_pod_spec(executor)
    assert pod_spec.priority_class_name is None
    assert pod_spec.node_selector == {}
    assert preferred_terms(pod_spec) == [HPC_TERM]
    node_affinity = pod_spec.affinity.node_affinity
    assert node_affinity.required_during_scheduling_ignored_during_execution is None
    assert pod_spec.security_context.supplemental_groups is None
    assert tolerations_of(pod_spec) == [HPC_TOLERATION]

    pod_spec = submit_pod_spec(executor, machine_type="m5.large")
    assert pod_spec.node_selector == {"node.kubernetes.io/instance-type": "m5.large"}


def test_pod_spec_with_settings(tmp_path):
    settings = ExecutorSettings(
        priority_class_name="bri-pipeline-critical",
        node_selector=["brivmrc.org/role=hpc"],
        preferred_node_labels=["brivmrc.org/tier=1:100", "zone=a"],
    )
    executor = make_executor(tmp_path, settings)
    pod_spec = submit_pod_spec(executor, machine_type="m5.large")
    assert pod_spec.priority_class_name == "bri-pipeline-critical"
    assert pod_spec.node_selector == {
        "brivmrc.org/role": "hpc",
        "node.kubernetes.io/instance-type": "m5.large",
    }
    assert preferred_terms(pod_spec) == [
        HPC_TERM,
        ("brivmrc.org/tier", "In", ["1"], 100),
        ("zone", "In", ["a"], 50),
    ]
    # The configured selector is copied per job, never mutated.
    assert executor.node_selector == {"brivmrc.org/role": "hpc"}


def test_machine_type_wins_over_node_selector(tmp_path):
    settings = ExecutorSettings(
        node_selector=["node.kubernetes.io/instance-type=small"]
    )
    pod_spec = submit_pod_spec(make_executor(tmp_path, settings), machine_type="big")
    assert pod_spec.node_selector == {"node.kubernetes.io/instance-type": "big"}


def test_malformed_setting_fails_before_secret(tmp_path):
    settings = ExecutorSettings(preferred_node_labels=["brivmrc.org/tier=1:200"])
    with mock.patch.object(Executor, "register_secret") as register_secret:
        with pytest.raises(WorkflowError):
            make_executor(tmp_path, settings)
    register_secret.assert_not_called()


def test_supplemental_groups_merge_into_security_context(tmp_path):
    settings = ExecutorSettings(
        run_as_user=1234, run_as_group=5678, supplemental_groups=[64739]
    )
    pod_spec = submit_pod_spec(make_executor(tmp_path, settings))
    sc = pod_spec.security_context
    assert (sc.run_as_user, sc.run_as_group, sc.fs_group) == (1234, 5678, 5678)
    assert sc.supplemental_groups == [64739]


def test_supplemental_groups_alone_create_security_context(tmp_path):
    settings = ExecutorSettings(
        run_as_user=None, run_as_group=None, supplemental_groups=[64739]
    )
    sc = submit_pod_spec(make_executor(tmp_path, settings)).security_context
    assert sc.supplemental_groups == [64739]
    assert (sc.run_as_user, sc.run_as_group, sc.fs_group) == (None, None, None)


def test_no_security_context_when_nothing_set(tmp_path):
    settings = ExecutorSettings(run_as_user=None, run_as_group=None)
    assert submit_pod_spec(make_executor(tmp_path, settings)).security_context is None


def test_tolerations_follow_the_hpc_one(tmp_path):
    settings = ExecutorSettings(
        tolerations=[
            "brivmrc.org/reserved-for=pipeline-pilot:NoSchedule",
            "dedicated:NoExecute",
        ]
    )
    pod_spec = submit_pod_spec(make_executor(tmp_path, settings))
    assert tolerations_of(pod_spec) == [
        HPC_TOLERATION,
        ("brivmrc.org/reserved-for", "Equal", "pipeline-pilot", "NoSchedule"),
        ("dedicated", "Exists", None, "NoExecute"),
    ]


def test_malformed_toleration_fails_before_secret(tmp_path):
    settings = ExecutorSettings(tolerations=["brivmrc.org/reserved-for=pipeline-pilot"])
    with mock.patch.object(Executor, "register_secret") as register_secret:
        with pytest.raises(WorkflowError):
            make_executor(tmp_path, settings)
    register_secret.assert_not_called()
