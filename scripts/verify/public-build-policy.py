#!/usr/bin/env python3
"""Check public dependency settings, immutable CI actions, runtime pin and actual Go isolation."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
GO_POLICY = {"GOENV": "", "GOAUTH": "off", "GOPROXY": "https://proxy.golang.org", "GOSUMDB": "sum.golang.org",
             "GOPRIVATE": "", "GONOPROXY": "", "GONOSUMDB": "", "GOINSECURE": "", "GOVCS": "*:off",
             "GOTOOLCHAIN": "local", "GOWORK": "off", "GOFLAGS": "-mod=readonly"}
MAVEN_PREPARATION = ".github/workflows/maven-dependencies.yml"
MAVEN_CACHE_INPUTS = (
    "**/pom.xml", ".mvn/maven.config", ".mvn/wrapper/maven-wrapper.properties",
    "build/dependency-lock.json", "build/maven-settings-public.xml", "scripts/dev/mvn21.sh",
    "scripts/dev/maven-repository.sh", "scripts/dev/prepare-maven-dependencies.py", MAVEN_PREPARATION,
)
MAVEN_ORCHESTRATION = ".github/workflows/ci.yml"
MAVEN_CONSUMER_WORKFLOWS = {
    name: f".github/workflows/{name}.yml"
    for name in (
        "j03", "j04", "j05", "j06", "j07", "j08", "j10", "j11",
        "j23", "j24", "j36-proof", "m1", "m3", "m4", "m5", "j53-1", "j57-backup",
    )
}
INDEPENDENT_CI_WORKFLOWS = {
    "j09": ".github/workflows/j09.yml",
    "j56-kubernetes": ".github/workflows/j56-kubernetes.yml",
}
CI_WORKFLOW_CALLS = {**MAVEN_CONSUMER_WORKFLOWS, **INDEPENDENT_CI_WORKFLOWS}
CI_WORKFLOW_CALL_ORDER = (
    "j03", "j04", "j05", "j06", "j07", "j08", "j09", "j10",
    "j11", "j23", "j24", "j36-proof", "m1", "m3", "m4", "m5", "j53-1",
    "j56-kubernetes", "j57-backup",
)
MAVEN_CONSUMER_JOB_COUNTS = {name: 1 for name in MAVEN_CONSUMER_WORKFLOWS}
MAVEN_CONSUMER_JOB_COUNTS.update({"m3": 7, "m4": 8, "m5": 11})
MAVEN_VALIDATION_JOB_COUNT = 41
SELECTED_TASKS_BY_JOB = {
    "m3": {
        "j28-history": "J28.2", "j30": "J30", "j31": "J31", "j32": "J32",
        "j33": "J33", "j34": "J34", "j35": "J35",
    },
    "m4": {f"j{task}": f"J{task}" for task in range(40, 48)},
    "m5": {
        "j50": "J50", "j51": "J51", "j52": "J52", "j53": "J53", "j54": "J54",
        "j55": "J55", "j56": "J56", "j56_2": "J56.2", "j56_3": "J56.3", "j57": "J57", "j58_4": "J58.4",
    },
}

# Keep CI Action pins outside the Maven dependency lock so they do not invalidate its cache key.


def approved_action_pins(root, dependency_lock):
    ci_lock = json.loads((root / "build/ci-action-lock.json").read_text())
    if ci_lock.get("schemaVersion") != 1 or not isinstance(ci_lock.get("actions"), dict):
        raise ValueError("CI Action lock has an unsupported schema")
    dependency_actions = dependency_lock["actions"]
    ci_actions = ci_lock["actions"]
    if set(dependency_actions).intersection(ci_actions):
        raise ValueError("CI Action pins must not be duplicated across lock files")
    pins = {**dependency_actions, **ci_actions}
    if not pins or any(not isinstance(name, str) or not isinstance(revision, str)
                       or not re.fullmatch(r"[0-9a-f]{40}", revision)
                       for name, revision in pins.items()):
        raise ValueError("CI Actions must use complete immutable SHA pins")
    return pins


def workflow_actions(content, root, pins):
    for action in re.findall(r"^\s*-?\s*uses:\s*([^\s#]+)", content, re.MULTILINE):
        if action.startswith("./"):
            workflow_directory = (root / ".github/workflows").resolve()
            local_workflow = (root / action[2:]).resolve()
            if (local_workflow.parent != workflow_directory
                    or local_workflow.suffix != ".yml"
                    or not local_workflow.is_file()
                    or not re.search(r"(?m)^  workflow_call:\s*$", local_workflow.read_text())):
                raise ValueError("local workflow calls must target an audited reusable workflow")
            continue
        name, separator, revision = action.partition("@")
        if not separator or not re.fullmatch(r"[0-9a-f]{40}", revision) or pins.get(name) != revision:
            raise ValueError("CI action is not an approved immutable pin")


def workflow_job_blocks(content):
    jobs = content.partition("jobs:\n")[2]
    return {
        match.group(1): match.group(0)
        for match in re.finditer(
            r"^  ([A-Za-z_][\w-]*):\n.*?(?=^  [A-Za-z_][\w-]*:|\Z)",
            jobs,
            re.MULTILINE | re.DOTALL,
        )
    }


def expected_status_env(job_id):
    return re.sub(r"[^A-Za-z0-9]+", "_", job_id).upper() + "_RESULT"


def require_status_summary(block, job_ids, label):
    dollar = chr(36)
    expected_needs = "    needs:\n" + "".join(f"      - {job_id}\n" for job_id in job_ids)
    if expected_needs not in block:
        raise ValueError(f"{label} summary must depend on every expected job")
    if "    if: " + dollar + "{{ always() && !cancelled() }}\n" not in block:
        raise ValueError(f"{label} summary must run after failures unless cancelled")
    for job_id in job_ids:
        expected = (
            f"          {expected_status_env(job_id)}: "
            + dollar + "{{ needs." + job_id + ".result }}\n"
        )
        if expected not in block:
            raise ValueError(f"{label} summary is missing {job_id} result")
    selected_gate = (
        "          SELECTED_TASKS: ${{ inputs.selected_tasks }}\n" in block
        and "            expected=skipped\n" in block
        and '            if [[ " $selected_tasks " == *" $task_id "* ]]; then expected=success; fi\n' in block
        and '            if [[ "$result" != "$expected" ]]; then\n' in block
        and '          exit "$failed"\n' in block
    )
    if not selected_gate:
        raise ValueError(f"{label} summary must require selected tasks to succeed and unselected tasks to skip")


def require_ci_status_summary(block, job_ids):
    dollar = chr(36)
    expected_needs = "    needs:\n" + "".join(f"      - {job_id}\n" for job_id in job_ids)
    if expected_needs not in block:
        raise ValueError("CI summary must depend on the plan and every validation job")
    if "    if: " + dollar + "{{ always() }}\n" not in block:
        raise ValueError("CI summary must run after every validation result, including cancellation")

    expected_environment = {
        "PLAN_RESULT": dollar + "{{ needs.plan.result }}",
        "SELECTED_GROUPS": dollar + "{{ needs.plan.outputs.groups }}",
        "RUN_MAVEN": dollar + "{{ needs.plan.outputs.maven }}",
        "FOCUSED_TESTS": dollar + "{{ needs.plan.outputs.focused_tests }}",
        "FOCUSED_CHECKOUT": dollar + "{{ needs.plan.outputs.focused_checkout }}",
        "FOCUSED_VERIFIED_CHECKOUT": dollar + "{{ needs.shared-unit-tests.outputs.focused_checkout }}",
        "PACKAGED_TESTS": dollar + "{{ needs.plan.outputs.packaged_tests }}",
        "WORKFLOW_PACKAGED_TESTS": dollar + "{{ needs.plan.outputs.packaged_tests }}",
        "WORKFLOW_CHECKOUT_SHA": dollar + "{{ github.sha }}",
        "RUN_DOCS": dollar + "{{ needs.plan.outputs.docs }}",
        "STAGE_CANDIDATE_GATE_RESULT": dollar + "{{ needs.stage-candidate-gate.result }}",
        "MAVEN_RESULT": dollar + "{{ needs.maven-dependencies.result }}",
        "SHARED_UNIT_TESTS_RESULT": dollar + "{{ needs.shared-unit-tests.result }}",
        "DOCS_RESULT": dollar + "{{ needs.docs-validation.result }}",
    }
    for group in CI_WORKFLOW_CALL_ORDER:
        result_name = "RESULT_" + re.sub(r"[^A-Za-z0-9]+", "_", group).upper()
        expected_environment[result_name] = dollar + "{{ needs." + group + ".result }}"
    for name, value in expected_environment.items():
        if f"          {name}: {value}\n" not in block:
            raise ValueError(f"CI summary is missing {name}")
    if "run: python3 scripts/verify/ci_impact.py --check-results\n" not in block:
        raise ValueError("CI summary must validate selected and skipped job results")


def require_stage_candidate_gate(block):
    required = (
        "    if: ${{ github.event_name == 'pull_request' }}\n",
        "    runs-on: ubuntu-24.04\n",
        "      stage: ${{ steps.candidate.outputs.stage }}\n",
        "      final_task: ${{ steps.candidate.outputs.final_task }}\n",
        "      candidate_sha: ${{ steps.candidate.outputs.candidate_sha }}\n",
        "      production_only: ${{ steps.candidate.outputs.production_only }}\n",
        "          fetch-depth: 0\n",
        "          persist-credentials: false\n",
        "          EVENT_PATH: ${{ github.event_path }}\n",
        "          REPOSITORY: ${{ github.repository }}\n",
        "          BASE_SHA: ${{ github.event.pull_request.base.sha }}\n",
        "          HEAD_SHA: ${{ github.event.pull_request.head.sha }}\n",
        "python3 -B scripts/verify/stage_acceptance.py validate-pr\n",
        '--event "$EVENT_PATH"\n',
        '--repository "$REPOSITORY"\n',
        '--base "$BASE_SHA"\n',
        '--head "$HEAD_SHA"\n',
        '--output "$GITHUB_OUTPUT"',
    )
    if any(item not in block for item in required):
        raise ValueError("CI must validate stage-candidate pull requests before selection")


def multi_job_summary_policy(workflow, content, validation_job_ids):
    required = {
        "m3.yml": ["j28-history", "j30", "j31", "j32", "j33", "j34", "j35"],
        "m4.yml": ["j40", "j41", "j42", "j43", "j44", "j45", "j46", "j47"],
        "m5.yml": ["j50", "j51", "j52", "j53", "j54", "j55", "j56", "j56_2", "j56_3", "j57", "j58_4"],
    }
    if workflow.name not in required:
        return
    if validation_job_ids != required[workflow.name]:
        raise ValueError(f"{workflow.name} validation job set changed")
    summary = workflow_job_blocks(content).get("summary")
    if not summary:
        raise ValueError(f"{workflow.name} is missing its inner-job summary")
    require_status_summary(summary, validation_job_ids, workflow.name)


MAVEN_CONSUMER_CHECK = ('      - name: 验证当前 runner 的 Maven 缓存\n'
                        '        run: ETCD_HBASE_JDK21_HOME="$JAVA_HOME" scripts/dev/ensure-maven-dependencies.sh\n')


def _maven_preparation_policy(cache_jobs):
    if len(cache_jobs) != 1 or cache_jobs[0][0] != "prepare":
        raise ValueError("Maven cache must have exactly one preparation job")
    block = cache_jobs[0][1]
    if ("run: python3 scripts/verify/test_maven_resilience.py" not in block
            or 'run: ETCD_HBASE_JDK21_HOME="$JAVA_HOME" scripts/dev/ensure-maven-dependencies.sh' not in block
            or "cache-read-only: true" in block):
        raise ValueError("Maven cache must be validated and repaired before it is saved")
    return 1


def _maven_j09_policy(cache_jobs):
    if len(cache_jobs) != 1 or cache_jobs[0][0] != "public-delivery":
        raise ValueError("J09 must use one isolated public-delivery repository")
    block = cache_jobs[0][1]
    match = re.search(r"^          cache-dependency-path: \|\n((?:            \S[^\n]*\n)+)",
                      block, re.MULTILINE)
    seed = 'python3 scripts/dev/seed-j09-maven-cache.py "$HOME/.m2/repository" "$ETCD_HBASE_MAVEN_REPOSITORY"'
    validate = 'scripts/dev/ensure-maven-dependencies.sh'
    build = 'scripts/verify/m0.sh --scope public'
    if (not match or tuple(line.strip() for line in match[1].splitlines()) != MAVEN_CACHE_INPUTS
            or "          cache-read-only: true\n" not in block
            or "ETCD_HBASE_MAVEN_REPOSITORY: ${{ github.workspace }}/.artifacts/m0/j09/maven-repository" not in block
            or any(text not in block for text in (seed, validate, build))
            or not block.index("cache: maven") < block.index(seed) < block.index(validate) < block.index(build)):
        raise ValueError("J09 must seed and validate its isolated repository before the public build")
    return 0


def _maven_consumer_validation(cache_jobs):
    for _, block in cache_jobs:
        if MAVEN_CONSUMER_CHECK not in block or block.index(MAVEN_CONSUMER_CHECK) < block.index("cache: maven"):
            raise ValueError("each Maven cache consumer must validate and repair its own repository")


def _maven_focused_policy(cache_jobs):
    if len(cache_jobs) != 1 or cache_jobs[0][0] != "focused-regression":
        raise ValueError("focused regression must use one validated Maven cache")
    block = cache_jobs[0][1]
    match = re.search(r"^          cache-dependency-path: \|\n((?:            \S[^\n]*\n)+)",
                      block, re.MULTILINE)
    if (not match or tuple(line.strip() for line in match[1].splitlines()) != MAVEN_CACHE_INPUTS
            or "          cache-read-only: true\n" not in block
            or "      - name: 验证普通单测定向执行链\n" not in block
            or block.index(MAVEN_CONSUMER_CHECK) > block.index("      - name: 验证普通单测定向执行链\n")):
        raise ValueError("focused regression must validate its read-only Maven cache before tests")
    return 0


def _maven_index_policy(cache_jobs):
    blocks = [block for job, block in cache_jobs if job == "index"]
    if (len(cache_jobs) != 1 or len(blocks) != 1
            or "if: github.ref == 'refs/heads/main'" not in blocks[0]
            or "cache-read-only: true" not in blocks[0]
            or "-DskipTests test-compile" not in blocks[0]):
        raise ValueError("the Java index compiler must use read-only Maven caching on main")
    return 0


def _maven_orchestration_policy(cache_jobs):
    if len(cache_jobs) != 1 or cache_jobs[0][0] != "shared-unit-tests":
        raise ValueError("CI orchestration must have exactly one shared Maven unit-test consumer")
    block = cache_jobs[0][1]
    match = re.search(
        r"^          cache-dependency-path: \|\n((?:            \S[^\n]*\n)+)",
        block,
        re.MULTILINE,
    )
    if (not match or tuple(line.strip() for line in match[1].splitlines()) != MAVEN_CACHE_INPUTS
            or "    needs: [stage-candidate-gate, plan, maven-dependencies]\n" not in block
            or "needs.plan.outputs.unit_test_provider == 'shared-unit-tests'" not in block
            or "needs.maven-dependencies.result == 'success'" not in block
            or "          cache-read-only: true\n" not in block
            or "--run-shared-unit-tests" not in block):
        raise ValueError("shared unit tests must use the locked Maven cache after successful preparation")
    return 1


def _maven_group_policy(workflow, content, cache_jobs):
    group = Path(workflow).stem
    if group not in MAVEN_CONSUMER_JOB_COUNTS:
        raise ValueError("unexpected Maven cache consumer workflow")
    input_declaration = (
        "  workflow_call:\n"
        "    inputs:\n"
        "      maven_preparation_result:\n"
        "        description: Result of the shared Maven preparation job.\n"
        "        required: true\n"
        "        type: string\n"
    )
    if input_declaration not in content:
        raise ValueError("Maven consumers must require the shared preparation result")
    if group in SELECTED_TASKS_BY_JOB and (
            "      selected_tasks:\n"
            "        description: JSON task IDs selected by the shared CI impact map.\n"
            "        required: true\n"
            "        type: string\n" not in content):
        raise ValueError("stage workflows must require the shared selected-task map")

    dollar = chr(36)
    validation_job_ids = []
    m5_dependencies = {
        "j56_2": ("j56",),
        "j56_3": ("j56", "j56_2"),
    }
    for job_id, block in cache_jobs:
        match = re.search(
            r"^          cache-dependency-path: \|\n((?:            \S[^\n]*\n)+)",
            block,
            re.MULTILINE,
        )
        if not match or tuple(line.strip() for line in match[1].splitlines()) != MAVEN_CACHE_INPUTS:
            raise ValueError("Maven cache producer and consumers must use the same complete input key")
        validation_job_ids.append(job_id)
        dependency = m5_dependencies.get(job_id) if group == "m5" else None
        condition_match = re.search(r"^    if: (.+)$", block, re.MULTILINE)
        condition = condition_match.group(1) if condition_match else ""
        needs_match = re.search(
            r"^    needs:\n((?:      - [^\n]+\n)+)", block, re.MULTILINE)
        has_needs = re.search(r"^    needs:", block, re.MULTILINE) is not None
        actual_needs = (
            tuple(re.findall(r"^      - ([^\n]+)$", needs_match[1], re.MULTILINE))
            if needs_match else None
        )
        required = (
            "!cancelled()",
            "          PREPARATION_RESULT: " + dollar + "{{ inputs.maven_preparation_result }}\n",
            '        run: test "$PREPARATION_RESULT" = success\n',
            "          cache-read-only: true\n",
        )
        selected_task = SELECTED_TASKS_BY_JOB.get(group, {}).get(job_id)
        selection_condition = (
            f"contains(fromJSON(inputs.selected_tasks), '{selected_task}')"
            if selected_task else None
        )
        dependency_conditions = (
            ("success()", *(f"needs.{name}.result == 'success'" for name in dependency))
            if dependency else ()
        )
        if (any(item not in condition for item in required[:1])
                or any(item not in block for item in required[1:])
                or (selection_condition and selection_condition not in condition)
                or any(item not in condition for item in dependency_conditions)
                or (dependency is None and has_needs)
                or (dependency is not None and actual_needs != dependency)):
            raise ValueError(
                "Maven test jobs must use the declared task/dependency gates, require preparation, "
                "and read the cache only")
        gate = block.find('run: test "$PREPARATION_RESULT" = success')
        checkout = block.find("uses: actions/checkout@")
        if gate < 0 or (checkout >= 0 and gate > checkout):
            raise ValueError("Maven preparation must be checked before test setup")
    if len(cache_jobs) != MAVEN_CONSUMER_JOB_COUNTS[group]:
        raise ValueError(f"{group} Maven validation job count changed")
    multi_job_summary_policy(workflow, content, validation_job_ids)
    return len(cache_jobs)


def maven_cache_policy(workflow, content):
    """Return counted preparation/shared jobs or validation jobs; independent jobs count as zero."""
    jobs = workflow_job_blocks(content)
    cache_jobs = [(job_id, block) for job_id, block in jobs.items()
                  if "          cache: maven\n" in block]
    if not cache_jobs and workflow.name in ("j09.yml", "ci-focused-regression.yml"):
        raise ValueError("independent verification must restore its read-only Maven cache")
    if not cache_jobs:
        return 0
    if workflow.name == Path(MAVEN_PREPARATION).name:
        return _maven_preparation_policy(cache_jobs)
    if workflow.name == "j09.yml":
        return _maven_j09_policy(cache_jobs)
    _maven_consumer_validation(cache_jobs)
    if workflow.name == "ci-focused-regression.yml":
        return _maven_focused_policy(cache_jobs)
    if workflow.name == "java-test-index.yml":
        return _maven_index_policy(cache_jobs)
    if workflow.name == Path(MAVEN_ORCHESTRATION).name:
        return _maven_orchestration_policy(cache_jobs)
    return _maven_group_policy(workflow, content, cache_jobs)


def locked_jdk_archive_policy(workflow, content):
    """Require every pinned JDK setup to restore and verify its locked archive."""
    jobs = workflow_job_blocks(content)
    setup_jobs = [
        (job_id, block)
        for job_id, block in jobs.items()
        if "distribution: jdkfile\n" in block
    ]
    for job_id, block in setup_jobs:
        required = (
            "id: jdk-cache\n",
            "uses: actions/cache@",
            "path: ${{ runner.temp }}/locked-temurin-jdk.tar.gz\n",
            "key: locked-jdk21-${{ runner.os }}-${{ hashFiles('build/dependency-lock.json') }}\n",
            "if: steps.jdk-cache.outputs.cache-hit != 'true'\n",
            'run: python3 scripts/dev/download-locked-jdk.py --output "$RUNNER_TEMP/locked-temurin-jdk.tar.gz"\n',
            'run: python3 scripts/dev/download-locked-jdk.py --verify "$RUNNER_TEMP/locked-temurin-jdk.tar.gz"\n',
            "java-version: '21'\n",
            "jdk-file: ${{ runner.temp }}/locked-temurin-jdk.tar.gz\n",
        )
        if any(item not in block for item in required):
            raise ValueError(f"{workflow.name}:{job_id} must cache and verify the locked JDK archive")
    return len(setup_jobs)


def ci_orchestration_policy(root, content=None):
    path = root / MAVEN_ORCHESTRATION
    content = content if content is not None else path.read_text()
    dollar = chr(36)
    expected_events = (
        "  push:\n"
        "    branches:\n"
        "      - main\n"
        "  pull_request:\n"
        "    branches:\n"
        "      - main\n"
        "  merge_group:\n"
        "    types:\n"
        "      - checks_requested\n"
        "  workflow_dispatch:\n"
        "    inputs:\n"
        "      stage:\n"
        "        description: 阶段候选\n"
        "        required: true\n"
        "        type: string\n"
        "      final_task:\n"
        "        description: 阶段最终任务声明\n"
        "        required: true\n"
        "        type: string\n"
        "      candidate_sha:\n"
        "        description: 要运行全量验证的完整候选 commit SHA\n"
        "        required: true\n"
        "        type: string"
    )
    events = content.partition("on:\n")[2].partition("\n\npermissions:\n")[0]
    if events != expected_events:
        raise ValueError("CI triggers and extensible stage inputs must match the public policy")

    reusable_workflows = {MAVEN_PREPARATION, *CI_WORKFLOW_CALLS.values()}
    for reusable_workflow in reusable_workflows:
        reusable_content = (root / reusable_workflow).read_text()
        reusable_events = reusable_content.partition("on:\n")[2].partition("\n\npermissions:\n")[0]
        triggers = re.findall(r"(?m)^  ([A-Za-z_][\w-]*):[ \t]*$", reusable_events)
        if triggers != ["workflow_call"]:
            raise ValueError(f"{reusable_workflow} must run only through the CI orchestrator")

    jobs = workflow_job_blocks(content)
    expected_job_ids = {
        "stage-candidate-gate", "plan", "maven-dependencies", "shared-unit-tests",
        "docs-validation", "ci-result",
        *CI_WORKFLOW_CALLS,
    }
    if set(jobs) != expected_job_ids:
        raise ValueError("CI orchestration must call every expected verification workflow exactly once")

    require_stage_candidate_gate(jobs["stage-candidate-gate"])

    plan = jobs["plan"]
    if ("    name: CI · 计算影响范围\n" not in plan
            or "    needs: [stage-candidate-gate]\n" not in plan
            or "needs.stage-candidate-gate.result != 'failure'" not in plan
            or "needs.stage-candidate-gate.result != 'cancelled'" not in plan
            or "python3 scripts/verify/test_ci_impact.py\n" not in plan
            or "python3 scripts/verify/ci_impact.py" not in plan
            or "      groups: " + dollar + "{{ steps.selection.outputs.groups }}\n" not in plan
            or "      unit_test_provider: " + dollar + "{{ steps.selection.outputs.unit_test_provider }}\n" not in plan
            or "      expected_shared_unit_result: " + dollar + "{{ steps.selection.outputs.expected_shared_unit_result }}\n" not in plan):
        raise ValueError("CI must test and publish the impact selection before scheduling validation")

    preparation = jobs["maven-dependencies"]
    if ("    needs: plan\n" not in preparation
            or "needs.plan.outputs.maven == 'true'" not in preparation
            or f"    uses: ./{MAVEN_PREPARATION}\n" not in preparation):
        raise ValueError("CI must call Maven preparation once when a selected check needs it")
    shared_tests = jobs["shared-unit-tests"]
    job_condition = (
        "    if: >-\n"
        "      ${{ !cancelled() && needs.plan.result == 'success' &&\n"
        "          (needs.plan.outputs.unit_test_provider == 'shared-unit-tests' ||\n"
        "           needs.plan.outputs.focused_tests != '[]') &&\n"
        "          needs.maven-dependencies.result == 'success' }}\n"
    )
    focused_step = shared_tests.partition("      - name: 执行并核对定向 Maven 测试\n")[2].partition("      - name:")[0]
    shared_step = shared_tests.partition("      - name: 执行与任务门禁共用映射的单元测试\n")[2]
    stage_inputs = (
        "          STAGE: " + dollar
        + "{{ inputs.stage || needs.stage-candidate-gate.outputs.stage || '' }}\n",
        "          FINAL_TASK: " + dollar
        + "{{ inputs.final_task || needs.stage-candidate-gate.outputs.final_task || '' }}\n",
        "          CANDIDATE_SHA: " + dollar
        + "{{ inputs.candidate_sha || needs.stage-candidate-gate.outputs.candidate_sha || '' }}\n",
    )
    if ("    needs: [stage-candidate-gate, plan, maven-dependencies]\n" not in shared_tests
            or job_condition not in shared_tests.partition("    steps:\n")[0]
            or "        if: needs.plan.outputs.focused_tests != '[]'\n" not in focused_step
            or "--run-focused-tests" not in focused_step
            or "        if: needs.plan.outputs.unit_test_provider == 'shared-unit-tests'\n" not in shared_step
            or any(item not in shared_step for item in stage_inputs)
            or "--run-shared-unit-tests" not in shared_step):
        raise ValueError("shared test job must run focused suites and its selected provider checks")
    for job_id, workflow in MAVEN_CONSUMER_WORKFLOWS.items():
        block = jobs[job_id]
        required = (
            "    needs: [plan, maven-dependencies, shared-unit-tests]\n",
            "needs.plan.result == 'success'",
            "needs.maven-dependencies.result == 'success'",
            "needs.shared-unit-tests.result == needs.plan.outputs.expected_shared_unit_result",
            "contains(fromJSON(needs.plan.outputs.groups), '" + job_id + "')",
            f"    uses: ./{workflow}\n",
            "    with:\n"
            "      maven_preparation_result: " + dollar + "{{ needs.maven-dependencies.result }}\n",
        )
        if any(item not in block for item in required):
            raise ValueError(f"{job_id} must run only when selected after shared Maven preparation")
    for job_id, workflow in INDEPENDENT_CI_WORKFLOWS.items():
        independent = jobs[job_id]
        if ("    needs: plan\n" not in independent
                or f"contains(fromJSON(needs.plan.outputs.groups), '{job_id}')" not in independent
                or f"    uses: ./{workflow}\n" not in independent
                or "maven_preparation_result:" in independent):
            raise ValueError(f"{job_id} must run only when selected and independently of Maven preparation")

    m5 = jobs["m5"]
    if "      packaged_tests: " + dollar + "{{ needs.plan.outputs.packaged_tests }}\n" not in m5:
        raise ValueError("M5 must receive the planned packaged test list")
    m5_workflow = workflow_job_blocks((root / CI_WORKFLOW_CALLS["m5"]).read_text())
    packaged_job = m5_workflow["j56_3"]
    if ("PACKAGED_TESTS: " + dollar + "{{ inputs.packaged_tests }}" not in packaged_job
            or "--j56-package-root" not in packaged_job
            or "scripts/verify/m5.sh --scope public --task J56.3" not in packaged_job):
        raise ValueError("J56.3 must execute planned full suites with its bound runtime package")
    m5_script = (root / "scripts/verify/m5.sh").read_text()
    if ("ci_packaged_tests.py selectors" not in m5_script
            or "ci_packaged_tests.py verify" not in m5_script
            or 'env J56_TEST_RUNTIME_DIR="$package_root/runtime"' not in m5_script):
        raise ValueError("J56.3 must add and verify complete suites on its bound runtime")

    docs = jobs["docs-validation"]
    if ("    needs: plan\n" not in docs
            or "needs.plan.outputs.docs == 'true'" not in docs
            or "git diff --check" not in docs):
        raise ValueError("CI must run the document diff check only when documents changed")

    summary = jobs["ci-result"]
    expected_summary_jobs = [
        "plan", "stage-candidate-gate", "maven-dependencies", "shared-unit-tests",
        "docs-validation", *CI_WORKFLOW_CALL_ORDER,
    ]
    require_ci_status_summary(summary, expected_summary_jobs)
    return {
        "maven_preparation_calls": 1,
        "maven_consumer_workflows": len(MAVEN_CONSUMER_WORKFLOWS),
        "maven_validation_jobs": MAVEN_VALIDATION_JOB_COUNT,
        "stable_summary_gate": True,
        "stage_candidate_gate": True,
        "j09_independent": True,
    }


def static_policy(root=ROOT):
    lock = json.loads((root / "build/dependency-lock.json").read_text())
    action_pins = approved_action_pins(root, lock)
    settings = ET.parse(root / "build/maven-settings-public.xml").getroot()
    namespace = {"m": "http://maven.apache.org/SETTINGS/1.2.0"}
    mirrors = settings.findall("m:mirrors/m:mirror", namespace)
    if (len(mirrors) != 1
            or mirrors[0].findtext("m:url", "", namespace)
                != "https://maven-central.storage-download.googleapis.com/maven2"
            or mirrors[0].findtext("m:mirrorOf", "", namespace) != "*"
            or settings.findall("m:servers", namespace)):
        raise ValueError("public Maven settings must use only Central without credentials")
    runtime = lock["runtimeImage"]
    if runtime["javaRelease"] != lock["jdk"]["release"] or runtime["platform"] != "linux/amd64" or not re.fullmatch(r"sha256:[0-9a-f]{64}", runtime["platformDigest"]) or not runtime["reference"].endswith("@" + runtime["platformDigest"]):
        raise ValueError("runtime platform and locked JDK patch differ")
    if (root / "server/src/main/docker/Dockerfile.m0").read_text().splitlines()[0] != "FROM " + runtime["reference"]:
        raise ValueError("Dockerfile does not use the exact locked image")
    workflows = sorted((root / ".github/workflows").glob("*.yml"))
    if not workflows:
        raise ValueError("public verification workflows are missing")
    preparation_jobs = 0
    consumer_jobs = 0
    locked_jdk_jobs = 0
    for workflow in workflows:
        content = workflow.read_text()
        if "pull_request_target" in content or re.search(r"secrets\s*[.\[]", content) or re.search(r"permissions\s*:\s*(?:write-all|[\s\S]*?contents\s*:\s*write)", content):
            raise ValueError("M0 public CI must not request target secrets or write access")
        workflow_actions(content, root, action_pins)
        cache_jobs = maven_cache_policy(workflow, content)
        locked_jdk_jobs += locked_jdk_archive_policy(workflow, content)
        if workflow.name == Path(MAVEN_PREPARATION).name:
            preparation_jobs += cache_jobs
        else:
            consumer_jobs += cache_jobs
        checkout_lines = content.splitlines()
        for index, line in enumerate(checkout_lines):
            match = re.match(r"^([ \t]*)-[ \t]*uses:[ \t]*actions/checkout@", line)
            if not match:
                continue
            indent = len(match.group(1))
            block = [line]
            for next_line in checkout_lines[index + 1:]:
                next_step = re.match(r"^([ \t]*)-[ \t]", next_line)
                if next_step and len(next_step.group(1)) == indent:
                    break
                if next_line.strip() and len(next_line) - len(next_line.lstrip(" \t")) < indent:
                    break
                block.append(next_line)
            if "persist-credentials: false" not in "\n".join(block):
                raise ValueError("checkout credentials must not persist")
    if preparation_jobs != 1 or consumer_jobs != MAVEN_VALIDATION_JOB_COUNT:
        raise ValueError(f"CI must keep one Maven preparation job and all {MAVEN_VALIDATION_JOB_COUNT} Maven validation jobs")
    if locked_jdk_jobs != MAVEN_VALIDATION_JOB_COUNT + 4:
        raise ValueError("every Java validation job must restore the locked JDK archive")
    orchestration = ci_orchestration_policy(root)
    return {"workflows": len(workflows), "immutable_action_pins": len(action_pins),
            "runtime_base": runtime["reference"], "public_maven_only": True,
            "maven_preparation_jobs": preparation_jobs,
            "maven_preparation_calls": orchestration["maven_preparation_calls"],
            "maven_consumer_workflows": orchestration["maven_consumer_workflows"],
            "maven_validation_jobs": consumer_jobs,
            "locked_jdk_archive_jobs": locked_jdk_jobs,
            "stable_summary_gate": orchestration["stable_summary_gate"],
            "j09_independent": orchestration["j09_independent"]}


def actual_go_policy(root=ROOT):
    result = subprocess.run([str(root / "scripts/dev/go-m0.sh"), "env", "-json", *GO_POLICY],
                            cwd=root, text=True, capture_output=True, timeout=300, check=True)
    environment = json.loads(result.stdout)
    if environment != GO_POLICY:
        raise ValueError("actual Go environment differs from public verification policy")
    return environment


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    result = static_policy()
    result["actual_go_environment"] = actual_go_policy()
    arguments.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, KeyError, ET.ParseError, subprocess.SubprocessError):
        raise SystemExit("public build policy rejected") from None
