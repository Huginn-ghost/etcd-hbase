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
    "scripts/dev/maven-repository.sh", "scripts/dev/prepare-maven-dependencies.py",
    "scripts/dev/ensure-maven-dependencies.sh", "scripts/dev/maven-dependencies-bundle.py",
    MAVEN_PREPARATION, ".github/workflows/maven-cache-warm.yml",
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
PR_WORKFLOW_CALLS = (
    "ci-focused-regression", "j58-5-default-isolation", "j59-1-public-build", "j59-3-e2e",
)
MAVEN_CONSUMER_JOB_COUNTS = {name: 1 for name in MAVEN_CONSUMER_WORKFLOWS}
MAVEN_CONSUMER_JOB_COUNTS.update({"m3": 7, "m4": 8, "m5": 11})
MAVEN_VALIDATION_JOB_COUNT = 42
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


def maven_restore_action_policy(root=ROOT, content=None):
    path = root / ".github/actions/restore-maven-cache/action.yml"
    content = content if content is not None else path.read_text()
    required = (
        "  mode:\n",
        "    default: verified\n",
        "    required: true\n",
        "  restore-keys:\n",
        "value: ${{ steps.restore.outputs.cache-hit }}\n",
        "uses: actions/cache/restore@0400d5f644dc74513175e3cd8d07132dd4860809\n",
        "path: ~/.m2/repository\n",
        "key: ${{ inputs.key }}\n",
        "path: ~/.m2/wrapper/dists\n",
        "hashFiles('.mvn/wrapper/maven-wrapper.properties')",
        'purpose=artifact\n',
        'if [[ "$CACHE_MODE" == seed ]]; then\n',
        'elif [[ "$CACHE_HIT" == true && "$MATCHED_KEY" == "$EXPECTED_KEY" ]]; then\n',
        '          purpose=offline\n',
        "EXPECTED_KEY: ${{ inputs.key }}\n",
        "CACHE_HIT: ${{ steps.restore.outputs.cache-hit }}\n",
        "MATCHED_KEY: ${{ steps.restore.outputs.cache-matched-key }}\n",
        '          --source-output "$GITHUB_OUTPUT"\n',
        "value: ${{ steps.ready.outputs.source }}\n",
        '--wrapper-directory "$HOME/.m2/wrapper/dists"',
        "Unsupported Maven cache restore mode",
    )
    if any(item not in content for item in required) or "actions/cache/save@" in content:
        raise ValueError("Maven restore action must restore the repository and Wrapper caches without saving")
    if content.count("uses: actions/cache/restore@") != 2:
        raise ValueError("Maven repository and Wrapper caches must be restored separately")
    order = (
        "- name: Restore the independent Maven Wrapper distribution cache",
        "scripts/dev/maven-dependencies-bundle.py restore",
        "scripts/dev/ensure-maven-dependencies.sh --check-only",
        "MAVEN_CI_OFFLINE=true",
    )
    positions = [content.find(marker) for marker in order]
    if -1 in positions or positions != sorted(positions):
        raise ValueError("Maven and Wrapper bundles must be recovered before offline consumer checks")
    return True


def workflow_actions(content, root, pins):
    for action in re.findall(r"^\s*-?\s*uses:\s*([^\s#]+)", content, re.MULTILINE):
        if action.startswith("./"):
            local_path = (root / action[2:]).resolve()
            workflow_directory = (root / ".github/workflows").resolve()
            action_directory = (root / ".github/actions/restore-maven-cache").resolve()
            if local_path.parent == workflow_directory and local_path.suffix == ".yml":
                if (not local_path.is_file()
                        or not re.search(r"(?m)^  workflow_call:\s*$", local_path.read_text())):
                    raise ValueError("local workflow calls must target an audited reusable workflow")
                continue
            action_file = local_path / "action.yml" if local_path == action_directory else local_path
            if (local_path not in (action_directory, action_directory / "action.yml")
                    or not action_file.is_file()):
                raise ValueError("local actions must target the explicitly audited Maven restore action")
            action_content = action_file.read_text()
            if "using: composite\n" not in action_content:
                raise ValueError("the Maven restore action must remain a composite action")
            workflow_actions(action_content, root, pins)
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
    summary_condition = (
        "    if: ${{ always() && (github.event_name != 'pull_request' || needs.stage-candidate-gate.result != 'skipped') }}\n"
    )
    if summary_condition not in block:
        raise ValueError("CI summary must run after every non-draft validation result, including cancellation")

    expected_environment = {
        "PLAN_RESULT": dollar + "{{ needs.plan.result }}",
        "SELECTED_GROUPS": dollar + "{{ needs.plan.outputs.groups }}",
        "SELECTED_PR_CHECKS": dollar + "{{ needs.plan.outputs.pr_checks }}",
        "RUN_MAVEN": dollar + "{{ needs.plan.outputs.maven }}",
        "FOCUSED_TESTS": dollar + "{{ needs.plan.outputs.focused_tests }}",
        "FOCUSED_CHECKOUT": dollar + "{{ needs.plan.outputs.focused_checkout }}",
        "FOCUSED_VERIFIED_CHECKOUT": dollar + "{{ needs.shared-unit-tests.outputs.focused_checkout }}",
        "PACKAGED_TESTS": dollar + "{{ needs.plan.outputs.packaged_tests }}",
        "WORKFLOW_PACKAGED_TESTS": dollar + "{{ needs.plan.outputs.packaged_tests }}",
        "WORKFLOW_CHECKOUT_SHA": dollar + "{{ github.sha }}",
        "RUN_DOCS": dollar + "{{ needs.plan.outputs.docs }}",
        "STAGE_CANDIDATE_GATE_RESULT": dollar + "{{ needs.stage-candidate-gate.result }}",
        "RESULT_M5_STAGE_AGGREGATE": dollar + "{{ needs.m5-stage-aggregate.result }}",
        "MAVEN_RESULT": dollar + "{{ needs.maven-dependencies.result }}",
        "SHARED_UNIT_TESTS_RESULT": dollar + "{{ needs.shared-unit-tests.result }}",
        "DOCS_RESULT": dollar + "{{ needs.docs-validation.result }}",
    }
    for group in (*CI_WORKFLOW_CALL_ORDER, *PR_WORKFLOW_CALLS):
        result_name = "RESULT_" + re.sub(r"[^A-Za-z0-9]+", "_", group).upper()
        expected_environment[result_name] = dollar + "{{ needs." + group + ".result }}"
    for name, value in expected_environment.items():
        if f"          {name}: {value}\n" not in block:
            raise ValueError(f"CI summary is missing {name}")
    if "run: python3 scripts/verify/ci_impact.py --check-results\n" not in block:
        raise ValueError("CI summary must validate selected and skipped job results")


def require_stage_candidate_gate(block):
    required = (
        "    if: ${{ github.event_name == 'pull_request' && !github.event.pull_request.draft }}\n",
        "    runs-on: ubuntu-24.04\n",
        "      stage: ${{ steps.candidate.outputs.stage }}\n",
        "      final_task: ${{ steps.candidate.outputs.final_task }}\n",
        "      candidate_sha: ${{ steps.candidate.outputs.candidate_sha }}\n",
        "      production_only: ${{ steps.candidate.outputs.production_only }}\n",
        "          fetch-depth: 0\n",
        "          persist-credentials: false\n",
        "        if: github.base_ref == 'main'\n",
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


MAVEN_RESTORE_ACTION = "uses: ./.github/actions/restore-maven-cache\n"
MAVEN_CHECK_COMMAND = "scripts/dev/ensure-maven-dependencies.sh --check-only"
MAVEN_CONSUMER_CHECK = "scripts/dev/ensure-maven-dependencies.sh --check-only\n"
MAVEN_PREPARATION_GATE = 'run: test "$PREPARATION_RESULT" = success\n'
MAVEN_EXACT_HIT_GATE = 'echo "The prepared Maven snapshot could not be restored by its exact key" >&2\n'
MAVEN_FINGERPRINT_EXPRESSION = "hashFiles(" + ", ".join(f"'{item}'" for item in MAVEN_CACHE_INPUTS) + ")"


def missing_maven_requirements(block, required):
    return [f"missing {item.strip()!r}" for item in required if item not in block]


def maven_snapshot_identity_errors(block):
    required = (
        "path: ~/.m2/repository\n",
        "path: ~/.m2/wrapper/dists\n",
        "key: maven-wrapper-v1-${{ runner.os }}-${{ runner.arch }}-${{ hashFiles('.mvn/wrapper/maven-wrapper.properties') }}\n",
        f"CACHE_FINGERPRINT: ${{{{ {MAVEN_FINGERPRINT_EXPRESSION} }}}}\n",
        "cache-matched-key",
        "steps.maven-cache.outputs.cache-matched-key",
        "  printf 'fingerprint=%s\\n' \"$CACHE_FINGERPRINT\"\n",
        "  printf 'key=%s\\n' \"$prefix\"\n",
        '} >> "$GITHUB_OUTPUT"\n',
        "steps.snapshot-key.outputs.fingerprint",
        "GITHUB_RUN_ID",
        "GITHUB_RUN_ATTEMPT",
        MAVEN_FINGERPRINT_EXPRESSION,
        "CACHE_SCOPE: ${{ github.ref == 'refs/heads/main' && 'main' || (github.event_name == 'pull_request' && format('pr-{0}', github.event.pull_request.number)) || format('run-{0}', github.run_id) }}\n",
    )
    errors = missing_maven_requirements(block, (*required, "uses: actions/cache/restore@"))
    same_fingerprint_main = (
        "maven-v1-${{ runner.os }}-${{ runner.arch }}-main-"
        "${{ steps.snapshot-key.outputs.fingerprint }}\n"
    )
    compatibility_main = "maven-v1-${{ runner.os }}-${{ runner.arch }}-main-\n"
    same_fallback_position = block.find(same_fingerprint_main)
    compatibility_fallback_position = block.find(compatibility_main)
    if same_fallback_position < 0:
        errors.append("the same-fingerprint main fallback must be present")
    if compatibility_fallback_position < 0:
        errors.append("the compatible main fallback must be present")
    if block.count(MAVEN_FINGERPRINT_EXPRESSION) != 1:
        errors.append("the dependency fingerprint must be declared exactly once")
    if (same_fallback_position >= 0 and compatibility_fallback_position >= 0
            and same_fallback_position > compatibility_fallback_position):
        errors.append("the exact main fallback must precede the compatible fallback")
    if "${{ env.CACHE_SCOPE }}" in block:
        errors.append("the cache scope must not be indirect")
    run_specific_key = 'printf \'key=%s-%s-%s\\n\' "$prefix" "$GITHUB_RUN_ID" "$GITHUB_RUN_ATTEMPT"'
    if run_specific_key in block:
        errors.append("the complete cache key must be stable across runs")
    return errors


def maven_snapshot_validation_errors(block):
    save = "uses: actions/cache/save@"
    required = (
        "if: steps.wrapper-cache.outputs.cache-hit != 'true'\n",
        "continue-on-error: true\n",
        "scripts/dev/ensure-maven-dependencies.sh --check-only",
        "steps.verified-snapshot.outputs.key",
        "REPAIR_KEY: ${{ steps.snapshot-key.outputs.repair_key }}\n",
        "if: steps.maven-cache.outputs.cache-matched-key == steps.snapshot-key.outputs.key\n",
        'if [[ "$MATCHED_KEY" == "$EXACT_KEY" && "$EXACT_CHECK" != success ]]; then\n',
        "if: steps.verified-snapshot.outputs.key != steps.maven-cache.outputs.cache-matched-key\n",
        "key: ${{ steps.verified-snapshot.outputs.key }}\n",
    )
    errors = missing_maven_requirements(block, required)
    exact_validation = block.partition("      - name: 验证完整 key 的 Maven 缓存\n")[2].partition(
        "\n      - name:")[0]
    pr_validation = block.partition("      - name: 准备并校验 Maven 依赖和 Wrapper\n")[2].partition(
        "\n      - name:")[0]
    snapshot_save = block.partition("      - name: 保存已验证的 Maven 依赖快照\n")[2].partition(
        "\n      - name:")[0]
    if save not in snapshot_save or "path: ~/.m2/repository\n" not in snapshot_save:
        errors.append("the verified Maven repository must be saved in its own cache step")
    if "scripts/dev/maven-dependencies-bundle.py check" not in exact_validation:
        errors.append("an exact cache hit must pass offline validation")
    if "scripts/dev/ensure-maven-dependencies.sh --check-only" not in pr_validation:
        errors.append("a PR bundle must pass offline validation before consumption")
    validation_position = block.find("scripts/dev/ensure-maven-dependencies.sh --check-only\n")
    snapshot_save_position = block.find(save)
    if (validation_position < 0 or snapshot_save_position < 0
            or validation_position > snapshot_save_position):
        errors.append("the Maven repository must be validated before saving")
    if "run: python3 scripts/verify/test_maven_resilience.py" not in block:
        errors.append("the preparation job must run Maven resilience regressions")
    return errors


def maven_bundle_production_errors(block):
    required = (
        "github.ref == 'refs/heads/main' && runner.arch == 'X64'",
        "path: /home/runner/.m2/repository\n",
        "path: /home/runner/.m2/wrapper/dists\n",
        "setup-java-${{ runner.os }}-x64-maven-\n",
        "setup-java-${{ runner.os }}-x64-maven-wrapper-",
        ' --purpose prepare --base "$UPSTREAM_BASE"\n',
        'export MAVEN_USER_HOME="$verify_maven_home"\n',
        "if: github.workflow == 'CI · 主干 Maven 依赖缓存预热'\n",
        "scripts/dev/maven-dependencies-bundle.py pack \\\n",
        "scripts/dev/maven-dependencies-bundle.py verify \\\n",
        "scripts/dev/mvn21.sh -B -ntp -o -pl server -am test\n",
        "-Pj04-hbase-local -DskipTests test-compile\n",
        "uses: actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02\n",
        "retention-days: 14\n",
    )
    marker = "      - name: 按审阅输入准备受控 Maven bundle\n"
    candidate_step = block.partition(marker)[2].partition("\n      - name:")[0]
    errors = missing_maven_requirements(block, required)
    if "ETCD_HBASE_JDK21_HOME: ${{ env.JAVA_HOME }}" not in candidate_step:
        errors.append("candidate Maven prefetch must receive the locked JDK")
    return errors


def _maven_preparation_policy(jobs, content):
    if len(jobs) != 1 or jobs[0][0] != "prepare":
        raise ValueError("Maven cache must have exactly one preparation job")
    block = jobs[0][1]
    policy_failures = [
        *maven_snapshot_identity_errors(block),
        *maven_snapshot_validation_errors(block),
        *maven_bundle_production_errors(block),
    ]
    if policy_failures:
        raise ValueError(
            "Maven snapshot keys must be stable, use ordered main fallbacks, "
            "and save only after validation or repair: " + "; ".join(policy_failures)
        )
    if "      maven_cache_key:\n        description: Complete key of the checked Maven repository snapshot.\n        value: ${{ jobs.prepare.outputs.maven_cache_key }}\n" not in content:
        raise ValueError("the preparation workflow must expose its validated snapshot key")
    return 1


def _main_seed_action(block):
    action_position = block.find(MAVEN_RESTORE_ACTION)
    fingerprint_key = (
        "maven-v1-${{ runner.os }}-${{ runner.arch }}-main-${{ "
        + MAVEN_FINGERPRINT_EXPRESSION + " }}"
    )
    same_fingerprint_fallback = fingerprint_key + "\n"
    compatibility_fallback = "maven-v1-${{ runner.os }}-${{ runner.arch }}-main-\n"
    if (action_position < 0 or "          mode: seed\n" not in block
            or f"key: {fingerprint_key}\n" not in block
            or "restore-keys: |\n" not in block
            or same_fingerprint_fallback not in block
            or compatibility_fallback not in block
            or block.index(same_fingerprint_fallback) > block.index(compatibility_fallback)):
        raise ValueError(
            "independent Maven consumers must request the stable exact main snapshot "
            "before compatible fallbacks"
        )
    return action_position


def _maven_j09_policy(jobs):
    if len(jobs) != 1 or jobs[0][0] != "public-delivery":
        raise ValueError("J09 must use one isolated public-delivery repository")
    block = jobs[0][1]
    seed = 'python3 scripts/dev/seed-j09-maven-cache.py "$HOME/.m2/repository" "$ETCD_HBASE_MAVEN_REPOSITORY"'
    validate = 'scripts/dev/ensure-maven-dependencies.sh --check-only'
    build = 'scripts/verify/m0.sh --scope public'
    action = _main_seed_action(block)
    wrapper_prepare = block.find("module.prepare_maven_wrapper(output)", action)
    seed_position = block.find(seed, action)
    validation_position = block.find(validate, seed_position)
    build_position = block.find(build, validation_position)
    if ("ETCD_HBASE_MAVEN_REPOSITORY: ${{ github.workspace }}/.artifacts/m0/j09/maven-repository" not in block
            or any(text not in block for text in (seed, validate, build))
            or "'j09-maven-wrapper'" not in block
            or not action < wrapper_prepare < seed_position < validation_position < build_position
            or "cache: maven\n" in block):
        raise ValueError(
            "J09 must retry transient Wrapper startup before seeding and validating its isolated repository"
        )
    return 0


def _maven_focused_policy(jobs):
    if len(jobs) != 1 or jobs[0][0] != "focused-regression":
        raise ValueError("focused regression must use one validated Maven cache")
    block = jobs[0][1]
    action = _main_seed_action(block)
    validate = block.find('run: ETCD_HBASE_JDK21_HOME="$JAVA_HOME" scripts/dev/ensure-maven-dependencies.sh --check-only\n')
    test = block.find("      - name: 验证普通单测定向执行链\n")
    if (validate < action or test < validate or "cache: maven\n" in block):
        raise ValueError("focused regression must locally complete its read-only main seed before tests")
    return 0


def _maven_index_policy(jobs):
    blocks = [block for job, block in jobs if job == "index"]
    if (len(jobs) != 1 or len(blocks) != 1
            or "if: github.ref == 'refs/heads/main'" not in blocks[0]
            or "scripts/dev/ensure-maven-dependencies.sh --check-only\n" not in blocks[0]
            or "-DskipTests test-compile" not in blocks[0]):
        raise ValueError("the Java index compiler must use and complete the read-only main Maven seed")
    _main_seed_action(blocks[0])
    return 0


def _maven_orchestration_policy(jobs):
    if len(jobs) != 1 or jobs[0][0] != "shared-unit-tests":
        raise ValueError("CI orchestration must have exactly one shared Maven unit-test consumer")
    block = jobs[0][1]
    if ("    needs: [stage-candidate-gate, plan, maven-dependencies]\n" not in block
            or "needs.maven-dependencies.outputs.maven_cache_key" not in block
            or "needs.plan.outputs.unit_test_provider == 'shared-unit-tests'" not in block
            or "needs.maven-dependencies.result == 'success'" not in block
            or MAVEN_RESTORE_ACTION not in block
            or MAVEN_EXACT_HIT_GATE in block
            or MAVEN_CHECK_COMMAND in block
            or "--run-shared-unit-tests" not in block):
        raise ValueError("shared unit tests must restore and validate the exact prepared Maven snapshot")
    return 1


def _maven_group_job_policy(group, job_id, block):
    m5_dependencies = {"j56_2": ("j56",), "j56_3": ("j56", "j56_2")}
    dependency = m5_dependencies.get(job_id) if group == "m5" else None
    if group == "m3":
        dependency = ("shared-go",)
    condition_match = re.search(r"^    if: (.+)$", block, re.MULTILINE)
    condition = condition_match.group(1) if condition_match else ""
    needs_match = re.search(r"^    needs:\n((?:      - [^\n]+\n)+)", block, re.MULTILINE)
    has_needs = re.search(r"^    needs:", block, re.MULTILINE) is not None
    actual_needs = tuple(re.findall(r"^      - ([^\n]+)$", needs_match[1], re.MULTILINE)) if needs_match else None
    required = (
        "!cancelled()",
        "          PREPARATION_RESULT: ${{ inputs.maven_preparation_result }}\n",
        MAVEN_PREPARATION_GATE,
        "          key: ${{ inputs.maven_cache_key }}\n",
    )
    selected_task = SELECTED_TASKS_BY_JOB.get(group, {}).get(job_id)
    selection_condition = f"contains(fromJSON(inputs.selected_tasks), '{selected_task}')" if selected_task else None
    dependency_conditions = (("success()", *(f"needs.{name}.result == 'success'" for name in dependency))
                             if dependency else ())
    if group == "m3":
        dependency_conditions = (
            "(needs.shared-go.result == 'success' || needs.shared-go.result == 'skipped')",
        )
        required += (
            "          artifact-ids: ${{ needs.shared-go.outputs.artifact_id }}\n",
            "          M3_SHARED_GO_REPORT_DIR: ${{ needs.shared-go.result == 'success'",
        )
    shard_job = {
        ("m3", "j28-history"): ("parallel_j28", '["baseline","failover"]', "J28_SHARD", "j28"),
        ("m4", "j43"): ("parallel_j43", '["revoke","load"]', "J43_SHARD", "j43"),
    }.get((group, job_id))
    if shard_job:
        parallel_input, shards, shard_env, shard_option = shard_job
        required += (
            "      fail-fast: false\n",
            f"        shard: ${{{{ fromJSON(inputs.{parallel_input} && '{shards}' || '[\"full\"]') }}}}\n",
            f'--{shard_option}-shard "${shard_env}"',
        )
    gate = block.find(MAVEN_PREPARATION_GATE)
    restore = block.find(MAVEN_RESTORE_ACTION)
    checkout = block.find("uses: actions/checkout@")
    invalid_order = min(gate, restore) < 0 or not gate < checkout < restore
    duplicated_gates = MAVEN_EXACT_HIT_GATE in block or MAVEN_CHECK_COMMAND in block
    overridden_mode = "          mode:" in block
    invalid_dependencies = ((dependency is None and has_needs)
                            or (dependency is not None and actual_needs != dependency))
    if (any(item not in block for item in required)
            or (selection_condition and selection_condition not in condition)
            or any(item not in condition for item in dependency_conditions)
            or invalid_dependencies or invalid_order or duplicated_gates or overridden_mode
            or "cache: maven\n" in block):
        raise ValueError("Maven test jobs must keep selection, preparation, exact-hit, and read-only completeness gates")


def _maven_group_policy(workflow, content, jobs):
    group = Path(workflow).stem
    if group not in MAVEN_CONSUMER_JOB_COUNTS:
        raise ValueError("unexpected Maven cache consumer workflow")
    input_declaration = (
        "      maven_preparation_result:\n"
        "        description: Result of the shared Maven preparation job.\n"
        "        required: true\n"
        "        type: string\n"
        "      maven_cache_key:\n"
        "        description: Complete key of the checked Maven repository snapshot.\n"
        "        required: true\n"
        "        type: string\n"
    )
    if input_declaration not in content:
        raise ValueError("Maven consumers must require the producer-issued full snapshot key")
    if group in SELECTED_TASKS_BY_JOB and (
            "      selected_tasks:\n"
            "        description: JSON task IDs selected by the shared CI impact map.\n"
            "        required: true\n"
            "        type: string\n" not in content):
        raise ValueError("stage workflows must require the shared selected-task map")

    validation_job_ids = [job_id for job_id, _block in jobs]
    for job_id, block in jobs:
        _maven_group_job_policy(group, job_id, block)
    if len(jobs) != MAVEN_CONSUMER_JOB_COUNTS[group]:
        raise ValueError(f"{group} Maven validation job count changed")
    multi_job_summary_policy(workflow, content, validation_job_ids)
    return len(jobs)


def require_m5_aggregate_call(block):
    required = (
        "    needs: [plan, maven-dependencies]\n",
        "needs.plan.outputs.stage == 'M5'",
        "needs.plan.outputs.stage_valid == 'true'",
        "needs.maven-dependencies.result == 'success'",
        "    uses: ./.github/workflows/j59-3-e2e.yml\n",
        "      m5_stage: true\n",
        "      candidate_head: ${{ needs.plan.outputs.candidate_sha }}\n",
        "      maven_cache_key: ${{ needs.maven-dependencies.outputs.maven_cache_key }}\n",
    )
    if any(item not in block for item in required):
        raise ValueError("M5 aggregate must run only for a valid stage decision with prepared Maven dependencies")


def require_m5_profile_workflow(jobs, cache_jobs):
    matrix = jobs.get("m5-profile", "")
    summary = jobs.get("m5-required-summary", "")
    if ([job for job, _ in cache_jobs] != ["m5-profile"]
            or "inputs.m5_stage" not in matrix
            or "task: [J50, J51, J52, J53, J54, J55, J56, J57, J58]" not in matrix
            or "key: ${{ inputs.maven_cache_key }}" not in matrix
            or '--profile-task "$TASK"' not in matrix
            or "needs: [m5-profile, published-runtime-e2e]" not in summary
            or '${CANDIDATE_HEAD}^{tree}' not in summary
            or '--compose-predecessor-root "$RUNNER_TEMP/m5-receipts"' not in summary
            or '--j59-evidence-root "$RUNNER_TEMP/m5-j59"' not in summary):
        raise ValueError("M5 aggregate must consume all profiles and J59 evidence from the same workflow")
    return len(cache_jobs)


def maven_cache_policy(workflow, content):
    """Return counted preparation/shared jobs or validation jobs; independent jobs count as zero."""
    jobs = workflow_job_blocks(content)
    if workflow.name == Path(MAVEN_PREPARATION).name:
        return _maven_preparation_policy(list(jobs.items()), content)
    cache_jobs = [(job_id, block) for job_id, block in jobs.items()
                  if MAVEN_RESTORE_ACTION in block]
    if workflow.name == "j59-3-e2e.yml":
        return require_m5_profile_workflow(jobs, cache_jobs)
    if not cache_jobs and workflow.name in ("j09.yml", "ci-focused-regression.yml", "java-test-index.yml"):
        raise ValueError("independent verification must restore its read-only Maven cache")
    if not cache_jobs and Path(workflow).stem in MAVEN_CONSUMER_JOB_COUNTS:
        return _maven_group_policy(workflow, content, cache_jobs)
    if not cache_jobs and workflow.name == Path(MAVEN_ORCHESTRATION).name:
        return _maven_orchestration_policy(cache_jobs)
    if not cache_jobs:
        return 0
    if workflow.name == "j09.yml":
        return _maven_j09_policy(cache_jobs)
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


def require_single_pr_entrypoint(workflow_dir):
    for workflow in sorted(workflow_dir.iterdir()):
        if workflow.suffix not in {".yml", ".yaml"} or workflow.name == Path(MAVEN_ORCHESTRATION).name:
            continue
        # Restrict the search to the event declaration, including YAML flow syntax.
        event = re.search(r"""(?m)^(?:on|'on'|"on")[ \t]*:[^\n]*(?:\n(?:[ \t#-][^\n]*|(?=\n|$)))*""",
                          workflow.read_text())
        if event and re.search(r"(?<![\w-])pull_request(?:_target)?(?![\w-])",
                               re.sub(r"(?m)#.*$", "", event.group())):
            raise ValueError(f"{workflow.name} must register PR checks through ci.yml")


def ci_orchestration_policy(root, content=None):
    path = root / MAVEN_ORCHESTRATION
    content = content if content is not None else path.read_text()
    dollar = chr(36)
    expected_events = (
        "  push:\n"
        "    branches:\n"
        "      - main\n"
        "  pull_request:\n"
        "    types: [opened, synchronize, reopened, ready_for_review]\n"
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

    require_single_pr_entrypoint(path.parent)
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
        "docs-validation", "ci-result", "m5-stage-aggregate",
        *CI_WORKFLOW_CALLS, *PR_WORKFLOW_CALLS,
    }
    if set(jobs) != expected_job_ids:
        raise ValueError("CI orchestration must call every expected verification workflow exactly once")

    require_stage_candidate_gate(jobs["stage-candidate-gate"])

    plan = jobs["plan"]
    plan_condition = (
        "    if: ${{ always() && (github.event_name != 'pull_request' "
        "|| needs.stage-candidate-gate.result == 'success') }}\n"
    )
    if ("    name: CI · 计算影响范围\n" not in plan
            or "    needs: [stage-candidate-gate]\n" not in plan
            or plan_condition not in plan
            or "python3 scripts/verify/test_ci_impact.py\n" not in plan
            or "python3 scripts/verify/ci_impact.py" not in plan
            or "      pr_checks: ${{ steps.selection.outputs.pr_checks }}\n" not in plan
            or '          --base-ref "$BASE_REF"\n' not in plan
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
            or "key: " + dollar + "{{ needs.maven-dependencies.outputs.maven_cache_key }}\n" not in shared_tests
            or MAVEN_RESTORE_ACTION not in shared_tests
            or MAVEN_EXACT_HIT_GATE in shared_tests
            or MAVEN_CHECK_COMMAND in shared_tests
            or "          mode:" in shared_tests
            or "        if: needs.plan.outputs.focused_tests != '[]'\n" not in focused_step
            or "--run-focused-tests" not in focused_step
            or "        if: needs.plan.outputs.unit_test_provider == 'shared-unit-tests'\n" not in shared_step
            or any(item not in shared_step for item in stage_inputs)
            or "--run-shared-unit-tests" not in shared_step):
        raise ValueError("shared test job must run focused suites and its selected provider checks")
    for job_id, workflow in MAVEN_CONSUMER_WORKFLOWS.items():
        block = jobs[job_id]
        dependencies = "[plan, maven-dependencies, shared-unit-tests, j11]" if job_id == "m1" else (
            "[plan, maven-dependencies, shared-unit-tests]")
        required = (
            f"    needs: {dependencies}\n",
            "needs.plan.result == 'success'",
            "needs.maven-dependencies.result == 'success'",
            "needs.shared-unit-tests.result == needs.plan.outputs.expected_shared_unit_result",
            "contains(fromJSON(needs.plan.outputs.groups), '" + job_id + "')",
            f"    uses: ./{workflow}\n",
            "    with:\n"
            "      maven_preparation_result: " + dollar + "{{ needs.maven-dependencies.result }}\n",
            "      maven_cache_key: " + dollar + "{{ needs.maven-dependencies.outputs.maven_cache_key }}\n",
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

    _shared_storage_validation_policy(root, jobs)

    for group in ("m3", "m4"):
        workflow = (root / CI_WORKFLOW_CALLS[group]).read_text()
        consumers = workflow_job_blocks(workflow)
        if ("unit_test_provider: ${{ needs.plan.outputs.unit_test_provider }}" not in jobs[group]
                or any("CI_FULL_UNIT_PROVIDER: ${{ inputs.unit_test_provider }}" not in block
                       for block in consumers.values() if f"scripts/verify/{group}.sh" in block)):
            raise ValueError(f"{group} must derive its complete UT provider from the CI plan")

    m5 = jobs["m5"]
    if "      packaged_tests: " + dollar + "{{ needs.plan.outputs.packaged_tests }}\n" not in m5:
        raise ValueError("M5 must receive the planned packaged test list")
    m5_workflow = workflow_job_blocks((root / CI_WORKFLOW_CALLS["m5"]).read_text())
    j52 = m5_workflow["j52"]
    if ("""shard: ${{ fromJSON(inputs.parallel_j52 && inputs.stage_tests == '[]' && '["storage","physical","recovery"]' || '["full"]') }}"""
            not in j52 or "fail-fast: false" not in j52 or 'J52_SHARD: ${{ matrix.shard }}' not in j52
            or "parallel_j52: ${{ github.event_name == 'pull_request' && needs.plan.outputs.stage == '' }}" not in m5
            or '--j52-shard "$J52_SHARD"' not in j52):
        raise ValueError("J52 must execute all registered shards or use the full runner for additional suites")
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

    require_m5_aggregate_call(jobs["m5-stage-aggregate"])

    docs = jobs["docs-validation"]
    if ("    needs: plan\n" not in docs
            or "needs.plan.outputs.docs == 'true'" not in docs
            or "git diff --check" not in docs):
        raise ValueError("CI must run the document diff check only when documents changed")

    for check in PR_WORKFLOW_CALLS:
        expected = (
            "    needs: plan\n",
            "needs.plan.result == 'success'",
            f"contains(fromJSON(needs.plan.outputs.pr_checks), '{check}')",
            f"    uses: ./.github/workflows/{check}.yml\n",
        )
        if any(item not in jobs[check] for item in expected):
            raise ValueError(f"{check} must run only when selected by the PR plan")

    summary = jobs["ci-result"]
    expected_summary_jobs = [
        "plan", "stage-candidate-gate", "maven-dependencies", "shared-unit-tests",
        "docs-validation", *CI_WORKFLOW_CALL_ORDER, "m5-stage-aggregate", *PR_WORKFLOW_CALLS,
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


def _shared_storage_validation_policy(root, jobs):
    j11 = (root / CI_WORKFLOW_CALLS["j11"]).read_text()
    m1 = (root / CI_WORKFLOW_CALLS["m1"]).read_text()
    if ("verify_m1: ${{ contains(fromJSON(needs.plan.outputs.groups), 'm1') }}" not in jobs["j11"]
            or "reuse_j11: ${{ contains(fromJSON(needs.plan.outputs.groups), 'j11') }}" not in jobs["m1"]
            or "j11_result: ${{ needs.j11.result }}" not in jobs["m1"]
            or "m1_checkout: ${{ needs.j11.outputs.m1_checkout }}" not in jobs["m1"]
            or "value: ${{ jobs.storage.outputs.m1_checkout }}" not in j11
            or "m1_checkout: ${{ steps.combined.outputs.m1_checkout }}" not in j11
            or 'bash scripts/verify/j11.sh --with-m1' not in j11
            or 'if: ${{ !cancelled() && !inputs.reuse_j11 }}' not in m1
            or 'if: ${{ !cancelled() && inputs.reuse_j11 }}' not in m1
            or 'J11_RESULT: ${{ inputs.j11_result }}' not in m1
            or 'M1_CHECKOUT: ${{ inputs.m1_checkout }}' not in m1
            or 'test "$J11_RESULT" = success && test "$M1_CHECKOUT" = "$GITHUB_SHA"' not in m1):
        raise ValueError("M1 must run independently or require the combined report for this checkout")


def maven_cache_warm_schedule_policy(root=ROOT, content=None):
    path = root / ".github/workflows/maven-cache-warm.yml"
    content = content if content is not None else path.read_text()
    required = (
        "  schedule:\n    - cron: '17 5 * * *'\n",
        "  push:\n    branches:\n      - main\n",
        "  workflow_dispatch:\n",
        "      candidate_fingerprint:\n",
        "      candidate_coordinates:\n",
        "    if: github.ref == 'refs/heads/main'\n",
        f"    uses: ./{MAVEN_PREPARATION}\n",
        "      candidate_fingerprint: ${{ inputs.candidate_fingerprint || '' }}\n",
        "      candidate_coordinates: ${{ inputs.candidate_coordinates || '' }}\n",
    )
    if (any(item not in content for item in required) or "pull_request" in content
            or "actions: read\n" not in content):
        raise ValueError("Maven cache warm schedule must run only the shared producer on main")
    return True


def stage_publisher_policy(content):
    events = content.partition("on:\n")[2].partition("\n\npermissions:\n")[0]
    triggers = re.findall(r"(?m)^  ([A-Za-z_][\w-]*):[ \t]*$", events)
    jobs = workflow_job_blocks(content)
    expected_guard = (
        "    if: github.repository == 'Reidddddd/etcd-hbase' "
        "&& github.ref == 'refs/heads/main'\n"
    )
    credential = "          STAGE_PUBLISHER_TOKEN: ${{ secrets.STAGE_ACCEPTANCE_PUBLISHER_TOKEN }}\n"
    if (triggers != ["push", "workflow_dispatch"]
            or not events.startswith("  push:\n    branches:\n      - main\n  workflow_dispatch:\n")
            or "pull_request" in events
            or set(jobs) != {"reconcile"}
            or not jobs["reconcile"].startswith(
                "  reconcile:\n" + expected_guard + "    environment: stage-acceptance-publisher\n"
            )
            or content.count(credential) != 1
            or credential not in jobs["reconcile"].partition("      - name: 检查阶段前置并创建候选\n")[2]):
        raise ValueError("stage publication credential must be limited to the upstream main job")
    return content.replace(credential, "")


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
    workflows = sorted(path for path in (root / ".github/workflows").iterdir()
                       if path.suffix in {".yml", ".yaml"})
    if not workflows:
        raise ValueError("public verification workflows are missing")
    preparation_jobs = 0
    consumer_jobs = 0
    locked_jdk_jobs = 0
    for workflow in workflows:
        content = workflow.read_text()
        permissions_content = (
            stage_publisher_policy(content)
            if workflow.name == "stage-candidate-reconcile.yml" else content
        )
        if ("pull_request_target" in permissions_content
                or re.search(r"secrets\s*[.\[]", permissions_content)
                or re.search(r"permissions\s*:\s*(?:write-all|[\s\S]*?\b[A-Za-z-]+\s*:\s*write\b)", content)):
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
    actions_read_workflows = {
        ".github/workflows/ci.yml",
        ".github/workflows/j09.yml",
        ".github/workflows/ci-focused-regression.yml",
        ".github/workflows/java-test-index.yml",
        ".github/workflows/maven-dependencies.yml",
        ".github/workflows/maven-cache-warm.yml",
    }
    for relative_path in actions_read_workflows:
        if "  actions: read\n" not in (root / relative_path).read_text():
            raise ValueError(f"{relative_path} must request actions: read for bundle recovery")
    if preparation_jobs != 1 or consumer_jobs != MAVEN_VALIDATION_JOB_COUNT:
        raise ValueError(f"CI must keep one Maven preparation job and all {MAVEN_VALIDATION_JOB_COUNT} Maven validation jobs")
    if locked_jdk_jobs != MAVEN_VALIDATION_JOB_COUNT + 4:
        raise ValueError("every Java validation job must restore the locked JDK archive")
    orchestration = ci_orchestration_policy(root)
    maven_restore_action_policy(root)
    maven_cache_warm_schedule_policy(root)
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
