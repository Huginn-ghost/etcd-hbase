"""Run owned build process groups with bounded cancellation and captured diagnostics."""
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time


def _terminate(signum, _frame):
    raise SystemExit(128 + signum)


@contextmanager
def termination_is_exception():
    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, _terminate)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def _signal_group(process, signum, deadline):
    while True:
        # Exit publication and group signaling are not atomic on Darwin. Neither
        # a pending poll nor a reaped leader settles the state of the whole group.
        process.poll()
        try:
            os.killpg(process.pid, signum)
            return
        except PermissionError:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(0.05, remaining))


def _terminate_group(process, deadline):
    try:
        _signal_group(process, signal.SIGTERM, deadline)
        while True:
            _signal_group(process, 0, deadline)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(0.05, remaining))
    except ProcessLookupError:
        return True
    except PermissionError:
        # An unresolved graceful phase still requires a real group KILL attempt.
        return False


def stop_group(process, grace=5):
    grace_deadline = time.monotonic() + max(0, grace)
    cleanup_deadline = grace_deadline + 5
    if not _terminate_group(process, grace_deadline):
        try:
            _signal_group(process, signal.SIGKILL, cleanup_deadline)
        except ProcessLookupError:
            pass
    process.wait(timeout=min(5, max(0, cleanup_deadline - time.monotonic())))


def run_logged(command, log_path, cwd, timeout=1200, environment=None, stderr_path=None, termination_grace=5):
    with ExitStack() as resources, termination_is_exception():
        log = resources.enter_context(Path(log_path).open("wb"))
        errors = resources.enter_context(Path(stderr_path).open("wb")) if stderr_path else subprocess.STDOUT
        process = subprocess.Popen(command, cwd=cwd, env=environment, stdout=log,
                                   stderr=errors, start_new_session=True)
        try:
            code = process.wait(timeout=timeout)
        except BaseException as failure:
            try:
                stop_group(process, grace=termination_grace)
            except BaseException as cleanup_failure:
                raise failure from cleanup_failure
            raise
        if code:
            try:
                stop_group(process, grace=termination_grace)
            except BaseException as cleanup_failure:
                failure = subprocess.CalledProcessError(code, command)
                raise failure from cleanup_failure
        return code


def run_captured(
    command, cwd, timeout=1200, environment=None, *, capture_stdout=False,
    capture_stderr=False, capture_combined=False, decode_text=False,
    termination_grace=None,
):
    """Run one owned process group and return captured output."""
    with ExitStack() as resources, termination_is_exception():
        stdout = (
            resources.enter_context(tempfile.TemporaryFile(mode="w+b"))
            if capture_stdout else subprocess.DEVNULL
        )
        stderr = (
            resources.enter_context(tempfile.TemporaryFile(mode="w+b"))
            if capture_stderr else subprocess.DEVNULL
        )
        if capture_combined:
            stdout = resources.enter_context(tempfile.TemporaryFile(mode="w+b"))
            stderr = subprocess.STDOUT
        if termination_grace is None:
            termination_grace = min(5, max(0, timeout))
        process = subprocess.Popen(
            command, cwd=cwd, env=environment, stdin=subprocess.DEVNULL,
            stdout=stdout, stderr=stderr, start_new_session=True,
        )
        try:
            code = process.wait(timeout=timeout)
        except BaseException as failure:
            try:
                stop_group(process, grace=termination_grace)
            except BaseException as cleanup_failure:
                raise failure from cleanup_failure
            raise
        stdout_value, stderr_value = _captured_output(stdout, stderr, decode_text)
        cleanup_failure = None
        if code:
            try:
                stop_group(process, grace=termination_grace)
            except BaseException as failure:
                cleanup_failure = failure
        result = subprocess.CompletedProcess(
            command, code,
            stdout_value if capture_stdout or capture_combined else None,
            stderr_value if capture_stderr else None,
        )
        if cleanup_failure is not None:
            raise _command_failure(result) from cleanup_failure
        return result


def run_to_stream(
    command, cwd, output, timeout=1200, environment=None, termination_grace=None,
):
    """Run one owned process group with stdout and stderr captured in a stream."""
    if termination_grace is None:
        termination_grace = min(5, max(0, timeout))
    with termination_is_exception():
        process = subprocess.Popen(
            command, cwd=cwd, env=environment, stdin=subprocess.DEVNULL,
            stdout=output, stderr=subprocess.STDOUT, start_new_session=True,
        )
        try:
            code = process.wait(timeout=timeout)
        except BaseException as failure:
            try:
                stop_group(process, grace=termination_grace)
            except BaseException as cleanup_failure:
                raise failure from cleanup_failure
            raise
        if code:
            try:
                stop_group(process, grace=termination_grace)
            except BaseException as cleanup_failure:
                raise _command_failure(
                    subprocess.CompletedProcess(command, code),
                ) from cleanup_failure
        return subprocess.CompletedProcess(command, code)


def _command_failure(result):
    failure = subprocess.CalledProcessError(result.returncode, result.args)
    failure.stdout = result.stdout
    failure.stderr = result.stderr
    return failure


def _captured_output(stdout, stderr, decode_text):
    values = []
    for stream in (stdout, stderr):
        if not hasattr(stream, "seek"):
            values.append(None)
            continue
        stream.seek(0)
        value = stream.read()
        values.append(value.decode("utf-8", errors="replace") if decode_text else value)
    return tuple(values)
