#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Per-SHA git worktree builder for Beam Java and Python SDK artifacts.

Allows testing ANY two arbitrary Beam commit SHAs (even commits that do not
contain this benchmark suite) by overlaying the Java benchmark Gradle module
and Python benchmark package cleanly onto disposable git worktrees at each SHA.
"""

from dataclasses import dataclass
import glob
import logging
import os
import shutil
import subprocess
import sys
from typing import List
from typing import Optional
from typing import Sequence

from .catalog import BenchmarkSpec
from .catalog import RunnerMode
from .catalog import SdkKind

LOG = logging.getLogger(__name__)

JAVA_SUITE_REL_PATH = os.path.join('sdks', 'java', 'testing', 'dataflow-benchmark-suite')
PYTHON_SDK_REL_PATH = os.path.join('sdks', 'python')
PYTHON_SUITE_REL_PATH = os.path.join(
    'sdks', 'python', 'apache_beam', 'testing', 'benchmarks', 'dataflow_benchmark_suite')


@dataclass
class BuiltShaArtifacts:
  """Built SDK artifacts and launcher paths pinned to a specific git commit SHA."""
  sha: str
  short_sha: str
  worktree_dir: str
  java_container_image: Optional[str] = None
  java_arm64_container_image: Optional[str] = None
  java_worker_jar: Optional[str] = None
  python_venv_bin: Optional[str] = None
  python_sdist_path: Optional[str] = None
  python_container_image: Optional[str] = None
  python_arm64_container_image: Optional[str] = None
  xlang_gcp_expansion_jar: Optional[str] = None
  xlang_io_expansion_jar: Optional[str] = None


def resolve_commit_sha(repo_root: str, ref: str) -> str:
  """Resolves a git ref/branch/SHA to its full 40-char commit hash."""
  return subprocess.check_output(
      ['git', '-C', repo_root, 'rev-parse', '--verify', f'{ref}^{{commit}}'],
      text=True).strip()


def _run_cmd(cmd: Sequence[str], *, cwd: Optional[str] = None, env: Optional[dict] = None) -> None:
  LOG.info('Running: %s (cwd=%s)', ' '.join(cmd), cwd or os.getcwd())
  subprocess.check_call(cmd, cwd=cwd, env=env)


def _overlay_java_benchmark_module(harness_repo_root: str, worktree_dir: str) -> None:
  src_dir = os.path.join(harness_repo_root, JAVA_SUITE_REL_PATH)
  dst_dir = os.path.join(worktree_dir, JAVA_SUITE_REL_PATH)
  if os.path.exists(dst_dir):
    shutil.rmtree(dst_dir)
  shutil.copytree(
      src_dir, dst_dir, ignore=shutil.ignore_patterns('build', '.gradle', '__pycache__', '*.pyc'))

  settings_path = os.path.join(worktree_dir, 'settings.gradle.kts')
  include_line = 'include(":sdks:java:testing:dataflow-benchmark-suite")'
  with open(settings_path, 'r', encoding='utf-8') as f:
    content = f.read()
  if include_line not in content:
    with open(settings_path, 'a', encoding='utf-8') as f:
      f.write(f'\n{include_line}\n')


def _container_image_exists(image: str) -> bool:
  proc = subprocess.run(
      ['gcloud', 'container', 'images', 'describe', image, '--quiet'],
      capture_output=True,
      text=True,
  )
  return proc.returncode == 0


def _docker_supports_arm64() -> bool:
  proc = subprocess.run(['docker', 'buildx', 'ls'], capture_output=True, text=True)
  return proc.returncode == 0 and 'linux/arm64' in (proc.stdout or '')


def build_artifacts_for_sha(
    *,
    harness_repo_root: str,
    sha: str,
    work_dir: str,
    specs: Sequence[BenchmarkSpec],
    docker_repo_root: str,
    java_home: Optional[str] = None,
    python_executable: Optional[str] = None,
    java_container_override: Optional[str] = None,
    java_arm64_container_override: Optional[str] = None,
    python_container_override: Optional[str] = None,
    python_arm64_container_override: Optional[str] = None,
    skip_container_build: bool = False,
    reuse_containers: bool = True,
    dry_run: bool = False,
) -> BuiltShaArtifacts:
  """Creates an isolated worktree at `sha` and builds all Java/Python artifacts needed by `specs`."""
  full_sha = resolve_commit_sha(harness_repo_root, sha) if not dry_run else sha
  short_sha = full_sha[:10]
  wt_dir = os.path.join(work_dir, f'wt_{short_sha}')

  needs_java = any(s.sdk == SdkKind.JAVA for s in specs)
  needs_java_v1 = any(s.sdk == SdkKind.JAVA and s.runner_mode == RunnerMode.RUNNER_V1 for s in specs)
  needs_java_arm64 = any(s.sdk == SdkKind.JAVA and s.worker_pool.is_arm64 for s in specs)
  needs_python = any(s.sdk in (SdkKind.PYTHON, SdkKind.PYTHON_XLANG_JAVA) for s in specs)
  needs_python_arm64 = any(
      s.sdk in (SdkKind.PYTHON, SdkKind.PYTHON_XLANG_JAVA) and s.worker_pool.is_arm64
      for s in specs)
  needs_xlang = any(s.sdk == SdkKind.PYTHON_XLANG_JAVA for s in specs)

  img_tag = f'bench-{short_sha}'
  java_image = java_container_override or (
      f'{docker_repo_root}/beam_java17_sdk:{img_tag}' if (needs_java or needs_xlang) else None)
  java_arm64_image = java_arm64_container_override or (
      f'{docker_repo_root}/beam_java17_sdk:{img_tag}-arm64' if needs_java_arm64 else None)
  python_image = python_container_override or (
      f'{docker_repo_root}/beam_python3.11_sdk:{img_tag}' if needs_python else None)
  python_arm64_image = python_arm64_container_override or (
      f'{docker_repo_root}/beam_python3.11_sdk:{img_tag}-arm64' if needs_python_arm64 else None)

  artifacts = BuiltShaArtifacts(
      sha=full_sha,
      short_sha=short_sha,
      worktree_dir=wt_dir,
      java_container_image=java_image,
      java_arm64_container_image=java_arm64_image,
      python_container_image=python_image,
      python_arm64_container_image=python_arm64_image,
  )

  if dry_run:
    if needs_java_v1:
      artifacts.java_worker_jar = os.path.join(
          wt_dir, 'runners/google-cloud-dataflow-java/worker/build/libs/beam-runners-google-cloud-dataflow-java-legacy-worker.jar')
    if needs_python:
      artifacts.python_venv_bin = os.path.join(work_dir, f'venv_{short_sha}', 'bin', 'python')
      artifacts.python_sdist_path = os.path.join(
          wt_dir, 'sdks/python/dist', f'apache_beam-{short_sha}.tar.gz')
    return artifacts

  os.makedirs(work_dir, exist_ok=True)
  if not os.path.exists(wt_dir):
    _run_cmd(['git', '-C', harness_repo_root, 'worktree', 'add', '--detach', wt_dir, full_sha])

  env = os.environ.copy()
  if java_home:
    env['JAVA_HOME'] = java_home
    env['PATH'] = os.path.join(java_home, 'bin') + os.pathsep + env.get('PATH', '')

  if needs_java or needs_xlang:
    _overlay_java_benchmark_module(harness_repo_root, wt_dir)
    gradlew = os.path.join(wt_dir, 'gradlew')
    gradle_tasks: List[str] = [':sdks:java:testing:dataflow-benchmark-suite:classes']
    if needs_java_v1:
      gradle_tasks.append(':runners:google-cloud-dataflow-java:worker:shadowJar')
    if needs_xlang:
      gradle_tasks.append(':sdks:java:io:google-cloud-platform:expansion-service:shadowJar')
      gradle_tasks.append(':sdks:java:io:expansion-service:shadowJar')
    _run_cmd([gradlew, '--no-daemon', '-PenableCheckerFramework=false'] + gradle_tasks, cwd=wt_dir, env=env)

    if needs_java_v1:
      jars = glob.glob(
          os.path.join(wt_dir, 'runners/google-cloud-dataflow-java/worker/build/libs/*shadow*.jar'))
      if not jars:
        jars = glob.glob(
            os.path.join(wt_dir, 'runners/google-cloud-dataflow-java/worker/build/libs/*legacy-worker*.jar'))
      if jars:
        artifacts.java_worker_jar = jars[0]

    if needs_xlang:
      def _find_jar(libs_dir: str) -> Optional[str]:
        cands = [
            p for p in sorted(glob.glob(os.path.join(libs_dir, '*.jar')))
            if not p.endswith(('-sources.jar', '-javadoc.jar', '-tests.jar'))
        ]
        return cands[0] if cands else None

      artifacts.xlang_gcp_expansion_jar = _find_jar(
          os.path.join(wt_dir, 'sdks/java/io/google-cloud-platform/expansion-service/build/libs'))
      artifacts.xlang_io_expansion_jar = _find_jar(
          os.path.join(wt_dir, 'sdks/java/io/expansion-service/build/libs'))

    if (needs_java or needs_xlang) and not skip_container_build and not java_container_override:
      if reuse_containers and java_image and _container_image_exists(java_image):
        LOG.info('Reusing existing Java SDK container: %s', java_image)
      else:
        _run_cmd(
            [
                gradlew,
                '--no-daemon',
                '-PenableCheckerFramework=false',
                ':sdks:java:container:java17:dockerTagPush',
                f'-Pdocker-repository-root={docker_repo_root}',
                f'-Pdocker-tag={img_tag}',
            ],
            cwd=wt_dir,
            env=env,
        )

    if needs_java_arm64 and not skip_container_build and not java_arm64_container_override:
      if reuse_containers and java_arm64_image and _container_image_exists(java_arm64_image):
        LOG.info('Reusing existing Java ARM64 container: %s', java_arm64_image)
      elif _docker_supports_arm64():
        _run_cmd(
            [
                gradlew,
                '--no-daemon',
                ':sdks:java:container:java17:dockerTagPush',
                f'-Pdocker-repository-root={docker_repo_root}',
                f'-Pdocker-tag={img_tag}-arm64',
                '-Parchitecture=arm64',
            ],
            cwd=wt_dir,
            env=env,
        )
      else:
        LOG.warning(
            'Local Docker buildx lacks linux/arm64 support; skipping local ARM64 build for %s. '
            'Pass --java-arm64-container-a/b or build via Cloud Build to enable ARM64 benchmarks.',
            java_arm64_image,
        )
        artifacts.java_arm64_container_image = None

  if needs_python:
    # Overlay the benchmark package into the worktree so BOTH the submission
    # venv and the worker container/sdist carry the suite while using the exact SHA's SDK.
    src_py_suite = os.path.join(harness_repo_root, PYTHON_SUITE_REL_PATH)
    dst_py_suite = os.path.join(wt_dir, PYTHON_SUITE_REL_PATH)
    if os.path.exists(dst_py_suite):
      shutil.rmtree(dst_py_suite)
    shutil.copytree(
        src_py_suite,
        dst_py_suite,
        ignore=shutil.ignore_patterns('__pycache__', '*.pyc', '*.egg-info'))

    py_exe = python_executable or sys.executable
    if py_exe:
      py_bin_dir = os.path.dirname(os.path.abspath(py_exe))
      env['PATH'] = py_bin_dir + os.pathsep + env.get('PATH', '')

    venv_dir = os.path.join(work_dir, f'venv_{short_sha}')
    venv_python = os.path.join(venv_dir, 'bin', 'python')
    if not os.path.exists(venv_python):
      _run_cmd([py_exe, '-m', 'venv', venv_dir], env=env)
    venv_env = env.copy()
    venv_env['PATH'] = os.path.join(venv_dir, 'bin') + os.pathsep + venv_env.get('PATH', '')
    py_sdk_dir = os.path.join(wt_dir, PYTHON_SDK_REL_PATH)
    py_build_dir = os.path.join(py_sdk_dir, 'build')
    fixed_tarball = os.path.join(py_build_dir, 'apache-beam.tar.gz')

    # Build sdist using --no-isolation inside the per-SHA venv so build-system
    # requirements respect the host's configured pip index cleanly.
    if not os.path.exists(fixed_tarball):
      _run_cmd(
          [
              venv_python, '-m', 'pip', 'install', '--upgrade',
              'pip', 'setuptools', 'wheel', 'build', 'cython', 'numpy<2.5',
              'grpcio-tools==1.62.1', 'mypy-protobuf==3.5.0', 'jinja2<4',
              'pyyaml<7', 'yapf==0.43.0', 'distlib',
          ],
          env=venv_env,
      )
      os.makedirs(py_build_dir, exist_ok=True)
      _run_cmd(
          [
              venv_python, '-m', 'build', '--sdist', '--no-isolation',
              '--skip-dependency-check', f'--outdir={py_build_dir}',
          ],
          cwd=py_sdk_dir,
          env=venv_env,
      )
      built_sdists = sorted(
          glob.glob(os.path.join(py_build_dir, 'apache*beam-*.tar.gz')))
      if not built_sdists:
        raise RuntimeError(f'Failed to locate built Python sdist under {py_build_dir}')
      shutil.copy2(built_sdists[-1], fixed_tarball)

    artifacts.python_sdist_path = fixed_tarball

    if not skip_container_build and not python_container_override:
      if reuse_containers and python_image and _container_image_exists(python_image):
        LOG.info('Reusing existing Python SDK container: %s', python_image)
      else:
        gradlew = os.path.join(wt_dir, 'gradlew')
        _run_cmd(
            [
                gradlew,
                '--no-daemon',
                ':sdks:python:container:py311:dockerTagPush',
                '-x', ':sdks:python:sdist',
                f'-Pdocker-repository-root={docker_repo_root}',
                f'-Pdocker-tag={img_tag}',
            ],
            cwd=wt_dir,
            env=env,
        )

    if needs_python_arm64 and not skip_container_build and not python_arm64_container_override:
      if reuse_containers and python_arm64_image and _container_image_exists(python_arm64_image):
        LOG.info('Reusing existing Python ARM64 container: %s', python_arm64_image)
      elif _docker_supports_arm64():
        gradlew = os.path.join(wt_dir, 'gradlew')
        _run_cmd(
            [
                gradlew,
                '--no-daemon',
                ':sdks:python:container:py311:dockerTagPush',
                '-x', ':sdks:python:sdist',
                f'-Pdocker-repository-root={docker_repo_root}',
                f'-Pdocker-tag={img_tag}-arm64',
                '-Parchitecture=arm64',
            ],
            cwd=wt_dir,
            env=env,
        )
      else:
        LOG.warning(
            'Local Docker buildx lacks linux/arm64 support; skipping local Python ARM64 build for %s.',
            python_arm64_image,
        )
        artifacts.python_arm64_container_image = None

    # Verify both the benchmark suite package AND apache_beam[gcp] Dataflow runner
    # extras are importable in the cached venv (re-install [gcp] if missing).
    check_installed = subprocess.run(
        [
            venv_python, '-c',
            'import apache_beam.testing.benchmarks.dataflow_benchmark_suite.pipelines.batch_analytical; '
            'from apache_beam.runners.dataflow.internal import apiclient; '
            'import google.cloud.bigquery; '
            'assert apiclient is not None',
        ],
        capture_output=True,
        env=venv_env,
    )
    if check_installed.returncode != 0:
      _run_cmd(
          [
              venv_python, '-m', 'pip', 'install', '--no-build-isolation',
              f'{artifacts.python_sdist_path}[gcp]',
          ],
          env=venv_env,
      )
    artifacts.python_venv_bin = venv_python

  return artifacts


def cleanup_worktree(harness_repo_root: str, artifacts: BuiltShaArtifacts) -> None:
  """Removes a temporary git worktree cleanly."""
  if os.path.exists(artifacts.worktree_dir):
    subprocess.call(
        ['git', '-C', harness_repo_root, 'worktree', 'remove', '--force', artifacts.worktree_dir])
