"""How the images are versioned: scripts/build-images.sh and the build
arguments every Dockerfile takes. No Docker needed (the script has --dry-run).

The rules the deployment relies on:
- every image of one build has the same tag: <build number>-<commit> in
  Jenkins, <commit> by hand
- an image built from uncommitted changes is marked -dirty and never pushed
- what Jenkins pushes is exactly what it built and scanned (--push-only),
  and Jenkins builds on the newest base images (PULL_BASE=1)
- every image knows which build it is (APP_VERSION, GIT_COMMIT, BUILD_NUMBER,
  BUILD_DATE), declared after the dependencies so a new build number keeps
  the cached layers
"""
import os
import re
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(ROOT, "scripts", "build-images.sh")
IMAGES = ("controller", "worker", "client", "web", "scanner")
BUILD_ARGS = ("APP_VERSION", "GIT_COMMIT", "BUILD_NUMBER", "BUILD_DATE")

needs_bash = pytest.mark.skipif(sys.platform == "win32" or not shutil.which("bash"), reason="needs bash")


def read(name):
    with open(os.path.join(ROOT, name), encoding="utf-8") as f:
        return f.read()


def run_script(*args, script=SCRIPT, **env):
    clean = {k: v for k, v in os.environ.items() if k not in ("BUILD_NUMBER", "GIT_COMMIT", "REGISTRY", "IMAGES")}
    return subprocess.run(["bash", script, *args], capture_output=True, text=True, env={**clean, **env}, timeout=60)


class TestDockerfiles:
    @pytest.mark.parametrize("image", IMAGES)
    def test_every_image_takes_the_build_arguments_and_keeps_them(self, image):
        text = read(f"Dockerfile.{image}")
        for name in BUILD_ARGS:
            assert re.search(rf"^ARG {name}=", text, re.M), f"Dockerfile.{image}: no ARG {name}"
            assert re.search(rf"\b{name}=\${name}\b", text), f"Dockerfile.{image}: {name} is not kept as ENV"
        assert "ARG APP_VERSION=dev" in text                     # a plain docker build says "dev"

    @pytest.mark.parametrize("image", ("controller", "worker", "client"))
    def test_the_build_arguments_come_after_the_dependencies(self, image):
        text = read(f"Dockerfile.{image}")
        assert text.index("ARG APP_VERSION") > text.index("pip install")
        assert text.index("ARG APP_VERSION") > text.index("COPY . .")


@needs_bash
class TestBuildScript:
    def test_jenkins_builds_are_tagged_build_number_and_commit(self):
        r = run_script("--dry-run", "--push", BUILD_NUMBER="42", GIT_COMMIT="ba4262b" + "0" * 33)
        assert r.returncode == 0, r.stderr
        assert r.stdout.strip().splitlines()[-1] == "IMAGE_TAG=42-ba4262b"
        builds = [line for line in r.stdout.splitlines() if line.startswith("+ docker build")]
        assert len(builds) == len(IMAGES)
        for image, line in zip(IMAGES, builds):
            assert f"--file Dockerfile.{image}" in line
            assert f"--tag anshgupta0310/object-store-{image}:42-ba4262b" in line
            assert "--build-arg APP_VERSION=42-ba4262b" in line and "--build-arg BUILD_NUMBER=42" in line
            assert "--label org.opencontainers.image.revision=ba4262b" in line
        pushes = [line for line in r.stdout.splitlines() if line.startswith("+ docker push")]
        assert sorted(pushes) == sorted(f"+ docker push anshgupta0310/object-store-{i}:{t}"
                                        for i in IMAGES for t in ("42-ba4262b", "latest"))

    def test_the_registry_and_the_images_can_be_chosen(self):
        r = run_script("--dry-run", BUILD_NUMBER="7", GIT_COMMIT="abcdef0123", REGISTRY="me", IMAGES="web")
        assert r.returncode == 0, r.stderr
        assert "--tag me/object-store-web:7-abcdef0" in r.stdout
        assert "docker push" not in r.stdout                              # only with --push

    def test_an_unknown_option_is_refused(self):
        r = run_script("--pussh", BUILD_NUMBER="1", GIT_COMMIT="abc")
        assert r.returncode == 2 and "unknown option" in r.stderr

    @pytest.mark.skipif(not shutil.which("git"), reason="needs git")
    def test_by_hand_the_tag_is_the_commit_and_uncommitted_changes_are_never_pushed(self, tmp_path):
        repo = tmp_path / "repo"
        (repo / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPT, repo / "scripts" / "build-images.sh")
        (repo / "app.py").write_text("print('v1')\n")
        git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com"]
        subprocess.run(git[:3] + ["init", "-q"], check=True)
        subprocess.run(git + ["add", "."], check=True)
        subprocess.run(git + ["commit", "-qm", "v1"], check=True)
        short = subprocess.run(git[:3] + ["rev-parse", "--short=7", "HEAD"], capture_output=True, text=True,
                               check=True).stdout.strip()
        script = str(repo / "scripts" / "build-images.sh")

        clean = run_script("--dry-run", "--push", script=script)
        assert clean.returncode == 0, clean.stderr
        assert clean.stdout.strip().splitlines()[-1] == f"IMAGE_TAG={short}"

        (repo / "app.py").write_text("print('v2, not committed')\n")
        dirty = run_script("--dry-run", script=script)
        assert dirty.stdout.strip().splitlines()[-1] == f"IMAGE_TAG={short}-dirty"
        refused = run_script("--dry-run", "--push", script=script)
        assert refused.returncode == 1 and "refusing to push" in refused.stderr
        assert "docker" not in refused.stdout

    def test_push_only_pushes_what_was_built_without_building_again(self):
        r = run_script("--dry-run", "--push-only", BUILD_NUMBER="42", GIT_COMMIT="ba4262b" + "0" * 33)
        assert r.returncode == 0, r.stderr
        lines = r.stdout.splitlines()
        assert not [line for line in lines if line.startswith("+ docker build")]
        pushes = [line for line in lines if line.startswith("+ docker push")]
        assert len(pushes) == 2 * len(IMAGES)
        assert all(":42-ba4262b" in p or p.endswith(":latest") for p in pushes)

    def test_push_only_refuses_images_that_were_never_built(self, tmp_path):
        if not shutil.which("docker"):
            pytest.skip("needs docker")
        r = run_script("--push-only", BUILD_NUMBER="42", GIT_COMMIT="f" * 40, IMAGES="web",
                       REGISTRY="nobody-" + tmp_path.name.lower())
        assert r.returncode == 1 and "was not built" in r.stderr

    def test_jenkins_pulls_the_newest_base_images(self):
        pulled = run_script("--dry-run", BUILD_NUMBER="42", GIT_COMMIT="a" * 40, PULL_BASE="1")
        cached = run_script("--dry-run", BUILD_NUMBER="42", GIT_COMMIT="a" * 40)
        assert all(" --pull " in line for line in pulled.stdout.splitlines() if line.startswith("+ docker build"))
        assert not any(" --pull " in line for line in cached.stdout.splitlines())
