import re
from pathlib import Path

import pytest

from scripts.select_bake_targets import BAKE_FILE, load_bake_targets

REPO_ROOT = Path(__file__).resolve().parents[2]
TARGETS = load_bake_targets(REPO_ROOT)


@pytest.mark.parametrize("target", TARGETS, ids=lambda target: target.name)
class TestDockerBuildConfig:
    def test_copies_after_pip_install_are_linked(self, target):
        dockerfile = (REPO_ROOT / target.dockerfile).read_text()
        _, _, after_install = dockerfile.partition("RUN pip install")
        copies = re.findall(r"^COPY .*$", after_install, re.MULTILINE)

        assert copies
        assert [copy for copy in copies if " --link " not in copy] == []

    def test_caches_to_the_repository_it_pushes(self, target):
        bake_file = (REPO_ROOT / BAKE_FILE).read_text()
        block = re.search(
            rf'target "{target.name}" \{{(.*?)\n\}}', bake_file, re.DOTALL
        ).group(1)
        cache_repositories = re.findall(r'cache_(?:from|tag)\("([^"]+)"\)', block)

        assert cache_repositories == [target.ecr_repository] * 2
        assert "cache_to()" in block
