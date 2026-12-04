"""Verify every outer and nested inner delivery checksum before sealing an R6.7-Q2 ZIP."""

import argparse
import hashlib
import io
import json
from pathlib import PurePosixPath
import re
from zipfile import ZipFile


TOKEN_PATTERN = re.compile(
    rb"(?:sk-[A-Za-z0-9_-]{32,}|ghp_[A-Za-z0-9]{30,}|"
    rb"gho_[A-Za-z0-9]{30,}|-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----)"
)
FIXTURES = {
    "source/rust/vendor/proptest-1.12.0/src/regex-contrib/crates_regex.rs":
        "7812e91c25a2aad48ba024bcbeb8b922ffc1cfa3113a33615885d72d8a2cae64",
    "source/rust/vendor/reqwest-0.12.28/src/tls.rs":
        "73afedbf9e144a8c66dad7706bc37c6a73ff185eff1ee8654d158e57a0a8cbd6",
    "source/rust/vendor/schannel-0.1.30/src/crypt_prov.rs":
        "77284f20aeac4faa3747ef156b1e4ffe0b2e994229e975392a2d624936660dc9",
    "source/tests/test_sse_and_streaming.py":
        "ba72639a18664473c68a7921c491a0c0a46bdf3a25bcf057473029f2c16b1a5e",
    "source/tools/tests/test_acceptance_common.py":
        "1c636325d69f13fe2a4754086dba6a029840fd867e59dfd769fb481ac8961a66",
    "source/tools/tests/test_linux_hardening.py":
        "aaa8a9c21b35faf1919ffd55eed7fd69fc1829b2d621bc536ec1a265b190a641",
    "source/tools/tests/test_package_offline_release.py":
        "4b44bd89dbd04d1004c41bf2b0aecdffe470b50a81a60b58f190e8618c053a44",
}


def inventory(archive: ZipFile, prefix: str):
    names = [item.filename for item in archive.infolist() if not item.is_dir()]
    assert len(names) == len(set(names)), "duplicate archive entry"
    assert all(n.startswith(prefix) for n in names), "unexpected archive prefix"
    manifests = {n[len(prefix):]: n for n in names}
    intended = {}
    for row in archive.read(manifests["FILES.sha256"]).decode("utf-8").splitlines():
        sha, file = row.split("  ", 1)
        assert re.fullmatch(r"[a-f0-9]{64}", sha), "invalid manifest digest"
        path = PurePosixPath(file)
        assert not path.is_absolute() and ".." not in path.parts and "\\" not in file
        assert file not in intended, "duplicate checksum entry"
        intended[file] = sha
    assert intended.keys() == manifests.keys() - {"FILES.sha256"}, (
        f"untracked/missing ZIP entries: extra={sorted(manifests.keys() - {'FILES.sha256'} - intended.keys())}, "
        f"missing={sorted(intended.keys() - manifests.keys())}"
    )
    for file, expected in intended.items():
        raw = archive.read(manifests[file])
        assert hashlib.sha256(raw).hexdigest() == expected, file
        if file.endswith((".py", ".rs", ".sh", ".md", ".log", ".json", ".txt", ".toml")) and TOKEN_PATTERN.search(raw):
            assert not prefix and FIXTURES.get(file) == expected, f"credential pattern flagged: {file}"
    return manifests, intended


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive")
    args = parser.parse_args()
    with ZipFile(args.archive) as outer:
        roots = {n.split("/", 1)[0] for n in outer.namelist()}
        assert len(roots) == 1
        paths, outer_hashes = inventory(outer, roots.pop() + "/")
        frozen_name = next(n for n in paths if n.startswith("01_source/") and n.endswith("FROZEN.zip"))
        with ZipFile(io.BytesIO(outer.read(paths[frozen_name]))) as inner:
            _, inner_hashes = inventory(inner, "")
            stray = [
                k for k in inner_hashes
                if k.startswith("source/") and (
                    k.endswith(".pyc")
                    or "/__pycache__/" in k
                    or k.startswith("source/rust/target/")
                    or "/target/phase" in k
                )
            ]
            assert not stray, f"stray build artifacts in source/: {stray[:10]}"
        print(json.dumps({
            "outer_checked": len(outer_hashes),
            "inner_checked": len(inner_hashes),
            "frozen_archive": frozen_name,
            "frozen_sha256": outer_hashes[frozen_name],
        }))


if __name__ == "__main__":
    main()
