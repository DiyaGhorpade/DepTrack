from deptrack.clients import npm, osv, pypi
from deptrack.utils import parse_github_repo, payload_hash


def test_github_url_parsing():
    assert parse_github_repo("https://github.com/psf/requests") == "psf/requests"
    assert parse_github_repo("git+https://github.com/Foo/bar.git") == "foo/bar"
    assert parse_github_repo("git@github.com:a/b.git") == "a/b"
    assert parse_github_repo("https://github.com/a/b/tree/main/pkg") == "a/b"
    assert parse_github_repo("https://github.com/lodash/lodash.git#readme") == "lodash/lodash"
    assert parse_github_repo("https://gitlab.com/a/b") is None
    assert parse_github_repo("github:owner/repo", allow_short=True) == "owner/repo"
    assert parse_github_repo("owner/repo") is None  # short form only when explicitly allowed


def test_pypi_requires_dist_skips_extras_and_normalises():
    deps = pypi.parse_requires_dist([
        "urllib3<3,>=1.21.1", "Charset_Normalizer (<4,>=2)", 'PySocks!=1.5.7; extra == "socks"',
        'colorama; sys_platform == "win32"', "idna>=2.5",
    ])
    names = [d["name"] for d in deps]
    assert names == ["charset-normalizer", "colorama", "idna", "urllib3"]


def test_pypi_parse_package():
    data = {"info": {"name": "Foo_Bar", "version": "1.0", "summary": "s", "requires_dist": ["x>=1"],
                     "classifiers": ["License :: OSI Approved :: MIT License", "Development Status :: 7 - Inactive"],
                     "project_urls": {"Homepage": "https://example.com", "Source": "https://github.com/o/foo-bar"}},
            "releases": {"1.0": [{"upload_time_iso_8601": "2023-05-01T10:00:00.123456Z"}], "0.9": []},
            "urls": []}
    p = pypi.parse_package(data)
    assert p["name"] == "foo-bar" and p["deprecated"] is True and p["license"] == "MIT License"
    assert p["repo_full_name"] == "o/foo-bar" and p["release_count"] == 2
    assert p["last_release_at"].startswith("2023-05-01")


def test_npm_parse_latest():
    latest = {"version": "1.2.3", "description": "d", "license": "MIT", "deprecated": "use y",
              "repository": {"type": "git", "url": "git+https://github.com/o/r.git"},
              "dependencies": {"B": "^1", "a": "~2"}}
    p = npm.parse_latest("Pkg", latest, None, 10)
    assert p["name"] == "pkg" and p["deprecated"] is True and p["repo_full_name"] == "o/r"
    assert [d["name"] for d in p["dependencies"]] == ["a", "b"]


def test_osv_summarize():
    v = {"id": "GHSA-x", "summary": "bad", "aliases": ["CVE-1"], "database_specific": {"severity": "MODERATE"},
         "published": "2024-01-01T00:00:00Z", "modified": "2024-02-01T00:00:00Z",
         "affected": [{"package": {"ecosystem": "PyPI", "name": "foo"},
                       "ranges": [{"type": "ECOSYSTEM", "events": [{"introduced": "0"}, {"fixed": "1.2"}]}]}]}
    s = osv.summarize(v, "pypi", "foo")
    assert s["severity"] == "MEDIUM" and s["fixed_version"] == "1.2" and s["aliases"] == ["CVE-1"]


def test_payload_hash_is_order_independent():
    assert payload_hash("t", "k", {"a": 1, "b": 2}) == payload_hash("t", "k", {"b": 2, "a": 1})
    assert payload_hash("t", "k", {"a": 1}) != payload_hash("t", "k", {"a": 2})
