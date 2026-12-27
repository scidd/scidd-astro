import json

import pytest
import requests

from scidd.core import API, LocalAPICache, SciDD
from scidd.core.exc import ErrorInAccessingAPI, TrillianAPIException
from scidd.astro import SciDDAstroFile, SciDDAstroResolver
from scidd.astro.dataset.twomass import TwoMASSResolver

# a reply of /astro/data/filename-search for this filename, as the API sends it
FILENAME = "NGA_NGC0024_0001-fd-exp.fits"
RECORD = {"scidd": f"scidd:/astro/file/galex/gr6/{FILENAME}",
		  "url": f"http://galex.stsci.edu/data/GR6/pipe/01-vsn/05002-NGA_NGC0024/d/00-visits/0001-img/07-try/{FILENAME}.gz",
		  "dataset": "galex.gr6",
		  "position": [2.5207549667957814, -24.922211031020407],
		  "file_size": 3706560}

def test_from_filename_multiple_results(monkeypatch):
	monkeypatch.setenv("SCIDD_USE_CACHE", "0")
	monkeypatch.setattr(SciDDAstroResolver.defaultResolver(), "get", lambda path, params: [RECORD])

	[s] = SciDDAstroFile.fromFilename(FILENAME, allow_multiple_results=True)

	assert (str(s), s.url, s.uncompressedSize) == (RECORD["scidd"], RECORD["url"], RECORD["file_size"])

def test_from_filename_cut_list_raises_and_is_not_cached(monkeypatch, tmp_path):
	monkeypatch.delenv("SCIDD_USE_CACHE", raising=False)
	cache = LocalAPICache(path=tmp_path)
	monkeypatch.setattr(LocalAPICache, "_default_instance", cache)
	# a list cached by scidd-astro 1.0, which did not notice the cut
	cache["astro/filename:hi055"] = json.dumps([RECORD])
	reply = requests.Response()
	reply.status_code, reply._content = 200, json.dumps([RECORD]).encode()
	reply.headers["X-Trillian-More-Results"] = "true"
	monkeypatch.setattr(requests.Session, "get", lambda self, url, params: reply)

	for _ in range(2): # the second call must not be answered from the cache
		with pytest.raises(TrillianAPIException, match="only part"):
			SciDDAstroFile.fromFilename("hi055", allow_multiple_results=True)

def test_cached_answer_looked_up_without_the_release_is_not_returned(monkeypatch, tmp_path):
	monkeypatch.delenv("SCIDD_USE_CACHE", raising=False)
	cache = LocalAPICache(path=tmp_path)
	monkeypatch.setattr(LocalAPICache, "_default_instance", cache)
	# the key and an answer of scidd-astro 1.0, which did not send the release
	cache[f"astro:file/galex/gr6/{FILENAME}"] = json.dumps([dict(RECORD, dataset="galex.gr7")])

	resolver = SciDDAstroResolver()
	monkeypatch.setattr(resolver, "get", lambda path, params: [RECORD])

	assert resolver.genericFilenameResolver(dataset="galex", release="gr6", filename=FILENAME) == [RECORD]

def test_twomass_resolver_position_names_the_problem():
	with pytest.raises(NotImplementedError, match="identifier"):
		TwoMASSResolver().position

def test_unknown_position_is_none(monkeypatch):
	calls = []
	def get(self, path, params):
		calls.append(params)
		return [dict(RECORD, position=None)]
	monkeypatch.setattr(API, "get", get)
	s = SciDD(RECORD["scidd"])

	assert (s.position, s.position) == (None, None)
	assert len(calls) == 1
	assert s.url == RECORD["url"] # the rest of the record is still used

def test_server_error_names_the_status(monkeypatch):
	reply = requests.Response()
	reply.status_code, reply._content = 500, b"<html>Internal Server Error</html>"
	monkeypatch.setattr(requests.Session, "get", lambda self, url, params: reply)

	with pytest.raises(ErrorInAccessingAPI, match="(?s)HTTP 500.*Internal Server Error"):
		SciDDAstroResolver.defaultResolver().get("/astro/data/filename-search")

@pytest.mark.parametrize("suffix", [".gz", ".bz2", ".zip"])
def test_filename_has_no_compression_suffix(suffix):
	assert SciDD(RECORD["scidd"] + suffix).filename == FILENAME
