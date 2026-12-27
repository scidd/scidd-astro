import pytest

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

def test_twomass_resolver_position_names_the_problem():
	with pytest.raises(NotImplementedError, match="identifier"):
		TwoMASSResolver().position
