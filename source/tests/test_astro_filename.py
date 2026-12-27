import pytest

from scidd.astro.dataset.twomass import TwoMASSResolver

def test_twomass_resolver_position_names_the_problem():
	with pytest.raises(NotImplementedError, match="identifier"):
		TwoMASSResolver().position
