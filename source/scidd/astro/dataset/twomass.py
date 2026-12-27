
#from .. import SciDDAstro
#from ... import exc
#from ... import SciDDFileResource

import logging

import scidd
from astropy.coordinates import SkyCoord

from scidd.core.utilities.designpatterns import singleton
from scidd.core.logger import scidd_logger as logger

from .dataset import DatasetResolverBase

logger = logging.getLogger("scidd.astro")

@singleton
class TwoMASSResolver(DatasetResolverBase):

	@property
	def dataset(self):
		return "2mass"

	@property
	def releases(self):
		return ["allsky"]

	@property
	def cachePathUniqueIdentifier(self) -> str:
		'''
		A unique identifier to include in a cache path to disambiguate files since 2MASS filenames are not unique within the data release.
		'''

		raise NotImplementedError("This code seems wrong and/or out of date.")
		# path = None
		# match = re.search("^.+;([^#]+)", self.path)
		# if match:
		# 	for key, value in [pair.split("=") for pair in match.group(1).split("?")]:
		# 		if key == "uniqueid":
		# 			path = os.path.join(ipix_path_within_cache, key)
		# 			break
		# 	assert path is not None, f"Expected to find a unique identifier for a filename, but one was not found: {sci_dd}".
		# else:
		# 	raise scidd.core.exc.UnexpectedSciDDFormatException("Format of 2MASS SciDD not as expected.")

	def uniqueIdentifierForFilename(self) -> str:
		'''
		Returns a string that can be used as a unique identifier to disambiguate files within the dataset that have the same name.

		The default returns an empty string as it is assumed filenames within a dataset are unique;
		override this method to return an identifier when this is not the case.
		'''
		# The filename should always be the last part of the URI if this is a filename, excluding any fragment.
		uri = self.scidd.split("#")[0]  # strip fragment identifier (if present)
		filename = uri.split("/")[-1]   # filename will always be the last element
		unique_id = filename.split(";")[1] # remove any unique identifier that might be present at the end of the filename

		return unique_id

		#match = re.search(";([^#].+)", self.path)
		#if match:
		##	# use this if more terms are added to the ";..." segment
		##	for key, value in [pair.split("=") for pair in match.group(1).split("?")]:
		##		if key == "uniqueid":
		##			break
		#	_,identifier = match.group(1).split("=")
		#	return identifier
		#else:
		#	raise scidd.core.exc.UnexpectedSciDDFormatException(f"Expected to find a unique identifier for a filename, but one was not found: '{sci_dd}'.")

	@property
	def position(self) -> SkyCoord:
		'''
		Not available: a resolver describes no file, so it has no position.
		'''
		raise NotImplementedError("A resolver has no position; use the 'position' property of the file's identifier, e.g. SciDD(sci_dd).position.")

