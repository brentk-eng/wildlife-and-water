# Licences

## SPEIbase

The drought series is SPEIbase v2.11, the global 0.5 degree SPEI, from
January 1901 through December 2024.

https://spei.csic.es/database.html

Cite it with the dataset and these two papers:

- SPEIbase v2.11 [Dataset]. https://spei.csic.es/database.html
- "A Multiscalar Drought Index Sensitive to Global Warming: The
  Standardized Precipitation Evapotranspiration Index." Journal of
  Climate 23, 1696-1718 (2010). https://doi.org/10.1175/2009JCLI2909.1
- "Standardized precipitation evapotranspiration index (SPEI)
  revisited: parameter fitting, evapotranspiration models, tools,
  datasets and drought monitoring." International Journal of
  Climatology 34, 3001-3023 (2014). https://doi.org/10.1002/joc.3887

The database page asks for those papers to be cited with any public use.

The database is under the Open Database License 1.0.

https://opendatacommons.org/licenses/odbl/1-0/

The contents of the database are under the Database Contents License 1.0.

https://opendatacommons.org/licenses/dbcl/1.0/

You can copy, share, and adapt the data, including for commercial use,
if you credit SPEIbase and make the original licence clear. A published
extract is a derivative of the database. If you publish the extract,
offer that extract under the ODbL as well, and point readers at the
original database and the citation above. This repository does not
republish the raw NetCDF.

## GBIF

Occurrence downloads are cited with the DOI stored in each manifest.
That DOI is the citation for the download as a whole. Each record keeps
the licence of its source dataset. Those licences are CC0, CC BY, or
CC BY-NC, and the licence is a column in the downloaded table. CC BY-NC
records are not for commercial use.

## Open-Meteo and ERA5

The rainfall files are ERA5 daily precipitation from the Open-Meteo
archive. Open-Meteo offers that archive under CC BY 4.0.

https://creativecommons.org/licenses/by/4.0/

ERA5 is the ECMWF reanalysis for the Copernicus Climate Change Service,
https://doi.org/10.24381/cds.adbb2d47. The credit to put next to a figure
is in the rainfall section of the README and is copied into each JSON
file. The values are the grid cell at the region centroid.
