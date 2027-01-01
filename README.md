# ETL-FIRMS-NZ

<p align='center'>NASA FIRMS (Fire Information for Resource Management System) wildfire data for New Zealand</p>

## Data Source

| Data Provider | API Endpoint | Content |
|---|---|---|
| NASA FIRMS | https://firms.modaps.eosdis.nasa.gov/api/kml_fire_footprints/ | Active fire detections from multiple satellites (KMZ) |

### Satellite Sources

| Source | Satellite | Description |
|---|---|---|
| MODIS_C6.1 | Terra/Aqua | MODIS fire detections (1km resolution) |
| VIIRS_NOAA20 | NOAA-20 | VIIRS fire detections (375m resolution) |
| VIIRS_NOAA21 | NOAA-21 | VIIRS fire detections (375m resolution) |

Data is fetched from the public Australia/New Zealand KMZ fire footprint files (no API key required).

### Enrichment Sources

| Data Provider | API | Content | Auth |
|---|---|---|---|
| Fire and Emergency NZ (FENZ) | [ArcGIS REST](https://www.checkitsalright.nz/) | Fire season status, DoC land, Section 52 prohibitions | None |

## Features

### Core
- Fetches fire detections from NASA FIRMS across 3 satellite sources (MODIS, NOAA-20, NOAA-21)
- Deduplicates detections across sources, keeping highest confidence
- Drops detections older than `MAX_AGE_HOURS` (default 24)
- Filters by minimum confidence and fire radiative power (FRP), where corroboration by another satellite pass lowers the FRP needed
- Keeps low-confidence detections that lie close to an accepted detection (`LOW_CONFIDENCE_NEIGHBOUR_M`, default 1000 m)
- Optional fire pixel footprint polygons (375m VIIRS, 1km MODIS), coloured by the age of the detection
- With footprints on, one fire icon per cluster of pixels of a pass instead of one per pixel (`AGGREGATE_ICONS`, default on), only for the newest pass of an area

### Detection Clustering
Scans the detection batch for nearby fires (within 500m / 2 hours) and counts the distinct satellite passes among them. A pass is one satellite's detections whose acquisition times are chained by gaps of at most 15 minutes, so adjacent pixels of one overpass count once. Another satellite, or another overpass of the same satellite (about 100 minutes later), counts as a separate pass. A detection is corroborated when at least one other pass is nearby. Corroborated detections are flagged in remarks and callsign (`[Nx]`), and `cluster_size` holds the number of distinct passes, including the detection's own.

### Footprint Colours
With `SHOW_FOOTPRINT` enabled, the footprint polygon line and fill are coloured by the hours between the detection's acquisition time and the run time, using the CloudTAK "HOURS" legend. A lower bound is inclusive and an upper bound exclusive. The footprint is submitted again on every run, so its colour changes as the detection ages. The fill opacity is 30%. The detection point and its icon are not coloured.
| Age | Colour |
|---|---|
| < 1 h | `rgb(168, 0, 0)` |
| 1 to < 3 h | `rgb(235, 0, 0)` |
| 3 to < 6 h | `rgb(230, 100, 0)` |
| 6 to < 12 h | `rgb(255, 180, 0)` |
| 12 to < 24 h | `rgb(255, 230, 175)` |
| >= 24 h | `rgb(255, 255, 190)` |
### Aggregated Icons
With `SHOW_FOOTPRINT` enabled, every pixel still gets its footprint polygon, but the fire icons are aggregated (`AGGREGATE_ICONS`, default on) so a fire of hundreds of pixels is not hundreds of icons. The per-pixel `FIRMS Detection - FRP: <x>` points are not sent then. The per-pixel FRP, confidence and remarks stay on the footprint polygons, so tapping a polygon still shows them. With `SHOW_FOOTPRINT` off (the default) there are no polygons and the per-pixel icons are kept, because the per-pixel detail would otherwise be lost. `AGGREGATE_ICONS` false or `AGGREGATE_RADIUS_M` 0 also keep one icon per pixel.
- **Grouping:** pixels of the same satellite and the same pass whose centres are within `AGGREGATE_RADIUS_M` (default 750 m) of each other form one cluster, single link (a chain of pixels each within the radius of the next is one cluster). A pass is as in the detection clustering: one satellite's acquisition times chained by gaps of at most 15 minutes, so both granules of an overpass are one pass. Different satellites and different overpasses never merge. The default of 750 m closes the gaps between neighbouring pixels at the swath edge (about 580 m) without joining separate fires.
- **Placement:** the icon is at the centroid of the pixel centres. When the centroid is not inside the footprint polygon of one of the cluster's own pixels, it moves to the centre of the cluster's pixel nearest to the centroid.
- **Newest pass only:** a cluster gets an icon only when no newer pass (any satellite, with a later acquisition time) has a pixel within `AGGREGATE_RADIUS_M` of one of its pixels. Older passes keep their footprint polygons and lose the icon, so the icons of the several passes over one fire do not stack. A newer pass that is itself hidden by an even newer one still hides the older ones.
- **UID:** `cluster_` plus the fireId of the cluster's strongest pixel (highest FRP; ties: lowest latitude, then lowest longitude). It stays the same when a weaker pixel joins or leaves and when the second granule of the pass arrives, and changes only when the strongest pixel changes. The old icon then expires with its 5 minute stale. A footprint polygon has the UID of its cluster as `parent_id`, also when the cluster's icon is hidden by a newer pass.
- **Icon:** the callsign is `FIRMS Detection - <n> px, max FRP <x> MW, total <y> MW, <satellite> <hh:mm>Z [<age> h]`, with the time of the latest granule in UTC. The metadata keeps the keys of a per-pixel point (`frp` is the cluster maximum, `acq_*` and `time_since_detection` are those of the latest granule, `cluster_size` is the highest of its pixels) and adds `pixel_count`, `frp_max`, `frp_sum` and `low_confidence_pixels`. The remarks list the first and latest granule of the pass, the pixel count and the max and total FRP.
- **Total FRP:** `frp_sum` is the plain sum of the FRP of the kept pixels. Adjacent VIIRS pixels often have the same FRP value. According to the VIIRS 375 m algorithm description a 750 m retrieval is divided among its coincident 375 m pixels, so the values are shares and the plain sum is the better total (not verified against the M-band data); it is a lower bound when pixels were dropped by the confidence or FRP filters. The maximum is the highest single-pixel value, which is a fraction of the FRP of its 750 m cell.

### Detection Filters
A detection is published when all of these hold:
- Its acquisition time is at most `MAX_AGE_HOURS` ago (default 24; the NASA feeds only hold 24 hours, so a larger value has no effect).
- Its confidence is at least `MIN_CONFIDENCE`.
- Its FRP is at least `FRP_KEEP_MW` (default 10 MW), or it is corroborated by a different satellite pass and its FRP is at least `FRP_CORROBORATED_MIN_MW` (default 1 MW).

`FRP_CORROBORATED_MIN_MW` must not be higher than `FRP_KEEP_MW`. The task stops with an error naming both values when it is, instead of running with a combination where corroboration would do nothing.

#### Low-confidence detections near an accepted detection
In daytime, VIIRS marks weak pixels at the edge or tail of a burning area as `Low` confidence (mapped to 40), so the confidence filter leaves gaps in the fire perimeter. A detection below `MIN_CONFIDENCE` is therefore also published when:
- an accepted detection lies within `LOW_CONFIDENCE_NEIGHBOUR_M` metres of it (default 1000), from any pass in the `MAX_AGE_HOURS` window and not only the same pass, and
- its FRP is at least `FRP_CORROBORATED_MIN_MW`. The nearby accepted detection counts as corroboration, so the 2 hour window of the clustering does not apply to it.

An accepted detection is one that passes the age, confidence and FRP rules on its own, inside `BBOX`. Detections dropped by the age filter or outside `BBOX` are never neighbours. The rule does not chain: a low-confidence detection that is kept this way is not a neighbour for other low-confidence detections, so the rule cannot grow outwards one pixel at a time. A low-confidence detection with no accepted detection within the distance is still dropped, as is one below the FRP minimum.

A detection kept by this rule has the remark `Low confidence, kept because an accepted detection is within <n> m` and the metadata `low_confidence_kept: true` and `low_confidence_anchor_m` (distance to the nearest accepted detection). `cluster_size` and the `[Nx]` callsign suffix still count distinct passes only. Set `LOW_CONFIDENCE_NEIGHBOUR_M` to 0 to turn the rule off. With `MIN_CONFIDENCE` at 40 or lower, VIIRS `Low` detections already pass the confidence filter, so the rule only matters for MODIS detections below that value.

### Fire Season Awareness
Queries FENZ fire season status for each detection location:
- **Restricted/Prohibited** season: detections are annotated accordingly
- Includes DoC conservation land status and Section 52 activity-specific prohibition data

### Land Cover Masking _(temporarily disabled)_
Land cover masking using the LCDB v6.0 dataset has been removed pending re-implementation using an offline, S3-hosted copy of the dataset. The previous implementation queried the LRIS WFS API on every detection, which generated unsustainable load on the Koordinates-hosted infrastructure.

The planned replacement approach — pre-processed FlatGeobuf file, module-level R-tree index, zero external API calls at runtime — is documented in [`docs/offline-land-cover-masking.md`](docs/offline-land-cover-masking.md).

Until that work is complete, all detections pass through unfiltered.

## Example Data

![NASA FIRMS wildfire data](docs/etl-firms.png)

## Deployment

Deployment into the CloudTAK environment for ETL tasks is done via automatic releases to the TAK.NZ AWS environment.

Github actions will build and push docker releases on every version tag which can then be automatically configured via the
CloudTAK API.

### GitHub Actions Setup

The workflow uses GitHub variables and secrets to make it reusable across different ETL repositories.

#### Organization Variables (recommended)
- `DEMO_STACK_NAME`: Name of the demo stack (default: "Demo")
- `PROD_STACK_NAME`: Name of the production stack (default: "Prod")

#### Organization Secrets (recommended)
- `DEMO_AWS_ACCOUNT_ID`: AWS account ID for demo environment
- `DEMO_AWS_REGION`: AWS region for demo environment
- `DEMO_AWS_ROLE_ARN`: IAM role ARN for demo environment
- `PROD_AWS_ACCOUNT_ID`: AWS account ID for production environment
- `PROD_AWS_REGION`: AWS region for production environment
- `PROD_AWS_ROLE_ARN`: IAM role ARN for production environment

#### Repository Variables
- `ETL_NAME`: Name of the ETL (default: repository name)

#### Repository Secrets (alternative to organization secrets)
- `AWS_ACCOUNT_ID`: AWS account ID for the environment
- `AWS_REGION`: AWS region for the environment
- `AWS_ROLE_ARN`: IAM role ARN for the environment

These variables and secrets can be set in the GitHub organization or repository settings under Settings > Secrets and variables.

### Manual Deployment

For manual deployment you can use the `scripts/etl/deploy-etl.sh` script from the [CloudTAK](https://github.com/TAK-NZ/CloudTAK/) repo.
As an example: 
```
../CloudTAK/scripts/etl/deploy-etl.sh Demo v1.0.0 --profile tak-nz-demo
```

### CloudTAK Configuration

When registering this ETL as a task in CloudTAK:

- Use the `<repo-name>.png` file in the main folder of this repository as the Task Logo
- Use the raw GitHub URL of this README.md file as the Task Markdown Readme URL

This will ensure proper visual identification and documentation for the task in the CloudTAK interface.

## Development

TAK.NZ provided Lambda ETLs are currently all written in [NodeJS](https://nodejs.org/en) through the use of a AWS Lambda optimized
Docker container. Documentation for the Dockerfile can be found in the [AWS Help Center](https://docs.aws.amazon.com/lambda/latest/dg/images-create.html)

```sh
npm install
```

Set the necessary environment variables to communicate with a local ETL server.
When the ETL is deployed the `ETL_API` and `ETL_LAYER` variables will be provided by the Lambda Environment

```bash
export ETL_API="http://localhost:5001"
export ETL_LAYER="19"
export BBOX="-47.3,166.3,-34.4,178.6"
export MIN_CONFIDENCE="40"
export MAX_AGE_HOURS="24"
export FRP_KEEP_MW="10"
export FRP_CORROBORATED_MIN_MW="1"
export LOW_CONFIDENCE_NEIGHBOUR_M="1000"
export SHOW_FOOTPRINT="false"
export AGGREGATE_ICONS="true"
export AGGREGATE_RADIUS_M="750"
export FIRE_SEASON_AWARE="true"
```

### Configuration Reference

| Setting | Default | Recommended | Description |
|---|---|---|---|
| `MAP_KEY` | — | — | No longer used (CSV sources removed). Kept for backward compatibility. |
| `BBOX` | `-47.3,166.3,-34.4,178.6` | (default) | Bounding box: minLat,minLon,maxLat,maxLon |
| `MIN_CONFIDENCE` | `50` | `40` | Minimum confidence %. Lower to include borderline detections that clustering can validate. |
| `MAX_AGE_HOURS` | `24` | (default) | Maximum age in hours of a detection, from its acquisition time. The NASA feeds hold 24 hours, so a larger value has no effect. |
| `FRP_KEEP_MW` | `10` | (default) | FRP in MW at or above which a detection is kept without corroboration. |
| `FRP_CORROBORATED_MIN_MW` | `1` | (default) | Minimum FRP in MW for a detection that a different satellite pass corroborates. Must not be higher than `FRP_KEEP_MW`; otherwise the task fails with an error. |
| `LOW_CONFIDENCE_NEIGHBOUR_M` | `1000` | (default) | Distance in metres within which a detection below `MIN_CONFIDENCE` is kept when an accepted detection lies near it (any pass in the age window; kept detections are not neighbours themselves). It still needs `FRP_CORROBORATED_MIN_MW`. `0` turns the rule off. |
| `SHOW_FOOTPRINT` | `false` | `false` | Show fire pixel footprint polygon on map. |
| `AGGREGATE_ICONS` | `true` | (default) | Publish one fire icon per cluster of pixels of one satellite pass (and only for the newest pass of an area) instead of one per pixel. Only takes effect with `SHOW_FOOTPRINT` on; without footprints the per-pixel icons are kept. `false` publishes one icon per pixel. |
| `AGGREGATE_RADIUS_M` | `750` | (default) | Distance in metres within which pixel centres of a pass are grouped into one icon, and within which a newer pass hides the icon of an older one. `0` publishes one icon per pixel. |
| `FIRE_SEASON_AWARE` | `false` | `true` | Enable FENZ fire season lookups (no key required). |

To run the task, ensure the local [CloudTAK](https://github.com/TAK-NZ/CloudTAK/) server is running and then run with typescript runtime
or build to JS and run natively with node

```
ts-node task.ts
```

```
npm run build
node dist/task.js
```

## License

TAK.NZ is distributed under [AGPL-3.0-only](LICENSE)\
Copyright (C) 2025-2027 - Christian Elsen, Team Awareness Kit New Zealand (TAK.NZ)
