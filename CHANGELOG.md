# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### v1.4.1
- :arrow_up: Update dependencies: `@tak-ps/etl` 11.4.1 to 11.5.1, `@tak-ps/node-cot` 14.63.0 to 14.67.0, `eslint` 10.16.0 to 10.17.0, `typescript-eslint` 8.75.0 to 8.77.0 and `tsx` 4.23.15 to 4.23.16, plus in-range transitive updates in the lockfile. `typescript` stays at ^6.0.3 because `typescript-eslint` 8.77.0 only supports TypeScript below 6.1.0. `npm audit` reports 0 vulnerabilities
- :tada: Colour the fire pixel footprint polygon (line and fill) by the age of the detection, using the CloudTAK "HOURS" legend: under 1 h `rgb(168, 0, 0)`, 1 to under 3 h `rgb(235, 0, 0)`, 3 to under 6 h `rgb(230, 100, 0)`, 6 to under 12 h `rgb(255, 180, 0)`, 12 to under 24 h `rgb(255, 230, 175)`, 24 h or more `rgb(255, 255, 190)`. Lower bounds are inclusive. The age is measured from the acquisition time to the run time (`now` is read once per run), and a future acquisition time counts as under 1 h. The legend is the exported `FOOTPRINT_AGE_LEGEND` and `footprintAgeColor()`. The footprint keeps its UID and is submitted on every run, so its colour changes as it ages. The detection point and icon are unchanged
- :rocket: Set the footprint fill opacity to 30% and reduce the footprint line width from 3 (the @tak-ps/node-cot default, as none was set) to 1.5. The line opacity is not set and stays at the node-cot default of about 50%
- :white_check_mark: Tests for the six legend bands, the exact boundaries (0.99 h, 1 h, 3 h, 6 h, 12 h, 24 h), a future acquisition time, the 30% fill opacity, the reduced line width and the `strokeColor`, `fillColor` and `strokeWeight` of the converted CoT
### v1.4.0
- :rocket: Submit the detection points and footprints with `stale: 300000` (5 minutes). Without it @tak-ps/node-cot expires them after 20 seconds, and the layer is not configured with a stale value. A stale set in the layer's CloudTAK Field Mappings or Styles still replaces it
- :rocket: Set the detection point icon to `Incidents/INC.35.Fire` from the GEMA NZEM Symbology Set (`bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e`). The icon is now the exported constant `FIRE_ICON`, and the detection point is built by `detectionFeature()`. The footprint keeps no icon, because a `usericon` makes ATAK delete the polygon
- :white_check_mark: Test that the detection point converts to the `usericon` `bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e/Incidents/INC.35.Fire.png`, that the footprint has none, and that both get a stale of now + 300 seconds
- :rocket: Submit the detection points and footprints with `marti_archive: false` (`<marti archive="false">`), so TAK Server does not archive them. They are re-submitted on every run. This is the same property the other TAK-NZ ETLs use; the existing `archived: false` only controls the client-side `<archive/>` tag and was a no-op
- :white_check_mark: Test that the footprint carries `marti_archive: false` and converts to `<marti archive="false">`
- :tada: Add the `MAX_AGE_HOURS` setting (default 24): detections whose acquisition time is more than that many hours ago are dropped. The NASA FIRMS KMZ feeds only hold the last 24 hours, so a larger value has no effect. There was no age filter before
- :rocket: Corroboration now overrides the FRP cutoff. A detection is kept when its FRP is at least `FRP_KEEP_MW` (default 10 MW), or when a different satellite pass corroborates it and its FRP is at least `FRP_CORROBORATED_MIN_MW` (default 1 MW). Both are layer settings. Before, `findCluster` ran but its result never filtered: a fixed `MIN_FRP` (default 20) applied to every detection
- :tada: Add the `FRP_KEEP_MW` (default 10) and `FRP_CORROBORATED_MIN_MW` (default 1) settings. The task stops with an error when `FRP_CORROBORATED_MIN_MW` is higher than `FRP_KEEP_MW`, a combination in which corroboration would do nothing
- :rocket: **Action required:** the `MIN_FRP` setting is replaced by `FRP_KEEP_MW` (default 10 MW) and `FRP_CORROBORATED_MIN_MW` (default 1 MW), because a fixed minimum would defeat the corroboration rule. A `MIN_FRP` stored on a layer is ignored and does not cause an error. To keep the old cutoff, set `FRP_KEEP_MW` to 20 (the old default of `MIN_FRP`) and `FRP_CORROBORATED_MIN_MW` to 20 or less. Detections with an FRP below the old default of 20 that were dropped before are now published when their FRP is at least 10, or at least 1 and corroborated
- :bug: Corroboration counts distinct satellite passes. Before, any detection within 500 m and 2 hours counted, including adjacent pixels of the same overpass, so a fire seen by one satellite in one pass was flagged as corroborated. A pass is the detections of one satellite whose acquisition times are chained by gaps of at most 15 minutes (`PASS_GAP_MINUTES`), because the feed has no pass or granule id. Another satellite or another overpass of the same satellite (about 100 minutes later) is a separate pass
- :rocket: `cluster_size` (metadata and the `[Nx]` callsign suffix) is now the number of distinct satellite passes within 500 m / 2 hours, including the detection's own pass. The remark reads `Corroborated: N satellite passes within 500m/2h (...)`. Detections seen by a single pass have `cluster_size` 1, where adjacent pixels used to raise it
- :rocket: Remove Suomi-NPP (`VIIRS_SNPP`, the `VIIRS S-NPP` satellite label and its KMZ source), which is no longer available. MODIS, NOAA-20 and NOAA-21 are unchanged
- :white_check_mark: Tests for the maximum age (default and override), the FRP and corroboration rule (defaults, custom thresholds and the invalid combination), same-pass pixels not corroborating each other (including the pixels of the NOAA-21 fixture), different satellites and overpasses corroborating, and Suomi-NPP being gone (`test/filter.test.ts`)
### v1.3.4
- :bug: Fix the `Runtime.OutOfMemory` errors that kept most runs from completing. The NOAA-20 region file (all of Australia and New Zealand) has grown to 14 MB and 13,000 placemarks, and parsing it into a DOM needs about 350 MB, more than the 256 MB the layer was sized for. Placemarks are now split out of the KML text, and only fire centroids inside `BBOX` are parsed. Checked against the live MODIS, SNPP, NOAA-20 and NOAA-21 files: identical fires to the previous parser, both for the NZ `BBOX` and for a box covering all of Australia (13,716 fires), with the parse itself needing about 55 MB instead of about 280 MB and running about 20 times faster for NZ
- :white_check_mark: Tests for the placemark splitting and the bounding box filter, against a fixture of placemarks copied from a live NOAA-21 file, with the previous DOM parse as the reference (`test/kml.test.ts`)
### v1.3.3
- :bug: Submit features with the `default` Output schema, so CloudTAK styles them with the layer's Field Mappings instead of the legacy Styles. Without a `schema`, `@tak-ps/etl` posts to the legacy `/layer/<id>/cot` endpoint, which only applies the layer's Styles and ignores its Mappings. The task publishes a single unnamed Output schema, which `@tak-ps/etl` exposes as `default`
- :rocket: **Action required:** a layer that styled this ETL with the legacy Styles needs equivalent Mappings (schema `default`, destination `CoreFeature`) before it upgrades, including a default Mapping with a null query. Features without a matching Mapping are still delivered as CoT, but unstyled
- :white_check_mark: Test that the task publishes the submitted schema (`test/schema.test.ts`)
- :arrow_up: Update dependencies: `@tak-ps/etl` 11.4.1, `@tak-ps/node-cot` 14.63.0, `eslint` 10.16.0, `typescript-eslint` 8.75.0, and raise the ranges in `package.json` to match. `npm audit` reports 0 vulnerabilities, so the `npm audit --production` CI step passes. `typescript` stays on 6.0.3, as `typescript-eslint` requires below 6.1.0
### v1.3.2
- :arrow_up: Update `@tak-ps/etl` to `^11.4.0`. CloudTAK v14 requires ETLs to be on ETL-Base v11 or higher. v11 publishes Output schemas as named schemas, so this task needed no change for that, and the release also works with CloudTAK v13
- :arrow_up: Update the other dependencies within their existing ranges, which clears the `npm audit --production` findings that the deploy workflow checks
### v1.3.1
- :bug: Detection footprints now expire. They were sent as `u-d-f` drawings, which ATAK never expires. They are now sent with the detection point's marker type (`a-f-X-i`), so CloudTAK (`@tak-ps/node-cot` >= 14.58.0) converts them into a marker CoT with a `<shape><polyline>` and ATAK removes the footprint together with the marker at `stale`
- :bug: The footprint marker is invisible (`marker-color` with `marker-opacity: 0`, written as `<color argb>` with alpha 0), otherwise ATAK draws an unknown-type "?" on it. It must not carry an `icon`: a valid `usericon` makes ATAK move the marker to another map group, which deletes the polygon it owns. The fire icon stays on the detection point at the footprint's centre
- :rocket: The footprint sets no `stale` itself, like the detection point, so both take the layer's stale setting. Check that the layer applies it to polygons as well as points, otherwise the footprint gets node-cot's 20 second default
- :white_check_mark: Test the footprint feature and its conversion through `CoTParser.from_geojson` (adds `@tak-ps/node-cot` as a devDependency)
- :arrow_up: `npm audit fix`, `npm audit` reports 0 vulnerabilities
### v1.3.0
- :bug: Add `.dockerignore` so locally built images no longer bundle git-ignored local files. A stale `dist/.env` (`ETL_API=http://localhost:5001`) was copied into the image by `deploy-etl.sh` and overrode the Lambda's `ETL_API`/`ETL_LAYER` at runtime, causing `fetch failed`
- :tada: Add `capabilities.json` manifest (validated against `@tak-ps/etl`'s `StaticCapabilitiesSchema`) declaring the `feature:*` permission, compute (1024 MB / 300 s) and a `rate(1 minute)` schedule, embedded in the pushed image as the `com.cloudtak.capabilities` OCI annotation via `docker buildx` in CI. The existing CloudFormation-export ECR lookup is kept; the `cloudtak-etl` CLI is not used because it hardcodes `tak-vpc-<Environment>-cloudtak-tasks`
- :white_check_mark: Add basic test suite (`npm test`) covering static config, Input/Output schemas and the capabilities manifest
- :rocket: Switch to `Task.init()` for local-dev `ETL_TOKEN` auto-generation (no behavior change in Lambda)
- :arrow_up: Require Node 24 in CI and `engines`, matching the Dockerfile runtime and `@tak-ps/etl`
- :arrow_up: Update dependencies (`@tak-ps/etl` 10.8.0 -> 10.22.2, `adm-zip` 0.5.x -> 0.6.1, `tsx` 4.23.15 added) and resolve all `npm audit` advisories (0 remaining). `typescript` stays on `^6.0.3` until `typescript-eslint` supports 7.x
- :arrow_up: Update GitHub Actions to releases that run on Node.js 24, clearing the Node.js 20 deprecation warnings: `actions/checkout` v7, `actions/setup-node` v7, `aws-actions/configure-aws-credentials` v6 and `docker/setup-buildx-action` v4. `aws-actions/amazon-ecr-login` v2 already runs on Node.js 24. Not yet run in CI on these versions
- :rocket: Pin the workflow runners to `ubuntu-24.04` instead of `ubuntu-latest`, so the `ubuntu-latest` migration to Ubuntu 26 (starting October 19, 2026) does not change the build environment unannounced

### v1.0.0

- :tada: Initial Commit
