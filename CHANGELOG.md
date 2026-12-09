# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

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
