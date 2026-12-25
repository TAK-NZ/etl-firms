import test from 'node:test';
import assert from 'node:assert';
import fs from 'node:fs';
import { Value } from '@sinclair/typebox/value';
import { SchemaType, DataFlowType } from '@tak-ps/etl';
// task.ts calls Task.init() at module scope which requires an ETL environment,
// so these must be set before the dynamic import below
process.env.ETL_API = process.env.ETL_API || 'http://localhost:5001';
process.env.ETL_LAYER = process.env.ETL_LAYER || '1';
process.env.ETL_TOKEN = process.env.ETL_TOKEN || 'etl.test-token';
const { default: Task, clusterPixels, newestPassOnly, clusterIconFeature, pixelFireId, FIRE_ICON, COT_STALE_MS } = await import('../task.js');
const { CoTParser } = await import('@tak-ps/node-cot');

type Fire = {
    latitude: number; longitude: number; brightness: number; scan: number; track: number;
    acq_date: string; acq_time: string; acq_datetime: string; satellite: string;
    confidence: number; version: string; brightness_2: number; frp: number; daynight: string;
};
type Selected = { fire: Fire; cluster: { corroborated: boolean; clusterSize: number; satellites: string[] }; lowConfidenceAnchorM?: number };
type Cluster = {
    id: string; satellite: string; pass: string; pixels: Selected[]; anchor: Selected; latest: Selected;
    firstTime: number; lastTime: number; position: { latitude: number; longitude: number }; snapped: boolean;
    frpMax: number; frpSum: number; lowConfidence: number;
};
type BuildEnv = { SHOW_FOOTPRINT: boolean; AGGREGATE_ICONS: boolean; AGGREGATE_RADIUS_M: number; FIRE_SEASON_AWARE: boolean };
type Feature = { id: string; properties: Record<string, unknown> & { metadata: Record<string, unknown> }; geometry: { type: string } };
type Internals = { buildFeatures(selected: Selected[], env: BuildEnv, now: number): Promise<Feature[]> };
const pass = (clusters: Cluster[]) => clusters as unknown as never;

const M_PER_DEG = 111320;
const LAT0 = -43.48;
const LON0 = 172.38;
const NOW = Date.parse('2030-06-02T12:00:00Z');
/** A kept pixel `eastM` metres east and `northM` metres north of a fixed origin */
function px(eastM: number, northM: number, opts: Partial<Fire> & { time?: string; low?: boolean; passes?: number } = {}): Selected {
    const time = opts.time ?? '0153';
    const { time: _time, low, passes, ...rest } = opts;
    void _time;
    return {
        fire: {
            latitude: LAT0 + northM / M_PER_DEG,
            longitude: LON0 + eastM / (M_PER_DEG * Math.cos(LAT0 * Math.PI / 180)),
            brightness: 330, scan: 0.4, track: 0.4,
            acq_date: '2030-06-02', acq_time: time, acq_datetime: `2030-06-02T${time.slice(0, 2)}:${time.slice(2)}:00Z`,
            satellite: 'VIIRS NOAA-20', confidence: 60, version: '2.0', brightness_2: 330, frp: 5, daynight: 'D',
            ...rest
        },
        cluster: { corroborated: (passes ?? 1) > 1, clusterSize: passes ?? 1, satellites: [rest.satellite ?? 'VIIRS NOAA-20'] },
        ...(low ? { lowConfidenceAnchorM: 500 } : {})
    };
}
const radius = 750;

// Real pixels: the kept detections of the live feed of 2026-12-25 06:46 UTC, mostly West Melton
const fixture = JSON.parse(fs.readFileSync(new URL('./fixtures/west-melton-pixels.json', import.meta.url), 'utf8')) as {
    now: number;
    pixels: Array<{ latitude: number; longitude: number; frp: number; confidence: number; low: boolean; satellite: string; date: string; time: string; passes: number }>;
};
const westMelton: Selected[] = fixture.pixels.map(p => ({
    fire: {
        latitude: p.latitude, longitude: p.longitude, brightness: 330, scan: 0.4, track: 0.4,
        acq_date: p.date, acq_time: p.time, acq_datetime: `${p.date}T${p.time.slice(0, 2)}:${p.time.slice(2)}:00Z`,
        satellite: p.satellite, confidence: p.confidence, version: '2.0', brightness_2: 330, frp: p.frp, daynight: 'D'
    },
    cluster: { corroborated: p.passes > 1, clusterSize: p.passes, satellites: p.passes > 1 ? ['VIIRS NOAA-20', 'VIIRS NOAA-21'] : [p.satellite] },
    ...(p.low ? { lowConfidenceAnchorM: 500 } : {})
}));

test('pixels of the two granules of one pass (0153 and 0156) form one cluster', () => {
    const clusters = clusterPixels([px(0, 0, { time: '0153' }), px(375, 0, { time: '0156' })], radius) as Cluster[];
    assert.equal(clusters.length, 1);
    assert.equal(clusters[0].pixels.length, 2);
    assert.equal(clusters[0].firstTime, Date.parse('2030-06-02T01:53:00Z'));
    assert.equal(clusters[0].lastTime, Date.parse('2030-06-02T01:56:00Z'));
});

test('a pass chains granules by gaps of at most PASS_GAP_MINUTES, the next overpass is another pass', () => {
    // 0153, 0156 and 0210 chain (3 and 14 min gaps), 0226 is 16 min after 0210
    const chained = clusterPixels([px(0, 0, { time: '0153' }), px(100, 0, { time: '0156' }), px(200, 0, { time: '0210' })], radius) as Cluster[];
    assert.equal(chained.length, 1);
    const broken = clusterPixels([px(0, 0, { time: '0210' }), px(100, 0, { time: '0226' })], radius) as Cluster[];
    assert.equal(broken.length, 2);
    // The overpass of the same satellite about 100 minutes later
    const next = clusterPixels([px(0, 0, { time: '0153' }), px(100, 0, { time: '0335' })], radius) as Cluster[];
    assert.equal(next.length, 2);
    assert.notEqual(next[0].pass, next[1].pass);
});

test('pixels of different satellites never merge, even on the same spot and time', () => {
    const clusters = clusterPixels([px(0, 0), px(0, 0, { satellite: 'VIIRS NOAA-21' }), px(0, 0, { satellite: 'MODIS' })], radius) as Cluster[];
    assert.equal(clusters.length, 3);
});

test('clustering at a 581 m gap (bow-tie), at 750 m and at 1500 m', () => {
    const at = (gap: number, r: number) => (clusterPixels([px(0, 0), px(0, gap)], r) as Cluster[]).length;
    assert.equal(at(581, 750), 1, 'a bow-tie gap of 581 m closes at the default radius');
    assert.equal(at(581, 500), 2, 'a radius of 500 m is too small for it');
    assert.equal(at(749.9, 750), 1);
    assert.equal(at(750.1, 750), 2, 'a gap just above the radius splits');
    assert.equal(at(1500, 750), 2);
    assert.equal(at(1499, 1500), 1);
});

test('clustering is single link: a chain of pixels each within the radius is one cluster', () => {
    const chain = [0, 1, 2, 3, 4, 5].map(i => px(0, i * 600));
    const clusters = clusterPixels(chain, radius) as Cluster[];
    assert.equal(clusters.length, 1);
    assert.equal(clusters[0].pixels.length, 6);
});

test('a lone pixel is a cluster of one, placed on its own centre', () => {
    const only = px(0, 0, { frp: 12.5 });
    const [cluster] = clusterPixels([only], radius) as Cluster[];
    assert.equal(cluster.pixels.length, 1);
    assert.deepEqual(cluster.position, { latitude: only.fire.latitude, longitude: only.fire.longitude });
    assert.equal(cluster.snapped, false);
    assert.equal(cluster.frpMax, 12.5);
    assert.equal(cluster.frpSum, 12.5);
});

test('the icon is at the centroid when it lies inside a footprint of the cluster', () => {
    const pixels = [px(0, 0), px(375, 0), px(750, 0)];
    const [cluster] = clusterPixels(pixels, radius) as Cluster[];
    assert.equal(cluster.snapped, false);
    const mean = (key: 'latitude' | 'longitude') => pixels.reduce((sum, p) => sum + p.fire[key], 0) / pixels.length;
    assert.equal(cluster.position.latitude, mean('latitude'));
    assert.equal(cluster.position.longitude, mean('longitude'));
});

test('the icon snaps to the nearest pixel centre when the centroid is outside every footprint of the cluster', () => {
    // Centroid about (283, 200) m: more than 187.5 m from every pixel centre in one axis or the other
    const a = px(0, 0);
    const pixels = [a, px(650, 0), px(200, 600)];
    const [cluster] = clusterPixels(pixels, 1000) as Cluster[];
    assert.equal(cluster.pixels.length, 3);
    assert.equal(cluster.snapped, true);
    assert.deepEqual(cluster.position, { latitude: a.fire.latitude, longitude: a.fire.longitude });
});

test('a MODIS pixel has a 1 km footprint, so the centroid inside it is not snapped', () => {
    const [cluster] = clusterPixels([px(0, 0, { satellite: 'MODIS' }), px(650, 0, { satellite: 'MODIS' })], radius) as Cluster[];
    assert.equal(cluster.snapped, false);
});

test('max FRP, plain sum and pixel count, with kept low-confidence pixels counted', () => {
    const [cluster] = clusterPixels([
        px(0, 0, { frp: 11.31 }), px(375, 0, { frp: 11.31 }), px(0, 375, { frp: 3.42, low: true }), px(375, 375, { frp: 79.1 })
    ], radius) as Cluster[];
    assert.equal(cluster.pixels.length, 4);
    assert.equal(cluster.frpMax, 79.1);
    assert.equal(cluster.frpSum, 105.14, 'the plain sum, equal values are not de-duplicated');
    assert.equal(cluster.lowConfidence, 1);
});

const idOf = (p: Selected) => `cluster_${pixelFireId(p.fire)}`;
test('the UID is cluster_ + the fireId of the strongest pixel', () => {
    const strong = px(375, 0, { frp: 30 });
    const [cluster] = clusterPixels([px(0, 0, { frp: 10 }), strong, px(0, 375, { frp: 20 })], radius) as Cluster[];
    assert.equal(cluster.id, idOf(strong));
    assert.equal(cluster.id, 'cluster_VIIRS NOAA-20_2030-06-02_0153_-43.480_172.385');
});

test('the UID does not change when a weaker pixel is added or removed, or when the second granule arrives', () => {
    const strong = px(0, 0, { frp: 30 });
    const weak = px(375, 0, { frp: 10 });
    const base = (clusterPixels([strong, weak], radius) as Cluster[])[0].id;
    const added = (clusterPixels([strong, weak, px(0, 375, { frp: 29.9 })], radius) as Cluster[])[0].id;
    const removed = (clusterPixels([strong], radius) as Cluster[])[0].id;
    const granule = (clusterPixels([strong, weak, px(375, 375, { frp: 25, time: '0156' })], radius) as Cluster[])[0].id;
    assert.equal(base, idOf(strong));
    assert.equal(added, base);
    assert.equal(removed, base);
    assert.equal(granule, base);
});

test('the UID changes only when the strongest pixel changes', () => {
    const strong = px(0, 0, { frp: 30 });
    const stronger = px(375, 0, { frp: 31 });
    const [cluster] = clusterPixels([strong, px(0, 375, { frp: 10 }), stronger], radius) as Cluster[];
    assert.equal(cluster.id, idOf(stronger));
    assert.notEqual(cluster.id, idOf(strong));
});

test('equal strongest FRP: the lowest latitude, then the lowest longitude gives the UID', () => {
    const south = px(375, -375, { frp: 20 });
    const westOfTwo = px(0, 0, { frp: 20 });
    const eastOfTwo = px(375, 0, { frp: 20 });
    assert.equal((clusterPixels([eastOfTwo, westOfTwo], radius) as Cluster[])[0].id, idOf(westOfTwo));
    assert.equal((clusterPixels([eastOfTwo, westOfTwo, south], radius) as Cluster[])[0].id, idOf(south));
    assert.equal((clusterPixels([south, westOfTwo, eastOfTwo], radius) as Cluster[])[0].id, idOf(south), 'input order does not matter');
});

test('newest pass only: an older cluster overlapping a newer pass gets no icon, a distant older one keeps it', () => {
    const older = [px(0, 0, { time: '0153' }), px(375, 0, { time: '0153' })];
    const newerSameSpot = [px(375, 400, { satellite: 'VIIRS NOAA-21', time: '0236' })];
    const olderElsewhere = [px(0, 5000, { time: '0153' })];
    const clusters = clusterPixels([...older, ...newerSameSpot, ...olderElsewhere], radius) as Cluster[];
    assert.equal(clusters.length, 3);
    const icons = newestPassOnly(pass(clusters), radius) as unknown as Cluster[];
    assert.equal(icons.length, 2);
    const positions = icons.map(c => c.pixels.map(p => p.fire.latitude));
    assert.ok(!icons.some(c => c.pixels.length === 2), 'the older two-pixel cluster has no icon');
    assert.ok(positions.some(l => l[0] === olderElsewhere[0].fire.latitude));
    assert.ok(positions.some(l => l[0] === newerSameSpot[0].fire.latitude));
});

test('newest pass only: another overpass of the same satellite hides the older one, a pass of the same time does not', () => {
    const sameSatLater = clusterPixels([px(0, 0, { time: '0153' }), px(100, 0, { time: '0335' })], radius) as Cluster[];
    const icons = newestPassOnly(pass(sameSatLater), radius) as unknown as Cluster[];
    assert.equal(icons.length, 1);
    assert.equal(icons[0].lastTime, Date.parse('2030-06-02T03:35:00Z'));
    const sameTime = clusterPixels([px(0, 0, { time: '0153' }), px(100, 0, { time: '0153', satellite: 'VIIRS NOAA-21' })], radius) as Cluster[];
    assert.equal(newestPassOnly(pass(sameTime), radius).length, 2, 'only a later acquisition time hides an icon');
});

test('newest pass only: a newer cluster that is itself hidden still hides the older ones', () => {
    const chain = clusterPixels([
        px(0, 0, { time: '0153' }),
        px(0, 700, { time: '0335' }),
        px(0, 1400, { time: '0516' })
    ], radius) as Cluster[];
    assert.equal(chain.length, 3);
    const icons = newestPassOnly(pass(chain), radius) as unknown as Cluster[];
    // 0153 is within 750 m of 0335 only, 0335 of 0516, so only the newest keeps its icon
    assert.equal(icons.length, 1);
    assert.equal(icons[0].lastTime, Date.parse('2030-06-02T05:16:00Z'));
});

test('real West Melton pixels: 4 passes, 155 pixels, 21 clusters of which 9 are the newest pass of their area', () => {
    const clusters = clusterPixels(westMelton, radius) as Cluster[];
    assert.equal(westMelton.length, 155);
    assert.equal(new Set(clusters.map(c => c.pass)).size, 4);
    assert.equal(clusters.length, 21);
    assert.equal(clusters.reduce((sum, c) => sum + c.pixels.length, 0), 155);
    // Each pass has two granules (0153 and 0156, ...): 8 exact times, 4 passes
    assert.equal(new Set(westMelton.map(p => `${p.fire.satellite}${p.fire.acq_date}${p.fire.acq_time}`)).size, 8);
    const icons = newestPassOnly(pass(clusters), radius) as unknown as Cluster[];
    assert.equal(icons.length, 9);
    // The largest cluster, the 69-pixel NOAA-20 13:33Z pass, has no icon: newer passes cover it
    const largest = clusters.reduce((best, c) => c.pixels.length > best.pixels.length ? c : best);
    assert.equal(largest.pixels.length, 69);
    assert.ok(!icons.includes(largest as never));
    assert.equal(largest.frpMax, Math.max(...largest.pixels.map(p => p.fire.frp)));
});

test('the cluster icon converts to a CoT with the fire usericon, a 300 s stale and no archive', async () => {
    const [cluster] = clusterPixels([px(0, 0, { frp: 40.04 }), px(375, 0, { frp: 11.31, time: '0156', low: true }), px(0, 375, { frp: 11.31 })], radius) as Cluster[];
    const feat = clusterIconFeature(cluster as never, NOW);
    assert.equal(feat.id, cluster.id);
    assert.equal(feat.properties.type, 'a-f-X-i');
    assert.equal(feat.properties.icon, FIRE_ICON);
    assert.equal(feat.properties.stale, COT_STALE_MS);
    assert.equal(feat.properties.marti_archive, false);
    assert.equal(feat.properties.archived, false);
    assert.equal(feat.properties.callsign, 'FIRMS Detection - 3 px, max FRP 40 MW, total 62.7 MW, NOAA-20 01:56Z [6-12 h]');
    assert.equal(feat.properties.time, '2030-06-02T01:56:00.000Z');
    const before = Date.now();
    const event = (await CoTParser.from_geojson(feat as never)).raw.event;
    assert.equal(event.detail.usericon?._attributes?.iconsetpath, 'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e/Incidents/INC.35.Fire.png');
    assert.ok(Math.abs(new Date(event._attributes.stale).getTime() - (before + 300000)) < 5000);
    assert.equal(event.detail.marti?._attributes?.archive, false);
    assert.ok(event.detail.contact?._attributes?.callsign?.startsWith('FIRMS Detection'));
});

test('the cluster icon keeps the per-pixel metadata keys and adds the aggregate ones', () => {
    const [cluster] = clusterPixels([
        px(0, 0, { frp: 40.04, confidence: 80, passes: 2 }), px(375, 0, { frp: 11.31, time: '0156', low: true, confidence: 40 }), px(0, 375, { frp: 11.31 })
    ], radius) as Cluster[];
    const feat = clusterIconFeature(cluster as never, NOW, { metadata: { fire_season: 'Open' }, remarks: ['Fire Season: Open (z, d)'] });
    assert.deepEqual(feat.properties.metadata, {
        satellite: 'VIIRS NOAA-20', time_since_detection: '6-12', acq_date: '2030-06-02', acq_time: '0156', acq_datetime: '2030-06-02T01:56:00Z',
        brightness: 330, confidence: 80, brightness_2: 330, frp: 40.04, daynight: 'D', version: '2.0', cluster_size: 2,
        pixel_count: 3, frp_max: 40.04, frp_sum: 62.66, low_confidence_pixels: 1, fire_season: 'Open'
    });
    const remarks = feat.properties.remarks;
    assert.match(remarks, /First granule of the pass \(UTC\): 2030-06-02 01:53:00\.000/);
    assert.match(remarks, /Acquisition \(UTC\): 2030-06-02 01:56:00\.000/);
    assert.match(remarks, /Pixels: 3 \(1 low confidence\)/);
    assert.match(remarks, /Max FRP: 40 MW/);
    assert.match(remarks, /Total FRP: 62.7 MW \(plain sum of the kept pixel values\)/);
    assert.match(remarks, /Fire Season: Open/);
    assert.doesNotMatch(remarks, /dedup|de-dup/i);
});

async function task() {
    return await Task.init() as unknown as Internals;
}
const SELECTED = westMelton.filter((_, i) => i % 13 === 0);
const GOLDEN = JSON.parse(fs.readFileSync(new URL('./fixtures/per-pixel-features.json', import.meta.url), 'utf8')) as { footprintOn: unknown[]; footprintOff: unknown[] };
const roundTrip = (features: unknown) => JSON.parse(JSON.stringify(features));
const BASE_ENV: BuildEnv = { SHOW_FOOTPRINT: true, AGGREGATE_ICONS: true, AGGREGATE_RADIUS_M: 750, FIRE_SEASON_AWARE: false };

test('with aggregation, the footprints stay one per pixel and the per-pixel points are not sent', async () => {
    const features = await (await task()).buildFeatures(westMelton, BASE_ENV, fixture.now);
    const polygons = features.filter(f => f.geometry.type === 'Polygon');
    const points = features.filter(f => f.geometry.type === 'Point');
    assert.equal(polygons.length, 155);
    assert.equal(points.length, 9, 'one icon per cluster of the newest pass');
    assert.ok(points.every(f => String(f.properties.callsign).startsWith('FIRMS Detection - ') && f.id.startsWith('cluster_')));
    assert.ok(!points.some(f => String(f.properties.callsign).includes('FRP:')), 'no per-pixel point');
    assert.equal(features.length, 155 + 9);
});

test('a footprint points at the UID of its cluster and keeps its FRP, confidence and remarks', async () => {
    const features = await (await task()).buildFeatures(westMelton, BASE_ENV, fixture.now);
    const clusters = clusterPixels(westMelton, radius) as Cluster[];
    const parentOf = new Map<string, string>();
    for (const c of clusters) for (const p of c.pixels) parentOf.set(pixelFireId(p.fire), c.id);
    const polygons = features.filter(f => f.geometry.type === 'Polygon');
    for (const polygon of polygons) {
        const fireId = polygon.id.replace(/_footprint$/, '');
        assert.equal(polygon.properties.metadata.parent_id, parentOf.get(fireId), fireId);
        assert.equal(typeof polygon.properties.metadata.frp, 'number');
        assert.equal(typeof polygon.properties.metadata.confidence, 'number');
        assert.match(String(polygon.properties.remarks), /Fire Radiative Power \(FRP\): /);
        assert.match(String(polygon.properties.remarks), /Confidence: \d+%/);
        assert.equal(polygon.properties.callsign, `FIRMS Footprint - ${polygon.properties.metadata.satellite}`);
    }
    // The cluster icons exist for the clusters of the newest pass
    const iconIds = new Set(features.filter(f => f.geometry.type === 'Point').map(f => f.id));
    assert.equal(iconIds.size, 9);
    assert.ok(Array.from(iconIds).every(id => Array.from(parentOf.values()).includes(id)));
});

test('AGGREGATE_ICONS false reproduces the per-pixel output of v1.4.2', async () => {
    const features = await (await task()).buildFeatures(SELECTED, { ...BASE_ENV, AGGREGATE_ICONS: false }, fixture.now);
    assert.deepEqual(roundTrip(features), GOLDEN.footprintOn);
    assert.equal(features.filter(f => f.geometry.type === 'Point').length, SELECTED.length);
    assert.ok(features.filter(f => f.geometry.type === 'Polygon').every(f => f.properties.metadata.parent_id === f.id.replace(/_footprint$/, '')));
});

test('SHOW_FOOTPRINT false keeps one icon per pixel, also with AGGREGATE_ICONS on', async () => {
    const features = await (await task()).buildFeatures(SELECTED, { ...BASE_ENV, SHOW_FOOTPRINT: false }, fixture.now);
    assert.deepEqual(roundTrip(features), GOLDEN.footprintOff);
    assert.equal(features.length, SELECTED.length);
});

test('AGGREGATE_RADIUS_M 0 publishes one icon per pixel', async () => {
    const features = await (await task()).buildFeatures(SELECTED, { ...BASE_ENV, AGGREGATE_RADIUS_M: 0 }, fixture.now);
    assert.deepEqual(roundTrip(features), GOLDEN.footprintOn);
    const clusters = clusterPixels(SELECTED, 0) as Cluster[];
    assert.equal(clusters.length, SELECTED.length);
    assert.equal(newestPassOnly(pass(clusters), 0).length, SELECTED.length);
});

test('a larger radius merges more pixels into one icon', async () => {
    assert.ok((clusterPixels(westMelton, 2000) as Cluster[]).length < (clusterPixels(westMelton, 750) as Cluster[]).length);
    assert.ok((clusterPixels(westMelton, 500) as Cluster[]).length > (clusterPixels(westMelton, 750) as Cluster[]).length);
});

test('AGGREGATE_ICONS and AGGREGATE_RADIUS_M have their defaults in the published schema', async () => {
    const schema = await (await Task.init()).schema(SchemaType.Input, DataFlowType.Incoming);
    // @tak-ps/etl fills schema defaults into the layer environment the same way
    const env = Value.Default(schema, {}) as Record<string, unknown>;
    assert.equal(env.AGGREGATE_ICONS, true);
    assert.equal(env.AGGREGATE_RADIUS_M, 750);
    assert.equal(env.SHOW_FOOTPRINT, false);
    assert.equal(Value.Check(schema, env), true);
    assert.equal(Value.Check(schema, { ...env, AGGREGATE_RADIUS_M: 0 }), true);
    assert.equal(Value.Check(schema, { ...env, AGGREGATE_RADIUS_M: -1 }), false, 'the minimum is 0');
    assert.equal(Value.Check(schema, { ...env, AGGREGATE_ICONS: 'yes' }), false);
});

test('the Output schema declares the new icon metadata', async () => {
    const schema = await (await Task.init()).schema(SchemaType.Output, DataFlowType.Incoming) as { properties: Record<string, unknown> };
    for (const key of ['pixel_count', 'frp_max', 'frp_sum', 'low_confidence_pixels']) assert.ok(key in schema.properties, key);
});

test('clustering and the newest pass rule finish in well under a second for 14,000 pixels', () => {
    // 3 passes over a dense lattice (375 m spacing, one huge cluster each) plus scattered pixels
    const pixels: Selected[] = [];
    const passes: Array<[string, string]> = [['VIIRS NOAA-20', '0153'], ['VIIRS NOAA-21', '0236'], ['VIIRS NOAA-20', '1333']];
    for (const [satellite, time] of passes) {
        for (let i = 0; i < 60; i++) for (let j = 0; j < 60; j++) pixels.push(px(i * 375, j * 375, { satellite, time }));
    }
    let seed = 7;
    const random = () => (seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648;
    while (pixels.length < 14000) {
        const [satellite, time] = passes[Math.floor(random() * passes.length)];
        pixels.push(px(random() * 600000, random() * 600000, { satellite, time }));
    }
    const started = performance.now();
    const clusters = clusterPixels(pixels, radius) as Cluster[];
    const icons = newestPassOnly(pass(clusters), radius) as unknown as Cluster[];
    const elapsed = performance.now() - started;
    assert.ok(elapsed < 1000, `took ${elapsed.toFixed(0)} ms`);
    assert.equal(clusters.reduce((sum, c) => sum + c.pixels.length, 0), 14000);
    assert.ok(icons.length > 0 && icons.length <= clusters.length);
});
