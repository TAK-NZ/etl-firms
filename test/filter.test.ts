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
const { default: Task, PASS_GAP_MINUTES, keepDetection, assertFrpThresholds, isWithinMaxAge, lowConfidenceMarker } = await import('../task.js');

type Fire = {
    latitude: number; longitude: number; brightness: number; scan: number; track: number;
    acq_date: string; acq_time: string; acq_datetime: string; satellite: string;
    confidence: number; version: string; brightness_2: number; frp: number; daynight: string;
};
type Env = { MAX_AGE_HOURS: number; MIN_CONFIDENCE: number; FRP_KEEP_MW: number; FRP_CORROBORATED_MIN_MW: number; LOW_CONFIDENCE_NEIGHBOUR_M: number };
type Internals = {
    findCluster(fire: Fire, all: Fire[]): { corroborated: boolean; clusterSize: number; satellites: string[] };
    selectFires(fires: Fire[], env: Env, now: number): Array<{ fire: Fire; cluster: { corroborated: boolean; clusterSize: number }; lowConfidenceAnchorM?: number }>;
    parseKML(kml: string, source: string, bbox: { minLat: number; minLon: number; maxLat: number; maxLon: number }): Fire[];
};

const NOW = Date.parse('2030-06-02T12:00:00Z');
const ENV: Env = { MAX_AGE_HOURS: 24, MIN_CONFIDENCE: 50, FRP_KEEP_MW: 10, FRP_CORROBORATED_MIN_MW: 1, LOW_CONFIDENCE_NEIGHBOUR_M: 1000 };
const FRP = { FRP_KEEP_MW: 10, FRP_CORROBORATED_MIN_MW: 1 };

function fire(opts: Partial<Fire> & { time?: string }): Fire {
    const time = opts.time ?? '1100';
    return {
        latitude: -41, longitude: 174, brightness: 330, scan: 0.5, track: 0.5,
        acq_date: '2030-06-02', acq_time: time, acq_datetime: `2030-06-02T${time.slice(0, 2)}:${time.slice(2)}:00Z`,
        satellite: 'VIIRS NOAA-21', confidence: 60, version: '2.0', brightness_2: 330, frp: 5, daynight: 'D',
        ...opts
    };
}

// Roughly 100 m north of -41
const NEAR = -41 + 0.0009;

async function task() {
    return await Task.init() as unknown as Internals;
}

test('FRP thresholds default to 10 and 1 MW in the published schema', async () => {
    const schema = await (await Task.init()).schema(SchemaType.Input, DataFlowType.Incoming);
    // @tak-ps/etl fills schema defaults into the layer environment the same way
    const env = Value.Default(schema, {}) as Env;
    assert.equal(env.FRP_KEEP_MW, 10);
    assert.equal(env.FRP_CORROBORATED_MIN_MW, 1);
    assert.equal((Value.Default(schema, { MIN_FRP: 20 }) as Record<string, unknown>).FRP_KEEP_MW, 10);
});
test('a MIN_FRP stored on a layer is ignored', async () => {
    const schema = await (await Task.init()).schema(SchemaType.Input, DataFlowType.Incoming);
    const env = Value.Clean(schema, Value.Default(schema, { MIN_FRP: 20 })) as Record<string, unknown>;
    assert.equal(env.MIN_FRP, undefined);
    assert.equal(env.FRP_KEEP_MW, 10);
    assert.equal(Value.Check(schema, env), true);
});
test('custom FRP thresholds are applied by selectFires', async () => {
    const t = await task();
    const schema = await (await Task.init()).schema(SchemaType.Input, DataFlowType.Incoming);
    const env = { ...ENV, ...(Value.Default(schema, { FRP_KEEP_MW: 20, FRP_CORROBORATED_MIN_MW: 4 }) as Env) };
    assert.equal(env.FRP_KEEP_MW, 20);
    assert.equal(env.FRP_CORROBORATED_MIN_MW, 4);
    const strong = fire({ frp: 20, latitude: -40 });
    const mid = fire({ frp: 15, latitude: -39 }); // kept by the default of 10, dropped at 20
    const weakA = fire({ frp: 4, latitude: -38, satellite: 'VIIRS NOAA-20' });
    const weakB = fire({ frp: 3, latitude: -38 + 0.0009, satellite: 'VIIRS NOAA-21' }); // below 4
    const kept = t.selectFires([strong, mid, weakA, weakB], env, NOW).map(s => s.fire);
    assert.deepEqual(kept, [strong, weakA]);
});
test('assertFrpThresholds accepts equal and lower corroborated thresholds', () => {
    assert.doesNotThrow(() => assertFrpThresholds(FRP));
    assert.doesNotThrow(() => assertFrpThresholds({ FRP_KEEP_MW: 5, FRP_CORROBORATED_MIN_MW: 5 }));
});
test('assertFrpThresholds rejects a corroborated minimum above the keep threshold', () => {
    assert.throws(
        () => assertFrpThresholds({ FRP_KEEP_MW: 5, FRP_CORROBORATED_MIN_MW: 6 }),
        /FRP_CORROBORATED_MIN_MW \(6\) must not be higher than FRP_KEEP_MW \(5\)/
    );
});
test('keepDetection: FRP of 10 or more is kept alone', () => {
    assert.equal(keepDetection(10, false, FRP), true);
    assert.equal(keepDetection(250, false, FRP), true);
    assert.equal(keepDetection(9.99, false, FRP), false);
});

test('keepDetection: FRP from 1 to 10 is kept only when corroborated', () => {
    assert.equal(keepDetection(1, true, FRP), true);
    assert.equal(keepDetection(9.99, true, FRP), true);
    assert.equal(keepDetection(1, false, FRP), false);
    assert.equal(keepDetection(5, false, FRP), false);
});

test('keepDetection: FRP below 1 is dropped even when corroborated', () => {
    assert.equal(keepDetection(0.99, true, FRP), false);
    assert.equal(keepDetection(0, true, FRP), false);
});

test('adjacent pixels of the same pass do not corroborate each other', async () => {
    const t = await task();
    const a = fire({ frp: 5, time: '1100' });
    const b = fire({ frp: 5, time: '1101', latitude: NEAR });
    const cluster = t.findCluster(a, [a, b]);
    assert.equal(cluster.corroborated, false);
    assert.equal(cluster.clusterSize, 1);
    assert.deepEqual(t.selectFires([a, b], ENV, NOW), [], 'a single pass of FRP 5 is dropped');
});

test('many pixels of the same pass still count as one pass', async () => {
    const t = await task();
    const pixels = ['1100', '1101', '1102', '1104'].map((time, i) => fire({ frp: 5, time, latitude: -41 + i * 0.0005 }));
    for (const pixel of pixels) {
        const cluster = t.findCluster(pixel, pixels);
        assert.equal(cluster.clusterSize, 1);
        assert.equal(cluster.corroborated, false);
    }
});

test('a pixel of the same pass does not stop another satellite corroborating', async () => {
    const t = await task();
    const a = fire({ frp: 5, time: '1100' });
    const sameAsA = fire({ frp: 5, time: '1102', latitude: NEAR });
    const other = fire({ frp: 5, time: '1140', satellite: 'VIIRS NOAA-20', latitude: NEAR });
    assert.equal(t.findCluster(a, [a, sameAsA, other]).clusterSize, 2);
    assert.equal(t.findCluster(other, [a, sameAsA, other]).clusterSize, 2);
});

test('two different satellites corroborate each other', async () => {
    const t = await task();
    const a = fire({ frp: 5, satellite: 'VIIRS NOAA-20', time: '1100' });
    const b = fire({ frp: 5, satellite: 'VIIRS NOAA-21', time: '1100', latitude: NEAR });
    const cluster = t.findCluster(a, [a, b]);
    assert.equal(cluster.corroborated, true);
    assert.equal(cluster.clusterSize, 2);
    assert.deepEqual(cluster.satellites.sort(), ['VIIRS NOAA-20', 'VIIRS NOAA-21']);
    assert.equal(t.selectFires([a, b], ENV, NOW).length, 2, 'both are kept with FRP 5');
});

test('two overpasses of the same satellite within 2 hours corroborate each other', async () => {
    const t = await task();
    // About 100 minutes apart, the orbital period
    const a = fire({ frp: 5, time: '1000' });
    const b = fire({ frp: 5, time: '1140', latitude: NEAR });
    assert.ok(100 > PASS_GAP_MINUTES);
    const cluster = t.findCluster(a, [a, b]);
    assert.equal(cluster.corroborated, true);
    assert.equal(cluster.clusterSize, 2);
    assert.equal(t.selectFires([a, b], ENV, NOW).length, 2);
});

test('detections outside 500 m or 2 hours do not corroborate', async () => {
    const t = await task();
    const a = fire({ frp: 5, time: '0800' });
    const far = fire({ frp: 5, satellite: 'VIIRS NOAA-20', time: '0800', latitude: -41 + 0.006 }); // ~670 m
    const late = fire({ frp: 5, satellite: 'VIIRS NOAA-20', time: '1001', latitude: NEAR }); // 2 h 1 min
    assert.equal(t.findCluster(a, [a, far, late]).corroborated, false);
});

test('selectFires applies the FRP rule', async () => {
    const t = await task();
    const strong = fire({ frp: 10, latitude: -40 });
    const weakAlone = fire({ frp: 9, latitude: -39 });
    const weakA = fire({ frp: 2, latitude: -38, satellite: 'VIIRS NOAA-20' });
    const weakB = fire({ frp: 1, latitude: -38 + 0.0009, satellite: 'VIIRS NOAA-21' });
    const tinyA = fire({ frp: 0.5, latitude: -37, satellite: 'VIIRS NOAA-20' });
    const tinyB = fire({ frp: 0.5, latitude: -37 + 0.0009, satellite: 'VIIRS NOAA-21' });
    const kept = t.selectFires([strong, weakAlone, weakA, weakB, tinyA, tinyB], ENV, NOW).map(s => s.fire);
    assert.deepEqual(kept, [strong, weakA, weakB]);
});

test('selectFires reports the number of distinct passes as the cluster size', async () => {
    const t = await task();
    const a = fire({ frp: 20, satellite: 'VIIRS NOAA-20', time: '1100' });
    const a2 = fire({ frp: 20, satellite: 'VIIRS NOAA-20', time: '1101', latitude: NEAR });
    const b = fire({ frp: 20, satellite: 'VIIRS NOAA-21', time: '1130', latitude: NEAR });
    const sizes = t.selectFires([a, a2, b], ENV, NOW).map(s => s.cluster.clusterSize);
    assert.deepEqual(sizes, [2, 2, 2]);
    const alone = t.selectFires([a, a2], ENV, NOW).map(s => s.cluster.clusterSize);
    assert.deepEqual(alone, [1, 1], 'two pixels of one pass are not "2 detections"');
});

test('MIN_CONFIDENCE still filters', async () => {
    const t = await task();
    assert.equal(t.selectFires([fire({ frp: 50, confidence: 40 })], ENV, NOW).length, 0);
});

test('MAX_AGE_HOURS defaults to 24 and is applied', async () => {
    const t = await task();
    const schema = await (await Task.init()).schema(SchemaType.Input, DataFlowType.Incoming);
    // @tak-ps/etl fills schema defaults into the layer environment the same way
    const env = Value.Default(schema, {}) as Env;
    assert.equal(env.MAX_AGE_HOURS, 24);

    const young = fire({ frp: 50, time: '1300', acq_date: '2030-06-01' }); // 23 h old
    const old = fire({ frp: 50, time: '1100', acq_date: '2030-06-01', latitude: -40 }); // 25 h old
    assert.deepEqual(t.selectFires([young, old], { ...ENV, MAX_AGE_HOURS: env.MAX_AGE_HOURS }, NOW).map(s => s.fire), [young]);
});

test('MAX_AGE_HOURS can be overridden', async () => {
    const t = await task();
    const schema = await (await Task.init()).schema(SchemaType.Input, DataFlowType.Incoming);
    const env = Value.Default(schema, { MAX_AGE_HOURS: 6 }) as Env;
    assert.equal(env.MAX_AGE_HOURS, 6);

    const recent = fire({ frp: 50, time: '0700', acq_date: '2030-06-02' }); // 5 h old
    const older = fire({ frp: 50, time: '0500', acq_date: '2030-06-02', latitude: -40 }); // 7 h old
    assert.deepEqual(t.selectFires([recent, older], { ...ENV, MAX_AGE_HOURS: env.MAX_AGE_HOURS }, NOW).map(s => s.fire), [recent]);
});

test('isWithinMaxAge compares the acquisition time with now', () => {
    assert.equal(isWithinMaxAge({ acq_date: '2030-06-01', acq_time: '1200' }, 24, NOW), true, 'exactly 24 h old');
    assert.equal(isWithinMaxAge({ acq_date: '2030-06-01', acq_time: '1159' }, 24, NOW), false);
    assert.equal(isWithinMaxAge({ acq_date: '2030-06-02', acq_time: '0000' }, 6, NOW), false);
});

test('Suomi-NPP is gone', async () => {
    const source = fs.readFileSync(new URL('../task.ts', import.meta.url), 'utf8');
    assert.doesNotMatch(source, /SNPP|S-NPP|Suomi|suomi-npp/i);
    const t = await task();
    const kml = `<Placemark><name> Fire Detection Centroid </name><description><![CDATA[
        <b>Detection Time: </b> 2030-06-02 11:00 UTC<br/><b>Sensor: </b> Suomi-NPP VIIRS<br/><b>FRP: </b> 12 MW<br/>]]></description>
        <Point><coordinates>174,-41,0</coordinates></Point></Placemark>`;
    const [parsed] = t.parseKML(kml, 'VIIRS_SNPP', { minLat: -47.3, minLon: 166.3, maxLat: -34.4, maxLon: 178.6 });
    assert.notEqual(parsed.satellite, 'VIIRS S-NPP');
});

test('the two NZ pixels of the NOAA-21 fixture are one pass, so they no longer corroborate each other', async () => {
    const t = await task();
    const kml = fs.readFileSync(new URL('./fixtures/viirs-sample.kml', import.meta.url), 'utf8');
    const fires = t.parseKML(kml, 'VIIRS_NOAA21', { minLat: -47.3, minLon: 166.3, maxLat: -34.4, maxLon: 178.6 });
    // Same satellite, same acquisition minute (02:40 UTC), about 430 m apart
    assert.equal(fires.length, 2);
    assert.equal(fires[0].acq_time, fires[1].acq_time);
    assert.equal(fires[0].satellite, fires[1].satellite);
    for (const f of fires) {
        const cluster = t.findCluster(f, fires);
        assert.equal(cluster.corroborated, false);
        assert.equal(cluster.clusterSize, 1);
    }
});

// Low-confidence pixels kept near an accepted detection (LOW_CONFIDENCE_NEIGHBOUR_M).
// 0.001 degrees of latitude is about 111 m
const M = 1 / 111320;
const LOW = { confidence: 40, frp: 1.67 };
// The West Melton case: an accepted pixel from the NOAA-20 night pass, 13 h before the NOAA-21 day pass
const anchor = () => fire({ frp: 36.65, satellite: 'VIIRS NOAA-20', acq_date: '2030-06-01', time: '2335', latitude: -41, longitude: 174 });
const lowAt = (metres: number, opts: Partial<Fire> = {}) => fire({ ...LOW, time: '1236', latitude: -41 + metres * M, ...opts });
test('LOW_CONFIDENCE_NEIGHBOUR_M defaults to 1000 in the published schema', async () => {
    const schema = await (await Task.init()).schema(SchemaType.Input, DataFlowType.Incoming);
    const env = Value.Default(schema, {}) as Env;
    assert.equal(env.LOW_CONFIDENCE_NEIGHBOUR_M, 1000);
    assert.equal((Value.Default(schema, { LOW_CONFIDENCE_NEIGHBOUR_M: 0 }) as Env).LOW_CONFIDENCE_NEIGHBOUR_M, 0);
    assert.equal(Value.Check(schema, { ...env, LOW_CONFIDENCE_NEIGHBOUR_M: -1 }), false, 'negative distances are rejected');
});
test('a low-confidence pixel 895 m from an accepted pixel of a pass 13 h earlier is kept', async () => {
    const t = await task();
    const a = anchor();
    const low = lowAt(895);
    // Different pass and outside the 2 h window of findCluster, so the pixel is not corroborated on its own
    assert.equal(t.findCluster(low, [a, low]).corroborated, false);
    const kept = t.selectFires([a, low], ENV, NOW);
    assert.deepEqual(kept.map(s => s.fire), [a, low]);
    assert.equal(kept[0].lowConfidenceAnchorM, undefined);
    assert.ok(Math.abs(kept[1].lowConfidenceAnchorM! - 895) < 1);
    assert.equal(kept[1].cluster.clusterSize, 1, 'cluster_size is unchanged');
    assert.equal(kept[1].cluster.corroborated, false);
});
test('the rule uses the schema default of 1000 m', async () => {
    const t = await task();
    const schema = await (await Task.init()).schema(SchemaType.Input, DataFlowType.Incoming);
    const env = { ...ENV, ...(Value.Default(schema, {}) as Env) };
    assert.equal(t.selectFires([anchor(), lowAt(999)], env, NOW).length, 2);
    assert.equal(t.selectFires([anchor(), lowAt(1001)], env, NOW).length, 1);
});
test('a low-confidence pixel 2.1 km from the nearest accepted pixel stays dropped', async () => {
    const t = await task();
    const a = anchor();
    assert.deepEqual(t.selectFires([a, lowAt(2100)], ENV, NOW).map(s => s.fire), [a]);
});
test('a low-confidence pixel is also kept near an accepted pixel of its own pass', async () => {
    const t = await task();
    const a = fire({ frp: 20, time: '1236' });
    const low = lowAt(400, { frp: 3 });
    assert.deepEqual(t.selectFires([a, low], ENV, NOW).map(s => s.fire), [a, low]);
});
test('a kept low-confidence pixel is not an anchor for another one', async () => {
    const t = await task();
    const a = anchor();
    const lowA = lowAt(900);
    const lowB = lowAt(1800); // 900 m from lowA, 1800 m from the accepted pixel
    const kept = t.selectFires([a, lowA, lowB], ENV, NOW).map(s => s.fire);
    assert.deepEqual(kept, [a, lowA]);
    assert.deepEqual(t.selectFires([lowB, lowA, a], ENV, NOW).map(s => s.fire), [lowA, a], 'input order does not matter');
});
test('a high-confidence pixel dropped by the FRP rule is not an anchor', async () => {
    const t = await task();
    const weak = fire({ frp: 5, confidence: 60, time: '1236' }); // uncorroborated, below FRP_KEEP_MW
    assert.deepEqual(t.selectFires([weak, lowAt(500)], ENV, NOW), []);
});
test('a low-confidence pixel without an accepted pixel stays dropped', async () => {
    const t = await task();
    assert.deepEqual(t.selectFires([lowAt(0), lowAt(300, { frp: 40 })], ENV, NOW), []);
});
test('LOW_CONFIDENCE_NEIGHBOUR_M 0 turns the rule off', async () => {
    const t = await task();
    const a = anchor();
    assert.deepEqual(t.selectFires([a, lowAt(100)], { ...ENV, LOW_CONFIDENCE_NEIGHBOUR_M: 0 }, NOW).map(s => s.fire), [a]);
});
test('a custom LOW_CONFIDENCE_NEIGHBOUR_M is applied', async () => {
    const t = await task();
    const a = anchor();
    const low = lowAt(1500);
    assert.equal(t.selectFires([a, low], ENV, NOW).length, 1);
    assert.equal(t.selectFires([a, low], { ...ENV, LOW_CONFIDENCE_NEIGHBOUR_M: 2000 }, NOW).length, 2);
    assert.equal(t.selectFires([a, lowAt(300)], { ...ENV, LOW_CONFIDENCE_NEIGHBOUR_M: 200 }, NOW).length, 1);
});
test('a low-confidence pixel below FRP_CORROBORATED_MIN_MW stays dropped near an anchor', async () => {
    const t = await task();
    const a = anchor();
    assert.equal(t.selectFires([a, lowAt(100, { frp: 0.99 })], ENV, NOW).length, 1);
    assert.equal(t.selectFires([a, lowAt(100, { frp: 1 })], ENV, NOW).length, 2);
    assert.equal(t.selectFires([a, lowAt(100, { frp: 1 })], { ...ENV, FRP_CORROBORATED_MIN_MW: 2 }, NOW).length, 1);
});
test('a pixel dropped by the age filter is not an anchor', async () => {
    const t = await task();
    const old = fire({ frp: 36.65, acq_date: '2030-06-01', time: '1100', latitude: -41, longitude: 174 }); // 25 h old
    assert.deepEqual(t.selectFires([old, lowAt(500)], ENV, NOW), []);
    // 7 h window: the anchor 13 h earlier is out, one 5 h earlier is in
    const env6 = { ...ENV, MAX_AGE_HOURS: 6 };
    assert.deepEqual(t.selectFires([anchor(), lowAt(500, { time: '1100' })], env6, NOW), []);
    const recent = fire({ frp: 36.65, time: '0800', latitude: -41, longitude: 174 });
    assert.equal(t.selectFires([recent, lowAt(500)], env6, NOW).length, 2);
});
test('a pixel outside BBOX is not an anchor', async () => {
    const t = await task();
    const placemark = (lat: number, frp: number, conf: string) => `<Placemark><name> Fire Detection Centroid </name><description><![CDATA[
        <b>Detection Time: </b> 2030-06-02 11:00 UTC<br/><b>Sensor: </b> NOAA-20 VIIRS<br/><b>Confidence: </b> ${conf}<br/><b>FRP: </b> ${frp} MW<br/>]]></description>
        <Point><coordinates>174,${lat},0</coordinates></Point></Placemark>`;
    // The strong pixel is south of the box edge at -41.0, the low-confidence one is 500 m inside it
    const kml = placemark(-41 - 0.0005, 36.65, 'Nominal') + placemark(-41 + 500 * M, 1.67, 'Low');
    const box = { minLat: -41, minLon: 166.3, maxLat: -34.4, maxLon: 178.6 };
    const inside = t.parseKML(kml, 'VIIRS_NOAA20', box);
    assert.equal(inside.length, 1, 'only the low-confidence pixel is inside the box');
    assert.deepEqual(t.selectFires(inside, ENV, Date.parse('2030-06-02T12:00:00Z')), []);
    const wider = t.parseKML(kml, 'VIIRS_NOAA20', { ...box, minLat: -42 });
    assert.equal(t.selectFires(wider, ENV, Date.parse('2030-06-02T12:00:00Z')).length, 2);
});
test('selectFires keeps the input order and scales to thousands of detections', async () => {
    const t = await task();
    const fires: Fire[] = [];
    for (let i = 0; i < 3000; i++) {
        fires.push(fire({ frp: 20, latitude: -46 + i * 0.004, longitude: 168 + (i % 50) * 0.1, time: '1100' }));
    }
    const lows = [fire({ ...LOW, latitude: -46 + 2 * 0.004 + 500 * M, longitude: 168 + 2 * 0.1 }), fire({ ...LOW, latitude: -35, longitude: 177 })];
    const started = Date.now();
    const kept = t.selectFires([lows[0], ...fires, lows[1]], ENV, NOW).map(s => s.fire);
    assert.ok(Date.now() - started < 20000);
    assert.equal(kept.length, 3001);
    assert.equal(kept[0], lows[0]);
    assert.ok(!kept.includes(lows[1]));
});
test('a detection kept by the rule is marked in the remarks and the metadata', () => {
    const marker = lowConfidenceMarker(894.6);
    assert.equal(marker.remark, 'Low confidence, kept because an accepted detection is within 895 m');
    assert.deepEqual(marker.metadata, { low_confidence_kept: true, low_confidence_anchor_m: 895 });
});
