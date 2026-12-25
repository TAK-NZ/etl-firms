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
const { default: Task, PASS_GAP_MINUTES, keepDetection, assertFrpThresholds, isWithinMaxAge } = await import('../task.js');

type Fire = {
    latitude: number; longitude: number; brightness: number; scan: number; track: number;
    acq_date: string; acq_time: string; acq_datetime: string; satellite: string;
    confidence: number; version: string; brightness_2: number; frp: number; daynight: string;
};
type Env = { MAX_AGE_HOURS: number; MIN_CONFIDENCE: number; FRP_KEEP_MW: number; FRP_CORROBORATED_MIN_MW: number };
type Internals = {
    findCluster(fire: Fire, all: Fire[]): { corroborated: boolean; clusterSize: number; satellites: string[] };
    selectFires(fires: Fire[], env: Env, now: number): Array<{ fire: Fire; cluster: { corroborated: boolean; clusterSize: number } }>;
    parseKML(kml: string, source: string, bbox: { minLat: number; minLon: number; maxLat: number; maxLon: number }): Fire[];
};

const NOW = Date.parse('2030-06-02T12:00:00Z');
const ENV: Env = { MAX_AGE_HOURS: 24, MIN_CONFIDENCE: 50, FRP_KEEP_MW: 10, FRP_CORROBORATED_MIN_MW: 1 };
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
