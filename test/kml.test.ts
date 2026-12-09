import test from 'node:test';
import assert from 'node:assert';
import fs from 'node:fs';
import { DOMParser } from '@xmldom/xmldom';

// task.ts calls Task.init() at module scope which requires an ETL environment,
// so these must be set before the dynamic import below
process.env.ETL_API = process.env.ETL_API || 'http://localhost:5001';
process.env.ETL_LAYER = process.env.ETL_LAYER || '1';
process.env.ETL_TOKEN = process.env.ETL_TOKEN || 'etl.test-token';

const { default: Task, kmlPlacemarks, mayBeNzFire } = await import('../task.js');

// Placemarks copied from a live NASA VIIRS NOAA-21 file: two NZ centroids, one Australian
// centroid and one footprint polygon
const kml = fs.readFileSync(new URL('./fixtures/viirs-sample.kml', import.meta.url), 'utf8');
type ParseKML = { parseKML(kml: string, source: string, bbox: typeof NZ): Array<{ latitude: number; longitude: number; satellite: string; acq_date: string; frp: number; confidence: number }> };
const NZ = { minLat: -47.3, minLon: 166.3, maxLat: -34.4, maxLon: 178.6 };

test('kmlPlacemarks yields each placemark as its own element', () => {
    const chunks = [...kmlPlacemarks(kml)];
    assert.equal(chunks.length, 4);
    for (const chunk of chunks) {
        assert.ok(chunk.startsWith('<Placemark'));
        assert.ok(chunk.endsWith('</Placemark>'));
        assert.equal(new DOMParser().parseFromString(chunk, 'text/xml').documentElement?.tagName, 'Placemark');
    }
});

test('kmlPlacemarks stops at an unterminated placemark', () => {
    assert.deepEqual([...kmlPlacemarks('<kml><Placemark><name>a</name></Placemark><Placemark><name>b')], ['<Placemark><name>a</name></Placemark>']);
    assert.deepEqual([...kmlPlacemarks('<kml></kml>')], []);
});

test('mayBeNzFire only keeps centroids inside the bounding box', () => {
    const verdicts = [...kmlPlacemarks(kml)].map(chunk => mayBeNzFire(chunk, NZ));
    // NZ centroid, footprint polygon, Australian centroid, NZ centroid
    assert.deepEqual(verdicts, [true, false, false, true]);
});

test('mayBeNzFire keeps a centroid whose coordinates it cannot read, leaving the decision to the full parse', () => {
    assert.equal(mayBeNzFire('<Placemark><name> Fire Detection Centroid </name></Placemark>', NZ), true);
});

test('parseKML returns the same fires as parsing the whole document into a DOM', async () => {
    const task = await Task.init() as unknown as ParseKML;
    const parsed = task.parseKML(kml, 'VIIRS_NOAA21', NZ);

    // Reference: the previous implementation, which built a DOM of every placemark
    const doc = new DOMParser().parseFromString(kml, 'text/xml');
    const expected: Array<[number, number]> = [];
    const placemarks = doc.getElementsByTagName('Placemark');
    for (let i = 0; i < placemarks.length; i++) {
        const name = placemarks[i].getElementsByTagName('name')[0]?.textContent || '';
        if (!name.includes('Fire Detection Centroid')) continue;
        const coordinates = placemarks[i].getElementsByTagName('coordinates')[0]?.textContent?.trim();
        if (!coordinates) continue;
        const [lon, lat] = coordinates.split(',').map(Number);
        if (lon < NZ.minLon || lon > NZ.maxLon || lat < NZ.minLat || lat > NZ.maxLat) continue;
        expected.push([lat, lon]);
    }

    assert.equal(expected.length, 2);
    assert.deepEqual(parsed.map(f => [f.latitude, f.longitude]), expected);
    for (const fire of parsed) {
        assert.equal(fire.satellite, 'VIIRS NOAA-21');
        assert.match(fire.acq_date, /^\d{4}-\d{2}-\d{2}$/);
        assert.ok(fire.frp > 0, 'description fields are still read');
        assert.ok(fire.confidence > 0);
    }
});

test('parseKML includes a fire exactly on the bounding box edge and excludes one just outside', async () => {
    const task = await Task.init() as unknown as ParseKML;
    const [first] = task.parseKML(kml, 'VIIRS_NOAA21', NZ);
    const edge = { minLat: first.latitude, minLon: first.longitude, maxLat: first.latitude, maxLon: first.longitude };
    assert.equal(task.parseKML(kml, 'VIIRS_NOAA21', edge).length, 1);
    assert.equal(task.parseKML(kml, 'VIIRS_NOAA21', { ...edge, maxLat: edge.maxLat - 0.001 }).length, 0);
});

test('parseKML copes with a region file of many placemarks', async () => {
    const task = await Task.init() as unknown as ParseKML;
    const chunk = [...kmlPlacemarks(kml)][2]; // Australian centroid
    const many = '<kml><Document>' + chunk.repeat(20000) + '</Document></kml>';
    const before = process.memoryUsage().rss;
    assert.equal(task.parseKML(many, 'VIIRS_NOAA21', NZ).length, 0);
    assert.ok(process.memoryUsage().rss - before < 150 * 1024 * 1024, 'no DOM is built for placemarks outside the bounding box');
});
