import test from 'node:test';
import assert from 'node:assert';
import { SchemaType, DataFlowType, InvocationType, StaticCapabilities } from '@tak-ps/etl';

// task.ts calls Task.init() at module scope which requires an ETL environment,
// so these must be set before the dynamic import below
process.env.ETL_API = process.env.ETL_API || 'http://localhost:5001';
process.env.ETL_LAYER = process.env.ETL_LAYER || '1';
process.env.ETL_TOKEN = process.env.ETL_TOKEN || 'etl.test-token';

const { default: Task } = await import('../task.js');

type SchemaProps = Record<string, { type?: string; default?: unknown }>;

test('Task static config', () => {
    assert.equal(Task.name, 'etl-firms');
    assert.deepEqual(Task.flow, [DataFlowType.Incoming]);
    assert.deepEqual(Task.invocation, [InvocationType.Schedule]);
});

test('Incoming Input schema', async () => {
    const task = await Task.init();
    const schema = await task.schema(SchemaType.Input, DataFlowType.Incoming);

    assert.equal(schema.type, 'object');
    const props = schema.properties as SchemaProps;
    for (const key of [
        'MAP_KEY',
        'BBOX',
        'MIN_CONFIDENCE',
        'MAX_AGE_HOURS',
        'FRP_KEEP_MW',
        'FRP_CORROBORATED_MIN_MW',
        'LOW_CONFIDENCE_NEIGHBOUR_M',
        'SHOW_FOOTPRINT',
        'FIRE_SEASON_AWARE',
        'FIRE_SEASON_CACHE_HOURS'
    ]) {
        assert.ok(props[key], `Env schema missing property: ${key}`);
    }

    assert.equal(props.BBOX.type, 'string');
    assert.equal(props.BBOX.default, '-47.3,166.3,-34.4,178.6');
    assert.equal(props.MIN_CONFIDENCE.type, 'number');
    assert.equal(props.MIN_CONFIDENCE.default, 50);
    assert.equal(props.MAX_AGE_HOURS.type, 'number');
    assert.equal(props.MAX_AGE_HOURS.default, 24);
    assert.equal(props.FRP_KEEP_MW.type, 'number');
    assert.equal(props.FRP_KEEP_MW.default, 10);
    assert.equal(props.FRP_CORROBORATED_MIN_MW.type, 'number');
    assert.equal(props.FRP_CORROBORATED_MIN_MW.default, 1);
    assert.equal(props.LOW_CONFIDENCE_NEIGHBOUR_M.type, 'number');
    assert.equal(props.LOW_CONFIDENCE_NEIGHBOUR_M.default, 1000);
    assert.equal(props.MIN_FRP, undefined, 'MIN_FRP is replaced by FRP_KEEP_MW and FRP_CORROBORATED_MIN_MW');
    assert.equal(props.SHOW_FOOTPRINT.type, 'boolean');
    assert.equal(props.SHOW_FOOTPRINT.default, false);
    assert.equal(props.FIRE_SEASON_AWARE.type, 'boolean');
    assert.equal(props.FIRE_SEASON_AWARE.default, false);
    assert.equal(props.FIRE_SEASON_CACHE_HOURS.type, 'number');
    assert.equal(props.FIRE_SEASON_CACHE_HOURS.default, 6);
});

test('Incoming Output schema', async () => {
    const task = await Task.init();
    const schema = await task.schema(SchemaType.Output, DataFlowType.Incoming);

    assert.equal(schema.type, 'object');
    const props = schema.properties as SchemaProps;
    for (const key of [
        'satellite',
        'time_since_detection',
        'acq_date',
        'acq_time',
        'acq_datetime',
        'brightness',
        'confidence',
        'brightness_2',
        'frp',
        'daynight',
        'version',
        'latitude',
        'longitude',
        'cluster_size',
        'low_confidence_kept',
        'low_confidence_anchor_m',
        'fire_season'
    ]) {
        assert.ok(props[key], `Output schema missing property: ${key}`);
    }

    assert.equal(props.satellite.type, 'string');
    assert.equal(props.confidence.type, 'number');
    assert.equal(props.frp.type, 'number');
});

test('Outgoing flow is not provided', async () => {
    const task = await Task.init();
    const schema = await task.schema(SchemaType.Input, DataFlowType.Outgoing);

    assert.equal(schema.type, 'object');
    assert.deepEqual(schema.properties, {});
});

test('capabilities.json is valid', async () => {
    const doc = await StaticCapabilities.read(new URL('../capabilities.json', import.meta.url));

    assert.ok(doc, 'capabilities.json failed schema validation');
    assert.ok(doc.permissions?.some((p) => p.resource === 'feature:*' && p.required));
    assert.equal(doc.compute?.memory, 1024);
});

const { HIDDEN_MARKER_PROPERTIES, FOOTPRINT_TYPE, FIRE_ICON, COT_STALE_MS, footprintFeature, detectionFeature, footprintAgeColor, FOOTPRINT_AGE_LEGEND, FOOTPRINT_FILL_OPACITY, FOOTPRINT_STROKE_WIDTH } = await import('../task.js');
const { CoTParser } = await import('@tak-ps/node-cot');

const RING: [number, number][] = [[170, -43], [170.1, -43], [170.1, -43.1], [170, -43.1], [170, -43]];

function footprint(ageHours = 0) {
    const acqTime = new Date('2030-01-01T00:00:00Z');
    return footprintFeature({
        fireId: 'fire-1',
        satellite: 'VIIRS_NOAA21_NRT',
        acqTime,
        now: acqTime.getTime() + ageHours * 3600000,
        pixelSize: 375,
        metadata: { satellite: 'VIIRS_NOAA21_NRT' },
        remarks: 'r',
        ring: RING
    });
}

test('Footprint is a marker type polygon, not a u-d-f drawing', () => {
    const feat = footprint();
    assert.equal(feat.id, 'fire-1_footprint');
    assert.equal(feat.properties.type, FOOTPRINT_TYPE);
    assert.ok(!feat.properties.type.startsWith('u-'));
    assert.equal(feat.properties.icon, undefined, 'a usericon would make ATAK delete the polygon');
    assert.equal(feat.properties['marker-opacity'], 0);
    assert.equal(feat.properties.marti_archive, false);
    assert.equal(feat.properties.stale, 300000, 'stale is 5 minutes, like the detection point');
    assert.deepEqual(feat.properties.metadata, { satellite: 'VIIRS_NOAA21_NRT', pixel_size: 375, parent_id: 'fire-1' });
});

test('Footprint converts to an invisible marker with a polyline', async () => {
    const cot = await CoTParser.from_geojson({
        ...footprint(),
        properties: { ...footprint().properties, stale: '2030-01-02T00:00:00.000Z' }
    } as never);
    const event = cot.raw.event;

    // A u-d-f drawing would never expire in ATAK
    assert.equal(event._attributes.type, 'a-f-X-i');
    assert.equal(event._attributes.stale, '2030-01-02T00:00:00.000Z');
    assert.ok(event.detail.shape?.polyline, 'detail.shape.polyline is set');

    assert.equal(event.detail.usericon, undefined);
    assert.equal(event.detail.marti?._attributes?.archive, false, 'TAK Server does not archive the footprint');
    const argb = Number(event.detail.color?._attributes?.argb);
    assert.ok(Number.isFinite(argb));
    assert.equal((argb >>> 24) & 0xff, 0);
    assert.deepEqual(HIDDEN_MARKER_PROPERTIES['marker-opacity'], 0);
});

function detection() {
    return detectionFeature({
        fireId: 'fire-1',
        callsign: 'FIRMS Detection - FRP: 25',
        acqTime: new Date('2030-01-01T00:00:00Z'),
        latitude: -41,
        longitude: 174,
        metadata: { satellite: 'VIIRS_NOAA21_NRT' },
        remarks: 'r'
    });
}
test('Detection point has the GEMA NZEM fire icon and a 5 minute stale', async () => {
    const feat = detection();
    assert.equal(FIRE_ICON, 'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e:Incidents/INC.35.Fire.png');
    assert.equal(feat.properties.type, 'a-f-X-i');
    assert.equal(feat.properties.icon, FIRE_ICON);
    assert.equal(feat.properties['marker-opacity' as never], undefined, 'the icon must not be hidden');
    assert.equal(COT_STALE_MS, 300000);
    assert.equal(feat.properties.stale, 300000);
    const before = Date.now();
    const cot = await CoTParser.from_geojson(feat as never);
    const event = cot.raw.event;
    assert.equal(
        event.detail.usericon?._attributes?.iconsetpath,
        'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e/Incidents/INC.35.Fire.png'
    );
    const stale = new Date(event._attributes.stale).getTime();
    assert.ok(Math.abs(stale - (before + 300000)) < 5000, 'stale is now + 300 s');
});
test('Footprint converts to a 5 minute stale and has no usericon', async () => {
    const before = Date.now();
    const cot = await CoTParser.from_geojson(footprint() as never);
    const event = cot.raw.event;
    assert.equal(event.detail.usericon, undefined);
    const stale = new Date(event._attributes.stale).getTime();
    assert.ok(Math.abs(stale - (before + 300000)) < 5000, 'stale is now + 300 s');
});

// Signed 32 bit ARGB as written to the CoT strokeColor and fillColor
const argb = (alpha: number, r: number, g: number, b: number) => ((alpha << 24) | (r << 16) | (g << 8) | b);
const LEGEND_BANDS: Array<{ name: string; ageHours: number; hex: string; rgb: [number, number, number] }> = [
    { name: '< 1 h', ageHours: 0.5, hex: '#A80000', rgb: [168, 0, 0] },
    { name: '1 to < 3 h', ageHours: 2, hex: '#EB0000', rgb: [235, 0, 0] },
    { name: '3 to < 6 h', ageHours: 4, hex: '#E66400', rgb: [230, 100, 0] },
    { name: '6 to < 12 h', ageHours: 9, hex: '#FFB400', rgb: [255, 180, 0] },
    { name: '12 to < 24 h', ageHours: 18, hex: '#FFE6AF', rgb: [255, 230, 175] },
    { name: '>= 24 h', ageHours: 30, hex: '#FFFFBE', rgb: [255, 255, 190] }
];
for (const band of LEGEND_BANDS) {
    test(`Footprint age colour, ${band.name}`, async () => {
        assert.equal(footprintAgeColor(band.ageHours), band.hex);
        const feat = footprint(band.ageHours);
        assert.equal(feat.properties.stroke, band.hex);
        assert.equal(feat.properties.fill, band.hex);
        const cot = await CoTParser.from_geojson(feat as never);
        const detail = cot.raw.event.detail;
        const [r, g, b] = band.rgb;
        // Stroke opacity is not set, so node-cot uses alpha 128
        assert.equal(detail.strokeColor?._attributes?.value, argb(128, r, g, b));
        // Fill opacity 0.3 gives alpha 76 (30% of 255, truncated)
        assert.equal(detail.fillColor?._attributes?.value, argb(76, r, g, b));
        assert.equal(detail.shape?.polyline?._attributes?.fillColor, String(argb(76, r, g, b)));
    });
}
test('Footprint age colour changes at the exact boundaries, lower bound inclusive', () => {
    const [lt1, h1to3, h3to6, h6to12, h12to24, ge24] = LEGEND_BANDS.map(b => b.hex);
    assert.equal(footprintAgeColor(0), lt1);
    assert.equal(footprintAgeColor(0.99), lt1);
    assert.equal(footprintAgeColor(1), h1to3);
    assert.equal(footprintAgeColor(2.99), h1to3);
    assert.equal(footprintAgeColor(3), h3to6);
    assert.equal(footprintAgeColor(5.99), h3to6);
    assert.equal(footprintAgeColor(6), h6to12);
    assert.equal(footprintAgeColor(11.99), h6to12);
    assert.equal(footprintAgeColor(12), h12to24);
    assert.equal(footprintAgeColor(23.99), h12to24);
    assert.equal(footprintAgeColor(24), ge24);
    assert.equal(footprint(0.99).properties.stroke, lt1);
    assert.equal(footprint(1).properties.stroke, h1to3);
    assert.equal(footprint(3).properties.stroke, h3to6);
    assert.equal(footprint(6).properties.stroke, h6to12);
    assert.equal(footprint(12).properties.stroke, h12to24);
    assert.equal(footprint(24).properties.stroke, ge24);
});
test('Footprint of a detection acquired in the future counts as under 1 hour', () => {
    assert.equal(footprintAgeColor(-0.5), LEGEND_BANDS[0].hex);
    assert.equal(footprint(-5).properties.stroke, LEGEND_BANDS[0].hex);
});
test('Footprint age legend has six bands in ascending order', () => {
    assert.deepEqual(FOOTPRINT_AGE_LEGEND.map(b => b.maxHours), [1, 3, 6, 12, 24, Infinity]);
});
test('Footprint has a 30% fill opacity and a thinner line than the node-cot default of 3', async () => {
    const feat = footprint(2);
    assert.equal(FOOTPRINT_FILL_OPACITY, 0.3);
    assert.equal(feat.properties['fill-opacity'], 0.3);
    assert.equal(FOOTPRINT_STROKE_WIDTH, 1.5);
    assert.equal(feat.properties['stroke-width'], 1.5);
    assert.equal(feat.properties['stroke-opacity' as never], undefined, 'stroke opacity keeps the node-cot default');
    const cot = await CoTParser.from_geojson(feat as never);
    assert.equal(cot.raw.event.detail.strokeWeight?._attributes?.value, 1.5);
    const fillAlpha = (Number(cot.raw.event.detail.fillColor?._attributes?.value) >>> 24) & 0xff;
    assert.equal(fillAlpha, 76);
});
test('Detection point is not coloured by age', () => {
    const props = detection().properties as Record<string, unknown>;
    for (const key of ['stroke', 'fill', 'fill-opacity', 'stroke-width']) assert.equal(props[key], undefined);
});
