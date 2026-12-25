
import { Type, TSchema } from '@sinclair/typebox';
import { fetch } from '@tak-ps/etl';
import ETL, { Event, SchemaType, handler as internal, local, DataFlowType, InvocationType } from '@tak-ps/etl';
import AdmZip from 'adm-zip';
import { DOMParser } from '@xmldom/xmldom';

const Environment = Type.Object({
    MAP_KEY: Type.Optional(Type.String({
        description: 'NASA FIRMS Map Key — no longer used (CSV sources removed). Kept for backward compatibility.'
    })),
    BBOX: Type.String({
        default: '-47.3,166.3,-34.4,178.6',
        description: 'Bounding box coordinates (minLat,minLon,maxLat,maxLon)'
    }),
    MIN_CONFIDENCE: Type.Number({
        default: 50,
        description: 'Minimum confidence percentage (0-100) for fire detections'
    }),
    MAX_AGE_HOURS: Type.Number({
        default: 24,
        description: 'Maximum age (in hours, from the acquisition time) of a fire detection to keep. The NASA FIRMS feeds only hold the last 24 hours, so a larger value has no effect'
    }),
    FRP_KEEP_MW: Type.Number({
        default: 10,
        description: 'Fire radiative power (MW) at or above which a detection is kept without corroboration'
    }),
    FRP_CORROBORATED_MIN_MW: Type.Number({
        default: 1,
        description: 'Minimum fire radiative power (MW) for a detection that a different satellite pass corroborates. Must not be higher than FRP_KEEP_MW'
    }),
    LOW_CONFIDENCE_NEIGHBOUR_M: Type.Number({
        default: 1000,
        minimum: 0,
        description: 'Distance (in metres) within which a detection below MIN_CONFIDENCE is kept when an accepted detection (one that passes the confidence, age and FRP rules on its own) lies near it, at any time in the MAX_AGE_HOURS window. It still needs an FRP of at least FRP_CORROBORATED_MIN_MW. A kept low-confidence detection is not itself such a neighbour. 0 turns the rule off'
    }),
    SHOW_FOOTPRINT: Type.Boolean({
        default: false,
        description: 'Show fire pixel footprint as a square (375m for VIIRS, 1km for MODIS)'
    }),
    AGGREGATE_ICONS: Type.Boolean({
        default: true,
        description: 'Publish one fire icon per cluster of pixels of the same satellite pass instead of one icon per pixel, and only where no newer pass has a detection within AGGREGATE_RADIUS_M. The footprint polygons are not aggregated and keep the per-pixel FRP and confidence. Only takes effect when SHOW_FOOTPRINT is on: without footprints the per-pixel icons are kept, as they would otherwise be the only place the per-pixel detail is shown. false publishes one icon per pixel'
    }),
    AGGREGATE_RADIUS_M: Type.Number({
        default: 750,
        minimum: 0,
        description: 'Distance (in metres) within which pixel centres of one satellite pass are grouped into one icon (single-link), and within which a newer pass hides the icon of an older one. Only used when AGGREGATE_ICONS and SHOW_FOOTPRINT are on. 0 publishes one icon per pixel'
    }),
    FIRE_SEASON_AWARE: Type.Boolean({
        default: false,
        description: 'Enable FENZ fire season lookups to annotate detections. Uses public ArcGIS APIs (no key required).'
    }),
    FIRE_SEASON_CACHE_HOURS: Type.Number({
        default: 6,
        description: 'How long (in hours) to cache FENZ fire season results across invocations. Cached results are stored in ephemeral state and reused on cold starts to reduce API load.'
    })
});

export interface ClusterResult {
    /** At least one other satellite pass saw a detection within 500m/2h */
    corroborated: boolean;
    /** Number of distinct satellite passes within 500m/2h, including the detection's own pass */
    clusterSize: number;
    satellites: string[];
}

interface FireSeasonResult {
    season: string;
    zone: string;
    district: string;
    onDocLand: boolean;
    section52FireLandMgmt: boolean | null;
}

// Persisted across Lambda invocations. Successful fire season lookups are cached for
// FIRE_SEASON_CACHE_HOURS (configurable, default 6 hours) to avoid hammering the FENZ
// ArcGIS APIs on every 20-second run.
const EphemeralSchema = Type.Object({
    fireSeasonCache: Type.Optional(Type.Record(Type.String(), Type.Object({
        season: Type.String(),
        zone: Type.String(),
        district: Type.String(),
        onDocLand: Type.Boolean(),
        section52FireLandMgmt: Type.Union([Type.Boolean(), Type.Null()]),
        cachedAt: Type.String()
    })))
});

const FireDetectionSchema = Type.Object({
    satellite: Type.String({ description: 'Satellite name (MODIS, VIIRS NOAA-20, VIIRS NOAA-21)' }),
    time_since_detection: Type.String({ description: 'Time since detection in hours (< 1, 1-3, 3-6, 6-12, 12-24)' }),
    acq_date: Type.String({ description: 'Acquisition date (YYYY-MM-DD)' }),
    acq_time: Type.String({ description: 'Acquisition time (HHMM)' }),
    acq_datetime: Type.String({ description: 'Acquisition datetime (ISO 8601)' }),
    brightness: Type.Number({ description: 'Brightness temperature (Kelvin)' }),
    confidence: Type.Number({ description: 'Confidence percentage (0-100)' }),
    brightness_2: Type.Number({ description: 'Secondary brightness temperature (Kelvin)' }),
    frp: Type.Number({ description: 'Fire Radiative Power (MW). On an aggregated icon the highest value of its pixels' }),
    daynight: Type.String({ description: 'Day or Night detection (D/N)' }),
    version: Type.String({ description: 'Data version' }),
    latitude: Type.Number({ description: 'Latitude' }),
    longitude: Type.Number({ description: 'Longitude' }),
    cluster_size: Type.Optional(Type.Number({ description: 'Number of distinct satellite passes with a detection within 500m/2h (including the detection itself). On an aggregated icon the highest value of its pixels' })),
    pixel_count: Type.Optional(Type.Number({ description: 'Number of kept pixels an aggregated icon stands for (only on aggregated icons, see AGGREGATE_ICONS)' })),
    frp_max: Type.Optional(Type.Number({ description: 'Highest FRP (MW) of the pixels of an aggregated icon, the same value as frp (only on aggregated icons)' })),
    frp_sum: Type.Optional(Type.Number({ description: 'Plain sum of the FRP (MW) of the kept pixels of an aggregated icon (only on aggregated icons)' })),
    low_confidence_pixels: Type.Optional(Type.Number({ description: 'Number of the pixels of an aggregated icon that are below MIN_CONFIDENCE and were kept by LOW_CONFIDENCE_NEIGHBOUR_M (only on aggregated icons)' })),
    low_confidence_kept: Type.Optional(Type.Boolean({ description: 'True when the detection is below MIN_CONFIDENCE and was kept only because an accepted detection lies within LOW_CONFIDENCE_NEIGHBOUR_M' })),
    low_confidence_anchor_m: Type.Optional(Type.Number({ description: 'Distance (m, rounded) to the nearest accepted detection that let a low-confidence detection through (only set with low_confidence_kept)' })),
    fire_season: Type.Optional(Type.String({ description: 'FENZ fire season status (Open, Restricted, Prohibited) (when FIRE_SEASON_AWARE is enabled)' }))
});

export interface FireData {
    latitude: number;
    longitude: number;
    brightness: number;
    scan: number;
    track: number;
    acq_date: string;
    acq_time: string;
    acq_datetime: string;
    satellite: string;
    confidence: number;
    version: string;
    brightness_2: number;
    frp: number;
    daynight: string;
}

/** A detection that passed the filters. `lowConfidenceAnchorM` is only set for one kept by the low-confidence neighbour rule */
export interface SelectedFire {
    fire: FireData;
    cluster: ClusterResult;
    /** Distance (m) to the nearest accepted detection that let this low-confidence detection through */
    lowConfidenceAnchorM?: number;
}
export interface FrpThresholds {
    /** A detection with at least this FRP (MW) is kept without corroboration */
    FRP_KEEP_MW: number;
    /** A detection with at least this FRP (MW) is kept when a different satellite pass corroborates it */
    FRP_CORROBORATED_MIN_MW: number;
}
/**
 * Detections of one satellite whose acquisition times are chained by gaps of at most this many
 * minutes belong to the same pass. One pass over NZ takes a few minutes, and the same satellite's
 * next overpass is about 100 minutes later
 */
export const PASS_GAP_MINUTES = 15;

/** Acquisition time of a detection, in epoch milliseconds */
export function acquisitionTime(fire: { acq_date: string; acq_time: string }): number {
    const hhmm = String(fire.acq_time).padStart(4, '0');
    return new Date(`${fire.acq_date}T${hhmm.slice(0, 2)}:${hhmm.slice(2)}:00Z`).getTime();
}

/** Whether a detection was acquired no more than `maxAgeHours` before `now` */
export function isWithinMaxAge(fire: { acq_date: string; acq_time: string }, maxAgeHours: number, now: number = Date.now()): boolean {
    return now - acquisitionTime(fire) <= maxAgeHours * 3600000;
}

/**
 * Throws when the corroborated minimum is higher than the keep threshold: a detection could then
 * be dropped at an FRP where an uncorroborated one is kept, so the corroboration would do nothing
 */
export function assertFrpThresholds(env: FrpThresholds): void {
    if (env.FRP_CORROBORATED_MIN_MW > env.FRP_KEEP_MW) {
        throw new Error(`Invalid settings: FRP_CORROBORATED_MIN_MW (${env.FRP_CORROBORATED_MIN_MW}) must not be higher than FRP_KEEP_MW (${env.FRP_KEEP_MW})`);
    }
}
/**
 * FRP rule: keep a detection with an FRP of at least FRP_KEEP_MW, or one with an FRP of at
 * least FRP_CORROBORATED_MIN_MW that a different satellite pass corroborates
 */
export function keepDetection(frp: number, corroborated: boolean, thresholds: FrpThresholds): boolean {
    return frp >= thresholds.FRP_KEEP_MW || (corroborated && frp >= thresholds.FRP_CORROBORATED_MIN_MW);
}

/**
 * Remark and metadata that mark a detection kept by the low-confidence neighbour rule, given the
 * distance (m) to the nearest accepted detection
 */
export function lowConfidenceMarker(anchorM: number): { remark: string; metadata: { low_confidence_kept: true; low_confidence_anchor_m: number } } {
    const distance = Math.round(anchorM);
    return {
        remark: `Low confidence, kept because an accepted detection is within ${distance} m`,
        metadata: { low_confidence_kept: true, low_confidence_anchor_m: distance }
    };
}
/** Icon of the detection point: `<iconset uid>:<path>`, the GEMA NZEM Symbology Set fire icon */
export const FIRE_ICON = 'bb4df0a6-ca8d-4ba8-bb9e-3deb97ff015e:Incidents/INC.35.Fire.png';
/**
 * CoT stale offset in milliseconds (5 minutes). @tak-ps/node-cot reads a numeric `stale` as an
 * offset from now and falls back to 20 seconds when it is unset. A `stale` set in the layer's
 * CloudTAK Field Mappings or Styles (in seconds) replaces this value
 */
export const COT_STALE_MS = 300 * 1000;
/**
 * Properties that make a polygon marker invisible in ATAK.
 *
 * CloudTAK (node-cot >= 14.58.0) turns a Polygon with a marker `type` into a
 * marker CoT with a `<shape><polyline>`. ATAK removes the polygon together
 * with that marker once `stale` passes, unlike a `u-d-f` drawing, which never
 * expires. The marker has no icon, so ATAK would draw an unknown-type "?" on
 * it: alpha 0 (`<color argb>`) hides that.
 *
 * Do NOT give the polygon an `icon`: a valid `usericon` makes ATAK move the
 * marker to another map group, which deletes the polygon it owns. The icon
 * stays on the separate detection point at the footprint's centre.
 */
export const HIDDEN_MARKER_PROPERTIES = {
    'marker-color': '#808080',
    'marker-opacity': 0
} as const;

/** Same marker type as the detection point, not a `u-*` drawing type */
export const FOOTPRINT_TYPE = 'a-f-X-i';
/**
 * Footprint colour by detection age, from the CloudTAK "HOURS" legend. A band applies to an age
 * below `maxHours` (upper bound exclusive, lower bound inclusive); the last band has no upper bound
 */
export const FOOTPRINT_AGE_LEGEND: ReadonlyArray<{ maxHours: number; color: string }> = [
    { maxHours: 1, color: '#A80000' },        // < 1 h: rgb(168, 0, 0)
    { maxHours: 3, color: '#EB0000' },        // 1 to < 3 h: rgb(235, 0, 0)
    { maxHours: 6, color: '#E66400' },        // 3 to < 6 h: rgb(230, 100, 0)
    { maxHours: 12, color: '#FFB400' },       // 6 to < 12 h: rgb(255, 180, 0)
    { maxHours: 24, color: '#FFE6AF' },       // 12 to < 24 h: rgb(255, 230, 175)
    { maxHours: Infinity, color: '#FFFFBE' }  // >= 24 h: rgb(255, 255, 190)
];
/** Hex colour of a footprint for a detection of the given age in hours. A negative age (acquisition time in the future) counts as under 1 hour */
export function footprintAgeColor(ageHours: number): string {
    return FOOTPRINT_AGE_LEGEND.find(band => ageHours < band.maxHours)!.color;
}
/** Footprint fill opacity (30%) */
export const FOOTPRINT_FILL_OPACITY = 0.3;
/**
 * Footprint line width, in the unit of the CoT `strokeWeight`. Before it was not set, so
 * @tak-ps/node-cot used its default of 3
 */
export const FOOTPRINT_STROKE_WIDTH = 1.5;

/**
 * The satellite pixel footprint of a detection. It has the same `stale` as the
 * detection point, so the footprint and the point expire together. Its line and fill are
 * coloured by the age of the detection at `now` (epoch milliseconds, captured once per run),
 * see `FOOTPRINT_AGE_LEGEND`
 */
export function footprintFeature(opts: {
    fireId: string;
    satellite: string;
    acqTime: Date;
    now: number;
    pixelSize: number;
    metadata: Record<string, unknown>;
    remarks: string;
    ring: [number, number][];
    /** UID of the detection point this footprint belongs to (metadata.parent_id). Defaults to `fireId`, the per-pixel point; an aggregated icon passes its own UID */
    parentId?: string;
}) {
    const { fireId, satellite, acqTime, now, pixelSize, metadata, remarks, ring, parentId = fireId } = opts;
    const color = footprintAgeColor((now - acqTime.getTime()) / 3600000);
    return {
        id: `${fireId}_footprint`,
        type: 'Feature' as const,
        properties: {
            // Emitted as <marti archive="false"> so TAK Server does not archive these
            // detections, which are re-submitted on every run
            marti_archive: false,
            callsign: `FIRMS Footprint - ${satellite}`,
            type: FOOTPRINT_TYPE,
            ...HIDDEN_MARKER_PROPERTIES,
            // Polygon style, read by @tak-ps/node-cot as strokeColor, fillColor and strokeWeight.
            // stroke-opacity is not set, so node-cot uses its default of 128/255 (about 50%)
            stroke: color,
            fill: color,
            'fill-opacity': FOOTPRINT_FILL_OPACITY,
            'stroke-width': FOOTPRINT_STROKE_WIDTH,
            time: acqTime.toISOString(),
            start: acqTime.toISOString(),
            stale: COT_STALE_MS,
            metadata: { ...metadata, pixel_size: pixelSize, parent_id: parentId },
            remarks,
            archived: false
        },
        geometry: {
            type: 'Polygon' as const,
            coordinates: [ring]
        }
    };
}

/**
 * The detection point. Unlike the footprint it carries the fire `icon`, which makes
 * node-cot emit a `<usericon>`
 */
export function detectionFeature(opts: {
    fireId: string;
    callsign: string;
    acqTime: Date;
    latitude: number;
    longitude: number;
    metadata: Record<string, unknown>;
    remarks: string;
}) {
    const { fireId, callsign, acqTime, latitude, longitude, metadata, remarks } = opts;
    return {
        id: fireId,
        type: 'Feature' as const,
        properties: {
            // Emitted as <marti archive="false"> so TAK Server does not archive these
            // detections, which are re-submitted on every run
            marti_archive: false,
            callsign,
            type: 'a-f-X-i',
            time: acqTime.toISOString(),
            start: acqTime.toISOString(),
            stale: COT_STALE_MS,
            icon: FIRE_ICON,
            metadata,
            remarks,
            archived: false
        },
        geometry: {
            type: 'Point' as const,
            coordinates: [longitude, latitude] as [number, number]
        }
    };
}
/** Metres per degree of latitude, as used for clustering and the footprint polygons */
export const METERS_PER_DEGREE = 111320;

/** Distance in metres between two detections, an equirectangular approximation as used for clustering */
export function distanceM(a: { latitude: number; longitude: number }, b: { latitude: number; longitude: number }): number {
    const dLat = (a.latitude - b.latitude) * METERS_PER_DEGREE;
    const dLon = (a.longitude - b.longitude) * METERS_PER_DEGREE * Math.cos(a.latitude * Math.PI / 180);
    return Math.sqrt(dLat * dLat + dLon * dLon);
}

/** UID of the per-pixel detection point (and, with `_footprint`, of the footprint polygon) */
export function pixelFireId(fire: FireData): string {
    return `${fire.satellite}_${fire.acq_date}_${String(fire.acq_time).padStart(4, '0')}_${fire.latitude.toFixed(3)}_${fire.longitude.toFixed(3)}`;
}

/** Side length in metres of the pixel footprint: 375 m for VIIRS, 1 km for MODIS */
export function pixelSizeM(fire: FireData): number {
    return fire.satellite.includes('VIIRS') ? 375 : 1000;
}

/** `acq_datetime` of a detection: its acquisition time as `YYYY-MM-DDTHH:MM:00Z` */
export function acqDateTimeUtc(fire: { acq_date: string; acq_time: string }): string {
    const hhmm = String(fire.acq_time).padStart(4, '0');
    return `${fire.acq_date}T${hhmm.slice(0, 2)}:${hhmm.slice(2, 4)}:00Z`;
}

/** The `time_since_detection` category for a detection of the given age in hours */
export function timeSinceCategory(hoursSince: number): string {
    return hoursSince < 1 ? '< 1' : hoursSince < 3 ? '1-3' : hoursSince < 6 ? '3-6' : hoursSince < 12 ? '6-12' : '12-24';
}

/**
 * One aggregated fire icon: the kept pixels of one satellite pass that lie within the aggregation
 * radius of each other (single link)
 */
export interface PixelCluster {
    /** `cluster_` + the fireId of the strongest pixel (see `clusterPixels`) */
    id: string;
    satellite: string;
    /** Satellite and chain start time of the pass */
    pass: string;
    /** Sorted by latitude, then longitude */
    pixels: SelectedFire[];
    /** The pixel with the highest FRP (ties: lowest latitude, then lowest longitude) */
    anchor: SelectedFire;
    /** The pixel of the latest granule (ties: lowest latitude, then lowest longitude) */
    latest: SelectedFire;
    /** Acquisition time (epoch ms) of the first and the latest granule of the cluster */
    firstTime: number;
    lastTime: number;
    /** Where the icon goes */
    position: { latitude: number; longitude: number };
    /** True when the centroid was outside the cluster's own footprints and the icon sits on a pixel centre */
    snapped: boolean;
    frpMax: number;
    /** Plain sum of the FRP of the kept pixels, rounded to 2 decimals */
    frpSum: number;
    /** Number of pixels kept by the low-confidence neighbour rule */
    lowConfidence: number;
}

/**
 * Grid of cells one radius wide. A pair of points no further apart than `radiusM` (as
 * `distanceM` measures it) is always in the same or in adjacent cells, so `near` only has to
 * look at 9 cells instead of every point. The longitude cell is as wide in degrees as the
 * radius is at the highest latitude in the input, so it is never narrower than the radius
 */
function spatialGrid(points: Array<{ latitude: number; longitude: number }>, radiusM: number) {
    const cellLat = radiusM / METERS_PER_DEGREE;
    const maxAbsLat = points.reduce((max, p) => Math.max(max, Math.abs(p.latitude)), 0);
    const cellLon = cellLat / Math.max(Math.cos(maxAbsLat * Math.PI / 180), 0.01);
    const row = (p: { latitude: number }) => Math.floor(p.latitude / cellLat);
    const col = (p: { longitude: number }) => Math.floor(p.longitude / cellLon);
    const cells = new Map<string, number[]>();
    points.forEach((p, i) => {
        const key = `${row(p)}_${col(p)}`;
        const cell = cells.get(key);
        if (cell) cell.push(i);
        else cells.set(key, [i]);
    });
    return {
        /** Calls `visit` for every other point in the cells around point `i` */
        near(i: number, visit: (j: number) => void): void {
            const r = row(points[i]);
            const c = col(points[i]);
            for (let dr = -1; dr <= 1; dr++) {
                for (let dc = -1; dc <= 1; dc++) {
                    const cell = cells.get(`${r + dr}_${c + dc}`);
                    if (!cell) continue;
                    for (const j of cell) if (j !== i) visit(j);
                }
            }
        }
    };
}

/**
 * The pass of each detection: one satellite's acquisition times, chained by gaps of at most
 * PASS_GAP_MINUTES (the notion `findCluster` uses), form one pass. The key is the satellite and
 * the first acquisition time of the chain
 */
function passKeys(selected: SelectedFire[]): string[] {
    const times = selected.map(s => acquisitionTime(s.fire));
    const bySatellite = new Map<string, number[]>();
    selected.forEach((s, i) => {
        const list = bySatellite.get(s.fire.satellite);
        if (list) list.push(times[i]);
        else bySatellite.set(s.fire.satellite, [times[i]]);
    });
    const chainStart = new Map<string, Map<number, number>>();
    for (const [satellite, list] of bySatellite) {
        const starts = new Map<number, number>();
        let start = 0;
        let last = 0;
        for (const time of Array.from(new Set(list)).sort((a, b) => a - b)) {
            if (starts.size === 0 || time - last > PASS_GAP_MINUTES * 60000) start = time;
            starts.set(time, start);
            last = time;
        }
        chainStart.set(satellite, starts);
    }
    return selected.map((s, i) => `${s.fire.satellite}|${new Date(chainStart.get(s.fire.satellite)!.get(times[i])!).toISOString().slice(0, 16)}`);
}

/**
 * Groups the kept pixels into the clusters that get one icon each (AGGREGATE_ICONS):
 *
 * - Grouping: pixels of the same satellite and the same pass (see `passKeys`) whose centres are
 *   within `radiusM` of each other, single link (a chain of pixels each within `radiusM` of the
 *   next is one cluster). A bucket grid finds the neighbours, so it scales to the ~14,000
 *   detections of an extreme feed. A radius of 0 or less makes every pixel its own cluster.
 * - Placement: the centroid (mean latitude and longitude) of the pixel centres. When it is not
 *   inside the footprint polygon of one of the cluster's own pixels, the icon moves to the
 *   centre of the cluster's pixel nearest to the centroid.
 * - UID: `cluster_` + the fireId of the strongest pixel (highest FRP; ties: lowest latitude, then
 *   lowest longitude). It does not change when a weaker pixel joins or leaves, nor when the
 *   second granule of the pass arrives.
 *
 * The order of the result follows the first pixel of each cluster in `selected`
 */
export function clusterPixels(selected: SelectedFire[], radiusM: number): PixelCluster[] {
    const pass = passKeys(selected);
    const parent = selected.map((_, i) => i);
    const find = (i: number): number => {
        while (parent[i] !== i) {
            parent[i] = parent[parent[i]];
            i = parent[i];
        }
        return i;
    };
    if (radiusM > 0) {
        const fires = selected.map(s => s.fire);
        const grid = spatialGrid(fires, radiusM);
        fires.forEach((fire, i) => {
            grid.near(i, j => {
                if (j > i && pass[j] === pass[i] && distanceM(fire, fires[j]) <= radiusM) {
                    parent[find(i)] = find(j);
                }
            });
        });
    }
    const groups = new Map<number, number[]>();
    selected.forEach((_, i) => {
        const root = find(i);
        const group = groups.get(root);
        if (group) group.push(i);
        else groups.set(root, [i]);
    });

    return Array.from(groups.values()).map(indexes => {
        const pixels = indexes.map(i => selected[i]).sort((a, b) => a.fire.latitude - b.fire.latitude || a.fire.longitude - b.fire.longitude);
        const times = pixels.map(p => acquisitionTime(p.fire));
        const anchor = pixels.reduce((best, p) => p.fire.frp > best.fire.frp ? p : best);
        const lastTime = Math.max(...times);
        const centroid = {
            latitude: pixels.reduce((sum, p) => sum + p.fire.latitude, 0) / pixels.length,
            longitude: pixels.reduce((sum, p) => sum + p.fire.longitude, 0) / pixels.length
        };
        // Inside a footprint polygon: the same half sizes as createFootprintPolygon
        const insideOwn = pixels.some(({ fire }) => {
            const halfLat = pixelSizeM(fire) / 2 / METERS_PER_DEGREE;
            const halfLon = halfLat / Math.cos(fire.latitude * Math.PI / 180);
            return Math.abs(centroid.latitude - fire.latitude) <= halfLat && Math.abs(centroid.longitude - fire.longitude) <= halfLon;
        });
        let position = centroid;
        if (!insideOwn) {
            const nearest = pixels.reduce((best, p) => distanceM(centroid, p.fire) < distanceM(centroid, best.fire) ? p : best);
            position = { latitude: nearest.fire.latitude, longitude: nearest.fire.longitude };
        }
        return {
            id: `cluster_${pixelFireId(anchor.fire)}`,
            satellite: pixels[0].fire.satellite,
            pass: pass[indexes[0]],
            pixels,
            anchor,
            latest: pixels[times.indexOf(lastTime)],
            firstTime: Math.min(...times),
            lastTime,
            position,
            snapped: !insideOwn,
            frpMax: anchor.fire.frp,
            frpSum: Number(pixels.reduce((sum, p) => sum + p.fire.frp, 0).toFixed(2)),
            lowConfidence: pixels.filter(p => p.lowConfidenceAnchorM !== undefined).length
        };
    });
}

/**
 * Newest pass only: drops a cluster when a cluster with a later acquisition time (`lastTime`, of
 * any satellite) has a pixel within `radiusM` of one of its pixels. The newer pass already marks
 * the fire, so the older icons would stack on it. A superseded cluster keeps its footprint
 * polygons, only its icon goes. A newer cluster that is itself superseded still hides the older
 * ones. A radius of 0 or less hides nothing
 */
export function newestPassOnly(clusters: PixelCluster[], radiusM: number): PixelCluster[] {
    if (radiusM <= 0) return clusters;
    const pixels: Array<{ latitude: number; longitude: number; cluster: number }> = [];
    clusters.forEach((cluster, index) => {
        for (const p of cluster.pixels) pixels.push({ latitude: p.fire.latitude, longitude: p.fire.longitude, cluster: index });
    });
    const grid = spatialGrid(pixels, radiusM);
    const superseded = new Set<number>();
    pixels.forEach((pixel, i) => {
        if (superseded.has(pixel.cluster)) return;
        grid.near(i, j => {
            const other = pixels[j];
            if (clusters[other.cluster].lastTime > clusters[pixel.cluster].lastTime && distanceM(other, pixel) <= radiusM) {
                superseded.add(pixel.cluster);
            }
        });
    });
    return clusters.filter((_, index) => !superseded.has(index));
}

/** A number as text with at most one decimal and no trailing zero */
const oneDecimal = (value: number): number => Number(value.toFixed(1));

/**
 * The icon of a cluster, built with `detectionFeature()` (same marker type, fire icon, stale and
 * archive flags as a per-pixel point). The callsign keeps the `FIRMS Detection` prefix of the
 * per-pixel points. The metadata keeps the keys of a per-pixel point: the acquisition keys and
 * `time_since_detection` are those of the latest granule, `frp` is the cluster maximum, and the
 * remaining detection keys (brightness, confidence, daynight, version) are those of the
 * strongest pixel. `cluster_size` is the highest number of corroborating passes of its pixels
 * and `pixel_count`, `frp_max`, `frp_sum` and `low_confidence_pixels` are new. `extra` adds
 * remark lines and metadata (the fire season lookup)
 */
export function clusterIconFeature(cluster: PixelCluster, now: number, extra: { remarks?: string[]; metadata?: Record<string, unknown> } = {}) {
    const latest = cluster.latest.fire;
    const anchor = cluster.anchor.fire;
    const acqTime = new Date(cluster.lastTime);
    const firstTime = new Date(cluster.firstTime);
    const age = timeSinceCategory((now - cluster.lastTime) / 3600000);
    const satellite = cluster.satellite.replace('VIIRS ', '');
    const utc = (date: Date) => date.toISOString().replace('T', ' ').replace('Z', '');
    const count = cluster.pixels.length;

    const callsign = `FIRMS Detection - ${count} px, max FRP ${oneDecimal(cluster.frpMax)} MW, total ${oneDecimal(cluster.frpSum)} MW, ${satellite} ${acqTime.toISOString().slice(11, 16)}Z [${age} h]`;
    const remarkLines = [
        `Satellite: ${cluster.satellite}`,
        `Time since detection: ${age} hours`,
        `Acquisition (UTC): ${utc(acqTime)}`,
        `Acquisition (NZT): ${acqTime.toLocaleString('en-NZ', { timeZone: 'Pacific/Auckland' })}`
    ];
    if (cluster.firstTime !== cluster.lastTime) remarkLines.push(`First granule of the pass (UTC): ${utc(firstTime)}`);
    remarkLines.push(
        `Pixels: ${count}${cluster.lowConfidence > 0 ? ` (${cluster.lowConfidence} low confidence)` : ''}`,
        `Max FRP: ${oneDecimal(cluster.frpMax)} MW`,
        `Total FRP: ${oneDecimal(cluster.frpSum)} MW (plain sum of the kept pixel values)`,
        ...(extra.remarks ?? [])
    );

    return detectionFeature({
        fireId: cluster.id,
        callsign,
        acqTime,
        latitude: cluster.position.latitude,
        longitude: cluster.position.longitude,
        metadata: {
            satellite: cluster.satellite,
            time_since_detection: age,
            acq_date: latest.acq_date,
            acq_time: latest.acq_time,
            acq_datetime: acqDateTimeUtc(latest),
            brightness: anchor.brightness,
            confidence: anchor.confidence,
            brightness_2: anchor.brightness_2 || anchor.brightness,
            frp: cluster.frpMax,
            daynight: anchor.daynight,
            version: anchor.version,
            cluster_size: Math.max(...cluster.pixels.map(p => p.cluster.clusterSize)),
            pixel_count: count,
            frp_max: cluster.frpMax,
            frp_sum: cluster.frpSum,
            low_confidence_pixels: cluster.lowConfidence,
            ...(extra.metadata ?? {})
        },
        remarks: remarkLines.join('\n')
    });
}

// The task publishes a single unnamed Output schema, which @tak-ps/etl exposes under this id.
// A submission that names it is styled by the layer's CloudTAK Field Mappings for it; one that
// does not is posted to the legacy /cot endpoint, which only applies the layer's legacy Styles
export const OUTPUT_SCHEMA_ID = 'default';

type Bbox = { minLat: number; minLon: number; maxLat: number; maxLon: number };

/**
 * The `<Placemark>...</Placemark>` elements of a KML document, one at a time, without parsing the
 * document. Parsing the region-wide NASA files into a DOM needs far more memory than a Lambda
 * sized for this task has (the NOAA-20 file is 14 MB and needs about 350 MB)
 */
export function* kmlPlacemarks(kml: string): Generator<string> {
    const open = /<Placemark[\s>]/g;
    let match: RegExpExecArray | null;
    while ((match = open.exec(kml)) !== null) {
        const end = kml.indexOf('</Placemark>', match.index);
        if (end === -1) return;
        const stop = end + '</Placemark>'.length;
        yield kml.slice(match.index, stop);
        open.lastIndex = stop;
    }
}

/**
 * Cheap text test for whether a placemark can be a fire centroid inside the bounding box. It only
 * rejects what the full parse would reject (a name without the centroid label, or coordinates
 * outside the box), so the parsed result is the same as parsing every placemark
 */
export function mayBeNzFire(placemark: string, bbox: Bbox): boolean {
    if (!placemark.includes('Fire Detection Centroid')) return false;
    const coordinates = /<coordinates>([^<]*)<\/coordinates>/.exec(placemark);
    if (!coordinates) return true;
    const [lon, lat] = coordinates[1].trim().split(',').map(Number);
    return !(lon < bbox.minLon || lon > bbox.maxLon || lat < bbox.minLat || lat > bbox.maxLat);
}

export default class Task extends ETL {
    static name = 'etl-firms';
    static flow = [ DataFlowType.Incoming ];
    static invocation = [ InvocationType.Schedule ];

    private static readonly METERS_PER_DEGREE = METERS_PER_DEGREE;
    private static readonly CLUSTER_RADIUS_M = 500;
    private static readonly CLUSTER_TIME_HOURS = 2;

    // In-memory cache for the current container lifetime.
    // Pre-populated from ephemeral at the start of each control() run when FIRE_SEASON_AWARE is set.
    private fireSeasonCache = new Map<string, FireSeasonResult | null>();
    private fireSeasonCacheTime = new Map<string, number>(); // epoch ms when each entry was fetched

    private createFootprintPolygon(lat: number, lon: number, pixelSize: number): [number, number][] {
        const halfSize = (pixelSize / 2) / Task.METERS_PER_DEGREE;
        const halfSizeLon = halfSize / Math.cos(lat * Math.PI / 180);

        return [
            [lon - halfSizeLon, lat - halfSize],
            [lon + halfSizeLon, lat - halfSize],
            [lon + halfSizeLon, lat + halfSize],
            [lon - halfSizeLon, lat + halfSize],
            [lon - halfSizeLon, lat - halfSize]
        ];
    }

    private async queryFireSeason(lon: number, lat: number): Promise<FireSeasonResult | null> {
        const key = `${lon.toFixed(1)}_${lat.toFixed(1)}`;
        if (this.fireSeasonCache.has(key)) return this.fireSeasonCache.get(key)!;

        try {
            const baseParams = `f=json&geometry=${lon},${lat}&geometryType=esriGeometryPoint&inSR=4326&spatialRel=esriSpatialRelIntersects&returnGeometry=false`;

            const [seasonResult, docResult, s52Result] = await Promise.all([
                fetch(`https://utility.arcgis.com/usrsvcs/servers/b381ba9bdd4046c2b71a6b1a1e39da78/rest/services/FENZ/MapServer/27/query?${baseParams}&outFields=Name,SEASON,Region,District,Zone_`)
                    .then(async r => ({ ok: r.ok, status: r.status, data: r.ok ? await r.json() as { features?: Array<{ attributes?: Record<string, unknown> }> } : null })),
                fetch(`https://utility.arcgis.com/usrsvcs/servers/e6865ced067f4234b047732b4d38a711/rest/services/FENZ_PCL/FeatureServer/0/query?${baseParams}&outFields=OBJECTID`)
                    .then(async r => ({ ok: r.ok, data: r.ok ? await r.json() as { features?: unknown[] } : null })),
                fetch(`https://services1.arcgis.com/dcVyucRsXCQAi3GL/arcgis/rest/services/Section_52_Localities_v2_view/FeatureServer/0/query?${baseParams}&outFields=Fire_Land_Management`)
                    .then(async r => ({ ok: r.ok, data: r.ok ? await r.json() as { features?: Array<{ attributes?: { Fire_Land_Management?: number } }> } : null }))
            ]);

            if (!seasonResult.ok) {
                console.warn(`FENZ fire season API returned ${seasonResult.status}`);
                this.fireSeasonCache.set(key, null);
                return null;
            }

            const seasonAttr = seasonResult.data?.features?.[0]?.attributes;
            if (!seasonAttr) {
                this.fireSeasonCache.set(key, null);
                return null;
            }

            let season = String(seasonAttr.SEASON || 'Unknown');
            if (season === 'Defence' || season === 'Prohibition in open air') season = 'Prohibited';

            const onDocLand = docResult.ok && (docResult.data?.features?.length || 0) > 0;
            if (onDocLand && season === 'Open') season = 'Restricted';

            let section52FireLandMgmt: boolean | null = null;
            if (s52Result.ok) {
                const s52Attr = s52Result.data?.features?.[0]?.attributes;
                if (s52Attr && s52Attr.Fire_Land_Management !== undefined) {
                    section52FireLandMgmt = s52Attr.Fire_Land_Management === 1;
                }
            }

            const result: FireSeasonResult = {
                season,
                zone: String(seasonAttr.Zone_ || ''),
                district: String(seasonAttr.District || ''),
                onDocLand,
                section52FireLandMgmt
            };
            this.fireSeasonCache.set(key, result);
            this.fireSeasonCacheTime.set(key, Date.now());
            return result;
        } catch (err) {
            console.warn('FENZ fire season query failed:', err);
            this.fireSeasonCache.set(key, null);
            return null;
        }
    }

    /**
     * Counts the distinct satellite passes that saw a detection within 500m/2h of `fire`,
     * including the pass of `fire` itself. Pixels of one pass (same satellite, acquisition
     * times chained by gaps of at most PASS_GAP_MINUTES) count once, so adjacent pixels of a
     * single overpass do not corroborate each other
     */
    private findCluster(fire: FireData, allFires: FireData[]): ClusterResult {
        const members: Array<{ satellite: string; time: number }> = [{ satellite: fire.satellite, time: acquisitionTime(fire) }];
        const fireTime = members[0].time;

        for (const other of allFires) {
            if (other === fire) continue;

            const otherTime = acquisitionTime(other);
            if (Math.abs(fireTime - otherTime) > Task.CLUSTER_TIME_HOURS * 3600000) continue;

            if (Task.distanceM(fire, other) <= Task.CLUSTER_RADIUS_M) {
                members.push({ satellite: other.satellite, time: otherTime });
            }
        }

        // Group into passes: same satellite, each time within PASS_GAP_MINUTES of the previous one
        members.sort((a, b) => a.time - b.time);
        const passes: Array<{ satellite: string; last: number }> = [];
        for (const member of members) {
            const pass = passes.find(p => p.satellite === member.satellite && member.time - p.last <= PASS_GAP_MINUTES * 60000);
            if (pass) {
                pass.last = member.time;
            } else {
                passes.push({ satellite: member.satellite, last: member.time });
            }
        }

        return {
            corroborated: passes.length > 1,
            clusterSize: passes.length,
            satellites: Array.from(new Set(passes.map(p => p.satellite)))
        };
    }

    private static distanceM(a: { latitude: number; longitude: number }, b: { latitude: number; longitude: number }): number {
        return distanceM(a, b);
    }

    /**
     * Distance in metres from `fire` to the nearest of `anchors` within `radiusM`, or null when
     * there is none. `anchors` must be sorted by latitude: a binary search narrows them to the
     * latitude band of `fire`, so a few low-confidence detections do not scan thousands of anchors
     */
    private nearestAnchorM(fire: FireData, anchors: FireData[], radiusM: number): number | null {
        const radiusDeg = radiusM / Task.METERS_PER_DEGREE;
        let lo = 0;
        let hi = anchors.length;
        while (lo < hi) {
            const mid = (lo + hi) >> 1;
            if (anchors[mid].latitude < fire.latitude - radiusDeg) lo = mid + 1;
            else hi = mid;
        }
        let nearest: number | null = null;
        for (let i = lo; i < anchors.length && anchors[i].latitude <= fire.latitude + radiusDeg; i++) {
            const distance = Task.distanceM(fire, anchors[i]);
            if (distance <= radiusM && (nearest === null || distance < nearest)) nearest = distance;
        }
        return nearest;
    }

    /**
     * The detections to publish: those no older than MAX_AGE_HOURS, with at least MIN_CONFIDENCE,
     * and passing the FRP rule (see keepDetection). These are the accepted detections.
     *
     * A detection below MIN_CONFIDENCE is also kept when an accepted detection lies within
     * LOW_CONFIDENCE_NEIGHBOUR_M of it, from any pass in the MAX_AGE_HOURS window, and its FRP is at
     * least FRP_CORROBORATED_MIN_MW (the accepted neighbour counts as corroboration). Only accepted
     * detections are neighbours: a kept low-confidence detection never is, so the rule cannot
     * spread outwards one pixel at a time. The input is already limited to BBOX and detections
     * dropped by the age filter are not neighbours either. 0 turns the rule off.
     * The order of `fires` is kept
     */
    private selectFires(fires: FireData[], env: FrpThresholds & { MAX_AGE_HOURS: number; MIN_CONFIDENCE: number; LOW_CONFIDENCE_NEIGHBOUR_M: number }, now: number): SelectedFire[] {
        const fresh = fires.filter(fire => isWithinMaxAge(fire, env.MAX_AGE_HOURS, now));
        console.log(`Removed ${fires.length - fresh.length} detections older than ${env.MAX_AGE_HOURS} hours`);
        const decided: Array<SelectedFire | null> = [];
        const anchors: FireData[] = [];
        const candidates: number[] = [];
        fresh.forEach((fire, index) => {
            decided.push(null);
            if (fire.confidence < env.MIN_CONFIDENCE) {
                // Below the FRP floor even a neighbour could not keep it
                if (env.LOW_CONFIDENCE_NEIGHBOUR_M > 0 && keepDetection(fire.frp, true, env)) candidates.push(index);
                return;
            }
            const cluster = this.findCluster(fire, fresh);
            if (!keepDetection(fire.frp, cluster.corroborated, env)) return;
            decided[index] = { fire, cluster };
            anchors.push(fire);
        });
        if (candidates.length > 0) {
            anchors.sort((a, b) => a.latitude - b.latitude);
            for (const index of candidates) {
                const fire = fresh[index];
                const distance = this.nearestAnchorM(fire, anchors, env.LOW_CONFIDENCE_NEIGHBOUR_M);
                if (distance === null) continue;
                decided[index] = { fire, cluster: this.findCluster(fire, fresh), lowConfidenceAnchorM: distance };
            }
            console.log(`Kept ${candidates.filter(index => decided[index]).length} of ${candidates.length} low-confidence detections near an accepted detection`);
        }
        return decided.filter((selected): selected is SelectedFire => selected !== null);
    }

    private parseKML(kmlContent: string, source: string, bbox: Bbox): FireData[] {
        const fires: FireData[] = [];
        const parser = new DOMParser();

        const satelliteMap: Record<string, string> = {
            'MODIS_C6.1': 'MODIS',
            'VIIRS_NOAA20': 'VIIRS NOAA-20',
            'VIIRS_NOAA21': 'VIIRS NOAA-21'
        };

        let totalPlacemarks = 0;
        let nzCount = 0;

        for (const chunk of kmlPlacemarks(kmlContent)) {
            totalPlacemarks++;

            // The region file holds ~13,000 placemarks, mostly outside NZ or footprint polygons, and a DOM
            // of all of them needs hundreds of MB. Only build one for a placemark that can be an NZ fire
            if (!mayBeNzFire(chunk, bbox)) continue;

            const placemark = parser.parseFromString(chunk, 'text/xml').documentElement;
            if (!placemark) continue;
            const name = placemark.getElementsByTagName('name')[0]?.textContent || '';

            // Only process centroid points, skip footprint polygons
            if (!name.includes('Fire Detection Centroid')) continue;

            const description = placemark.getElementsByTagName('description')[0]?.textContent || '';
            const coordinates = placemark.getElementsByTagName('coordinates')[0]?.textContent?.trim();

            if (!coordinates) continue;

            const [lon, lat] = coordinates.split(',').map(Number);

            // Filter for New Zealand coordinates
            if (lon < bbox.minLon || lon > bbox.maxLon || lat < bbox.minLat || lat > bbox.maxLat) continue;
            nzCount++;

            // Extract data from KML description
            const detectionTimeMatch = description.match(/Detection Time.*?(\d{4}-\d{2}-\d{2})\s+(\d{2}):(\d{2})/);
            const sensorMatch = description.match(/<b>Sensor: <\/b>\s*([^<]+)/);
            const confidenceMatch = description.match(/<b>Confidence[^:]*: <\/b>\s*([^<]+)/);
            const frpMatch = description.match(/<b>FRP: <\/b>\s*([\d.]+)/);
            const brightnessMatch = description.match(/<b>Brightness: <\/b>\s*([\d.]+)/);
            const dayNightMatch = description.match(/<b>Day\/Night: <\/b>\s*([^<]+)/);
            const scanMatch = description.match(/<b>Scan: <\/b>\s*([\d.]+)/);
            const trackMatch = description.match(/<b>Track: <\/b>\s*([\d.]+)/);

            // Parse detection time
            let acq_date = new Date().toISOString().split('T')[0];
            let acq_time = '1200';
            let acq_datetime = acq_date;

            if (detectionTimeMatch) {
                acq_date = detectionTimeMatch[1];
                acq_time = detectionTimeMatch[2] + detectionTimeMatch[3];
                acq_datetime = `${acq_date}T${detectionTimeMatch[2]}:${detectionTimeMatch[3]}:00Z`;
            }

            // Parse confidence (handle both percentage and text)
            let confidence = 60;
            if (confidenceMatch) {
                const confStr = confidenceMatch[1].trim();
                if (confStr.includes('%')) {
                    confidence = parseInt(confStr.replace('%', ''));
                } else if (confStr.toLowerCase().includes('high')) {
                    confidence = 80;
                } else if (confStr.toLowerCase().includes('nominal')) {
                    confidence = 60;
                } else if (confStr.toLowerCase().includes('low')) {
                    confidence = 40;
                }
            }

            // Parse satellite name
            let satellite = satelliteMap[source] || source;
            if (sensorMatch) {
                const sensor = sensorMatch[1].trim();
                if (sensor.includes('MODIS')) {
                    satellite = 'MODIS';
                } else if (sensor.includes('VIIRS')) {
                    if (sensor.includes('NOAA-20')) satellite = 'VIIRS NOAA-20';
                    else if (sensor.includes('NOAA-21')) satellite = 'VIIRS NOAA-21';
                    else satellite = 'VIIRS';
                }
            }

            const fire: FireData = {
                latitude: lat,
                longitude: lon,
                satellite: satellite,
                acq_date: acq_date,
                acq_time: acq_time,
                acq_datetime: acq_datetime,
                scan: scanMatch ? parseFloat(scanMatch[1]) : 0,
                track: trackMatch ? parseFloat(trackMatch[1]) : 0,
                version: '2.0',
                daynight: dayNightMatch ? (dayNightMatch[1].trim().toLowerCase().includes('day') ? 'D' : 'N') : 'D',
                brightness: brightnessMatch ? parseFloat(brightnessMatch[1]) : 0,
                brightness_2: brightnessMatch ? parseFloat(brightnessMatch[1]) : 0,
                confidence: confidence,
                frp: frpMatch ? parseFloat(frpMatch[1]) : 0
            };

            fires.push(fire);
        }

        console.log(`Total placemarks in ${source}:`, totalPlacemarks);
        console.log(`NZ coordinates found in ${source}:`, nzCount, `fires parsed:`, fires.length);
        return fires;
    }

    async schema(
        type: SchemaType = SchemaType.Input,
        flow: DataFlowType = DataFlowType.Incoming
    ): Promise<TSchema> {
        if (flow === DataFlowType.Incoming) {
            if (type === SchemaType.Input) {
                return Environment;
            } else {
                return FireDetectionSchema;
            }
        } else {
            return Type.Object({});
        }
    }

    /**
     * The features to publish for the selected detections: a footprint polygon per pixel when
     * SHOW_FOOTPRINT is on, and the fire icons.
     *
     * Icons are one per pixel, unless AGGREGATE_ICONS is on, AGGREGATE_RADIUS_M is above 0 and
     * SHOW_FOOTPRINT is on. Then there is one icon per pixel cluster (see `clusterPixels`),
     * only where no newer pass has a detection within the radius (see `newestPassOnly`), and the
     * per-pixel icons are not sent. The footprints stay one per pixel and carry the per-pixel
     * FRP, confidence and remarks, which is why aggregation needs them: without footprints the
     * per-pixel icons are the only place that detail is shown, so they are kept as they are.
     * A footprint's `parent_id` is the UID of the cluster it belongs to, also when the cluster's
     * icon is hidden by a newer pass
     */
    private async buildFeatures(
        selected: SelectedFire[],
        env: { SHOW_FOOTPRINT: boolean; AGGREGATE_ICONS: boolean; AGGREGATE_RADIUS_M: number; FIRE_SEASON_AWARE: boolean },
        now: number
    ) {
        const features: Array<{
            id: string;
            type: 'Feature';
            properties: Record<string, unknown>;
            geometry: { type: 'Point'; coordinates: [number, number] } | { type: 'Polygon'; coordinates: [number, number][][] };
        }> = [];
        const processedFeatures = new Set<string>();

        const aggregate = env.SHOW_FOOTPRINT && env.AGGREGATE_ICONS && env.AGGREGATE_RADIUS_M > 0;
        const parentOf = new Map<string, string>();
        let icons: PixelCluster[] = [];
        if (aggregate) {
            // The same duplicate rule as the loop below: the first pixel of a fireId wins
            const unique = new Map<string, SelectedFire>();
            for (const selectedFire of selected) {
                const fireId = pixelFireId(selectedFire.fire);
                if (!unique.has(fireId)) unique.set(fireId, selectedFire);
            }
            const clusters = clusterPixels(Array.from(unique.values()), env.AGGREGATE_RADIUS_M);
            for (const cluster of clusters) {
                for (const p of cluster.pixels) parentOf.set(pixelFireId(p.fire), cluster.id);
            }
            icons = newestPassOnly(clusters, env.AGGREGATE_RADIUS_M);
            console.log(`Aggregated ${unique.size} pixels into ${clusters.length} clusters, ${icons.length} icons after keeping the newest pass only`);
        }

        const seasonLines = (fireSeason: FireSeasonResult | null): string[] => {
            if (fireSeason) {
                const lines = [`Fire Season: ${fireSeason.season} (${fireSeason.zone}, ${fireSeason.district})`];
                if (fireSeason.onDocLand) lines.push('DoC Conservation Land: Yes');
                if (fireSeason.section52FireLandMgmt !== null) {
                    lines.push(`Section 52: Fire for land management — ${fireSeason.section52FireLandMgmt ? 'allowed' : 'prohibited'}`);
                }
                return lines;
            }
            return env.FIRE_SEASON_AWARE ? ['Fire Season: Lookup failed'] : [];
        };

        for (const { fire, cluster, lowConfidenceAnchorM } of selected) {
            try {
                const fireId = pixelFireId(fire);

                if (processedFeatures.has(fireId)) continue;

                const acqDateTimeUTC = acqDateTimeUtc(fire);
                const acqTime = new Date(acqDateTimeUTC);
                const brightness2 = fire.brightness_2 || fire.brightness;

                const hoursSince = (now - acqTime.getTime()) / (1000 * 60 * 60);
                const timeSinceCategoryLabel = timeSinceCategory(hoursSince);


                let fireSeason: FireSeasonResult | null = null;
                if (env.FIRE_SEASON_AWARE) {
                    fireSeason = await this.queryFireSeason(fire.longitude, fire.latitude);
                }

                // Build remarks
                const remarkLines = [
                    `Satellite: ${fire.satellite}`,
                    `Time since detection: ${timeSinceCategoryLabel} hours`,
                    `Acquisition (UTC): ${acqTime.toISOString().replace('T', ' ').replace('Z', '')}`,
                    `Acquisition (NZT): ${acqTime.toLocaleString('en-NZ', { timeZone: 'Pacific/Auckland' })}`,
                    `Confidence: ${fire.confidence}%`,
                    `Brightness temperature: ${fire.brightness}`,
                    `Fire Radiative Power (FRP): ${fire.frp}`
                ];

                let callsign = `FIRMS Detection - FRP: ${fire.frp}`;

                if (cluster.corroborated) {
                    remarkLines.push(`Corroborated: ${cluster.clusterSize} satellite passes within 500m/2h (${cluster.satellites.join(', ')})`);
                    callsign += ` [${cluster.clusterSize}x]`;
                }

                if (lowConfidenceAnchorM !== undefined) {
                    remarkLines.push(lowConfidenceMarker(lowConfidenceAnchorM).remark);
                }
                remarkLines.push(...seasonLines(fireSeason));

                const remarks = remarkLines.join('\n');

                const metadata: Record<string, unknown> = {
                    satellite: fire.satellite,
                    time_since_detection: timeSinceCategoryLabel,
                    acq_date: fire.acq_date,
                    acq_time: fire.acq_time,
                    acq_datetime: acqDateTimeUTC,
                    brightness: fire.brightness,
                    confidence: fire.confidence,
                    brightness_2: brightness2,
                    frp: fire.frp,
                    daynight: fire.daynight,
                    version: fire.version,
                    cluster_size: cluster.clusterSize
                };

                if (lowConfidenceAnchorM !== undefined) {
                    Object.assign(metadata, lowConfidenceMarker(lowConfidenceAnchorM).metadata);
                }
                if (fireSeason) metadata.fire_season = fireSeason.season;

                if (!aggregate) {
                    features.push(detectionFeature({
                        fireId,
                        callsign,
                        acqTime,
                        latitude: fire.latitude,
                        longitude: fire.longitude,
                        metadata,
                        remarks
                    }));
                }
                processedFeatures.add(fireId);

                if (env.SHOW_FOOTPRINT) {
                    const pixelSize = pixelSizeM(fire);
                    features.push(footprintFeature({
                        fireId,
                        parentId: parentOf.get(fireId),
                        satellite: fire.satellite,
                        acqTime,
                        now,
                        pixelSize,
                        metadata,
                        remarks,
                        ring: this.createFootprintPolygon(fire.latitude, fire.longitude, pixelSize)
                    }));
                }
            } catch (error) {
                console.error(`Error processing fire detection:`, error);
            }
        }

        for (const cluster of icons) {
            try {
                const fireSeason = env.FIRE_SEASON_AWARE ? await this.queryFireSeason(cluster.position.longitude, cluster.position.latitude) : null;
                features.push(clusterIconFeature(cluster, now, {
                    remarks: seasonLines(fireSeason),
                    metadata: fireSeason ? { fire_season: fireSeason.season } : {}
                }));
            } catch (error) {
                console.error(`Error processing fire cluster:`, error);
            }
        }

        return features;
    }

    async control(): Promise<void> {
        const env = await this.env(Environment);

        // Load ephemeral state and seed the in-memory fire season cache with fresh entries.
        // This means a cold-started container can reuse lookups from the previous run rather
        // than re-querying every unique location on the first invocation after a restart.
        const ephemeral = await this.ephemeral(EphemeralSchema);
        if (!ephemeral.fireSeasonCache) ephemeral.fireSeasonCache = {};

        if (env.FIRE_SEASON_AWARE) {
            const cutoff = Date.now() - env.FIRE_SEASON_CACHE_HOURS * 60 * 60 * 1000;
            let seeded = 0;
            for (const [key, entry] of Object.entries(ephemeral.fireSeasonCache)) {
                const cachedAt = new Date(entry.cachedAt).getTime();
                if (cachedAt > cutoff && !this.fireSeasonCache.has(key)) {
                    this.fireSeasonCache.set(key, {
                        season: entry.season,
                        zone: entry.zone,
                        district: entry.district,
                        onDocLand: entry.onDocLand,
                        section52FireLandMgmt: entry.section52FireLandMgmt
                    });
                    this.fireSeasonCacheTime.set(key, cachedAt);
                    seeded++;
                }
            }
            if (seeded > 0) console.log(`FENZ cache: seeded ${seeded} entries from ephemeral`);
        }

        let allFires: FireData[] = [];

        const [minLat, minLon, maxLat, maxLon] = env.BBOX.split(',').map(Number);
        const bbox = { minLat, minLon, maxLat, maxLon };

        // Fetch data from KML sources (public, no API key required)
        const kmlSources = [
            { name: 'MODIS_C6.1', url: 'https://firms.modaps.eosdis.nasa.gov/api/kml_fire_footprints/australia_newzealand/24h/c6.1/FirespotArea_australia_newzealand_c6.1_24h.kmz' },
            { name: 'VIIRS_NOAA20', url: 'https://firms.modaps.eosdis.nasa.gov/api/kml_fire_footprints/australia_newzealand/24h/noaa-20-viirs-c2/FirespotArea_australia_newzealand_noaa-20-viirs-c2_24h.kmz' },
            { name: 'VIIRS_NOAA21', url: 'https://firms.modaps.eosdis.nasa.gov/api/kml_fire_footprints/australia_newzealand/24h/noaa-21-viirs-c2/FirespotArea_australia_newzealand_noaa-21-viirs-c2_24h.kmz' }
        ];

        for (const kmlSource of kmlSources) {
            try {
                const kmlRes = await fetch(kmlSource.url);

                if (!kmlRes.ok) {
                    console.warn(`KML API returned ${kmlRes.status} for ${kmlSource.name}: ${kmlRes.statusText}`);
                    continue;
                }

                const kmzBuffer = await kmlRes.arrayBuffer();
                const zip = new (AdmZip as unknown as new (buffer: Buffer) => AdmZip)(Buffer.from(kmzBuffer));
                const entries = zip.getEntries();

                console.log(`KMZ entries for ${kmlSource.name}:`, entries.map((e: AdmZip.IZipEntry) => e.entryName));
                for (const entry of entries) {
                    if (entry.entryName.endsWith('.kml')) {
                        const kmlContent = entry.getData().toString('utf8');
                        console.log(`KML content length for ${kmlSource.name}:`, kmlContent.length);
                        const fires = this.parseKML(kmlContent, kmlSource.name, bbox);
                        allFires = allFires.concat(fires);
                        console.log(`Found ${fires.length} fire detections from ${kmlSource.name} KML`);
                        break;
                    }
                }
            } catch (error) {
                console.error(`Error fetching ${kmlSource.name} KML:`, error);
            }
        }

        // Deduplicate fires based on coordinates and time (use 3 decimal places for coordinate matching)
        const uniqueFires = new Map<string, FireData>();
        let duplicatesFound = 0;
        for (const fire of allFires) {
            const key = `${fire.latitude.toFixed(3)}_${fire.longitude.toFixed(3)}_${fire.acq_date}_${String(fire.acq_time).padStart(4, '0')}`;
            if (!uniqueFires.has(key)) {
                uniqueFires.set(key, fire);
            } else {
                duplicatesFound++;
                // Keep the fire with higher confidence if duplicate found
                const existing = uniqueFires.get(key)!;
                if (fire.confidence > existing.confidence) {
                    uniqueFires.set(key, fire);
                }
            }
        }
        console.log(`Removed ${duplicatesFound} duplicate detections`);
        allFires = Array.from(uniqueFires.values());

        console.log(`Found ${allFires.length} total fire detections after deduplication`);

        const now = Date.now();
        const selected = this.selectFires(allFires, env, now);

        const fc = {
            type: 'FeatureCollection' as const,
            features: await this.buildFeatures(selected, env, now)
        };

        // Persist successful fire season lookups back to ephemeral so the next cold-started
        // container can reuse them without re-querying. Failures (null) are intentionally
        // excluded so they are retried after a restart. Entries older than the TTL are pruned.
        if (env.FIRE_SEASON_AWARE) {
            const cutoff = Date.now() - env.FIRE_SEASON_CACHE_HOURS * 60 * 60 * 1000;
            const updatedCache: typeof ephemeral.fireSeasonCache = {};
            for (const [key, result] of this.fireSeasonCache.entries()) {
                if (result === null) continue;
                const cachedAt = this.fireSeasonCacheTime.get(key);
                if (cachedAt && cachedAt > cutoff) {
                    updatedCache[key] = { ...result, cachedAt: new Date(cachedAt).toISOString() };
                }
            }
            ephemeral.fireSeasonCache = updatedCache;
            await this.setEphemeral(ephemeral);
            console.log(`FENZ cache: persisted ${Object.keys(updatedCache).length} entries to ephemeral`);
        }

        console.log(`ok - obtained ${fc.features.length} FIRMS fire features`);
        await this.submit({ ...fc, schema: OUTPUT_SCHEMA_ID });
    }
}

await local(await Task.init(import.meta.url), import.meta.url);
export async function handler(event: Event = {}) {
    return await internal(await Task.init(import.meta.url), event);
}
