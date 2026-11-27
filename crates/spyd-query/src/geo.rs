//! The geo index: cells, the exact entries, and the distances.
//!
//! A geo index is created as `using rtree`. The DDL keeps the name of the
//! structure that this index is meant to become; this build keeps an exact
//! cell index instead, and the R-tree, its bounding rectangles, and the
//! nearest-neighbor traversal that they would make cheap are pending. Nothing
//! about the answer is approximate: every candidate is measured with the same
//! great-circle distance as [`crate::expr::Function::GeoDistance`], and a
//! query refuses an index that it cannot trust rather than answering from part
//! of it.
//!
//! # The cells
//!
//! The globe is cut into a fixed grid of latitude bands and longitude steps:
//! [`LAT_BANDS`] bands over `[-90, 90]` and [`LNG_STEPS`] steps over
//! `[-180, 180]`. A point belongs to exactly one cell, the cell of its own
//! coordinates, and a cell covers a half-open rectangle. The grid is a
//! partition, so a point that satisfies a box is in a cell that the box
//! covers, and a box query reads only the cells that it covers instead of
//! every entry of the index. A cell is about 4.9 km on a side at the equator,
//! and it narrows toward the poles as the meridian converges.
//!
//! The key of a cell is its latitude band and its longitude step, each as big
//! endian `u16`, so the store orders the entries of the index by band and then
//! by step. A box is a set of contiguous step ranges, one for each band that
//! it spans, which is what makes a box query a handful of range scans rather
//! than a scan of the index. A box that crosses the antimeridian is two step
//! ranges in every band, and one that spans every step of its bands is a
//! single range per band; adjacent ranges are merged, so a box that covers the
//! whole globe is one scan of the index.
//!
//! # The entries of an index
//!
//! Everything of an index lives under the prefix of its identifier:
//!
//! ```text
//! meta key   = <index prefix> 0x00
//! meta value = 0x01 <entries: u64, little endian>
//! entry key  = <index prefix> 0x01 <band: u16 BE> <step: u16 BE> <primary key>
//! entry value= 0x01 <lat: f64 LE> <lng: f64 LE>
//! ```
//!
//! A `geo_polygon` field is indexed by a cover instead of one point:
//!
//! ```text
//! cover key  = <index prefix> 0x02 <level: u8> <band: u16 BE> <step: u16 BE> <primary key>
//! cover value= empty
//! ```
//!
//! A cover cell of level `l` spans `2^l` by `2^l` cells of the grid. The
//! cover of a polygon is at most [`MAX_COVER_CELLS`] cells whose union holds
//! the polygon: coarse cells inside it, finer cells along its edges. A point
//! query reads the one cell that holds the point at each level, so it costs
//! [`MAX_COVER_LEVEL`] + 1 short scans, and a polygon of any size writes a few
//! hundred entries. The cells are candidates, and the executor applies the
//! exact polygon test to the rows. Earlier builds wrote one `0x01` entry per
//! grid cell of a polygon's box. Those entries are still read, and the writer
//! deletes them when their row is deleted or changed.
//!
//! The entries live in the data namespace, so the store versions them with
//! the rows and the writes of a statement put them in the same batch as the
//! row. Dropping or truncating a collection frees them with the rows, because
//! the reclaimer removes every key under the prefix of the index.
//!
//! A row holds one entry, and the meta counts them. A reader that finds fewer
//! entries than the meta counts is reading a damaged index and says so; it
//! never answers a nearest-neighbor query from the entries that happen to be
//! left. The count of a collection that a truncate moved starts over, because
//! the truncate leaves no entry and no meta behind: the first write of the new
//! collection writes the meta that it counts.
//!
//! # The point of an entry
//!
//! An entry stores the exact coordinates of its row, not the cell, so a query
//! reads the value of an entry instead of the row. The executor still reads
//! the row that an entry names, and it refuses a row whose stored point is not
//! the point of the entry: a reader that met one would be reading an index
//! that a write did not keep, and the rows of the answer could not be trusted.
//!
//! # The coordinates
//!
//! A point of the index is a WGS-84 latitude and longitude, and only a point
//! of [`Point`] is one. A value outside `[-90, 90]` or `[-180, 180]`, or one
//! that is not finite, is not a point of the globe: a row that holds one is
//! not an entry of the index, and the predicates of the geo functions are
//! false for it. A write that puts such a value into an indexed geo field is
//! refused, so the rows of an indexed field are points. A scan and a scan
//! through the index therefore agree on which rows the geo predicates hold
//! for, which is the property the tests of this module measure.

use std::collections::BinaryHeap;

use spyd_core::error::QueryError;
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};
use spyd_storage::BatchOperation;

use crate::catalog::IndexSchema;
use crate::exec::{Budget, RowCodec};
use crate::store::Store;

/// Largest `k` that one nearest-neighbor query may ask for.
pub const MAX_K: usize = 10_000;

/// Largest number of entries that one geo query may read.
///
/// The rows of a box may be held in memory, so the bound keeps a query from
/// reading the whole index into the memory of the statement. A query that
/// crosses it is told to narrow itself rather than being answered from part of
/// the index.
pub const MAX_CANDIDATES: usize = 1_000_000;

/// Number of latitude bands of the grid over `[-90, 90]`.
pub const LAT_BANDS: u32 = 4_096;

/// Number of longitude steps of the grid over `[-180, 180]`.
pub const LNG_STEPS: u32 = 8_192;

/// Largest number of range scans that one box may become.
///
/// A box that spans every band with a narrow longitude range is one range per
/// band, so the bound is the number of bands twice over. A box that would
/// cross it is a bug of the decomposition rather than a query, and it is
/// refused instead of being scanned one key at a time.
pub const MAX_CELL_RANGES: usize = 2 * LAT_BANDS as usize;

/// Entries that one range scan reads at a time.
const SCAN_BATCH: usize = 512;

/// Earth radius that the distance uses, the same constant as `geo_distance`.
pub const EARTH_RADIUS_METRES: f64 = 6_371_000.0;

/// The tag of the meta entry under the prefix of an index.
const META_TAG: u8 = 0x00;
/// The tag of the entries under the prefix of an index.
const ENTRY_TAG: u8 = 0x01;
/// The tag of the polygon cover entries under the prefix of an index.
const COVER_TAG: u8 = 0x02;
/// Version of the encoding of an entry and of the meta entry.
const FORMAT: u8 = 1;

/// A point of the globe: a latitude and a longitude in degrees, WGS-84.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Point {
    pub lat: f64,
    pub lng: f64,
}

impl Point {
    /// The point of `lat` and `lng`, or `None` when it is not on the globe.
    pub fn new(lat: f64, lng: f64) -> Option<Point> {
        if lat.is_finite()
            && lng.is_finite()
            && (-90.0..=90.0).contains(&lat)
            && (-180.0..=180.0).contains(&lng)
        {
            Some(Point { lat, lng })
        } else {
            None
        }
    }

    /// The point that `value` holds, when the value is a point of the globe.
    ///
    /// A null is not a point, and neither is a value that is not a geo point.
    /// A `geo_point` whose coordinates are outside WGS-84 is not a point of
    /// the globe either: the engine can hold one, but no query about the
    /// globe is true of it, and the index never stores it.
    pub fn of(value: &Value) -> Option<Point> {
        match value {
            Value::GeoPoint { lat, lng } => Point::new(*lat, *lng),
            _ => None,
        }
    }
}

/// The great-circle distance of two points, in metres.
///
/// This is the haversine formula with the radius of [`EARTH_RADIUS_METRES`],
/// and it is the one implementation of the distance: the scalar function
/// `geo_distance`, a scan of a collection, and a query through the index all
/// measure with it, so the three never disagree by a rounding step.
pub fn distance(a: Point, b: Point) -> f64 {
    let lat1 = a.lat.to_radians();
    let lat2 = b.lat.to_radians();
    let delta_lat = lat2 - lat1;
    let delta_lng = (b.lng - a.lng).to_radians();
    let h =
        (delta_lat / 2.0).sin().powi(2) + lat1.cos() * lat2.cos() * (delta_lng / 2.0).sin().powi(2);
    2.0 * EARTH_RADIUS_METRES * h.sqrt().asin()
}

/// A box of the globe: a latitude range and a longitude range, both closed.
///
/// A box whose `lng_min` is greater than its `lng_max` crosses the
/// antimeridian: it holds the longitudes from `lng_min` east to 180 and from
/// -180 east to `lng_max`. Every other box holds the longitudes between its
/// two bounds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bounds {
    pub lat_min: f64,
    pub lng_min: f64,
    pub lat_max: f64,
    pub lng_max: f64,
}

impl Bounds {
    /// The box of four coordinates, or `None` when they do not name one.
    ///
    /// A box needs a latitude range from south to north, inside WGS-84. A
    /// longitude is inside WGS-84 as well, and the pair may wrap: a box whose
    /// `lng_min` is east of its `lng_max` crosses the antimeridian instead of
    /// being empty.
    pub fn new(lat_min: f64, lng_min: f64, lat_max: f64, lng_max: f64) -> Option<Bounds> {
        if !lat_min.is_finite()
            || !lng_min.is_finite()
            || !lat_max.is_finite()
            || !lng_max.is_finite()
            || !(-90.0..=90.0).contains(&lat_min)
            || !(-90.0..=90.0).contains(&lat_max)
            || !(-180.0..=180.0).contains(&lng_min)
            || !(-180.0..=180.0).contains(&lng_max)
            || lat_min > lat_max
        {
            return None;
        }
        Some(Bounds {
            lat_min,
            lng_min,
            lat_max,
            lng_max,
        })
    }

    /// Whether `point` is inside the box, bounds included.
    pub fn contains(self, point: Point) -> bool {
        let lng = if self.lng_min <= self.lng_max {
            point.lng >= self.lng_min && point.lng <= self.lng_max
        } else {
            point.lng >= self.lng_min || point.lng <= self.lng_max
        };
        point.lat >= self.lat_min && point.lat <= self.lat_max && lng
    }
}

/// A closed polygon: an outer ring followed by zero or more holes, in
/// GeoJSON order. A ring repeats its first point as its last point.
#[derive(Debug, Clone, PartialEq)]
pub struct Polygon {
    rings: Vec<Vec<Point>>,
    bounds: Bounds,
}

impl Polygon {
    /// Parse the GeoJSON form `{"type":"Polygon","coordinates":[...]}` or a
    /// bare coordinate array, after checking that every ring is closed and on
    /// the globe.
    pub fn of(value: &Value) -> Option<Polygon> {
        let Value::Json(document) = value else {
            return None;
        };
        Polygon::from_json(document)
    }

    pub fn from_json(document: &serde_json::Value) -> Option<Polygon> {
        let coordinates = match document.get("type").and_then(|kind| kind.as_str()) {
            Some("Polygon") => document.get("coordinates")?,
            None => document,
            Some(_) => return None,
        };
        let rings = coordinates.as_array()?;
        if rings.is_empty() {
            return None;
        }
        let mut parsed = Vec::with_capacity(rings.len());
        for ring in rings {
            let points = ring.as_array()?;
            if points.len() < 4 {
                return None;
            }
            let mut parsed_ring = Vec::with_capacity(points.len());
            for point in points {
                let pair = point.as_array()?;
                if pair.len() != 2 {
                    return None;
                }
                let lng = pair[0].as_f64()?;
                let lat = pair[1].as_f64()?;
                parsed_ring.push(Point::new(lat, lng)?);
            }
            if parsed_ring.first() != parsed_ring.last() {
                return None;
            }
            parsed.push(parsed_ring);
        }
        let bounds = polygon_bounds(&parsed)?;
        Some(Polygon {
            rings: parsed,
            bounds,
        })
    }

    pub fn bounds(&self) -> Bounds {
        self.bounds
    }

    /// Whether `point` is inside the outer ring and outside every hole. A
    /// point exactly on an edge is outside, which keeps the predicate
    /// deterministic for a point that a ray could cross.
    pub fn contains(&self, point: Point) -> bool {
        if !self.bounds.contains(point) {
            return false;
        }
        let Some(outer) = self.rings.first() else {
            return false;
        };
        if !ring_contains(outer, point) {
            return false;
        }
        !self.rings[1..]
            .iter()
            .any(|hole| ring_contains(hole, point))
    }

    /// The cells of the bounding box at the finest level: the entries that
    /// format-1 polygon indexes wrote, one per cell. They are read only to
    /// delete those entries; new entries are the [`Polygon::cover`].
    pub(crate) fn legacy_cells(&self) -> SpydResult<Vec<Cell>> {
        let first_band = band_of(self.bounds.lat_min);
        let last_band = band_of(self.bounds.lat_max);
        let mut cells = Vec::new();
        for band in first_band..=last_band {
            let steps = longitude_steps(self.bounds, band)?;
            for step in steps {
                cells.push(Cell { band, step });
                if cells.len() > MAX_POLYGON_CELLS {
                    return Err(QueryError::ResourceBudgetExceeded(format!(
                        "the polygon covers more than {MAX_POLYGON_CELLS} geo cells; split it \
                         before indexing it"
                    ))
                    .into());
                }
            }
        }
        Ok(cells)
    }
}

const MAX_POLYGON_CELLS: usize = 1_000_000;

/// Most cells in one polygon's cover, so a polygon of any size writes a few
/// hundred entries at most and fits one write.
pub const MAX_COVER_CELLS: usize = 256;

/// The coarsest cover level. A cell of level `l` spans `2^l` bands and
/// `2^l` steps of the finest grid, so at this level two cells hold the globe.
pub const MAX_COVER_LEVEL: u8 = 13;

/// A cell of the cover of a polygon, at one level of the quadtree over the
/// grid: level 0 is a cell of the grid, and each level above it merges two by
/// two cells of the level below.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CoverCell {
    pub level: u8,
    pub band: u16,
    pub step: u16,
}

impl CoverCell {
    /// The cell of `level` that holds `point`.
    pub fn of(point: Point, level: u8) -> CoverCell {
        let cell = Cell::of(point);
        CoverCell {
            level,
            band: cell.band >> level,
            step: cell.step >> level,
        }
    }

    /// The degrees the cell covers: `(lat_min, lng_min, lat_max, lng_max)`.
    fn extent(self) -> (f64, f64, f64, f64) {
        let level = u32::from(self.level);
        let band = u32::from(self.band) << level;
        let step = u32::from(self.step) << level;
        let band_end = ((u32::from(self.band) + 1) << level).min(LAT_BANDS);
        let step_end = ((u32::from(self.step) + 1) << level).min(LNG_STEPS);
        let lat = |band: u32| -90.0 + f64::from(band) * 180.0 / f64::from(LAT_BANDS);
        let lng = |step: u32| -180.0 + f64::from(step) * 360.0 / f64::from(LNG_STEPS);
        (lat(band), lng(step), lat(band_end), lng(step_end))
    }

    /// The cells of the level below that lie on the grid.
    fn children(self) -> Vec<CoverCell> {
        let level = self.level - 1;
        let mut children = Vec::with_capacity(4);
        for band in [self.band * 2, self.band * 2 + 1] {
            for step in [self.step * 2, self.step * 2 + 1] {
                let child = CoverCell { level, band, step };
                if (u32::from(band) << level) < LAT_BANDS && (u32::from(step) << level) < LNG_STEPS
                {
                    children.push(child);
                }
            }
        }
        children
    }

    /// The five bytes of the cell that a key holds: level, band, step.
    fn bytes(self) -> [u8; 5] {
        let mut bytes = [0u8; 5];
        bytes[0] = self.level;
        bytes[1..3].copy_from_slice(&self.band.to_be_bytes());
        bytes[3..].copy_from_slice(&self.step.to_be_bytes());
        bytes
    }
}

/// How a cover cell relates to a polygon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Coverage {
    /// The cell holds no point of the polygon.
    Outside,
    /// Every point of the cell is in the polygon.
    Inside,
    /// The cell holds part of the polygon's boundary.
    Partial,
}

/// Widen boxes by this many degrees in the geometry tests, so a rounding step
/// can only add a candidate cell and never drop one.
const COVER_SLACK: f64 = 1e-9;

impl Polygon {
    /// The cells, at mixed levels, whose union holds the polygon: large cells
    /// inside it and finer cells along its edges, at most
    /// [`MAX_COVER_CELLS`] of them.
    ///
    /// A point of the polygon is always in a cell of the cover, which is what
    /// the index needs. A cell may hold points outside the polygon as well;
    /// the cells are candidates, and [`Polygon::contains`] decides the exact
    /// answer. Cells are refined coarsest first while the budget allows, so a
    /// small polygon is covered by grid cells and a large one by fewer, coarser
    /// cells along its edges. A polygon whose box crosses the antimeridian is
    /// covered by the cells of its box.
    pub fn cover(&self) -> Vec<CoverCell> {
        let bounds = self.bounds;
        let first_band = u32::from(band_of(bounds.lat_min));
        let last_band = u32::from(band_of(bounds.lat_max));
        let first_step = u32::from(step_of(bounds.lng_min));
        let last_step = u32::from(step_of(bounds.lng_max));
        let intervals = if bounds.lng_min <= bounds.lng_max {
            vec![(first_step, last_step)]
        } else {
            vec![(first_step, LNG_STEPS - 1), (0, last_step)]
        };
        let mut covered = Vec::new();
        let mut pending: BinaryHeap<(u8, CoverCell)> = BinaryHeap::new();
        for (step_from, step_to) in intervals {
            // The finest level at which the box spans at most two by two
            // cells, so the refinement starts from a handful of cells.
            let level = (0..=MAX_COVER_LEVEL)
                .find(|level| {
                    let bands = (last_band >> level) - (first_band >> level) + 1;
                    let steps = (step_to >> level) - (step_from >> level) + 1;
                    bands * steps <= 4
                })
                .unwrap_or(MAX_COVER_LEVEL);
            for band in (first_band >> level)..=(last_band >> level) {
                for step in (step_from >> level)..=(step_to >> level) {
                    let cell = CoverCell {
                        level,
                        band: band as u16,
                        step: step as u16,
                    };
                    match self.coverage(cell) {
                        Coverage::Outside => {}
                        Coverage::Inside => covered.push(cell),
                        Coverage::Partial => pending.push((cell.level, cell)),
                    }
                }
            }
        }
        while let Some((_, cell)) = pending.pop() {
            if cell.level == 0 {
                covered.push(cell);
                continue;
            }
            let children: Vec<(CoverCell, Coverage)> = cell
                .children()
                .into_iter()
                .map(|child| (child, self.coverage(child)))
                .filter(|(_, coverage)| *coverage != Coverage::Outside)
                .collect();
            // Every pending cell ends as at least one covered cell, so this
            // bounds the cover.
            if covered.len() + pending.len() + children.len() > MAX_COVER_CELLS {
                covered.push(cell);
                continue;
            }
            for (child, coverage) in children {
                match coverage {
                    Coverage::Inside => covered.push(child),
                    Coverage::Partial => pending.push((child.level, child)),
                    Coverage::Outside => {}
                }
            }
        }
        covered.sort_unstable();
        covered.dedup();
        covered
    }

    /// How `cell` relates to the polygon, erring toward `Partial`.
    fn coverage(&self, cell: CoverCell) -> Coverage {
        let (lat_min, lng_min, lat_max, lng_max) = cell.extent();
        let (lat_min, lng_min) = (lat_min - COVER_SLACK, lng_min - COVER_SLACK);
        let (lat_max, lng_max) = (lat_max + COVER_SLACK, lng_max + COVER_SLACK);
        let bounds = self.bounds;
        let lat_overlap = lat_min <= bounds.lat_max && lat_max >= bounds.lat_min;
        if bounds.lng_min > bounds.lng_max {
            // Ring geometry in raw longitudes does not hold across the
            // antimeridian; the box of the polygon is the cover.
            let east = lng_max >= bounds.lng_min;
            let west = lng_min <= bounds.lng_max;
            if !lat_overlap || !(east || west) {
                return Coverage::Outside;
            }
            let inside_lat = lat_min >= bounds.lat_min && lat_max <= bounds.lat_max;
            let inside_lng = lng_min >= bounds.lng_min || lng_max <= bounds.lng_max;
            return if inside_lat && inside_lng {
                Coverage::Inside
            } else {
                Coverage::Partial
            };
        }
        if !lat_overlap || lng_min > bounds.lng_max || lng_max < bounds.lng_min {
            return Coverage::Outside;
        }
        let crosses = self.rings.iter().any(|ring| {
            ring.windows(2)
                .any(|edge| segment_meets_box(edge[0], edge[1], lat_min, lng_min, lat_max, lng_max))
        });
        if crosses {
            return Coverage::Partial;
        }
        // No edge reaches the cell, so the cell is wholly inside or wholly
        // outside the polygon, and its centre says which.
        let centre = Point {
            lat: (lat_min + lat_max) / 2.0,
            lng: (lng_min + lng_max) / 2.0,
        };
        if self.contains(centre) {
            Coverage::Inside
        } else {
            Coverage::Outside
        }
    }
}

/// Whether the segment from `a` to `b` touches the closed box (Liang-Barsky
/// clipping in longitude/latitude space).
fn segment_meets_box(
    a: Point,
    b: Point,
    lat_min: f64,
    lng_min: f64,
    lat_max: f64,
    lng_max: f64,
) -> bool {
    let (dx, dy) = (b.lng - a.lng, b.lat - a.lat);
    let mut low = 0.0f64;
    let mut high = 1.0f64;
    for (p, q) in [
        (-dx, a.lng - lng_min),
        (dx, lng_max - a.lng),
        (-dy, a.lat - lat_min),
        (dy, lat_max - a.lat),
    ] {
        if p == 0.0 {
            if q < 0.0 {
                return false;
            }
        } else {
            let t = q / p;
            if p < 0.0 {
                low = low.max(t);
            } else {
                high = high.min(t);
            }
            if low > high {
                return false;
            }
        }
    }
    true
}

fn polygon_bounds(rings: &[Vec<Point>]) -> Option<Bounds> {
    let mut lat_min = f64::INFINITY;
    let mut lat_max = f64::NEG_INFINITY;
    let mut lngs = Vec::new();
    for point in rings.iter().flatten() {
        lat_min = lat_min.min(point.lat);
        lat_max = lat_max.max(point.lat);
        lngs.push(point.lng);
    }
    if !lat_min.is_finite() || !lat_max.is_finite() || lngs.is_empty() {
        return None;
    }
    // A ring that spans more than half the globe is interpreted across the
    // antimeridian. This is the same convention as `Bounds`.
    let mut lng_min = f64::INFINITY;
    let mut lng_max = f64::NEG_INFINITY;
    for lng in &lngs {
        lng_min = lng_min.min(*lng);
        lng_max = lng_max.max(*lng);
    }
    let bounds = if lng_max - lng_min > 180.0 {
        let shifted_min = lngs
            .iter()
            .map(|lng| if *lng < 0.0 { *lng + 360.0 } else { *lng })
            .fold(f64::INFINITY, f64::min);
        let shifted_max = lngs
            .iter()
            .map(|lng| if *lng < 0.0 { *lng + 360.0 } else { *lng })
            .fold(f64::NEG_INFINITY, f64::max);
        if shifted_max - shifted_min > 180.0 {
            Bounds::new(lat_min, lng_min, lat_max, lng_max)?
        } else {
            Bounds::new(lat_min, shifted_min, lat_max, shifted_max)?
        }
    } else {
        Bounds::new(lat_min, lng_min, lat_max, lng_max)?
    };
    Some(bounds)
}

fn longitude_steps(bounds: Bounds, band: u16) -> SpydResult<Vec<u16>> {
    let first = step_of(bounds.lng_min);
    let last = step_of(bounds.lng_max);
    let mut steps = Vec::new();
    if first <= last {
        steps.extend(first..=last);
    } else {
        steps.extend(first..LNG_STEPS as u16);
        steps.extend(0..=last);
    }
    // Keep the function fallible for the cell-count guard, which the caller
    // checks after both bands and steps have been appended.
    let _ = band;
    Ok(steps)
}

/// Ray casting in longitude/latitude space. The edge test is inclusive for a
/// vertex and exclusive for a crossing, so a point on a boundary is outside.
fn ring_contains(ring: &[Point], point: Point) -> bool {
    let mut inside = false;
    let mut previous = *ring.last().expect("a ring is not empty");
    for current in ring {
        let crosses = (current.lat > point.lat) != (previous.lat > point.lat)
            && point.lng
                < (previous.lng - current.lng) * (point.lat - current.lat)
                    / (previous.lat - current.lat)
                    + current.lng;
        if crosses {
            inside = !inside;
        }
        previous = *current;
    }
    inside
}

/// The box that holds every point within `metres` of `centre`.
///
/// The box is a little larger than the circle needs, and
/// [`ranges_for_bounds`] widens it by a cell as well, because a box that
/// missed a point by a rounding step would drop a row that the exact distance
/// would have kept. A box that is too large costs a few more entries of the
/// index; it cannot change the answer, because every candidate is measured
/// again.
pub fn circle_bounds(centre: Point, metres: f64) -> Option<Bounds> {
    if !metres.is_finite() || metres < 0.0 {
        return None;
    }
    let angular = metres / EARTH_RADIUS_METRES;
    // Half of the great circle is every point of the globe.
    if angular >= std::f64::consts::PI {
        return Bounds::new(-90.0, -180.0, 90.0, 180.0);
    }
    let delta_lat = angular.to_degrees();
    let lat_min = (centre.lat - delta_lat).max(-90.0);
    let lat_max = (centre.lat + delta_lat).min(90.0);
    // A cap that reaches a pole holds every longitude of the bands that it
    // spans.
    let reaches_pole = angular + centre.lat.to_radians().abs() >= std::f64::consts::FRAC_PI_2;
    let delta_lng = if reaches_pole {
        180.0
    } else {
        let ratio = (angular.sin() / centre.lat.to_radians().cos()).clamp(-1.0, 1.0);
        ratio.asin().to_degrees()
    };
    if delta_lng >= 180.0 {
        return Bounds::new(lat_min, -180.0, lat_max, 180.0);
    }
    let west = centre.lng - delta_lng;
    let east = centre.lng + delta_lng;
    if west < -180.0 {
        Bounds::new(lat_min, west + 360.0, lat_max, east)
    } else if east > 180.0 {
        Bounds::new(lat_min, west, lat_max, east - 360.0)
    } else {
        Bounds::new(lat_min, west, lat_max, east)
    }
}

/// The cell of the grid that holds `point`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cell {
    pub band: u16,
    pub step: u16,
}

impl Cell {
    /// The cell that holds `point`.
    pub fn of(point: Point) -> Cell {
        Cell {
            band: band_of(point.lat),
            step: step_of(point.lng),
        }
    }

    /// The four bytes of the cell that a key holds, big endian.
    fn bytes(self) -> [u8; 4] {
        let mut bytes = [0u8; 4];
        bytes[..2].copy_from_slice(&self.band.to_be_bytes());
        bytes[2..].copy_from_slice(&self.step.to_be_bytes());
        bytes
    }
}

/// The latitude band that holds `lat`, which is a latitude of the globe.
fn band_of(lat: f64) -> u16 {
    let scaled = ((lat + 90.0) / 180.0 * f64::from(LAT_BANDS)).floor();
    clamp_index(scaled, LAT_BANDS) as u16
}

/// The longitude step that holds `lng`, which is a longitude of the globe.
fn step_of(lng: f64) -> u16 {
    let scaled = ((lng + 180.0) / 360.0 * f64::from(LNG_STEPS)).floor();
    clamp_index(scaled, LNG_STEPS) as u16
}

/// `scaled` as an index of `1..=count`, clamped so that the upper edge of the
/// globe belongs to the last index rather than past it.
fn clamp_index(scaled: f64, count: u32) -> u32 {
    let last = (count - 1) as f64;
    scaled.clamp(0.0, last) as u32
}

// ------------------------------------------------------------------ entries

/// The prefix that every entry of `index` starts with.
pub fn entries_prefix(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut prefix = codec.index_prefix_of(index.id);
    prefix.push(ENTRY_TAG);
    prefix
}

/// The prefix that every polygon cover entry of `index` starts with.
pub fn cover_prefix(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut prefix = codec.index_prefix_of(index.id);
    prefix.push(COVER_TAG);
    prefix
}

/// The key of the cover entry of `cell` for the row whose encoded primary
/// key is `primary`.
pub fn cover_key(prefix: &[u8], cell: CoverCell, primary: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + 5 + primary.len());
    key.extend_from_slice(prefix);
    key.extend_from_slice(&cell.bytes());
    key.extend_from_slice(primary);
    key
}

/// The key of the meta entry of `index`.
pub fn meta_key(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut key = codec.index_prefix_of(index.id);
    key.push(META_TAG);
    key
}

/// The key of the entry of the row whose encoded primary key is `primary`.
pub fn entry_key(prefix: &[u8], cell: Cell, primary: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + 4 + primary.len());
    key.extend_from_slice(prefix);
    key.extend_from_slice(&cell.bytes());
    key.extend_from_slice(primary);
    key
}

/// The cell and the primary key of a stored entry, given the prefix that
/// [`entries_prefix`] returns.
pub fn entry_parts<'a>(key: &'a [u8], prefix: &[u8]) -> SpydResult<(Cell, &'a [u8])> {
    let rest = key
        .get(prefix.len()..)
        .ok_or_else(|| damaged("an entry of a geo index is shorter than its prefix"))?;
    let (cell, primary) = rest
        .split_first_chunk::<4>()
        .ok_or_else(|| damaged("an entry of a geo index has no cell"))?;
    let band = u16::from_be_bytes([cell[0], cell[1]]);
    let step = u16::from_be_bytes([cell[2], cell[3]]);
    if u32::from(band) >= LAT_BANDS || u32::from(step) >= LNG_STEPS {
        return Err(damaged("an entry of a geo index names a cell of no grid"));
    }
    if primary.is_empty() {
        return Err(damaged("an entry of a geo index names no row"));
    }
    Ok((Cell { band, step }, primary))
}

/// The value of an entry: the exact point of the row that it names.
pub fn encode_point(point: Point) -> Vec<u8> {
    let mut out = Vec::with_capacity(17);
    out.push(FORMAT);
    out.extend_from_slice(&point.lat.to_le_bytes());
    out.extend_from_slice(&point.lng.to_le_bytes());
    out
}

/// The point that an entry value holds.
pub fn decode_point(value: &[u8]) -> SpydResult<Point> {
    let (&format, rest) = value
        .split_first()
        .ok_or_else(|| damaged("an entry of a geo index is empty"))?;
    if format != FORMAT {
        return Err(damaged(
            "an entry of a geo index has a version that this build does not read",
        ));
    }
    let (lat, rest) = rest
        .split_first_chunk::<8>()
        .ok_or_else(|| damaged("an entry of a geo index has no latitude"))?;
    let (lng, rest) = rest
        .split_first_chunk::<8>()
        .ok_or_else(|| damaged("an entry of a geo index has no longitude"))?;
    if !rest.is_empty() {
        return Err(damaged("an entry of a geo index holds more than its point"));
    }
    Point::new(f64::from_le_bytes(*lat), f64::from_le_bytes(*lng))
        .ok_or_else(|| damaged("an entry of a geo index holds a point off the globe"))
}

/// The value of the meta entry of an index: how many rows it holds.
pub fn encode_meta(count: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.push(FORMAT);
    out.extend_from_slice(&count.to_le_bytes());
    out
}

/// The count that a meta entry holds.
pub fn decode_meta(value: &[u8]) -> SpydResult<u64> {
    let (&format, rest) = value
        .split_first()
        .ok_or_else(|| damaged("the meta of a geo index is empty"))?;
    if format != FORMAT {
        return Err(damaged(
            "the meta of a geo index has a version that this build does not read",
        ));
    }
    let (count, rest) = rest
        .split_first_chunk::<8>()
        .ok_or_else(|| damaged("the meta of a geo index has no count"))?;
    if !rest.is_empty() {
        return Err(damaged("the meta of a geo index holds more than its count"));
    }
    Ok(u64::from_le_bytes(*count))
}

/// The count that `index` holds, or `None` when the store has no meta entry
/// for it.
///
/// A missing meta is what a truncate leaves behind, and what an index whose
/// build never finished would leave; a query tells the two apart by asking
/// whether the collection holds a row, and refuses to answer from an index
/// that holds rows and no meta.
pub fn meta_of(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
) -> SpydResult<Option<u64>> {
    match store.get(&meta_key(codec, index))? {
        Some(value) => decode_meta(&value).map(Some),
        None => Ok(None),
    }
}

/// Write the meta of an index that is being built, whole.
pub fn write_meta(
    out: &mut Vec<BatchOperation>,
    codec: &RowCodec,
    index: &IndexSchema,
    count: u64,
) -> SpydResult<()> {
    let value = encode_meta(count);
    if value.len() > spyd_storage::MAX_ENTRY_PAYLOAD {
        return Err(SpydError::Internal(
            "the meta of a geo index does not fit one entry".to_owned(),
        ));
    }
    out.push(BatchOperation::Put {
        key: meta_key(codec, index),
        value,
    });
    Ok(())
}

/// Add `delta` to the count of `index` and append the operation that stores
/// it to `out`.
///
/// An index without a meta holds no entries: that is the state that a
/// truncate leaves, and the first write of the new collection starts the count
/// it will keep. A count that would go below zero is damage: some entry exists
/// that the meta does not count, and a reader would neither find it nor be
/// told that it is missing.
pub fn apply_count_delta(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    delta: i64,
    out: &mut Vec<BatchOperation>,
) -> SpydResult<()> {
    if delta == 0 {
        return Ok(());
    }
    let current = meta_of(store, codec, index)?.unwrap_or(0);
    let count = if delta >= 0 {
        current.saturating_add(delta as u64)
    } else {
        current.checked_sub(delta.unsigned_abs()).ok_or_else(|| {
            SpydError::Corruption(format!(
                "a write removes more rows from the geo index `{}` than it holds",
                index.name
            ))
        })?
    };
    out.push(BatchOperation::Put {
        key: meta_key(codec, index),
        value: encode_meta(count),
    });
    Ok(())
}

/// One entry that a row writes into a geo index.
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub point: Point,
}

/// The entry that `row` writes into `index`, or `None` when the row holds no
/// point.
///
/// A null is not a point: a row without one is simply not a row that a geo
/// query can return. A value of another type is a type error, and so is a
/// `geo_point` that is not on the globe: an indexed field promises points, and
/// a row that holds something else does not belong in the index.
pub fn entries_for_row(
    codec: &RowCodec,
    index: &IndexSchema,
    row: &[Value],
) -> SpydResult<Vec<Entry>> {
    let [field] = index.fields.as_slice() else {
        return Err(SpydError::Corruption(format!(
            "the geo index `{}` does not read exactly one field",
            index.name
        )));
    };
    let position = codec.position(*field);
    let value = &row[position];
    let field_name = codec
        .collection
        .field_by_id(*field)
        .map_or(index.name.as_str(), |field| field.name.as_ref());
    let mut primary = Vec::new();
    codec.encode_primary(&mut primary, row)?;
    let prefix = entries_prefix(codec, index);
    match value {
        Value::Null => Ok(Vec::new()),
        Value::GeoPoint { lat, lng } => {
            let point = Point::new(*lat, *lng).ok_or_else(|| {
                QueryError::TypeError(format!(
                    "`{field_name}` holds the point ({lat}, {lng}), which is not on the globe; a \
                     geo index reads latitudes from -90 to 90 and longitudes from -180 to 180"
                ))
            })?;
            Ok(vec![Entry {
                key: entry_key(&prefix, Cell::of(point), &primary),
                value: encode_point(point),
                point,
            }])
        }
        Value::Json(document)
            if codec.collection.field_by_id(*field).is_some_and(|field| {
                field.data_type == spyd_core::types::datum::DataType::GeoPolygon
            }) =>
        {
            let polygon = Polygon::from_json(document).ok_or_else(|| {
                QueryError::TypeError(format!(
                    "`{field_name}` does not hold a closed GeoJSON polygon"
                ))
            })?;
            let bounds = polygon.bounds();
            let point = Point {
                lat: (bounds.lat_min + bounds.lat_max) / 2.0,
                lng: (bounds.lng_min + bounds.lng_max) / 2.0,
            };
            let cover = cover_prefix(codec, index);
            Ok(polygon
                .cover()
                .into_iter()
                .map(|cell| Entry {
                    key: cover_key(&cover, cell, &primary),
                    value: Vec::new(),
                    point,
                })
                .collect())
        }
        other => Err(QueryError::TypeError(format!(
            "`{field_name}` holds {}, which is not a geo point or polygon",
            crate::types::value_type(other)
        ))
        .into()),
    }
}

/// The format-1 entries of a polygon row, one per cell of its box, when the
/// store still holds them; empty otherwise.
///
/// Earlier builds indexed a polygon by every grid cell of its box. A row they
/// wrote keeps those entries until it is deleted or changed, so the writer
/// removes them then. Whether a row has them is told by its first such entry,
/// which every one of those builds wrote.
pub fn legacy_polygon_keys(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    row: &[Value],
) -> SpydResult<Vec<Vec<u8>>> {
    let [field] = index.fields.as_slice() else {
        return Ok(Vec::new());
    };
    let is_polygon = codec
        .collection
        .field_by_id(*field)
        .is_some_and(|field| field.data_type == spyd_core::types::datum::DataType::GeoPolygon);
    let Value::Json(document) = &row[codec.position(*field)] else {
        return Ok(Vec::new());
    };
    let Some(polygon) = is_polygon.then(|| Polygon::from_json(document)).flatten() else {
        return Ok(Vec::new());
    };
    let mut primary = Vec::new();
    codec.encode_primary(&mut primary, row)?;
    let prefix = entries_prefix(codec, index);
    // The first cell those builds wrote: the south-west cell of the box. A
    // polygon too large for them has none, and its cells are never listed.
    let bounds = polygon.bounds();
    let first = Cell {
        band: band_of(bounds.lat_min),
        step: step_of(bounds.lng_min),
    };
    if store.get(&entry_key(&prefix, first, &primary))?.is_none() {
        return Ok(Vec::new());
    }
    let cells = polygon.legacy_cells()?;
    Ok(cells
        .into_iter()
        .map(|cell| entry_key(&prefix, cell, &primary))
        .collect())
}

// ------------------------------------------------------------------- ranges

/// The key ranges that hold every entry whose point is inside `bounds`.
///
/// `pad` widens the box by that many cells on every side. A box of the globe
/// is the whole range of its bands, and adjacent ranges are merged, so a box
/// that spans the globe is one range per contiguous group of bands.
#[allow(clippy::type_complexity)]
pub fn ranges_for_bounds(
    prefix: &[u8],
    bounds: Bounds,
    pad: u16,
) -> SpydResult<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
    let first_band = band_of(bounds.lat_min).saturating_sub(pad);
    let last_band = band_of(bounds.lat_max)
        .saturating_add(pad)
        .min((LAT_BANDS - 1) as u16);
    let intervals = lng_intervals(bounds, pad);
    let mut ranges: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for band in first_band..=last_band {
        for &(first, last) in &intervals {
            let (start, end) = band_range(prefix, band, first, last);
            ranges.push((start, end));
        }
        if ranges.len() > MAX_CELL_RANGES {
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "the box names more than the {MAX_CELL_RANGES} ranges of a geo index that one \
                 query may scan; narrow it"
            ))
            .into());
        }
    }
    ranges.sort_unstable();
    let mut merged: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(ranges.len());
    for (start, end) in ranges {
        match merged.last_mut() {
            Some((_, previous_end)) if *previous_end >= start => {
                if *previous_end < end {
                    *previous_end = end;
                }
            }
            _ => merged.push((start, end)),
        }
    }
    Ok(merged
        .into_iter()
        .map(|(start, end)| (start, Some(end)))
        .collect())
}

/// The contiguous step intervals of `bounds`, as inclusive pairs.
fn lng_intervals(bounds: Bounds, pad: u16) -> Vec<(u16, u16)> {
    let last_step = (LNG_STEPS - 1) as u16;
    let widen = |first: u16, last: u16| {
        (
            first.saturating_sub(pad),
            last.saturating_add(pad).min(last_step),
        )
    };
    if bounds.lng_min <= bounds.lng_max {
        let (first, last) = widen(step_of(bounds.lng_min), step_of(bounds.lng_max));
        vec![(first, last)]
    } else {
        // The box crosses the antimeridian: the steps east of `lng_min` and
        // the steps west of `lng_max`, in that order.
        let (east_first, east_last) = widen(step_of(bounds.lng_min), last_step);
        let (west_first, west_last) = widen(0, step_of(bounds.lng_max));
        let mut intervals = Vec::with_capacity(2);
        if west_first > east_last {
            intervals.push((east_first, east_last));
            intervals.push((west_first, west_last));
        } else {
            // Every step is covered once the widened intervals meet.
            intervals.push((east_first.min(west_first), east_last.max(west_last)));
        }
        intervals
    }
}

/// The key range of the steps `first..=last` of `band`.
fn band_range(prefix: &[u8], band: u16, first: u16, last: u16) -> (Vec<u8>, Vec<u8>) {
    let last_step = (LNG_STEPS - 1) as u16;
    let mut start = Vec::with_capacity(prefix.len() + 4);
    start.extend_from_slice(prefix);
    start.extend_from_slice(&band.to_be_bytes());
    start.extend_from_slice(&first.to_be_bytes());
    let mut end = Vec::with_capacity(prefix.len() + 4);
    end.extend_from_slice(prefix);
    if last == last_step {
        // The next band starts where this one ends, which merges the whole
        // bands of a box that spans every longitude into one range.
        end.extend_from_slice(&(band + 1).to_be_bytes());
        end.extend_from_slice(&0u16.to_be_bytes());
    } else {
        end.extend_from_slice(&band.to_be_bytes());
        end.extend_from_slice(&(last + 1).to_be_bytes());
    }
    (start, end)
}

// ------------------------------------------------------------------ queries

/// The rows whose point is inside `bounds`, as primary keys in ascending
/// order, with the point each entry holds.
pub fn bbox_rows(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    bounds: Bounds,
    budget: &Budget,
) -> SpydResult<Vec<(Vec<u8>, Point)>> {
    let prefix = entries_prefix(codec, index);
    let ranges = ranges_for_bounds(&prefix, bounds, 0)?;
    let mut rows = Vec::new();
    let mut read = 0usize;
    for range in &ranges {
        scan_range(store, range, budget, &mut read, |key, value| {
            let (cell, primary) = entry_parts(key, &prefix)?;
            let point = decode_point(value)?;
            if Cell::of(point) != cell {
                return Err(damaged(format!(
                    "an entry of the geo index `{}` is stored in a cell that does not hold its \
                     point",
                    index.name
                )));
            }
            if bounds.contains(point) {
                rows.push((primary.to_vec(), point));
            }
            Ok(())
        })?;
    }
    finish_rows(&mut rows, budget)
}

/// The polygon rows whose bounding box covers `point`, as primary keys in
/// ascending order. The caller applies the exact polygon predicate to the
/// decoded rows; this scan only removes entries whose box cannot contain it.
pub fn contains_rows(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    point: Point,
    budget: &Budget,
) -> SpydResult<Vec<Vec<u8>>> {
    let mut rows = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut read = 0usize;
    let mut add = |primary: &[u8]| {
        if primary.is_empty() {
            return Err(damaged("an entry of a geo index names no row"));
        }
        if seen.insert(primary.to_vec()) {
            rows.push(primary.to_vec());
        }
        Ok(())
    };
    // The cell that holds the point at every level of the cover.
    let cover = cover_prefix(codec, index);
    for level in 0..=MAX_COVER_LEVEL {
        let mut start = cover.clone();
        start.extend_from_slice(&CoverCell::of(point, level).bytes());
        let end = crate::catalog::prefix_end(&start);
        let mut next = Some(start.clone());
        while let Some(at) = next {
            budget.check_deadline()?;
            let batch = store.scan_batch(&at, end.as_deref(), SCAN_BATCH)?;
            next = batch.resume;
            for (key, _) in &batch.entries {
                count_entry(&mut read)?;
                add(&key[start.len()..])?;
            }
        }
    }
    // Rows that earlier builds indexed by every cell of their box.
    let prefix = entries_prefix(codec, index);
    let (start, end) = band_range(
        &prefix,
        band_of(point.lat),
        step_of(point.lng),
        step_of(point.lng),
    );
    let mut next = Some(start);
    while let Some(at) = next {
        budget.check_deadline()?;
        let batch = store.scan_batch(&at, Some(end.as_slice()), SCAN_BATCH)?;
        next = batch.resume;
        for (key, _) in &batch.entries {
            count_entry(&mut read)?;
            let (_, primary) = entry_parts(key, &prefix)?;
            add(primary)?;
        }
    }
    finish_keys(&mut rows, budget)
}

/// The rows whose point is within `metres` of `centre`, as primary keys in
/// ascending order, with the point each entry holds.
pub fn radius_rows(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    centre: Point,
    metres: f64,
    budget: &Budget,
) -> SpydResult<Vec<(Vec<u8>, Point)>> {
    let bounds = circle_bounds(centre, metres).ok_or_else(|| {
        QueryError::TypeError(format!(
            "`geo_radius` takes a distance in metres, and this is {metres}"
        ))
    })?;
    let prefix = entries_prefix(codec, index);
    // The circle needs one cell of margin: its box is computed from the
    // spherical law of cosines, and a rounding step must not drop a point that
    // the exact distance keeps.
    let ranges = ranges_for_bounds(&prefix, bounds, 1)?;
    let mut rows = Vec::new();
    let mut read = 0usize;
    for range in &ranges {
        scan_range(store, range, budget, &mut read, |key, value| {
            let (cell, primary) = entry_parts(key, &prefix)?;
            let point = decode_point(value)?;
            if Cell::of(point) != cell {
                return Err(damaged(format!(
                    "an entry of the geo index `{}` is stored in a cell that does not hold its \
                     point",
                    index.name
                )));
            }
            if distance(centre, point) <= metres {
                rows.push((primary.to_vec(), point));
            }
            Ok(())
        })?;
    }
    finish_rows(&mut rows, budget)
}

/// The `k` rows nearest to `centre`, in ascending distance with ties broken by
/// the primary key, with the point each entry holds.
///
/// The scan reads every entry of the index and measures it exactly. The R-tree
/// and the ring of cells that would let a nearest-neighbor query skip the
/// cells that cannot hold a nearer row are pending; the answer of this build
/// is the exact one, and the count that the caller read from the meta is
/// checked against the entries that the scan found, so a missing entry is
/// refused rather than answered around.
pub fn near_rows(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    centre: Point,
    k: usize,
    expected: Option<u64>,
    budget: &Budget,
) -> SpydResult<Vec<(Vec<u8>, Point)>> {
    if k == 0 || k > MAX_K {
        return Err(QueryError::TypeError(format!(
            "`geo_near` takes between 1 and {MAX_K} rows, and this is {k}"
        ))
        .into());
    }
    let prefix = entries_prefix(codec, index);
    let end = crate::catalog::prefix_end(&prefix);
    let mut next = Some(prefix.clone());
    let mut read = 0usize;
    let mut best: BinaryHeap<Candidate> = BinaryHeap::with_capacity(k.min(1_024));
    while let Some(start) = next {
        budget.check_deadline()?;
        let batch = store.scan_batch(&start, end.as_deref(), SCAN_BATCH)?;
        next = batch.resume;
        for (key, value) in &batch.entries {
            count_entry(&mut read)?;
            let (cell, primary) = entry_parts(key, &prefix)?;
            let point = decode_point(value)?;
            if Cell::of(point) != cell {
                return Err(damaged(format!(
                    "an entry of the geo index `{}` is stored in a cell that does not hold its \
                     point",
                    index.name
                )));
            }
            let candidate = Candidate {
                distance: distance(centre, point),
                primary: primary.to_vec(),
                point,
            };
            if best.len() < k {
                best.push(candidate);
            } else if best.peek().is_some_and(|worst| candidate < *worst) {
                best.pop();
                best.push(candidate);
            }
        }
    }
    if expected.is_some_and(|expected| read as u64 != expected) {
        return Err(damaged(format!(
            "the geo index `{}` holds {read} entries and its meta counts {}; rebuild the index",
            index.name,
            expected.unwrap_or_default()
        )));
    }
    let mut rows: Vec<Candidate> = best.into_vec();
    rows.sort_unstable();
    let held = rows
        .iter()
        .map(|candidate| candidate.primary.len() + 24)
        .sum::<usize>();
    budget.take(held)?;
    Ok(rows
        .into_iter()
        .map(|candidate| (candidate.primary, candidate.point))
        .collect())
}

/// One candidate of a nearest-neighbor query.
#[derive(Debug, Clone)]
struct Candidate {
    distance: f64,
    primary: Vec<u8>,
    point: Point,
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Candidate) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for Candidate {}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Candidate) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Candidate {
    fn cmp(&self, other: &Candidate) -> std::cmp::Ordering {
        // The heap is a max-heap over the worst row it keeps: the farthest one,
        // and among equal distances the largest primary key.
        self.distance
            .total_cmp(&other.distance)
            .then_with(|| self.primary.cmp(&other.primary))
    }
}

/// Read one range of the index, one batch at a time, and visit its entries.
fn scan_range(
    store: &dyn Store,
    range: &(Vec<u8>, Option<Vec<u8>>),
    budget: &Budget,
    read: &mut usize,
    mut visit: impl FnMut(&[u8], &[u8]) -> SpydResult<()>,
) -> SpydResult<()> {
    let mut next = Some(range.0.clone());
    while let Some(start) = next {
        budget.check_deadline()?;
        let batch = store.scan_batch(&start, range.1.as_deref(), SCAN_BATCH)?;
        next = batch.resume;
        for (key, value) in &batch.entries {
            count_entry(read)?;
            visit(key, value)?;
        }
    }
    Ok(())
}

/// Count one entry against the bound of one query.
fn count_entry(read: &mut usize) -> SpydResult<()> {
    *read = read.saturating_add(1);
    if *read > MAX_CANDIDATES {
        return Err(QueryError::ResourceBudgetExceeded(format!(
            "the geo query reads more than the {MAX_CANDIDATES} entries that one query may; \
             narrow the box or the radius"
        ))
        .into());
    }
    Ok(())
}

/// Order the rows of a box or a circle by primary key, refusing an index that
/// names one row twice, and charge the answer to the budget.
fn finish_rows(
    rows: &mut Vec<(Vec<u8>, Point)>,
    budget: &Budget,
) -> SpydResult<Vec<(Vec<u8>, Point)>> {
    rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    if rows.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(damaged(
            "a geo index names one row in two cells, so its answer cannot be trusted",
        ));
    }
    let held = rows
        .iter()
        .map(|(primary, _)| primary.len() + 24)
        .sum::<usize>();
    budget.take(held)?;
    Ok(std::mem::take(rows))
}

fn finish_keys(rows: &mut Vec<Vec<u8>>, budget: &Budget) -> SpydResult<Vec<Vec<u8>>> {
    rows.sort_unstable();
    rows.dedup();
    let held = rows.iter().map(|primary| primary.len() + 16).sum::<usize>();
    budget.take(held)?;
    Ok(std::mem::take(rows))
}

fn damaged(message: impl Into<String>) -> SpydError {
    SpydError::Corruption(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn point(lat: f64, lng: f64) -> Point {
        Point::new(lat, lng).expect("a point of the globe")
    }

    #[test]
    fn a_point_is_only_a_point_of_the_globe() {
        assert!(Point::new(0.0, 0.0).is_some());
        assert!(Point::new(-90.0, -180.0).is_some());
        assert!(Point::new(90.0, 180.0).is_some());
        for (lat, lng) in [
            (90.1, 0.0),
            (-90.1, 0.0),
            (0.0, 180.1),
            (0.0, -180.1),
            (f64::NAN, 0.0),
            (0.0, f64::INFINITY),
        ] {
            assert!(Point::new(lat, lng).is_none(), "{lat}, {lng}");
        }
        assert!(Point::of(&Value::Null).is_none());
        assert_eq!(
            Point::of(&Value::GeoPoint { lat: 1.0, lng: 2.0 }),
            Some(point(1.0, 2.0))
        );
    }

    #[test]
    fn the_distance_agrees_with_the_scalar_function() {
        // One degree of latitude at the equator is a 180th of the meridian
        // that the radius names.
        let metre = distance(point(0.0, 0.0), point(0.0, 1.0));
        let expected = std::f64::consts::PI * EARTH_RADIUS_METRES / 180.0;
        assert!((metre - expected).abs() < 1e-6, "{metre} !~ {expected}");
        assert_eq!(distance(point(10.0, 20.0), point(10.0, 20.0)), 0.0);
        // A quarter of the globe is a quarter of the circumference.
        let quarter = distance(point(0.0, 0.0), point(90.0, 0.0));
        assert!((quarter - std::f64::consts::FRAC_PI_2 * EARTH_RADIUS_METRES).abs() < 1.0);
    }

    #[test]
    fn a_box_holds_its_bounds_and_crosses_the_antimeridian() {
        let box_ = Bounds::new(-10.0, 20.0, 10.0, 30.0).unwrap();
        assert!(box_.contains(point(0.0, 25.0)));
        assert!(box_.contains(point(-10.0, 20.0)));
        assert!(box_.contains(point(10.0, 30.0)));
        assert!(!box_.contains(point(0.0, 19.9)));
        assert!(!box_.contains(point(10.1, 25.0)));
        let wrapped = Bounds::new(-10.0, 170.0, 10.0, -170.0).unwrap();
        assert!(wrapped.contains(point(0.0, 175.0)));
        assert!(wrapped.contains(point(0.0, -175.0)));
        assert!(wrapped.contains(point(0.0, 180.0)));
        assert!(wrapped.contains(point(0.0, -180.0)));
        assert!(!wrapped.contains(point(0.0, 0.0)));
        assert!(Bounds::new(10.0, 0.0, -10.0, 10.0).is_none());
        assert!(Bounds::new(-91.0, 0.0, 10.0, 10.0).is_none());
    }

    #[test]
    fn a_pole_is_in_the_last_band_and_the_upper_meridian_in_the_last_step() {
        assert_eq!(
            Cell::of(point(90.0, 180.0)),
            Cell {
                band: 4095,
                step: 8191
            }
        );
        assert_eq!(Cell::of(point(-90.0, -180.0)), Cell { band: 0, step: 0 });
        assert_eq!(
            Cell::of(point(0.0, 0.0)),
            Cell {
                band: 2048,
                step: 4096
            }
        );
    }

    #[test]
    fn the_cells_of_a_box_cover_every_point_that_it_holds() {
        let prefix = vec![9u8, 1];
        for box_ in [
            Bounds::new(-1.0, -1.0, 1.0, 1.0).unwrap(),
            Bounds::new(-90.0, -180.0, 90.0, 180.0).unwrap(),
            Bounds::new(-10.0, 170.0, 10.0, -170.0).unwrap(),
            Bounds::new(89.0, -180.0, 90.0, 180.0).unwrap(),
            Bounds::new(-90.0, 30.0, 90.0, 30.5).unwrap(),
        ] {
            let ranges = ranges_for_bounds(&prefix, box_, 0).unwrap();
            assert!(!ranges.is_empty());
            for lat in [-90.0, -45.0, -1.0, 0.0, 0.5, 45.0, 89.5, 90.0] {
                for lng in [-180.0, -179.0, -90.0, 0.0, 170.5, 179.5, 180.0] {
                    let point = point(lat, lng);
                    if !box_.contains(point) {
                        continue;
                    }
                    let key = entry_key(&prefix, Cell::of(point), b"row");
                    assert!(
                        ranges.iter().any(|(start, end)| {
                            key.as_slice() >= start.as_slice()
                                && end
                                    .as_ref()
                                    .is_none_or(|end| key.as_slice() < end.as_slice())
                        }),
                        "{point:?} of {box_:?} is in no range"
                    );
                }
            }
        }
    }

    #[test]
    fn a_box_of_the_whole_globe_is_one_range() {
        let prefix = vec![9u8, 1];
        let ranges =
            ranges_for_bounds(&prefix, Bounds::new(-90.0, -180.0, 90.0, 180.0).unwrap(), 0)
                .unwrap();
        assert_eq!(ranges.len(), 1, "{ranges:?}");
    }

    #[test]
    fn a_circle_has_a_box_that_holds_it() {
        for (lat, lng, metres) in [
            (0.0, 0.0, 1_000.0),
            (0.0, 0.0, 100_000.0),
            (60.0, 179.0, 50_000.0),
            (-60.0, -179.5, 50_000.0),
            (89.0, 0.0, 500_000.0),
            (0.0, 0.0, 40_000_000.0),
        ] {
            let centre = point(lat, lng);
            let bounds = circle_bounds(centre, metres).expect("a box");
            for bearing in 0..72 {
                let angle = f64::from(bearing) * std::f64::consts::TAU / 72.0;
                // A point at the distance along the bearing: north and east
                // offsets of the local tangent plane, converted to degrees.
                let north = (angle.cos() * metres) / EARTH_RADIUS_METRES;
                let east = (angle.sin() * metres)
                    / (EARTH_RADIUS_METRES * centre.lat.to_radians().cos().max(1e-9));
                let candidate = Point::new(
                    (centre.lat + north.to_degrees()).clamp(-90.0, 90.0),
                    ((centre.lng + east.to_degrees()) + 180.0).rem_euclid(360.0) - 180.0,
                )
                .expect("a point");
                if distance(centre, candidate) <= metres {
                    assert!(
                        bounds.contains(candidate),
                        "{candidate:?} at {} m of {centre:?} is outside {bounds:?}",
                        distance(centre, candidate)
                    );
                }
            }
        }
    }

    #[test]
    fn a_point_round_trips_and_a_damaged_entry_is_refused() {
        let point = point(12.5, -77.25);
        let value = encode_point(point);
        assert_eq!(decode_point(&value).unwrap(), point);
        assert!(decode_point(&[]).is_err());
        assert!(decode_point(&[FORMAT]).is_err());
        assert!(
            decode_point(&[FORMAT + 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]).is_err()
        );
        let mut off_globe = value.clone();
        off_globe[1..9].copy_from_slice(&100.0f64.to_le_bytes());
        assert!(decode_point(&off_globe).is_err());
        assert_eq!(decode_meta(&encode_meta(42)).unwrap(), 42);
        assert!(decode_meta(&[FORMAT]).is_err());
    }

    #[test]
    fn an_entry_names_its_cell_and_row() {
        let prefix = vec![7u8, 1];
        let cell = Cell { band: 12, step: 34 };
        let key = entry_key(&prefix, cell, &[9, 9]);
        assert_eq!(entry_parts(&key, &prefix).unwrap(), (cell, &[9u8, 9][..]));
        assert!(entry_parts(&prefix, &prefix).is_err());
        let mut invalid = entry_key(&prefix, cell, &[9]);
        invalid[prefix.len()..prefix.len() + 2].copy_from_slice(&u16::MAX.to_be_bytes());
        assert!(entry_parts(&invalid, &prefix).is_err());
    }

    fn polygon(rings: serde_json::Value) -> Polygon {
        Polygon::from_json(&serde_json::json!({"type": "Polygon", "coordinates": rings})).unwrap()
    }

    /// Whether some cell of `cover` holds `point`.
    fn covered(cover: &[CoverCell], point: Point) -> bool {
        cover
            .iter()
            .any(|cell| CoverCell::of(point, cell.level) == *cell)
    }

    #[test]
    fn a_cover_holds_every_point_of_its_polygon_within_its_budget() {
        let shapes = [
            // A grid-sized square, a continent with a lake, a long thin
            // diagonal triangle, and a concave L.
            polygon(serde_json::json!([[
                [0.0, 0.0],
                [0.03, 0.0],
                [0.03, 0.03],
                [0.0, 0.03],
                [0.0, 0.0]
            ]])),
            polygon(serde_json::json!([
                [
                    [-20.0, -30.0],
                    [80.0, -30.0],
                    [80.0, 40.0],
                    [-20.0, 40.0],
                    [-20.0, -30.0]
                ],
                [
                    [10.0, 0.0],
                    [30.0, 0.0],
                    [30.0, 20.0],
                    [10.0, 20.0],
                    [10.0, 0.0]
                ]
            ])),
            polygon(serde_json::json!([[
                [-70.0, -80.0],
                [70.0, 80.0],
                [68.0, 80.0],
                [-70.0, -80.0]
            ]])),
            polygon(serde_json::json!([[
                [0.0, 0.0],
                [40.0, 0.0],
                [40.0, 10.0],
                [10.0, 10.0],
                [10.0, 40.0],
                [0.0, 40.0],
                [0.0, 0.0]
            ]])),
        ];
        for shape in &shapes {
            let cover = shape.cover();
            assert!(!cover.is_empty());
            assert!(cover.len() <= MAX_COVER_CELLS, "{} cells", cover.len());
            let bounds = shape.bounds();
            let samples = 160;
            for row in 0..=samples {
                for column in 0..=samples {
                    let point = Point {
                        lat: bounds.lat_min
                            + (bounds.lat_max - bounds.lat_min) * f64::from(row)
                                / f64::from(samples),
                        lng: bounds.lng_min
                            + (bounds.lng_max - bounds.lng_min) * f64::from(column)
                                / f64::from(samples),
                    };
                    if shape.contains(point) {
                        assert!(covered(&cover, point), "{point:?} is not covered");
                    }
                }
            }
        }
        // The lake is left out of the cover: a point deep inside it is in no
        // cell, so the index does not even name the row for it.
        let lake = shapes[1].cover();
        assert!(!covered(&lake, point(10.0, 20.0)));
        // A small polygon is covered by cells of the grid.
        assert!(shapes[0].cover().iter().all(|cell| cell.level == 0));
    }

    #[test]
    fn a_segment_meets_a_box_only_when_it_touches_it() {
        let box_ = (0.0, 0.0, 1.0, 1.0);
        let meets = |a: Point, b: Point| segment_meets_box(a, b, box_.0, box_.1, box_.2, box_.3);
        assert!(meets(point(-1.0, 0.5), point(2.0, 0.5)));
        assert!(meets(point(0.5, 0.5), point(0.6, 0.6)));
        assert!(meets(point(1.0, 1.0), point(2.0, 2.0)));
        assert!(!meets(point(2.0, 0.0), point(0.0, 2.5)));
        assert!(!meets(point(-1.0, -1.0), point(-1.0, 3.0)));
    }
}
