import { isNull, sql } from "drizzle-orm";
import {
  bigserial,
  boolean,
  date,
  doublePrecision,
  index,
  integer,
  jsonb,
  pgEnum,
  pgTable,
  pgView,
  primaryKey,
  smallint,
  text,
  timestamp,
  uniqueIndex,
} from "drizzle-orm/pg-core";

const tz = { withTimezone: true } as const;

// All kinds are declared up front: adding a value to a Postgres enum later
// cannot run inside a transaction, which complicates migrations.
export const incidentKind = pgEnum("incident_kind", ["stalled", "late", "bunching", "gap"]);

// moved: the vehicle left the spot. silent: it stopped reporting, so we can no
// longer tell. cleared: the condition ended (used by lateness and bunching).
export const incidentResolution = pgEnum("incident_resolution", ["moved", "silent", "cleared"]);

export const alertLevel = pgEnum("alert_level", ["clear", "minor", "major"]);
// llm: written by the model and passed validation. template: the model was
// off, slow, failing, or wrote something that failed validation.
export const alertSource = pgEnum("alert_source", ["llm", "template"]);

// One row per vehicle, owned by the processor. The anchor is where the vehicle
// was when it last moved; measuring distance from the anchor instead of the
// previous report catches a bus creeping a few meters per report.
export const vehicleTracks = pgTable("vehicle_tracks", {
  vehicleId: text("vehicle_id").primaryKey(),
  tripId: text("trip_id"),
  routeId: text("route_id"),
  anchorLat: doublePrecision("anchor_lat").notNull(),
  anchorLon: doublePrecision("anchor_lon").notNull(),
  movedAt: timestamp("moved_at", tz).notNull(),
  lastLat: doublePrecision("last_lat").notNull(),
  lastLon: doublePrecision("last_lon").notNull(),
  reportedAt: timestamp("reported_at", tz).notNull(),
  updatedAt: timestamp("updated_at", tz).notNull().defaultNow(),
});

export const incidents = pgTable(
  "incidents",
  {
    // Deterministic, derived from the data (e.g. stalled:<vehicle>:<moved_at>),
    // so replaying the same Kafka records upserts instead of duplicating.
    incidentId: text("incident_id").primaryKey(),
    kind: incidentKind("kind").notNull(),
    routeId: text("route_id"),
    directionId: integer("direction_id"),
    vehicleId: text("vehicle_id"),
    tripId: text("trip_id"),
    stopId: text("stop_id"),
    lat: doublePrecision("lat"),
    lon: doublePrecision("lon"),
    startedAt: timestamp("started_at", tz).notNull(),
    lastSeenAt: timestamp("last_seen_at", tz).notNull(),
    resolvedAt: timestamp("resolved_at", tz),
    resolution: incidentResolution("resolution"),
    detail: jsonb("detail").notNull().default(sql`'{}'::jsonb`),
    createdAt: timestamp("created_at", tz).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", tz).notNull().defaultNow(),
  },
  (t) => [
    index("incidents_open_by_kind").on(t.kind, t.startedAt).where(sql`${t.resolvedAt} is null`),
    index("incidents_open_by_vehicle").on(t.vehicleId).where(sql`${t.resolvedAt} is null`),
    index("incidents_route_started").on(t.routeId, t.startedAt),
  ],
);

export const openIncidents = pgView("open_incidents").as((qb) =>
  qb
    .select({
      incidentId: incidents.incidentId,
      kind: incidents.kind,
      routeId: incidents.routeId,
      directionId: incidents.directionId,
      vehicleId: incidents.vehicleId,
      tripId: incidents.tripId,
      stopId: incidents.stopId,
      lat: incidents.lat,
      lon: incidents.lon,
      startedAt: incidents.startedAt,
      lastSeenAt: incidents.lastSeenAt,
      detail: incidents.detail,
      durationSeconds: sql<number>`extract(epoch from ${incidents.lastSeenAt} - ${incidents.startedAt})::int`.as(
        "duration_seconds",
      ),
    })
    .from(incidents)
    .where(isNull(incidents.resolvedAt)),
);

// Static schedule (GTFS), replaced wholesale by cmd/gtfsload. Times are seconds
// after midnight of the service day and can exceed 86400: GTFS writes a trip
// that runs past midnight as 25:10:00.

export const gtfsFeed = pgTable("gtfs_feed", {
  feedVersion: text("feed_version").primaryKey(),
  sourceUrl: text("source_url").notNull(),
  loadedAt: timestamp("loaded_at", tz).notNull().defaultNow(),
  stopTimes: integer("stop_times").notNull(),
});

export const gtfsRoutes = pgTable("gtfs_routes", {
  routeId: text("route_id").primaryKey(),
  shortName: text("short_name"),
  longName: text("long_name"),
  routeType: smallint("route_type").notNull(),
});

export const gtfsStops = pgTable("gtfs_stops", {
  stopId: text("stop_id").primaryKey(),
  name: text("name").notNull(),
  lat: doublePrecision("lat"),
  lon: doublePrecision("lon"),
  parentStation: text("parent_station"),
});

export const gtfsTrips = pgTable(
  "gtfs_trips",
  {
    tripId: text("trip_id").primaryKey(),
    routeId: text("route_id").notNull(),
    serviceId: text("service_id").notNull(),
    directionId: smallint("direction_id"),
    headsign: text("headsign"),
  },
  (t) => [index("gtfs_trips_route").on(t.routeId, t.directionId)],
);

export const gtfsStopTimes = pgTable(
  "gtfs_stop_times",
  {
    tripId: text("trip_id").notNull(),
    stopSequence: integer("stop_sequence").notNull(),
    stopId: text("stop_id").notNull(),
    arrivalSeconds: integer("arrival_seconds"),
    departureSeconds: integer("departure_seconds"),
  },
  (t) => [primaryKey({ columns: [t.tripId, t.stopSequence] }), index("gtfs_stop_times_stop").on(t.stopId)],
);

export const gtfsCalendar = pgTable("gtfs_calendar", {
  serviceId: text("service_id").primaryKey(),
  monday: boolean("monday").notNull(),
  tuesday: boolean("tuesday").notNull(),
  wednesday: boolean("wednesday").notNull(),
  thursday: boolean("thursday").notNull(),
  friday: boolean("friday").notNull(),
  saturday: boolean("saturday").notNull(),
  sunday: boolean("sunday").notNull(),
  startDate: date("start_date").notNull(),
  endDate: date("end_date").notNull(),
});

export const gtfsCalendarDates = pgTable(
  "gtfs_calendar_dates",
  {
    serviceId: text("service_id").notNull(),
    serviceDate: date("service_date").notNull(),
    // 1 adds service on this date, 2 removes it.
    exceptionType: smallint("exception_type").notNull(),
  },
  (t) => [primaryKey({ columns: [t.serviceId, t.serviceDate] })],
);

// Latest known delay of each running trip, from trip.updates. A trip is
// identified by trip_id plus its service date, because the same trip_id runs
// every day.
export const tripDelays = pgTable(
  "trip_delays",
  {
    tripId: text("trip_id").notNull(),
    startDate: date("start_date").notNull(),
    routeId: text("route_id"),
    directionId: smallint("direction_id"),
    stopId: text("stop_id"),
    stopSequence: integer("stop_sequence"),
    // Predicted minus scheduled time at the trip's next stop; negative is early.
    delaySeconds: integer("delay_seconds").notNull(),
    observedAt: timestamp("observed_at", tz).notNull(),
    updatedAt: timestamp("updated_at", tz).notNull().defaultNow(),
  },
  (t) => [primaryKey({ columns: [t.tripId, t.startDate] }), index("trip_delays_observed").on(t.observedAt)],
);

// Rider-facing alerts, one row per version of a route's alert. The alerter
// owns this table, and it is also the outbox for Kafka: a row is written
// first and published to rider.alerts afterwards, so a Kafka outage delays
// alerts instead of losing them.
export const riderAlerts = pgTable(
  "rider_alerts",
  {
    alertId: bigserial("alert_id", { mode: "number" }).primaryKey(),
    routeId: text("route_id").notNull(),
    version: integer("version").notNull(),
    level: alertLevel("level").notNull(),
    // What the alert says in numbers (level, delay bucket, stalls); a new
    // version is written only when this changes.
    signature: text("signature").notNull(),
    headline: text("headline").notNull(),
    body: text("body").notNull(),
    // The facts the text was written from, kept so any alert can be checked.
    facts: jsonb("facts").notNull(),
    source: alertSource("source").notNull(),
    fallbackReason: text("fallback_reason"),
    writeMs: integer("write_ms").notNull(),
    createdAt: timestamp("created_at", tz).notNull().defaultNow(),
    publishedAt: timestamp("published_at", tz),
  },
  (t) => [
    uniqueIndex("rider_alerts_route_version").on(t.routeId, t.version),
    index("rider_alerts_unpublished").on(t.alertId).where(sql`${t.publishedAt} is null`),
  ],
);
