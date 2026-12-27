import { isNull, sql } from "drizzle-orm";
import {
  doublePrecision,
  index,
  integer,
  jsonb,
  pgEnum,
  pgTable,
  pgView,
  text,
  timestamp,
} from "drizzle-orm/pg-core";

const tz = { withTimezone: true } as const;

// All kinds are declared up front: adding a value to a Postgres enum later
// cannot run inside a transaction, which complicates migrations.
export const incidentKind = pgEnum("incident_kind", ["stalled", "late", "bunching", "gap"]);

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
