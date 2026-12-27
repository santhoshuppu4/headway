CREATE TYPE "public"."incident_kind" AS ENUM('stalled', 'late', 'bunching', 'gap');--> statement-breakpoint
CREATE TABLE "incidents" (
	"incident_id" text PRIMARY KEY NOT NULL,
	"kind" "incident_kind" NOT NULL,
	"route_id" text,
	"direction_id" integer,
	"vehicle_id" text,
	"trip_id" text,
	"stop_id" text,
	"lat" double precision,
	"lon" double precision,
	"started_at" timestamp with time zone NOT NULL,
	"last_seen_at" timestamp with time zone NOT NULL,
	"resolved_at" timestamp with time zone,
	"detail" jsonb DEFAULT '{}'::jsonb NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "vehicle_tracks" (
	"vehicle_id" text PRIMARY KEY NOT NULL,
	"trip_id" text,
	"route_id" text,
	"anchor_lat" double precision NOT NULL,
	"anchor_lon" double precision NOT NULL,
	"moved_at" timestamp with time zone NOT NULL,
	"last_lat" double precision NOT NULL,
	"last_lon" double precision NOT NULL,
	"reported_at" timestamp with time zone NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE INDEX "incidents_open_by_kind" ON "incidents" USING btree ("kind","started_at") WHERE "incidents"."resolved_at" is null;--> statement-breakpoint
CREATE INDEX "incidents_open_by_vehicle" ON "incidents" USING btree ("vehicle_id") WHERE "incidents"."resolved_at" is null;--> statement-breakpoint
CREATE INDEX "incidents_route_started" ON "incidents" USING btree ("route_id","started_at");--> statement-breakpoint
CREATE VIEW "public"."open_incidents" AS (select "incident_id", "kind", "route_id", "direction_id", "vehicle_id", "trip_id", "stop_id", "lat", "lon", "started_at", "last_seen_at", "detail", extract(epoch from "last_seen_at" - "started_at")::int as "duration_seconds" from "incidents" where "incidents"."resolved_at" is null);