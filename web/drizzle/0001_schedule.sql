CREATE TYPE "public"."incident_resolution" AS ENUM('moved', 'silent', 'cleared');--> statement-breakpoint
CREATE TABLE "gtfs_calendar" (
	"service_id" text PRIMARY KEY NOT NULL,
	"monday" boolean NOT NULL,
	"tuesday" boolean NOT NULL,
	"wednesday" boolean NOT NULL,
	"thursday" boolean NOT NULL,
	"friday" boolean NOT NULL,
	"saturday" boolean NOT NULL,
	"sunday" boolean NOT NULL,
	"start_date" date NOT NULL,
	"end_date" date NOT NULL
);
--> statement-breakpoint
CREATE TABLE "gtfs_calendar_dates" (
	"service_id" text NOT NULL,
	"service_date" date NOT NULL,
	"exception_type" smallint NOT NULL,
	CONSTRAINT "gtfs_calendar_dates_service_id_service_date_pk" PRIMARY KEY("service_id","service_date")
);
--> statement-breakpoint
CREATE TABLE "gtfs_feed" (
	"feed_version" text PRIMARY KEY NOT NULL,
	"source_url" text NOT NULL,
	"loaded_at" timestamp with time zone DEFAULT now() NOT NULL,
	"stop_times" integer NOT NULL
);
--> statement-breakpoint
CREATE TABLE "gtfs_routes" (
	"route_id" text PRIMARY KEY NOT NULL,
	"short_name" text,
	"long_name" text,
	"route_type" smallint NOT NULL
);
--> statement-breakpoint
CREATE TABLE "gtfs_stop_times" (
	"trip_id" text NOT NULL,
	"stop_sequence" integer NOT NULL,
	"stop_id" text NOT NULL,
	"arrival_seconds" integer,
	"departure_seconds" integer,
	CONSTRAINT "gtfs_stop_times_trip_id_stop_sequence_pk" PRIMARY KEY("trip_id","stop_sequence")
);
--> statement-breakpoint
CREATE TABLE "gtfs_stops" (
	"stop_id" text PRIMARY KEY NOT NULL,
	"name" text NOT NULL,
	"lat" double precision,
	"lon" double precision,
	"parent_station" text
);
--> statement-breakpoint
CREATE TABLE "gtfs_trips" (
	"trip_id" text PRIMARY KEY NOT NULL,
	"route_id" text NOT NULL,
	"service_id" text NOT NULL,
	"direction_id" smallint,
	"headsign" text
);
--> statement-breakpoint
ALTER TABLE "incidents" ADD COLUMN "resolution" "incident_resolution";--> statement-breakpoint
CREATE INDEX "gtfs_stop_times_stop" ON "gtfs_stop_times" USING btree ("stop_id");--> statement-breakpoint
CREATE INDEX "gtfs_trips_route" ON "gtfs_trips" USING btree ("route_id","direction_id");