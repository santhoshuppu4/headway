CREATE TYPE "public"."alert_level" AS ENUM('clear', 'minor', 'major');--> statement-breakpoint
CREATE TYPE "public"."alert_source" AS ENUM('llm', 'template');--> statement-breakpoint
CREATE TABLE "rider_alerts" (
	"alert_id" bigserial PRIMARY KEY NOT NULL,
	"route_id" text NOT NULL,
	"version" integer NOT NULL,
	"level" "alert_level" NOT NULL,
	"signature" text NOT NULL,
	"headline" text NOT NULL,
	"body" text NOT NULL,
	"facts" jsonb NOT NULL,
	"source" "alert_source" NOT NULL,
	"fallback_reason" text,
	"write_ms" integer NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"published_at" timestamp with time zone
);
--> statement-breakpoint
CREATE UNIQUE INDEX "rider_alerts_route_version" ON "rider_alerts" USING btree ("route_id","version");--> statement-breakpoint
CREATE INDEX "rider_alerts_unpublished" ON "rider_alerts" USING btree ("alert_id") WHERE "rider_alerts"."published_at" is null;