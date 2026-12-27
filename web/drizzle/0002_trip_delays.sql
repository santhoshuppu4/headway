CREATE TABLE "trip_delays" (
	"trip_id" text NOT NULL,
	"start_date" date NOT NULL,
	"route_id" text,
	"direction_id" smallint,
	"stop_id" text,
	"stop_sequence" integer,
	"delay_seconds" integer NOT NULL,
	"observed_at" timestamp with time zone NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "trip_delays_trip_id_start_date_pk" PRIMARY KEY("trip_id","start_date")
);
--> statement-breakpoint
CREATE INDEX "trip_delays_observed" ON "trip_delays" USING btree ("observed_at");