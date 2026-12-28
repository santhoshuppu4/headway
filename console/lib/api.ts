export const API_URL = process.env.NEXT_PUBLIC_API_URL ?? "http://localhost:8080";

export type Summary = {
  vehicles_in_service: number;
  trips_late: number;
  vehicles_stopped: number;
  routes_alerting: number;
  feed_at: string | null;
  console_clients: number;
};

export type Alert = {
  alert_id: number;
  route_id: string;
  route: string;
  version: number;
  level: "minor" | "major" | "clear";
  headline: string;
  body: string;
  source: "llm" | "template";
  created_at: string;
};

export type Incident = {
  incident_id: string;
  kind: "stalled" | "late";
  route_id: string;
  route: string;
  vehicle_id: string | null;
  trip_id: string | null;
  stop: string | null;
  started_at: string;
  last_seen_at: string;
  delay_seconds: number | null;
  vehicle_on_trip: boolean;
  lat: number | null;
  lon: number | null;
};

export type VehicleStatus = "ok" | "late" | "stopped";

export type Vehicle = {
  vehicle_id: string;
  route_id: string;
  route: string;
  route_type: number;
  trip_id: string;
  lat: number;
  lon: number;
  reported_at: string;
  status: VehicleStatus;
  delay_seconds: number | null;
};

export async function getJSON<T>(path: string, signal?: AbortSignal): Promise<T> {
  const response = await fetch(`${API_URL}${path}`, { signal, cache: "no-store" });
  if (!response.ok) {
    throw new Error(`${path}: ${response.status}`);
  }
  return response.json() as Promise<T>;
}

export function minutes(seconds: number | null): string {
  if (seconds === null) return "";
  return `${Math.round(seconds / 60)} min`;
}

export function since(timestamp: string, now: number): string {
  const seconds = Math.max(0, Math.round((now - Date.parse(timestamp)) / 1000));
  if (seconds < 60) return `${seconds}s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  return `${Math.floor(seconds / 3600)}h ${Math.floor((seconds % 3600) / 60)}m ago`;
}
