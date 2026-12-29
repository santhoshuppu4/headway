"use client";

import dynamic from "next/dynamic";
import { useCallback, useEffect, useRef, useState } from "react";
import {
  API_URL,
  getJSON,
  minutes,
  since,
  type Alert,
  type Incident,
  type Summary,
  type Vehicle,
} from "@/lib/api";

// Leaflet touches window as soon as it loads, so the map renders in the
// browser only.
const VehicleMap = dynamic(() => import("./VehicleMap"), {
  ssr: false,
  loading: () => <div className="map map-loading">Loading map…</div>,
});

const REFRESH_MS = 10_000;
const NEW_ALERT_MS = 12_000;

type Connection = "connecting" | "live" | "reconnecting";

export default function Console() {
  const [summary, setSummary] = useState<Summary | null>(null);
  const [alerts, setAlerts] = useState<Alert[]>([]);
  const [incidents, setIncidents] = useState<Incident[]>([]);
  const [vehicles, setVehicles] = useState<Vehicle[]>([]);
  const [connection, setConnection] = useState<Connection>("connecting");
  const [apiDown, setApiDown] = useState(false);
  const [freshAlerts, setFreshAlerts] = useState<Set<number>>(new Set());
  const [focus, setFocus] = useState<{ lat: number; lon: number; key: string } | null>(null);
  const [tab, setTab] = useState<"stalled" | "late">("stalled");
  const [now, setNow] = useState(() => Date.now());
  const loading = useRef<AbortController | null>(null);

  const refresh = useCallback(async () => {
    loading.current?.abort();
    const controller = new AbortController();
    loading.current = controller;
    try {
      const [nextVehicles, nextIncidents, nextAlerts] = await Promise.all([
        getJSON<Vehicle[]>("/api/vehicles", controller.signal),
        getJSON<Incident[]>("/api/incidents/open", controller.signal),
        getJSON<Alert[]>("/api/alerts/active", controller.signal),
      ]);
      setVehicles(nextVehicles);
      setIncidents(nextIncidents);
      setAlerts(nextAlerts);
      setApiDown(false);
    } catch {
      if (!controller.signal.aborted) setApiDown(true);
    }
  }, []);

  useEffect(() => {
    refresh();
    getJSON<Summary>("/api/summary").then(setSummary).catch(() => setApiDown(true));
    const poll = setInterval(refresh, REFRESH_MS);
    const clock = setInterval(() => setNow(Date.now()), 1000);
    return () => {
      clearInterval(poll);
      clearInterval(clock);
      loading.current?.abort();
    };
  }, [refresh]);

  useEffect(() => {
    const stream = new EventSource(`${API_URL}/api/stream`);
    stream.onopen = () => setConnection("live");
    stream.onerror = () => setConnection("reconnecting");
    stream.addEventListener("summary", (event) => setSummary(JSON.parse((event as MessageEvent).data)));
    stream.addEventListener("alert", (event) => {
      const alert: Alert = JSON.parse((event as MessageEvent).data);
      setFreshAlerts((current) => new Set(current).add(alert.alert_id));
      setTimeout(() => {
        setFreshAlerts((current) => {
          const next = new Set(current);
          next.delete(alert.alert_id);
          return next;
        });
      }, NEW_ALERT_MS);
      refresh();
      getJSON<Summary>("/api/summary").then(setSummary).catch(() => {});
    });
    return () => stream.close();
  }, [refresh]);

  const stalled = incidents.filter((incident) => incident.kind === "stalled");
  const late = incidents.filter((incident) => incident.kind === "late");
  const shown = tab === "stalled" ? stalled : late;
  const feedAge = summary?.feed_at ? Math.round((now - Date.parse(summary.feed_at)) / 1000) : null;

  const focusOn = (incident: Incident) => {
    const vehicle = vehicles.find((candidate) => candidate.vehicle_id === incident.vehicle_id || candidate.trip_id === incident.trip_id);
    const lat = incident.lat ?? vehicle?.lat;
    const lon = incident.lon ?? vehicle?.lon;
    if (lat !== undefined && lon !== undefined) setFocus({ lat, lon, key: `${incident.incident_id}:${Date.now()}` });
  };

  return (
    <div className="console">
      <header className="topbar">
        <div className="brand">
          <span className="logo">lookout</span>
          <span className="tagline">Live MBTA reliability</span>
        </div>
        <div className="tiles">
          <Tile label="In service" value={summary?.vehicles_in_service} />
          <Tile label="Trips 5+ min late" value={summary?.trips_late} tone="late" />
          <Tile label="Vehicles stopped" value={summary?.vehicles_stopped} tone="stopped" />
          <Tile label="Routes alerting" value={summary?.routes_alerting} tone="alerting" />
        </div>
        <div className={`status ${connection}`}>
          <i className="pulse" />
          <span>{connection === "live" ? "Live" : connection === "connecting" ? "Connecting" : "Reconnecting"}</span>
          {feedAge !== null && <span className={`feed-age ${feedAge > 120 ? "stale" : ""}`}>feed {feedAge}s old</span>}
        </div>
      </header>

      {apiDown && (
        <div className="banner">
          Can&apos;t reach the API at <code>{API_URL}</code>. Is <code>make api</code> running?
        </div>
      )}

      <main className="layout">
        <VehicleMap vehicles={vehicles} focus={focus} />

        <aside className="side">
          <section className="panel alerts">
            <h2>
              Rider alerts <span className="count">{alerts.length}</span>
            </h2>
            {alerts.length === 0 ? (
              <p className="empty">No routes alerting. Service is running close to schedule.</p>
            ) : (
              <ul>
                {alerts.map((alert) => (
                  <li key={alert.alert_id} className={`alert ${alert.level} ${freshAlerts.has(alert.alert_id) ? "fresh" : ""}`}>
                    <div className="alert-head">
                      <span className={`level ${alert.level}`}>{alert.level}</span>
                      <span className="when">{since(alert.created_at, now)}</span>
                    </div>
                    <p className="headline">{alert.headline}</p>
                    <p className="body">{alert.body}</p>
                    <span className={`source ${alert.source}`} title={alert.source === "llm" ? "Written by Claude Haiku, checked against the facts" : "Written from the template"}>
                      {alert.source === "llm" ? "LLM · checked" : "template"}
                    </span>
                  </li>
                ))}
              </ul>
            )}
          </section>

          <section className="panel incidents">
            <div className="tabs">
              <button className={tab === "stalled" ? "on" : ""} onClick={() => setTab("stalled")}>
                Stopped <span className="count">{stalled.length}</span>
              </button>
              <button className={tab === "late" ? "on" : ""} onClick={() => setTab("late")}>
                Late <span className="count">{late.length}</span>
              </button>
            </div>
            {shown.length === 0 ? (
              <p className="empty">{tab === "stalled" ? "No vehicles stopped." : "No trips 5+ minutes late."}</p>
            ) : (
              <table>
                <thead>
                  <tr>
                    <th>Route</th>
                    <th>{tab === "stalled" ? "Near" : "Late by"}</th>
                    <th>{tab === "stalled" ? "Stopped" : "Status"}</th>
                  </tr>
                </thead>
                <tbody>
                  {shown.map((incident) => (
                    <tr key={incident.incident_id} onClick={() => focusOn(incident)}>
                      <td className="route">{incident.route}</td>
                      <td>{tab === "stalled" ? incident.stop ?? "unknown stop" : minutes(incident.delay_seconds)}</td>
                      <td className="dim">
                        {tab === "stalled"
                          ? minutes(Math.round((Date.parse(incident.last_seen_at) - Date.parse(incident.started_at)) / 1000))
                          : incident.vehicle_on_trip
                            ? "running"
                            : "not started"}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </section>
        </aside>
      </main>
    </div>
  );
}

function Tile({ label, value, tone }: { label: string; value: number | undefined; tone?: string }) {
  return (
    <div className={`tile ${tone ?? ""}`}>
      <span className="value">{value ?? "–"}</span>
      <span className="label">{label}</span>
    </div>
  );
}
