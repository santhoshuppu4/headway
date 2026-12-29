"use client";

import { useEffect, useRef } from "react";
import L from "leaflet";
import "leaflet/dist/leaflet.css";
import { minutes, type Vehicle, type VehicleStatus } from "@/lib/api";

const BOSTON: L.LatLngTuple = [42.355, -71.07];

// OpenStreetMap's own tiles need no key and allow light use like a local
// console; globals.css darkens them. Set NEXT_PUBLIC_TILE_URL to use a tile
// provider for anything heavier.
const TILE_URL = process.env.NEXT_PUBLIC_TILE_URL ?? "https://tile.openstreetmap.org/{z}/{x}/{y}.png";

const STYLE: Record<VehicleStatus, L.CircleMarkerOptions> = {
  ok: { radius: 3.5, color: "#0b0f14", fillColor: "#a5c4e0", fillOpacity: 0.85, weight: 0.5 },
  late: { radius: 5.5, color: "#0b0f14", fillColor: "#f5a524", fillOpacity: 0.95, weight: 1 },
  stopped: { radius: 8, color: "#ffffff", fillColor: "#ef4444", fillOpacity: 1, weight: 2 },
};

function describe(vehicle: Vehicle): string {
  const state =
    vehicle.status === "stopped"
      ? "stopped"
      : vehicle.status === "late"
        ? `${minutes(vehicle.delay_seconds)} late`
        : vehicle.delay_seconds !== null && vehicle.delay_seconds >= 60
          ? `${minutes(vehicle.delay_seconds)} behind`
          : "on time";
  return `<strong>${vehicle.route}</strong> · ${state}<br><span class="dim">vehicle ${vehicle.vehicle_id}</span>`;
}

export default function VehicleMap({
  vehicles,
  focus,
}: {
  vehicles: Vehicle[];
  focus: { lat: number; lon: number; key: string } | null;
}) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<L.Map | null>(null);
  const markers = useRef(new Map<string, L.CircleMarker>());

  useEffect(() => {
    if (!container.current) return;
    const created = L.map(container.current, { preferCanvas: true, zoomControl: false }).setView(BOSTON, 12);
    L.control.zoom({ position: "bottomright" }).addTo(created);
    L.tileLayer(TILE_URL, {
      attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
      maxZoom: 19,
    }).addTo(created);
    map.current = created;
    const placed = markers.current;
    return () => {
      created.remove();
      map.current = null;
      placed.clear();
    };
  }, []);

  useEffect(() => {
    const current = map.current;
    if (!current) return;
    const seen = new Set<string>();
    // Drawn in order so stopped vehicles land on top of late ones, and late on
    // top of the hundreds running normally.
    const order: VehicleStatus[] = ["ok", "late", "stopped"];
    for (const status of order) {
      for (const vehicle of vehicles) {
        if (vehicle.status !== status) continue;
        seen.add(vehicle.vehicle_id);
        let marker = markers.current.get(vehicle.vehicle_id);
        if (!marker) {
          marker = L.circleMarker([vehicle.lat, vehicle.lon], STYLE[status]).addTo(current);
          markers.current.set(vehicle.vehicle_id, marker);
        } else {
          marker.setLatLng([vehicle.lat, vehicle.lon]).setStyle(STYLE[status]);
          marker.setRadius(STYLE[status].radius ?? 3.5);
        }
        if (status !== "ok") marker.bringToFront();
        marker.unbindTooltip().bindTooltip(describe(vehicle), { direction: "top", offset: [0, -6], className: "vehicle-tip" });
      }
    }
    for (const [vehicleID, marker] of markers.current) {
      if (!seen.has(vehicleID)) {
        marker.remove();
        markers.current.delete(vehicleID);
      }
    }
  }, [vehicles]);

  useEffect(() => {
    if (focus && map.current) {
      map.current.flyTo([focus.lat, focus.lon], 15, { duration: 0.8 });
    }
  }, [focus]);

  return (
    <div className="map-wrap">
      <div ref={container} className="map" />
      <div className="legend">
        <span><i className="dot stopped" />stopped</span>
        <span><i className="dot late" />5+ min late</span>
        <span><i className="dot ok" />running</span>
      </div>
    </div>
  );
}
