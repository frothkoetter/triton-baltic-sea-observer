import { scanKey, type LidarScan } from "./lidar";
import { setAppHash } from "./app-nav-hash";

export const LIDAR_SELECTED_STORAGE_KEY = "triton_lidar_selected_scan";

/** Lagebild map → LiDAR tab with scene pre-selected. */
export function openLidarScanFromLagebild(scan: LidarScan): void {
  sessionStorage.setItem(LIDAR_SELECTED_STORAGE_KEY, scanKey(scan));
  setAppHash("lidar");
}

/** Read and clear pending selection (LiDAR page mount / data load). */
export function consumeLidarScanSelection(): string | null {
  const key = sessionStorage.getItem(LIDAR_SELECTED_STORAGE_KEY);
  if (key) sessionStorage.removeItem(LIDAR_SELECTED_STORAGE_KEY);
  return key;
}