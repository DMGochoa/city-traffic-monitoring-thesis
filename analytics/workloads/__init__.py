from .base import Workload, WorkloadResult
from .w1_camera_hour import W1CameraHour
from .w2_speed_hist import W2SpeedHistogram
from .w3_plate_trajectory import W3PlateTrajectory
from .w4_alert_window import W4AlertWindow
from .w5_freq_itemsets import W5FreqItemsets

ALL_WORKLOADS: dict[str, type[Workload]] = {
    "w1": W1CameraHour,
    "w2": W2SpeedHistogram,
    "w3": W3PlateTrajectory,
    "w4": W4AlertWindow,
    "w5": W5FreqItemsets,
}

__all__ = ["Workload", "WorkloadResult", "ALL_WORKLOADS"]
