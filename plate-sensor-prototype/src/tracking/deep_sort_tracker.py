from deep_sort_realtime.deepsort_tracker import DeepSort

class Tracker:
    def __init__(self):
        self.tracker = DeepSort(max_age=30, n_init=3)

    def update_tracks(self, raw_detections, frame):
        tracks = self.tracker.update_tracks(raw_detections, frame=frame)
        return tracks